package com.asd.v12_2.core.exec;

import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Global trading lock that persists across ALL addon instances.
 * 
 * When Bookmap replays or loops, old addon instances may have orphaned orders.
 * Those orders can fill even after the instance loses context.
 * 
 * This static lock ensures only ONE trade at a time globally per alias,
 * preventing "phantom fills" from interfering with new trades.
 * 
 * COOLDOWN: After release, no instance can acquire for GLOBAL_COOLDOWN_NS.
 * This prevents rapid-fire trades when multiple instances are active.
 * 
 * ZERO-GC DESIGN: Replaced ConcurrentHashMap with fixed-size atomic arrays.
 * Uses open addressing with linear probing for collision resolution.
 * 
 * Usage:
 * - Lock when entering FIRING state: GlobalTradingLock.acquire(alias, instanceId)
 * - Unlock when flat + no working orders: GlobalTradingLock.release(alias, instanceId)
 * - Check before sending orders: GlobalTradingLock.isLockedByOther(alias, instanceId)
 */
public final class GlobalTradingLock {
    
    // Wall-clock cooldown - keep short, mainly for live mode (100ms)
    // Exchange-time cooldown is the primary protection for replay mode
    private static final long GLOBAL_COOLDOWN_NS = 100_000_000L;  // 100ms wall-clock
    
    // Minimum exchange time between trades (nanoseconds) - 500ms in exchange time
    private static final long MIN_EXCHANGE_TIME_BETWEEN_TRADES_NS = 500_000_000L;
    
    // Fixed-size arrays - supports up to 64 concurrent instruments (sufficient for most use cases)
    private static final int CAPACITY = 64;
    private static final int PROBE_LIMIT = 16; // Max linear probe steps
    
    // Parallel arrays for zero-GC storage
    private static final AtomicReferenceArray<String> ALIASES = new AtomicReferenceArray<>(CAPACITY);
    private static final AtomicReferenceArray<String> LOCK_OWNERS = new AtomicReferenceArray<>(CAPACITY);
    private static final AtomicReferenceArray<LockInfo> LOCK_INFO = new AtomicReferenceArray<>(CAPACITY);
    private static final AtomicLongArray COOLDOWN_UNTIL = new AtomicLongArray(CAPACITY);
    /** §5.2: Cooldown expiry in exchange/event time for replay (0 = not set). */
    private static final AtomicLongArray COOLDOWN_UNTIL_EXCHANGE = new AtomicLongArray(CAPACITY);
    private static final AtomicLongArray LAST_TRADE_EXCHANGE_TIME = new AtomicLongArray(CAPACITY);
    
    /** Set to true only for debugging; JIT will eliminate log calls when false. */
    public static final boolean DEBUG = false;

    // Logging callback - set by AsdAddon to route logs to Bookmap
    private static volatile Consumer<String> logger = System.out::println;
    /** Injected monotonic/event clock for cooldowns when event time is unavailable. */
    private static volatile LongSupplier clockNs = () -> 0L;

    private GlobalTradingLock() {} // Utility class
    
    /**
     * Hash alias to array index using FNV-1a algorithm.
     * Returns index in range [0, CAPACITY).
     */
    private static int hashAlias(String alias) {
        if (alias == null) {
            return 0;
        }
        // FNV-1a hash for good distribution
        int hash = 0x811c9dc5;
        for (int i = 0; i < alias.length(); i++) {
            hash ^= alias.charAt(i);
            hash *= 0x01000193;
        }
        return (hash & 0x7FFFFFFF) % CAPACITY;
    }
    
    /**
     * Find slot index for alias using linear probing.
     * Returns: >=0 = existing slot, -1 = not found, -(insertSlot+2) = available insert slot
     */
    private static int findSlot(String alias) {
        int index = hashAlias(alias);
        for (int probe = 0; probe < PROBE_LIMIT; probe++) {
            int slot = (index + probe) % CAPACITY;
            String slotAlias = ALIASES.get(slot);
            if (slotAlias == null) {
                return -(slot + 2); // Available slot for insertion (encoded as negative)
            }
            if (alias.equals(slotAlias)) {
                return slot; // Found existing
            }
        }
        return -1; // Table full or probe limit exceeded
    }
    
    /**
     * Get or create slot for alias. Returns -1 if table is full.
     */
    private static int getOrCreateSlot(String alias) {
        int slot = findSlot(alias);
        if (slot >= 0) {
            return slot; // Existing slot
        }
        if (slot < -1) {
            // Decode available slot index
            int insertSlot = -(slot + 2);
            // Try to claim slot atomically
            if (ALIASES.compareAndSet(insertSlot, null, alias)) {
                return insertSlot;
            }
            // Retry if someone else claimed it
            return findSlot(alias);
        }
        return -1; // Table full
    }
    
    /**
     * Set the logger for debug output. Call this from AsdAddon to route to Bookmap logs.
     */
    public static void setLogger(Consumer<String> logFn) {
        logger = logFn != null ? logFn : System.out::println;
    }

    public static void setClock(LongSupplier clockFn) {
        clockNs = clockFn != null ? clockFn : () -> 0L;
    }
    
    /**
     * Log a message using the configured logger. No-op when DEBUG is false (JIT eliminates).
     */
    public static void log(String msg) {
        if (!DEBUG) {
            return;
        }
        Consumer<String> l = logger;
        if (l != null) {
            l.accept(msg);
        }
    }
    
    /**
     * Lock info for debugging.
     */
    public static class LockInfo {
        public final String instanceId;
        public final long acquiredTimeNs;
        public final String reason;
        
        LockInfo(String instanceId, long acquiredTimeNs, String reason) {
            this.instanceId = instanceId;
            this.acquiredTimeNs = acquiredTimeNs;
            this.reason = reason;
        }
    }
    
    /**
     * Attempt to acquire the global lock for this alias.
     * @param alias The instrument alias
     * @param instanceId Unique ID of this addon instance
     * @param reason Why the lock is being acquired (for debugging)
     * @return true if lock acquired, false if already locked by another instance or in cooldown
     */
    public static boolean acquire(String alias, String instanceId, String reason) {
        return acquire(alias, instanceId, reason, 0L);
    }
    
    /**
     * Attempt to acquire the global lock for this alias with exchange time check.
     * @param alias The instrument alias
     * @param instanceId Unique ID of this addon instance
     * @param reason Why the lock is being acquired (for debugging)
     * @param exchangeTimeNs Current exchange time in nanoseconds (0 to skip check)
     * @return true if lock acquired, false if already locked by another instance or in cooldown
     */
    public static boolean acquire(String alias, String instanceId, String reason, long exchangeTimeNs) {
        if (alias == null || instanceId == null) {
            return false;
        }
        
        int slot = getOrCreateSlot(alias);
        if (slot < 0) {
            if (DEBUG) log("[GLOBAL_LOCK] ACQUIRE_FAILED: table full, alias=" + alias);
            return false;
        }
        
        // Check 1: Cooldown - use event time when exchangeTimeNs > 0 (§5.2 timestamp policy for replay)
        if (exchangeTimeNs > 0) {
            long cooldownUntilExch = COOLDOWN_UNTIL_EXCHANGE.get(slot);
            if (cooldownUntilExch > 0 && exchangeTimeNs < cooldownUntilExch) {
                if (DEBUG) {
                    long remainingMs = (cooldownUntilExch - exchangeTimeNs) / 1_000_000L;
                    log("[GLOBAL_LOCK] COOLDOWN_EXCHANGE_TIME: alias=" + alias + " instanceId=" + instanceId + " remainingMs=" + remainingMs);
                }
                return false;
            }
        } else {
            long cooldownUntil = COOLDOWN_UNTIL.get(slot);
            long now = nowNs();
            if (cooldownUntil > 0 && now > 0L) {
                if (now < cooldownUntil) {
                    if (DEBUG) {
                        long remainingMs = (cooldownUntil - now) / 1_000_000L;
                        log("[GLOBAL_LOCK] COOLDOWN_WALL: alias=" + alias + " instanceId=" + instanceId + " remainingMs=" + remainingMs);
                    }
                    return false;
                }
            }
        }
        
        // Check 2: Exchange time cooldown - critical for replay mode
        if (exchangeTimeNs > 0) {
            long lastTradeTime = LAST_TRADE_EXCHANGE_TIME.get(slot);
            if (lastTradeTime > 0) {
                long elapsed = exchangeTimeNs - lastTradeTime;
                if (elapsed >= 0 && elapsed < MIN_EXCHANGE_TIME_BETWEEN_TRADES_NS) {
                    if (DEBUG) {
                        long remainingMs = (MIN_EXCHANGE_TIME_BETWEEN_TRADES_NS - elapsed) / 1_000_000L;
                        log("[GLOBAL_LOCK] COOLDOWN_EXCHANGE: alias=" + alias + " instanceId=" + instanceId + " remainingExchangeMs=" + remainingMs);
                    }
                    return false;
                }
            }
        }
        
        // Try to acquire atomically
        String currentOwner = LOCK_OWNERS.get(slot);
        if (currentOwner == null) {
            if (LOCK_OWNERS.compareAndSet(slot, null, instanceId)) {
                long acquiredAt = exchangeTimeNs > 0 ? exchangeTimeNs : nowNs();
                LOCK_INFO.set(slot, new LockInfo(instanceId, acquiredAt, reason));
                if (DEBUG) log("[GLOBAL_LOCK] ACQUIRED: alias=" + alias + " instanceId=" + instanceId + " reason=" + reason);
                return true;
            }
            // Retry if CAS failed
            currentOwner = LOCK_OWNERS.get(slot);
        }
        
        if (instanceId.equals(currentOwner)) {
            return true; // Already own the lock
        }
        
        if (DEBUG) log("[GLOBAL_LOCK] BLOCKED: alias=" + alias + " requestingId=" + instanceId + " ownedBy=" + currentOwner);
        return false;
    }
    
    /**
     * Release the global lock for this alias (only if this instance owns it).
     * Sets a cooldown period before any instance can acquire again.
     * @param alias The instrument alias
     * @param instanceId Unique ID of this addon instance
     */
    public static void release(String alias, String instanceId) {
        release(alias, instanceId, 0L);
    }
    
    /**
     * Release the global lock for this alias (only if this instance owns it).
     * Sets a cooldown period before any instance can acquire again.
     * @param alias The instrument alias
     * @param instanceId Unique ID of this addon instance
     * @param exchangeTimeNs Current exchange time in nanoseconds (for exchange time cooldown)
     */
    public static void release(String alias, String instanceId, long exchangeTimeNs) {
        if (alias == null || instanceId == null) {
            return;
        }
        
        int slot = findSlot(alias);
        if (slot < 0) {
            return; // Alias not found
        }
        
        // Only release if this instance owns the lock
        if (LOCK_OWNERS.compareAndSet(slot, instanceId, null)) {
            LOCK_INFO.set(slot, null);
            long now = nowNs();
            COOLDOWN_UNTIL.set(slot, now > 0L ? now + GLOBAL_COOLDOWN_NS : 0L);
            if (exchangeTimeNs > 0) {
                COOLDOWN_UNTIL_EXCHANGE.set(slot, exchangeTimeNs + GLOBAL_COOLDOWN_NS);
                LAST_TRADE_EXCHANGE_TIME.set(slot, exchangeTimeNs);
            } else {
                COOLDOWN_UNTIL_EXCHANGE.set(slot, 0L);
            }
            if (DEBUG) log("[GLOBAL_LOCK] RELEASED: alias=" + alias + " instanceId=" + instanceId + " cooldownMs=" + (GLOBAL_COOLDOWN_NS / 1_000_000L) + " exchangeTimeNs=" + exchangeTimeNs);
        } else {
            if (DEBUG) {
                String owner = LOCK_OWNERS.get(slot);
                if (owner != null && !owner.equals(instanceId)) {
                    log("[GLOBAL_LOCK] RELEASE_SKIP: alias=" + alias + " instanceId=" + instanceId + " ownedBy=" + owner);
                }
            }
        }
    }
    
    /**
     * Force-release the lock (emergency cleanup, e.g., on stop()).
     * @param alias The instrument alias
     */
    public static void forceRelease(String alias) {
        if (alias == null) {
            return;
        }
        int slot = findSlot(alias);
        if (slot < 0) {
            return;
        }
        String prev = LOCK_OWNERS.getAndSet(slot, null);
        LOCK_INFO.set(slot, null);
        if (DEBUG && prev != null) {
            log("[GLOBAL_LOCK] FORCE_RELEASED: alias=" + alias + " wasOwnedBy=" + prev);
        }
    }
    
    /**
     * Check if this alias is locked by a DIFFERENT instance.
     * @param alias The instrument alias
     * @param instanceId This instance's ID
     * @return true if locked by another instance
     */
    public static boolean isLockedByOther(String alias, String instanceId) {
        if (alias == null || instanceId == null) {
            return false;
        }
        int slot = findSlot(alias);
        if (slot < 0) {
            return false;
        }
        String owner = LOCK_OWNERS.get(slot);
        return owner != null && !owner.equals(instanceId);
    }
    
    /**
     * Check if this instance owns the lock.
     * @param alias The instrument alias
     * @param instanceId This instance's ID
     * @return true if this instance owns the lock
     */
    public static boolean isOwnedBy(String alias, String instanceId) {
        if (alias == null || instanceId == null) {
            return false;
        }
        int slot = findSlot(alias);
        if (slot < 0) {
            return false;
        }
        String owner = LOCK_OWNERS.get(slot);
        return instanceId.equals(owner);
    }

    private static long nowNs() {
        LongSupplier supplier = clockNs;
        return supplier != null ? supplier.getAsLong() : 0L;
    }
    
    /**
     * Check if the lock is held (by anyone).
     * @param alias The instrument alias
     * @return true if locked
     */
    public static boolean isLocked(String alias) {
        if (alias == null) {
            return false;
        }
        int slot = findSlot(alias);
        if (slot < 0) {
            return false;
        }
        return LOCK_OWNERS.get(slot) != null;
    }
    
    /**
     * Get lock info for debugging.
     */
    public static LockInfo getLockInfo(String alias) {
        if (alias == null) {
            return null;
        }
        int slot = findSlot(alias);
        return slot >= 0 ? LOCK_INFO.get(slot) : null;
    }
    
    /**
     * Get owner instance ID (for debugging).
     */
    public static String getOwner(String alias) {
        if (alias == null) {
            return null;
        }
        int slot = findSlot(alias);
        return slot >= 0 ? LOCK_OWNERS.get(slot) : null;
    }

    /**
     * Reset all state for testing. Clears all locks, cooldowns, and exchange time tracking.
     * DO NOT use in production - this is only for unit tests.
     */
    public static void resetForTesting() {
        for (int i = 0; i < CAPACITY; i++) {
            ALIASES.set(i, null);
            LOCK_OWNERS.set(i, null);
            LOCK_INFO.set(i, null);
            COOLDOWN_UNTIL.set(i, 0L);
            COOLDOWN_UNTIL_EXCHANGE.set(i, 0L);
            LAST_TRADE_EXCHANGE_TIME.set(i, 0L);
        }
    }
}
