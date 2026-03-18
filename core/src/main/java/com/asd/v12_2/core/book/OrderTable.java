package com.asd.v12_2.core.book;

import java.util.Arrays;

/**
 * Phase 5: Open-addressed order table with primitive arrays only (no allocations on hot path).
 * <p>
 * Layout: keys64[], fp32[], priceTick[], size[] (exposed as {@code keys}, {@code fps}, {@code prices}, {@code sizes})
 * plus side, state, and doubly-linked list pointers ({@code next}, {@code prev}) for per-level FIFO queues.
 * Phase 4 collision-guarded: lookups require BOTH key64 and fp32 to match.
 */
public final class OrderTable {
    static final int MISS_KEY_ABSENT = 0;
    static final int MISS_FP_MISMATCH_LIVE = 1;
    static final int MISS_FP_MISMATCH_TOMBSTONE = 2;
    static final int MISS_EXACT_TOMBSTONE = 3;
    static final int MISS_EXACT_LIVE = 4;

    static final byte STATE_EMPTY = 0;
    static final byte STATE_LIVE = 1;
    static final byte STATE_TOMBSTONE = 2;

    private static volatile boolean PROBE_METRICS_ENABLED = false;

    private final int capacity;
    private final int mask;
    private final boolean probeMetricsEnabled;

    private int maxInsertProbeDepth;
    private int maxFindProbeDepth;
    private long tableFullCount;
    /** Phase 4 acceptance: count of probes where key64 matched but fp32 did not (collision guard caught). Must be zero in replay. */
    private long guardMismatchCount;

    /** Phase 5: key64 (order id hash or parsed numeric). */
    final long[] keys;
    /** Phase 5: fp32 (fingerprint for collision guard). */
    final int[] fps;
    /** Phase 5: priceTick at this slot. */
    final int[] prices;
    /** Phase 5: size (quantity); 0 = tombstone. */
    final int[] sizes;
    final byte[] sides;
    final byte[] state;
    final int[] next;
    final int[] prev;
    final boolean[] evicted;

    public OrderTable(int capacity) {
        this.capacity = capacity;
        this.mask = capacity - 1;
        this.probeMetricsEnabled = PROBE_METRICS_ENABLED;
        this.keys = new long[capacity];
        this.fps = new int[capacity];
        this.prices = new int[capacity];
        this.sizes = new int[capacity];
        this.sides = new byte[capacity];
        this.state = new byte[capacity];
        this.next = new int[capacity];
        this.prev = new int[capacity];
        this.evicted = new boolean[capacity];
        Arrays.fill(next, -1);
        Arrays.fill(prev, -1);
    }

    public static void enableProbeMetrics(boolean enabled) {
        PROBE_METRICS_ENABLED = enabled;
    }

    public void clear() {
        Arrays.fill(keys, 0L);
        Arrays.fill(fps, 0);
        Arrays.fill(prices, 0);
        Arrays.fill(sizes, 0);
        Arrays.fill(sides, (byte) 0);
        Arrays.fill(state, STATE_EMPTY);
        Arrays.fill(next, -1);
        Arrays.fill(prev, -1);
        Arrays.fill(evicted, false);
        guardMismatchCount = 0L;
    }

    /** Phase 4: Match only when both key64 and fp32 match. */
    public int findSlot(long key, int fp) {
        int idx = mix(key, fp) & mask;
        for (int probes = 0; probes < capacity; probes++) {
            int depth = probes + 1;
            if (state[idx] == STATE_EMPTY) {
                updateFindProbeDepth(depth);
                return -1;
            }
            if (state[idx] == STATE_LIVE && keys[idx] == key && fps[idx] == fp) {
                updateFindProbeDepth(depth);
                return idx;
            }
            if (state[idx] != STATE_EMPTY && keys[idx] == key && fps[idx] != fp) {
                recordGuardMismatch();
            }
            idx = (idx + 1) & mask;
        }
        updateFindProbeDepth(capacity);
        return -1;
    }

    public int findSlotAny(long key, int fp) {
        int idx = mix(key, fp) & mask;
        for (int probes = 0; probes < capacity; probes++) {
            int depth = probes + 1;
            if (state[idx] == STATE_EMPTY) {
                updateFindProbeDepth(depth);
                return -1;
            }
            if (state[idx] != STATE_EMPTY && keys[idx] == key && fps[idx] == fp) { // Phase 4: both must match
                updateFindProbeDepth(depth);
                return idx;
            }
            if (state[idx] != STATE_EMPTY && keys[idx] == key && fps[idx] != fp) {
                recordGuardMismatch();
            }
            idx = (idx + 1) & mask;
        }
        updateFindProbeDepth(capacity);
        return -1;
    }

    /**
     * Full-scan miss attribution used only on anomalous paths. This is intentionally not on the hot path.
     */
    public int classifyLookupMiss(long key, int fp) {
        boolean keyOnlyLive = false;
        boolean keyOnlyTombstone = false;
        for (int i = 0; i < capacity; i++) {
            if (state[i] == STATE_EMPTY || keys[i] != key) {
                continue;
            }
            if (fps[i] == fp) {
                if (state[i] == STATE_LIVE && sizes[i] > 0) {
                    return MISS_EXACT_LIVE;
                }
                return MISS_EXACT_TOMBSTONE;
            }
            if (state[i] == STATE_LIVE && sizes[i] > 0) {
                keyOnlyLive = true;
            } else {
                keyOnlyTombstone = true;
            }
        }
        if (keyOnlyLive) {
            return MISS_FP_MISMATCH_LIVE;
        }
        if (keyOnlyTombstone) {
            return MISS_FP_MISMATCH_TOMBSTONE;
        }
        return MISS_KEY_ABSENT;
    }

    public int insertSlot(long key, int fp) {
        int idx = mix(key, fp) & mask;
        int firstTombstone = -1;
        for (int probes = 0; probes < capacity; probes++) {
            int depth = probes + 1;
            if (state[idx] == STATE_EMPTY) {
                updateInsertProbeDepth(depth);
                return firstTombstone != -1 ? firstTombstone : idx;
            }
            if (state[idx] == STATE_LIVE && keys[idx] == key && fps[idx] == fp) { // Phase 4: both must match
                updateInsertProbeDepth(depth);
                return idx;
            }
            if (state[idx] != STATE_EMPTY && keys[idx] == key && fps[idx] != fp) {
                recordGuardMismatch();
            }
            if (state[idx] == STATE_TOMBSTONE) {
                if (keys[idx] == key && fps[idx] == fp) { // Phase 4: both must match
                    updateInsertProbeDepth(depth);
                    return idx;
                }
                if (firstTombstone == -1) {
                    firstTombstone = idx;
                }
            }
            idx = (idx + 1) & mask;
        }
        if (probeMetricsEnabled) {
            updateInsertProbeDepth(capacity);
            tableFullCount++;
        }
        return -1;
    }

    public boolean isLive(int idx) {
        return idx >= 0 && idx < capacity && state[idx] == STATE_LIVE && sizes[idx] > 0;
    }

    public boolean isUsed(int idx) {
        return idx >= 0 && idx < capacity && state[idx] != STATE_EMPTY;
    }

    public void setEntry(int idx, long key, int fp, int price, int size, boolean isBid) {
        keys[idx] = key;
        fps[idx] = fp;
        prices[idx] = price;
        sizes[idx] = size;
        sides[idx] = (byte) (isBid ? 1 : 0);
        state[idx] = size > 0 ? STATE_LIVE : STATE_TOMBSTONE;
        next[idx] = -1;
        prev[idx] = -1;
        evicted[idx] = false;
    }

    public void markTombstone(int idx) {
        if (idx < 0 || idx >= capacity) {
            return;
        }
        sizes[idx] = 0;
        state[idx] = STATE_TOMBSTONE;
        next[idx] = -1;
        prev[idx] = -1;
        evicted[idx] = false;
    }

    public int capacity() {
        return capacity;
    }

    public int maxInsertProbeDepth() {
        return maxInsertProbeDepth;
    }

    public int maxFindProbeDepth() {
        return maxFindProbeDepth;
    }

    public long tableFullCount() {
        return tableFullCount;
    }

    /** Phase 4 acceptance: number of probes where key64 matched but fp32 did not. Must be zero during replay. */
    public long guardMismatchCount() {
        return guardMismatchCount;
    }

    private void recordGuardMismatch() {
        if (probeMetricsEnabled) {
            guardMismatchCount++;
        }
    }

    private void updateInsertProbeDepth(int depth) {
        if (!probeMetricsEnabled) {
            return;
        }
        if (depth > maxInsertProbeDepth) {
            maxInsertProbeDepth = depth;
        }
    }

    private void updateFindProbeDepth(int depth) {
        if (!probeMetricsEnabled) {
            return;
        }
        if (depth > maxFindProbeDepth) {
            maxFindProbeDepth = depth;
        }
    }

    private int mix(long key, int fp) {
        long x = key ^ 0x9e3779b97f4a7c15L;
        x ^= Integer.toUnsignedLong(fp);
        return (int) mix64(x);
    }

    private long mix64(long z) {
        z ^= z >>> 33;
        z *= 0xff51afd7ed558ccdL;
        z ^= z >>> 33;
        z *= 0xc4ceb9fe1a85ec53L;
        z ^= z >>> 33;
        return z;
    }
}
