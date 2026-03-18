package com.asd.v12_2.core.book;

import com.asd.v12_2.core.integrity.DataIntegrityFsm;

/**
 * Phase 5: Primitive-first Active-Window MBO Book.
 * <p>
 * Full fidelity (queues and per-order data) only within ±K ticks (default 32) of current BBO mid.
 * Orders outside the window are deterministically evicted. Uses {@link OrderTable} with
 * open-addressed arrays (keys64[], fp32[], priceTick[], size[]) and per-level FIFO queues.
 * <p>
 * <b>Deterministic queue simulator:</b>
 * <ul>
 *   <li><b>Size increase</b>: order drops priority to the tail (detach from level, append at tail).</li>
 *   <li><b>Size decrease</b>: order maintains position (in-place size update only).</li>
 *   <li><b>Trade at priceTick</b>: volume decremented from head orders (FIFO); head advanced as orders are fully filled.</li>
 * </ul>
 * No allocations on hot path.
 */
public final class ActiveWindowMboBook {

    /** Phase 5: default active window ±K ticks from BBO mid. */
    public static final int DEFAULT_WINDOW_TICKS = 32;
    private static final int CAPACITY = 1 << 16; // 65536

    private final int windowTicks;
    private final DataIntegrityFsm integrity;
    private final OrderTable table = new OrderTable(CAPACITY);
    private final PriceLevelIndex levels = new PriceLevelIndex(CAPACITY);
    private final QueueLevel[] bidLevels = new QueueLevel[CAPACITY];
    private final QueueLevel[] askLevels = new QueueLevel[CAPACITY];
    private final boolean allowOrphanReplaceUpsert;
    private final Stats stats = new Stats();

    // Window enforcement tracking
    private int currentMid = Integer.MIN_VALUE;
    private int windowLowerBound = Integer.MIN_VALUE;
    private int windowUpperBound = Integer.MAX_VALUE;
    private long liveCount;
    private long occupiedSlots;
    private long tradesOutsideWindow;
    private long ordersEvictedOutsideWindow;

    public ActiveWindowMboBook() {
        this(DEFAULT_WINDOW_TICKS, null, true);
    }

    public ActiveWindowMboBook(int windowTicks) {
        this(windowTicks, null, true);
    }

    public ActiveWindowMboBook(int windowTicks, DataIntegrityFsm integrity) {
        this(windowTicks, integrity, true);
    }

    public ActiveWindowMboBook(int windowTicks, DataIntegrityFsm integrity, boolean allowOrphanReplaceUpsert) {
        this.windowTicks = windowTicks;
        this.integrity = integrity;
        this.allowOrphanReplaceUpsert = allowOrphanReplaceUpsert;
        for (int i = 0; i < CAPACITY; i++) {
            bidLevels[i] = new QueueLevel();
            askLevels[i] = new QueueLevel();
        }
        clear();
    }

    public void clear() {
        table.clear();
        levels.clear();
        for (int i = 0; i < CAPACITY; i++) {
            bidLevels[i].clear();
            askLevels[i].clear();
        }
        liveCount = 0;
        occupiedSlots = 0;
        currentMid = Integer.MIN_VALUE;
        windowLowerBound = Integer.MIN_VALUE;
        windowUpperBound = Integer.MAX_VALUE;
        stats.reset();
    }

    /** Compatibility view of a resting order. */
    public static final class EntryView {
        public long key;
        public int fp;
        public int price;
        public int size;
        public boolean isBid;
    }

    /**
     * Add or update order. New orders are appended to the tail of the price level (FIFO).
     * Phase 5: Uses OrderTable (key64, fp32, priceTick, size) and queue level for deterministic ordering.
     */
    public boolean onOrder(long key, int fp, int price, int size, boolean isBid) {
        if (size == 0) {
            return false;
        }
        if (size < 0) {
            signalNegativeSize();
            return false;
        }

        int idx = table.findSlot(key, fp);
        boolean wasUsed = false;
        boolean wasLive = false;
        int oldPrice = 0;
        boolean oldSide = false;

        if (idx >= 0) {
            wasUsed = table.isUsed(idx);
            wasLive = table.isLive(idx);
            oldPrice = table.prices[idx];
            oldSide = table.sides[idx] == 1;

            if (wasLive) {
                int oldLevelIdx = levels.findLevel(oldSide, oldPrice);
                if (oldLevelIdx >= 0) {
                    QueueLevel oldLevel = oldSide ? bidLevels[oldLevelIdx] : askLevels[oldLevelIdx];
                    oldLevel.detach(idx, table);
                    if (oldLevel.isEmpty()) {
                        levels.removeLevel(oldSide, oldLevelIdx);
                    }
                }
            }
        } else {
            idx = table.insertSlot(key, fp);
            if (idx < 0) {
                return false;
            }
            wasUsed = table.isUsed(idx);
        }

        table.setEntry(idx, key, fp, price, size, isBid);
        if (!wasUsed) {
            occupiedSlots++;
        }
        if (!wasLive) {
            liveCount++;
        }

        int levelIdx = levels.ensureLevel(isBid, price);
        QueueLevel level = isBid ? bidLevels[levelIdx] : askLevels[levelIdx];
        level.append(idx, table);

        checkCrossedBook();
        enforceWindow();
        return true;
    }

    /**
     * Replace order. Phase 5 deterministic queue: size increase → drop to tail; size decrease → maintain position.
     */
    public boolean replace(long key, int fp, int price, int newSize, byte side) {
        int idx = table.findSlotAny(key, fp);

        if (idx < 0) {
            if (!allowOrphanReplaceUpsert) {
                signalOrphanUpdate();
                return false;
            }
            if (newSize <= 0) {
                return true;
            }
            int insertIdx = table.insertSlot(key, fp);
            if (insertIdx < 0) {
                return false;
            }
            boolean sideKnown = side == 1 || side == 0;
            boolean newSideBid = sideKnown ? side == 1 : inferSide(price);
            table.setEntry(insertIdx, key, fp, price, newSize, newSideBid);
            liveCount++;
            int levelIdx = levels.ensureLevel(newSideBid, price);
            QueueLevel level = newSideBid ? bidLevels[levelIdx] : askLevels[levelIdx];
            level.append(insertIdx, table);
            signalOrphanUpsert();
            checkCrossedBook();
            enforceWindow();
            return true;
        }

        if (table.evicted[idx]) {
            stats.ignoredReplaceForEvictedOrder++;
            return false;
        }

        if (newSize < 0) {
            signalNegativeSize();
            return false;
        }

        if (newSize == 0) {
            return onCancel(key, fp);
        }

        // Resurrecting a dead entry
        if (table.state[idx] == OrderTable.STATE_TOMBSTONE || table.sizes[idx] <= 0) {
            boolean sideKnown = side == 1 || side == 0;
            boolean newSideBid = sideKnown ? side == 1 : table.sides[idx] == 1;
            table.setEntry(idx, key, fp, price, newSize, newSideBid);
            liveCount++;
            int levelIdx = levels.ensureLevel(newSideBid, price);
            QueueLevel level = newSideBid ? bidLevels[levelIdx] : askLevels[levelIdx];
            level.append(idx, table);
            checkCrossedBook();
            enforceWindow();
            return true;
        }

        // Active order: check priority loss conditions
        boolean sideKnown = side == 1 || side == 0;
        boolean oldSideBid = table.sides[idx] == 1;
        boolean newSideBid = sideKnown ? side == 1 : oldSideBid;
        int oldPrice = table.prices[idx];
        int oldSize = table.sizes[idx];
        boolean sideChanged = newSideBid != oldSideBid;
        boolean priceChanged = oldPrice != price;
        // Phase 5: size increase → drop to tail; size decrease (or same) → maintain position
        boolean sizeIncreased = newSize > oldSize;
        boolean losesPriority = priceChanged || sizeIncreased || sideChanged;

        if (losesPriority) {
            // Detach from old level and append at tail of (same or new) level
            int oldLevelIdx = levels.findLevel(oldSideBid, oldPrice);
            if (oldLevelIdx >= 0) {
                QueueLevel oldLevel = oldSideBid ? bidLevels[oldLevelIdx] : askLevels[oldLevelIdx];
                oldLevel.detach(idx, table);
                if (oldLevel.isEmpty()) {
                    levels.removeLevel(oldSideBid, oldLevelIdx);
                }
            }
            table.setEntry(idx, key, fp, price, newSize, newSideBid);
            int newLevelIdx = levels.ensureLevel(newSideBid, price);
            QueueLevel newLevel = newSideBid ? bidLevels[newLevelIdx] : askLevels[newLevelIdx];
            newLevel.append(idx, table);  // Tail placement
        } else {
            // Size decrease or same size: maintain position
            table.sizes[idx] = newSize;
            if (sideChanged) {
                table.sides[idx] = (byte) (newSideBid ? 1 : 0);
            }
        }

        checkCrossedBook();
        enforceWindow();
        return true;
    }

    /**
     * Cancel order. Converts to tombstone.
     */
    public boolean onCancel(long key, int fp) {
        int idx = table.findSlotAny(key, fp);
        if (idx < 0) {
            signalOrphanUpdate();
            return false;
        }

        if (table.evicted[idx]) {
            stats.ignoredCancelForEvictedOrder++;
            return false;
        }

        if (table.state[idx] == OrderTable.STATE_TOMBSTONE || table.sizes[idx] <= 0) {
            return true;
        }

        if (table.sizes[idx] > 0) {
            liveCount--;
        }

        boolean isBid = table.sides[idx] == 1;
        int price = table.prices[idx];
        int levelIdx = levels.findLevel(isBid, price);
        if (levelIdx >= 0) {
            QueueLevel level = isBid ? bidLevels[levelIdx] : askLevels[levelIdx];
            level.detach(idx, table);
            if (level.isEmpty()) {
                levels.removeLevel(isBid, levelIdx);
            }
        }

        table.markTombstone(idx);
        enforceWindow();
        return true;
    }

    public boolean cancel(long key, int fp, long exchTs) {
        return onCancel(key, fp);
    }

    /**
     * Trade at priceTick: decrement volume from head orders (FIFO). Phase 5 deterministic queue simulator.
     * Returns remaining (unmatched) size; trades outside ±K window are not matched and counted in tradesOutsideWindow.
     */
    public int onTrade(int price, int size, boolean bidAggressor) {
        if (size == 0) {
            return 0;
        }
        if (size < 0) {
            signalNegativeSize();
            return size;
        }

        // Check window boundary
        if (windowTicks > 0 && currentMid != Integer.MIN_VALUE) {
            int diff = price - currentMid;
            if (Math.abs(diff) > windowTicks) {
                tradesOutsideWindow++;
                return size;  // Return full size as unmatched
            }
        }

        boolean restingBid = !bidAggressor;
        int levelIdx = levels.findLevel(restingBid, price);
        if (levelIdx < 0) {
            return size;  // No level at this price
        }

        QueueLevel level = restingBid ? bidLevels[levelIdx] : askLevels[levelIdx];
        int head = level.advanceHead(table);
        int remaining = size;
        boolean matched = false;

        while (head >= 0 && remaining > 0) {
            matched = true;
            int avail = table.sizes[head];
            int take = Math.min(avail, remaining);
            table.sizes[head] = avail - take;
            remaining -= take;

            if (table.sizes[head] <= 0) {
                liveCount--;
                int dead = head;
                head = level.advanceHead(table);
                table.markTombstone(dead);
            } else {
                break;
            }
        }

        if (!matched) {
            remaining = size;
        }

        if (level.isEmpty()) {
            levels.removeLevel(restingBid, levelIdx);
        }

        checkCrossedBook();
        enforceWindow();
        return remaining;
    }

    public int trade(int price, int size, boolean bidAggressorResting) {
        return onTrade(price, size, bidAggressorResting);
    }

    public int bestBid() {
        return levels.bestBid();
    }

    public int bestAsk() {
        return levels.bestAsk();
    }

    public boolean send(long key, int fp, boolean isBid, int price, int size, long exchTs) {
        return onOrder(key, fp, price, size, isBid);
    }

    public boolean replace(long key, int fp, int price, int size, long exchTs, byte side) {
        return replace(key, fp, price, size, side);
    }

    public boolean load(long key, int fp, EntryView out) {
        int idx = table.findSlot(key, fp);
        if (idx < 0 || table.sizes[idx] <= 0) {
            return false;
        }
        if (out != null) {
            out.key = table.keys[idx];
            out.fp = table.fps[idx];
            out.price = table.prices[idx];
            out.size = table.sizes[idx];
            out.isBid = table.sides[idx] == 1;
        }
        return true;
    }

    public int depthAt(boolean isBid, int price) {
        int levelIdx = levels.findLevel(isBid, price);
        if (levelIdx < 0) {
            return 0;
        }
        QueueLevel level = isBid ? bidLevels[levelIdx] : askLevels[levelIdx];
        int total = 0;
        int idx = level.head();
        while (idx != -1) {
            if (table.sizes[idx] > 0) {
                total += table.sizes[idx];
            }
            idx = table.next[idx];
        }
        return total;
    }

    /**
     * Phase 5: Enforce active window ±K ticks from BBO mid.
     * Evicts all orders outside [mid - K, mid + K].
     */
    public void enforceWindow() {
        if (windowTicks <= 0) {
            return;
        }

        int mid = computeMid();
        if (mid == Integer.MIN_VALUE) {
            currentMid = Integer.MIN_VALUE;
            windowLowerBound = Integer.MIN_VALUE;
            windowUpperBound = Integer.MAX_VALUE;
            return;
        }

        // Update window bounds
        int newLower = mid - windowTicks;
        int newUpper = mid + windowTicks;

        // Update bounds and evict if window changed
        if (mid != currentMid || newLower != windowLowerBound || newUpper != windowUpperBound) {
            currentMid = mid;
            windowLowerBound = newLower;
            windowUpperBound = newUpper;
            evictOutsideWindow(newLower, newUpper);
        }
    }

    /**
     * Interval tick: recompute window and enforce.
     */
    public void onIntervalTick() {
        enforceWindow();
    }

    /**
     * Phase 5: Evict orders outside [lower, upper] bounds.
     * Tracks eviction count for statistics.
     */
    private void evictOutsideWindow(int lower, int upper) {
        evictOutsideWindowSide(true, lower, upper);
        evictOutsideWindowSide(false, lower, upper);
    }

    private void evictOutsideWindowSide(boolean isBid, int lower, int upper) {
        for (int i = 0; i < levels.capacity(); i++) {
            if (!levels.isUsed(isBid, i)) {
                continue;
            }
            int price = levels.priceAt(isBid, i);
            if (price >= lower && price <= upper) {
                continue;  // Within window
            }

            // Outside window: evict all orders at this level
            QueueLevel level = isBid ? bidLevels[i] : askLevels[i];
            int idx = level.head();
            while (idx != -1) {
                int nextIdx = table.next[idx];
                if (table.sizes[idx] > 0) {
                    liveCount--;
                    ordersEvictedOutsideWindow++;
                }
                table.markTombstone(idx);
                table.evicted[idx] = true;
                idx = nextIdx;
            }
            level.clear();
            levels.removeLevel(isBid, i);
        }
    }

    public boolean wasEvicted(long key, int fp) {
        int idx = table.insertSlot(key, fp);
        if (idx >= 0 && table.keys[idx] == key && table.fps[idx] == fp) {
            return table.evicted[idx];
        }
        for (int i = 0; i < table.capacity(); i++) {
            if (table.state[i] != OrderTable.STATE_EMPTY && table.keys[i] == key && table.fps[i] == fp) {
                return table.evicted[i];
            }
        }
        return false;
    }

    public int volumeAtPrice(int price) {
        int total = depthAt(true, price) + depthAt(false, price);
        return total;
    }

    public int getVolumeAtPrice(int price) {
        return volumeAtPrice(price);
    }

    public long size() {
        return liveCount;
    }

    public long tradesOutsideWindow() {
        return tradesOutsideWindow;
    }

    public long ordersEvictedOutsideWindow() {
        return ordersEvictedOutsideWindow;
    }

    public int windowLower() {
        return windowLowerBound;
    }

    public int windowUpper() {
        return windowUpperBound;
    }

    public int currentMid() {
        return currentMid;
    }

    public int maxInsertProbeDepth() {
        return table.maxInsertProbeDepth();
    }

    public int maxFindProbeDepth() {
        return table.maxFindProbeDepth();
    }

    public long tableFullCount() {
        return table.tableFullCount();
    }

    public Stats stats() {
        return stats;
    }

    private int computeMid() {
        int bestBid = levels.bestBid();
        int bestAsk = levels.bestAsk();
        if (bestBid != Integer.MIN_VALUE && bestAsk != Integer.MAX_VALUE) {
            return (bestBid + bestAsk) >>> 1;
        }
        if (bestBid != Integer.MIN_VALUE) {
            return bestBid;
        }
        if (bestAsk != Integer.MAX_VALUE) {
            return bestAsk;
        }
        return Integer.MIN_VALUE;
    }

    private void checkCrossedBook() {
        if (integrity == null) {
            return;
        }
        int bestBid = levels.bestBid();
        int bestAsk = levels.bestAsk();
        if (bestBid != Integer.MIN_VALUE && bestAsk != Integer.MAX_VALUE && bestBid >= bestAsk) {
            integrity.onCrossedBook();
        }
    }

    private void signalOrphanUpdate() {
        if (integrity != null) {
            integrity.onOrphanUpdate();
        }
    }

    private void signalOrphanUpsert() {
        if (integrity != null) {
            integrity.onOrphanUpsert();
        }
    }

    private boolean inferSide(int price) {
        if (currentMid == Integer.MIN_VALUE) {
            return true;
        }
        return price <= currentMid;
    }

    private void signalNegativeSize() {
        if (integrity != null) {
            integrity.onNegativeSize();
        }
    }

    public static final class Stats {
        public long ignoredCancelForEvictedOrder;
        public long ignoredReplaceForEvictedOrder;

        private void reset() {
            ignoredCancelForEvictedOrder = 0L;
            ignoredReplaceForEvictedOrder = 0L;
        }
    }
}
