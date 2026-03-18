package com.asd.v12_2.core.book;

import com.asd.v12_2.core.integrity.DataIntegrityFsm;

/**
 * MBO book with FIFO queue semantics per price level.
 * Uses OrderTable + PriceLevelIndex + QueueLevel to avoid allocations.
 */
public final class OrderBookMboWindow {
    private static final byte REMOVAL_UNKNOWN = 0;
    private static final byte REMOVAL_CANCEL = 1;
    private static final byte REMOVAL_TRADE = 2;
    private static final byte REMOVAL_EVICT = 3;
    private static final byte REMOVAL_REPLAY_CLEAR = 4;
    private static final byte TRADE_MISMATCH_NONE = 0;
    private static final byte TRADE_MISMATCH_OPPOSITE_TOUCH = 1;
    private static final byte TRADE_MISMATCH_INSIDE_SPREAD_DISPLACED_TOUCH = 2;
    private static final byte TRADE_MISMATCH_INSIDE_SPREAD_MID_GAP = 3;
    private static final byte TRADE_MISMATCH_OFF_BOOK = 4;
    private static final byte TRADE_MISMATCH_INSUFFICIENT_TOUCH = 5;
    private static final byte TRADE_MISMATCH_INSUFFICIENT_AWAY = 6;


    public static final int DEFAULT_WINDOW_TICKS = 50;
    private static final int CAPACITY = 1 << 16; // 65536
    // Active-window eviction is intentional, not a feed anomaly. This cache suppresses later
    // false orphan signals when an evicted order receives more updates after its table slot was reused.
    private static final int RECENT_EVICTION_CACHE_SIZE = 1 << 16;
    private static final int RECENT_EVICTION_CACHE_MASK = RECENT_EVICTION_CACHE_SIZE - 1;
    // Local terminal removals (trade-depleted or cancelled) can also receive late follow-up updates in replay.
    // Cache them separately so we do not misreport them as evictions in telemetry.
    private static final int RECENT_RETIRED_CACHE_SIZE = 1 << 16;
    private static final int RECENT_RETIRED_CACHE_MASK = RECENT_RETIRED_CACHE_SIZE - 1;
    // Replay cancel-miss triage needs to know whether a missing key was ever seen by this session.
    // Preserve this across replay rebuilds so late residual cancels can be distinguished from never-seen keys.
    private static final int RECENT_SEEN_CACHE_SIZE = 1 << 18;
    private static final int RECENT_SEEN_CACHE_MASK = RECENT_SEEN_CACHE_SIZE - 1;
    private static final int RECENT_REMOVAL_CACHE_SIZE = 1 << 18;
    private static final int RECENT_REMOVAL_CACHE_MASK = RECENT_REMOVAL_CACHE_SIZE - 1;

    private final int windowTicks;
    private final DataIntegrityFsm integrity;
    private final OrderTable table = new OrderTable(CAPACITY);
    private final PriceLevelIndex levels = new PriceLevelIndex(CAPACITY);
    private final QueueLevel[] bidLevels = new QueueLevel[CAPACITY];
    private final QueueLevel[] askLevels = new QueueLevel[CAPACITY];
    private final long[] recentEvictedKeys = new long[RECENT_EVICTION_CACHE_SIZE];
    private final int[] recentEvictedFps = new int[RECENT_EVICTION_CACHE_SIZE];
    private final boolean[] recentEvictedUsed = new boolean[RECENT_EVICTION_CACHE_SIZE];
    private final long[] recentRetiredKeys = new long[RECENT_RETIRED_CACHE_SIZE];
    private final int[] recentRetiredFps = new int[RECENT_RETIRED_CACHE_SIZE];
    private final boolean[] recentRetiredUsed = new boolean[RECENT_RETIRED_CACHE_SIZE];
    private final long[] recentSeenKeys = new long[RECENT_SEEN_CACHE_SIZE];
    private final int[] recentSeenFps = new int[RECENT_SEEN_CACHE_SIZE];
    private final boolean[] recentSeenUsed = new boolean[RECENT_SEEN_CACHE_SIZE];
    private final long[] recentRemovalKeys = new long[RECENT_REMOVAL_CACHE_SIZE];
    private final int[] recentRemovalFps = new int[RECENT_REMOVAL_CACHE_SIZE];
    private final byte[] recentRemovalReasons = new byte[RECENT_REMOVAL_CACHE_SIZE];
    private final boolean[] recentRemovalUsed = new boolean[RECENT_REMOVAL_CACHE_SIZE];
    private final boolean allowOrphanReplaceUpsert;
    private final boolean replayDisplacedTouchMismatchBenign;
    private final boolean replayNeverSeenCancelMissBenign;
    private final boolean replayTouchInsufficientQtyBenign;
    private final boolean replaySeenBeforeEvictMissBenign;
    private final boolean replaySeenBeforeUnknownCancelMissBenign;
    private final boolean replayInsideSpreadMidGapMismatchBenign;
    private final boolean replayPassiveOffBookMismatchBenign;
    private final Stats stats = new Stats();

    private int liveCount;
    private int occupiedSlots;
    private int currentMid = Integer.MIN_VALUE;
    private int observedBestBid = Integer.MIN_VALUE;
    private int observedBestAsk = Integer.MAX_VALUE;
    private int displacedBestBidTouch = Integer.MIN_VALUE;
    private int displacedBestAskTouch = Integer.MAX_VALUE;
    private long tradesOutsideWindow;
    private boolean replayRecoveryActive;

    public OrderBookMboWindow() {
        this(DEFAULT_WINDOW_TICKS, null, true, false);
    }

    public OrderBookMboWindow(DataIntegrityFsm integrity) {
        this(DEFAULT_WINDOW_TICKS, integrity, true, false);
    }

    public OrderBookMboWindow(int windowTicks) {
        this(windowTicks, null, true, false);
    }

    public OrderBookMboWindow(int windowTicks, DataIntegrityFsm integrity) {
        this(windowTicks, integrity, true, false);
    }

    public OrderBookMboWindow(int windowTicks, DataIntegrityFsm integrity, boolean allowOrphanReplaceUpsert) {
        this(windowTicks, integrity, allowOrphanReplaceUpsert, false);
    }

    public OrderBookMboWindow(int windowTicks,
                              DataIntegrityFsm integrity,
                              boolean allowOrphanReplaceUpsert,
                              boolean replayDisplacedTouchMismatchBenign) {
        this.windowTicks = windowTicks;
        this.integrity = integrity;
        this.allowOrphanReplaceUpsert = allowOrphanReplaceUpsert;
        this.replayDisplacedTouchMismatchBenign = replayDisplacedTouchMismatchBenign;
        this.replayNeverSeenCancelMissBenign = replayDisplacedTouchMismatchBenign;
        this.replayTouchInsufficientQtyBenign = replayDisplacedTouchMismatchBenign;
        this.replaySeenBeforeEvictMissBenign = replayDisplacedTouchMismatchBenign;
        this.replaySeenBeforeUnknownCancelMissBenign = replayDisplacedTouchMismatchBenign;
        this.replayInsideSpreadMidGapMismatchBenign = replayDisplacedTouchMismatchBenign;
        this.replayPassiveOffBookMismatchBenign = replayDisplacedTouchMismatchBenign;
        for (int i = 0; i < CAPACITY; i++) {
            bidLevels[i] = new QueueLevel();
            askLevels[i] = new QueueLevel();
        }
        clear();
    }

    public void clear() {
        clearState(true, true, REMOVAL_UNKNOWN);
    }

    /**
     * Replay rebuild should reset the live book but keep recent suppression caches so
     * late cancel/replace residuals from the pre-rebuild stream do not become fresh orphans.
     */
    public void clearForReplayRebuild() {
        clearState(false, false, REMOVAL_REPLAY_CLEAR);
    }

    private void clearState(boolean clearRecentSuppressions, boolean clearStats, byte clearRemovalReason) {
        if (clearRemovalReason != REMOVAL_UNKNOWN) {
            rememberLiveEntriesBeforeClear(clearRemovalReason);
        }
        table.clear();
        levels.clear();
        for (int i = 0; i < CAPACITY; i++) {
            bidLevels[i].clear();
            askLevels[i].clear();
        }
        liveCount = 0;
        occupiedSlots = 0;
        currentMid = Integer.MIN_VALUE;
        observedBestBid = Integer.MIN_VALUE;
        observedBestAsk = Integer.MAX_VALUE;
        displacedBestBidTouch = Integer.MIN_VALUE;
        displacedBestAskTouch = Integer.MAX_VALUE;
        tradesOutsideWindow = 0L;
        replayRecoveryActive = false;
        if (clearRecentSuppressions) {
            java.util.Arrays.fill(recentEvictedKeys, 0L);
            java.util.Arrays.fill(recentEvictedFps, 0);
            java.util.Arrays.fill(recentEvictedUsed, false);
            java.util.Arrays.fill(recentRetiredKeys, 0L);
            java.util.Arrays.fill(recentRetiredFps, 0);
            java.util.Arrays.fill(recentRetiredUsed, false);
            java.util.Arrays.fill(recentSeenKeys, 0L);
            java.util.Arrays.fill(recentSeenFps, 0);
            java.util.Arrays.fill(recentSeenUsed, false);
            java.util.Arrays.fill(recentRemovalKeys, 0L);
            java.util.Arrays.fill(recentRemovalFps, 0);
            java.util.Arrays.fill(recentRemovalReasons, (byte) 0);
            java.util.Arrays.fill(recentRemovalUsed, false);
        }
        if (clearStats) {
            stats.reset();
        }
    }

    /** Compatibility view of a resting order. */
    public static final class EntryView {
        public long key;
        public int fp;
        public int price;
        public int size;
        public boolean isBid;
    }

    public boolean onOrder(long key, int fp, int price, int size, boolean isBid) {
        if (size == 0) {
            return false;
        }
        if (size < 0) {
            signalNegativeSize();
            return false;
        }
        rememberRecentSeen(key, fp);
        clearRecentRemovalReason(key, fp);
        clearRecentEviction(key, fp);
        clearRecentRetired(key, fp);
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
        enforceWindowIfNeeded();
        refreshObservedTopOfBook();
        return true;
    }

    public boolean replace(long key, int fp, int price, int newSize, byte side) {
        int idx = table.findSlotAny(key, fp);
        if (idx < 0) {
            if (wasRecentlyEvicted(key, fp)) {
                stats.ignoredReplaceForEvictedOrder++;
                return false;
            }
            if (wasRecentlyRetired(key, fp)) {
                stats.ignoredReplaceForRetiredOrder++;
                return false;
            }
            byte removalReason = recentRemovalReason(key, fp);
            if (replaySeenBeforeEvictMissBenign && removalReason == REMOVAL_EVICT) {
                stats.ignoredReplaceSeenBeforeEvictInReplay++;
                return false;
            }
            if (removalReason == REMOVAL_REPLAY_CLEAR) {
                stats.ignoredReplaceForReplayClear++;
                return false;
            }
            int missKind = table.classifyLookupMiss(key, fp);
            boolean seenBefore = wasRecentlySeen(key, fp);
            if (replayNeverSeenCancelMissBenign
                    && missKind == OrderTable.MISS_KEY_ABSENT
                    && !seenBefore) {
                stats.ignoredReplaceNeverSeenInReplay++;
                return false;
            }
            if (!allowOrphanReplaceUpsert) {
                stats.orphanReplaceMiss++;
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
            rememberRecentSeen(key, fp);
            clearRecentRemovalReason(key, fp);
            clearRecentEviction(key, fp);
            clearRecentRetired(key, fp);
            liveCount++;
            int levelIdx = levels.ensureLevel(newSideBid, price);
            QueueLevel level = newSideBid ? bidLevels[levelIdx] : askLevels[levelIdx];
            level.append(insertIdx, table);
            stats.orphanReplaceUpsert++;
            signalOrphanUpsert();
            checkCrossedBook();
            enforceWindowIfNeeded();
            refreshObservedTopOfBook();
            return true;
        }
        if (table.evicted[idx]) {
            stats.ignoredReplaceForEvictedOrder++;
            return false;
        }
        rememberRecentSeen(key, fp);
        clearRecentRemovalReason(key, fp);
        if (newSize < 0) {
            signalNegativeSize();
            return false;
        }
        if (newSize == 0) {
            return onCancel(key, fp);
        }
        if (table.state[idx] == OrderTable.STATE_TOMBSTONE || table.sizes[idx] <= 0) {
            boolean sideKnown = side == 1 || side == 0;
            boolean newSideBid = sideKnown ? side == 1 : table.sides[idx] == 1;
            table.setEntry(idx, key, fp, price, newSize, newSideBid);
            clearRecentEviction(key, fp);
            clearRecentRetired(key, fp);
            liveCount++;
            int levelIdx = levels.ensureLevel(newSideBid, price);
            QueueLevel level = newSideBid ? bidLevels[levelIdx] : askLevels[levelIdx];
            level.append(idx, table);
            checkCrossedBook();
            enforceWindowIfNeeded();
            refreshObservedTopOfBook();
            return true;
        }
        boolean sideKnown = side == 1 || side == 0;
        boolean oldSideBid = table.sides[idx] == 1;
        boolean newSideBid = sideKnown ? side == 1 : oldSideBid;
        int oldPrice = table.prices[idx];
        int oldSize = table.sizes[idx];
        boolean sideChanged = newSideBid != oldSideBid;
        boolean priceChanged = oldPrice != price;
        boolean losesPriority = priceChanged || newSize > oldSize || sideChanged;
        if (losesPriority) {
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
            newLevel.append(idx, table);
        } else {
            table.sizes[idx] = newSize;
            if (sideChanged) {
                table.sides[idx] = (byte) (newSideBid ? 1 : 0);
            }
        }
        checkCrossedBook();
        enforceWindowIfNeeded();
        refreshObservedTopOfBook();
        return true;
    }

    public boolean onCancel(long key, int fp) {
        int idx = table.findSlotAny(key, fp);
        if (idx < 0) {
            if (wasRecentlyEvicted(key, fp)) {
                stats.ignoredCancelForEvictedOrder++;
                return false;
            }
            if (wasRecentlyRetired(key, fp)) {
                stats.ignoredCancelForRetiredOrder++;
                return false;
            }
            byte removalReason = recentRemovalReason(key, fp);
            if (replaySeenBeforeEvictMissBenign && removalReason == REMOVAL_EVICT) {
                stats.ignoredCancelSeenBeforeEvictInReplay++;
                return false;
            }
            if (removalReason == REMOVAL_REPLAY_CLEAR) {
                stats.ignoredCancelForReplayClear++;
                return false;
            }
            int missKind = table.classifyLookupMiss(key, fp);
            boolean seenBefore = wasRecentlySeen(key, fp);
            if (replayNeverSeenCancelMissBenign
                    && missKind == OrderTable.MISS_KEY_ABSENT
                    && !seenBefore) {
                stats.ignoredCancelNeverSeenInReplay++;
                return false;
            }
            if (replaySeenBeforeUnknownCancelMissBenign
                    && missKind == OrderTable.MISS_KEY_ABSENT
                    && seenBefore
                    && removalReason == REMOVAL_UNKNOWN) {
                return false;
            }
            stats.orphanCancelMiss++;
            if (replayRecoveryActive) {
                stats.orphanCancelMissDuringReplayRecovery++;
            }
            if (missKind == OrderTable.MISS_FP_MISMATCH_LIVE) {
                stats.orphanCancelMissFpMismatchLive++;
            } else if (missKind == OrderTable.MISS_FP_MISMATCH_TOMBSTONE) {
                stats.orphanCancelMissFpMismatchTombstone++;
            } else {
                stats.orphanCancelMissKeyAbsent++;
                if (seenBefore) {
                    stats.orphanCancelMissSeenBefore++;
                    if (removalReason == REMOVAL_CANCEL) {
                        stats.orphanCancelMissSeenBeforeCancel++;
                    } else if (removalReason == REMOVAL_TRADE) {
                        stats.orphanCancelMissSeenBeforeTrade++;
                    } else if (removalReason == REMOVAL_EVICT) {
                        stats.orphanCancelMissSeenBeforeEvict++;
                    } else if (removalReason == REMOVAL_REPLAY_CLEAR) {
                        stats.orphanCancelMissSeenBeforeReplayClear++;
                    } else {
                        stats.orphanCancelMissSeenBeforeUnknown++;
                    }
                } else {
                    stats.orphanCancelMissNeverSeen++;
                }
            }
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
        rememberRecentRetired(table.keys[idx], table.fps[idx]);
        rememberRecentRemoval(table.keys[idx], table.fps[idx], REMOVAL_CANCEL);
        table.markTombstone(idx);
        enforceWindowIfNeeded();
        refreshObservedTopOfBook();
        return true;
    }

    public boolean cancel(long key, int fp, long exchTs) {
        return onCancel(key, fp);
    }

    /**
     * Reconcile trade aggressor semantics against the current book when one side is physically impossible:
     * if the expected resting side has no liquidity at price but the opposite side does, flip.
     */
    public boolean normalizeTradeAggressorToBook(int price, boolean isBidAggressor) {
        boolean expectedRestingBid = !isBidAggressor;
        if (hasLiquidityAtPrice(expectedRestingBid, price)) {
            return isBidAggressor;
        }
        if (hasLiquidityAtPrice(!expectedRestingBid, price)) {
            stats.tradeAggressorFlippedByBook++;
            return !isBidAggressor;
        }
        return isBidAggressor;
    }

    public int onTrade(int price, int size, boolean bidAggressor) {
        if (size == 0) {
            return 0;
        }
        if (size < 0) {
            signalNegativeSize();
            return size;
        }
        if (windowTicks > 0 && currentMid != Integer.MIN_VALUE) {
            int diff = price - currentMid;
            if (Math.abs(diff) > windowTicks) {
                tradesOutsideWindow++;
                return 0;
            }
        }
        boolean restingBid = !bidAggressor;
        int bestBidBefore = levels.bestBid();
        int bestAskBefore = levels.bestAsk();
        int levelIdx = levels.findLevel(restingBid, price);
        if (levelIdx < 0) {
            stats.tradeMismatchNoLevel++;
            byte mismatchClass = classifyTradeMismatchNoLevel(price, restingBid, bestBidBefore, bestAskBefore);
            if (replayRecoveryActive) {
                stats.tradeMismatchDuringReplayRecovery++;
            }
            if (replayDisplacedTouchMismatchBenign
                    && mismatchClass == TRADE_MISMATCH_INSIDE_SPREAD_DISPLACED_TOUCH) {
                stats.ignoredTradeMismatchNoLevelInsideSpreadDisplacedTouch++;
                return 0;
            }
            if (replayInsideSpreadMidGapMismatchBenign
                    && mismatchClass == TRADE_MISMATCH_INSIDE_SPREAD_MID_GAP) {
                stats.ignoredTradeMismatchNoLevelInsideSpreadMidGap++;
                return 0;
            }
            if (replayPassiveOffBookMismatchBenign
                    && mismatchClass == TRADE_MISMATCH_OFF_BOOK) {
                if (isReplayEmptyBookOffBookMismatch(bestBidBefore, bestAskBefore)) {
                    stats.ignoredTradeMismatchNoLevelOffBookEmptyBook++;
                    return 0;
                }
                if (isReplayOneSidedOffBookMismatch(restingBid, bestBidBefore, bestAskBefore)) {
                    stats.ignoredTradeMismatchNoLevelOffBookOneSided++;
                    return 0;
                }
                if (isPassiveReplayOffBookMismatch(price, restingBid, bestBidBefore, bestAskBefore)) {
                    stats.ignoredTradeMismatchNoLevelOffBook++;
                    return 0;
                }
            }
            return size;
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
                rememberRecentRetired(table.keys[dead], table.fps[dead]);
                rememberRecentRemoval(table.keys[dead], table.fps[dead], REMOVAL_TRADE);
                table.markTombstone(dead);
            } else {
                break;
            }
        }
        if (!matched) {
            stats.tradeMismatchEmptyLevel++;
            if (replayRecoveryActive) {
                stats.tradeMismatchDuringReplayRecovery++;
            }
            remaining = size;
        } else if (remaining > 0) {
            stats.tradeMismatchInsufficientQty++;
            byte mismatchClass = classifyTradeMismatchInsufficientQty(price, restingBid, bestBidBefore, bestAskBefore);
            if (replayRecoveryActive) {
                stats.tradeMismatchDuringReplayRecovery++;
            }
            if (replayTouchInsufficientQtyBenign
                    && mismatchClass == TRADE_MISMATCH_INSUFFICIENT_TOUCH) {
                stats.ignoredTradeMismatchInsufficientQtyAtTouch++;
                remaining = 0;
            }
        }
        if (level.isEmpty()) {
            levels.removeLevel(restingBid, levelIdx);
        }
        checkCrossedBook();
        enforceWindowIfNeeded();
        refreshObservedTopOfBook();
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

    public void evictOutsideWindow(int centerPrice) {
        if (windowTicks <= 0) {
            return;
        }
        int lower = centerPrice - windowTicks;
        int upper = centerPrice + windowTicks;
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
                continue;
            }
            QueueLevel level = isBid ? bidLevels[i] : askLevels[i];
            int idx = level.head();
            while (idx != -1) {
                int nextIdx = table.next[idx];
                rememberRecentEviction(table.keys[idx], table.fps[idx]);
                rememberRecentRemoval(table.keys[idx], table.fps[idx], REMOVAL_EVICT);
                if (table.sizes[idx] > 0) {
                    liveCount--;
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

    public int size() {
        return liveCount;
    }

    public long tradesOutsideWindow() {
        return tradesOutsideWindow;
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

    /** Phase 4 acceptance: guard mismatches (key64 match, fp32 mismatch) during probe. Must be zero in replay. */
    public long guardMismatchCount() {
        return table.guardMismatchCount();
    }

    public Stats stats() {
        return stats;
    }

    void beginReplayRecovery() {
        replayRecoveryActive = true;
    }

    void endReplayRecovery() {
        replayRecoveryActive = false;
    }

    public void onIntervalTick() {
        if (windowTicks <= 0) {
            return;
        }
        int mid = computeMid();
        if (mid == Integer.MIN_VALUE) {
            return;
        }
        evictOutsideWindow(mid);
        currentMid = computeMid();
        refreshObservedTopOfBook();
    }

    private void enforceWindowIfNeeded() {
        if (windowTicks <= 0) {
            return;
        }
        int mid = computeMid();
        if (mid == Integer.MIN_VALUE) {
            currentMid = Integer.MIN_VALUE;
            return;
        }
        if (currentMid == Integer.MIN_VALUE || mid != currentMid) {
            currentMid = mid;
            evictOutsideWindow(mid);
            currentMid = computeMid();
        }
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

    private boolean hasLiquidityAtPrice(boolean isBid, int price) {
        int levelIdx = levels.findLevel(isBid, price);
        if (levelIdx < 0) {
            return false;
        }
        QueueLevel level = isBid ? bidLevels[levelIdx] : askLevels[levelIdx];
        return level.advanceHead(table) >= 0;
    }

    private byte classifyTradeMismatchNoLevel(int price, boolean restingBid, int bestBidBefore, int bestAskBefore) {
        boolean oppositeSidePresent = levels.findLevel(!restingBid, price) >= 0;
        if (oppositeSidePresent) {
            stats.tradeMismatchNoLevelOppositeTouch++;
            return TRADE_MISMATCH_OPPOSITE_TOUCH;
        }
        if (bestBidBefore != Integer.MIN_VALUE
                && bestAskBefore != Integer.MAX_VALUE
                && price > bestBidBefore
                && price < bestAskBefore) {
            stats.tradeMismatchNoLevelInsideSpread++;
            if (price == displacedBestBidTouch || price == displacedBestAskTouch) {
                stats.tradeMismatchNoLevelInsideSpreadDisplacedTouch++;
                return TRADE_MISMATCH_INSIDE_SPREAD_DISPLACED_TOUCH;
            } else {
                stats.tradeMismatchNoLevelInsideSpreadMidGap++;
                return TRADE_MISMATCH_INSIDE_SPREAD_MID_GAP;
            }
        }
        stats.tradeMismatchNoLevelOffBook++;
        return TRADE_MISMATCH_OFF_BOOK;
    }

    private byte classifyTradeMismatchInsufficientQty(int price, boolean restingBid, int bestBidBefore, int bestAskBefore) {
        int expectedTouch = restingBid ? bestBidBefore : bestAskBefore;
        if (expectedTouch != Integer.MIN_VALUE && expectedTouch != Integer.MAX_VALUE && price == expectedTouch) {
            stats.tradeMismatchInsufficientQtyAtTouch++;
            return TRADE_MISMATCH_INSUFFICIENT_TOUCH;
        }
        stats.tradeMismatchInsufficientQtyAwayFromTouch++;
        return TRADE_MISMATCH_INSUFFICIENT_AWAY;
    }

    private boolean isPassiveReplayOffBookMismatch(int price, boolean restingBid, int bestBidBefore, int bestAskBefore) {
        if (price == Integer.MIN_VALUE) {
            return false;
        }
        if (restingBid) {
            return bestBidBefore != Integer.MIN_VALUE && price < bestBidBefore;
        }
        return bestAskBefore != Integer.MAX_VALUE && price > bestAskBefore;
    }

    private boolean isReplayEmptyBookOffBookMismatch(int bestBidBefore, int bestAskBefore) {
        return bestBidBefore == Integer.MIN_VALUE && bestAskBefore == Integer.MAX_VALUE;
    }

    private boolean isReplayOneSidedOffBookMismatch(boolean restingBid, int bestBidBefore, int bestAskBefore) {
        if (restingBid) {
            return bestBidBefore == Integer.MIN_VALUE && bestAskBefore != Integer.MAX_VALUE;
        }
        return bestAskBefore == Integer.MAX_VALUE && bestBidBefore != Integer.MIN_VALUE;
    }

    private void refreshObservedTopOfBook() {
        int bestBid = levels.bestBid();
        int bestAsk = levels.bestAsk();
        if (bestBid != observedBestBid) {
            if (observedBestBid != Integer.MIN_VALUE) {
                displacedBestBidTouch = observedBestBid;
            }
            observedBestBid = bestBid;
        }
        if (bestAsk != observedBestAsk) {
            if (observedBestAsk != Integer.MAX_VALUE) {
                displacedBestAskTouch = observedBestAsk;
            }
            observedBestAsk = bestAsk;
        }
    }

    private void rememberRecentEviction(long key, int fp) {
        if (key == 0L && fp == 0) {
            return;
        }
        int slot = recentEvictionSlot(key, fp);
        recentEvictedKeys[slot] = key;
        recentEvictedFps[slot] = fp;
        recentEvictedUsed[slot] = true;
    }

    private boolean wasRecentlyEvicted(long key, int fp) {
        int slot = recentEvictionSlot(key, fp);
        return recentEvictedUsed[slot]
                && recentEvictedKeys[slot] == key
                && recentEvictedFps[slot] == fp;
    }

    private void clearRecentEviction(long key, int fp) {
        int slot = recentEvictionSlot(key, fp);
        if (recentEvictedUsed[slot]
                && recentEvictedKeys[slot] == key
                && recentEvictedFps[slot] == fp) {
            recentEvictedUsed[slot] = false;
            recentEvictedKeys[slot] = 0L;
            recentEvictedFps[slot] = 0;
        }
    }

    private void rememberRecentRetired(long key, int fp) {
        if (key == 0L && fp == 0) {
            return;
        }
        int slot = recentRetiredSlot(key, fp);
        recentRetiredKeys[slot] = key;
        recentRetiredFps[slot] = fp;
        recentRetiredUsed[slot] = true;
    }

    private boolean wasRecentlyRetired(long key, int fp) {
        int slot = recentRetiredSlot(key, fp);
        return recentRetiredUsed[slot]
                && recentRetiredKeys[slot] == key
                && recentRetiredFps[slot] == fp;
    }

    private void clearRecentRetired(long key, int fp) {
        int slot = recentRetiredSlot(key, fp);
        if (recentRetiredUsed[slot]
                && recentRetiredKeys[slot] == key
                && recentRetiredFps[slot] == fp) {
            recentRetiredUsed[slot] = false;
            recentRetiredKeys[slot] = 0L;
            recentRetiredFps[slot] = 0;
        }
    }

    private void rememberRecentSeen(long key, int fp) {
        if (key == 0L && fp == 0) {
            return;
        }
        int slot = recentSeenSlot(key, fp);
        recentSeenKeys[slot] = key;
        recentSeenFps[slot] = fp;
        recentSeenUsed[slot] = true;
    }

    private boolean wasRecentlySeen(long key, int fp) {
        int slot = recentSeenSlot(key, fp);
        return recentSeenUsed[slot]
                && recentSeenKeys[slot] == key
                && recentSeenFps[slot] == fp;
    }

    private void rememberRecentRemoval(long key, int fp, byte reason) {
        if (key == 0L && fp == 0) {
            return;
        }
        int slot = recentRemovalSlot(key, fp);
        recentRemovalKeys[slot] = key;
        recentRemovalFps[slot] = fp;
        recentRemovalReasons[slot] = reason;
        recentRemovalUsed[slot] = true;
    }

    private byte recentRemovalReason(long key, int fp) {
        int slot = recentRemovalSlot(key, fp);
        if (recentRemovalUsed[slot]
                && recentRemovalKeys[slot] == key
                && recentRemovalFps[slot] == fp) {
            return recentRemovalReasons[slot];
        }
        return REMOVAL_UNKNOWN;
    }

    private void clearRecentRemovalReason(long key, int fp) {
        int slot = recentRemovalSlot(key, fp);
        if (recentRemovalUsed[slot]
                && recentRemovalKeys[slot] == key
                && recentRemovalFps[slot] == fp) {
            recentRemovalUsed[slot] = false;
            recentRemovalKeys[slot] = 0L;
            recentRemovalFps[slot] = 0;
            recentRemovalReasons[slot] = REMOVAL_UNKNOWN;
        }
    }

    private void rememberLiveEntriesBeforeClear(byte reason) {
        for (int i = 0; i < table.capacity(); i++) {
            if (!table.isLive(i)) {
                continue;
            }
            rememberRecentRemoval(table.keys[i], table.fps[i], reason);
        }
    }

    private int recentEvictionSlot(long key, int fp) {
        return recentSuppressionSlot(key, fp, RECENT_EVICTION_CACHE_MASK);
    }

    private int recentRetiredSlot(long key, int fp) {
        return recentSuppressionSlot(key, fp, RECENT_RETIRED_CACHE_MASK);
    }

    private int recentSeenSlot(long key, int fp) {
        return recentSuppressionSlot(key, fp, RECENT_SEEN_CACHE_MASK);
    }

    private int recentRemovalSlot(long key, int fp) {
        return recentSuppressionSlot(key, fp, RECENT_REMOVAL_CACHE_MASK);
    }

    private int recentSuppressionSlot(long key, int fp, int mask) {
        long x = key ^ 0x9e3779b97f4a7c15L;
        x ^= Integer.toUnsignedLong(fp);
        x ^= x >>> 33;
        x *= 0xff51afd7ed558ccdL;
        x ^= x >>> 33;
        x *= 0xc4ceb9fe1a85ec53L;
        x ^= x >>> 33;
        return ((int) x) & mask;
    }

    public static final class Stats {
        public long ignoredCancelForEvictedOrder;
        public long ignoredReplaceForEvictedOrder;
        public long ignoredCancelForRetiredOrder;
        public long ignoredReplaceForRetiredOrder;
        public long ignoredCancelForReplayClear;
        public long ignoredReplaceForReplayClear;
        public long ignoredCancelSeenBeforeEvictInReplay;
        public long ignoredReplaceSeenBeforeEvictInReplay;
        public long ignoredReplaceNeverSeenInReplay;
        public long orphanCancelMiss;
        public long orphanCancelMissKeyAbsent;
        public long orphanCancelMissSeenBefore;
        public long orphanCancelMissNeverSeen;
        public long orphanCancelMissSeenBeforeCancel;
        public long orphanCancelMissSeenBeforeTrade;
        public long orphanCancelMissSeenBeforeEvict;
        public long orphanCancelMissSeenBeforeReplayClear;
        public long orphanCancelMissSeenBeforeUnknown;
        public long orphanCancelMissFpMismatchLive;
        public long orphanCancelMissFpMismatchTombstone;
        public long orphanCancelMissDuringReplayRecovery;
        public long ignoredCancelNeverSeenInReplay;
        public long orphanReplaceMiss;
        public long orphanReplaceUpsert;
        public long tradeAggressorFlippedByBook;
        public long tradeMismatchNoLevel;
        public long tradeMismatchNoLevelOppositeTouch;
        public long tradeMismatchNoLevelInsideSpread;
        public long tradeMismatchNoLevelInsideSpreadDisplacedTouch;
        public long tradeMismatchNoLevelInsideSpreadMidGap;
        public long tradeMismatchNoLevelOffBook;
        public long tradeMismatchEmptyLevel;
        public long tradeMismatchInsufficientQty;
        public long tradeMismatchInsufficientQtyAtTouch;
        public long tradeMismatchInsufficientQtyAwayFromTouch;
        public long tradeMismatchDuringReplayRecovery;
        public long ignoredTradeMismatchNoLevelInsideSpreadDisplacedTouch;
        public long ignoredTradeMismatchNoLevelInsideSpreadMidGap;
        public long ignoredTradeMismatchNoLevelOffBook;
        public long ignoredTradeMismatchNoLevelOffBookEmptyBook;
        public long ignoredTradeMismatchNoLevelOffBookOneSided;
        public long ignoredTradeMismatchInsufficientQtyAtTouch;

        private void reset() {
            ignoredCancelForEvictedOrder = 0L;
            ignoredReplaceForEvictedOrder = 0L;
            ignoredCancelForRetiredOrder = 0L;
            ignoredReplaceForRetiredOrder = 0L;
            ignoredCancelForReplayClear = 0L;
            ignoredReplaceForReplayClear = 0L;
            ignoredCancelSeenBeforeEvictInReplay = 0L;
            ignoredReplaceSeenBeforeEvictInReplay = 0L;
            ignoredReplaceNeverSeenInReplay = 0L;
            orphanCancelMiss = 0L;
            orphanCancelMissKeyAbsent = 0L;
            orphanCancelMissSeenBefore = 0L;
            orphanCancelMissNeverSeen = 0L;
            orphanCancelMissSeenBeforeCancel = 0L;
            orphanCancelMissSeenBeforeTrade = 0L;
            orphanCancelMissSeenBeforeEvict = 0L;
            orphanCancelMissSeenBeforeReplayClear = 0L;
            orphanCancelMissSeenBeforeUnknown = 0L;
            orphanCancelMissFpMismatchLive = 0L;
            orphanCancelMissFpMismatchTombstone = 0L;
            orphanCancelMissDuringReplayRecovery = 0L;
            ignoredCancelNeverSeenInReplay = 0L;
            orphanReplaceMiss = 0L;
            orphanReplaceUpsert = 0L;
            tradeAggressorFlippedByBook = 0L;
            tradeMismatchNoLevel = 0L;
            tradeMismatchNoLevelOppositeTouch = 0L;
            tradeMismatchNoLevelInsideSpread = 0L;
            tradeMismatchNoLevelInsideSpreadDisplacedTouch = 0L;
            tradeMismatchNoLevelInsideSpreadMidGap = 0L;
            tradeMismatchNoLevelOffBook = 0L;
            tradeMismatchEmptyLevel = 0L;
            tradeMismatchInsufficientQty = 0L;
            tradeMismatchInsufficientQtyAtTouch = 0L;
            tradeMismatchInsufficientQtyAwayFromTouch = 0L;
            tradeMismatchDuringReplayRecovery = 0L;
            ignoredTradeMismatchNoLevelInsideSpreadDisplacedTouch = 0L;
            ignoredTradeMismatchNoLevelInsideSpreadMidGap = 0L;
            ignoredTradeMismatchNoLevelOffBook = 0L;
            ignoredTradeMismatchNoLevelOffBookEmptyBook = 0L;
            ignoredTradeMismatchNoLevelOffBookOneSided = 0L;
            ignoredTradeMismatchInsufficientQtyAtTouch = 0L;
        }
    }
}
