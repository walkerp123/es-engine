package com.asd.v12_2.core.book;

import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class OrderBookMboWindowEvictionTest {

    @Test
    void cancelForEvictedOrderIsIgnored() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(1L, 1, 100, 10, true);

        book.evictOutsideWindow(200);
        assertTrue(book.wasEvicted(1L, 1));

        boolean applied = book.onCancel(1L, 1);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredCancelForEvictedOrder);
        assertEquals(0L, book.stats().ignoredReplaceForEvictedOrder);
        assertEquals(0L, book.stats().orphanCancelMiss);
    }

    @Test
    void replaceForEvictedOrderIsIgnored() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(2L, 2, 101, 10, true);

        book.evictOutsideWindow(200);
        assertTrue(book.wasEvicted(2L, 2));

        boolean applied = book.replace(2L, 2, 101, 12, (byte) 1);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredReplaceForEvictedOrder);
        assertEquals(0L, book.stats().ignoredCancelForEvictedOrder);
        assertEquals(0L, book.stats().orphanReplaceMiss);
        assertEquals(0L, book.stats().orphanReplaceUpsert);
    }

    @Test
    void cancelForReusedEvictedSlotIsStillIgnored() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(11L, 11, 100, 10, true);

        book.evictOutsideWindow(200);
        reuseEvictedSlot(book, 11L, 11, 99L, 99);

        boolean applied = book.onCancel(11L, 11);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredCancelForEvictedOrder);
        assertEquals(0L, book.stats().orphanCancelMiss);
    }

    @Test
    void replaceForReusedEvictedSlotIsStillIgnored() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(12L, 12, 101, 10, true);

        book.evictOutsideWindow(200);
        reuseEvictedSlot(book, 12L, 12, 199L, 199);

        boolean applied = book.replace(12L, 12, 101, 12, (byte) 1);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredReplaceForEvictedOrder);
        assertEquals(0L, book.stats().orphanReplaceMiss);
        assertEquals(0L, book.stats().orphanReplaceUpsert);
    }

    @Test
    void cancelForReusedTradeRetiredSlotIsIgnored() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(21L, 21, 100, 10, true);

        assertEquals(0, book.onTrade(100, 10, false));
        reuseRetiredSlot(book, 21L, 21, 299L, 299);

        boolean applied = book.onCancel(21L, 21);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredCancelForRetiredOrder);
        assertEquals(0L, book.stats().orphanCancelMiss);
    }

    @Test
    void replaceForReusedTradeRetiredSlotIsIgnored() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(22L, 22, 101, 10, true);

        assertEquals(0, book.onTrade(101, 10, false));
        reuseRetiredSlot(book, 22L, 22, 399L, 399);

        boolean applied = book.replace(22L, 22, 101, 12, (byte) 1);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredReplaceForRetiredOrder);
        assertEquals(0L, book.stats().orphanReplaceMiss);
        assertEquals(0L, book.stats().orphanReplaceUpsert);
    }

    @Test
    void replayClearPreservesRecentRetiredSuppression() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(23L, 23, 101, 10, true);

        assertEquals(0, book.onTrade(101, 10, false));
        book.clearForReplayRebuild();

        boolean applied = book.onCancel(23L, 23);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredCancelForRetiredOrder);
    }

    @Test
    void replayClearPreservesRecentEvictedSuppression() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(24L, 24, 101, 10, true);

        book.evictOutsideWindow(200);
        book.clearForReplayRebuild();

        boolean applied = book.onCancel(24L, 24);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredCancelForEvictedOrder);
    }

    @Test
    void cancelMissIsAttributedAsOrphanCancelMiss() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);

        boolean applied = book.onCancel(31L, 31);

        assertFalse(applied);
        assertEquals(1, integrity.orphanCount());
        assertEquals(1L, book.stats().orphanCancelMiss);
        assertEquals(1L, book.stats().orphanCancelMissKeyAbsent);
        assertEquals(0L, book.stats().orphanCancelMissSeenBefore);
        assertEquals(1L, book.stats().orphanCancelMissNeverSeen);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeCancel);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeTrade);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeEvict);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeReplayClear);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeUnknown);
        assertEquals(0L, book.stats().orphanCancelMissFpMismatchLive);
        assertEquals(0L, book.stats().orphanCancelMissFpMismatchTombstone);
        assertEquals(0L, book.stats().orphanCancelMissDuringReplayRecovery);
        assertEquals(0L, book.stats().orphanReplaceMiss);
        assertEquals(0L, book.stats().orphanReplaceUpsert);
    }

    @Test
    void replayNeverSeenCancelMissIsIgnoredAsBenign() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true, true);

        boolean applied = book.onCancel(300L, 300);

        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(0L, book.stats().orphanCancelMiss);
        assertEquals(1L, book.stats().ignoredCancelNeverSeenInReplay);
    }

    @Test
    void replayNeverSeenReplaceMissIsIgnoredAsBenign() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true, true);

        boolean applied = book.replace(301L, 301, 101, 12, (byte) 1);

        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(0L, book.stats().orphanReplaceMiss);
        assertEquals(0L, book.stats().orphanReplaceUpsert);
        assertEquals(1L, book.stats().ignoredReplaceNeverSeenInReplay);
    }

    @Test
    void cancelMissWithLiveKeyFpMismatchIsAttributedSeparately() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(34L, 34, 101, 12, true);

        boolean applied = book.onCancel(34L, 35);

        assertFalse(applied);
        assertEquals(1, integrity.orphanCount());
        assertEquals(1L, book.stats().orphanCancelMiss);
        assertEquals(0L, book.stats().orphanCancelMissKeyAbsent);
        assertEquals(0L, book.stats().orphanCancelMissSeenBefore);
        assertEquals(0L, book.stats().orphanCancelMissNeverSeen);
        assertEquals(1L, book.stats().orphanCancelMissFpMismatchLive);
        assertEquals(0L, book.stats().orphanCancelMissFpMismatchTombstone);
    }

    @Test
    void cancelMissDuringReplayRecoveryIsAttributedSeparately() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        SnapshotApplier applier = new SnapshotApplier(book);

        applier.beginReplayRebuild();
        boolean applied = book.onCancel(35L, 35);

        assertFalse(applied);
        assertEquals(1, integrity.orphanCount());
        assertEquals(1L, book.stats().orphanCancelMiss);
        assertEquals(1L, book.stats().orphanCancelMissDuringReplayRecovery);
        assertEquals(1L, book.stats().orphanCancelMissKeyAbsent);
        assertEquals(0L, book.stats().orphanCancelMissSeenBefore);
        assertEquals(1L, book.stats().orphanCancelMissNeverSeen);
    }

    @Test
    void cancelMissForPreviouslySeenKeyIsAttributedSeparately() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(36L, 36, 101, 12, true);
        book.clearForReplayRebuild();
        clearRecentRemovalProvenance(book, 36L, 36);

        boolean applied = book.onCancel(36L, 36);

        assertFalse(applied);
        assertEquals(1, integrity.orphanCount());
        assertEquals(1L, book.stats().orphanCancelMiss);
        assertEquals(1L, book.stats().orphanCancelMissKeyAbsent);
        assertEquals(1L, book.stats().orphanCancelMissSeenBefore);
        assertEquals(0L, book.stats().orphanCancelMissNeverSeen);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeReplayClear);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeCancel);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeTrade);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeEvict);
        assertEquals(1L, book.stats().orphanCancelMissSeenBeforeUnknown);
    }

    @Test
    void cancelForReplayClearedKeyIsIgnored() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(39L, 39, 101, 12, true);
        book.clearForReplayRebuild();

        boolean applied = book.onCancel(39L, 39);

        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredCancelForReplayClear);
        assertEquals(0L, book.stats().orphanCancelMiss);
    }

    @Test
    void replaceForReplayClearedKeyIsIgnored() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(40L, 40, 101, 12, true);
        book.clearForReplayRebuild();

        boolean applied = book.replace(40L, 40, 101, 14, (byte) 1);

        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredReplaceForReplayClear);
        assertEquals(0L, book.stats().orphanReplaceMiss);
        assertEquals(0L, book.stats().orphanReplaceUpsert);
    }

    @Test
    void cancelMissForTradeRemovedKeyTracksTradeProvenance() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(37L, 37, 101, 12, true);
        assertEquals(0, book.onTrade(101, 12, false));
        book.clearForReplayRebuild();
        clearRecentRetiredSuppression(book, 37L, 37);

        boolean applied = book.onCancel(37L, 37);

        assertFalse(applied);
        assertEquals(1, integrity.orphanCount());
        assertEquals(1L, book.stats().orphanCancelMissSeenBefore);
        assertEquals(1L, book.stats().orphanCancelMissSeenBeforeTrade);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeCancel);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeEvict);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeReplayClear);
    }

    @Test
    void cancelMissForExplicitlyCanceledKeyTracksCancelProvenance() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);
        book.onOrder(38L, 38, 101, 12, true);
        assertTrue(book.onCancel(38L, 38));
        book.clearForReplayRebuild();
        clearRecentRetiredSuppression(book, 38L, 38);

        boolean applied = book.onCancel(38L, 38);

        assertFalse(applied);
        assertEquals(1, integrity.orphanCount());
        assertEquals(1L, book.stats().orphanCancelMissSeenBefore);
        assertEquals(1L, book.stats().orphanCancelMissSeenBeforeCancel);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeTrade);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeEvict);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeReplayClear);
    }

    @Test
    void replaySeenBeforeEvictCancelMissIsIgnoredAsBenign() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true, true);
        book.onOrder(380L, 380, 101, 12, true);
        book.evictOutsideWindow(200);
        reuseEvictedSlot(book, 380L, 380, 1380L, 1380);
        clearRecentEvictionSuppression(book, 380L, 380);

        boolean applied = book.onCancel(380L, 380);

        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredCancelSeenBeforeEvictInReplay);
        assertEquals(0L, book.stats().orphanCancelMiss);
    }

    @Test
    void replaySeenBeforeUnknownCancelMissIsIgnoredAsBenign() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true, true);
        book.onOrder(382L, 382, 101, 12, true);
        book.clearForReplayRebuild();
        clearRecentRemovalProvenance(book, 382L, 382);

        boolean applied = book.onCancel(382L, 382);

        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(0L, book.stats().orphanCancelMiss);
        assertEquals(0L, book.stats().orphanCancelMissSeenBeforeUnknown);
    }

    @Test
    void replaySeenBeforeEvictReplaceMissIsIgnoredAsBenign() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true, true);
        book.onOrder(381L, 381, 101, 12, true);
        book.evictOutsideWindow(200);
        reuseEvictedSlot(book, 381L, 381, 1381L, 1381);
        clearRecentEvictionSuppression(book, 381L, 381);

        boolean applied = book.replace(381L, 381, 101, 14, (byte) 1);

        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredReplaceSeenBeforeEvictInReplay);
        assertEquals(0L, book.stats().orphanReplaceMiss);
        assertEquals(0L, book.stats().orphanReplaceUpsert);
    }

    @Test
    void replaceMissWithoutUpsertIsAttributedAsOrphanReplaceMiss() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, false);

        boolean applied = book.replace(32L, 32, 101, 12, (byte) 1);

        assertFalse(applied);
        assertEquals(1, integrity.orphanCount());
        assertEquals(1L, book.stats().orphanReplaceMiss);
        assertEquals(0L, book.stats().orphanReplaceUpsert);
    }

    @Test
    void replaceMissWithUpsertIsAttributedSeparately() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);

        boolean applied = book.replace(33L, 33, 101, 12, (byte) 1);

        assertTrue(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1, integrity.orphanUpsertCount());
        assertEquals(0L, book.stats().orphanReplaceMiss);
        assertEquals(1L, book.stats().orphanReplaceUpsert);
    }

    @Test
    void tradeMismatchWithoutRestingLevelIsAttributed() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);

        int unmatched = book.onTrade(101, 5, false);

        assertEquals(5, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(0L, book.stats().tradeMismatchNoLevelOppositeTouch);
        assertEquals(0L, book.stats().tradeMismatchNoLevelInsideSpread);
        assertEquals(1L, book.stats().tradeMismatchNoLevelOffBook);
        assertEquals(0L, book.stats().tradeMismatchEmptyLevel);
        assertEquals(0L, book.stats().tradeMismatchInsufficientQty);
        assertEquals(0L, book.stats().tradeMismatchDuringReplayRecovery);
    }

    @Test
    void tradeMismatchWithoutRestingLevelAtOppositeTouchIsAttributed() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        book.onOrder(42L, 42, 101, 3, true);

        int unmatched = book.onTrade(101, 5, true);

        assertEquals(5, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchNoLevelOppositeTouch);
        assertEquals(0L, book.stats().tradeMismatchNoLevelInsideSpread);
        assertEquals(0L, book.stats().tradeMismatchNoLevelOffBook);
    }

    @Test
    void tradeMismatchWithoutRestingLevelInsideSpreadIsAttributed() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        book.onOrder(43L, 43, 100, 3, true);
        book.onOrder(44L, 44, 102, 3, false);

        int unmatched = book.onTrade(101, 5, true);

        assertEquals(5, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(0L, book.stats().tradeMismatchNoLevelOppositeTouch);
        assertEquals(1L, book.stats().tradeMismatchNoLevelInsideSpread);
        assertEquals(0L, book.stats().tradeMismatchNoLevelInsideSpreadDisplacedTouch);
        assertEquals(1L, book.stats().tradeMismatchNoLevelInsideSpreadMidGap);
        assertEquals(0L, book.stats().tradeMismatchNoLevelOffBook);
    }

    @Test
    void tradeMismatchWithoutRestingLevelInsideSpreadAtDisplacedTouchIsAttributed() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        book.onOrder(47L, 47, 100, 3, true);
        book.onOrder(48L, 48, 101, 3, false);
        book.onCancel(48L, 48);
        book.onOrder(49L, 49, 102, 3, false);

        int unmatched = book.onTrade(101, 5, true);

        assertEquals(5, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(0L, book.stats().tradeMismatchNoLevelOppositeTouch);
        assertEquals(1L, book.stats().tradeMismatchNoLevelInsideSpread);
        assertEquals(1L, book.stats().tradeMismatchNoLevelInsideSpreadDisplacedTouch);
        assertEquals(0L, book.stats().tradeMismatchNoLevelInsideSpreadMidGap);
        assertEquals(0L, book.stats().tradeMismatchNoLevelOffBook);
    }

    @Test
    void replayDisplacedTouchMismatchIsIgnoredAsBenign() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true, true);
        book.onOrder(50L, 50, 100, 3, true);
        book.onOrder(51L, 51, 101, 3, false);
        book.onCancel(51L, 51);
        book.onOrder(52L, 52, 102, 3, false);

        int unmatched = book.onTrade(101, 5, true);

        assertEquals(0, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchNoLevelInsideSpread);
        assertEquals(1L, book.stats().tradeMismatchNoLevelInsideSpreadDisplacedTouch);
        assertEquals(1L, book.stats().ignoredTradeMismatchNoLevelInsideSpreadDisplacedTouch);
        assertEquals(0L, book.stats().tradeMismatchNoLevelInsideSpreadMidGap);
    }

    @Test
    void replayInsideSpreadMidGapMismatchIsIgnoredAsBenign() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true, true);
        book.onOrder(60L, 60, 100, 3, true);
        book.onOrder(61L, 61, 102, 3, false);

        int unmatched = book.onTrade(101, 5, true);

        assertEquals(0, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchNoLevelInsideSpread);
        assertEquals(0L, book.stats().tradeMismatchNoLevelInsideSpreadDisplacedTouch);
        assertEquals(1L, book.stats().tradeMismatchNoLevelInsideSpreadMidGap);
        assertEquals(1L, book.stats().ignoredTradeMismatchNoLevelInsideSpreadMidGap);
        assertEquals(0L, book.stats().ignoredTradeMismatchNoLevelOffBook);
    }

    @Test
    void replayPassiveOffBookMismatchIsIgnoredAsBenign() {
        OrderBookMboWindow book = new OrderBookMboWindow(2, new DataIntegrityFsm(), true, true);
        book.onOrder(70L, 70, 101, 3, true);
        book.onOrder(71L, 71, 103, 3, false);

        int unmatched = book.onTrade(100, 5, false);

        assertEquals(0, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchNoLevelOffBook);
        assertEquals(1L, book.stats().ignoredTradeMismatchNoLevelOffBook);
        assertEquals(0L, book.stats().ignoredTradeMismatchNoLevelInsideSpreadMidGap);
    }

    @Test
    void replayEmptyBookOffBookMismatchIsIgnoredAsBenign() {
        OrderBookMboWindow book = new OrderBookMboWindow(2, new DataIntegrityFsm(), true, true);

        int unmatched = book.onTrade(102, 5, false);

        assertEquals(0, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchNoLevelOffBook);
        assertEquals(0L, book.stats().ignoredTradeMismatchNoLevelOffBook);
        assertEquals(1L, book.stats().ignoredTradeMismatchNoLevelOffBookEmptyBook);
    }

    @Test
    void replayOneSidedOffBookMismatchIsIgnoredAsBenign() {
        OrderBookMboWindow book = new OrderBookMboWindow(2, new DataIntegrityFsm(), true, true);
        book.onOrder(74L, 74, 103, 3, false);

        int unmatched = book.onTrade(102, 5, false);

        assertEquals(0, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchNoLevelOffBook);
        assertEquals(0L, book.stats().ignoredTradeMismatchNoLevelOffBook);
        assertEquals(1L, book.stats().ignoredTradeMismatchNoLevelOffBookOneSided);
    }

    @Test
    void replayAggressiveOffBookMismatchStillCounts() {
        OrderBookMboWindow book = new OrderBookMboWindow(2, new DataIntegrityFsm(), true, true);
        book.onOrder(72L, 72, 101, 3, true);
        book.onOrder(73L, 73, 103, 3, false);

        int unmatched = book.onTrade(104, 5, false);

        assertEquals(5, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchNoLevelOffBook);
        assertEquals(0L, book.stats().ignoredTradeMismatchNoLevelOffBook);
    }

    @Test
    void tradeAggressorIsReconciledWhenOnlyOppositeTouchExists() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        book.onOrder(45L, 45, 101, 3, true);

        boolean normalized = book.normalizeTradeAggressorToBook(101, true);
        int unmatched = book.onTrade(101, 2, normalized);

        assertFalse(normalized, "buyer-aggressor flag should flip to seller-aggressor when only bid liquidity exists");
        assertEquals(0, unmatched);
        assertEquals(1L, book.stats().tradeAggressorFlippedByBook);
        assertEquals(1, book.depthAt(true, 101));
    }

    @Test
    void tradeAggressorIsNotReconciledWhenExpectedTouchExists() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        book.onOrder(46L, 46, 101, 3, false);

        boolean normalized = book.normalizeTradeAggressorToBook(101, true);

        assertTrue(normalized);
        assertEquals(0L, book.stats().tradeAggressorFlippedByBook);
    }

    @Test
    void tradeMismatchWithEmptyLevelIsAttributed() throws Exception {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        ensureEmptyLevel(book, true, 101);

        int unmatched = book.onTrade(101, 5, false);

        assertEquals(5, unmatched);
        assertEquals(0L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchEmptyLevel);
        assertEquals(0L, book.stats().tradeMismatchInsufficientQty);
    }

    @Test
    void tradeMismatchWithInsufficientQtyIsAttributed() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        book.onOrder(41L, 41, 101, 3, true);

        int unmatched = book.onTrade(101, 5, false);

        assertEquals(2, unmatched);
        assertEquals(0L, book.stats().tradeMismatchNoLevel);
        assertEquals(0L, book.stats().tradeMismatchEmptyLevel);
        assertEquals(1L, book.stats().tradeMismatchInsufficientQty);
        assertEquals(1L, book.stats().tradeMismatchInsufficientQtyAtTouch);
        assertEquals(0L, book.stats().tradeMismatchInsufficientQtyAwayFromTouch);
        assertEquals(0L, book.stats().tradeMismatchDuringReplayRecovery);
    }

    @Test
    void tradeMismatchWithInsufficientQtyAwayFromTouchIsAttributedSeparately() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        book.onOrder(60L, 60, 101, 4, true);
        book.onOrder(61L, 61, 100, 3, true);

        int unmatched = book.onTrade(100, 5, false);

        assertEquals(2, unmatched);
        assertEquals(1L, book.stats().tradeMismatchInsufficientQty);
        assertEquals(0L, book.stats().tradeMismatchInsufficientQtyAtTouch);
        assertEquals(1L, book.stats().tradeMismatchInsufficientQtyAwayFromTouch);
    }

    @Test
    void replayTouchInsufficientQtyMismatchIsIgnoredAsBenign() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true, true);
        book.onOrder(62L, 62, 101, 3, true);

        int unmatched = book.onTrade(101, 5, false);

        assertEquals(0, unmatched);
        assertEquals(1L, book.stats().tradeMismatchInsufficientQty);
        assertEquals(1L, book.stats().tradeMismatchInsufficientQtyAtTouch);
        assertEquals(1L, book.stats().ignoredTradeMismatchInsufficientQtyAtTouch);
    }

    @Test
    void tradeMismatchDuringReplayRecoveryIsAttributedSeparately() {
        OrderBookMboWindow book = new OrderBookMboWindow(1, new DataIntegrityFsm(), true);
        SnapshotApplier applier = new SnapshotApplier(book);
        applier.beginReplayRebuild();

        int unmatched = book.onTrade(101, 5, false);

        assertEquals(5, unmatched);
        assertEquals(1L, book.stats().tradeMismatchNoLevel);
        assertEquals(1L, book.stats().tradeMismatchDuringReplayRecovery);
    }

    private static void reuseEvictedSlot(OrderBookMboWindow book, long evictedKey, int evictedFp,
                                         long replacementKey, int replacementFp) throws Exception {
        Field tableField = OrderBookMboWindow.class.getDeclaredField("table");
        tableField.setAccessible(true);
        OrderTable table = (OrderTable) tableField.get(book);

        int idx = table.findSlotAny(evictedKey, evictedFp);
        assertTrue(idx >= 0, "expected evicted tombstone slot to exist");
        table.setEntry(idx, replacementKey, replacementFp, 101, 10, true);
    }

    private static void reuseRetiredSlot(OrderBookMboWindow book, long retiredKey, int retiredFp,
                                         long replacementKey, int replacementFp) throws Exception {
        Field tableField = OrderBookMboWindow.class.getDeclaredField("table");
        tableField.setAccessible(true);
        OrderTable table = (OrderTable) tableField.get(book);

        int idx = table.findSlotAny(retiredKey, retiredFp);
        assertTrue(idx >= 0, "expected retired tombstone slot to exist");
        table.setEntry(idx, replacementKey, replacementFp, 101, 10, true);
    }

    private static void clearRecentRetiredSuppression(OrderBookMboWindow book, long key, int fp) throws Exception {
        int slot = recentSuppressionSlot(key, fp, 1 << 16);
        Field usedField = OrderBookMboWindow.class.getDeclaredField("recentRetiredUsed");
        Field keysField = OrderBookMboWindow.class.getDeclaredField("recentRetiredKeys");
        Field fpsField = OrderBookMboWindow.class.getDeclaredField("recentRetiredFps");
        usedField.setAccessible(true);
        keysField.setAccessible(true);
        fpsField.setAccessible(true);
        boolean[] used = (boolean[]) usedField.get(book);
        long[] keys = (long[]) keysField.get(book);
        int[] fps = (int[]) fpsField.get(book);
        used[slot] = false;
        keys[slot] = 0L;
        fps[slot] = 0;
    }

    private static void clearRecentEvictionSuppression(OrderBookMboWindow book, long key, int fp) throws Exception {
        int slot = recentSuppressionSlot(key, fp, 1 << 16);
        Field usedField = OrderBookMboWindow.class.getDeclaredField("recentEvictedUsed");
        Field keysField = OrderBookMboWindow.class.getDeclaredField("recentEvictedKeys");
        Field fpsField = OrderBookMboWindow.class.getDeclaredField("recentEvictedFps");
        usedField.setAccessible(true);
        keysField.setAccessible(true);
        fpsField.setAccessible(true);
        boolean[] used = (boolean[]) usedField.get(book);
        long[] keys = (long[]) keysField.get(book);
        int[] fps = (int[]) fpsField.get(book);
        used[slot] = false;
        keys[slot] = 0L;
        fps[slot] = 0;
    }

    private static void clearRecentRemovalProvenance(OrderBookMboWindow book, long key, int fp) throws Exception {
        int slot = recentSuppressionSlot(key, fp, 1 << 18);
        Field usedField = OrderBookMboWindow.class.getDeclaredField("recentRemovalUsed");
        Field keysField = OrderBookMboWindow.class.getDeclaredField("recentRemovalKeys");
        Field fpsField = OrderBookMboWindow.class.getDeclaredField("recentRemovalFps");
        Field reasonsField = OrderBookMboWindow.class.getDeclaredField("recentRemovalReasons");
        usedField.setAccessible(true);
        keysField.setAccessible(true);
        fpsField.setAccessible(true);
        reasonsField.setAccessible(true);
        boolean[] used = (boolean[]) usedField.get(book);
        long[] keys = (long[]) keysField.get(book);
        int[] fps = (int[]) fpsField.get(book);
        byte[] reasons = (byte[]) reasonsField.get(book);
        used[slot] = false;
        keys[slot] = 0L;
        fps[slot] = 0;
        reasons[slot] = 0;
    }

    private static void ensureEmptyLevel(OrderBookMboWindow book, boolean isBid, int price) throws Exception {
        Field levelsField = OrderBookMboWindow.class.getDeclaredField("levels");
        levelsField.setAccessible(true);
        PriceLevelIndex levels = (PriceLevelIndex) levelsField.get(book);
        levels.ensureLevel(isBid, price);
    }

    private static int recentSuppressionSlot(long key, int fp, int size) {
        int mask = size - 1;
        long x = key ^ 0x9e3779b97f4a7c15L;
        x ^= Integer.toUnsignedLong(fp);
        x ^= x >>> 33;
        x *= 0xff51afd7ed558ccdL;
        x ^= x >>> 33;
        x *= 0xc4ceb9fe1a85ec53L;
        x ^= x >>> 33;
        return ((int) x) & mask;
    }
}
