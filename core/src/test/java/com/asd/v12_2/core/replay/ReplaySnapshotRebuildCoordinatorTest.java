package com.asd.v12_2.core.replay;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplaySnapshotRebuildCoordinatorTest {

    @Test
    void validationRejectsOneSidedBook() {
        ReplaySnapshotRebuildCoordinator coordinator =
                new ReplaySnapshotRebuildCoordinator(new RebuildPolicy(1L, 0, 0L, 0));
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);

        integrity.beginResync();
        coordinator.beginRebuild(1_000_000_000L, book, book::clear);
        book.onOrder(11L, 11, 100, 10, true);
        coordinator.onMboEvent(1_000_000_000L);
        book.onOrder(12L, 12, 99, 7, true);
        coordinator.onMboEvent(1_000_000_100L);

        coordinator.onInterval(1_001_000_000L, integrity, book, null);
        coordinator.onInterval(1_002_000_000L, integrity, book, null);

        assertEquals(ReplaySnapshotRebuildCoordinator.Phase.IDLE, coordinator.getPhase());
        assertEquals("missing_best_ask", coordinator.getLastValidationReason());
        assertTrue(coordinator.latestEventLogLine().contains("failed"));
        assertTrue(coordinator.latestEventLogLine().contains("reason=missing_best_ask"));
    }

    @Test
    void completionEventIncludesBookMetrics() {
        ReplaySnapshotRebuildCoordinator coordinator =
                new ReplaySnapshotRebuildCoordinator(new RebuildPolicy(1L, 0, 0L, 0));
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);

        integrity.beginResync();
        coordinator.beginRebuild(2_000_000_000L, book, book::clear);
        book.onOrder(21L, 21, 100, 12, true);
        coordinator.onMboEvent(2_000_000_000L);
        book.onOrder(22L, 22, 101, 14, false);
        coordinator.onMboEvent(2_000_000_100L);

        coordinator.onInterval(2_001_000_000L, integrity, book, null);
        coordinator.onInterval(2_002_000_000L, integrity, book, null);
        coordinator.onInterval(2_003_000_000L, integrity, book, null);

        assertEquals(ReplaySnapshotRebuildCoordinator.Phase.COMPLETE, coordinator.getPhase());
        assertTrue(coordinator.latestEventLogLine().contains("complete phase=COMPLETE"));
        assertTrue(coordinator.latestEventLogLine().contains("bookSize=2"));
        assertTrue(coordinator.latestEventLogLine().contains("bootstrapEvents=2"));
        assertEquals(DataIntegrityFsm.State.OK, integrity.state());
    }

    @Test
    void defaultRebuildClearPreservesLateCancelSuppression() {
        ReplaySnapshotRebuildCoordinator coordinator =
                new ReplaySnapshotRebuildCoordinator(new RebuildPolicy(1L, 0, 0L, 0));
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(1, integrity, true);

        book.onOrder(31L, 31, 100, 10, true);
        assertEquals(0, book.onTrade(100, 10, false));

        integrity.beginResync();
        coordinator.beginRebuild(3_000_000_000L, book, null);

        boolean applied = book.onCancel(31L, 31);
        assertFalse(applied);
        assertEquals(0, integrity.orphanCount());
        assertEquals(1L, book.stats().ignoredCancelForRetiredOrder);
    }
}
