package com.asd.v12_2.core.integrity;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataIntegrityReplayHardFaultDisciplineTest {

    @Test
    void replaySingleCrossedBookObservationDoesNotAutoRebuild() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 3, 2, 6);

        fsm.onCrossedBook();
        fsm.onInterval(2_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.lastHardFaultRecoveryFailureReason());
        assertEquals(1L, fsm.replayHardFaultObserved());
        assertEquals(1L, fsm.replayHardFaultSuppressedQuietWindow());
        assertEquals(0L, fsm.replayHardFaultRecoveryFailures());
    }

    @Test
    void replayPersistentCrossedBookCanTriggerExplicitRecoveryFailure() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 4, 2, 6);

        fsm.onCrossedBook();
        fsm.onInterval(2_000_000_000L);
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());

        fsm.onCrossedBook();
        fsm.onInterval(3_000_000_000L);
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());

        fsm.onCrossedBook();
        fsm.onInterval(4_000_000_000L);

        assertEquals(DataIntegrityFsm.State.DIRTY, fsm.state());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK, fsm.lastReason());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK,
                fsm.autoRebuildEligibilityReason());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK,
                fsm.lastHardFaultRecoveryFailureReason());
        assertEquals(1L, fsm.replayHardFaultRecoveryFailures());
    }

    @Test
    void postRebuildCrossedBookQuietWindowSuppressesImmediateRebuild() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(2, 3, 2, 6);

        fsm.onCrossedBook();
        fsm.onInterval(2_000_000_000L);
        fsm.onCrossedBook();
        fsm.onInterval(3_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());
        assertEquals(2L, fsm.replayHardFaultSuppressedQuietWindow());
        assertEquals(0L, fsm.replayHardFaultRecoveryFailures());
    }

    @Test
    void hardFaultBurstMemorySurvivesTransientOkFlip() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 3, 2, 6);

        fsm.onCrossedBook();
        fsm.onInterval(2_000_000_000L);
        fsm.onInterval(3_000_000_000L);
        assertEquals(0L, fsm.replayStableOkWindowsAfterHardFault());

        fsm.onCrossedBook();
        fsm.onInterval(4_000_000_000L);
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());

        fsm.onCrossedBook();
        fsm.onInterval(5_000_000_000L);

        assertEquals(DataIntegrityFsm.State.DIRTY, fsm.state());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK,
                fsm.autoRebuildEligibilityReason());
        assertTrue(fsm.replayHardFaultSuppressedBurstMemory() >= 1L);
    }

    @Test
    void stabilityWindowAllowsConvergenceAfterHardFault() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 3, 2, 6);

        fsm.onCrossedBook();
        fsm.onInterval(2_000_000_000L);
        fsm.onInterval(3_000_000_000L);
        fsm.onInterval(4_000_000_000L);
        fsm.onInterval(5_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(1L, fsm.replayStableOkWindowsAfterHardFault());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.lastHardFaultRecoveryFailureReason());
    }

    @Test
    void hardFaultTelemetryExplainsWhyRebuildWasAllowedOrSuppressed() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 4, 2, 6);

        fsm.onCrossedBook();
        fsm.onInterval(2_000_000_000L);
        fsm.onCrossedBook();
        fsm.onInterval(3_000_000_000L);
        fsm.onCrossedBook();
        fsm.onInterval(4_000_000_000L);

        assertEquals(3L, fsm.replayHardFaultObserved());
        assertEquals(1L, fsm.replayHardFaultSuppressedQuietWindow());
        assertTrue(fsm.replayHardFaultSuppressedBurstMemory() >= 1L);
        assertEquals(1L, fsm.replayHardFaultRecoveryFailures());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK,
                fsm.lastHardFaultRecoveryFailureReason());
    }

    @Test
    void replayIntegrityStateDoesNotOscillateOnSingleTransientNoiseTouch() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 1, 2, 6);

        fsm.onInterval(2_000_000_000L);
        assertEquals(1L, fsm.replayStableOkWindowsAfterHardFault());

        fsm.onCrossedBook();
        fsm.onInterval(3_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(1L, fsm.replayHardFaultObserved());
        assertEquals(1L, fsm.replayHardFaultWatchIntervals());
        assertEquals(0L, fsm.replayHardFaultStateDowngrades());

        fsm.onInterval(4_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(1L, fsm.replayHardFaultWatchIntervals());
        assertEquals(0L, fsm.replayHardFaultStateDowngrades());
    }

    private static DataIntegrityFsm newReplayRecoveryFsm(int quietIntervals,
            int stableOkIntervals,
            int failureConfirmIntervals,
            int maxUnstableIntervals) {
        DataIntegrityFsm fsm = new DataIntegrityFsm();
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayRecoveryConvergencePolicy(
                quietIntervals,
                stableOkIntervals,
                failureConfirmIntervals,
                maxUnstableIntervals);
        fsm.beginResync();
        fsm.resyncComplete(true, 1_000_000_000L);
        return fsm;
    }
}
