package com.asd.v12_2.core.integrity;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataIntegrityReplayRecoveryConvergenceTest {

    @Test
    void rawOrphanBurstCountsDoNotAutomaticallyTriggerRebuild() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(2, 3, 2, 6);

        fsm.onOrphanUpdate();
        fsm.onInterval(2_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.lastRecoveryFailureReason());
        assertEquals(0L, fsm.replayRecoveryFailures());
        assertEquals(1L, fsm.replayPostRebuildQuietSuppressions());
    }

    @Test
    void postRebuildQuietWindowSuppressesImmediateResyncLoop() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(2, 3, 2, 6);

        fsm.onOrphanUpdate();
        fsm.onInterval(2_000_000_000L);
        fsm.onOrphanUpdate();
        fsm.onInterval(3_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());
        assertEquals(0L, fsm.replayRecoveryFailures());
        assertEquals(2L, fsm.replayPostRebuildQuietSuppressions());
        assertTrue(fsm.replayRecoveryRecentBurstMemoryApplied() >= 2L);
    }

    @Test
    void explicitRecoveryFailureCanTriggerNewRebuild() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 4, 2, 6);

        fsm.onOrphanUpdate();
        fsm.onInterval(2_000_000_000L);
        fsm.onOrphanUpdate();
        fsm.onInterval(3_000_000_000L);
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());

        fsm.onOrphanUpdate();
        fsm.onInterval(4_000_000_000L);

        assertEquals(DataIntegrityFsm.State.DIRTY, fsm.state());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, fsm.lastReason());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, fsm.autoRebuildEligibilityReason());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, fsm.lastRecoveryFailureReason());
        assertEquals(1L, fsm.replayRecoveryFailures());
    }

    @Test
    void stabilityWindowAllowsConvergenceToOk() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 3, 2, 6);

        fsm.onInterval(2_000_000_000L);
        fsm.onInterval(3_000_000_000L);
        fsm.onInterval(4_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(1L, fsm.replayRecoveryStableOkWindows());
        assertEquals(0L, fsm.replayRecoveryFailures());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.lastRecoveryFailureReason());
    }

    @Test
    void sameFamilyBurstMemorySurvivesTransientOkFlip() {
        DataIntegrityFsm fsm = newReplayRecoveryFsm(1, 3, 2, 6);

        fsm.onOrphanUpdate();
        fsm.onInterval(2_000_000_000L);
        fsm.onInterval(3_000_000_000L);
        assertEquals(0L, fsm.replayRecoveryStableOkWindows());

        fsm.onOrphanUpdate();
        fsm.onInterval(4_000_000_000L);
        assertEquals(DataIntegrityFsm.Reason.NONE, fsm.autoRebuildEligibilityReason());

        fsm.onOrphanUpdate();
        fsm.onInterval(5_000_000_000L);

        assertEquals(DataIntegrityFsm.State.DIRTY, fsm.state());
        assertEquals(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, fsm.autoRebuildEligibilityReason());
        assertTrue(fsm.replayRecoveryRecentBurstMemoryApplied() >= 1L);
    }

    @Test
    void replayRecoveryClearsResidualIntervalCarryBeforeHealthyWindow() {
        DataIntegrityFsm fsm = new DataIntegrityFsm();
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayRecoveryConvergencePolicy(1, 3, 2, 6);

        fsm.onOrphanUpdate();
        fsm.onInterval(1_000_000_000L);
        assertTrue(fsm.lastIntervalOrphanActivityCount() > 0);

        fsm.beginResync();
        fsm.resyncComplete(true, 2_000_000_000L);

        assertEquals(0, fsm.lastIntervalOrphanActivityCount());
        assertEquals(0, fsm.lastIntervalLiquidityMismatchCount());
        assertEquals(0, fsm.lastIntervalMismatchMaxRemaining());

        fsm.onOrphanUpdate();
        fsm.onInterval(3_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(0L, fsm.okToSuspectTransitions());
    }

    @Test
    void suspectToOkReplayRecoveryStartsSoftCooldown() {
        DataIntegrityFsm fsm = new DataIntegrityFsm();
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayRecoveryConvergencePolicy(1, 3, 2, 6);

        for (int interval = 0; interval < 5; interval++) {
            fsm.onOrphanUpdate();
            fsm.onInterval(1_000_000_000L + (interval * 1_000_000_000L));
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state());
        assertTrue(fsm.replaySoftFastRecoverableSuspects() >= 1L);

        fsm.onInterval(6_000_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertTrue(fsm.replaySoftFastRecoveries() >= 1L);
        assertTrue(fsm.replaySoftCooldownIntervalsRemaining() > 0);
        assertEquals(0, fsm.lastIntervalOrphanActivityCount());
        assertEquals(0, fsm.lastIntervalLiquidityMismatchCount());
        assertEquals(0, fsm.lastIntervalMismatchMaxRemaining());
    }

    @Test
    void replaySoftCountersReflectActualRuntimePath() {
        DataIntegrityFsm fsm = new DataIntegrityFsm();
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayRecoveryConvergencePolicy(1, 3, 2, 6);

        fsm.onOverflow();
        assertEquals(DataIntegrityFsm.State.DIRTY, fsm.state());
        fsm.beginResync();
        fsm.resyncComplete(true, 1_000_000_000L);
        fsm.onInterval(2_000_000_000L);
        fsm.onInterval(3_000_000_000L);
        fsm.onInterval(4_000_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(1L, fsm.replayRecoveryStableOkWindows());

        long nowNs = 5_000_000_000L;
        int intervalsToSuspect = 0;
        while (fsm.state() == DataIntegrityFsm.State.OK && intervalsToSuspect < 16) {
            fsm.onOrphanUpdate();
            fsm.onInterval(nowNs);
            nowNs += 1_000_000_000L;
            intervalsToSuspect++;
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state());
        assertTrue(intervalsToSuspect < 16);
        assertTrue(fsm.replaySoftFastRecoverableSuspects() >= 1L);

        fsm.onInterval(nowNs);
        nowNs += 1_000_000_000L;
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertTrue(fsm.replaySoftFastRecoveries() >= 1L);

        fsm.onInterval(nowNs);
        nowNs += 1_000_000_000L;
        assertTrue(fsm.replaySoftPostRecoveryCooldownApplied() >= 1L);
        int remainingAfterQuietWindow = fsm.replaySoftCooldownIntervalsRemaining();
        assertTrue(remainingAfterQuietWindow > 0);

        fsm.onOrphanUpdate();
        fsm.onInterval(nowNs);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertTrue(fsm.replaySoftPostRecoveryCooldownApplied() >= 1L);
        assertTrue(fsm.replaySoftFamilyMemoryApplied() >= 1L);
        assertTrue(fsm.replaySoftCooldownIntervalsRemaining() >= remainingAfterQuietWindow);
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
