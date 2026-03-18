package com.asd.v12_2.core.integrity;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataIntegrityStateOscillationTest {

    @Test
    void replaySoftRecoveryDoesNotImmediatelyRedowngradeOnSingleOrphanTouch() {
        DataIntegrityFsm fsm = newRecoveredSoftReplayFsm();

        fsm.onOrphanUpdate();
        fsm.onInterval(7_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(1L, fsm.okToSuspectTransitions());
        assertEquals(1L, fsm.suspectToOkTransitions());
        assertTrue(fsm.replaySoftPostRecoveryCooldownApplied() >= 1L);
        assertTrue(fsm.replaySoftFamilyMemoryApplied() >= 1L);
        assertTrue(fsm.replaySoftCooldownIntervalsRemaining() > 0);
    }

    @Test
    void replaySoftFamilyMemorySurvivesTransientOkFlip() {
        DataIntegrityFsm fsm = newRecoveredSoftReplayFsm();

        fsm.onOrphanUpdate();
        fsm.onInterval(7_000_000_000L);
        fsm.onInterval(8_000_000_000L);
        fsm.onOrphanUpdate();
        fsm.onInterval(9_000_000_000L);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertEquals(1L, fsm.okToSuspectTransitions());
        assertEquals(1L, fsm.suspectToOkTransitions());
        assertTrue(fsm.replaySoftFamilyMemoryApplied() >= 2L);
        assertTrue(fsm.replaySoftPostRecoveryCooldownApplied() >= 2L);
    }

    @Test
    void replaySoftRecoveryStillEngagesAfterEarlierHardFaultHistory() {
        DataIntegrityFsm fsm = configuredReplayFsm(1, 3, 2, 8);

        fsm.onOverflow();
        assertEquals(DataIntegrityFsm.State.DIRTY, fsm.state());
        fsm.beginResync();
        fsm.resyncComplete(true, 1_000_000_000L);
        fsm.onInterval(2_000_000_000L);
        fsm.onInterval(3_000_000_000L);
        fsm.onInterval(4_000_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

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

        fsm.onOrphanUpdate();
        fsm.onInterval(nowNs);

        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        assertTrue(fsm.replaySoftPostRecoveryCooldownApplied() >= 1L);
        assertTrue(fsm.replaySoftFamilyMemoryApplied() >= 1L);
    }

    @Test
    void replayConvergenceBoundedRunReachesStableTradableWindowOrFailsTruthfully() {
        long[] convergentNowNs = {1_000_000_000L};
        DataIntegrityFsm convergent = configuredReplayFsm(1, 1, 2, 8);
        convergent.setClock(() -> convergentNowNs[0]);
        convergent.beginResync();
        convergent.resyncComplete(true, convergentNowNs[0]);

        convergentNowNs[0] = 2_000_000_000L;
        convergent.onInterval(convergentNowNs[0]);
        convergentNowNs[0] = 2_300_000_000L;

        assertEquals(DataIntegrityFsm.State.OK, convergent.state());
        assertEquals(1L, convergent.replayRecoveryStableOkWindows());
        assertTrue(convergent.allowsNewEntries());

        DataIntegrityFsm failing = configuredReplayFsm(1, 4, 2, 4);
        failing.beginResync();
        failing.resyncComplete(true, 1_000_000_000L);

        failing.onInterval(2_000_000_000L);
        failing.onOrphanUpdate();
        failing.onInterval(3_000_000_000L);
        failing.onOrphanUpdate();
        failing.onInterval(4_000_000_000L);

        assertEquals(DataIntegrityFsm.State.DIRTY, failing.state());
        assertNotEquals(DataIntegrityFsm.Reason.NONE, failing.autoRebuildEligibilityReason());
        assertTrue(failing.lastRecoveryFailureReason() == DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST
                || failing.lastRecoveryFailureReason() == DataIntegrityFsm.Reason.RECOVERY_FAILED_NO_STABLE_OK_WINDOW);
        assertTrue(failing.replayRecoveryFailures() >= 1L);
    }

    private static DataIntegrityFsm newRecoveredReplayFsm(int quietIntervals,
            int stableOkIntervals,
            int failureConfirmIntervals,
            int maxUnstableIntervals) {
        DataIntegrityFsm fsm = configuredReplayFsm(
                quietIntervals,
                stableOkIntervals,
                failureConfirmIntervals,
                maxUnstableIntervals);
        fsm.beginResync();
        fsm.resyncComplete(true, 1_000_000_000L);
        return fsm;
    }

    private static DataIntegrityFsm newRecoveredSoftReplayFsm() {
        DataIntegrityFsm fsm = configuredReplayFsm(1, 1, 2, 8);
        for (int interval = 0; interval < 5; interval++) {
            fsm.onOrphanUpdate();
            fsm.onInterval(1_000_000_000L + (interval * 1_000_000_000L));
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state());
        fsm.onInterval(6_000_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        return fsm;
    }

    private static DataIntegrityFsm configuredReplayFsm(int quietIntervals,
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
        return fsm;
    }
}
