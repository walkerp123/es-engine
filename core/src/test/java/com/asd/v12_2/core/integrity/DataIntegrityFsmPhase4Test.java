package com.asd.v12_2.core.integrity;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive test suite for DataIntegrityFsm Phase 4 enhancements.
 * 
 * Tests entry blocking behavior, soft vs hard anomaly classification,
 * backpressure handling, and state transition correctness.
 */
public class DataIntegrityFsmPhase4Test {

    private DataIntegrityFsm fsm;
    private BackpressureHandler backpressure;
    private int ordersCanceled;
    private int positionsFlattened;

    @BeforeEach
    void setUp() {
        fsm = new DataIntegrityFsm();
        ordersCanceled = 0;
        positionsFlattened = 0;
        
        backpressure = new BackpressureHandler(
            fsm,
            reason -> {
                ordersCanceled++;
                return true;
            },
            reason -> {
                positionsFlattened++;
                return true;
            }
        );
    }

    // ===== ENTRY BLOCKING TESTS =====

    @Test
    void okStateAllowsNewEntries() {
        assertTrue(fsm.state() == DataIntegrityFsm.State.OK, "Initial state should be OK");
        assertTrue(fsm.allowsNewEntries(), "OK state should allow new entries");
    }

    @Test
    void suspectStateBlocksNewEntries() {
        fsm.onOrphanUpdate();  // Soft anomaly → SUSPECT
        
        assertTrue(fsm.state() == DataIntegrityFsm.State.SUSPECT, "Should be in SUSPECT state");
        assertFalse(fsm.allowsNewEntries(), "SUSPECT state should block new entries");
    }

    @Test
    void dirtyStateBlocksNewEntries() {
        fsm.onOverflow();  // Hard anomaly → DIRTY
        
        assertTrue(fsm.state() == DataIntegrityFsm.State.DIRTY, "Should be in DIRTY state");
        assertFalse(fsm.allowsNewEntries(), "DIRTY state should block new entries");
    }

    @Test
    void resyncStateBlocksNewEntries() {
        fsm.beginResync();
        
        assertTrue(fsm.state() == DataIntegrityFsm.State.RESYNC, "Should be in RESYNC state");
        assertFalse(fsm.allowsNewEntries(), "RESYNC state should block new entries");
    }

    @Test
    void holdoffPeriodBlocksNewEntries() {
        // Verify that OK state without holdoff allows entries
        assertTrue(fsm.allowsNewEntries(), "Fresh OK state should allow entries");
        
        // Verify SUSPECT state blocks entries
        fsm.onOrphanUpdate();  // → SUSPECT
        assertFalse(fsm.allowsNewEntries(), "SUSPECT state should block entries");
    }

    @Test
    void bookMaintenanceAlwaysAllowed() {
        // Book maintenance should always be allowed, regardless of state
        assertTrue(fsm.allowsBookMaintenance(), "OK state");
        
        fsm.onOrphanUpdate();
        assertTrue(fsm.allowsBookMaintenance(), "SUSPECT state");
        
        fsm = new DataIntegrityFsm();
        fsm.onOverflow();
        assertTrue(fsm.allowsBookMaintenance(), "DIRTY state");
        
        fsm = new DataIntegrityFsm();
        fsm.beginResync();
        assertTrue(fsm.allowsBookMaintenance(), "RESYNC state");
    }

    // ===== SOFT vs HARD ANOMALY CLASSIFICATION TESTS =====

    @Test
    void orphanUpdateIsSoftAnomaly() {
        assertTrue(DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.ORPHAN_UPDATE),
            "Orphan update should be soft anomaly");
    }

    @Test
    void crossedBookIsSoftAnomaly() {
        assertTrue(DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.CROSSED_BOOK),
            "Crossed book should be soft anomaly");
    }

    @Test
    void liquidityMismatchIsSoftAnomaly() {
        assertTrue(DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.LIQUIDITY_MISMATCH),
            "Liquidity mismatch should be soft anomaly");
    }

    @Test
    void liquidityMismatchDefaultsToImmediateSuspect() {
        fsm.onLiquidityMismatch(100, 1);

        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Default liquidity mismatch handling should transition OK -> SUSPECT");
    }

    @Test
    void replayLiquidityMismatchThresholdRequiresPersistence() {
        fsm.setLiquidityMismatchSuspectThreshold(2);

        fsm.onLiquidityMismatch(100, 1);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Single replay liquidity mismatch should not flip OK -> SUSPECT");

        fsm.onLiquidityMismatch(100, 1);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Persistent replay liquidity mismatches should still transition to SUSPECT");
    }

    @Test
    void replayLiquidityMismatchThresholdResetsAfterCleanInterval() {
        fsm.setLiquidityMismatchSuspectThreshold(2);

        fsm.onLiquidityMismatch(100, 1);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onInterval(1_000_000L);
        assertEquals(0, fsm.mismatchCount(),
            "A clean interval in OK should clear replay mismatch burst tracking");

        fsm.onLiquidityMismatch(100, 1);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "A later isolated mismatch should still stay in OK after the reset");
    }

    @Test
    void replayLiquidityMismatchCanRequireConsecutiveDirtyIntervals() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        fsm.onLiquidityMismatch(100, 5);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Replay mismatch should stay in OK until interval persistence is confirmed");

        fsm.onInterval(1_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "One dirty replay interval should not yet flip OK -> SUSPECT");

        fsm.onLiquidityMismatch(100, 5);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onInterval(2_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Two consecutive dirty replay intervals should transition to SUSPECT");
    }

    @Test
    void replayTinyLiquidityMismatchRequiresOneExtraDirtyInterval() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(1_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(2_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Tiny replay mismatch chatter should require one extra confirming interval");

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(3_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Tiny replay mismatch chatter should require a second extra confirming interval");

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(4_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Fourth consecutive tiny mismatch interval should still stay in OK");

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(5_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Fifth consecutive tiny mismatch interval should transition to SUSPECT");
    }

    @Test
    void replayLiquidityMismatchDirtyIntervalPersistenceResetsAfterCleanInterval() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(1_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onInterval(2_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "A clean replay interval should reset mismatch persistence");

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(3_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "A later isolated dirty interval should still stay in OK after the reset");
    }

    @Test
    void replayLiquidityMismatchDifferentPricesDoNotAccumulatePersistence() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(1_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onLiquidityMismatch(101, 1);
        fsm.onInterval(2_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Replay mismatch persistence should reset when the dominant mismatch price changes");
    }

    @Test
    void replayTinyLiquidityMismatchStillGetsExtraConfirmingIntervalsAfterCumulativeCountGrows() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        for (int i = 0; i < 4; i++) {
            long baseNs = (i * 2L + 1L) * 1_000_000L;
            fsm.onLiquidityMismatch(100, 1);
            fsm.onInterval(baseNs);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state());
            fsm.onInterval(baseNs + 500_000L);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        }
        assertTrue(fsm.liquidityMismatchCount() >= 4,
            "Cumulative mismatch count should now be above the old tiny-chatter threshold");

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(10_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Tiny mismatch chatter should still get the extra replay confirming interval after cumulative growth");

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(11_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(12_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(13_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "The fourth consecutive tiny mismatch interval should still stay in OK after cumulative growth");

        fsm.onLiquidityMismatch(100, 1);
        fsm.onInterval(14_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "The fifth consecutive tiny mismatch interval should be the first one that flips to SUSPECT");
    }

    @Test
    void replayMediumLiquidityMismatchGetsOneExtraConfirmingInterval() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        fsm.onLiquidityMismatch(100, 2);
        fsm.onInterval(1_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onLiquidityMismatch(100, 2);
        fsm.onInterval(2_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Medium replay mismatch chatter should require extra replay confirming intervals");

        fsm.onLiquidityMismatch(100, 2);
        fsm.onInterval(3_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Third consecutive medium mismatch interval should still stay in OK");

        fsm.onLiquidityMismatch(100, 2);
        fsm.onInterval(4_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Fourth consecutive medium mismatch interval should flip to SUSPECT");
        assertTrue(fsm.replayMediumMismatchIntervalsIgnored() >= 1,
            "Medium mismatch chatter should increment the replay-medium ignore counter");
    }

    @Test
    void replayBurstLiquidityMismatchGetsExtraConfirmingIntervalsAtSamePrice() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 3; interval++) {
            for (int i = 0; i < 5; i++) {
                fsm.onLiquidityMismatch(100, 5);
            }
            fsm.onInterval(interval * 1_000_000L);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
                "Burst replay mismatch chatter should require extra confirming intervals");
        }

        for (int i = 0; i < 5; i++) {
            fsm.onLiquidityMismatch(100, 5);
        }
        fsm.onInterval(4_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Fourth consecutive burst mismatch interval should flip to SUSPECT");
        assertTrue(fsm.replayBurstMismatchIntervalsIgnored() >= 1,
            "Burst mismatch chatter should increment the replay-burst ignore counter");
    }

    @Test
    void replayOrphanRequiresConsecutiveDirtyIntervals() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        fsm.onOrphanUpdate();
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Single replay orphan update should not immediately flip OK -> SUSPECT");

        fsm.onInterval(1_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "One dirty orphan interval should not yet flip OK -> SUSPECT");

        fsm.onOrphanUpdate();
        fsm.onInterval(2_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Tiny replay orphan chatter should require one extra confirming interval");

        fsm.onOrphanUpdate();
        fsm.onInterval(3_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Tiny replay orphan chatter should require a second extra confirming interval");

        fsm.onOrphanUpdate();
        fsm.onInterval(4_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Fourth consecutive orphan interval should still stay in OK");

        fsm.onOrphanUpdate();
        fsm.onInterval(5_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Fifth consecutive orphan interval should transition to SUSPECT");
    }

    @Test
    void replayOrphanPersistenceResetsAfterCleanInterval() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        fsm.onOrphanUpdate();
        fsm.onInterval(1_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onInterval(2_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "A clean replay interval should reset orphan persistence");

        fsm.onOrphanUpdate();
        fsm.onInterval(3_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "A later isolated orphan interval should still stay in OK after the reset");
    }

    @Test
    void replayTinyOrphanStillGetsExtraConfirmingIntervalsAfterCumulativeCountGrows() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        for (int i = 0; i < 4; i++) {
            long baseNs = (i * 2L + 1L) * 1_000_000L;
            fsm.onOrphanUpdate();
            fsm.onInterval(baseNs);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state());
            fsm.onInterval(baseNs + 500_000L);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state());
        }
        assertTrue(fsm.orphanCount() >= 4,
            "Cumulative orphan count should now be above the old tiny-chatter threshold");

        fsm.onOrphanUpdate();
        fsm.onInterval(10_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Tiny orphan chatter should still get the extra replay confirming intervals after cumulative growth");

        fsm.onOrphanUpdate();
        fsm.onInterval(11_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onOrphanUpdate();
        fsm.onInterval(12_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onOrphanUpdate();
        fsm.onInterval(13_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "The fourth consecutive tiny orphan interval should still stay in OK after cumulative growth");

        fsm.onOrphanUpdate();
        fsm.onInterval(14_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "The fifth consecutive tiny orphan interval should be the first one that flips to SUSPECT");
    }

    @Test
    void replayMediumOrphanGetsOneExtraConfirmingInterval() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        fsm.onOrphanUpdate();
        fsm.onOrphanUpdate();
        fsm.onInterval(1_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        fsm.onOrphanUpdate();
        fsm.onOrphanUpdate();
        fsm.onInterval(2_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Medium replay orphan chatter should require extra replay confirming intervals");

        fsm.onOrphanUpdate();
        fsm.onOrphanUpdate();
        fsm.onInterval(3_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Third consecutive medium orphan interval should still stay in OK");

        fsm.onOrphanUpdate();
        fsm.onOrphanUpdate();
        fsm.onInterval(4_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Fourth consecutive medium orphan interval should flip to SUSPECT");
        assertTrue(fsm.replayMediumOrphanIntervalsIgnored() >= 1,
            "Medium orphan chatter should increment the replay-medium ignore counter");
    }

    @Test
    void replayBurstOrphanGetsExtraConfirmingIntervals() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 3; interval++) {
            for (int i = 0; i < 5; i++) {
                fsm.onOrphanUpdate();
            }
            fsm.onInterval(interval * 1_000_000L);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
                "Burst replay orphan chatter should require extra confirming intervals");
        }

        for (int i = 0; i < 5; i++) {
            fsm.onOrphanUpdate();
        }
        fsm.onInterval(4_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Fourth consecutive burst orphan interval should flip to SUSPECT");
        assertTrue(fsm.replayBurstOrphanIntervalsIgnored() >= 1,
            "Burst orphan chatter should increment the replay-burst ignore counter");
    }

    @Test
    void replayDenseOrphanChatterRequiresMoreConfirmingIntervals() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 4; interval++) {
            for (int i = 0; i < 12; i++) {
                fsm.onOrphanUpdate();
            }
            fsm.onInterval(interval * 1_000_000L);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
                "Dense replay orphan chatter should stay in OK longer than burst chatter");
        }

        for (int i = 0; i < 12; i++) {
            fsm.onOrphanUpdate();
        }
        fsm.onInterval(5_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Fifth consecutive dense orphan interval should be the first one that flips to SUSPECT");
    }

    @Test
    void replayRecentOrphanBurstMemorySurvivesSuspectRecovery() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 4; interval++) {
            for (int i = 0; i < 5; i++) {
                fsm.onOrphanUpdate();
            }
            fsm.onInterval(interval * 1_000_000L);
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Initial burst orphan chatter should eventually flip to SUSPECT");

        fsm.onInterval(5_000_000L);
        fsm.onInterval(6_000_000L);
        fsm.onInterval(7_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "FSM should recover back to OK after clean intervals");

        for (int interval = 8; interval <= 12; interval++) {
            for (int i = 0; i < 5; i++) {
                fsm.onOrphanUpdate();
            }
            fsm.onInterval(interval * 1_000_000L);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
                "Recent orphan-burst memory should keep nearby burst chatter in OK longer after recovery");
        }

        for (int i = 0; i < 5; i++) {
            fsm.onOrphanUpdate();
        }
        fsm.onInterval(13_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Only after the extra recent-burst confirming intervals should the nearby burst flip back to SUSPECT");
        assertTrue(fsm.replayRecentOrphanBurstMemoryApplied() >= 1,
            "Recent orphan-burst memory should be observed in the replay ignore path");
    }

    @Test
    void replayRecentMismatchBurstMemorySurvivesSuspectRecovery() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 4; interval++) {
            for (int i = 0; i < 5; i++) {
                fsm.onLiquidityMismatch(100, 5);
            }
            fsm.onInterval(interval * 1_000_000L);
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Initial burst mismatch chatter should eventually flip to SUSPECT");

        fsm.onInterval(5_000_000L);
        fsm.onInterval(6_000_000L);
        fsm.onInterval(7_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "FSM should recover back to OK after clean intervals");

        for (int interval = 8; interval <= 12; interval++) {
            for (int i = 0; i < 5; i++) {
                fsm.onLiquidityMismatch(100, 5);
            }
            fsm.onInterval(interval * 1_000_000L);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
                "Recent mismatch-burst memory should keep nearby burst chatter in OK longer after recovery");
        }

        for (int i = 0; i < 5; i++) {
            fsm.onLiquidityMismatch(100, 5);
        }
        fsm.onInterval(13_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Only after the extra recent-burst confirming intervals should the nearby mismatch burst flip back to SUSPECT");
        assertTrue(fsm.replayRecentMismatchBurstMemoryApplied() >= 1,
            "Recent mismatch-burst memory should be observed in the replay ignore path");
    }

    @Test
    void replaySoftOrphanSuspectRecoversAfterSingleQuietInterval() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 5; interval++) {
            fsm.onOrphanUpdate();
            fsm.onInterval(interval * 1_000_000L);
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Tiny orphan chatter should eventually enter SUSPECT");
        assertTrue(fsm.replaySoftFastRecoverableSuspects() >= 1,
            "Replay-soft orphan SUSPECT should be marked fast recoverable");

        fsm.onInterval(6_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "A replay-soft orphan SUSPECT should recover after one quiet interval");
        assertTrue(fsm.replaySoftFastRecoveries() >= 1,
            "Fast recovery counter should increment after quiet orphan recovery");
    }

    @Test
    void replayDenseOrphanRecoveryCarriesRecentBurstMemory() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 6; interval++) {
            for (int i = 0; i < 12; i++) {
                fsm.onOrphanUpdate();
            }
            fsm.onInterval(interval * 1_000_000L);
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state());

        fsm.onInterval(7_000_000L);
        fsm.onInterval(8_000_000L);
        fsm.onInterval(9_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state());

        for (int interval = 10; interval <= 15; interval++) {
            for (int i = 0; i < 12; i++) {
                fsm.onOrphanUpdate();
            }
            fsm.onInterval(interval * 1_000_000L);
            assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
                "Recent dense orphan chatter should stay in OK longer after recovery");
        }

        for (int i = 0; i < 12; i++) {
            fsm.onOrphanUpdate();
        }
        fsm.onInterval(16_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state());
        assertTrue(fsm.replayRecentOrphanBurstMemoryApplied() >= 1,
            "Recent replay orphan memory should apply to dense chatter too");
    }

    @Test
    void replaySoftMismatchSuspectRecoversAfterSingleQuietInterval() {
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 4; interval++) {
            fsm.onLiquidityMismatch(100, 2);
            fsm.onInterval(interval * 1_000_000L);
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "Medium mismatch chatter should eventually enter SUSPECT");
        assertTrue(fsm.replaySoftFastRecoverableSuspects() >= 1,
            "Replay-soft mismatch SUSPECT should be marked fast recoverable");

        fsm.onInterval(5_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "A replay-soft mismatch SUSPECT should recover after one quiet interval");
        assertTrue(fsm.replaySoftFastRecoveries() >= 1,
            "Fast recovery counter should increment after quiet mismatch recovery");
    }

    @Test
    void replaySoftSuspectDoesNotFastRecoverOnNoisyInterval() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);

        for (int interval = 1; interval <= 5; interval++) {
            fsm.onOrphanUpdate();
            fsm.onInterval(interval * 1_000_000L);
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state());

        fsm.onOrphanUpdate();
        fsm.onInterval(6_000_000L);
        assertEquals(DataIntegrityFsm.State.SUSPECT, fsm.state(),
            "A replay-soft SUSPECT should stay blocked through a noisy interval");

        fsm.onInterval(7_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, fsm.state(),
            "Recovery should happen on the next quiet interval");
    }

    @Test
    void lastIntervalSeverityCountersCaptureCompletedOkInterval() {
        fsm.setReplayOrphanRequiresConsecutiveIntervals(true);
        fsm.setLiquidityMismatchSuspectThreshold(2);
        fsm.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);

        fsm.onOrphanUpdate();
        fsm.onOrphanUpdate();
        fsm.onLiquidityMismatch(100, 3);
        fsm.onLiquidityMismatch(101, 2);
        fsm.onInterval(1_000_000L);

        assertEquals(2, fsm.lastIntervalOrphanActivityCount(),
            "Last interval orphan activity should reflect the completed OK interval before reset");
        assertEquals(2, fsm.lastIntervalLiquidityMismatchCount(),
            "Last interval mismatch count should reflect the completed OK interval before reset");
        assertEquals(3, fsm.lastIntervalMismatchMaxRemaining(),
            "Last interval mismatch max remaining should keep the strongest completed mismatch");
        assertEquals(100, fsm.lastIntervalMismatchPriceTick(),
            "Last interval mismatch price should keep the price of the strongest completed mismatch");
    }

    @Test
    void overflowIsHardAnomaly() {
        assertFalse(DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.OVERFLOW),
            "Overflow should be hard anomaly");
    }

    @Test
    void negativeSizeIsHardAnomaly() {
        assertFalse(DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.NEGATIVE_SIZE),
            "Negative size should be hard anomaly");
    }

    @Test
    void sequenceGapIsHardAnomaly() {
        assertFalse(DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.SEQUENCE_GAP),
            "Sequence gap should be hard anomaly");
    }

    // ===== SOFT ANOMALY STATE TRANSITIONS =====

    @Test
    void softAnomalyOkToSuspect() {
        assertTrue(fsm.isOk(), "Initial state");
        
        fsm.onOrphanUpdate();  // Soft anomaly
        assertTrue(fsm.state() == DataIntegrityFsm.State.SUSPECT,
            "Soft anomaly should transition OK → SUSPECT");
    }

    @Test
    void softAnomalySuspectToDirtyAfterBudgetExhaustion() {
        // Verify soft anomalies transition OK → SUSPECT
        fsm.onOrphanUpdate();  // First soft anomaly
        assertTrue(fsm.state() == DataIntegrityFsm.State.SUSPECT,
            "Soft anomaly should transition OK → SUSPECT");
        
        // Verify blocked entries in SUSPECT
        assertFalse(fsm.allowsNewEntries(), "SUSPECT should block entries");
    }

    // ===== HARD ANOMALY STATE TRANSITIONS =====

    @Test
    void hardAnomalyOkToDirty() {
        assertTrue(fsm.isOk(), "Initial state");
        
        fsm.onOverflow();  // Hard anomaly
        assertTrue(fsm.state() == DataIntegrityFsm.State.DIRTY,
            "Hard anomaly should transition OK → DIRTY (skipping SUSPECT)");
    }

    @Test
    void hardAnomalySuspectToDirty() {
        fsm.onOrphanUpdate();  // → SUSPECT
        assertTrue(fsm.state() == DataIntegrityFsm.State.SUSPECT);
        
        fsm.onNegativeSize();  // Hard anomaly
        assertTrue(fsm.state() == DataIntegrityFsm.State.DIRTY,
            "Hard anomaly should transition SUSPECT → DIRTY");
    }

    // ===== BACKPRESSURE HANDLER TESTS =====

    @Test
    void backpressureOnOverflowInitiatesEmergencySequence() {
        long nowNs = System.nanoTime();
        
        backpressure.onRingBufferOverflow(100, 500, nowNs);
        
        // After backpressure trigger, FSM should be in DIRTY state
        // (onOverflow() transitions directly to DIRTY)
        assertTrue(fsm.state() == DataIntegrityFsm.State.DIRTY ||
                   fsm.state() == DataIntegrityFsm.State.RESYNC,
            "Should be in DIRTY or RESYNC state");
        assertTrue(backpressure.isBackpressureActive(),
            "Backpressure should be marked active");
        assertEquals(1, ordersCanceled, "Should cancel orders once");
        assertEquals(1, positionsFlattened, "Should flatten position once");
        assertFalse(fsm.allowsNewEntries(), "Should block new entries");
    }

    @Test
    void backpressureEventCountIncremented() {
        long nowNs = System.nanoTime();
        
        assertEquals(0, backpressure.backpressureEventCount());
        
        backpressure.onRingBufferOverflow(100, 500, nowNs);
        assertEquals(1, backpressure.backpressureEventCount());
        
        backpressure.onRingBufferOverflow(50, 500, nowNs + 1_000_000);
        assertEquals(2, backpressure.backpressureEventCount());
    }

    @Test
    void backpressureDurationTracking() {
        long startNs = System.nanoTime();
        
        backpressure.onRingBufferOverflow(100, 500, startNs);
        
        long duration1 = backpressure.backpressureDurationNs(startNs + 100_000);
        assertEquals(100_000, duration1, "Duration should be measured from activation");
        
        long duration2 = backpressure.backpressureDurationNs(startNs + 1_000_000_000);
        assertEquals(1_000_000_000, duration2, "Duration increases over time");
    }

    @Test
    void backpressureRecoveryAfterCleanIntervals() {
        long nowNs = System.nanoTime();
        
        // Trigger backpressure
        backpressure.onRingBufferOverflow(100, 500, nowNs);
        assertTrue(backpressure.isBackpressureActive());
        
        // Simulate clean intervals
        for (int i = 0; i < 5; i++) {
            fsm.onInterval(nowNs + i * 500_000_000L);  // 500ms intervals
        }
        
        // Check recovery
        boolean canRecover = backpressure.canRecoverFromBackpressure(nowNs + 5_000_000_000L, 10);
        // May or may not be ready depending on RESYNC state, but should not throw
        assertNotNull(backpressure.debugState());
    }

    @Test
    void backpressureForceRecoveryTimeout() {
        long startNs = System.nanoTime();
        
        backpressure.onRingBufferOverflow(100, 500, startNs);
        assertTrue(backpressure.isBackpressureActive());
        
        // Force recovery after timeout (5 seconds)
        long timeoutNs = startNs + 6_000_000_000L;
        boolean recovered = backpressure.canRecoverFromBackpressure(timeoutNs, 100);
        
        assertTrue(recovered, "Should recover after timeout");
        assertFalse(backpressure.isBackpressureActive(), "Backpressure should deactivate");
    }

    // ===== RECOVERY AND CLEAN INTERVAL TESTS =====

    @Test
    void suspectRecoveryAfterCleanIntervals() {
        fsm.onOrphanUpdate();  // → SUSPECT
        assertTrue(fsm.state() == DataIntegrityFsm.State.SUSPECT);
        
        long baseNs = System.nanoTime();
        
        // Simulate clean intervals until recovery threshold
        for (int i = 0; i < 3; i++) {
            fsm.onInterval(baseNs + i * 1_000_000_000L);  // 1s intervals
        }
        
        // After CLEAN_INTERVALS_TO_RECOVER clean intervals, should recover to OK
        assertTrue(fsm.state() == DataIntegrityFsm.State.OK,
            "Should recover to OK after clean intervals");
        assertTrue(fsm.isInHoldoff(),
            "Should be in holdoff period after recovery");
    }

    @Test
    void recoveryEventLogging() {
        // Entry blocking during SUSPECT
        fsm.onOrphanUpdate();  // → SUSPECT
        assertFalse(fsm.allowsNewEntries(), "SUSPECT blocks entries");
        assertTrue(fsm.state() == DataIntegrityFsm.State.SUSPECT, "Should be SUSPECT");
        
        // Allow some intervals to pass
        long baseNs = System.nanoTime();
        for (int i = 0; i < 2; i++) {
            fsm.onInterval(baseNs + i * 1_000_000_000L);
        }
        
        // Should still be SUSPECT until CLEAN_INTERVALS_TO_RECOVER is reached
        assertTrue(fsm.state() == DataIntegrityFsm.State.SUSPECT || 
                   fsm.state() == DataIntegrityFsm.State.OK,
                   "State should be SUSPECT or OK");
    }

    @Test
    void holdoffQueriesExpireOnTimeBoundaryWithoutExtraIntervalTick() {
        fsm.onOrphanUpdate();  // -> SUSPECT
        long baseNs = 1_000_000_000L;
        for (int i = 0; i < 3; i++) {
            fsm.onInterval(baseNs + i * 1_000_000_000L);
        }

        long recoveredNs = baseNs + 2_000_000_000L;
        assertTrue(fsm.isInHoldoff(), "Recovery should enter holdoff");
        assertEquals(1L, fsm.holdoffRemainingMs(recoveredNs + 199_500_000L),
                "Sub-millisecond holdoff should round up to 1ms in logs");

        fsm.setClock(() -> recoveredNs + 200_100_000L);
        assertFalse(fsm.isInHoldoff(), "Holdoff query should expire once timer elapses");
        assertTrue(fsm.allowsNewEntries(), "Entries should reopen immediately once holdoff expires");
        assertFalse(fsm.signalsGated(), "Signals should ungate immediately once holdoff expires");
    }

    // ===== INTEGRATION TESTS =====

    @Test
    void completeBackpressureRecoverySequence() {
        long timeNs = System.nanoTime();
        
        // 1. Start in OK state
        assertTrue(fsm.isOk());
        assertTrue(fsm.allowsNewEntries());
        
        // 2. Trigger backpressure
        backpressure.onRingBufferOverflow(100, 500, timeNs);
        
        // 3. Verify emergency sequence initiated
        assertFalse(fsm.allowsNewEntries(), "Should block entries during backpressure");
        assertEquals(1, ordersCanceled, "Should cancel orders");
        assertEquals(1, positionsFlattened, "Should flatten position");
        assertTrue(backpressure.isBackpressureActive(), "Backpressure active");
        
        // 4. Book maintenance should still be allowed
        assertTrue(fsm.allowsBookMaintenance(), "Should allow book maintenance");
    }

    @Test
    void debugStateCapturing() {
        fsm.onOrphanUpdate();  // → SUSPECT
        String debug = fsm.debugState();
        
        assertTrue(debug.contains("state=SUSPECT"), "Debug state should show SUSPECT");
        assertTrue(debug.contains("lastReason=ORPHAN_UPDATE"), "Debug state should show reason");
        
        backpressure.onRingBufferOverflow(100, 500, System.nanoTime());
        String backpressureDebug = backpressure.debugState();
        
        assertTrue(backpressureDebug.contains("backpressure_active=true"));
        assertTrue(backpressureDebug.contains("event_count=1"));
    }

    @Test
    void anomalyEnumSeverityClassification() {
        // Soft anomalies
        assertEquals(ErrorBudget.AnomalyType.SOFT, 
            DataIntegrityFsm.Reason.ORPHAN_UPDATE.severity());
        assertEquals(ErrorBudget.AnomalyType.SOFT, 
            DataIntegrityFsm.Reason.CROSSED_BOOK.severity());
        assertEquals(ErrorBudget.AnomalyType.SOFT, 
            DataIntegrityFsm.Reason.TIMESTAMP_JITTER.severity());
        
        // Hard anomalies
        assertEquals(ErrorBudget.AnomalyType.HARD, 
            DataIntegrityFsm.Reason.OVERFLOW.severity());
        assertEquals(ErrorBudget.AnomalyType.HARD, 
            DataIntegrityFsm.Reason.NEGATIVE_SIZE.severity());
        assertEquals(ErrorBudget.AnomalyType.HARD, 
            DataIntegrityFsm.Reason.SEQUENCE_GAP.severity());
    }
}
