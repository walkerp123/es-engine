package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AsdAddonControlPlaneContractTest {

    @Test
    void startupEffectiveConfigIsProvisionalUntilModeResolved() {
        TestAddon addon = new TestAddon();

        addon.beginControlPlaneForTest(false, "startup-mode-unresolved");

        assertEquals(AsdAddon.ControlPlanePhase.MODE_UNRESOLVED, addon.controlPlanePhaseForTest());
        assertFalse(addon.controlPlaneConfigFinalForTest());

        addon.resolveModeForTest(false, "interval-live");

        assertEquals(AsdAddon.ControlPlanePhase.CONFIG_FINAL, addon.controlPlanePhaseForTest());
        assertTrue(addon.controlPlaneConfigFinalForTest());
    }

    @Test
    void replayLateDetectionTriggersSingleFinalization() {
        TestAddon addon = new TestAddon();
        addon.beginControlPlaneForTest(false, "startup-mode-unresolved");

        addon.resolveModeForTest(true, "thread-heuristic");
        addon.resolveModeForTest(true, "thread-heuristic");

        assertEquals(1, addon.controlPlaneFinalizationCountForTest());
        assertEquals(AsdAddon.ControlPlanePhase.CONFIG_FINAL, addon.controlPlanePhaseForTest());
    }

    @Test
    void finalConfigExecModeMatchesReplayResolution() {
        TestAddon addon = new TestAddon();
        addon.beginControlPlaneForTest(false, "startup-mode-unresolved");

        addon.resolveModeForTest(true, "thread-heuristic");

        assertTrue(addon.runtimeTruthForTest().replayDetected());
        assertTrue(addon.runtimeTruthForTest().forceReplay());
        assertEquals("PAPER", addon.runtimeTruthForTest().execMode());
        assertEquals("PAPER", addon.effectiveConfigValuesForTest().get("execMode"));
        assertEquals("true", addon.effectiveConfigValuesForTest().get("forceReplay"));
    }

    @Test
    void finalizedStatusUsesSingleTruthSource() {
        TestAddon addon = new TestAddon();
        addon.beginControlPlaneForTest(false, "startup-mode-unresolved");
        addon.resolveModeForTest(true, "thread-heuristic");

        AsdAddon.RuntimeTruthSnapshot truth = addon.runtimeTruthForTest();
        String status = AsdAddon.formatStartupStatus(
                "[STATUS]",
                "ES",
                true,
                false,
                true,
                true,
                truth.replayDetected(),
                truth.forceReplay(),
                truth.execMode(),
                "true",
                "12.2.2",
                "2026-03-15T15:52:23-06:00",
                truth.allowReplayTimestampRewind(),
                truth.replayValidationMode(),
                AsdAddon.ControlPlanePhase.CONFIG_FINAL,
                AsdAddon.StartupProfile.RTH_PROFILE,
                true,
                0,
                0);
        String diag = AsdAddon.formatDiagnosticsLine(
                "[DIAG]",
                "ES",
                Boolean.TRUE,
                truth,
                null,
                null,
                null,
                0L);

        assertTrue(status.contains("replayMode=true"));
        assertTrue(status.contains("forceReplay=true"));
        assertTrue(status.contains("execMode=PAPER"));
        assertTrue(diag.contains("replayDetected=true"));
        assertTrue(diag.contains("forceReplay=true"));
        assertTrue(diag.contains("execMode=PAPER"));
    }

    @Test
    void startupOnlyChangeStaysPendingUntilReload() {
        TestAddon addon = new TestAddon();
        addon.buildParamsForTest();
        addon.primeRequestedValuesForTest();

        addon.ACTIVE_WINDOW_TICKS = 48;
        addon.syncControlPlaneForTest("test");

        assertEquals(1, addon.pendingStartupOnlyChangeCount());
        assertEquals(0, addon.stagedLatchedChangeCount());
        assertEquals("32", addon.effectiveConfigValuesForTest().get("activeWindowTicks"));
    }

    @Test
    void latchedUntilFlatStagesAndThenActivates() {
        TestAddon addon = new TestAddon();
        addon.buildParamsForTest();
        addon.primeRequestedValuesForTest();

        addon.flat = false;
        addon.ABS_GATE_ENABLED = false;
        addon.syncControlPlaneForTest("test");
        assertEquals(1, addon.stagedLatchedChangeCount());
        assertEquals("true", addon.effectiveConfigValuesForTest().get("absorptionGateEnabled"));

        addon.flat = true;
        addon.syncControlPlaneForTest("test");
        assertEquals(0, addon.stagedLatchedChangeCount());
        assertEquals("false", addon.effectiveConfigValuesForTest().get("absorptionGateEnabled"));
    }

    @Test
    void riskControlsFlowFromAddonThroughConfigIntoRiskManager() {
        AsdAddon addon = new AsdAddon();
        addon.MAX_DAILY_LOSS = 250.0;
        addon.MAX_REJECTS_PER_MIN = 7;

        EngineConfig config = addon.buildParamsForTest();
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopOrderGateway(), () -> 0L, config, null);

        assertEquals(250.0, config.maxDailyLoss, 0.0001);
        assertEquals(7, config.maxRejectsPerMin);
        assertEquals(250.0, ctx.riskStatusSnapshot().maxDailyLoss(), 0.0001);
        assertEquals(7, ctx.riskStatusSnapshot().maxRejectsPerWindow());
    }

    @Test
    void runtimeMutableMaxDailyLossHotApplies() {
        AsdAddon addon = new AsdAddon();
        StrategyContext ctx = new StrategyContext(
                "TEST",
                1.0,
                new NoopOrderGateway(),
                () -> 0L,
                addon.buildParamsForTest(),
                null);
        addon.setStateMachineForTest(ctx);
        addon.primeRequestedValuesForTest();

        addon.MAX_DAILY_LOSS = 175.0;
        addon.syncControlPlaneForTest("test");

        assertEquals(175.0, ctx.riskStatusSnapshot().maxDailyLoss(), 0.0001);
        assertEquals("175.0000", addon.effectiveConfigValuesForTest().get("maxDailyLoss"));
    }

    @Test
    void hiddenLegacyFieldsDoNotAffectBaselineBuildParams() {
        AsdAddon addon = new AsdAddon();
        addon.ENABLED = false;
        addon.VALIDATION_MODE = true;
        addon.CONFLUENCE_THRESHOLD = 75;
        addon.KEY_LEVEL_TOLERANCE_TICKS = 9;
        addon.MAX_REJECTIONS = 12;
        addon.SESSION_GATING = true;
        addon.BLOCK_LUNCH = true;

        EngineConfig config = addon.buildParamsForTest();

        assertEquals(EngineConfig.DEFAULT_GAMMA_DIR, config.gammaDir, 0.0001);
        assertEquals(EngineConfig.DEFAULT_GAMMA_FILL, config.gammaFill, 0.0001);
        assertEquals(2, config.keyLevelToleranceTicks);
        assertEquals(EngineConfig.DEFAULT_MAX_REJECTIONS, config.maxRejections);
        assertFalse(config.sessionGating);
        assertFalse(config.blockLunch);
        assertTrue(addon.overrideReasonsForTest().stream().anyMatch(reason -> reason.contains("VALIDATION_MODE ignored")));
        assertTrue(addon.overrideReasonsForTest().stream().anyMatch(reason -> reason.contains("CONFLUENCE_THRESHOLD ignored")));
    }

    @Test
    void startupProfileOverridesAreCentralizedAndLogged() {
        AsdAddon addon = new AsdAddon();
        addon.DIST_CONF_MIN = 0.90;
        addon.MAX_CONSEC_STOPS = 7;

        EngineConfig config = addon.buildParamsForTest();

        assertEquals(AsdAddon.StartupProfile.RTH_PROFILE, addon.startupProfileForTest());
        assertEquals(EngineConfig.DEFAULT_DIST_CONF_MIN, config.distConfMin, 0.0001);
        assertEquals(EngineConfig.DEFAULT_MAX_CONSEC_LOSSES, config.maxConsecutiveLosses);
        assertTrue(addon.overrideReasonsForTest().stream().anyMatch(reason -> reason.contains("reason=profile:RTH_PROFILE")));
    }

    @Test
    void applyAndReloadProducesFinalConfigSnapshot() {
        TestAddon addon = new TestAddon();
        addon.buildParamsForTest();
        addon.primeRequestedValuesForTest();

        addon.ACTIVE_WINDOW_TICKS = 48;
        addon.syncControlPlaneForTest("test");
        addon.APPLY_AND_RELOAD = true;
        addon.pollApplyAndReloadForTest();

        assertTrue(addon.reloadRequestedForTest());

        addon.completeReloadForTest("test-reload", true);

        assertEquals(0, addon.pendingStartupOnlyChangeCount());
        assertTrue(addon.controlPlaneConfigFinalForTest());
    }

    @Test
    void repeatedOrphanBurstProducesSingleEffectiveAutoRebuild() {
        TestAddon addon = new TestAddon();

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 1_000_000_000L);
        assertTrue(addon.reloadRequestedForTest());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().requested());

        addon.clearReloadRequestedForTest();
        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 1_500_000_000L);

        assertFalse(addon.reloadRequestedForTest());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().requested());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().suppressedDuplicate());
    }

    @Test
    void duplicateRequestsDuringRebuildAreSuppressed() {
        TestAddon addon = new TestAddon();
        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 1_000_000_000L);
        addon.startAutoReloadForTest("test-rebuild-start");

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 2_000_000_000L);

        assertFalse(addon.reloadRequestedForTest());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().requested());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().suppressedInProgress());
    }

    @Test
    void postCompletionCooldownSuppressesImmediateRebuildReuse() {
        TestAddon addon = new TestAddon();

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 1_000_000_000L);
        addon.startAutoReloadForTest("test-rebuild-start");
        addon.completeAutoReloadForTest("test-rebuild-complete", 2_000_000_000L);

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 3_000_000_000L);

        assertFalse(addon.reloadRequestedForTest());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().requested());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().suppressedDuplicate());
    }

    @Test
    void noOpApplyDoesNotPretendSuccess() {
        TestAddon addon = new TestAddon();
        addon.buildParamsForTest();
        addon.primeRequestedValuesForTest();

        addon.APPLY_AND_RELOAD = true;
        addon.pollApplyAndReloadForTest();

        assertFalse(addon.reloadRequestedForTest());
        assertTrue(addon.infoForTest().contains("ControlPlane"));
    }

    @Test
    void resetToSpecDefaultsDoesNotResurrectRemovedBehavior() {
        AsdAddon addon = new AsdAddon();
        addon.ACTIVE_WINDOW_TICKS = 99;
        addon.GAMMA_DIR = 0.77;
        addon.FORCE_REPLAY_MODE = true;
        addon.ENABLE_ML_IN_REPLAY = true;
        addon.SETTINGS_SCHEMA = 0;

        addon.resetToSpecDefaultsForTest();

        assertEquals(99, addon.ACTIVE_WINDOW_TICKS);
        assertEquals(0.77, addon.GAMMA_DIR, 0.0001);
        assertFalse(addon.FORCE_REPLAY_MODE);
        assertFalse(addon.ENABLE_ML_IN_REPLAY);
        assertEquals(3, addon.SETTINGS_SCHEMA);
    }

    @Test
    void escalationAllowsNewEffectiveRebuild() {
        TestAddon addon = new TestAddon();

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 1_000_000_000L);
        addon.startAutoReloadForTest("test-rebuild-start");
        addon.completeAutoReloadForTest("test-rebuild-complete", 2_000_000_000L);

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST, 3_000_000_000L);

        assertTrue(addon.reloadRequestedForTest());
        assertEquals(2, addon.autoRebuildGovernorStatsForTest().requested());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().allowedReasonEscalation());
    }

    @Test
    void replayRecoveryBudgetStopsInfiniteRebuilds() {
        TestAddon addon = new TestAddon();
        addon.setReplayRecoveryBudgetForTest(1);

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 1_000_000_000L);
        addon.startAutoReloadForTest("test-rebuild-start");
        addon.completeAutoReloadForTest("test-rebuild-complete", 2_000_000_000L);

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_NO_STABLE_OK_WINDOW, 8_000_000_000L);

        assertFalse(addon.reloadRequestedForTest());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().requested());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().suppressedBudgetExhausted());
        assertTrue(addon.autoRebuildGovernorStatsForTest().budgetExhausted());
        assertEquals(0, addon.autoRebuildGovernorStatsForTest().budgetRemaining());
    }

    @Test
    void replayHardFaultBudgetStopsRepeatedCrossedBookRebuilds() {
        TestAddon addon = new TestAddon();
        addon.beginControlPlaneForTest(false, "startup-mode-unresolved");
        addon.resolveModeForTest(true, "thread-heuristic");
        addon.setReplayRecoveryBudgetForTest(5);
        addon.setReplayHardFaultBudgetForTest(1);

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK, 1_000_000_000L);
        addon.startAutoReloadForTest("test-hard-fault-rebuild-start");
        addon.completeAutoReloadForTest("test-hard-fault-rebuild-complete", 2_000_000_000L);

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD, 8_000_000_000L);

        assertFalse(addon.reloadRequestedForTest());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().requested());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().suppressedBudgetExhausted());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().hardFaultEffectiveRebuildsStarted());
        assertTrue(addon.autoRebuildGovernorStatsForTest().hardFaultBudgetExhausted());
        assertEquals(0, addon.autoRebuildGovernorStatsForTest().hardFaultBudgetRemaining());
        assertFalse(addon.autoRebuildGovernorStatsForTest().budgetExhausted());
    }

    @Test
    void hardFaultTelemetryMatchesBudgetAndSuppressionReality() {
        TestAddon addon = new TestAddon();
        addon.beginControlPlaneForTest(false, "startup-mode-unresolved");
        addon.resolveModeForTest(true, "thread-heuristic");
        addon.setReplayRecoveryBudgetForTest(5);
        addon.setReplayHardFaultBudgetForTest(1);

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK, 1_000_000_000L);
        addon.startAutoReloadForTest("test-hard-fault-rebuild-start");
        addon.completeAutoReloadForTest("test-hard-fault-rebuild-complete", 2_000_000_000L);

        AsdAddon.IntegrityTruthSnapshot truth = addon.integrityTruthForTest();

        assertEquals(1, truth.replayHardFaultBudgetUsed());
        assertEquals(0, truth.replayHardFaultBudgetRemaining());
        assertTrue(truth.replayHardFaultBudgetExhausted());
        assertEquals(1, truth.replayHardFaultObserved());
        assertEquals("budget_consumed_without_runtime_counter", truth.replayHardFaultTruth());
        assertEquals(DataIntegrityFsm.Reason.NONE, truth.lastHardFaultRecoveryFailureReason());
    }

    @Test
    void noneReasonCannotIssueAutoRebuild() {
        TestAddon addon = new TestAddon();

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.NONE, 1_000_000_000L);

        assertFalse(addon.reloadRequestedForTest());
        assertEquals(0, addon.autoRebuildGovernorStatsForTest().requested());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().rejectedInvalidReason());
    }

    @Test
    void rebuildLifecycleLogsAreCausalAndBounded() {
        TestAddon addon = new TestAddon();

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST, 1_000_000_000L);
        assertTrue(addon.pendingAutoRebuildBurstKeyForTest().contains("epoch=1"));

        addon.startAutoReloadForTest("test-rebuild-start");
        assertTrue(addon.activeAutoRebuildBurstKeyForTest().contains("epoch=1"));

        addon.completeAutoReloadForTest("test-rebuild-complete", 2_000_000_000L);

        assertEquals("", addon.activeAutoRebuildBurstKeyForTest());
        assertEquals(1, addon.autoRebuildGovernorStatsForTest().rebuildEpoch());
    }

    @Test
    void previousSessionWarningLogsOncePerEffectiveSession() {
        AsdAddon.resetPreviousSessionDisableWarningsForTest();

        TestAddon first = new TestAddon();
        first.setAliasForTest("ES");
        first.ENABLED = false;
        first.logEnabledStatusForTest("startup");
        assertEquals(1, first.previousSessionDisableWarningCountForTest());

        TestAddon second = new TestAddon();
        second.setAliasForTest("ES");
        second.ENABLED = false;
        second.logEnabledStatusForTest("interval");
        assertEquals(1, second.previousSessionDisableWarningCountForTest());

        TestAddon third = new TestAddon();
        third.setAliasForTest("ES");
        third.ENABLED = false;
        third.logEnabledStatusForTest("reload");
        assertEquals(2, third.previousSessionDisableWarningCountForTest());

        TestAddon runtime = new TestAddon();
        runtime.setAliasForTest("ES");
        runtime.ENABLED = false;
        runtime.logEnabledStatusForTest("operator-runtime");
        assertEquals(2, runtime.previousSessionDisableWarningCountForTest());

        AsdAddon.clearPreviousSessionDisableWarningMemoryForTest();
        TestAddon sameSessionAfterMemoryReset = new TestAddon();
        sameSessionAfterMemoryReset.setAliasForTest("ES");
        sameSessionAfterMemoryReset.ENABLED = false;
        sameSessionAfterMemoryReset.logEnabledStatusForTest("reload-complete");
        assertEquals(1, sameSessionAfterMemoryReset.previousSessionDisableWarningCountForTest());

        AsdAddon.advancePreviousSessionDisableWarningsForTest();
        TestAddon nextSession = new TestAddon();
        nextSession.setAliasForTest("ES");
        nextSession.ENABLED = false;
        nextSession.logEnabledStatusForTest("startup");
        assertEquals(2, nextSession.previousSessionDisableWarningCountForTest());

        TestAddon fourth = new TestAddon();
        fourth.setAliasForTest("NQ");
        fourth.ENABLED = false;
        fourth.logEnabledStatusForTest("startup");
        assertEquals(3, fourth.previousSessionDisableWarningCountForTest());
    }

    @Test
    void longReplayIntegritySummaryIsInternallyConsistent() {
        TestAddon addon = new TestAddon();
        addon.beginControlPlaneForTest(false, "startup-mode-unresolved");
        addon.resolveModeForTest(true, "thread-heuristic");
        addon.setReplayRecoveryBudgetForTest(5);
        addon.setReplayHardFaultBudgetForTest(1);

        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK, 1_000_000_000L);
        addon.startAutoReloadForTest("test-hard-fault-rebuild-start");
        addon.completeAutoReloadForTest("test-hard-fault-rebuild-complete", 2_000_000_000L);

        AsdAddon.IntegrityTruthSnapshot truth = addon.integrityTruthForTest();

        assertTrue(truth.replayHardFaultObserved() >= truth.replayHardFaultBudgetUsed());
        assertTrue(truth.replayHardFaultObserved() >= truth.replayHardFaultRecoveryFailures());
        assertEquals(DataIntegrityFsm.Reason.NONE, truth.lastRecoveryFailureReason());
        assertEquals("budget_consumed_without_runtime_counter", truth.replayHardFaultTruth());
    }

    @Test
    void longReplayIntegritySummaryMatchesBlockedStateReality() {
        assertEquals("activeIntegrityState",
                AsdAddon.integrityBlockedReason(DataIntegrityFsm.State.DIRTY, false, false,
                        "notBlocked", 1L, 0L, 0L, 0L));
        assertEquals("recoveryCooldown",
                AsdAddon.integrityBlockedReason(DataIntegrityFsm.State.RESYNC, false, false,
                        "notBlocked", 0L, 0L, 1L, 0L));
        assertEquals("holdoff",
                AsdAddon.integrityBlockedReason(DataIntegrityFsm.State.OK, false, true,
                        "notBlocked", 0L, 1L, 0L, 0L));
        assertEquals("staleCarry",
                AsdAddon.integrityBlockedReason(DataIntegrityFsm.State.OK, true, false,
                        "staleCarry", 0L, 0L, 0L, 1L));
        assertEquals("mixed",
                AsdAddon.integrityBlockedReason(null, false, false,
                        "notBlocked", 1L, 0L, 1L, 0L));
        assertEquals("notBlocked",
                AsdAddon.integrityBlockedReason(DataIntegrityFsm.State.OK, true, false,
                        "notBlocked", 1L, 1L, 1L, 1L));

        TestAddon addon = new TestAddon();
        assertFalse(addon.stableTradableWindowReachedForTest());
        addon.observeStableTradableWindowForTest(false, 1L, 0L);
        assertFalse(addon.stableTradableWindowReachedForTest());
        addon.observeStableTradableWindowForTest(true, 1L, 0L);
        assertTrue(addon.stableTradableWindowReachedForTest());
    }

    @Test
    void previousSessionWarningWaitsForResolvedAlias() {
        AsdAddon.resetPreviousSessionDisableWarningsForTest();

        TestAddon addon = new TestAddon();
        addon.ENABLED = false;
        addon.logEnabledStatusForTest("startup");
        assertEquals(0, addon.previousSessionDisableWarningCountForTest());

        addon.setAliasForTest("ES");
        addon.logEnabledStatusForTest("startup");
        assertEquals(1, addon.previousSessionDisableWarningCountForTest());
    }

    @Test
    void finalizedStatusRemainsConsistentAcrossRebuilds() {
        TestAddon addon = new TestAddon();
        addon.beginControlPlaneForTest(false, "startup-mode-unresolved");
        addon.resolveModeForTest(true, "thread-heuristic");

        AsdAddon.RuntimeTruthSnapshot before = addon.runtimeTruthForTest();
        addon.requestAutoReloadForTest(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK, 1_000_000_000L);
        addon.startAutoReloadForTest("test-rebuild-start");
        addon.completeAutoReloadForTest("test-rebuild-complete", 2_000_000_000L);
        AsdAddon.RuntimeTruthSnapshot after = addon.runtimeTruthForTest();

        assertTrue(before.replayDetected());
        assertTrue(after.replayDetected());
        assertTrue(before.forceReplay());
        assertTrue(after.forceReplay());
        assertEquals("PAPER", before.execMode());
        assertEquals("PAPER", after.execMode());
    }

    private static final class TestAddon extends AsdAddon {
        boolean flat = true;

        @Override
        boolean isFlatAndIdle() {
            return flat;
        }
    }
}
