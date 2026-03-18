package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.PaperExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class DecisionTelemetryTest {

    @Test
    void sweepAndAbsorptionTelemetryIncrements() {
        EngineConfig base = EngineConfig.defaults();
        EngineConfig config = new EngineConfig(base.ringCapacityBytes,
                base.bookWindowTicks,
                base.dirThreshold,
                base.fillThreshold,
                base.cooldownNs,
                base.maxInventory,
                base.maxConsecStops,
                base.maxTradesPerWindow,
                base.rejectionRateLimit,
                base.maxRejections,
                base.tradeWindowNs,
                base.sessionGating,
                base.blockLunch,
                base.sessionStartNs,
                base.sessionEndNs,
                base.lunchStartNs,
                base.lunchEndNs,
                base.captureEnabled,
                base.capturePath,
                base.captureBufferBytes,
                base.captureQueueDepth,
                base.captureAsync,
                base.idleStrategy,
                base.idleParkNs,
                base.allowReplayTimestampRewind,
                base.orderQty,
                base.targetTicks,
                base.stopTicks,
                base.keyLevelToleranceTicks,
                base.sweepMinVolume,
                base.sweepWindowNs,
                base.sweepMinLevels,
                base.sweepMaxVolume,
                base.sweepIcebergMaxDistTicks,
                base.sweepGapNs,
                base.distributionWindowNs,
                base.absorptionTriggerVolume,
                base.reloadClusterWindowNs,
                0.0,
                0L,
                base.absDecayHalfLifeNs,
                base.zSweepMin,
                base.modelWarmupSamples);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), System::nanoTime,
                config, null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        ctx.onMboAdd(1L, 1, Layouts.SIDE_BID, 100, 10, 0L, 0L);
        ctx.onMboReplace(1L, 1, Layouts.SIDE_BID, 100, 20, 0L, 0L);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, System.nanoTime());

        long now = System.nanoTime();
        ctx.onTrade(100, 5, false, 0L, now);
        ctx.onTrade(101, 5, true, 0L, now + 1_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertTrue(telemetry.icebergReloadDetected() > 0);
        assertTrue(telemetry.absorptionUpdated() > 0);
        assertTrue(telemetry.sweepClusterEmitted() > 0);
        assertNotEquals(StrategyContext.DecisionTelemetry.Reason.NONE, telemetry.lastReason());
    }

    @Test
    void paperTradeOutcomesAreAttributedByAdmissionPath() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        telemetry.setExecMode("PAPER");

        telemetry.onFsmFired(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE);
        telemetry.onOrderSent(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE);
        telemetry.recordPaperEntryFill(10L, 100, 1,
                StrategyContext.DecisionTelemetry.PaperEntryFillMode.SOFT_PASSIVE_TOUCH);
        telemetry.recordPaperTrade(10L, 20L, 100, 95, PaperExecutionAdapter.EXIT_STOP_HIT, -5.0, -62.5);

        telemetry.onFsmFired(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_NO_DISPLACEMENT_EXTENSION,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.VACUUM);
        telemetry.onOrderSent(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_NO_DISPLACEMENT_EXTENSION,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.VACUUM);
        telemetry.recordPaperEntryFill(30L, 100, 1,
                StrategyContext.DecisionTelemetry.PaperEntryFillMode.SOFT_MARKETABLE);
        telemetry.recordPaperTrade(30L, 40L, 100, 108, PaperExecutionAdapter.EXIT_TARGET_HIT, 8.0, 100.0);

        telemetry.onFsmFired(StrategyContext.DecisionTelemetry.AdmissionPath.STRICT,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE);
        telemetry.onOrderSent(StrategyContext.DecisionTelemetry.AdmissionPath.STRICT,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE);
        telemetry.recordPaperTrade(50L, 50L, 100, 100, PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT, 0.0, 0.0);

        assertEquals(1, telemetry.firedByAdmissionPath(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE));
        assertEquals(1, telemetry.firedByAdmissionPath(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_NO_DISPLACEMENT_EXTENSION));
        assertEquals(1, telemetry.firedByAdmissionPath(StrategyContext.DecisionTelemetry.AdmissionPath.STRICT));
        assertEquals(1, telemetry.paperStopsByAdmissionPath(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE));
        assertEquals(1, telemetry.paperTargetsByAdmissionPath(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_NO_DISPLACEMENT_EXTENSION));
        assertEquals(1, telemetry.paperTimeoutsByAdmissionPath(
                StrategyContext.DecisionTelemetry.AdmissionPath.STRICT));
        assertEquals(2, telemetry.firedByPlaybook(StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE));
        assertEquals(1, telemetry.firedByPlaybook(StrategyContext.DecisionTelemetry.TelemetryPlaybook.VACUUM));
        assertEquals(1, telemetry.paperStopsByPlaybook(StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE));
        assertEquals(1, telemetry.paperTargetsByPlaybook(StrategyContext.DecisionTelemetry.TelemetryPlaybook.VACUUM));
        assertEquals(1, telemetry.paperEntryFillsByMode(
                StrategyContext.DecisionTelemetry.PaperEntryFillMode.SOFT_PASSIVE_TOUCH));
        assertEquals(1, telemetry.paperEntryFillsByMode(
                StrategyContext.DecisionTelemetry.PaperEntryFillMode.SOFT_MARKETABLE));
        assertEquals(1, telemetry.paperStopsByFillMode(
                StrategyContext.DecisionTelemetry.PaperEntryFillMode.SOFT_PASSIVE_TOUCH));
        assertEquals(1, telemetry.paperTargetsByFillMode(
                StrategyContext.DecisionTelemetry.PaperEntryFillMode.SOFT_MARKETABLE));
        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.STRICT,
                telemetry.lastPaperTradeAdmissionPath());
        assertEquals(StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE,
                telemetry.lastPaperTradePlaybook());
        assertEquals(StrategyContext.DecisionTelemetry.PaperEntryFillMode.SOFT_MARKETABLE,
                telemetry.lastPaperEntryFillMode());
    }

    @Test
    void replayAbsorptionContinuationDoesNotOverwriteLastSentAdmissionPath() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        telemetry.onOrderSent(StrategyContext.DecisionTelemetry.AdmissionPath.STRICT);
        telemetry.onReplayNearThresholdAbsorptionContinuation(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_TIE);

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.STRICT,
                telemetry.lastSentAdmissionPath());
    }

    @Test
    void replayLongVacuumContinuationIsAttributedSeparately() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        telemetry.onReplayNearThresholdAbsorptionContinuation(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_LONG_VACUUM);
        telemetry.onReplaySweepWindowSoftContinuation();
        telemetry.onReplayLongVacuumSweepWindowSoftContinuation();
        telemetry.onBlockedNoAbsorption(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_TIE,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.VACUUM);
        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_TIE,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.VACUUM);

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_LONG_VACUUM,
                telemetry.lastReplayNearThresholdContinuationPath());
        assertEquals(1, telemetry.replayNearThresholdAbsorptionContinuation());
        assertEquals(1, telemetry.replayNearThresholdAbsorptionContinuationByAdmissionPath(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_LONG_VACUUM));
        assertEquals("strict_baseline=0,replay_exception=1;paths=long_vacuum:1",
                telemetry.replayNearThresholdContinuationAdmissionPathSummary());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(1, telemetry.replayLongVacuumSweepWindowSoftContinuation());
        assertEquals("strict_baseline=0,replay_exception=1;paths=dense_tie:1",
                telemetry.blockedNoAbsorptionAdmissionPathSummary());
        assertEquals("strict_baseline=0,replay_exception=1;paths=dense_tie:1",
                telemetry.noDisplacementAdmissionPathSummary());
        assertEquals("vacuum:1", telemetry.blockedNoAbsorptionPlaybookSummary());
        assertEquals("vacuum:1", telemetry.noDisplacementPlaybookSummary());
    }

    @Test
    void strictPathSummaryIncludesExplicitAlignmentCounters() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        telemetry.onFsmFired(StrategyContext.DecisionTelemetry.AdmissionPath.STRICT,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE);
        telemetry.onBlockedNoAbsorption(StrategyContext.DecisionTelemetry.AdmissionPath.STRICT,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.NONE);
        telemetry.onRejectSweepWindow(false);
        telemetry.onStrictSweepQualified();
        telemetry.onStrictSweepIntoAbsPassed();
        telemetry.onStrictSweepIntoAbsFailed();
        telemetry.recordStrictAbsorptionFailure("no_level", false);
        telemetry.recordStrictAbsorptionFailure("score_below", true);
        telemetry.recordStrictAbsorptionFailure("stale", true);
        telemetry.recordStrictAbsorptionFailure("score_below", false);
        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT,
                StrategyContext.DecisionTelemetry.AdmissionPath.STRICT,
                StrategyContext.DecisionTelemetry.TelemetryPlaybook.NONE);
        telemetry.onStrictNoDisplacementObserved();
        telemetry.onStrictNoDisplacementExpired();
        telemetry.onStrictNoDisplacementKilled();
        telemetry.onStrictNoDisplacementRecovered();
        telemetry.onStrictPlaybookFadeSelected();
        telemetry.onStrictPlaybookVacuumSelected();
        telemetry.onStrictPlaybookNone();

        String summary = telemetry.strictPathSummary();

        assertTrue(summary.contains("strictBaselineAdmitted=1"));
        assertTrue(summary.contains("strictBaselineBlockNoAbs=1"));
        assertTrue(summary.contains("strictBaselineNoDisplacement=1"));
        assertTrue(summary.contains("strictBaselineRejectSweepWindow=1"));
        assertTrue(summary.contains("strictSweepQualified=1"));
        assertTrue(summary.contains("strictSweepIntoAbsPassed=1"));
        assertTrue(summary.contains("strictSweepIntoAbsFailed=1"));
        assertTrue(summary.contains("strictAbsNoObserved=1"));
        assertTrue(summary.contains("strictAbsBelowFloor=1"));
        assertTrue(summary.contains("strictAbsExpired=1"));
        assertTrue(summary.contains("strictAbsInsufficientPersistence=1"));
        assertTrue(summary.contains("strictNoDisplacementObserved=1"));
        assertTrue(summary.contains("strictNoDisplacementExpired=1"));
        assertTrue(summary.contains("strictNoDisplacementKilled=1"));
        assertTrue(summary.contains("strictNoDisplacementRecovered=1"));
        assertTrue(summary.contains("strictPlaybookFadeSelected=1"));
        assertTrue(summary.contains("strictPlaybookVacuumSelected=1"));
        assertTrue(summary.contains("strictPlaybookNone=1"));
    }

    private static void seedAbsorption(StrategyContext ctx, int price, byte side, double zAbs, long nowNs) {
        try {
            var signalsField = StrategyContext.class.getDeclaredField("signals");
            signalsField.setAccessible(true);
            Object signals = signalsField.get(ctx);
            var absorptionField = signals.getClass().getDeclaredField("absorption");
            absorptionField.setAccessible(true);
            Object absorption = absorptionField.get(signals);
            var update = absorption.getClass().getDeclaredMethod("update", int.class, byte.class, double.class,
                    long.class, int.class, int.class);
            update.setAccessible(true);
            update.invoke(absorption, price, side, zAbs, nowNs, price, 10);
            update.invoke(absorption, price, side, zAbs, nowNs + 400_000_000L, price, 10);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size,
                                  String clientId) {
        }

        @Override
        public void cancel(String orderId) {
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }
    }
}
