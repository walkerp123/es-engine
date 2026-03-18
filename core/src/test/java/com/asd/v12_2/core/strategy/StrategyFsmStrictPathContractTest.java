package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.events.InternalEventJournal;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.signals.SweepClusterer;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class StrategyFsmStrictPathContractTest {

    private static final long BASE_TIME_NS = 3_000_000_000L;

    @Test
    void strictSweepDecisionMatchesSpec() throws Exception {
        StrategyContext minLevelsCtx = buildContext(1, 0.6, 2, 2.0);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        minLevelsCtx.bind(book, integrity);
        seedAbsorption(minLevelsCtx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster tooFewLevels = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(minLevelsCtx, tooFewLevels, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        assertNotEquals(StrategyFsm.State.ARMED, getFsm(minLevelsCtx).state());
        assertEquals(1, minLevelsCtx.decisionTelemetry().rejectSweepMinLevels());
        assertEquals(0, minLevelsCtx.decisionTelemetry().strictSweepQualified());

        StrategyContext zCtx = buildContext(1, 0.6, 1, 2.0);
        integrity = new DataIntegrityFsm();
        book = new OrderBookMboWindow(integrity);
        zCtx.bind(book, integrity);
        seedAbsorption(zCtx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster lowZ = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 11_000L, BASE_TIME_NS + 12_000L, 1.0);
        invokeHandleSweepCluster(zCtx, lowZ, BASE_TIME_NS + 12_000L, BASE_TIME_NS + 12_000L);

        assertNotEquals(StrategyFsm.State.ARMED, getFsm(zCtx).state());
        assertEquals(1, zCtx.decisionTelemetry().rejectSweepZ());
        assertEquals(0, zCtx.decisionTelemetry().strictSweepQualified());
    }

    @Test
    void strictSweepIntoAbsDecisionMatchesSpec() throws Exception {
        StrategyContext wrongSideCtx = buildContext(2, 0.0, 1, 0.0);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        wrongSideCtx.bind(book, integrity);
        seedAbsorption(wrongSideCtx, 100, Layouts.SIDE_ASK, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster wrongSide = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(wrongSideCtx, wrongSide, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        assertEquals(1, wrongSideCtx.decisionTelemetry().strictSweepQualified());
        assertEquals(1, wrongSideCtx.decisionTelemetry().strictSweepIntoAbsFailed());
        assertEquals(0, wrongSideCtx.decisionTelemetry().blockedNoAbsorption());
        assertEquals(1, wrongSideCtx.decisionTelemetry().blockedSweepNotIntoAbs());
        assertEquals(0, wrongSideCtx.decisionTelemetry().noDisplacement());

        StrategyContext passCtx = buildContext(2, 0.0, 1, 0.0);
        integrity = new DataIntegrityFsm();
        book = new OrderBookMboWindow(integrity);
        passCtx.bind(book, integrity);
        seedAbsorption(passCtx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster pass = cluster(105, 101, true, 1, 50,
                BASE_TIME_NS + 21_000L, BASE_TIME_NS + 22_000L, 3.0);
        invokeHandleSweepCluster(passCtx, pass, BASE_TIME_NS + 22_000L, BASE_TIME_NS + 22_000L);

        assertEquals(StrategyFsm.State.ARMED, getFsm(passCtx).state());
        assertEquals(1, passCtx.decisionTelemetry().strictSweepQualified());
        assertEquals(1, passCtx.decisionTelemetry().strictSweepIntoAbsPassed());
        assertEquals(0, passCtx.decisionTelemetry().strictSweepIntoAbsFailed());
    }

    @Test
    void noReplayExceptionPathCanLeakIntoFullFidelityStrictPath() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setAbsorptionMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 0.8, 1.0);

        FeatureSet features = noDisplacementFeatures();
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 503_000_000L);

        assertEquals(1, telemetry.strictBaselineNoDisplacement());
        assertEquals(0, telemetry.replayExceptionNoDisplacement());
        assertTrue(telemetry.noDisplacementAdmissionPathSummary().contains("strict_baseline=1,replay_exception=0"));
    }

    private static StrategyContext buildContext(int impactProximityTicks, double zAbsMin,
                                                int sweepMinLevels, double zSweepMin) {
        EngineConfig base = EngineConfig.defaults();
        EngineConfig.A3Params a3 = new EngineConfig.A3Params();
        a3.impactProximityTicks = impactProximityTicks;
        a3.activeWindowTicks = 10;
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
                sweepMinLevels,
                base.sweepMaxVolume,
                base.sweepIcebergMaxDistTicks,
                base.sweepGapNs,
                base.distributionWindowNs,
                base.absorptionTriggerVolume,
                base.reloadClusterWindowNs,
                zAbsMin,
                base.absMinPersistNs,
                base.absDecayHalfLifeNs,
                zSweepMin,
                base.modelWarmupSamples,
                a3);
        return new StrategyContext("TEST", 1.0, new NoopGateway(), () -> 0L, config, null);
    }

    private static SweepClusterer.Cluster cluster(int startPrice, int endPrice, boolean sellAggressor, int levels,
                                                  int totalVolume, long startNs, long endNs, double zVol) {
        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = sellAggressor;
        cluster.startPrice = startPrice;
        cluster.endPrice = endPrice;
        cluster.minPrice = Math.min(startPrice, endPrice);
        cluster.maxPrice = Math.max(startPrice, endPrice);
        cluster.levelsCleared = levels;
        cluster.totalVolume = totalVolume;
        cluster.startNs = startNs;
        cluster.endNs = endNs;
        cluster.zVol = zVol;
        cluster.zSweep = Math.max(Math.abs(cluster.zVel), Math.abs(cluster.zVol));
        return cluster;
    }

    private static void invokeHandleSweepCluster(StrategyContext ctx, SweepClusterer.Cluster cluster, long signalNowNs,
                                                 long localNowNs) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("handleSweepCluster",
                SweepClusterer.Cluster.class, long.class, long.class);
        method.setAccessible(true);
        method.invoke(ctx, cluster, signalNowNs, localNowNs);
    }

    private static void seedAbsorption(StrategyContext ctx, int price, byte side, double zAbs, long nowNs)
            throws Exception {
        Field signalsField = StrategyContext.class.getDeclaredField("signals");
        signalsField.setAccessible(true);
        Object signals = signalsField.get(ctx);
        Field absorptionField = signals.getClass().getDeclaredField("absorption");
        absorptionField.setAccessible(true);
        Object absorption = absorptionField.get(signals);
        Method update = absorption.getClass().getDeclaredMethod("update", int.class, byte.class, double.class,
                long.class, int.class, int.class);
        update.setAccessible(true);
        update.invoke(absorption, price, side, zAbs, nowNs, price, 10);
        update.invoke(absorption, price, side, zAbs, nowNs + 400_000_000L, price, 10);
    }

    private static StrategyFsm getFsm(StrategyContext ctx) throws Exception {
        Field field = StrategyContext.class.getDeclaredField("fsm");
        field.setAccessible(true);
        return (StrategyFsm) field.get(ctx);
    }

    private static FeatureSet noDisplacementFeatures() {
        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.zSweep = 1.0;
        features.distCompleted = true;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;
        return features;
    }

    private static final class RecordingExecutionAdapter implements ExecutionAdapter {
        @Override
        public ExecMode getExecMode() {
            return ExecMode.LIVE;
        }

        @Override
        public void setListener(ExecutionEngine.ExecutionListener listener) {
        }

        @Override
        public void setInstrument(String alias, double tickSize) {
        }

        @Override
        public void setRiskManager(RiskManager riskManager) {
        }

        @Override
        public void configureAutoBracketWithOffsets(int targetTicksOffset, int stopTicksOffset, int stopLimitTicksOffset) {
        }

        @Override
        public void executeEntry(OrderIntent intent, long ttlNs, long nowNs) {
        }

        @Override
        public void placeBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int size) {
        }

        @Override
        public void cancelBracketOrders() {
        }

        @Override
        public void cancelAll() {
        }

        @Override
        public void flatten() {
        }

        @Override
        public ExecutionEngine.EntryCancelResult cancelEntryIfExpired(long nowNs) {
            return ExecutionEngine.EntryCancelResult.NOT_EXPIRED;
        }

        @Override
        public boolean checkReconciliation(long nowNs) {
            return true;
        }

        @Override
        public void updateExchangeTime(long exchangeTimeNs) {
        }

        @Override
        public void updatePosition(int position, int lastPriceTicks) {
        }

        @Override
        public boolean hasActiveEntry() {
            return false;
        }

        @Override
        public boolean hasWorkingOrder() {
            return false;
        }

        @Override
        public void clearWorkingFlag() {
        }

        @Override
        public boolean isAutoBracketEnabled() {
            return false;
        }

        @Override
        public void disableAutoBracket() {
        }

        @Override
        public void onOrderUpdate(ExecutionEngine.IOrderUpdate update) {
        }

        @Override
        public void onExecution(ExecutionEngine.IExecutionUpdate update) {
        }

        @Override
        public long getOrderAcks() {
            return 0;
        }

        @Override
        public long getOrderCancels() {
            return 0;
        }

        @Override
        public long getOrderFills() {
            return 0;
        }

        @Override
        public int getActiveOcoPairs() {
            return 0;
        }

        @Override
        public long getLastOrderActionTimestampNs() {
            return 0;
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
