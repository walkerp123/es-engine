package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.events.InternalEventJournal;
import com.asd.v12_2.core.events.SelectionDecisionEvent;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.signals.SweepClusterer;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class SelectionDecisionReasonContractTest {

    private static final long BASE_TIME_NS = 3_000_000_000L;

    @Test
    void sweepWindowRejectPublishesExplicitSpecReason() throws Exception {
        StrategyContext ctx = buildContext(1, 0.0, 500L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 2, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        SelectionDecisionEvent decision = ctx.internalEventJournal().lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_SWEEP_WINDOW,
                ctx.decisionTelemetry().lastReason());
    }

    @Test
    void pendingEntryStatePublishesPendingEntryInternalReasonAndSpecPositionCode() throws Exception {
        StrategyContext ctx = buildContext(1, 0.0, 0L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);
        getFsm(ctx).forceState(StrategyFsm.State.ARMED);

        SweepClusterer.Cluster cluster = cluster(100, true, 2, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        SelectionDecisionEvent decision = ctx.internalEventJournal().lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("POSITION_NOT_FLAT", decision.reasonCode());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.BLOCKED_PENDING_ENTRY,
                ctx.decisionTelemetry().lastReason());
    }

    @Test
    void inTradeStateKeepsPositionNotFlatReason() throws Exception {
        StrategyContext ctx = buildContext(1, 0.0, 0L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);
        ctx.onStatus(0.0, 1, 100.0, BASE_TIME_NS);
        getFsm(ctx).forceState(StrategyFsm.State.IN_TRADE);

        SweepClusterer.Cluster cluster = cluster(100, true, 2, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        SelectionDecisionEvent decision = ctx.internalEventJournal().lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("POSITION_NOT_FLAT", decision.reasonCode());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.BLOCKED_POSITION_NOT_FLAT,
                ctx.decisionTelemetry().lastReason());
        assertEquals("LONG_OPEN", ctx.decisionTelemetry().positionState());
    }

    @Test
    void integrityGatedPendingIntentPublishesExplicitSpecReason() {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, null, null, 1_000_000L, 100_000L);
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        RiskManager risk = new RiskManager(10);
        FeatureSet features = qualifyingFeatures();
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        integrity.onOrphanUpdate();
        assertTrue(integrity.signalsGated());

        fsm.setInternalEventSink(journal);
        fsm.setDecisionTelemetry(telemetry);
        fsm.arm(true, 100, 1, "entry");
        fsm.onEvent(integrity, features, null, exec, risk, 1_000_000L);

        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("INTEGRITY_NOT_OK", decision.reasonCode());
        assertEquals(1, telemetry.blockedIntegrityNotOk());
        assertEquals(1, telemetry.integrityBlocksDueToActiveState());
        assertEquals(0, telemetry.integrityBlocksDueToHoldoff());
        assertEquals(0, telemetry.integrityBlocksDueToStaleCarry());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void clearedIntegrityStateClearsBlockedCarryDeterministically() {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, null, null, 1_000_000L, 100_000L);
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        RiskManager risk = new RiskManager(10);
        FeatureSet features = qualifyingFeatures();
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        fsm.setInternalEventSink(journal);
        fsm.setDecisionTelemetry(telemetry);
        integrity.setClock(() -> 1_050_000_000L);
        integrity.beginResync();
        integrity.resyncComplete(true, 1_000_000_000L);

        fsm.arm(true, 100, 1, "entry");
        fsm.onEvent(integrity, features, null, exec, risk, 1_050_000_000L);
        assertEquals(1, telemetry.integrityBlocksDueToHoldoff());
        assertEquals(0, telemetry.integrityBlocksCleared());

        integrity.setClock(() -> 1_250_000_000L);
        fsm.arm(true, 100, 1, "entry");
        fsm.onEvent(integrity, features, null, exec, risk, 1_250_000_000L);

        assertEquals(1, telemetry.integrityBlocksDueToHoldoff());
        assertEquals(1, telemetry.integrityBlocksCleared());
        assertEquals(0, telemetry.integrityBlocksDueToStaleCarry());
        assertEquals("notBlocked", telemetry.latestIntegrityBlockCause());
    }

    @Test
    void staleCarryCannotKeepDataNotOkAliveAfterHealthySoftWindow() {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, null, null, 1_000_000L, 100_000L);
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        RiskManager risk = new RiskManager(10);
        FeatureSet features = qualifyingFeatures();
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        fsm.setInternalEventSink(journal);
        fsm.setDecisionTelemetry(telemetry);
        integrity.setReplayOrphanRequiresConsecutiveIntervals(true);
        integrity.setReplayLiquidityMismatchRequiresConsecutiveIntervals(true);
        integrity.setReplayRecoveryConvergencePolicy(1, 3, 2, 6);
        for (int interval = 0; interval < 5; interval++) {
            integrity.onOrphanUpdate();
            integrity.onInterval(1_000_000_000L + (interval * 1_000_000_000L));
        }
        assertEquals(DataIntegrityFsm.State.SUSPECT, integrity.state());
        fsm.arm(true, 100, 1, "entry");
        fsm.onEvent(integrity, features, null, exec, risk, 1_000_000L);
        assertEquals(1, telemetry.blockedIntegrityNotOk());
        assertEquals("activeIntegrityState", telemetry.latestIntegrityBlockCause());

        integrity.onInterval(6_000_000_000L);
        assertEquals(DataIntegrityFsm.State.OK, integrity.state());
        integrity.setClock(() -> 6_250_000_000L);
        fsm.arm(true, 100, 1, "entry");
        fsm.onEvent(integrity, features, null, exec, risk, 6_250_000_000L);

        assertEquals(1, telemetry.blockedIntegrityNotOk());
        assertEquals(0, telemetry.integrityBlocksDueToStaleCarry());
        assertEquals(1, telemetry.integrityBlocksCleared());
        assertEquals("notBlocked", telemetry.latestIntegrityBlockCause());
    }

    @Test
    void resyncIntegrityBlocksCountAsRecoveryCooldownNotStaleCarry() {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, null, null, 1_000_000L, 100_000L);
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        RiskManager risk = new RiskManager(10);
        FeatureSet features = qualifyingFeatures();
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        fsm.setInternalEventSink(journal);
        fsm.setDecisionTelemetry(telemetry);
        integrity.beginResync();

        fsm.arm(true, 100, 1, "entry");
        fsm.onEvent(integrity, features, null, exec, risk, 1_000_000L);

        assertEquals(1, telemetry.blockedIntegrityNotOk());
        assertEquals(1, telemetry.integrityBlocksDueToRecoveryCooldown());
        assertEquals(0, telemetry.integrityBlocksDueToStaleCarry());
        assertEquals(0, telemetry.integrityBlocksDueToHoldoff());
    }

    @Test
    void selectionPathIntegrityBlockClassificationMatchesRuntimeTruth() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyContext.classifyIntegrityBlockCause(new StrategyContext.RuntimeStatusSnapshot(
                null, null, null, DataIntegrityFsm.State.DIRTY, false, 0L, false, false, false), telemetry);
        StrategyContext.classifyIntegrityBlockCause(new StrategyContext.RuntimeStatusSnapshot(
                null, null, null, DataIntegrityFsm.State.RESYNC, false, 0L, false, false, false), telemetry);
        StrategyContext.classifyIntegrityBlockCause(new StrategyContext.RuntimeStatusSnapshot(
                null, null, null, DataIntegrityFsm.State.OK, true, 200L, false, false, false), telemetry);
        StrategyContext.classifyIntegrityBlockCause(new StrategyContext.RuntimeStatusSnapshot(
                null, null, null, DataIntegrityFsm.State.OK, false, 0L, false, false, false), telemetry);

        assertEquals(1, telemetry.integrityBlocksDueToActiveState());
        assertEquals(1, telemetry.integrityBlocksDueToRecoveryCooldown());
        assertEquals(1, telemetry.integrityBlocksDueToHoldoff());
        assertEquals(1, telemetry.integrityBlocksDueToStaleCarry());
        assertEquals("staleCarry", telemetry.latestIntegrityBlockCause());
    }

    private static StrategyContext buildContext(int minLevels, double zSweepMin, long sweepWindowNs) {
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
                sweepWindowNs,
                minLevels,
                base.sweepMaxVolume,
                base.sweepIcebergMaxDistTicks,
                base.sweepGapNs,
                base.distributionWindowNs,
                base.absorptionTriggerVolume,
                base.reloadClusterWindowNs,
                0.0,
                0L,
                base.absDecayHalfLifeNs,
                zSweepMin,
                base.modelWarmupSamples);
        return new StrategyContext("TEST", 1.0, new NoopGateway(), () -> 0L, config, null);
    }

    private static SweepClusterer.Cluster cluster(int price, boolean sellAggressor, int levels, int totalVolume,
                                                  long startNs, long endNs, double zVol) {
        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = sellAggressor;
        cluster.startPrice = price;
        cluster.endPrice = price;
        cluster.minPrice = price;
        cluster.maxPrice = price;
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
    }

    private static StrategyFsm getFsm(StrategyContext ctx) throws Exception {
        var field = StrategyContext.class.getDeclaredField("fsm");
        field.setAccessible(true);
        return (StrategyFsm) field.get(ctx);
    }

    private static FeatureSet qualifyingFeatures() {
        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.zSweep = 1.0;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 1.0;
        features.distCompleted = true;
        return features;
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

    private static final class RecordingExecutionAdapter implements ExecutionAdapter {
        private int executeEntryCalls;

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
            executeEntryCalls++;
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
            return false;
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
}
