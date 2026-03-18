package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.GlobalTradingLock;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.signals.SweepClusterer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class DistributionPlaybookIntentTest {

    @BeforeEach
    void setUp() {
        GlobalTradingLock.resetForTesting();
    }

    @Test
    void resolvedPlaybookControlsEntryDirection() throws Exception {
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
                1,
                base.sweepMaxVolume,
                base.sweepIcebergMaxDistTicks,
                base.sweepGapNs,
                1_000L,
                base.absorptionTriggerVolume,
                base.reloadClusterWindowNs,
                base.zAbsMin,
                base.absMinPersistNs,
                base.absDecayHalfLifeNs,
                base.zSweepMin,
                base.modelWarmupSamples);
        RecordingGateway gateway = new RecordingGateway();
        // Use a controlled clock at 0 to avoid warmup gate blocking
        StrategyContext ctx = new StrategyContext("TEST", 1.0, gateway, () -> 0L, config, null);
        ctx.setSelectionEnabled(false);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        // Use timestamps after warmup period (>2 seconds = 2_000_000_000 ns)
        long baseNs = 3_000_000_000L;

        book.onOrder(1L, 1, 100, 5, true);
        book.onOrder(2L, 2, 101, 5, false);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, baseNs);
        assertTrue(getSignals(ctx).absorptionStrength() > 0.0);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 100;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 100;
        cluster.levelsCleared = 1;
        cluster.totalVolume = 1;
        cluster.startNs = baseNs + 1_000L;
        cluster.endNs = baseNs + 2_000L;
        cluster.zVol = 3.0;
        cluster.zVel = 1.0;
        cluster.zSweep = Math.max(Math.abs(cluster.zVel), Math.abs(cluster.zVol));

        invokeHandleSweepCluster(ctx, cluster, baseNs + 2_000L, baseNs + 2_000L);
        assertTrue(ctx.decisionTelemetry().sweepIntoAbsorption() > 0);

        book.onOrder(3L, 3, 100, 10, true);
        book.replace(2L, 2, 102, 5, Layouts.SIDE_ASK);

        ctx.onInterval(baseNs + 10_000L);
        var features = getFeatures(ctx);
        assertTrue(features.distCompleted);
        assertTrue(features.distPlaybookConfidence >= 0.5);
        boolean fade = features.distPlaybook == 1.0;
        assertTrue(fade || features.distPlaybook == 2.0 || features.distPlaybook == -1.0,
                "expected resolved playbook, got " + features.distPlaybook);
        ctx.onInterval(baseNs + 10_001L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertTrue(telemetry.fsmArmed() > 0);
        assertTrue(telemetry.orderSent() > 0);
        assertEquals(StrategyFsm.State.FIRING, getFsm(ctx).state());
        assertTrue(gateway.sent);
        assertEquals(fade, gateway.lastIsBuy);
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

    private static com.asd.v12_2.core.stats.FeatureSet getFeatures(StrategyContext ctx) throws Exception {
        var field = StrategyContext.class.getDeclaredField("features");
        field.setAccessible(true);
        return (com.asd.v12_2.core.stats.FeatureSet) field.get(ctx);
    }

    private static com.asd.v12_2.core.signals.AsdSignalEngine getSignals(StrategyContext ctx) throws Exception {
        var field = StrategyContext.class.getDeclaredField("signals");
        field.setAccessible(true);
        return (com.asd.v12_2.core.signals.AsdSignalEngine) field.get(ctx);
    }

    private static StrategyFsm getFsm(StrategyContext ctx) throws Exception {
        var field = StrategyContext.class.getDeclaredField("fsm");
        field.setAccessible(true);
        return (StrategyFsm) field.get(ctx);
    }

    private static final class RecordingGateway implements ExecutionEngine.Gateway {
        private boolean sent;
        private boolean lastIsBuy;

        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
            sent = true;
            lastIsBuy = isBuy;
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
