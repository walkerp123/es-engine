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

import static org.junit.jupiter.api.Assertions.assertTrue;

final class StrategyContextSuspectVotTest {

    @BeforeEach
    void setUp() {
        GlobalTradingLock.resetForTesting();
    }

    @Test
    void votGeneratedWhileIntegritySuspect() throws Exception {
        EngineConfig config = EngineConfig.defaults();
        // Use a controlled clock at 0 to avoid warmup gate blocking
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), () -> 0L, config, null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        // Enable forceReplayMode to allow VOT generation during integrity gating
        ctx.setForceReplayMode(true);

        integrity.onOrphanUpdate();
        // Use timestamps after warmup period (>2 seconds = 2_000_000_000 ns)
        long baseNs = 3_000_000_000L;
        ctx.onIntegrityStateChange(integrity.state(), baseNs);

        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, baseNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 105;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 105;
        cluster.levelsCleared = 3;
        cluster.totalVolume = 50;
        cluster.startNs = baseNs + 1_000L;
        cluster.endNs = baseNs + 1_500L;
        cluster.zVol = 3.0;
        cluster.zVel = 1.0;
        cluster.zSweep = Math.max(Math.abs(cluster.zVel), Math.abs(cluster.zVol));

        invokeHandleSweepCluster(ctx, cluster, baseNs + 2_000L, baseNs + 2_000L);
        ctx.onInterval(baseNs + 3_000L);

        assertTrue(ctx.decisionTelemetry().votGenerated() > 0);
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
