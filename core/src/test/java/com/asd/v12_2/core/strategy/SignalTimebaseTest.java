package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.time.TimeSource;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SignalTimebaseTest {

    @Test
    void sweepClustersUseExchangeTimeInReplay() {
        long base = 1_000_000_000L;
        long[] exchTs = new long[] {
                base,
                base + 500_000L,
                base + 1_000_000L,
                base + 3_500_000L,
                base + 3_800_000L,
                base + 6_500_000L
        };
        long[] localNormal = exchTs;
        long localBase = 10_000_000L;
        long[] localFast = new long[] {
                localBase,
                localBase + 100_000L,
                localBase + 200_000L,
                localBase + 300_000L,
                localBase + 400_000L,
                localBase + 500_000L
        };

        long clustersNormal = runScenario(exchTs, localNormal);
        long clustersFast = runScenario(exchTs, localFast);

        assertEquals(clustersNormal, clustersFast);
        assertEquals(2L, clustersFast);
    }

    private static long runScenario(long[] exchTs, long[] localTs) {
        StrategyContext ctx = new StrategyContext("test", 1.0, new NoopGateway(),
                TimeSource.of(() -> 0L, () -> 0L), EngineConfig.defaults(), () -> {});
        ctx.setSignalTimebase(StrategyContext.SignalTimebase.EXCHANGE);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        for (int i = 0; i < exchTs.length; i++) {
            ctx.onTrade(100, 1, true, exchTs[i], localTs[i]);
        }
        return ctx.decisionTelemetry().sweepClusterEmitted();
    }

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size, String clientId) {
        }

        @Override
        public void cancel(String orderId) {
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }
    }
}
