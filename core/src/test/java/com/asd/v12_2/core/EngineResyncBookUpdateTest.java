package com.asd.v12_2.core;

import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertTrue;

final class EngineResyncBookUpdateTest {

    @Test
    void resyncWithoutSnapshotStillAppliesMbo() throws Exception {
        EngineConfig config = EngineConfig.defaults();
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), System::nanoTime, config, null);
        Engine engine = Engine.start(ctx, config);
        try {
            DataIntegrityFsm integrity = getIntegrity(engine);
            integrity.beginResync();

            EventBus bus = engine.bus();
            long now = System.nanoTime();
            bus.mboAdd(1L, 1, Layouts.SIDE_BID, 100, 10, now, 1L);
            bus.interval(now + 1_000L);

            assertTrue(waitForBook(engine, 500_000_000L));
        } finally {
            engine.closeGracefully(500L);
        }
    }

    private static boolean waitForBook(Engine engine, long timeoutNs) {
        long deadline = System.nanoTime() + timeoutNs;
        while (System.nanoTime() < deadline) {
            if (engine.bookSize() > 0) {
                return true;
            }
            Thread.onSpinWait();
        }
        return engine.bookSize() > 0;
    }

    private static DataIntegrityFsm getIntegrity(Engine engine) throws Exception {
        Field field = Engine.class.getDeclaredField("integrity");
        field.setAccessible(true);
        return (DataIntegrityFsm) field.get(engine);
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
