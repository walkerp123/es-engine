package com.asd.v12_2.core;

import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EngineSnapshotResyncTest {

    @Test
    void snapshotResyncKeepsSnapshotOrders() {
        AtomicLong clock = new AtomicLong(1_000L);
        LongSupplier timeSource = clock::get;
        StrategyContext context = new StrategyContext("TEST", 1.0, new NoopGateway(), timeSource,
                EngineConfig.defaults(), null);
        try (Engine engine = Engine.start(context)) {
            EventBus bus = engine.bus();
            bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_START);
            bus.mboAdd(123L, 456, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
            bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_END);
            bus.flush(500L);
            awaitCondition(() -> engine.bookSize() == 1 && engine.integrityOk(), 2_000_000_000L);
            assertEquals(1, engine.bookSize());
            assertTrue(engine.integrityOk());
        }
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutNs) {
        long start = System.nanoTime();
        while (System.nanoTime() - start < timeoutNs) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("Timed out waiting for condition");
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
