package com.asd.v12_2.core.exec;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class ExecutionEngineCancelAllCooldownTest {

    @Test
    void cancelAllRespectsCooldown() {
        TestGateway gateway = new TestGateway();
        AtomicLong nowNs = new AtomicLong(1_000_000_000L);
        ExecutionEngine engine = new ExecutionEngine(gateway, nowNs::get);

        engine.executeNew(true, 100, 1, "a");
        engine.cancelAll();
        assertEquals(1, gateway.cancelAllCount);

        engine.executeNew(true, 101, 1, "b");
        engine.cancelAll();
        assertEquals(1, gateway.cancelAllCount);

        assertEquals(2, engine.cancelAllRequested());
        assertEquals(1, engine.cancelAllSuppressedCooldown());
        assertEquals(0, engine.cancelAllSuppressedNoWorkingOrders());
    }

    private static final class TestGateway implements ExecutionEngine.Gateway {
        private int cancelAllCount;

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

        @Override
        public void cancelAll() {
            cancelAllCount++;
        }
    }
}
