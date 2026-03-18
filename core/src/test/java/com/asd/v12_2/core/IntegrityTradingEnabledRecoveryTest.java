package com.asd.v12_2.core;

import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.GlobalTradingLock;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class IntegrityTradingEnabledRecoveryTest {

    @BeforeEach
    void setUp() {
        GlobalTradingLock.resetForTesting();
    }

    @Test
    void tradingEnabledRecoversWhenIntegrityReturnsOk() {
        EngineConfig config = EngineConfig.defaults();
        AtomicLong clock = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), clock::get, config, null);
        Engine engine = Engine.start(ctx, config);
        try {
            EventBus bus = engine.bus();
            bus.mboReplace(1L, 1, Layouts.SIDE_UNKNOWN, 100, 10, 0L, 1L);
            bus.mboReplace(2L, 2, Layouts.SIDE_UNKNOWN, 101, 5, 0L, 2L);

            assertTrue(waitForState(engine, DataIntegrityFsm.State.SUSPECT, 500_000_000L));

            // Send intervals to trigger recovery - need to wait for holdoff (200ms) after OK
            long base = 3_000_000_000L;
            clock.set(base);
            bus.interval(base + 1_000_000L);
            bus.interval(base + 2_000_000L);
            bus.interval(base + 3_000_000L);
            bus.interval(base + 4_000_000L);

            assertTrue(waitForState(engine, DataIntegrityFsm.State.OK, 500_000_000L));
            
            // After state goes OK, we need to send intervals past the 200ms holdoff period
            // The holdoff is 200_000_000ns = 200ms
            long postOkBase = base + 10_000_000L;
            clock.set(postOkBase + 250_000_000L);
            bus.interval(postOkBase + 250_000_000L); // 250ms after OK should clear holdoff

            assertTrue(waitForTradingEnabled(ctx, 500_000_000L),
                    "tradingEnabled should recover when integrity returns OK");
        } finally {
            engine.closeGracefully(500L);
        }
    }

    private static boolean waitForState(Engine engine, DataIntegrityFsm.State state, long timeoutNs) {
        long deadline = System.nanoTime() + timeoutNs;
        while (System.nanoTime() < deadline) {
            if (engine.integrityState() == state) {
                return true;
            }
            Thread.onSpinWait();
        }
        return engine.integrityState() == state;
    }

    private static boolean waitForTradingEnabled(StrategyContext ctx, long timeoutNs) {
        long deadline = System.nanoTime() + timeoutNs;
        while (System.nanoTime() < deadline) {
            if (ctx.isTradingEnabled()) {
                return true;
            }
            Thread.onSpinWait();
        }
        return ctx.isTradingEnabled();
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
