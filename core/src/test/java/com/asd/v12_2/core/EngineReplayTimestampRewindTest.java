package com.asd.v12_2.core;

import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class EngineReplayTimestampRewindTest {

    @Test
    void replayTimestampRewindDoesNotTriggerReloadOrCancelAll() {
        CountingGateway gateway = new CountingGateway();
        AtomicInteger reloads = new AtomicInteger();
        EngineConfig config = EngineConfig.defaults().withAllowReplayTimestampRewind(true);
        Engine[] engineRef = new Engine[1];
        StrategyContext ctx = new StrategyContext("TEST", 1.0, gateway,
                () -> engineRef[0] != null ? engineRef[0].now() : System.nanoTime(),
                config, reloads::incrementAndGet);
        Engine engine = Engine.start(ctx, config);
        engineRef[0] = engine;
        EventBus bus = engine.bus();
        try {
            bus.mboAdd(1L, 1, Layouts.SIDE_BID, 100, 1, 2_000_000L, 1L);
            bus.mboAdd(2L, 2, Layouts.SIDE_BID, 101, 1, 1_000_000L, 1L);
            bus.flush(500L);

            assertEquals(0, gateway.cancelAllCount);
            assertEquals(0, reloads.get());
            assertEquals(DataIntegrityFsm.State.RESYNC, ctx.getIntegrityFsm().state());
        } finally {
            engine.close();
        }
    }

    private static final class CountingGateway implements ExecutionEngine.Gateway {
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
