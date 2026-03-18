package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.PaperExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.lifecycle.PositionExecutionFsm;
import com.asd.v12_2.core.time.TimeSource;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class StrategyContextPositionExecutionTest {

    @Test
    void entryCallbacksTrackPendingExitPendingAndFlat() {
        AtomicLong clock = new AtomicLong(3_000_000_000L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.thinMarketDefaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        assertEquals(PositionExecutionFsm.State.FLAT, ctx.positionExecutionState());

        ctx.onEntrySubmitted(true, 100, 1, clock.get());
        assertEquals(PositionExecutionFsm.State.ENTRY_PENDING, ctx.positionExecutionState());

        clock.addAndGet(1_000_000L);
        ctx.onEntryFilled(1, true, 100);
        assertEquals(PositionExecutionFsm.State.EXIT_PENDING, ctx.positionExecutionState());

        clock.addAndGet(1_000_000L);
        ctx.onBracketExited(1, true);
        assertEquals(PositionExecutionFsm.State.FLAT, ctx.positionExecutionState());
    }

    @Test
    void statusCallbacksTrackLongOpenAndFlat() {
        AtomicLong clock = new AtomicLong(3_000_000_000L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        ctx.onStatus(0.0, 1, 100.0, clock.get());
        assertEquals(PositionExecutionFsm.State.LONG_OPEN, ctx.positionExecutionState());

        clock.addAndGet(1_000_000L);
        ctx.onStatus(0.0, 0, 100.0, clock.get());
        assertEquals(PositionExecutionFsm.State.FLAT, ctx.positionExecutionState());
    }

    @Test
    void errorRecoveryIsExplicitOnBracketFailure() {
        AtomicLong clock = new AtomicLong(3_000_000_000L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.thinMarketDefaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        ctx.onEntrySubmitted(true, 100, 1, clock.get());
        clock.addAndGet(1_000_000L);
        ctx.onEntryFilled(1, true, 100);
        clock.addAndGet(1_000_000L);
        ctx.onBracketPlacementFailed("reject");

        assertEquals(PositionExecutionFsm.State.ERROR_RECOVERY, ctx.positionExecutionState());
        assertEquals("ERROR_RECOVERY", ctx.decisionTelemetry().positionState());
    }

    @Test
    void paperEntryTimeoutOnMarketTickReturnsFiringStrategyToCooldown() throws Exception {
        AtomicLong clock = new AtomicLong(3_000_000_000L);
        StrategyContext ctx = new StrategyContext("REPLAY", 0.25, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.thinMarketDefaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        PaperExecutionAdapter paper = (PaperExecutionAdapter) ctx.getExecutionAdapter();
        long t0 = clock.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 500_000_000L, t0);

        assertEquals(PositionExecutionFsm.State.ENTRY_PENDING, ctx.positionExecutionState());
        getStrategyFsm(ctx).forceState(StrategyFsm.State.FIRING);

        clock.addAndGet(600_000_000L);
        paper.onMarketTick(clock.get(), 101, 102);

        assertEquals(PositionExecutionFsm.State.FLAT, ctx.positionExecutionState());
        assertEquals(StrategyFsm.State.COOLDOWN, ctx.runtimeStatusSnapshot(clock.get()).strategyFsmState());
        assertEquals(1, ctx.decisionTelemetry().paperEntryTimeouts());
    }

    private static StrategyFsm getStrategyFsm(StrategyContext ctx) throws Exception {
        Field field = StrategyContext.class.getDeclaredField("fsm");
        field.setAccessible(true);
        return (StrategyFsm) field.get(ctx);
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
