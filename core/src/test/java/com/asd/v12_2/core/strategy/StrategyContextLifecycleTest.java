package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.lifecycle.EngineLifecycleFsm;
import com.asd.v12_2.core.signals.AsdSignalEngine;
import com.asd.v12_2.core.time.TimeSource;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class StrategyContextLifecycleTest {

    @Test
    void lifecycleTracksWarmupReadyAndActiveStates() {
        AtomicLong clock = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        assertEquals(EngineLifecycleFsm.State.WARMUP, ctx.engineLifecycleState());
        assertFalse(ctx.isTradingEnabled());
        assertFalse(ctx.canSendOrdersNow());

        clock.set(3_000_000_000L);
        ctx.onInterval(clock.get());

        assertEquals(EngineLifecycleFsm.State.ACTIVE, ctx.engineLifecycleState());
        assertTrue(ctx.isTradingEnabled());
        assertTrue(ctx.canSendOrdersNow());

        ctx.setEnabled(false);

        assertEquals(EngineLifecycleFsm.State.READY, ctx.engineLifecycleState());
        assertFalse(ctx.isTradingEnabled());
        assertFalse(ctx.canSendOrdersNow());
    }

    @Test
    void lifecycleTripsHaltAndErrorStates() {
        AtomicLong clock = new AtomicLong(3_000_000_000L);
        StrategyContext halted = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        halted.bind(book, integrity);
        halted.onInterval(clock.get());

        halted.onHalt();
        assertEquals(EngineLifecycleFsm.State.HALTED, halted.engineLifecycleState());
        assertFalse(halted.isTradingEnabled());

        StrategyContext errored = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        DataIntegrityFsm errorIntegrity = new DataIntegrityFsm();
        errored.bind(new OrderBookMboWindow(errorIntegrity), errorIntegrity);
        errored.onInterval(clock.get());
        errored.onResyncTimeout(clock.get());

        assertEquals(EngineLifecycleFsm.State.ERROR, errored.engineLifecycleState());
        assertFalse(errored.isTradingEnabled());
        assertEquals("ERROR", errored.decisionTelemetry().engineState());
    }

    @Test
    void tradingEnabledFollowsIntegrityFsmInsteadOfStaleCallbackValue() {
        AtomicLong clock = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        clock.set(3_000_000_000L);
        ctx.onInterval(clock.get());

        assertTrue(ctx.isTradingEnabled());
        assertFalse(ctx.isIntegrityHoldoffActive());

        // Deliberately send a stale callback value; the current integrity FSM state should still win.
        ctx.onIntegrityStateChange(DataIntegrityFsm.State.SUSPECT, clock.get());

        assertEquals(DataIntegrityFsm.State.OK, integrity.state());
        assertTrue(ctx.integrityAllowsEntries());
        assertTrue(ctx.isTradingEnabled());
    }

    @Test
    void runtimeStatusSnapshotDerivesConsistentIntegrityAndTradingFlags() {
        AtomicLong clock = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        clock.set(3_000_000_000L);
        ctx.onInterval(clock.get());

        StrategyContext.RuntimeStatusSnapshot active = ctx.runtimeStatusSnapshot(clock.get());
        assertEquals(DataIntegrityFsm.State.OK, active.integrityState());
        assertEquals(EngineLifecycleFsm.State.ACTIVE, active.engineLifecycleState());
        assertFalse(active.integrityHoldoffActive());
        assertTrue(active.integrityAllowsEntries());
        assertTrue(active.tradingEnabled());
        assertTrue(active.coreCanSendOrders());

        integrity.beginResync();
        integrity.resyncComplete(true, clock.get());
        StrategyContext.RuntimeStatusSnapshot holdoff = ctx.runtimeStatusSnapshot(clock.get());
        assertEquals(DataIntegrityFsm.State.OK, holdoff.integrityState());
        assertTrue(holdoff.integrityHoldoffActive());
        assertFalse(holdoff.integrityAllowsEntries());
        assertFalse(holdoff.tradingEnabled());
        assertTrue(holdoff.integrityHoldoffRemainingMs() > 0L);

        clock.addAndGet(250_000_000L);
        integrity.onInterval(clock.get());
        StrategyContext.RuntimeStatusSnapshot recovered = ctx.runtimeStatusSnapshot(clock.get());
        assertEquals(DataIntegrityFsm.State.OK, recovered.integrityState());
        assertFalse(recovered.integrityHoldoffActive());
        assertTrue(recovered.integrityAllowsEntries());
        assertTrue(recovered.tradingEnabled());
    }

    @Test
    void runtimeStatusSnapshotUsesSnapshotTimeForHoldoffTruth() {
        AtomicLong clock = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        integrity.setClock(() -> 0L);
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        clock.set(3_000_000_000L);
        integrity.beginResync();
        integrity.resyncComplete(true, clock.get());

        StrategyContext.RuntimeStatusSnapshot snapshot = ctx.runtimeStatusSnapshot(clock.get());
        assertEquals(DataIntegrityFsm.State.OK, snapshot.integrityState());
        assertTrue(snapshot.integrityHoldoffActive());
        assertTrue(snapshot.integrityHoldoffRemainingMs() > 0L);
        assertFalse(snapshot.integrityAllowsEntries());
        assertFalse(snapshot.tradingEnabled());
    }

    @Test
    void successfulRecoveryResetsReloadAttemptsAndAvoidsLifecycleError() {
        AtomicLong clock = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        ctx.setForceReplayMode(true);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        clock.set(3_000_000_000L);
        ctx.onInterval(clock.get());

        for (int i = 0; i < 5; i++) {
            long resyncTs = 20_000_000_000L * (i + 1);
            ctx.onIntegrityStateChange(DataIntegrityFsm.State.RESYNC, resyncTs);
            assertEquals(1, ctx.reloadAttempts(), "Each recovery cycle should start a fresh reload attempt");

            ctx.onIntegrityStateChange(DataIntegrityFsm.State.OK, resyncTs + 1_000_000_000L);
            assertEquals(0, ctx.reloadAttempts(), "Successful recovery should clear reload attempts");
            assertEquals(EngineLifecycleFsm.State.ACTIVE, ctx.engineLifecycleState(),
                    "Repeated successful recoveries must not trip the lifecycle into ERROR");
        }
    }

    @Test
    void replaySnapshotStartUsesSoftSignalReset() throws Exception {
        AtomicLong clock = new AtomicLong(3_000_000_000L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(clock::get, clock::get), EngineConfig.defaults(), null);
        ctx.setForceReplayMode(true);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        seedBook(book);
        ctx.bind(book, integrity);

        AsdSignalEngine signals = privateSignals(ctx);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        forceResolvedMode(signals, EngineConfig.AbsorptionMode.ICEBERG_RELOAD);
        seedIcebergCandidate(signals, 100, Layouts.SIDE_BID, 2.0, clock.get());
        seedDominant(signals, 100, Layouts.SIDE_BID, 2.0, clock.get());

        ctx.onControlResync(Layouts.CONTROL_REASON_SNAPSHOT_START, clock.get() + 1_000_000L);
        signals.onInterval(clock.get() + 2_000_000L);

        assertEquals(EngineConfig.AbsorptionMode.ICEBERG_RELOAD, signals.effectiveAbsorptionMode());
        assertTrue(signals.absorptionHasLevel());
        assertTrue(signals.absorptionCurrentStrength() > 0.0);
    }

    private static AsdSignalEngine privateSignals(StrategyContext ctx) throws Exception {
        Field field = StrategyContext.class.getDeclaredField("signals");
        field.setAccessible(true);
        return (AsdSignalEngine) field.get(ctx);
    }

    private static void seedBook(OrderBookMboWindow book) {
        book.onOrder(1L, 1, 100, 100, true);
        book.onOrder(2L, 2, 101, 100, false);
    }

    private static void forceResolvedMode(AsdSignalEngine signals, EngineConfig.AbsorptionMode mode) throws Exception {
        setPrivateField(signals, "effectiveAbsorptionMode", mode);
        setPrivateField(signals, "absAutoResolved", true);
        setPrivateField(signals, "absAutoStartNs", 1L);
    }

    private static void seedDominant(AsdSignalEngine signals, int price, byte side, double zAbs, long nowNs)
            throws Exception {
        Object absorption = getPrivateField(signals, "absorption");
        Method update = absorption.getClass().getDeclaredMethod("update", int.class, byte.class, double.class,
                long.class, int.class, int.class);
        update.setAccessible(true);
        update.invoke(absorption, price, side, zAbs, nowNs - 400_000_000L, price, 10);
        update.invoke(absorption, price, side, zAbs, nowNs, price, 10);
    }

    private static void seedIcebergCandidate(AsdSignalEngine signals, int price, byte side, double intensity,
                                             long nowNs)
            throws Exception {
        Object iceberg = getPrivateField(signals, "iceberg");
        primeIcebergStats(iceberg, side);

        Method probePrice = iceberg.getClass().getDeclaredMethod("probePrice", int.class, byte.class);
        probePrice.setAccessible(true);
        int index = (int) probePrice.invoke(iceberg, price, side);

        boolean[] priceUsed = (boolean[]) getPrivateField(iceberg, "priceUsed");
        int[] prices = (int[]) getPrivateField(iceberg, "prices");
        byte[] priceSides = (byte[]) getPrivateField(iceberg, "priceSides");
        double[] intensities = (double[]) getPrivateField(iceberg, "intensity");
        long[] lastUpdateNs = (long[]) getPrivateField(iceberg, "lastUpdateNs");

        priceUsed[index] = true;
        prices[index] = price;
        priceSides[index] = side;
        intensities[index] = intensity;
        lastUpdateNs[index] = nowNs;
    }

    private static void primeIcebergStats(Object iceberg, byte side) throws Exception {
        Object stats = getPrivateField(iceberg, side == Layouts.SIDE_ASK ? "askStats" : "bidStats");
        setPrivateField(stats, "mean", 0.0);
        setPrivateField(stats, "variance", 1.0);
        setPrivateField(stats, "n", 2L);
    }

    private static Object getPrivateField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void setPrivateField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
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
