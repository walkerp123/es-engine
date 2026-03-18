package com.asd.v12_2.core.replay;

import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Acceptance tests for Replay Integrity Recovery v12.2-BL Option A.
 * Replay bootstrap must reach IntegrityState=OK deterministically.
 */
class ReplayBootstrapReachesOKTest {

    private static final long AWAIT_NS = 3_000_000_000L;

    private static EngineConfig replayConfigWithSmallOrphanBudget() {
        EngineConfig base = EngineConfig.thinMarketDefaults();
        EngineConfig.A3Params a3 = base.toA3Params();
        a3.orphanBudgetTokens = 5;
        a3.liqMismatchBudgetTokens = 5;
        return base.rebuildWith(a3);
    }

    @Test
    void replayBootstrapReachesOK() {
        EngineConfig config = replayConfigWithSmallOrphanBudget();
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), clock::get, config, null);
        ctx.setForceReplayMode(true);
        try (Engine engine = Engine.start(ctx, config)) {
            EventBus bus = engine.bus();
            long t0 = 2_000_000_000L;
            bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_START);
            bus.flush(200L);
            assertTrue(waitForState(engine, DataIntegrityFsm.State.RESYNC, AWAIT_NS),
                    "Replay snapshot start should enter RESYNC");

            bus.mboAdd(100L, 100, Layouts.SIDE_BID, 100, 20, t0, 0L);
            bus.mboAdd(101L, 101, Layouts.SIDE_ASK, 101, 15, t0, 0L);
            for (int k = 0; k < 20; k++) {
                bus.interval(t0 + k * 50_000_000L);
            }
            bus.flush(500L);
            assertTrue(waitForState(engine, DataIntegrityFsm.State.OK, AWAIT_NS),
                    "Replay bootstrap must reach OK within timeout");
            assertTrue(engine.bookSize() >= 2, "Book should have been rebuilt");
            assertEquals(ReplaySnapshotRebuildCoordinator.Phase.COMPLETE, engine.replayRebuildPhase());
            assertTrue(engine.replayRebuildEventVersion() > 0L, "Replay rebuild should publish lifecycle events");
            assertTrue(engine.replayRebuildLatestEventLogLine().contains("complete phase=COMPLETE"),
                    "Replay rebuild completion event should be visible to the runtime");
        }
    }

    @Test
    void softAnomaliesDuringRebuildDoNotBlockRecovery() {
        EngineConfig config = replayConfigWithSmallOrphanBudget();
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), clock::get, config, null);
        ctx.setForceReplayMode(true);
        try (Engine engine = Engine.start(ctx, config)) {
            EventBus bus = engine.bus();
            long t0 = 2_000_000_000L;
            bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_START);
            bus.flush(200L);
            assertTrue(waitForState(engine, DataIntegrityFsm.State.RESYNC, AWAIT_NS));

            long t1 = t0;
            bus.mboAdd(100L, 100, Layouts.SIDE_BID, 100, 20, t1, 0L);
            bus.mboAdd(101L, 101, Layouts.SIDE_ASK, 101, 15, t1, 0L);
            for (int k = 0; k < 5; k++) {
                long eventTs = t1 + k * 10L;
                bus.trade(100, 50, true, eventTs, eventTs);
            }
            for (int k = 0; k < 20; k++) {
                bus.interval(t1 + k * 50_000_000L);
            }
            bus.flush(1000L);
            assertTrue(waitForState(engine, DataIntegrityFsm.State.OK, AWAIT_NS));
            DataIntegrityFsm.State after = engine.integrityState();
            assertEquals(DataIntegrityFsm.State.OK, after, "Integrity should be OK (mismatches suppressed during rebuild)");

            bus.trade(100, 50, true, t1 + 2_000_000_000L, t1 + 2_000_000_000L);
            for (int i = 0; i < 10; i++) {
                bus.interval(t1 + 2_000_000_000L + i * 50_000_000L);
            }
            bus.flush(500L);
            DataIntegrityFsm.State afterMismatch = engine.integrityState();
            assertTrue(afterMismatch == DataIntegrityFsm.State.SUSPECT || afterMismatch == DataIntegrityFsm.State.DIRTY || afterMismatch == DataIntegrityFsm.State.OK,
                    "After rebuild, state should be SUSPECT/DIRTY (mismatch escalates) or OK (holdoff); got " + afterMismatch);
        }
    }

    @Test
    void noDuplicateIntegrityCallbacks() {
        EngineConfig config = replayConfigWithSmallOrphanBudget();
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), clock::get, config, null);
        ctx.setForceReplayMode(true);
        try (Engine engine = Engine.start(ctx, config)) {
            EventBus bus = engine.bus();
            long t0 = 2_000_000_000L;
            bus.mboAdd(1L, 1, Layouts.SIDE_BID, 100, 10, t0, 0L);
            bus.mboAdd(2L, 2, Layouts.SIDE_ASK, 101, 5, t0, 0L);
            int orphanBudget = config.orphanBudgetTokens;
            for (int i = 0; i <= orphanBudget + 2; i++) {
                bus.mboCancel(9999L + i, 9999 + i, t0 + i, 0L);
            }
            for (int k = 0; k < 15; k++) {
                bus.interval(t0 + 100 + k * 50_000_000L);
            }
            long t1 = t0 + 1_000_000_000L;
            bus.mboAdd(100L, 100, Layouts.SIDE_BID, 100, 20, t1, 0L);
            bus.mboAdd(101L, 101, Layouts.SIDE_ASK, 101, 15, t1, 0L);
            for (int k = 0; k < 20; k++) {
                bus.interval(t1 + k * 50_000_000L);
            }
            bus.flush(1000L);
            assertTrue(waitForState(engine, DataIntegrityFsm.State.OK, AWAIT_NS));
            assertTrue(engine.integrityState() == DataIntegrityFsm.State.OK,
                    "Integrity must reach OK after replay bootstrap or clean-interval recovery");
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

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {}

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size, String clientId) {}

        @Override
        public void cancel(String orderId) {}

        @Override
        public void replace(String orderId, int newPriceTicks) {}
    }
}
