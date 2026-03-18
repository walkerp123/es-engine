package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.GlobalTradingLock;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.signals.DistributionClassifier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class StrategyContextOcoTest {

    @BeforeEach
    void setUp() {
        GlobalTradingLock.resetForTesting();
    }

    @Test
    void placesFadeBracketPrices() throws Exception {
        RecordingGateway gateway = new RecordingGateway();
        StrategyContext ctx = buildContext(gateway, 5, 7, 2, 3, 0);
        ctx.getExecutionEngine().disableAutoBracket(); // use playbook-specific brackets, not Phase 8 auto-bracket
        setPlaybook(ctx, DistributionClassifier.Playbook.FADE, 100);

        // Simulate entry fill - this is what triggers bracket placement
        ctx.onEntryFilled(1, true, 100);

        assertEquals(107, gateway.targetPriceTicks);
        assertEquals(95, gateway.stopPriceTicks);
    }

    @Test
    void placesVacuumBracketPrices() throws Exception {
        RecordingGateway gateway = new RecordingGateway();
        StrategyContext ctx = buildContext(gateway, 5, 7, 2, 3, 0);
        ctx.getExecutionEngine().disableAutoBracket(); // use playbook-specific brackets
        setPlaybook(ctx, DistributionClassifier.Playbook.VACUUM, 100);

        // Simulate entry fill - this is what triggers bracket placement
        ctx.onEntryFilled(1, true, 100);

        assertEquals(103, gateway.targetPriceTicks);
        assertEquals(98, gateway.stopPriceTicks);
    }

    @Test
    void maxHoldFlattensAndCancelsExits() throws Exception {
        RecordingGateway gateway = new RecordingGateway();
        StrategyContext ctx = buildContext(gateway, 2, 3, 2, 3, 1);
        ctx.getExecutionEngine().disableAutoBracket(); // manual brackets so gateway records them
        setPlaybook(ctx, DistributionClassifier.Playbook.VACUUM, 100);
        // Simulate entry fill to trigger bracket placement
        ctx.onEntryFilled(1, true, 100);
        // Simulate position update which sets entryStartNs for max hold timer
        ctx.onStatus(0.0, 1, 100.0, 1_000L);

        // maxHoldMs=1 means maxHoldNs=1_000_000, so after 2_000_000ns, max hold should trigger
        ctx.onInterval(1_000L + 2_000_000L);

        assertTrue(gateway.flattenCalled);
        assertTrue(gateway.cancelAllCalled || gateway.cancelCalled);
    }

    private static StrategyContext buildContext(RecordingGateway gateway, int stopFade, int targetFade,
                                                int stopVac, int targetVac, long maxHoldMs) {
        EngineConfig base = EngineConfig.defaults();
        EngineConfig.A3Params a3 = new EngineConfig.A3Params();
        a3.stopTicksFade = stopFade;
        a3.targetTicksFade = targetFade;
        a3.stopTicksVacuum = stopVac;
        a3.targetTicksVacuum = targetVac;
        a3.maxHoldMs = maxHoldMs;
        EngineConfig config = new EngineConfig(base.ringCapacityBytes,
                base.bookWindowTicks,
                base.dirThreshold,
                base.fillThreshold,
                base.cooldownNs,
                base.maxInventory,
                base.maxConsecStops,
                base.maxTradesPerWindow,
                base.rejectionRateLimit,
                base.maxRejections,
                base.tradeWindowNs,
                base.sessionGating,
                base.blockLunch,
                base.sessionStartNs,
                base.sessionEndNs,
                base.lunchStartNs,
                base.lunchEndNs,
                base.captureEnabled,
                base.capturePath,
                base.captureBufferBytes,
                base.captureQueueDepth,
                base.captureAsync,
                base.idleStrategy,
                base.idleParkNs,
                base.allowReplayTimestampRewind,
                base.orderQty,
                base.targetTicks,
                base.stopTicks,
                base.keyLevelToleranceTicks,
                base.sweepMinVolume,
                base.sweepWindowNs,
                base.sweepMinLevels,
                base.sweepMaxVolume,
                base.sweepIcebergMaxDistTicks,
                base.sweepGapNs,
                base.distributionWindowNs,
                base.absorptionTriggerVolume,
                base.reloadClusterWindowNs,
                base.zAbsMin,
                base.absMinPersistNs,
                base.absDecayHalfLifeNs,
                base.zSweepMin,
                base.modelWarmupSamples,
                a3);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, gateway, System::nanoTime, config, null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        return ctx;
    }

    private static void setPlaybook(StrategyContext ctx, DistributionClassifier.Playbook playbook, int entryPrice)
            throws Exception {
        Field fsmField = StrategyContext.class.getDeclaredField("fsm");
        fsmField.setAccessible(true);
        Object fsm = fsmField.get(ctx);
        Field playbookField = fsm.getClass().getDeclaredField("activePlaybook");
        playbookField.setAccessible(true);
        playbookField.set(fsm, playbook);
        Field entryField = fsm.getClass().getDeclaredField("lastEntryPriceTicks");
        entryField.setAccessible(true);
        entryField.setInt(fsm, entryPrice);
    }

    private static final class RecordingGateway implements ExecutionEngine.Gateway {
        private int targetPriceTicks;
        private int stopPriceTicks;
        private boolean cancelCalled;
        private boolean cancelAllCalled;
        private boolean flattenCalled;

        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
            if ("tgt".equals(clientId)) {
                targetPriceTicks = priceTicks;
            }
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size,
                                  String clientId) {
            if ("stp".equals(clientId)) {
                this.stopPriceTicks = stopPriceTicks;
            }
        }

        @Override
        public void cancel(String orderId) {
            cancelCalled = true;
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }

        @Override
        public void cancelAll() {
            cancelAllCalled = true;
        }

        @Override
        public void flattenPosition(boolean isBuy, int size, int aggressivePriceTicks) {
            flattenCalled = true;
        }
    }
}
