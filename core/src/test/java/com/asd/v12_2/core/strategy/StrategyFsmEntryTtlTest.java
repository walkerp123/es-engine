package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.GlobalTradingLock;
import com.asd.v12_2.core.exec.LiveExecutionAdapter;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class StrategyFsmEntryTtlTest {

    @BeforeEach
    void setUp() {
        GlobalTradingLock.resetForTesting();
    }

    @Test
    void ttlNoFillCancelsAndCooldowns() {
        RecordingGateway gateway = new RecordingGateway();
        ExecutionEngine exec = new ExecutionEngine(gateway);
        exec.setInstrument("TEST", 0.25);
        LiveExecutionAdapter adapter = new LiveExecutionAdapter(exec);
        RiskManager risk = new RiskManager(10);
        StrategyFsm fsm = new StrategyFsm(0.0, 0.0, adapter, risk, 0L);
        final boolean[] timeoutNotified = {false};
        fsm.setPositionExecutionListener(new StrategyFsm.PositionExecutionListener() {
            @Override
            public void onEntryTimeoutNoFill(long nowNs) {
                timeoutNotified[0] = true;
            }
        });
        fsm.setSelectionEnabled(false);
        fsm.setEntryTtlNs(1_000_000L, 1_000_000L);
        fsm.setMaxEntrySlippageTicks(1);

        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.distCompleted = true;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 1.0;

        DataIntegrityFsm integrity = new DataIntegrityFsm();
        fsm.armDeferred(true, 100, 10, null, 0, 0, 0, 0L, 0L, 0L, 100, 99, 100);
        fsm.onEvent(integrity, features, null, adapter, risk, 1_000L);
        fsm.onEvent(integrity, features, null, adapter, risk, 2_000L);

        exec.onOrderUpdate(new ExecutionEngine.OrderUpdate(0L, 0, "OID", ExecutionEngine.ENTRY_CLIENT_ID,
                true, 0, 10, 0.0, ExecutionEngine.OrderStatusCode.WORKING));

        fsm.onEvent(integrity, features, null, adapter, risk, 2_000L + 1_000_000L + 1L);

        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state());
        assertTrue(timeoutNotified[0]);
        assertTrue(gateway.cancelCalled);
        assertEquals("OID", gateway.cancelledOrderId);
    }

    @Test
    void ttlPartialFillCancelsRemainderAndStaysInTrade() {
        RecordingGateway gateway = new RecordingGateway();
        ExecutionEngine exec = new ExecutionEngine(gateway);
        exec.setInstrument("TEST", 0.25);
        LiveExecutionAdapter adapter = new LiveExecutionAdapter(exec);
        RiskManager risk = new RiskManager(10);
        StrategyFsm fsm = new StrategyFsm(0.0, 0.0, adapter, risk, 0L);
        fsm.setSelectionEnabled(false);
        fsm.setEntryTtlNs(1_000_000L, 1_000_000L);
        fsm.setMaxEntrySlippageTicks(1);

        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.distCompleted = true;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 1.0;

        DataIntegrityFsm integrity = new DataIntegrityFsm();
        fsm.armDeferred(true, 100, 10, null, 0, 0, 0, 0L, 0L, 0L, 100, 99, 100);
        fsm.onEvent(integrity, features, null, adapter, risk, 1_000L);
        fsm.onEvent(integrity, features, null, adapter, risk, 2_000L);

        exec.onOrderUpdate(new ExecutionEngine.OrderUpdate(0L, 0, "OID", ExecutionEngine.ENTRY_CLIENT_ID,
                true, 5, 5, 0.0, ExecutionEngine.OrderStatusCode.WORKING));

        fsm.onEvent(integrity, features, null, adapter, risk, 2_000L + 1_000_000L + 1L);

        assertEquals(StrategyFsm.State.IN_TRADE, fsm.state());
        assertTrue(gateway.cancelCalled);
    }

    private static final class RecordingGateway implements ExecutionEngine.Gateway {
        private boolean cancelCalled;
        private String cancelledOrderId;

        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size,
                                  String clientId) {
        }

        @Override
        public void cancel(String orderId) {
            cancelCalled = true;
            cancelledOrderId = orderId;
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }

        @Override
        public void cancelAll() {
            cancelCalled = true;
        }
    }
}
