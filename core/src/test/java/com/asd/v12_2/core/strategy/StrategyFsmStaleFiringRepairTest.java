package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class StrategyFsmStaleFiringRepairTest {

    @Test
    void repairsFlatFiringStateWhenNoEntryOrWorkingOrderRemains() {
        StubAdapter adapter = new StubAdapter();
        RiskManager risk = new RiskManager(10);
        StrategyFsm fsm = new StrategyFsm(0.0, 0.0, adapter, risk, 0L);
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(false);

        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.distCompleted = true;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 1.0;

        DataIntegrityFsm integrity = new DataIntegrityFsm();
        fsm.armDeferred(true, 100, 1, "client", 0, 0, 0, 0L, 0L, 0L, 100, 99, 100);
        fsm.onEvent(integrity, features, null, adapter, risk, 1_000L);
        fsm.onEvent(integrity, features, null, adapter, risk, 2_000L);

        assertEquals(StrategyFsm.State.FIRING, fsm.state());

        adapter.activeEntry = false;
        adapter.workingOrder = false;
        fsm.onEvent(integrity, features, null, adapter, risk, 3_000L);

        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state());
        assertEquals("STALE_FIRING_REPAIR", fsm.getCooldownReason());
        assertEquals(1, telemetry.staleFiringRepair());
    }

    private static final class StubAdapter implements ExecutionAdapter {
        private boolean activeEntry;
        private boolean workingOrder;

        @Override
        public ExecMode getExecMode() {
            return ExecMode.PAPER;
        }

        @Override
        public void setListener(ExecutionEngine.ExecutionListener listener) {
        }

        @Override
        public void setInstrument(String alias, double tickSize) {
        }

        @Override
        public void setRiskManager(RiskManager riskManager) {
        }

        @Override
        public void configureAutoBracketWithOffsets(int targetTicksOffset, int stopTicksOffset, int stopLimitTicksOffset) {
        }

        @Override
        public void executeEntry(OrderIntent intent, long ttlNs, long nowNs) {
            activeEntry = false;
            workingOrder = false;
        }

        @Override
        public void placeBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int size) {
        }

        @Override
        public void cancelBracketOrders() {
        }

        @Override
        public void cancelAll() {
            activeEntry = false;
            workingOrder = false;
        }

        @Override
        public void flatten() {
            activeEntry = false;
            workingOrder = false;
        }

        @Override
        public ExecutionEngine.EntryCancelResult cancelEntryIfExpired(long nowNs) {
            return ExecutionEngine.EntryCancelResult.NOT_EXPIRED;
        }

        @Override
        public boolean checkReconciliation(long nowNs) {
            return false;
        }

        @Override
        public void updateExchangeTime(long exchangeTimeNs) {
        }

        @Override
        public void updatePosition(int position, int lastPriceTicks) {
        }

        @Override
        public boolean hasActiveEntry() {
            return activeEntry;
        }

        @Override
        public boolean hasWorkingOrder() {
            return workingOrder;
        }

        @Override
        public void clearWorkingFlag() {
            workingOrder = false;
        }

        @Override
        public boolean isAutoBracketEnabled() {
            return false;
        }

        @Override
        public void disableAutoBracket() {
        }

        @Override
        public void onOrderUpdate(ExecutionEngine.IOrderUpdate update) {
        }

        @Override
        public void onExecution(ExecutionEngine.IExecutionUpdate update) {
        }

        @Override
        public long getOrderAcks() {
            return 0L;
        }

        @Override
        public long getOrderCancels() {
            return 0L;
        }

        @Override
        public long getOrderFills() {
            return 0L;
        }

        @Override
        public int getActiveOcoPairs() {
            return 0;
        }

        @Override
        public long getLastOrderActionTimestampNs() {
            return 0L;
        }
    }
}
