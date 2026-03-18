package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.events.InternalEventJournal;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class NoDisplacementContractTest {

    @Test
    void strictNoDisplacementContractIsSingleAndBounded() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setAbsorptionMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 0.8, 1.0);

        FeatureSet features = noDisplacementFeatures();
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 503_000_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(1, telemetry.extendedNoDisplacementObservation());
        assertEquals(1, telemetry.strictNoDisplacementObserved());
        assertEquals(1, telemetry.strictNoDisplacementExpired());
        assertEquals(1, telemetry.strictNoDisplacementKilled());
        assertEquals(0, telemetry.strictNoDisplacementRecovered());
        assertEquals(0, telemetry.strongNoDisplacementZoneParked());
        assertEquals(0, telemetry.parkedZoneHits());

        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_600_000_000L, 1_000L, 100, 99, 100, 0.8, 1.0);

        assertEquals(StrategyFsm.State.ARMED, fsm.state());
        assertEquals(0, telemetry.suppressedNoDisplacementRearm());
    }

    @Test
    void strictNoDisplacementRecoveryIsCountedWhenPlaybookResolvesAfterExtension() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setAbsorptionMin(0.6);
        fsm.setEntryTtlNs(250_000_000L, 50_000_000L);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 0.8, 1.0);

        FeatureSet noDisplacement = noDisplacementFeatures();
        fsm.onEvent(new DataIntegrityFsm(), noDisplacement, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), noDisplacement, null, exec, new RiskManager(10), 2_001_000L);

        FeatureSet resolved = new FeatureSet();
        resolved.zAbsorption = 3.0;
        resolved.zSweep = 1.0;
        resolved.distCompleted = true;
        resolved.distPlaybook = 1.0;
        resolved.distPlaybookConfidence = 1.0;
        resolved.distReferenceDeltaTicks = 1.5;
        resolved.distContinuationScore = 0.10;
        resolved.distReversalScore = 0.95;
        resolved.distFollowThroughTicks = 0.0;
        resolved.distMaxAdverseExcursionTicks = 1.0;
        resolved.distRetraceRatio = 1.0;

        fsm.onEvent(new DataIntegrityFsm(), resolved, null, exec, new RiskManager(10), 2_100_000L);

        assertEquals(1, telemetry.extendedNoDisplacementObservation());
        assertEquals(1, telemetry.strictNoDisplacementRecovered());
        assertEquals(0, telemetry.strictNoDisplacementKilled());
        assertEquals(StrategyFsm.State.FIRING, fsm.state());
        assertEquals(1, exec.executeEntryCalls);
    }

    private static FeatureSet noDisplacementFeatures() {
        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.zSweep = 1.0;
        features.distCompleted = true;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;
        return features;
    }

    private static final class RecordingExecutionAdapter implements ExecutionAdapter {
        private int executeEntryCalls;

        @Override
        public ExecMode getExecMode() {
            return ExecMode.LIVE;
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
            executeEntryCalls++;
        }

        @Override
        public void placeBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int size) {
        }

        @Override
        public void cancelBracketOrders() {
        }

        @Override
        public void cancelAll() {
        }

        @Override
        public void flatten() {
        }

        @Override
        public ExecutionEngine.EntryCancelResult cancelEntryIfExpired(long nowNs) {
            return ExecutionEngine.EntryCancelResult.NOT_EXPIRED;
        }

        @Override
        public boolean checkReconciliation(long nowNs) {
            return true;
        }

        @Override
        public void updateExchangeTime(long exchangeTimeNs) {
        }

        @Override
        public void updatePosition(int position, int lastPriceTicks) {
        }

        @Override
        public boolean hasActiveEntry() {
            return false;
        }

        @Override
        public boolean hasWorkingOrder() {
            return false;
        }

        @Override
        public void clearWorkingFlag() {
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
            return 0;
        }

        @Override
        public long getOrderCancels() {
            return 0;
        }

        @Override
        public long getOrderFills() {
            return 0;
        }

        @Override
        public int getActiveOcoPairs() {
            return 0;
        }

        @Override
        public long getLastOrderActionTimestampNs() {
            return 0;
        }
    }
}
