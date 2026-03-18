package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.events.InternalEventJournal;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.ml.SelectionLayer;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class PlaybookSelectionContractTest {

    @Test
    void strictPlaybookSelectionIsDeterministic() {
        StrategyContext.DecisionTelemetry fadeTelemetry = new StrategyContext.DecisionTelemetry();
        RecordingExecutionAdapter fadeExec = new RecordingExecutionAdapter();
        StrategyFsm fadeFsm = buildDeferredFsm(fadeTelemetry, fadeExec, true);
        fadeFsm.setEntryTtlNs(250_000_000L, 50_000_000L);

        FeatureSet fade = qualifyingFeatures();
        fade.distPlaybook = 1.0;
        fade.distPlaybookConfidence = 1.0;
        fade.distReferenceDeltaTicks = 1.5;
        fade.distContinuationScore = 0.10;
        fade.distReversalScore = 0.95;
        fade.distFollowThroughTicks = 0.0;
        fade.distMaxAdverseExcursionTicks = 1.0;
        fade.distRetraceRatio = 1.0;

        fadeFsm.onEvent(new DataIntegrityFsm(), fade, null, fadeExec, new RiskManager(10), 2_000_000L);
        fadeFsm.onEvent(new DataIntegrityFsm(), fade, null, fadeExec, new RiskManager(10), 2_001_000L);

        assertEquals(com.asd.v12_2.core.signals.DistributionClassifier.Playbook.FADE, fadeFsm.activePlaybook());
        assertEquals(1, fadeTelemetry.strictPlaybookFadeSelected());
        assertEquals(false, fadeExec.lastIntentIsBuy);
        assertEquals(250_000_000L, fadeExec.lastExecuteEntryTtlNs);

        StrategyContext.DecisionTelemetry vacuumTelemetry = new StrategyContext.DecisionTelemetry();
        RecordingExecutionAdapter vacuumExec = new RecordingExecutionAdapter();
        StrategyFsm vacuumFsm = buildDeferredFsm(vacuumTelemetry, vacuumExec, true);
        vacuumFsm.setEntryTtlNs(250_000_000L, 50_000_000L);

        FeatureSet vacuum = qualifyingFeatures();
        vacuum.distPlaybook = 2.0;
        vacuum.distPlaybookConfidence = 1.0;
        vacuum.distReferenceDeltaTicks = 1.5;
        vacuum.distContinuationScore = 0.95;
        vacuum.distReversalScore = 0.10;

        vacuumFsm.onEvent(new DataIntegrityFsm(), vacuum, null, vacuumExec, new RiskManager(10), 2_000_000L);
        vacuumFsm.onEvent(new DataIntegrityFsm(), vacuum, null, vacuumExec, new RiskManager(10), 2_001_000L);

        assertEquals(com.asd.v12_2.core.signals.DistributionClassifier.Playbook.VACUUM, vacuumFsm.activePlaybook());
        assertEquals(1, vacuumTelemetry.strictPlaybookVacuumSelected());
        assertEquals(true, vacuumExec.lastIntentIsBuy);
        assertEquals(50_000_000L, vacuumExec.lastExecuteEntryTtlNs);
    }

    @Test
    void strictPathParametersActuallyDriveBehavior() throws Exception {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, exec, true);
        setDoubleField(fsm, "distConfMin", 0.8);

        FeatureSet lowConfidence = qualifyingFeatures();
        lowConfidence.distPlaybook = 1.0;
        lowConfidence.distPlaybookConfidence = 0.7;
        lowConfidence.distReferenceDeltaTicks = 1.5;
        lowConfidence.distContinuationScore = 0.10;
        lowConfidence.distReversalScore = 0.95;

        fsm.onEvent(new DataIntegrityFsm(), lowConfidence, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), lowConfidence, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(com.asd.v12_2.core.signals.DistributionClassifier.Playbook.NONE, fsm.activePlaybook());
        assertEquals(1, telemetry.strictPlaybookNone());
        assertEquals(1, telemetry.rejectDistConfidence());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void strictLateFireVetoesAreNonRedundant() throws Exception {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, exec, true);
        fsm.setSelectionEnabled(true);
        fsm.setSelectionLayer(new SelectionLayer(null));
        setDoubleField(fsm, "distConfMin", 0.8);

        FeatureSet lowConfidence = qualifyingFeatures();
        lowConfidence.distPlaybook = 1.0;
        lowConfidence.distPlaybookConfidence = 0.7;
        lowConfidence.distReferenceDeltaTicks = 1.5;
        lowConfidence.distContinuationScore = 0.10;
        lowConfidence.distReversalScore = 0.95;

        fsm.onEvent(new DataIntegrityFsm(), lowConfidence, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), lowConfidence, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(1, telemetry.distConfLow());
        assertEquals(1, telemetry.rejectDistConfidence());
        assertEquals(0, telemetry.rejectPDir());
        assertEquals(0, telemetry.rejectPFill());
        assertEquals(0, telemetry.pDirSampleCount());
        assertEquals(0, telemetry.pFillSampleCount());
        assertEquals(0, exec.executeEntryCalls);
    }

    private static StrategyFsm buildDeferredFsm(StrategyContext.DecisionTelemetry telemetry,
                                                RecordingExecutionAdapter exec,
                                                boolean sweepIsBuy) {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(new InternalEventJournal());
        fsm.setSelectionEnabled(false);
        fsm.armDeferred(sweepIsBuy, 100, 1, "entry", 2, 3, 1, 0L, 1_000_000L, 1_000L, 100, 99, 100);
        return fsm;
    }

    private static FeatureSet qualifyingFeatures() {
        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.zSweep = 1.0;
        features.distCompleted = true;
        return features;
    }

    private static void setDoubleField(Object target, String name, double value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.setDouble(target, value);
    }

    private static final class RecordingExecutionAdapter implements ExecutionAdapter {
        private int executeEntryCalls;
        private boolean lastIntentIsBuy;
        private long lastExecuteEntryTtlNs = Long.MIN_VALUE;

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
            lastIntentIsBuy = intent.isBuy;
            lastExecuteEntryTtlNs = ttlNs;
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
