package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.LiveExecutionAdapter;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;
import com.asd.v12_2.core.strategy.StrategyFsm;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class AnalyzerNoopGatewayTest {

    @Test
    void smokeTestModeNeverSendsOrders() {
        NoopOrderGateway gateway = new NoopOrderGateway();
        ExecutionEngine exec = new ExecutionEngine(gateway);
        LiveExecutionAdapter liveExec = new LiveExecutionAdapter(exec);
        RiskManager risk = new RiskManager(10);
        StrategyFsm fsm = new StrategyFsm(0.0, 0.0, liveExec, risk, 0L);
        fsm.setSelectionEnabled(false);
        fsm.setSmokeTestMode(true);
        fsm.setAbsorptionMin(0.0);
        fsm.setDistConfidenceMin(0.0);
        fsm.setEntryTtlNs(1_000_000L, 1_000_000L);
        fsm.setMaxEntrySlippageTicks(1);

        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.distCompleted = true;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 1.0;

        DataIntegrityFsm integrity = new DataIntegrityFsm();
        fsm.armDeferred(true, 100, 10, null, 0, 0, 0, 0L, 0L, 0L, 100, 99, 100);
        fsm.onEvent(integrity, features, null, liveExec, risk, 1_000L);
        fsm.onEvent(integrity, features, null, liveExec, risk, 2_000L);

        assertEquals(0, gateway.sendRequestCount());
    }
}
