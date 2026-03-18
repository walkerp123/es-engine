package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.ml.VotTracker;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class StrategyFsmVotOnArmedTest {

    @Test
    void votGeneratedOncePerArmedSetup() {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 0.9;
        features.zSweep = 3.0;

        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, 0.1, 0.1, 0.0, null);

        fsm.arm(true, 100, 1, null, 5, 1, 0L);

        long t0 = 1_000_000L;
        fsm.onEvent(integrity, features, vot, null, null, t0);
        assertEquals(1L, vot.signalCount());

        fsm.onEvent(integrity, features, vot, null, null, t0 + 1_000_000L);
        assertEquals(1L, vot.signalCount());
    }
}
