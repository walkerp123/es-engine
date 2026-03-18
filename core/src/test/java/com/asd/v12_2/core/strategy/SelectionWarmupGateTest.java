package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.ml.VotTracker;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class SelectionWarmupGateTest {

    @Test
    void warmupBypassesModelThresholdsWithHeuristicGate() throws Exception {
        StrategyFsm fsm = new StrategyFsm(0.9, 0.9, null, null, 0L);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(2);
        fsm.setWarmupGate(2.0);

        FeatureSet features = new FeatureSet();
        features.zSweep = 3.0;
        features.zAbsorption = 3.0;
        features.distPlaybookConfidence = 0.8;
        features.distPlaybook = 1.0;

        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, 0.9, 0.9, null);
        setSampleCount(vot, 0);

        driveToValidation(fsm, features, vot);
        assertEquals(StrategyFsm.State.FIRING, fsm.state());
    }

    @Test
    void afterWarmupUsesModelThresholds() throws Exception {
        StrategyFsm fsm = new StrategyFsm(0.9, 0.9, null, null, 0L);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(2);
        fsm.setWarmupGate(2.0);

        FeatureSet features = new FeatureSet();
        features.zSweep = 3.0;
        features.zAbsorption = 3.0;
        features.distPlaybookConfidence = 0.8;
        features.distPlaybook = 1.0;

        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, 0.9, 0.9, null);
        setSampleCount(vot, 2);

        driveToValidation(fsm, features, vot);
        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state());
    }

    private static void driveToValidation(StrategyFsm fsm, FeatureSet features, VotTracker vot) {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        fsm.arm(true, 100, 1, null, 0, 1, 0L);
        fsm.onEvent(integrity, features, vot, null, null, 1L);
        fsm.onEvent(integrity, features, vot, null, null, 2L);
    }

    private static void setSampleCount(VotTracker vot, int count) throws Exception {
        Field field = VotTracker.class.getDeclaredField("fillLabelCount");
        field.setAccessible(true);
        field.setInt(vot, count);
    }
}
