package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.exec.PaperExecutionAdapter;
import com.asd.v12_2.core.exec.PaperTelemetrySink;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.ml.SelectionLayer;
import com.asd.v12_2.core.ml.VotTracker;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deterministic tests that SIGNAL_VALIDATION bypasses only ML threshold rejects (P_dir/P_fill/MODEL_WARMUP),
 * not integrity or other gates.
 */
final class StrategyFsmReplayValidationModeTest {

    private static final double GAMMA_DIR = 0.55;
    private static final double GAMMA_FILL = 0.60;

    /** Synthetic setup: all non-ML gates OK; VOT model untrained so pDir ~ 0.5 &lt; gammaDir. */
    private static FeatureSet featuresAllGatesOk() {
        FeatureSet f = new FeatureSet();
        f.zAbsorption = 3.0;
        f.zSweep = 2.5;
        f.distPlaybook = 1.0;
        f.distPlaybookConfidence = 0.8;
        f.distCompleted = true;
        return f;
    }

    private static void driveToValidation(StrategyFsm fsm, DataIntegrityFsm integrity,
            FeatureSet features, VotTracker vot, long t0) {
        fsm.arm(true, 100, 1, null, 0, 1, 0L);
        fsm.onEvent(integrity, features, vot, null, null, t0);
        fsm.onEvent(integrity, features, vot, null, null, t0 + 1L);
    }

    /** FULL_FIDELITY replay: same setup with pDir below threshold rejects, but stays local instead of broad cooldown. */
    @Test
    void fullFidelity_rejectsOnLowPDir() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresAllGatesOk();
        // Untrained model yields pDir ~ 0.5 < 0.55
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state(),
                "FULL_FIDELITY replay with pDir below threshold must reject (P_DIR_LOW) without broad cooldown");
    }

    @Test
    void fullFidelity_withMlDisabledStillRejectsOnLowPDir() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresAllGatesOk();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setEnableMlInReplay(false);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state(),
                "FULL_FIDELITY must reject P_DIR_LOW even when enableMlInReplay is false");
        assertEquals(StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW, telemetry.lastReason(),
                "FULL_FIDELITY + enableMlInReplay=false must preserve P_DIR_LOW as the reject reason");
        assertNotNull(telemetry.lastPDir(), "ML must still run in FULL_FIDELITY replay");
    }

    @Test
    void fullFidelity_suppressesRepeatedLowPDirRearmForSameLocalSetup() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresAllGatesOk();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);
        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals("", fsm.getCooldownReason());

        fsm.onEvent(integrity, features, vot, null, null, 200_000_000L);
        assertEquals(StrategyFsm.State.WATCHING, fsm.state());

        fsm.armDeferred(true, 101, 1, "entry", 2, 3, 1,
                0L, 210_000_000L, 1_000L, 100, 99, 100, 3.0, 1.2);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(1, telemetry.suppressedPDirRearm());
    }

    @Test
    void fullFidelity_suppressesRepeatedLowPFillRearmForSameLocalSetup() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresAllGatesOk();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyFsm fsm = new StrategyFsm(0.0, 0.95, null, null, 0L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);
        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals("", fsm.getCooldownReason());

        fsm.armDeferred(true, 101, 1, "entry", 2, 3, 1,
                0L, 210_000_000L, 1_000L, 100, 99, 100, 3.0, 1.2);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(1, telemetry.suppressedPFillRearm());
    }

    @Test
    void fullFidelity_withMlDisabledStillRejectsOnLowPFill() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresAllGatesOk();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyFsm fsm = new StrategyFsm(0.0, 0.95, null, null, 0L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setEnableMlInReplay(false);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state(),
                "FULL_FIDELITY must reject P_FILL_LOW even when enableMlInReplay is false");
        assertEquals(StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW, telemetry.lastReason(),
                "FULL_FIDELITY + enableMlInReplay=false must preserve P_FILL_LOW as the reject reason");
        assertNotNull(telemetry.lastPFill(), "ML must still compute P_FILL in FULL_FIDELITY replay");
    }

    /** SIGNAL_VALIDATION: same setup does NOT reject on P_DIR_LOW and proceeds to FIRING. */
    @Test
    void signalValidation_bypassesMlThresholdAndFires() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresAllGatesOk();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertEquals(StrategyFsm.State.FIRING, fsm.state(),
                "SIGNAL_VALIDATION must bypass P_dir threshold and reach FIRING");
    }

    /** SIGNAL_VALIDATION: integrity not OK still blocks (integrity gate enforced; no FIRING). */
    @Test
    void signalValidation_integrityStillBlocks() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        integrity.onOrphanUpdate();
        assertEquals(DataIntegrityFsm.State.SUSPECT, integrity.state());

        FeatureSet features = featuresAllGatesOk();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertNotEquals(StrategyFsm.State.FIRING, fsm.state(),
                "SIGNAL_VALIDATION must still block when integrity is not OK (must not reach FIRING)");
    }

    /** Features that pass absorption/dist but fail SelectionLayer warmup heuristic (zAbs < 3, zSweep < 2.5, distConf < 0.6). */
    private static FeatureSet featuresWarmupHeuristicFails() {
        FeatureSet f = new FeatureSet();
        f.zAbsorption = 2.0;
        f.zSweep = 2.0;
        f.distPlaybook = 1.0;
        f.distPlaybookConfidence = 0.5;
        f.distCompleted = true;
        return f;
    }

    /** Features that clear absorption/sweep but still represent unresolved distribution (NO_DISPLACEMENT). */
    private static FeatureSet featuresNoDisplacement() {
        FeatureSet f = new FeatureSet();
        f.zAbsorption = 3.0;
        f.zSweep = 2.5;
        f.distPlaybook = 0.0;
        f.distPlaybookConfidence = 0.0;
        f.distCompleted = true;
        f.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        return f;
    }

    /** Features that remain unresolved with no concrete playbook and no NO_DISPLACEMENT-specific reason. */
    private static FeatureSet featuresUnresolvedDistributionNone() {
        FeatureSet f = new FeatureSet();
        f.zAbsorption = 3.0;
        f.zSweep = 2.5;
        f.distPlaybook = 0.0;
        f.distPlaybookConfidence = 0.10;
        f.distCompleted = true;
        f.distNoneReason = FeatureSet.DistributionNoneReason.NONE;
        return f;
    }

    /** FULL_FIDELITY: model warmup not met and heuristic fails → reject MODEL_WARMUP → COOLDOWN. */
    @Test
    void fullFidelity_rejectsModelWarmupWhenHeuristicFails() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresWarmupHeuristicFails();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        SelectionLayer selectionLayer = new SelectionLayer(vot,
                new SelectionLayer.Config(GAMMA_DIR, GAMMA_FILL, 200, true));

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(200);
        fsm.setAbsorptionMin(1.0);
        fsm.setDistConfidenceMin(0.4);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(selectionLayer);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state(),
                "FULL_FIDELITY with warmup not met and heuristic fail must reject MODEL_WARMUP and enter COOLDOWN");
    }

    @Test
    void fullFidelity_withMlDisabledStillRejectsModelWarmupWhenHeuristicFails() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresWarmupHeuristicFails();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        SelectionLayer selectionLayer = new SelectionLayer(vot,
                new SelectionLayer.Config(GAMMA_DIR, GAMMA_FILL, 200, true));
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(200);
        fsm.setAbsorptionMin(1.0);
        fsm.setDistConfidenceMin(0.4);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setEnableMlInReplay(false);
        fsm.setSelectionLayer(selectionLayer);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state(),
                "FULL_FIDELITY must reject MODEL_WARMUP even when enableMlInReplay is false");
        assertEquals(StrategyContext.DecisionTelemetry.Reason.MODEL_WARMUP, telemetry.lastReason(),
                "FULL_FIDELITY + enableMlInReplay=false must preserve MODEL_WARMUP as the reject reason");
        assertNotNull(telemetry.lastPDir(), "ML must still evaluate warmup in FULL_FIDELITY replay");
        assertNotNull(telemetry.lastPFill(), "ML must still evaluate fill probability in FULL_FIDELITY replay");
    }

    /** SIGNAL_VALIDATION: same warmup/heuristic setup must NOT reject MODEL_WARMUP and must reach FIRING. */
    @Test
    void signalValidation_bypassesModelWarmupAndFires() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresWarmupHeuristicFails();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        SelectionLayer selectionLayer = new SelectionLayer(vot,
                new SelectionLayer.Config(GAMMA_DIR, GAMMA_FILL, 200, true));

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(200);
        fsm.setAbsorptionMin(1.0);
        fsm.setDistConfidenceMin(0.4);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(selectionLayer);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertEquals(StrategyFsm.State.FIRING, fsm.state(),
                "SIGNAL_VALIDATION must bypass MODEL_WARMUP and reach FIRING when warmup not met and heuristic fails");
    }

    /** SIGNAL_VALIDATION must not bypass upstream distribution rejects like NO_DISPLACEMENT. */
    @Test
    void signalValidation_doesNotBypassNoDisplacementReject() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresNoDisplacement();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertNotEquals(StrategyFsm.State.FIRING, fsm.state(),
                "SIGNAL_VALIDATION must not bypass NO_DISPLACEMENT / unresolved distribution rejects");
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason(),
                "SIGNAL_VALIDATION must preserve the original non-ML reject reason");
    }

    /** SIGNAL_VALIDATION must not bypass unresolved DIST_NONE / no-playbook rejects. */
    @Test
    void signalValidation_doesNotBypassUnresolvedDistributionReject() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        FeatureSet features = featuresUnresolvedDistributionNone();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, null, null, 0L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(null);

        driveToValidation(fsm, integrity, features, vot, 1L);

        assertNotEquals(StrategyFsm.State.FIRING, fsm.state(),
                "SIGNAL_VALIDATION must not bypass unresolved DIST_NONE / no-playbook rejects");
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason(),
                "SIGNAL_VALIDATION must preserve DIST_NONE as a non-ML reject");
    }

    @Test
    void replaySuspectAllowsWarmupButStillBlocksPaperEntry() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        integrity.onOrphanUpdate();
        FeatureSet features = featuresAllGatesOk();
        VotTracker vot = new VotTracker(FeatureSet.DIM, 0.1, GAMMA_DIR, GAMMA_FILL, 0.1, null);
        PaperExecutionAdapter paper = new PaperExecutionAdapter(() -> 1L, new PaperTelemetrySink() {
            @Override
            public void onPaperTrade(long entryNs, long exitNs, int entryPriceTicks, int exitPriceTicks,
                                     String exitReason, double pnlTicks, double pnlUsd) {
            }
        });
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        StrategyFsm fsm = new StrategyFsm(GAMMA_DIR, GAMMA_FILL, paper, null, 0L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setSelectionEnabled(true);
        fsm.setModelWarmupSamples(0);
        fsm.setAbsorptionMin(1.0);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        fsm.setEnableMlInReplay(true);
        fsm.setSelectionLayer(null);

        fsm.arm(true, 100, 1, null, 0, 1, 0L);
        fsm.onEvent(integrity, features, vot, paper, null, 1L);
        fsm.onEvent(integrity, features, vot, paper, null, 2L);

        assertNotEquals(StrategyFsm.State.FIRING, fsm.state(),
                "Replay SUSPECT must not produce a PAPER entry");
        assertTrue(telemetry.votGenerated() > 0,
                "Replay SUSPECT must still record virtual/VOT progression for warmup");
    }
}
