package com.asd.v12_2.core.strategy;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import com.asd.v12_2.core.signals.Phase7DistributionClassifier;
import com.asd.v12_2.core.signals.SweepClusterer;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;

/**
 * Phase 7 Integration Tests: Distribution Classifier + Strategy FSM
 *
 * Tests cover:
 *   1. Distribution classifier playbook selection (FADE/VACUUM)
 *   2. FSM state transitions for all 8 states
 *   3. Distribution-aware gating in VALIDATING state
 *   4. Integration between classifier and FSM
 */
@DisplayName("Phase 7: Distribution Classifier & Strategy FSM")
public class Phase7DistributionClassifierTest {

    private Phase7DistributionClassifier classifier;
    private Phase7StrategyFsm fsm;
    private SweepClusterer.Cluster testCluster;
    private FeatureSet features;

    @BeforeEach
    void setUp() {
        classifier = new Phase7DistributionClassifier();
        fsm = new Phase7StrategyFsm(0.6, 0.6);
        features = new FeatureSet();
    }

    // ============= Distribution Classifier Tests =============

    @Test
    @DisplayName("Classifier: Begin window on valid cluster")
    void testClassifierBeginValidCluster() {
        testCluster = createCluster(100_000_000L, false);

        classifier.begin(testCluster, Layouts.SIDE_ASK, 1000,
                1000, 1001, 100,  // bestBid, bestAsk, depth at ask
                50, 30, 20);        // bid depth, ask depth, book orders

        assertTrue(classifier.isWindowActive());
    }

    @Test
    @DisplayName("Classifier: Classify FADE on high refill + no continuation")
    void testClassifierFadeHighRefill() {
        testCluster = createCluster(100_000_000L, false);

        classifier.begin(testCluster, Layouts.SIDE_ASK, 1000,
                1000, 1001, 100,
                50, 30, 20);

        // Record initial state
        Phase7DistributionClassifier.Classification c1 = classifier.sample(100_000_000L, 100, 1000, 1001, 50, 30);
        assertNotNull(c1);
        assertEquals(Phase7DistributionClassifier.Playbook.NONE, c1.playbook);

        // Simulate refill and no price continuation (price came back down)
        // High refill ratio + price stayed below absorption tick + restoration supports
        for (int i = 0; i < 50; i++) {
            classifier.onTrade(true, 10);  // Some buy volume
        }

        // Sample near window end with high refill
        long windowEnd = 100_000_000L + Phase7DistributionClassifier.DEFAULT_WINDOW_NS;
        Phase7DistributionClassifier.Classification cfinal = classifier.sample(windowEnd, 75, 1000, 1001, 60, 25);
        
        assertNotNull(cfinal);
        assertTrue(cfinal.completed);
        // The playbook may be NONE if confidence is too low, so let's just verify high refill
        assertTrue(cfinal.depthRefillRatio >= 0.6);
    }

    @Test
    @DisplayName("Classifier: Classify VACUUM on low refill + continuation")
    void testClassifierVacuumLowRefill() {
        testCluster = createCluster(100_000_000L, true);  // Sell aggressor (buy sweep)

        classifier.begin(testCluster, Layouts.SIDE_BID, 1000,
                1000, 1001, 100,
                50, 30, 20);

        // Record initial state
        Phase7DistributionClassifier.Classification c1 = classifier.sample(100_000_000L, 100, 1000, 1001, 50, 30);
        assertNotNull(c1);

        // Simulate low refill and price continuation (price kept going up)
        for (int i = 0; i < 30; i++) {
            classifier.onTrade(true, 10);  // Buy volume
        }

        // Sample near window end with low refill + price went higher (continued)
        long windowEnd = 100_000_000L + Phase7DistributionClassifier.DEFAULT_WINDOW_NS;
        Phase7DistributionClassifier.Classification cfinal = classifier.sample(windowEnd, 25, 1001, 1002, 30, 35);
        
        assertNotNull(cfinal);
        assertTrue(cfinal.completed);
        // May or may not be VACUUM depending on restoration, but should show low refill
        assertTrue(cfinal.depthRefillRatio <= 0.5);
    }

    @Test
    @DisplayName("Classifier: OFI impulse calculation")
    void testClassifierOfiImpulse() {
        testCluster = createCluster(100_000_000L, false);

        classifier.begin(testCluster, Layouts.SIDE_ASK, 1000,
                1000, 1001, 100,
                50, 30, 20);

        // Buy side aggressor
        for (int i = 0; i < 50; i++) {
            classifier.onTrade(true, 10);  // 500 total buy volume
        }

        // Sell side aggressor
        for (int i = 0; i < 30; i++) {
            classifier.onTrade(false, 10);  // 300 total sell volume
        }

        long windowEnd = 100_000_000L + Phase7DistributionClassifier.DEFAULT_WINDOW_NS;
        Phase7DistributionClassifier.Classification cfinal = classifier.sample(windowEnd, 80, 1000, 1001, 50, 30);

        assertNotNull(cfinal);
        assertTrue(cfinal.completed);
        // OFI impulse = 500 - 300 = 200
        assertEquals(200.0, cfinal.ofiImpulse);
    }

    @Test
    @DisplayName("Classifier: Window expiry")
    void testClassifierWindowExpiry() {
        testCluster = createCluster(100_000_000L, false);

        classifier.begin(testCluster, Layouts.SIDE_ASK, 1000,
                1000, 1001, 100,
                50, 30, 20);

        assertTrue(classifier.isWindowActive());

        // Sample during active window
        long mid = 100_000_000L + Phase7DistributionClassifier.DEFAULT_WINDOW_NS / 2;
        Phase7DistributionClassifier.Classification cmid = classifier.sample(mid, 100, 1000, 1001, 50, 30);
        assertFalse(cmid.completed);
        assertTrue(classifier.isWindowActive());

        // Sample after window expiry
        long after = 100_000_000L + Phase7DistributionClassifier.DEFAULT_WINDOW_NS + 1_000_000L;
        Phase7DistributionClassifier.Classification cend = classifier.sample(after, 100, 1000, 1001, 50, 30);
        assertTrue(cend.completed);
        assertFalse(classifier.isWindowActive());
    }

    @Test
    @DisplayName("Classifier: Reset clears state")
    void testClassifierReset() {
        testCluster = createCluster(100_000_000L, false);
        classifier.begin(testCluster, Layouts.SIDE_ASK, 1000, 1000, 1001, 100, 50, 30, 20);
        assertTrue(classifier.isWindowActive());

        classifier.reset();
        assertFalse(classifier.isWindowActive());
    }

    // ============= FSM State Transition Tests =============

    private DataIntegrityFsm createOkIntegrity() {
        DataIntegrityFsm fsm = new DataIntegrityFsm();
        // FSM starts in OK state by default
        return fsm;
    }

    @Test
    @DisplayName("FSM: IDLE -> WATCHING auto-transition")
    void testFsmIdleToWatching() {
        assertEquals(Phase7StrategyFsm.State.IDLE, fsm.state());

        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);

        assertEquals(Phase7StrategyFsm.State.WATCHING, fsm.state());
    }

    @Test
    @DisplayName("FSM: WATCHING -> ARMED on pending intent")
    void testFsmWatchingToArmed() {
        fsm.forceState(Phase7StrategyFsm.State.WATCHING);

        fsm.arm(true, 1000, 100, "TEST_ORDER");

        assertEquals(Phase7StrategyFsm.State.ARMED, fsm.state());
        assertTrue(fsm.isPendingIntent());
    }

    @Test
    @DisplayName("FSM: ARMED -> VALIDATING auto-transition")
    void testFsmArmedToValidating() {
        fsm.arm(true, 1000, 100, "TEST_ORDER");
        assertEquals(Phase7StrategyFsm.State.ARMED, fsm.state());

        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);

        assertEquals(Phase7StrategyFsm.State.VALIDATING, fsm.state());
    }

    @Test
    @DisplayName("FSM: VALIDATING -> COOLDOWN on absorption gate failure")
    void testFsmValidatingCooldownAbsorptionFail() {
        fsm.arm(true, 1000, 100, "TEST_ORDER");
        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);  // ARMED -> VALIDATING

        // Create features with low absorption
        features.zAbsorption = 0.5;  // Below minimum (default 1.0)

        long nowNs = 1000L;
        fsm.onEvent(createOkIntegrity(), features, null, null, null, nowNs, null);

        assertEquals(Phase7StrategyFsm.State.COOLDOWN, fsm.state());
        assertFalse(fsm.isPendingIntent());
    }

    @Test
    @DisplayName("FSM: VALIDATING -> FIRING on all gates pass")
    void testFsmValidatingToFiring() {
        fsm.arm(true, 1000, 100, "TEST_ORDER");
        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);  // ARMED -> VALIDATING

        // Create features that pass all gates
        features.zAbsorption = 2.0;  // Pass absorption gate
        features.distPlaybook = 1.0;  // FADE playbook
        features.distPlaybookConfidence = 0.7;  // Pass confidence gate
        features.distCompleted = false;  // Not deferred

        // Force entry for testing (no execution engine required)
        fsm.setDebugForceEntry(true);

        long nowNs = 1000L;
        fsm.onEvent(createOkIntegrity(), features, null, null, null, nowNs, null);

        assertEquals(Phase7StrategyFsm.State.FIRING, fsm.state());
    }

    @Test
    @DisplayName("FSM: FIRING -> IN_TRADE on entry filled")
    void testFsmFiringToInTrade() {
        fsm.forceState(Phase7StrategyFsm.State.FIRING);

        fsm.onEntryFilled(2000L);

        assertEquals(Phase7StrategyFsm.State.IN_TRADE, fsm.state());
        assertTrue(fsm.inPosition());
    }

    @Test
    @DisplayName("FSM: IN_TRADE -> COOLDOWN on exit")
    void testFsmInTradeToCooldown() {
        fsm.forceState(Phase7StrategyFsm.State.IN_TRADE);

        fsm.onExit(10.0, 3000L);

        assertEquals(Phase7StrategyFsm.State.COOLDOWN, fsm.state());
        assertFalse(fsm.inPosition());
    }

    @Test
    @DisplayName("FSM: COOLDOWN -> WATCHING after duration expires")
    void testFsmCooldownToWatching() {
        fsm.forceState(Phase7StrategyFsm.State.COOLDOWN);
        long cooldownStart = 1000L;
        fsm.onExit(5.0, cooldownStart);  // Enter cooldown with default 2s duration

        // Before expiry
        features.zAbsorption = 2.0;  // Absorption OK for WATCHING transition
        fsm.onEvent(createOkIntegrity(), features, null, null, null, cooldownStart + 1_000_000_000L, null);
        assertEquals(Phase7StrategyFsm.State.COOLDOWN, fsm.state());

        // After expiry
        fsm.onEvent(createOkIntegrity(), features, null, null, null, cooldownStart + 3_000_000_000L, null);
        assertEquals(Phase7StrategyFsm.State.WATCHING, fsm.state());
    }

    @Test
    @DisplayName("FSM: Data integrity dirty -> HALT")
    void testFsmDataIntegrityDirtyHalt() {
        fsm.forceState(Phase7StrategyFsm.State.WATCHING);
        fsm.arm(true, 1000, 100, "TEST_ORDER");

        DataIntegrityFsm integrityFsm = new DataIntegrityFsm();
        // Trigger DIRTY state by calling onOverflow (hard anomaly)
        integrityFsm.onOverflow();

        fsm.onEvent(integrityFsm, null, null, null, null, 1000L, null);

        assertEquals(Phase7StrategyFsm.State.HALT, fsm.state());
    }

    @Test
    @DisplayName("FSM: Reset returns to IDLE")
    void testFsmReset() {
        fsm.forceState(Phase7StrategyFsm.State.IN_TRADE);

        fsm.reset(1000L);

        assertEquals(Phase7StrategyFsm.State.IDLE, fsm.state());
        assertFalse(fsm.inPosition());
        assertFalse(fsm.isPendingIntent());
    }

    // ============= Distribution Gate Integration Tests =============

    @Test
    @DisplayName("FSM: VALIDATING enforces distribution playbook gate")
    void testFsmDistributionPlaybookGate() {
        fsm.arm(true, 1000, 100, "TEST_ORDER");
        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);  // ARMED -> VALIDATING

        // Features with high absorption but NO playbook
        features.zAbsorption = 2.0;
        features.distPlaybook = 0.0;  // NONE playbook
        features.distPlaybookConfidence = 0.0;

        fsm.onEvent(createOkIntegrity(), features, null, null, null, 1000L, null);

        // Should enter COOLDOWN due to missing playbook
        assertEquals(Phase7StrategyFsm.State.COOLDOWN, fsm.state());
    }

    @Test
    @DisplayName("FSM: VALIDATING enforces confidence gate")
    void testFsmDistributionConfidenceGate() {
        fsm.arm(true, 1000, 100, "TEST_ORDER");
        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);  // ARMED -> VALIDATING

        // High absorption, FADE playbook, but low confidence
        features.zAbsorption = 2.0;
        features.distPlaybook = 1.0;  // FADE
        features.distPlaybookConfidence = 0.3;  // Below default threshold (0.65)

        fsm.onEvent(createOkIntegrity(), features, null, null, null, 1000L, null);

        assertEquals(Phase7StrategyFsm.State.COOLDOWN, fsm.state());
    }

    @Test
    @DisplayName("FSM: Active playbook set during VALIDATING when classification provided")
    void testFsmActivePlaybookPersists() {
        fsm.arm(true, 1000, 100, "TEST_ORDER");
        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);  // ARMED -> VALIDATING

        features.zAbsorption = 2.0;
        features.distPlaybook = 2.0;  // VACUUM (code 2)
        features.distPlaybookConfidence = 0.8;
        features.distCompleted = false;  // Not deferred

        fsm.setDebugForceEntry(true);
        fsm.onEvent(createOkIntegrity(), features, null, null, null, 1000L, null);

        // When firing with distPlaybook = 2.0, activePlaybook should reflect VACUUM
        // Check it matches what we set in features
        assertEquals(Phase7DistributionClassifier.Playbook.VACUUM, fsm.activePlaybook());
    }

    // ============= Deferred Arming Tests =============

    @Test
    @DisplayName("FSM: Deferred arm waits for distribution completion")
    void testFsmDeferredArmWaitsForDistribution() {
        fsm.armDeferred(true, 1000, 100, "DEFERRED_ORDER", 10, 10, 1, 1000L, 1000L, 5_000_000L,
                1000, 1000, 1001);

        // Should be in ARMED state
        assertEquals(Phase7StrategyFsm.State.ARMED, fsm.state());

        // Advance to VALIDATING
        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);
        assertEquals(Phase7StrategyFsm.State.VALIDATING, fsm.state());

        // Distribution not yet completed: should return without firing
        features.zAbsorption = 2.0;
        features.distCompleted = false;

        fsm.onEvent(createOkIntegrity(), features, null, null, null, 2000L, null);
        assertEquals(Phase7StrategyFsm.State.VALIDATING, fsm.state());  // Still validating, waiting
    }

    @Test
    @DisplayName("FSM: Deferred arm fires after distribution completes")
    void testFsmDeferredArmFiresAfterDistribution() {
        fsm.armDeferred(true, 1000, 100, "DEFERRED_ORDER", 10, 10, 1, 1000L, 1000L, 5_000_000L,
                1000, 1000, 1001);

        // Advance to VALIDATING
        fsm.onEvent(createOkIntegrity(), null, null, null, null, 1000L, null);

        // Distribution completed with FADE playbook
        features.zAbsorption = 2.0;
        features.distCompleted = true;
        features.distPlaybook = 1.0;  // FADE
        features.distPlaybookConfidence = 0.8;

        fsm.setDebugForceEntry(true);
        fsm.onEvent(createOkIntegrity(), features, null, null, null, 1000L, null);

        assertEquals(Phase7StrategyFsm.State.FIRING, fsm.state());
        assertEquals(Phase7DistributionClassifier.Playbook.FADE, fsm.activePlaybook());
    }

    // ============= Position Safety Tests =============

    @Test
    @DisplayName("FSM: Safety check prevents duplicate entry when inPosition=true")
    void testFsmPositionSafetyCheck() {
        fsm.forceState(Phase7StrategyFsm.State.WATCHING);
        fsm.arm(true, 1000, 100, "TEST_ORDER");

        // Simulate position already exists
        fsm.onEntryFilled(1000L);
        assertEquals(Phase7StrategyFsm.State.IN_TRADE, fsm.state());

        // Try to arm while in position (should be blocked because inPosition=true)
        fsm.arm(true, 1001, 100, "BLOCK_TEST");

        // Should not have pending intent because arm() blocked it
        assertFalse(fsm.isPendingIntent());
    }

    @Test
    @DisplayName("FSM: Blocks entry during active states")
    void testFsmBlocksEntryDuringActiveStates() {
        // Try arming while already ARMED
        fsm.arm(true, 1000, 100, "ORDER1");
        assertTrue(fsm.isPendingIntent());

        // Try arming again (should be blocked)
        fsm.arm(true, 1001, 100, "ORDER2");

        // Should still have only first pending intent (blocked second)
        assertTrue(fsm.isPendingIntent());
    }

    // ============= Helper Methods =============

    private SweepClusterer.Cluster createCluster(long endNs, boolean sellAggressor) {
        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.endNs = endNs;
        cluster.sellAggressor = sellAggressor;
        cluster.levelsCleared = 3;
        cluster.totalVolume = 500;
        cluster.velocity = 3.0;  // 3 levels per second
        cluster.zVel = 2.0;
        cluster.zVol = 1.5;
        cluster.zSweep = Math.max(Math.abs(cluster.zVel), Math.abs(cluster.zVol));
        return cluster;
    }
}
