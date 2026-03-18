package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.events.InternalEventJournal;
import com.asd.v12_2.core.events.SelectionDecisionEvent;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class StrategyFsmDistributionContractTest {

    @Test
    void unresolvedDistributionDoesNotDefaultToFade() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, journal, exec);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.1;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
        assertEquals("DIST_NONE", fsm.getCooldownReason());
        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
    }

    @Test
    void noDisplacementDistributionReturnsToWatchingWithoutRejectCooldown() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, journal, exec);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason());
        assertEquals("", fsm.getCooldownReason());
        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
    }

    @Test
    void frozenArmedAbsorptionKeepsNoDisplacementWatchingWhenLiveAbsorptionDecays() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1, 0L, 1_000_000L, 1_000L,
                100, 99, 100, 2.55, 1.2);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 0.1;
        features.zSweep = 0.2;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason());
        assertEquals("", fsm.getCooldownReason());
        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
    }

    @Test
    void repeatedNoDisplacementRearmIsSuppressedForSameSweepSignature() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, journal, exec);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        fsm.armDeferred(true, 101, 1, "entry", 2, 3, 1,
                0L, 2_050_000L, 1_000L, 100, 99, 100, 3.0, 1.0);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(1, telemetry.suppressedNoDisplacementRearm());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void repeatedNoDisplacementRearmIsSuppressedAcrossWiderPriceDriftUsingAbsorptionAnchor() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, journal, exec);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        fsm.armDeferred(true, 104, 1, "entry", 2, 3, 1,
                0L, 2_050_000L, 1_000L, 100, 99, 100, 3.0, 1.0);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(1, telemetry.suppressedNoDisplacementRearm());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void strictNoDisplacementRearmCanRearmAgainAfterBaseSuppressionWindowExpires() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, journal, exec);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        fsm.armDeferred(true, 105, 1, "entry", 2, 3, 1,
                0L, 1_500_000_000L, 1_000L, 100, 99, 100, 3.0, 1.0);

        assertEquals(StrategyFsm.State.ARMED, fsm.state());
        assertEquals(0, telemetry.suppressedNoDisplacementRearm());
        assertEquals(1, telemetry.strictNoDisplacementObserved());
        assertEquals(1, telemetry.strictNoDisplacementKilled());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void strictNoDisplacementDoesNotEscalateWatchHoldoffForSameZone() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, journal, exec);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 2_100_000_000L, 1_000L, 100, 99, 100, 2.55, 1.0);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_100_500_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_100_501_000L);

        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 4_300_000_000L, 1_000L, 100, 99, 100, 2.55, 1.0);

        assertEquals(StrategyFsm.State.ARMED, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(0, telemetry.suppressedNoDisplacementRearm());
        assertEquals(0, telemetry.strongNoDisplacementZoneParked());
    }

    @Test
    void strongNoDisplacementRejectDoesNotEnterStrictParkedZone() {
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

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 503_000_000L);

        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 5_000_000_000L, 1_000L, 100, 99, 100, 0.8, 1.0);

        assertEquals(StrategyFsm.State.ARMED, fsm.state());
        assertEquals(0, telemetry.suppressedNoDisplacementRearm());
        assertEquals(1, telemetry.strictNoDisplacementObserved());
        assertEquals(1, telemetry.strictNoDisplacementExpired());
        assertEquals(1, telemetry.strictNoDisplacementKilled());
        assertEquals(0, telemetry.strongNoDisplacementZoneParked());
        assertEquals(0, telemetry.parkedZoneHits());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void noDisplacementSuppressionUsesAbsorptionAnchorNotEntryPrice() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, journal, exec);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        fsm.armDeferred(true, 107, 1, "entry", 2, 3, 1,
                0L, 2_050_000L, 1_000L, 100, 99, 100, 3.0, 1.0);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(1, telemetry.suppressedNoDisplacementRearm());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void strongNoDisplacementParkedZoneIgnoresMinorAnchorDriftAndSideFlipInReplay() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(0.6);
        setLongField(fsm, "parkedNoDisplacementZoneUntilNs", 10_000_000_000L);
        setBooleanField(fsm, "parkedNoDisplacementZoneSweepIsBuy", true);
        setIntField(fsm, "parkedNoDisplacementZonePrice", 100);

        invokePrivate(fsm, "releaseNoDisplacementParkedZoneIfMoved",
                new Class<?>[]{boolean.class, int.class}, false, 102);

        boolean suppressed = (boolean) invokePrivate(fsm, "shouldSuppressNoDisplacementParkedZone",
                new Class<?>[]{long.class, boolean.class, int.class}, 4_500_000_000L, false, 102);

        assertEquals(true, suppressed);
        assertEquals(1, telemetry.parkedZoneMinorAnchorDriftIgnored());
        assertEquals(10_000_000_000L, getLongField(fsm, "parkedNoDisplacementZoneUntilNs"));
    }

    @Test
    void strongNoDisplacementParkedZoneReleasesOnReplaySideFlipAfterMeaningfulMove() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(0.6);
        setLongField(fsm, "parkedNoDisplacementZoneUntilNs", 10_000_000_000L);
        setBooleanField(fsm, "parkedNoDisplacementZoneSweepIsBuy", true);
        setIntField(fsm, "parkedNoDisplacementZonePrice", 100);

        invokePrivate(fsm, "releaseNoDisplacementParkedZoneIfMoved",
                new Class<?>[]{boolean.class, int.class}, false, 104);

        boolean suppressed = (boolean) invokePrivate(fsm, "shouldSuppressNoDisplacementParkedZone",
                new Class<?>[]{long.class, boolean.class, int.class}, 4_500_000_000L, false, 104);

        assertEquals(false, suppressed);
        assertEquals(0L, getLongField(fsm, "parkedNoDisplacementZoneUntilNs"));
        assertEquals(1, telemetry.parkedZoneReleasedByAnchorShift());
        assertEquals(1, telemetry.parkedZoneReleasedByMajorAnchorShift());
    }

    @Test
    void strongNoDisplacementParkedZoneReleasesOnReplaySameSideMeaningfulDrift() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(0.6);
        setLongField(fsm, "parkedNoDisplacementZoneUntilNs", 10_000_000_000L);
        setBooleanField(fsm, "parkedNoDisplacementZoneSweepIsBuy", true);
        setIntField(fsm, "parkedNoDisplacementZonePrice", 100);

        invokePrivate(fsm, "releaseNoDisplacementParkedZoneIfMoved",
                new Class<?>[]{boolean.class, int.class}, true, 107);

        boolean suppressed = (boolean) invokePrivate(fsm, "shouldSuppressNoDisplacementParkedZone",
                new Class<?>[]{long.class, boolean.class, int.class}, 4_500_000_000L, true, 107);

        assertFalse(suppressed);
        assertEquals(0L, getLongField(fsm, "parkedNoDisplacementZoneUntilNs"));
        assertEquals(1, telemetry.parkedZoneReleasedByDelta());
        assertEquals(1, telemetry.parkedZoneReleasedByMajorAnchorShift());
    }

    @Test
    void strongNoDisplacementParkedZoneStillSuppressesSmallReplaySameSideDrift() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(0.6);
        setLongField(fsm, "parkedNoDisplacementZoneUntilNs", 10_000_000_000L);
        setBooleanField(fsm, "parkedNoDisplacementZoneSweepIsBuy", true);
        setIntField(fsm, "parkedNoDisplacementZonePrice", 100);

        invokePrivate(fsm, "releaseNoDisplacementParkedZoneIfMoved",
                new Class<?>[]{boolean.class, int.class}, true, 104);

        boolean suppressed = (boolean) invokePrivate(fsm, "shouldSuppressNoDisplacementParkedZone",
                new Class<?>[]{long.class, boolean.class, int.class}, 4_500_000_000L, true, 104);

        assertTrue(suppressed);
        assertEquals(10_000_000_000L, getLongField(fsm, "parkedNoDisplacementZoneUntilNs"));
    }

    @Test
    void strongNoDisplacementParkedZoneExtendsOnHitNearExpiry() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);

        setLongField(fsm, "parkedNoDisplacementZoneUntilNs", 10_000_000_000L);
        setBooleanField(fsm, "parkedNoDisplacementZoneSweepIsBuy", true);
        setIntField(fsm, "parkedNoDisplacementZonePrice", 100);
        setBooleanField(fsm, "parkedNoDisplacementZoneStrong", true);

        boolean suppressed = (boolean) invokePrivate(fsm, "shouldSuppressNoDisplacementParkedZone",
                new Class<?>[]{long.class, boolean.class, int.class}, 7_500_000_000L, true, 101);

        assertTrue(suppressed);
        assertEquals(1, telemetry.parkedZoneHits());
        assertEquals(1, telemetry.parkedZoneExtendedOnHit());
        assertTrue(telemetry.parkedZoneStrongDurationApplied() >= 1);
        assertTrue(getLongField(fsm, "parkedNoDisplacementZoneUntilNs") > 10_000_000_000L);
    }

    @Test
    void weakReplayNoDisplacementParkedZoneDoesNotExtendOnHit() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);

        setLongField(fsm, "parkedNoDisplacementZoneUntilNs", 10_000_000_000L);
        setBooleanField(fsm, "parkedNoDisplacementZoneSweepIsBuy", true);
        setIntField(fsm, "parkedNoDisplacementZonePrice", 100);
        setBooleanField(fsm, "parkedNoDisplacementZoneStrong", false);

        boolean suppressed = (boolean) invokePrivate(fsm, "shouldSuppressNoDisplacementParkedZone",
                new Class<?>[]{long.class, boolean.class, int.class}, 7_500_000_000L, true, 101);

        assertTrue(suppressed);
        assertEquals(1, telemetry.parkedZoneHits());
        assertEquals(0, telemetry.parkedZoneExtendedOnHit());
        assertEquals(10_000_000_000L, getLongField(fsm, "parkedNoDisplacementZoneUntilNs"));
    }

    private static void setLongField(Object target, String name, long value) {
        try {
            Field field = target.getClass().getDeclaredField(name);
            field.setAccessible(true);
            field.setLong(target, value);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static void setIntField(Object target, String name, int value) {
        try {
            Field field = target.getClass().getDeclaredField(name);
            field.setAccessible(true);
            field.setInt(target, value);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static void setBooleanField(Object target, String name, boolean value) {
        try {
            Field field = target.getClass().getDeclaredField(name);
            field.setAccessible(true);
            field.setBoolean(target, value);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static long getLongField(Object target, String name) {
        try {
            Field field = target.getClass().getDeclaredField(name);
            field.setAccessible(true);
            return field.getLong(target);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static Object invokePrivate(Object target, String name, Class<?>[] parameterTypes, Object... args) {
        try {
            Method method = target.getClass().getDeclaredMethod(name, parameterTypes);
            method.setAccessible(true);
            return method.invoke(target, args);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void lowConfidenceDistributionDoesNotBypassModeSelection() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = buildDeferredFsm(telemetry, journal, exec);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 0.1;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 3_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 3_001_000L);

        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_CONF_LOW, telemetry.lastReason());
        assertEquals("DIST_CONF_LOW", fsm.getCooldownReason());
        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
    }

    @Test
    void unresolvedDistributionWaitsForCompletedSampleGraceBeforeRejecting() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1, 0L, 1_000_000L, 1_000_000L, 100, 99, 100);

        FeatureSet features = qualifyingFeatures();
        features.distCompleted = false;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.0;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 1_500_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_001L);

        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void unresolvedDistributionRejectsAfterCompletedSampleGraceExpires() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1, 0L, 1_000_000L, 1_000_000L, 100, 99, 100);

        FeatureSet features = qualifyingFeatures();
        features.distCompleted = false;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.0;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 1_500_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 3_000_001L);

        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
        assertEquals("DIST_NONE", fsm.getCooldownReason());
    }

    @Test
    void replayIncompleteZeroedDistributionWaitsForExtendedGraceBeforeRejecting() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1, 0L, 1_000_000L, 1_000_000L, 100, 99, 100);

        FeatureSet features = qualifyingFeatures();
        features.distCompleted = false;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.0;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.0;
        features.distReversalScore = 0.0;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_001L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 50_000_000L);

        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void replayIncompleteZeroedDistributionRejectsAfterExtendedGraceExpires() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1, 0L, 1_000_000L, 1_000_000L, 100, 99, 100);

        FeatureSet features = qualifyingFeatures();
        features.distCompleted = false;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.0;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.0;
        features.distReversalScore = 0.0;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_001L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 502_000_000L);

        assertEquals(StrategyFsm.State.COOLDOWN, fsm.state());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
        assertEquals("DIST_NONE", fsm.getCooldownReason());
    }

    @Test
    void strongNoDisplacementGetsOneExtraObservationWindowThenReturnsToWatching() {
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

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(1, telemetry.extendedNoDisplacementObservation());
        assertEquals(0, exec.executeEntryCalls);

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 503_000_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason());
        assertEquals("", fsm.getCooldownReason());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void nearThresholdStrongSweepNoDisplacementGetsOneExtraObservationWindow() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.22, 2.6);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(1, telemetry.extendedNoDisplacementObservation());
        assertEquals(0, exec.executeEntryCalls);

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 503_000_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason());
        assertEquals("", fsm.getCooldownReason());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void replayNearThresholdNoDisplacementUsesLongerExtensionWindow() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.22, 2.6);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.20;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(1, telemetry.extendedNoDisplacementObservation());

        FeatureSet incompleteFeatures = qualifyingFeatures();
        incompleteFeatures.distPlaybook = 0.0;
        incompleteFeatures.distPlaybookConfidence = 0.0;
        incompleteFeatures.distCompleted = false;
        incompleteFeatures.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        incompleteFeatures.distReferenceDeltaTicks = 0.20;

        fsm.onEvent(new DataIntegrityFsm(), incompleteFeatures, null, exec, new RiskManager(10), 750_000_000L);
        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());

        fsm.onEvent(new DataIntegrityFsm(), incompleteFeatures, null, exec, new RiskManager(10), 1_250_000_000L);
        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());

        fsm.onEvent(new DataIntegrityFsm(), incompleteFeatures, null, exec, new RiskManager(10), 1_750_000_000L);
        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 4_003_000_000L);
        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void replayNoDisplacementExtensionOverridesEarlierAdmissionPathAtFire() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.22, 2.6,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE);

        FeatureSet noDisplacement = qualifyingFeatures();
        noDisplacement.distPlaybook = 0.0;
        noDisplacement.distPlaybookConfidence = 0.321;
        noDisplacement.distCompleted = true;
        noDisplacement.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        noDisplacement.distReferenceDeltaTicks = 0.20;
        noDisplacement.distFollowThroughTicks = 0.0;
        noDisplacement.distMaxAdverseExcursionTicks = 0.0;
        noDisplacement.distRetraceRatio = 0.0;
        noDisplacement.distContinuationScore = 0.321;
        noDisplacement.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), noDisplacement, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), noDisplacement, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(1, telemetry.extendedNoDisplacementObservation());

        FeatureSet fireFeatures = qualifyingFeatures();
        fsm.onEvent(new DataIntegrityFsm(), fireFeatures, null, exec, new RiskManager(10), 500_000_000L);

        assertEquals(1, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_NO_DISPLACEMENT_EXTENSION,
                telemetry.lastFiredAdmissionPath());
        assertEquals(1, telemetry.firedByAdmissionPath(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_NO_DISPLACEMENT_EXTENSION));
        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_NO_DISPLACEMENT_EXTENSION,
                telemetry.lastSentAdmissionPath());
    }

    @Test
    void replayNearThresholdNoDisplacementAcceptsSlightReferenceDeltaDrift() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.22, 2.6);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.45;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(1, telemetry.extendedNoDisplacementObservation());

        FeatureSet incompleteFeatures = qualifyingFeatures();
        incompleteFeatures.distPlaybook = 0.0;
        incompleteFeatures.distPlaybookConfidence = 0.0;
        incompleteFeatures.distCompleted = false;
        incompleteFeatures.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        incompleteFeatures.distReferenceDeltaTicks = 0.45;

        fsm.onEvent(new DataIntegrityFsm(), incompleteFeatures, null, exec, new RiskManager(10), 1_250_000_000L);
        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 4_003_000_000L);
        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason());
    }

    @Test
    void replayNoDisplacementExtensionWaitsThroughDeadlineWhileSamplesStayCompleted() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.22, 2.6);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.20;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);
        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(1, telemetry.extendedNoDisplacementObservation());

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 1_250_000_000L);
        assertEquals(StrategyFsm.State.VALIDATING, fsm.state());

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 4_003_000_000L);
        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason());
    }

    @Test
    void replayArtifactNearThresholdNoDisplacementDoesNotUseReplayExtension() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.02, 2.35,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.70;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertNotEquals(StrategyFsm.State.VALIDATING, fsm.state());
        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void replayArtifactContinuationBiasedNoDisplacementNoLongerExtendsInFullFidelity() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.02, 2.35,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.33;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.50;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.52;
        features.distReversalScore = 0.20;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void replayArtifactFadeDistributionIsRejectedBeforeSend() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.18, 2.35,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 2.6;
        features.zSweep = 2.2;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 0.91;
        features.distCompleted = true;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_ARTIFACT_FADE, telemetry.lastReason());
        assertEquals(1, telemetry.rejectArtifactFade());
        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
    }

    @Test
    void replayComposedFadeWeakProfileIsRejectedBeforeSend() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.setEntryTtlNs(250_000_000L, 50_000_000L);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.65, 2.85,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 2.65;
        features.zSweep = 2.85;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 0.94;
        features.distCompleted = true;
        features.distReferenceDeltaTicks = -1.0;
        features.distContinuationScore = 0.14;
        features.distReversalScore = 0.94;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_COMPOSED_FADE, telemetry.lastReason());
        assertEquals(1, telemetry.rejectComposedFade());
        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
    }

    @Test
    void replayComposedFadeStrongProfileStillSendsWithShorterTtl() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.setEntryTtlNs(250_000_000L, 50_000_000L);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.65, 3.15,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 2.65;
        features.zSweep = 3.15;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 0.985;
        features.distCompleted = true;
        features.distReferenceDeltaTicks = -1.6;
        features.distFollowThroughTicks = 1.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.35;
        features.distContinuationScore = 0.03;
        features.distReversalScore = 0.985;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(1, exec.executeEntryCalls);
        assertEquals(100_000_000L, exec.lastExecuteEntryTtlNs);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.ORDER_SENT, telemetry.lastReason());
        assertEquals(0, telemetry.rejectComposedFade());
    }

    @Test
    void replayStrictFadeWeakProfileIsRejectedBeforeSend() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.setEntryTtlNs(250_000_000L, 50_000_000L);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.40, 2.80,
                StrategyContext.DecisionTelemetry.AdmissionPath.STRICT);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 3.42;
        features.zSweep = 2.80;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 0.905;
        features.distCompleted = true;
        features.distReferenceDeltaTicks = -1.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 1.0;
        features.distRetraceRatio = 1.0;
        features.distContinuationScore = 0.023;
        features.distReversalScore = 0.905;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_STRICT_FADE, telemetry.lastReason());
        assertEquals(1, telemetry.rejectStrictFade());
        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
    }

    @Test
    void replayStrictFadeStrongProfileStillSendsWithShorterTtl() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.setEntryTtlNs(250_000_000L, 50_000_000L);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.90, 3.10,
                StrategyContext.DecisionTelemetry.AdmissionPath.STRICT);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 3.85;
        features.zSweep = 3.10;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 0.96;
        features.distCompleted = true;
        features.distReferenceDeltaTicks = -1.5;
        features.distFollowThroughTicks = 1.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.40;
        features.distContinuationScore = 0.04;
        features.distReversalScore = 0.96;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(1, exec.executeEntryCalls);
        assertEquals(125_000_000L, exec.lastExecuteEntryTtlNs);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.ORDER_SENT, telemetry.lastReason());
        assertEquals(0, telemetry.rejectStrictFade());
    }

    @Test
    void replayArtifactShortVacuumIsRejectedBeforeSend() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(false, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.52, 2.90,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 2.52;
        features.zSweep = 2.90;
        features.distPlaybook = -1.0;
        features.distPlaybookConfidence = 0.905;
        features.distCompleted = true;
        features.distReferenceDeltaTicks = 1.0;
        features.distContinuationScore = 0.905;
        features.distReversalScore = 0.023;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_SHORT_VACUUM, telemetry.lastReason());
        assertEquals(1, telemetry.rejectShortVacuum());
        SelectionDecisionEvent decision = journal.lastSelectionDecisionEvent();
        assertNotNull(decision);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, decision.decision());
        assertEquals("LOW_CONFIDENCE", decision.reasonCode());
    }

    @Test
    void replayComposedShortVacuumIsRejectedBeforeSend() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(false, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.90, 3.05,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 2.90;
        features.zSweep = 3.05;
        features.distPlaybook = -1.0;
        features.distPlaybookConfidence = 0.905;
        features.distCompleted = true;
        features.distReferenceDeltaTicks = 1.0;
        features.distContinuationScore = 0.905;
        features.distReversalScore = 0.023;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_SHORT_VACUUM, telemetry.lastReason());
        assertEquals(1, telemetry.rejectShortVacuum());
    }

    @Test
    void replayStrictShortVacuumIsRejectedBeforeSend() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setReplayValidationMode(EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(false, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 4.57, 3.10,
                StrategyContext.DecisionTelemetry.AdmissionPath.STRICT);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 4.57;
        features.zSweep = 3.10;
        features.distPlaybook = -1.0;
        features.distPlaybookConfidence = 0.905;
        features.distCompleted = true;
        features.distReferenceDeltaTicks = 1.0;
        features.distContinuationScore = 0.905;
        features.distReversalScore = 0.023;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.WATCHING, fsm.state());
        assertEquals(0, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_SHORT_VACUUM, telemetry.lastReason());
        assertEquals(1, telemetry.rejectShortVacuum());
    }

    @Test
    void replayLongVacuumStillSends() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.79, 3.55,
                StrategyContext.DecisionTelemetry.AdmissionPath.STRICT);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 2.79;
        features.zSweep = 3.55;
        features.distPlaybook = -1.0;
        features.distPlaybookConfidence = 0.905;
        features.distCompleted = true;
        features.distReferenceDeltaTicks = 1.0;
        features.distContinuationScore = 0.905;
        features.distReversalScore = 0.023;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(1, exec.executeEntryCalls);
        assertEquals(StrategyContext.DecisionTelemetry.Reason.ORDER_SENT, telemetry.lastReason());
        assertEquals(0, telemetry.rejectShortVacuum());
    }

    @Test
    void fullFidelityReplayNearQualifiedNoDisplacementDoesNotExtend() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.setDistConfidenceMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 1.85, 2.20);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.50;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.60;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.50;
        features.distReversalScore = 0.48;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
    }

    @Test
    void fullFidelityReplayNearQualifiedNoDisplacementDoesNotExtendWithPathScores() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.setDistConfidenceMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 1.82, 2.20);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.42;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.95;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.52;
        features.distReversalScore = 0.48;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
    }

    @Test
    void fullFidelityReplayNearQualifiedNoDisplacementDoesNotExtendAtLowerConfidence() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.setDistConfidenceMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 1.70, 2.00);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.36;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 1.15;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.36;
        features.distReversalScore = 0.34;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
    }

    @Test
    void fullFidelityReplayNearQualifiedNoDisplacementDoesNotExtendWithHigherReferenceDrift() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.setDistConfidenceMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 1.85, 1.95);

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.29;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 1.35;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.34;
        features.distReversalScore = 0.31;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
    }

    @Test
    void replayDenseTieNoDisplacementRejectsOldWeakProfile() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.setDistConfidenceMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 1.20, 1.80,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_TIE);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 1.20;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.31;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 1.65;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.34;
        features.distReversalScore = 0.31;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
    }

    @Test
    void fullFidelityReplayDenseTieNoDisplacementDoesNotExtendEvenWithStrongerProfile() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.setDistConfidenceMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 1.85, 2.25,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_TIE);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 1.85;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.56;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.70;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.60;
        features.distReversalScore = 0.32;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
    }

    @Test
    void replayArtifactNoDisplacementRejectsOldWeakProfile() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.setDistConfidenceMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 1.60, 2.20,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 1.60;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.44;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.70;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.37;
        features.distReversalScore = 0.21;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.DIST_NONE, telemetry.lastReason());
    }

    @Test
    void fullFidelityReplayArtifactNoDisplacementDoesNotExtendEvenWithStrongerProfile() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.setForceReplayMode(true);
        fsm.setAbsorptionMin(2.5);
        fsm.setDistConfidenceMin(0.6);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1,
                0L, 1_000_000L, 1_000_000L, 100, 99, 100, 2.10, 2.70,
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP);

        FeatureSet features = qualifyingFeatures();
        features.zAbsorption = 2.10;
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.58;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.30;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.62;
        features.distReversalScore = 0.24;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);

        assertEquals(StrategyFsm.State.IDLE, fsm.state());
        assertEquals(0, telemetry.extendedNoDisplacementObservation());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT, telemetry.lastReason());
    }

    @Test
    void strongNoDisplacementAfterExtensionRemainsBoundedWithoutStrictParking() {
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

        FeatureSet features = qualifyingFeatures();
        features.distPlaybook = 0.0;
        features.distPlaybookConfidence = 0.321;
        features.distCompleted = true;
        features.distNoneReason = FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
        features.distReferenceDeltaTicks = 0.0;
        features.distFollowThroughTicks = 0.0;
        features.distMaxAdverseExcursionTicks = 0.0;
        features.distRetraceRatio = 0.0;
        features.distContinuationScore = 0.321;
        features.distReversalScore = 0.321;

        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_000_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 2_001_000L);
        fsm.onEvent(new DataIntegrityFsm(), features, null, exec, new RiskManager(10), 503_000_000L);

        fsm.armDeferred(true, 103, 1, "entry", 2, 3, 1,
                0L, 3_500_000_000L, 1_000L, 100, 99, 100, 0.8, 1.0);

        assertEquals(StrategyFsm.State.ARMED, fsm.state());
        assertEquals(0, telemetry.suppressedNoDisplacementRearm());
        assertEquals(1, telemetry.strictNoDisplacementObserved());
        assertEquals(1, telemetry.strictNoDisplacementExpired());
        assertEquals(1, telemetry.strictNoDisplacementKilled());
        assertEquals(0, telemetry.strongNoDisplacementZoneParked());
        assertEquals(0, exec.executeEntryCalls);
    }

    @Test
    void pendingValidationSnapshotRestoresFrozenMlFeatures() {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, new RecordingExecutionAdapter(), new RiskManager(10),
                1_000_000L, 100_000L);
        FeatureSet armed = qualifyingFeatures();
        armed.zAbsorption = 9.0;
        armed.zSweep = 8.0;
        armed.zOfi = 1.25;
        armed.zVolatility = 2.5;
        armed.sweepVelocityZ = 3.75;
        armed.depthImbalance = -0.5;
        fsm.rememberPendingValidationSnapshot(armed);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1, 0L, 1_000_000L, 1_000L,
                100, 99, 100, 3.0, 1.2);

        FeatureSet live = qualifyingFeatures();
        live.zAbsorption = 0.1;
        live.zSweep = 0.2;
        live.zOfi = -9.0;
        live.zVolatility = -8.0;
        live.sweepVelocityZ = -7.0;
        live.depthImbalance = 0.75;

        fsm.overlayPendingValidationSnapshot(live);

        assertEquals(3.0, live.zAbsorption);
        assertEquals(1.2, live.zSweep);
        assertEquals(1.25, live.zOfi);
        assertEquals(2.5, live.zVolatility);
        assertEquals(3.75, live.sweepVelocityZ);
        assertEquals(-0.5, live.depthImbalance);
    }

    private static StrategyFsm buildDeferredFsm(StrategyContext.DecisionTelemetry telemetry,
                                                InternalEventJournal journal,
                                                RecordingExecutionAdapter exec) {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, exec, new RiskManager(10), 1_000_000L, 100_000L);
        fsm.setDecisionTelemetry(telemetry);
        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.armDeferred(true, 100, 1, "entry", 2, 3, 1, 0L, 1_000_000L, 1_000L, 100, 99, 100);
        return fsm;
    }

    private static FeatureSet qualifyingFeatures() {
        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.zSweep = 1.0;
        features.distCompleted = true;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 1.0;
        return features;
    }

    private static final class RecordingExecutionAdapter implements ExecutionAdapter {
        private int executeEntryCalls;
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
