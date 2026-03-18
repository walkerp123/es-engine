package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.signals.AsdSignalEngine;
import com.asd.v12_2.core.signals.SweepClusterer;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class SweepIntoAbsorptionTest {

    // Use timestamps after the 2-second startup warmup period
    private static final long BASE_TIME_NS = 3_000_000_000L; // 3 seconds (after 2s warmup)

    @Test
    void withinProximityArms() throws Exception {
        StrategyContext ctx = buildContext(2);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(105, 101, true, 1, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void touchingRangeArms() throws Exception {
        StrategyContext ctx = buildContext(1);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(105, 95, true, 1, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void outsideProximityAndNoTouchDoesNotArm() throws Exception {
        StrategyContext ctx = buildContext(1);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(110, 105, true, 1, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        assertNotEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
        assertEquals("not_in_range", ctx.decisionTelemetry().lastAbsorptionFailReason());
        long blocked = ctx.decisionTelemetry().blockedNoAbsorption() + ctx.decisionTelemetry().blockedSweepNotIntoAbs();
        assertEquals(1, blocked, "one block (noAbs or sweepNotIntoAbs)");
    }

    @Test
    void wrongSideSweepBlockDebugCapturesDecisionTimeGeometry() throws Exception {
        StrategyContext ctx = buildContext(2);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_ASK, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        assertNotEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
        assertEquals("wrong_side", ctx.decisionTelemetry().lastAbsorptionFailReason());
        String debug = ctx.getLastSweepBlockDebug();
        assertTrue(debug.contains("sweepSide=SELL"), debug);
        assertTrue(debug.contains("expectedAbsSide=BID"), debug);
        assertTrue(debug.contains("dominantSide=ASK"), debug);
        assertTrue(debug.contains("dominantPrice=100"), debug);
        assertTrue(debug.contains("sweepMin=100"), debug);
        assertTrue(debug.contains("sweepMax=105"), debug);
        assertTrue(debug.contains("sweepEnd=100"), debug);
        assertTrue(debug.contains("directionOk=false"), debug);
        assertTrue(debug.contains("bestBid=NA"), debug);
        assertTrue(debug.contains("bestAsk=NA"), debug);
        assertTrue(debug.contains("expectedSideEndZ="), debug);
        assertTrue(debug.contains("oppositeSideEndZ="), debug);
        assertTrue(debug.contains("subCheck=wrong_side"), debug);
    }

    @Test
    void absorptionGateDebugUsesSignalTimelineWhenNowMissing() throws Exception {
        StrategyContext ctx = buildContext(1);
        ctx.setTimeSource(com.asd.v12_2.core.time.TimeSource.of(
                () -> 1_761_173_415_571_000_000L,
                () -> 1_761_173_415_571_000_000L));
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);
        setLastSignalNowNs(ctx, BASE_TIME_NS + 500_000_000L);

        String debug = ctx.getAbsorptionGateDebug(0L);

        assertTrue(debug.contains("absAgeMs=100"), debug);
        assertTrue(debug.contains("absMode=AUTO"), debug);
        assertTrue(debug.contains("absSide=BID"), debug);
        assertTrue(debug.contains("absPrice=100"), debug);
        assertTrue(debug.contains("absScoreCurrent="), debug);
        assertTrue(debug.contains("absScoreGate="), debug);
        assertTrue(debug.contains("absScorePeak="), debug);
    }

    private static StrategyContext buildContext(int impactProximityTicks) {
        return buildContext(impactProximityTicks, 0.0);
    }

    @Test
    void lowStrengthDirectionalFailClassifiesAsScoreBelow() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);

        String reason = invokeClassifyAbsorptionFailReason(ctx, 0.6, 0.6, true, "wrong_side", 0.159, 0.032);

        assertEquals("score_below", reason);
    }

    @Test
    void lowStrengthBlankFailClassifiesAsScoreBelow() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);

        String reason = invokeClassifyAbsorptionFailReason(ctx, 0.92, 0.92, true, "", 0.21, 0.18);

        assertEquals("score_below", reason);
    }

    @Test
    void strongExpectedEndTouchKeepsWrongSideClassification() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);

        String reason = invokeClassifyAbsorptionFailReason(ctx, 0.6, 0.6, true, "wrong_side", 0.759, 0.000);

        assertEquals("wrong_side", reason);
    }

    @Test
    void localEndTouchWithoutPromotedLevelClassifiesAsScoreBelow() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);

        String reason = invokeClassifyAbsorptionFailReason(ctx, 0.0, 0.0, false, "not_in_range", 1.46, 0.0);

        assertEquals("score_below", reason);
    }

    @Test
    void lowStrengthStaleClassifiesAsScoreBelow() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);

        String reason = invokeClassifyAbsorptionFailReason(ctx, 1.20, 1.20, true, "stale", 0.27, 0.18);

        assertEquals("score_below", reason);
    }

    @Test
    void replayNearThresholdStrongSweepWithoutExplicitSupportRejectsInFullFidelity() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_001_000L, BASE_TIME_NS + 400_002_000L, 2.6);

        assertEquals("score_below",
                invokeClassifyAbsorptionFailReason(ctx, 0.0, 0.0, false, "not_in_range", 2.22, 0.0));
        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster, 2.22, 0.0,
                0.0, Integer.MIN_VALUE, false));
    }

    @Test
    void replayArtifactNearThresholdWithoutStrongLocalSupportRejects() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_101_000L, BASE_TIME_NS + 400_102_000L, 2.30);
        cluster.replaySparseBridgeCount = 1;

        assertEquals("score_below",
                invokeClassifyAbsorptionFailReason(ctx, 0.0, 0.0, false, "not_in_range", 2.08, 1.90));
        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.NONE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        2.08, 1.90, 0.0, Integer.MIN_VALUE, false));
        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                2.08, 1.90, 0.0, Integer.MIN_VALUE, false));
    }

    @Test
    void replayArtifactNearThresholdWithStrongLocalSupportStillContinues() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_111_000L, BASE_TIME_NS + 400_112_000L, 2.32);
        cluster.replaySparseBridgeCount = 1;

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        2.18, 1.96, 2.20, 100, true));
        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                2.18, 1.96, 2.20, 100, true));
    }

    @Test
    void replayLateArtifactNearThresholdWithLocalSupportContinues() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_201_000L, BASE_TIME_NS + 400_202_000L, 2.35);
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;
        cluster.effectiveDurationNs = 12_000_000L;

        assertEquals("score_below",
                invokeClassifyAbsorptionFailReason(ctx, 0.0, 0.0, false, "not_in_range", 1.98, 1.92));
        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                1.98, 1.92, 2.00, 100, true));
    }

    @Test
    void replayDenseCompositeContinuationClassifiesAdmissionPath() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_221_000L, BASE_TIME_NS + 400_222_000L, 2.45);

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        1.85, 1.80, 2.30, 100, true));
    }

    @Test
    void fullFidelityReplayDenseCompositeDoesNotClassifyAdmissionPath() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_223_000L, BASE_TIME_NS + 400_224_000L, 2.45);

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.NONE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        1.85, 1.80, 2.30, 100, true));
        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                1.85, 1.80, 2.30, 100, true));
    }

    @Test
    void strictAbsorptionExpiryAndPersistenceMatchSpec() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();

        telemetry.recordStrictAbsorptionFailure("no_level", false);
        telemetry.recordStrictAbsorptionFailure("score_below", true);
        telemetry.recordStrictAbsorptionFailure("stale", true);
        telemetry.recordStrictAbsorptionFailure("score_below", false);

        assertEquals(1, telemetry.strictAbsNoObserved());
        assertEquals(1, telemetry.strictAbsBelowFloor());
        assertEquals(1, telemetry.strictAbsExpired());
        assertEquals(1, telemetry.strictAbsInsufficientPersistence());
    }

    @Test
    void replayComposedDominantSupportContinuationClassifiesAsComposed() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_231_000L, BASE_TIME_NS + 400_232_000L, 1.55);
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;
        cluster.effectiveDurationNs = 12_000_000L;

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.48, 0.36, 1.22, 100, true));
        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.48, 0.36, 1.22, 100, true));
    }

    @Test
    void fullFidelityReplayComposedDominantSupportDoesNotClassifyAdmissionPath() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_233_000L, BASE_TIME_NS + 400_234_000L, 1.55);
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;
        cluster.effectiveDurationNs = 12_000_000L;

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.NONE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.48, 0.36, 1.22, 100, true));
        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.48, 0.36, 1.22, 100, true));
    }

    @Test
    void replayArtifactDominantSupportContinuationClassifiesAsArtifact() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_241_000L, BASE_TIME_NS + 400_242_000L, 2.12);
        cluster.replaySparseBridgeCount = 1;

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.96, 0.72, 1.60, 100, true));
        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.96, 0.72, 1.60, 100, true));
    }

    @Test
    void fullFidelityReplayArtifactDominantSupportDoesNotClassifyAdmissionPath() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_241_500L, BASE_TIME_NS + 400_242_500L, 2.12);
        cluster.replaySparseBridgeCount = 1;

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.NONE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.96, 0.72, 1.60, 100, true));
        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.96, 0.72, 1.60, 100, true));
    }

    @Test
    void replayArtifactDominantSupportRejectsAtOldWeakExpectedFloor() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_243_000L, BASE_TIME_NS + 400_244_000L, 2.12);
        cluster.replaySparseBridgeCount = 1;

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.54, 0.36, 1.10, 100, true));
    }

    @Test
    void replayArtifactVacuumSupportClassifiesSeparately() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        setReplayVacuumFeatures(ctx, -1.0, 0.95, 0.62, 0.18, 0.82, 2.12);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_245_000L, BASE_TIME_NS + 400_246_000L, 2.12);
        cluster.replaySparseBridgeCount = 1;

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_VACUUM,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.72, 0.34, 1.10, 100, true));
        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.72, 0.34, 1.10, 100, true));
    }

    @Test
    void fullFidelityReplayArtifactVacuumDoesNotClassifyAdmissionPath() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayVacuumFeatures(ctx, -1.0, 0.95, 0.62, 0.18, 0.82, 2.12);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_247_000L, BASE_TIME_NS + 400_248_000L, 2.12);
        cluster.replaySparseBridgeCount = 1;

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.NONE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.72, 0.34, 1.10, 100, true));
        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.72, 0.34, 1.10, 100, true));
    }

    @Test
    void replayNearThresholdStrongDominantAtSweepPriceContinues() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_301_000L, BASE_TIME_NS + 400_302_000L, 2.35);
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;
        cluster.effectiveDurationNs = 12_000_000L;

        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                1.84, 1.82, 2.55, 100, true));
    }

    @Test
    void replayComposedDirectionalLocalSupportAtThresholdContinuesWithoutDominantTouch() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_401_000L, BASE_TIME_NS + 400_402_000L, 2.30);
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;
        cluster.effectiveDurationNs = 12_000_000L;

        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                2.55, 2.40, 2.05, 103, true));
    }

    @Test
    void replayDominantNearSweepDirectionalTieContinues() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_451_000L, BASE_TIME_NS + 400_452_000L, 2.30);
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;
        cluster.effectiveDurationNs = 12_000_000L;

        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                1.92, 2.02, 2.45, 100, true));
    }

    @Test
    void replayDirectionalArtifactSweepDoesNotContinueInFullFidelity() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_501_000L, BASE_TIME_NS + 400_502_000L, 2.10);
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;
        cluster.effectiveDurationNs = 12_000_000L;

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                1.30, 1.18, 0.0, Integer.MIN_VALUE, false));
    }

    @Test
    void replayDenseDirectionalNearSweepSupportContinuesWithoutReplayArtifacts() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_551_000L, BASE_TIME_NS + 400_552_000L, 2.20);

        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                1.48, 1.30, 1.55, 100, true));
    }

    @Test
    void replayDenseDirectionalLocalSupportRejectsWithoutNearSweepDominantTouch() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_561_000L, BASE_TIME_NS + 400_562_000L, 2.05);

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                1.34, 1.08, 0.0, Integer.MIN_VALUE, false));
    }

    @Test
    void replayDenseDirectionalLocalSupportRejectsAtLowerSupportFloor() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_571_000L, BASE_TIME_NS + 400_572_000L, 1.38);

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.70, 0.50, 0.64, 104, true));
    }

    @Test
    void replayDenseDirectionalTieDoesNotContinueInFullFidelity() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_581_000L, BASE_TIME_NS + 400_582_000L, 1.80);

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                1.02, 1.14, 0.0, Integer.MIN_VALUE, false));
    }

    @Test
    void replayDenseDirectionalTieRejectsAtOldWeakFloor() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_591_000L, BASE_TIME_NS + 400_592_000L, 1.36);

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.72, 1.12, 0.0, Integer.MIN_VALUE, false));
    }

    @Test
    void replayDenseNearTieLocalSupportRejectsWeakExpectedEdge() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_596_000L, BASE_TIME_NS + 400_597_000L, 1.58);

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.78, 0.90, 0.0, Integer.MIN_VALUE, false));
    }

    @Test
    void replayDenseNearTieLocalSupportDoesNotContinueInFullFidelity() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_596_500L, BASE_TIME_NS + 400_597_500L, 1.58);

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.92, 1.02, 0.0, Integer.MIN_VALUE, false));
    }

    @Test
    void replayDenseDominantSupportContinuesAtLowerSweepFloor() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_598_000L, BASE_TIME_NS + 400_599_000L, 1.35);

        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.70, 0.86, 0.90, 103, true));
    }

    @Test
    void fullFidelityReplayDenseDominantSupportDoesNotContinue() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_598_100L, BASE_TIME_NS + 400_599_100L, 1.35);

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.NONE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.70, 0.86, 0.90, 103, true));
        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.70, 0.86, 0.90, 103, true));
    }

    @Test
    void replayDenseCompositeSupportStillContinuesWithStrongerExplicitSupport() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_599_500L, BASE_TIME_NS + 400_600_500L, 1.42);

        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.95, 0.52, 1.25, 107, true));
    }

    @Test
    void replayDenseCompositeSupportStillRejectsWhenOppositeTouchDominates() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_600_500L, BASE_TIME_NS + 400_601_500L, 1.30);

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.58, 0.90, 0.70, 107, true));
    }

    @Test
    void replayDenseCompositeSupportStillRejectsWhenSupportRemainsTooWeak() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_601_500L, BASE_TIME_NS + 400_602_500L, 1.16);

        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.32, 0.26, 0.44, 107, true));
    }

    @Test
    void replayLongVacuumSupportContinuesBelowPriorDenseCompositeFloor() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        setReplayVacuumFeatures(ctx, -1.0, 0.92, 0.58, 0.18, 0.75, 1.18);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_603_000L, BASE_TIME_NS + 400_604_000L, 1.18);

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.35, 0.22, 0.40, 107, true));
        assertTrue(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.35, 0.22, 0.40, 107, true));
    }

    @Test
    void replayLongVacuumSupportShapeIsDetectedForTelemetry() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayVacuumFeatures(ctx, -1.0, 0.92, 0.58, 0.18, 0.75, 1.18);
        SweepClusterer.Cluster cluster = cluster(105, 100, true, 1, 50,
                BASE_TIME_NS + 400_603_500L, BASE_TIME_NS + 400_604_500L, 1.18);

        assertTrue(invokeIsReplayLongVacuumSupportSweep(ctx, cluster,
                0.35, 0.22, 0.40, 107, true, 1.18, 0.52));
    }

    @Test
    void replayShortVacuumDoesNotUseLongVacuumSupportFloor() throws Exception {
        StrategyContext ctx = buildContext(1, 2.5);
        ctx.setForceReplayMode(true);
        setReplayVacuumFeatures(ctx, -1.0, 0.92, 0.58, 0.18, 0.75, 1.18);
        SweepClusterer.Cluster cluster = cluster(100, 105, false, 1, 50,
                BASE_TIME_NS + 400_605_000L, BASE_TIME_NS + 400_606_000L, 1.18);

        assertEquals(StrategyContext.DecisionTelemetry.AdmissionPath.NONE,
                invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(ctx, cluster,
                        0.35, 0.22, 0.40, 98, true));
        assertFalse(invokeQualifiesReplayNearThresholdAbsorptionContinuation(ctx, cluster,
                0.35, 0.22, 0.40, 98, true));
    }

    @Test
    void repeatedScoreBelowSweepIsSuppressedForSameSweepSignature() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 400_000_001L, BASE_TIME_NS + 400_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 107, true, 1, 50,
                BASE_TIME_NS + 400_000_003L, BASE_TIME_NS + 400_000_004L, 0.0);
        assertEquals("score_below",
                invokeClassifyAbsorptionFailReason(ctx, 0.44, 0.44, true, "not_in_range", 0.44, 0.00));
        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 400_000_002L);
        assertTrue(invokeShouldSuppressRepeatedScoreBelow(ctx, adjacentCluster, 107, BASE_TIME_NS + 3_000_000L));
    }

    @Test
    void repeatedScoreBelowSweepEscalatesSuppressionAfterBaseWindowExpires() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 410_000_001L, BASE_TIME_NS + 410_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 106, true, 1, 50,
                BASE_TIME_NS + 410_000_003L, BASE_TIME_NS + 410_000_004L, 0.0);

        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 410_000_002L);
        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 910_000_002L);

        assertTrue(invokeShouldSuppressRepeatedScoreBelow(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 2_410_000_002L));
    }

    @Test
    void repeatedScoreBelowSuppressionCoversWiderAnchorZone() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 411_000_001L, BASE_TIME_NS + 411_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 109, true, 1, 50,
                BASE_TIME_NS + 411_000_003L, BASE_TIME_NS + 411_000_004L, 0.0);

        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 411_000_002L);

        assertTrue(invokeShouldSuppressRepeatedScoreBelow(ctx, adjacentCluster, 109,
                BASE_TIME_NS + 414_000_000L));
    }

    @Test
    void repeatedScoreBelowSuppressionAnchorsToSweepEndNotRemoteDominant() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 95, Layouts.SIDE_ASK, 1.20, BASE_TIME_NS);

        SweepClusterer.Cluster first = cluster(99, 100, false, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 1.0);
        SweepClusterer.Cluster second = cluster(102, 103, false, 1, 50,
                BASE_TIME_NS + 10_000L, BASE_TIME_NS + 11_000L, 1.0);

        invokeHandleSweepCluster(ctx, first, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        assertEquals("score_below", ctx.decisionTelemetry().lastAbsorptionFailReason());
        assertEquals(1, ctx.decisionTelemetry().blockedNoAbsorption());
        assertEquals(0, ctx.decisionTelemetry().suppressedScoreBelowRearm());

        invokeHandleSweepCluster(ctx, second, BASE_TIME_NS + 11_000L, BASE_TIME_NS + 11_000L);

        assertEquals(1, ctx.decisionTelemetry().blockedNoAbsorption());
        assertEquals(1, ctx.decisionTelemetry().suppressedScoreBelowRearm());
    }

    @Test
    void repeatedWrongSideSweepIsSuppressedForSameLocalZone() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 500_000_001L, BASE_TIME_NS + 500_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 107, true, 1, 50,
                BASE_TIME_NS + 500_000_003L, BASE_TIME_NS + 500_000_004L, 0.0);

        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 500_000_002L);

        assertTrue(invokeShouldSuppressRepeatedWrongSide(ctx, adjacentCluster, 107,
                BASE_TIME_NS + 3_000_000L));
    }

    @Test
    void repeatedWrongSideSweepEscalatesSuppressionAfterBaseWindowExpires() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 510_000_001L, BASE_TIME_NS + 510_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 106, true, 1, 50,
                BASE_TIME_NS + 510_000_003L, BASE_TIME_NS + 510_000_004L, 0.0);

        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 510_000_002L);
        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 1_010_000_002L);

        assertTrue(invokeShouldSuppressRepeatedWrongSide(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 2_510_000_002L));
    }

    @Test
    void repeatedWrongSideSuppressionCoversWiderAnchorZone() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 511_000_001L, BASE_TIME_NS + 511_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 109, true, 1, 50,
                BASE_TIME_NS + 511_000_003L, BASE_TIME_NS + 511_000_004L, 0.0);

        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 511_000_002L);

        assertTrue(invokeShouldSuppressRepeatedWrongSide(ctx, adjacentCluster, 109,
                BASE_TIME_NS + 514_000_000L));
    }

    @Test
    void parkedWrongSideZoneIgnoresMinorAnchorDriftAndSideFlipInReplay() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 520_000_001L, BASE_TIME_NS + 520_000_002L, 0.0);
        SweepClusterer.Cluster sideFlipNearby = cluster(108, 107, false, 1, 50,
                BASE_TIME_NS + 520_000_003L, BASE_TIME_NS + 520_000_004L, 0.0);

        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 520_000_002L);
        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 1_020_000_002L);

        assertTrue(invokeShouldSuppressRepeatedWrongSide(ctx, sideFlipNearby, 107,
                BASE_TIME_NS + 2_700_000_000L));
        assertEquals(1, ctx.decisionTelemetry().parkedZoneMinorAnchorDriftIgnored());
    }

    @Test
    void parkedScoreBelowZoneIgnoresMinorAnchorDriftAndSideFlipInReplay() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 530_000_001L, BASE_TIME_NS + 530_000_002L, 0.0);
        SweepClusterer.Cluster sideFlipNearby = cluster(108, 107, false, 1, 50,
                BASE_TIME_NS + 530_000_003L, BASE_TIME_NS + 530_000_004L, 0.0);

        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 530_000_002L);
        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 1_030_000_002L);

        assertTrue(invokeShouldSuppressRepeatedScoreBelow(ctx, sideFlipNearby, 107,
                BASE_TIME_NS + 2_700_000_000L));
        assertEquals(1, ctx.decisionTelemetry().parkedZoneMinorAnchorDriftIgnored());
    }

    @Test
    void parkedStaleZoneIgnoresMinorAnchorDriftAndSideFlipInReplay() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 532_000_001L, BASE_TIME_NS + 532_000_002L, 0.0);
        SweepClusterer.Cluster sideFlipNearby = cluster(108, 107, false, 1, 50,
                BASE_TIME_NS + 532_000_003L, BASE_TIME_NS + 532_000_004L, 0.0);

        invokeRememberStaleRearm(ctx, cluster, 103, BASE_TIME_NS + 532_000_002L);
        invokeRememberStaleRearm(ctx, cluster, 103, BASE_TIME_NS + 1_032_000_002L);

        assertTrue(invokeShouldSuppressRepeatedStale(ctx, sideFlipNearby, 107,
                BASE_TIME_NS + 2_700_000_000L));
        assertEquals(1, ctx.decisionTelemetry().parkedZoneMinorAnchorDriftIgnored());
    }

    @Test
    void repeatedWrongSideSuppressionAnchorsToSweepEndNotDominantZone() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster first = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 520_000_001L, BASE_TIME_NS + 520_000_002L, 0.0);
        SweepClusterer.Cluster second = cluster(105, 109, true, 1, 50,
                BASE_TIME_NS + 520_010_001L, BASE_TIME_NS + 520_010_002L, 0.0);

        invokeRememberWrongSideRearm(ctx, first, 101, BASE_TIME_NS + 520_000_002L);

        assertTrue(invokeShouldSuppressRepeatedWrongSide(ctx, second, 101,
                BASE_TIME_NS + 523_000_000L));
        assertTrue(invokeShouldSuppressRepeatedWrongSide(ctx, second, 109,
                BASE_TIME_NS + 523_000_000L));
    }

    @Test
    void repeatedStaleSuppressionAnchorsToSweepEndNotDominantZone() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster first = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 521_000_001L, BASE_TIME_NS + 521_000_002L, 0.0);
        SweepClusterer.Cluster second = cluster(105, 109, true, 1, 50,
                BASE_TIME_NS + 521_010_001L, BASE_TIME_NS + 521_010_002L, 0.0);

        invokeRememberStaleRearm(ctx, first, 101, BASE_TIME_NS + 521_000_002L);

        assertTrue(invokeShouldSuppressRepeatedStale(ctx, second, 101,
                BASE_TIME_NS + 524_000_000L));
        assertTrue(invokeShouldSuppressRepeatedStale(ctx, second, 109,
                BASE_TIME_NS + 524_000_000L));
    }

    @Test
    void parkedWrongSideZoneSuppressesAfterBaseWindowExpires() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 530_000_001L, BASE_TIME_NS + 530_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 106, true, 1, 50,
                BASE_TIME_NS + 530_000_003L, BASE_TIME_NS + 530_000_004L, 0.0);

        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 530_000_002L);
        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 1_030_000_002L);

        assertTrue(invokeShouldSuppressRepeatedWrongSide(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 5_200_000_000L));
    }

    @Test
    void parkedScoreBelowZoneSuppressesAfterBaseWindowExpires() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 531_000_001L, BASE_TIME_NS + 531_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 106, true, 1, 50,
                BASE_TIME_NS + 531_000_003L, BASE_TIME_NS + 531_000_004L, 0.0);

        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 531_000_002L);
        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 1_031_000_002L);

        assertTrue(invokeShouldSuppressRepeatedScoreBelow(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 5_200_000_000L));
    }

    @Test
    void parkedScoreBelowZoneExtendsOnHitNearExpiry() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 533_000_001L, BASE_TIME_NS + 533_000_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 106, true, 1, 50,
                BASE_TIME_NS + 533_000_003L, BASE_TIME_NS + 533_000_004L, 0.0);

        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 533_000_002L);
        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 1_033_000_002L);

        assertTrue(invokeShouldSuppressRepeatedScoreBelow(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 7_500_000_000L));
        assertEquals(1, ctx.decisionTelemetry().parkedZoneExtendedOnHit());
        assertTrue(ctx.decisionTelemetry().parkedZoneStrongDurationApplied() >= 1);

        assertTrue(invokeShouldSuppressRepeatedScoreBelow(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 9_000_000_000L));
    }

    @Test
    void replayScoreBelowFirstHitParksBeyondBaseSuppressionWindow() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 533_500_001L, BASE_TIME_NS + 533_500_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 106, true, 1, 50,
                BASE_TIME_NS + 533_500_003L, BASE_TIME_NS + 533_500_004L, 0.0);

        invokeRememberScoreBelowRearm(ctx, cluster, 103, BASE_TIME_NS + 533_500_002L);

        assertTrue(invokeShouldSuppressRepeatedScoreBelow(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 2_500_000_000L));
        assertTrue(ctx.decisionTelemetry().parkedZoneStrongDurationApplied() >= 1);
    }

    @Test
    void replayStaleFirstHitParksBeyondBaseSuppressionWindow() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 533_700_001L, BASE_TIME_NS + 533_700_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 106, true, 1, 50,
                BASE_TIME_NS + 533_700_003L, BASE_TIME_NS + 533_700_004L, 0.0);

        invokeRememberStaleRearm(ctx, cluster, 103, BASE_TIME_NS + 533_700_002L);

        assertTrue(invokeShouldSuppressRepeatedStale(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 2_500_000_000L));
        assertTrue(ctx.decisionTelemetry().parkedZoneStrongDurationApplied() >= 1);
    }

    @Test
    void replayWrongSideFirstHitParksBeyondBaseSuppressionWindow() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);
        ctx.setForceReplayMode(true);
        SweepClusterer.Cluster cluster = cluster(105, 103, true, 1, 50,
                BASE_TIME_NS + 533_800_001L, BASE_TIME_NS + 533_800_002L, 0.0);
        SweepClusterer.Cluster adjacentCluster = cluster(105, 106, true, 1, 50,
                BASE_TIME_NS + 533_800_003L, BASE_TIME_NS + 533_800_004L, 0.0);

        invokeRememberWrongSideRearm(ctx, cluster, 103, BASE_TIME_NS + 533_800_002L);

        assertTrue(invokeShouldSuppressRepeatedWrongSide(ctx, adjacentCluster, 106,
                BASE_TIME_NS + 2_500_000_000L));
    }

    @Test
    void frozenSweepStrengthPreventsFalseScoreBelowWhenLiveAbsorptionHasDecayed() throws Exception {
        StrategyContext ctx = buildContext(1, 0.6);

        String reason = invokeClassifyAbsorptionFailReason(ctx, 0.21, 0.83, true,
                "not_in_range", 0.83, 0.18);

        assertEquals("not_in_range", reason);
    }

    @Test
    void handleSweepClusterArmsAndBeginsDistributionFromFrozenSweepSnapshot() throws Exception {
        StrategyContext ctx = buildContext(2, 0.6);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        book.onOrder(1L, 1, 99, 100, true);
        book.onOrder(2L, 2, 100, 100, false);
        ctx.bind(book, integrity);

        AsdSignalEngine signals = getSignals(ctx);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);
        signals.setAbsorptionThresholds(0.6, 0L, 1_000_000_000L);

        seedAbsorption(ctx, 96, Layouts.SIDE_ASK, 1.40, BASE_TIME_NS);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 0.95, BASE_TIME_NS);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 0.12, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(98, 100, false, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 2.0);
        invokeCaptureSweepIntoSnapshot(signals, cluster, BASE_TIME_NS + 2_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_ASK);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_ASK, snapshot.dominantSide);
        assertEquals(100, snapshot.dominantPrice);
        assertEquals(0.95, snapshot.dominantStrength, 1e-4);

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        StrategyFsm fsm = getFsm(ctx);
        assertEquals(StrategyFsm.State.ARMED, fsm.state());
        assertEquals(100, getIntField(fsm, "pendingAbsorptionTick"));
        assertEquals(0.95, getDoubleField(fsm, "pendingAbsorptionZ"), 1e-4);
    }

    private static StrategyContext buildContext(int impactProximityTicks, double zAbsMin) {
        EngineConfig base = EngineConfig.defaults();
        EngineConfig.A3Params a3 = new EngineConfig.A3Params();
        a3.impactProximityTicks = impactProximityTicks;
        a3.activeWindowTicks = 10;
        EngineConfig config = new EngineConfig(base.ringCapacityBytes,
                base.bookWindowTicks,
                base.dirThreshold,
                base.fillThreshold,
                base.cooldownNs,
                base.maxInventory,
                base.maxConsecStops,
                base.maxTradesPerWindow,
                base.rejectionRateLimit,
                base.maxRejections,
                base.tradeWindowNs,
                base.sessionGating,
                base.blockLunch,
                base.sessionStartNs,
                base.sessionEndNs,
                base.lunchStartNs,
                base.lunchEndNs,
                base.captureEnabled,
                base.capturePath,
                base.captureBufferBytes,
                base.captureQueueDepth,
                base.captureAsync,
                base.idleStrategy,
                base.idleParkNs,
                base.allowReplayTimestampRewind,
                base.orderQty,
                base.targetTicks,
                base.stopTicks,
                base.keyLevelToleranceTicks,
                base.sweepMinVolume,
                base.sweepWindowNs,
                1,
                base.sweepMaxVolume,
                base.sweepIcebergMaxDistTicks,
                base.sweepGapNs,
                base.distributionWindowNs,
                base.absorptionTriggerVolume,
                base.reloadClusterWindowNs,
                zAbsMin,
                base.absMinPersistNs,
                base.absDecayHalfLifeNs,
                0.0,
                base.modelWarmupSamples,
                a3);
        // Use a fixed clock starting at 0 so test timestamps are coherent with creationTimeNs
        return new StrategyContext("TEST", 1.0, new NoopGateway(), () -> 0L, config, null);
    }

    private static SweepClusterer.Cluster cluster(int startPrice, int endPrice, boolean sellAggressor, int levels,
                                                  int totalVolume, long startNs, long endNs, double zVol) {
        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = sellAggressor;
        cluster.startPrice = startPrice;
        cluster.endPrice = endPrice;
        cluster.minPrice = Math.min(startPrice, endPrice);
        cluster.maxPrice = Math.max(startPrice, endPrice);
        cluster.levelsCleared = levels;
        cluster.totalVolume = totalVolume;
        cluster.startNs = startNs;
        cluster.endNs = endNs;
        cluster.zVol = zVol;
        cluster.zSweep = Math.max(Math.abs(cluster.zVel), Math.abs(cluster.zVol));
        return cluster;
    }

    private static void invokeHandleSweepCluster(StrategyContext ctx, SweepClusterer.Cluster cluster, long signalNowNs,
                                                 long localNowNs) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("handleSweepCluster",
                SweepClusterer.Cluster.class, long.class, long.class);
        method.setAccessible(true);
        method.invoke(ctx, cluster, signalNowNs, localNowNs);
    }

    private static boolean invokeShouldSuppressRepeatedScoreBelow(StrategyContext ctx, SweepClusterer.Cluster cluster,
                                                                  int anchorPrice, long nowNs) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("shouldSuppressRepeatedScoreBelow",
                SweepClusterer.Cluster.class, int.class, long.class);
        method.setAccessible(true);
        return (boolean) method.invoke(ctx, cluster, anchorPrice, nowNs);
    }

    private static boolean invokeQualifiesReplayNearThresholdAbsorptionContinuation(StrategyContext ctx,
                                                                                     SweepClusterer.Cluster cluster,
                                                                                     double expectedSideEndZ,
                                                                                     double oppositeSideEndZ,
                                                                                     double dominantStrengthAtSweep,
                                                                                     int dominantPriceAtSweep,
                                                                                     boolean hasLevelAtSweep)
            throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("qualifiesReplayNearThresholdAbsorptionContinuation",
                SweepClusterer.Cluster.class, double.class, double.class, double.class, int.class, boolean.class);
        method.setAccessible(true);
        return (boolean) method.invoke(ctx, cluster, expectedSideEndZ, oppositeSideEndZ,
                dominantStrengthAtSweep, dominantPriceAtSweep, hasLevelAtSweep);
    }

    private static StrategyContext.DecisionTelemetry.AdmissionPath invokeClassifyReplayNearThresholdAbsorptionAdmissionPath(
            StrategyContext ctx,
            SweepClusterer.Cluster cluster,
            double expectedSideEndZ,
            double oppositeSideEndZ,
            double dominantStrengthAtSweep,
            int dominantPriceAtSweep,
            boolean hasLevelAtSweep) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("classifyReplayNearThresholdAbsorptionAdmissionPath",
                SweepClusterer.Cluster.class, double.class, double.class, double.class, int.class, boolean.class);
        method.setAccessible(true);
        return (StrategyContext.DecisionTelemetry.AdmissionPath) method.invoke(ctx, cluster, expectedSideEndZ,
                oppositeSideEndZ, dominantStrengthAtSweep, dominantPriceAtSweep, hasLevelAtSweep);
    }

    private static void invokeRememberScoreBelowRearm(StrategyContext ctx, SweepClusterer.Cluster cluster,
                                                      int anchorPrice, long nowNs) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("rememberScoreBelowRearm",
                SweepClusterer.Cluster.class, int.class, long.class);
        method.setAccessible(true);
        method.invoke(ctx, cluster, anchorPrice, nowNs);
    }

    private static boolean invokeShouldSuppressRepeatedWrongSide(StrategyContext ctx, SweepClusterer.Cluster cluster,
                                                                 int anchorPrice, long nowNs) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("shouldSuppressRepeatedWrongSide",
                SweepClusterer.Cluster.class, int.class, long.class);
        method.setAccessible(true);
        return (boolean) method.invoke(ctx, cluster, anchorPrice, nowNs);
    }

    private static void invokeRememberWrongSideRearm(StrategyContext ctx, SweepClusterer.Cluster cluster,
                                                     int anchorPrice, long nowNs) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("rememberWrongSideRearm",
                SweepClusterer.Cluster.class, int.class, long.class);
        method.setAccessible(true);
        method.invoke(ctx, cluster, anchorPrice, nowNs);
    }

    private static boolean invokeShouldSuppressRepeatedStale(StrategyContext ctx, SweepClusterer.Cluster cluster,
                                                             int anchorPrice, long nowNs) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("shouldSuppressRepeatedStale",
                SweepClusterer.Cluster.class, int.class, long.class);
        method.setAccessible(true);
        return (boolean) method.invoke(ctx, cluster, anchorPrice, nowNs);
    }

    private static void invokeRememberStaleRearm(StrategyContext ctx, SweepClusterer.Cluster cluster,
                                                 int anchorPrice, long nowNs) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("rememberStaleRearm",
                SweepClusterer.Cluster.class, int.class, long.class);
        method.setAccessible(true);
        method.invoke(ctx, cluster, anchorPrice, nowNs);
    }

    private static void seedAbsorption(StrategyContext ctx, int price, byte side, double zAbs, long nowNs)
            throws Exception {
        var signalsField = StrategyContext.class.getDeclaredField("signals");
        signalsField.setAccessible(true);
        Object signals = signalsField.get(ctx);
        var absorptionField = signals.getClass().getDeclaredField("absorption");
        absorptionField.setAccessible(true);
        Object absorption = absorptionField.get(signals);
        var update = absorption.getClass().getDeclaredMethod("update", int.class, byte.class, double.class,
                long.class, int.class, int.class);
        update.setAccessible(true);
        update.invoke(absorption, price, side, zAbs, nowNs, price, 10);
        update.invoke(absorption, price, side, zAbs, nowNs + 400_000_000L, price, 10);
    }

    private static void seedPromotedThenDecayedAbsorption(StrategyContext ctx, int price, byte side,
                                                          double promoteZ, double decayedZ, long nowNs)
            throws Exception {
        var signalsField = StrategyContext.class.getDeclaredField("signals");
        signalsField.setAccessible(true);
        Object signals = signalsField.get(ctx);
        var absorptionField = signals.getClass().getDeclaredField("absorption");
        absorptionField.setAccessible(true);
        Object absorption = absorptionField.get(signals);
        var update = absorption.getClass().getDeclaredMethod("update", int.class, byte.class, double.class,
                long.class, int.class, int.class);
        update.setAccessible(true);
        update.invoke(absorption, price, side, promoteZ, nowNs, price, 10);
        update.invoke(absorption, price, side, promoteZ, nowNs + 400_000_000L, price, 10);
        update.invoke(absorption, price, side, decayedZ, nowNs + 400_000_001L, price, 10);
    }

    private static StrategyFsm getFsm(StrategyContext ctx) throws Exception {
        var field = StrategyContext.class.getDeclaredField("fsm");
        field.setAccessible(true);
        return (StrategyFsm) field.get(ctx);
    }

    private static AsdSignalEngine getSignals(StrategyContext ctx) throws Exception {
        Field field = StrategyContext.class.getDeclaredField("signals");
        field.setAccessible(true);
        return (AsdSignalEngine) field.get(ctx);
    }

    private static void setLastSignalNowNs(StrategyContext ctx, long nowNs) throws Exception {
        var field = StrategyContext.class.getDeclaredField("lastSignalNowNs");
        field.setAccessible(true);
        field.setLong(ctx, nowNs);
    }

    private static String invokeClassifyAbsorptionFailReason(StrategyContext ctx, double zAbsorption,
                                                             double dominantStrengthAtSweep, boolean hasLevel,
                                                             String subCheck, double expectedSideEndZ,
                                                             double oppositeSideEndZ)
            throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("classifyAbsorptionFailReason",
                double.class, double.class, boolean.class, String.class, double.class, double.class);
        method.setAccessible(true);
        return (String) method.invoke(ctx, zAbsorption, dominantStrengthAtSweep, hasLevel,
                subCheck, expectedSideEndZ, oppositeSideEndZ);
    }

    private static void seedDepthTradeCandidateDirect(AsdSignalEngine signals, int price, byte side, double intensity,
                                                      long nowNs) throws Exception {
        Object depthTrade = getPrivateField(signals, "depthTradeAbsorption");
        primeDepthTradeStats(depthTrade, side);

        Method probePrice = depthTrade.getClass().getDeclaredMethod("probePrice", int.class, byte.class);
        probePrice.setAccessible(true);
        int index = (int) probePrice.invoke(depthTrade, price, side);

        boolean[] used = (boolean[]) getPrivateField(depthTrade, "used");
        int[] prices = (int[]) getPrivateField(depthTrade, "prices");
        byte[] sides = (byte[]) getPrivateField(depthTrade, "sides");
        double[] intensities = (double[]) getPrivateField(depthTrade, "intensity");
        long[] lastUpdateNs = (long[]) getPrivateField(depthTrade, "lastUpdateNs");

        used[index] = true;
        prices[index] = price;
        sides[index] = side;
        intensities[index] = intensity;
        lastUpdateNs[index] = nowNs;
    }

    private static void invokeCaptureSweepIntoSnapshot(AsdSignalEngine signals, SweepClusterer.Cluster cluster,
                                                       long nowNs, EngineConfig.AbsorptionMode mode,
                                                       byte expectedSide) throws Exception {
        Method method = AsdSignalEngine.class.getDeclaredMethod("captureSweepIntoSnapshot",
                SweepClusterer.Cluster.class, long.class, EngineConfig.AbsorptionMode.class, byte.class);
        method.setAccessible(true);
        method.invoke(signals, cluster, nowNs, mode, expectedSide);
    }

    private static void primeDepthTradeStats(Object depthTrade, byte side) throws Exception {
        Object stats = getPrivateField(depthTrade, side == Layouts.SIDE_ASK ? "askStats" : "bidStats");
        setPrivateField(stats, "mean", 0.0);
        setPrivateField(stats, "variance", 1.0);
        setPrivateField(stats, "n", 2L);
    }

    private static int getIntField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.getInt(target);
    }

    private static double getDoubleField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.getDouble(target);
    }

    private static Object getPrivateField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void setPrivateField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static void setReplayVacuumFeatures(StrategyContext ctx,
                                                double playbook,
                                                double confidence,
                                                double continuationScore,
                                                double reversalScore,
                                                double referenceDeltaTicks,
                                                double sweepZ) throws Exception {
        FeatureSet features = new FeatureSet();
        features.distPlaybook = playbook;
        features.distPlaybookConfidence = confidence;
        features.distContinuationScore = continuationScore;
        features.distReversalScore = reversalScore;
        features.distReferenceDeltaTicks = referenceDeltaTicks;
        features.zSweep = sweepZ;
        setPrivateField(ctx, "features", features);
    }

    private static void setReplayValidationMode(StrategyContext ctx,
                                                EngineConfig.ReplayValidationMode replayValidationMode)
            throws Exception {
        setPrivateField(ctx, "replayValidationMode", replayValidationMode);
        getFsm(ctx).setReplayValidationMode(replayValidationMode);
    }

    private static boolean invokeIsReplayLongVacuumSupportSweep(StrategyContext ctx,
                                                                SweepClusterer.Cluster cluster,
                                                                double expectedSideEndZ,
                                                                double oppositeSideEndZ,
                                                                double dominantStrengthAtSweep,
                                                                int dominantPriceAtSweep,
                                                                boolean hasLevelAtSweep,
                                                                double absSweepZ,
                                                                double denseCompositeSupportZ) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("isReplayLongVacuumSupportSweep",
                SweepClusterer.Cluster.class,
                double.class,
                double.class,
                double.class,
                int.class,
                boolean.class,
                double.class,
                double.class);
        method.setAccessible(true);
        return (boolean) method.invoke(ctx, cluster, expectedSideEndZ, oppositeSideEndZ,
                dominantStrengthAtSweep, dominantPriceAtSweep, hasLevelAtSweep, absSweepZ,
                denseCompositeSupportZ);
    }

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size,
                                  String clientId) {
        }

        @Override
        public void cancel(String orderId) {
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }
    }
}
