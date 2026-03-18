package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.signals.SweepClusterer;
import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class SweepQualificationTest {

    // Use timestamps after the 2-second startup warmup period
    private static final long BASE_TIME_NS = 3_000_000_000L; // 3 seconds (after 2s warmup)

    @Test
    void rejectsWhenBelowMinLevelsAndZ() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 0L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 2, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 1.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(1, telemetry.rejectSweepMinLevels());
        assertEquals(1, telemetry.rejectSweepZ());
        assertEquals(cluster.zSweep, telemetry.lastRejectedSweepZ(), 1e-9);
        assertEquals(cluster.levelsCleared, telemetry.lastRejectedLevelsCleared());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_SWEEP_Z,
                telemetry.lastRejectedSweepReason());
    }

    @Test
    void strictSweepRequiresMinLevelsEvenWhenZSweepPasses() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 0L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 2, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 3.0);
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(1, telemetry.rejectSweepMinLevels());
        assertEquals(0, telemetry.rejectSweepZ());
    }

    @Test
    void negativeZSweepNeverQualifies() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 0L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 2, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, -3.0);
        cluster.zSweep = -3.0;
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepMinLevels());
        assertEquals(1, telemetry.rejectSweepZ());
    }

    @Test
    void strictSweepStillRequiresMinLevelsWhenVelocityCarriesSignal() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 0L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 2, 50, BASE_TIME_NS + 1_000L, BASE_TIME_NS + 2_000L, 1.0);
        cluster.zVel = 3.0;
        cluster.zSweep = 3.0;
        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 2_000L, BASE_TIME_NS + 2_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepZ());
        assertEquals(1, telemetry.rejectSweepMinLevels());
    }

    @Test
    void replaySparseEffectiveDurationAvoidsFalseSweepWindowReject() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 3_000_000L);
        ctx.setForceReplayMode(true);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 7_000_000L, 3.0);
        cluster.effectiveDurationNs = 2_000_001L;
        cluster.replaySparseBridgeCount = 1;
        cluster.replaySparseGapSavedNs = 4_999_999L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 7_000_000L, BASE_TIME_NS + 7_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(2_000_001L, telemetry.lastSweepEffectiveDurationNs());
        assertEquals(6_999_000L, telemetry.lastSweepRawDurationNs());
        assertEquals(1, telemetry.lastSweepReplaySparseBridgeCount());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayWindowGraceAllowsQualifiedComposedSweepBeforeRejecting() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 13_000_000L, 3.0);
        cluster.effectiveDurationNs = 10_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 13_000_000L, BASE_TIME_NS + 13_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowGraceApplied());
        assertEquals(3_000_000L, telemetry.lastSweepWindowGraceNs());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replaySoftWindowContinuationAllowsSmallOvershootBeyondGrace() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 15_000_000L, 3.0);
        cluster.effectiveDurationNs = 12_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 15_000_000L, BASE_TIME_NS + 15_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replaySparseArtifactSoftWindowContinuationRejectsWeakOvershoot() throws Exception {
        StrategyContext ctx = buildContext(1, 1.2, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 2, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 15_000_000L, 1.60);
        cluster.effectiveDurationNs = 12_000_000L;
        cluster.replaySparseBridgeCount = 1;
        cluster.replaySparseGapSavedNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 15_000_000L, BASE_TIME_NS + 15_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(1, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.rejectSweepWindowReplayLate());
        assertEquals(0, telemetry.rejectSweepWindowStrict());
    }

    @Test
    void replayComposedSingleLevelSoftWindowContinuationAllowsQualifiedOvershoot() throws Exception {
        StrategyContext ctx = buildContext(1, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 15_000_000L, 2.20);
        cluster.effectiveDurationNs = 12_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 15_000_000L, BASE_TIME_NS + 15_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsLargerOvershootWithinReplayBudget() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 17_000_000L, 3.0);
        cluster.effectiveDurationNs = 14_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 17_000_000L, BASE_TIME_NS + 17_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepStillRejectsWhenPastExpandedGraceBudget() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 23_000_000L, 3.0);
        cluster.effectiveDurationNs = 22_500_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 23_000_000L, BASE_TIME_NS + 23_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(1, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.rejectSweepWindowReplayLate());
        assertEquals(0, telemetry.rejectSweepWindowStrict());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_SWEEP_WINDOW,
                telemetry.lastRejectedSweepReason());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsDeeperOvershootWithinExpandedBudget() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 17_500_000L, 2.10);
        cluster.effectiveDurationNs = 15_500_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 17_500_000L, BASE_TIME_NS + 17_500_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsModerateOvershootWithLowerQualifiedZ() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 19_000_000L, 1.80);
        cluster.effectiveDurationNs = 16_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 19_000_000L, BASE_TIME_NS + 19_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsDeeperOvershootAtLowerReplayZFloor() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 19_500_000L, 1.65);
        cluster.effectiveDurationNs = 16_500_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 19_500_000L, BASE_TIME_NS + 19_500_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsExpandedBudgetAtLowerReplayZ() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 20_000_000L, 1.50);
        cluster.effectiveDurationNs = 17_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 20_000_000L, BASE_TIME_NS + 20_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsWiderBudgetAtLowerReplayZFloor() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 21_000_000L, 1.40);
        cluster.effectiveDurationNs = 18_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 22_000_000L, BASE_TIME_NS + 22_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsLowerReplayZAtWiderBudget() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 21_000_000L, 1.28);
        cluster.effectiveDurationNs = 18_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 22_500_000L, BASE_TIME_NS + 22_500_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsSlightlyLowerReplayZFloor() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 21_000_000L, 1.22);
        cluster.effectiveDurationNs = 18_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 22_500_000L, BASE_TIME_NS + 22_500_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayQualifiedSweepSoftContinuationAllowsExtraAdjacentComposeBudget() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 19_500_000L, 1.35);
        cluster.effectiveDurationNs = 19_500_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 19_500_000L, BASE_TIME_NS + 19_500_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.replaySweepWindowSoftContinuation());
        assertEquals(StrategyFsm.State.ARMED, getFsm(ctx).state());
    }

    @Test
    void replayLongVacuumSoftContinuationAllowsLowerReplayZFloor() throws Exception {
        StrategyContext ctx = buildContext(1, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        setReplayVacuumFeatures(ctx, -1.0, 0.92, 0.58, 0.18, 0.75, 1.10);

        SweepClusterer.Cluster cluster = cluster(100, true, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 12_000_000L, 1.10);
        cluster.effectiveDurationNs = 11_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        assertEquals(true,
                invokeQualifiesReplayLateSweepWindowContinuation(ctx, cluster,
                        11_000_000L, 10_000_000L, 1.10));
    }

    @Test
    void replayShortVacuumDoesNotUseLongVacuumSoftContinuationFloor() throws Exception {
        StrategyContext ctx = buildContext(1, 2.0, 8_000_000L);
        ctx.setForceReplayMode(true);
        setReplayValidationMode(ctx, EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION);
        setReplayVacuumFeatures(ctx, -1.0, 0.92, 0.58, 0.18, 0.75, 1.10);

        SweepClusterer.Cluster cluster = cluster(100, false, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 12_000_000L, 1.10);
        cluster.effectiveDurationNs = 11_000_000L;
        cluster.replayAdjacentComposeCount = 2;
        cluster.replayAdjacentGapNs = 6_000_000L;

        assertEquals(false,
                invokeQualifiesReplayLateSweepWindowContinuation(ctx, cluster,
                        11_000_000L, 10_000_000L, 1.10));
    }

    @Test
    void sweepWindowDoesNotMaskWeakReplaySweepRejectReason() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 3_000_000L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 1, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 7_000_000L, 1.0);

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 7_000_000L, BASE_TIME_NS + 7_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(0, telemetry.rejectSweepWindow());
        assertEquals(1, telemetry.rejectSweepMinLevels());
        assertEquals(1, telemetry.rejectSweepZ());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_SWEEP_Z,
                telemetry.lastRejectedSweepReason());
    }

    @Test
    void qualifiedSweepStillRejectsOnSweepWindow() throws Exception {
        StrategyContext ctx = buildContext(3, 2.0, 3_000_000L);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, BASE_TIME_NS);

        SweepClusterer.Cluster cluster = cluster(100, true, 3, 50,
                BASE_TIME_NS + 1_000L, BASE_TIME_NS + 7_000_000L, 3.0);

        invokeHandleSweepCluster(ctx, cluster, BASE_TIME_NS + 7_000_000L, BASE_TIME_NS + 7_000_000L);

        StrategyContext.DecisionTelemetry telemetry = ctx.decisionTelemetry();
        assertEquals(1, telemetry.rejectSweepWindow());
        assertEquals(0, telemetry.rejectSweepWindowReplayLate());
        assertEquals(1, telemetry.rejectSweepWindowStrict());
        assertEquals(0, telemetry.rejectSweepMinLevels());
        assertEquals(0, telemetry.rejectSweepZ());
        assertEquals(StrategyContext.DecisionTelemetry.Reason.REJECT_SWEEP_WINDOW,
                telemetry.lastRejectedSweepReason());
    }

    private static StrategyContext buildContext(int minLevels, double zSweepMin, long sweepWindowNs) {
        EngineConfig base = EngineConfig.defaults();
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
                sweepWindowNs,
                minLevels,
                base.sweepMaxVolume,
                base.sweepIcebergMaxDistTicks,
                base.sweepGapNs,
                base.distributionWindowNs,
                base.absorptionTriggerVolume,
                base.reloadClusterWindowNs,
                0.0,
                0L,
                base.absDecayHalfLifeNs,
                zSweepMin,
                base.modelWarmupSamples);
        // Use a fixed clock starting at 0 so test timestamps are coherent with creationTimeNs
        return new StrategyContext("TEST", 1.0, new NoopGateway(), () -> 0L, config, null);
    }

    private static SweepClusterer.Cluster cluster(int price, boolean sellAggressor, int levels, int totalVolume,
                                                  long startNs, long endNs, double zVol) {
        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = sellAggressor;
        cluster.startPrice = price;
        cluster.endPrice = price;
        cluster.minPrice = price;
        cluster.maxPrice = price;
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

    private static boolean invokeQualifiesReplayLateSweepWindowContinuation(StrategyContext ctx,
                                                                            SweepClusterer.Cluster cluster,
                                                                            long effectiveSweepDurationNs,
                                                                            long effectiveSweepWindowNs,
                                                                            double sweepZ) throws Exception {
        Method method = StrategyContext.class.getDeclaredMethod("qualifiesReplayLateSweepWindowContinuation",
                SweepClusterer.Cluster.class, long.class, long.class, double.class);
        method.setAccessible(true);
        return (boolean) method.invoke(ctx, cluster, effectiveSweepDurationNs, effectiveSweepWindowNs, sweepZ);
    }

    private static void setReplayValidationMode(StrategyContext ctx, EngineConfig.ReplayValidationMode mode)
            throws Exception {
        Field field = StrategyContext.class.getDeclaredField("replayValidationMode");
        field.setAccessible(true);
        field.set(ctx, mode);
        getFsm(ctx).setReplayValidationMode(mode);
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
    }

    private static StrategyFsm getFsm(StrategyContext ctx) throws Exception {
        var field = StrategyContext.class.getDeclaredField("fsm");
        field.setAccessible(true);
        return (StrategyFsm) field.get(ctx);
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
        Field field = StrategyContext.class.getDeclaredField("features");
        field.setAccessible(true);
        field.set(ctx, features);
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
