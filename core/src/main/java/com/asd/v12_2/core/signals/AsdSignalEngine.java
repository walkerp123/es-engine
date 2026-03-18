package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.events.DetectorSignalEvent;
import com.asd.v12_2.core.events.InternalEventSink;
import com.asd.v12_2.core.stats.FeatureSet;
import com.asd.v12_2.core.stats.ZScore;
import com.asd.v12_2.core.strategy.StrategyContext;

/**
 * Wires together signal detectors and produces selection features.
 * Stateless consumers can pull {@link #features()} after feeding events.
 */
public final class AsdSignalEngine {

    private static final boolean DEBUG = false;
    private static final double OFI_ALPHA = 0.05;
    private static final double VOL_ALPHA = 0.05;
    private static final double CLUSTER_TOUCH_EPS = 1e-6;
    // Sweep-end gating should prefer the qualified expected-side touch when the opposite side is only
    // modestly stronger at the same price or when the live dominant is on the correct side but at a
    // remote price. Replay evidence showed a remaining local-touch wrong_side bucket even after the
    // earlier narrow tie policy, so the same-price tolerance needs to be slightly wider than before
    // without turning clearly stronger opposite-side absorption into a pass.
    private static final double CLUSTER_TOUCH_TIE_EPS = 0.55;
    private static final double SNAPSHOT_SOFT_ABSORPTION_RATIO = 0.60;
    private static final double SNAPSHOT_STRONG_SWEEP_Z = 2.5;
    private static final int REPLAY_ADJACENT_COMPOSE_MAX_PRICE_STEP_TICKS = 2;
    private final IcebergDetector iceberg = new IcebergDetector();
    private final IcebergDetector.MutableReloadSignal reloadSignal = new IcebergDetector.MutableReloadSignal();
    private final DepthTradeAbsorption depthTradeAbsorption = new DepthTradeAbsorption();
    private final SweepClusterer sweepClusterer = new SweepClusterer();
    private final DistributionClassifier distribution = new DistributionClassifier();
    private final Phase7DistributionClassifier phase7Distribution = new Phase7DistributionClassifier();
    private final FeatureSet features = new FeatureSet();
    private final DistributionSnapshot distributionSnapshot = new DistributionSnapshot();
    private final ZScore ofiStats = new ZScore(OFI_ALPHA);
    private final ZScore volStats = new ZScore(VOL_ALPHA);
    private final AbsorptionTracker absorption = new AbsorptionTracker();
    private final OrderBookMboWindow book;
    private StrategyContext.DecisionTelemetry telemetry;
    private InternalEventSink internalEventSink = InternalEventSink.NOOP;
    private int activeWindowTicks;
    private com.asd.v12_2.core.EngineConfig.AbsorptionMode absorptionMode =
            com.asd.v12_2.core.EngineConfig.DEFAULT_ABSORPTION_MODE;
    private com.asd.v12_2.core.EngineConfig.AbsorptionMode effectiveAbsorptionMode =
            com.asd.v12_2.core.EngineConfig.DEFAULT_ABSORPTION_MODE;
    private long absAutoStartNs;
    private boolean absAutoResolved;
    private long lastLowAbsReloadLogNs;
    private static final long LOW_ABS_RELOAD_LOG_INTERVAL_NS = 60_000_000_000L;

    private SweepClusterer.Cluster lastFinishedCluster;
    private SweepIntoSnapshot lastSweepIntoSnapshot;
    private double lastOfiZ;
    private double lastVolZ;
    private int lastTradePrice = Integer.MIN_VALUE;
    private int lastEmittedAbsorptionPrice = Integer.MIN_VALUE;
    private byte lastEmittedAbsorptionSide = Layouts.SIDE_UNKNOWN;
    private double lastEmittedAbsorptionStrength = Double.NaN;
    private boolean lastEmittedAbsorptionActive;
    private boolean replayAdjacentSweepCompositionEnabled;
    private long replayAdjacentSweepCompositionGapNs;
    private int replayAdjacentSweepCompositionTargetLevels;
    private double replayAdjacentSweepCompositionMinZ;
    private long sweepGapNs = SweepClusterer.DEFAULT_GAP_NS;
    private boolean replayPendingAdjacentClusterActive;
    private final SweepClusterer.Cluster replayPendingAdjacentCluster = new SweepClusterer.Cluster();

    public AsdSignalEngine(OrderBookMboWindow book) {
        this.book = book;
    }

    public void setDecisionTelemetry(StrategyContext.DecisionTelemetry telemetry) {
        this.telemetry = telemetry;
        iceberg.setDecisionTelemetry(telemetry);
        sweepClusterer.setDecisionTelemetry(telemetry);
        absorption.setDecisionTelemetry(telemetry);
    }

    public void setInternalEventSink(InternalEventSink internalEventSink) {
        this.internalEventSink = internalEventSink != null ? internalEventSink : InternalEventSink.NOOP;
    }

    public void setSweepGapNs(long gapNs) {
        this.sweepGapNs = gapNs > 0L ? gapNs : SweepClusterer.DEFAULT_GAP_NS;
        sweepClusterer.setGapNs(this.sweepGapNs);
    }

    public void configureReplaySparseSweepContinuation(boolean enabled, long continuationGapNs) {
        sweepClusterer.configureReplaySparseContinuation(enabled, continuationGapNs);
    }

    public void configureReplayAdjacentSweepComposition(boolean enabled, long compositionGapNs,
                                                        int targetLevels, double minSweepZ) {
        this.replayAdjacentSweepCompositionEnabled = enabled && targetLevels > 1 && minSweepZ > 0.0;
        this.replayAdjacentSweepCompositionGapNs = compositionGapNs > 0L ? compositionGapNs : 0L;
        this.replayAdjacentSweepCompositionTargetLevels = Math.max(0, targetLevels);
        this.replayAdjacentSweepCompositionMinZ = minSweepZ;
        clearReplayPendingAdjacentCluster();
    }

    public void configureReplaySparseDistributionReference(boolean enabled, int maxBookOrders,
                                                           int wideSpreadTicks) {
        distribution.configureReplaySparseReference(enabled, maxBookOrders, wideSpreadTicks);
        phase7Distribution.configureReplaySparseReference(enabled, maxBookOrders, wideSpreadTicks);
    }

    public void setDistributionWindowNs(long windowNs) {
        distribution.setWindowNs(windowNs);
        phase7Distribution.setWindowNs(windowNs);
    }

    public void setDistributionThresholds(double refillHigh, double refillLow, double confMin) {
        distribution.setThresholds(refillHigh, refillLow, confMin);
        phase7Distribution.setThresholds(refillHigh, refillLow, confMin);
    }

    /** Phase 7 classifier: 0–5ms post-sweep window, depth refill ratio + OFI impulse → FADE/VACUUM. */
    public Phase7DistributionClassifier getPhase7DistributionClassifier() {
        return phase7Distribution;
    }


    public void setAbsorptionThresholds(double zAbsMin, long minPersistNs, long halfLifeNs) {
        absorption.setThresholds(zAbsMin, minPersistNs, halfLifeNs);
        iceberg.setAbsDecayHalfLifeNs(halfLifeNs);
        depthTradeAbsorption.setDecayHalfLifeNs(halfLifeNs);
    }

    public void setAbsorptionClearAfterLowCount(int clearAfterLowCount) {
        absorption.setClearAfterLowCount(clearAfterLowCount);
    }

    /**
     * Set the "Zombie Mode" decay hold time - how long absorption stays promoted after z drops below exit threshold.
     * This is separate from minPersistNs which controls entry promotion timing.
     */
    public void setAbsorptionDecayHoldNs(long decayHoldNs) {
        absorption.setDecayHoldNs(decayHoldNs);
    }

    public void setAbsorptionMode(com.asd.v12_2.core.EngineConfig.AbsorptionMode mode, long depthTradeWindowNs) {
        this.absorptionMode = mode != null ? mode : com.asd.v12_2.core.EngineConfig.DEFAULT_ABSORPTION_MODE;
        this.effectiveAbsorptionMode = this.absorptionMode;
        this.absAutoStartNs = 0L;
        this.absAutoResolved = false;
        depthTradeAbsorption.setWindowNs(depthTradeWindowNs);
    }

    public void setIcebergReloadMode(com.asd.v12_2.core.EngineConfig.IcebergReloadMode mode, long recoveryNs) {
        iceberg.setReloadMode(mode);
        iceberg.setCancelAddRecoveryNs(recoveryNs);
    }

    public void setIcebergReloadLogger(java.util.function.Consumer<String> logger) {
        iceberg.setLogger(logger);
    }

    public void setIcebergReloadDebugSamples(int samples) {
        iceberg.setDebugCandidateReloadSamples(samples);
    }

    public void setActiveWindowTicks(int activeWindowTicks) {
        this.activeWindowTicks = Math.max(0, activeWindowTicks);
    }

    public String getDepthTradeDebugStats() {
        return depthTradeAbsorption.getDebugStats();
    }

    public FeatureSet features() {
        return features;
    }

    public double lastOfiZ() {
        return lastOfiZ;
    }

    public double lastVolZ() {
        return lastVolZ;
    }

    public double absorptionStrength() {
        return absorption.strength();
    }

    /** Current raw dominant strength before sticky gate normalization. */
    public double absorptionCurrentStrength() {
        return absorption.currentStrength();
    }

    public int absorptionPrice() {
        return absorption.dominantPrice();
    }

    /** Whether the absorption tracker currently has a promoted level (for BLOCKED_NO_ABSORPTION diagnostics). */
    public boolean absorptionHasLevel() {
        return absorption.hasLevel();
    }

    /** Last update time (nanos) of dominant absorption level; 0 if none. For dominantAgeMs diagnostic. */
    public long absorptionDominantLastNs() {
        return absorption.dominantLastNs();
    }

    /** Peak Z_abs at current dominant since promotion; for absorption gate debug. */
    public double absorptionDominantPeakStrength() {
        return absorption.dominantPeakStrength();
    }

    public byte absorptionSide() {
        return absorption.dominantSide();
    }

    public com.asd.v12_2.core.EngineConfig.AbsorptionMode effectiveAbsorptionMode() {
        return effectiveAbsorptionMode;
    }

    public boolean isSweepInto(SweepClusterer.Cluster cluster, int impactProximityTicks) {
        SweepIntoSnapshot snapshot = snapshotFor(cluster);
        if (snapshot != null) {
            return absorption.isSweepInto(cluster, impactProximityTicks,
                    snapshot.dominantSide, snapshot.dominantPrice, snapshot.dominantLastNs);
        }
        return absorption.isSweepInto(cluster, impactProximityTicks);
    }

    public SweepIntoSnapshotView sweepIntoSnapshot(SweepClusterer.Cluster cluster) {
        SweepIntoSnapshot snapshot = snapshotFor(cluster);
        if (snapshot == null) {
            return null;
        }
        return new SweepIntoSnapshotView(snapshot.dominantSide, snapshot.dominantPrice, snapshot.dominantLastNs,
                snapshot.dominantStrength, snapshot.expectedSide, snapshot.oppositeSide,
                snapshot.expectedSideEndZ, snapshot.oppositeSideEndZ);
    }

    public void overlayFrozenDistribution(FeatureSet dest) {
        if (dest == null) {
            return;
        }
        distributionSnapshot.overlay(dest);
    }

    public DistributionSnapshotView distributionSnapshot() {
        if (!distributionSnapshot.valid) {
            return null;
        }
        return new DistributionSnapshotView(distributionSnapshot.playbook,
                distributionSnapshot.playbookConfidence,
                distributionSnapshot.completed,
                distributionSnapshot.noneReason,
                distributionSnapshot.referenceDeltaTicks,
                distributionSnapshot.followThroughTicks,
                distributionSnapshot.maxAdverseExcursionTicks,
                distributionSnapshot.retraceRatio,
                distributionSnapshot.continuationScore,
                distributionSnapshot.reversalScore);
    }

    public double absorptionStrengthAt(int priceTick, byte side, long nowNs) {
        if (priceTick == Integer.MIN_VALUE || (side != Layouts.SIDE_BID && side != Layouts.SIDE_ASK)) {
            return 0.0;
        }
        long refNow = nowNs > 0L ? nowNs : 0L;
        com.asd.v12_2.core.EngineConfig.AbsorptionMode mode = resolveAbsorptionMode(refNow);
        if (mode == com.asd.v12_2.core.EngineConfig.AbsorptionMode.DEPTH_TRADE) {
            return depthTradeAbsorption.zAbsAt(priceTick, side, refNow);
        }
        return iceberg.zAbsAt(priceTick, side, refNow);
    }

    /** For BLOCKED_SWEEP_NOT_INTO_ABS: wrong_side | not_in_range | stale. */
    public String getLastSweepIntoFailReason() {
        return absorption.getLastSweepIntoFailReason();
    }

    // Debug getters for absorption z-score flow diagnostics
    public double debugAbsLastNextZAbs() {
        return absorption.debugLastNextZAbs();
    }
    public int debugAbsUpdateCalls() {
        return absorption.debugUpdateFromDetectorCalls();
    }
    public int debugAbsZUpdatedCount() {
        return absorption.debugZAbsUpdatedCount();
    }

    public void beginDistribution(SweepClusterer.Cluster cluster, byte absorptionSide, int absorptionTick) {
        distributionSnapshot.beginWindow();
        SweepIntoSnapshot snapshot = snapshotFor(cluster);
        if (snapshot != null && snapshot.dominantSide != Layouts.SIDE_UNKNOWN
                && snapshot.dominantPrice != Integer.MIN_VALUE) {
            absorptionSide = snapshot.dominantSide;
            absorptionTick = snapshot.dominantPrice;
        }
        int bestBid = book.bestBid();
        int bestAsk = book.bestAsk();
        int depthAbs = 0;
        if (absorptionSide == Layouts.SIDE_BID) {
            depthAbs = book.depthAt(true, absorptionTick);
        } else if (absorptionSide == Layouts.SIDE_ASK) {
            depthAbs = book.depthAt(false, absorptionTick);
        }
        int bidDepth = bestBid != Integer.MIN_VALUE ? book.depthAt(true, bestBid) : 0;
        int askDepth = bestAsk != Integer.MAX_VALUE ? book.depthAt(false, bestAsk) : 0;
        int bookOrders = book.size();
        distribution.begin(cluster, absorptionSide, absorptionTick, bestBid, bestAsk, depthAbs, bidDepth, askDepth,
                bookOrders);
        phase7Distribution.begin(cluster, absorptionSide, absorptionTick, bestBid, bestAsk, depthAbs, bidDepth,
                askDepth, bookOrders);
        if (telemetry != null
                && (distribution.isReplaySparseReferenceActive()
                || phase7Distribution.isReplaySparseReferenceActive())) {
            telemetry.onReplaySparseDistributionReferenceWindow();
        }
    }

    public void onMboAdd(long orderKey, int fp, byte side, int priceTick, int size, long localTs) {
        iceberg.onAdd(orderKey, fp, side, priceTick, size);
        recordDepthChange(side == Layouts.SIDE_BID ? size : 0, side == Layouts.SIDE_ASK ? size : 0);
        sampleDistribution(localTs);
    }

    public void onMboReplace(long orderKey, int fp, byte side, int priceTick, int newSize, long localTs) {
        iceberg.onReplace(orderKey, fp, side, priceTick, newSize, localTs, reloadSignal);
        if (reloadSignal.detected) {
            maybeLogReloadBelowAbs(reloadSignal, localTs);
        }
        sampleDistribution(localTs);
    }

    public void onMboCancel(long orderKey, int fp, long localTs) {
        iceberg.onCancel(orderKey, fp);
        sampleDistribution(localTs);
    }

    public SweepClusterer.Cluster onTrade(int priceTick, int size, boolean isBidAggressor, long localTs) {
        SweepClusterer.Cluster rawCluster = sweepClusterer.onTrade(priceTick, size, !isBidAggressor, localTs);
        SweepClusterer.Cluster cluster = processFinishedSweepCluster(rawCluster);
        if (cluster != null) {
            long clusterEvalNs = cluster.endNs > 0L ? cluster.endNs : localTs;
            byte sweepSide = cluster.sellAggressor ? Layouts.SIDE_BID : Layouts.SIDE_ASK;
            internalEventSink.onDetectorSignal(DetectorSignalEvent.Kind.SWEEP, clusterEvalNs, sweepSide,
                    cluster.endPrice, cluster.zSweep, cluster.zVel, cluster.levelsCleared, true);

            // Evaluate the finished cluster against detector state as it existed at cluster end.
            // Do not contaminate the prior cluster with the first trade of the next cluster.
            int mid = currentMid();
            com.asd.v12_2.core.EngineConfig.AbsorptionMode mode = resolveAbsorptionMode(clusterEvalNs);
            if (mode == com.asd.v12_2.core.EngineConfig.AbsorptionMode.DEPTH_TRADE) {
                absorption.updateFromDepthTradeCluster(depthTradeAbsorption, clusterEvalNs, mid, activeWindowTicks,
                        sweepSide);
            } else {
                absorption.updateFromIcebergCluster(iceberg, clusterEvalNs, mid, activeWindowTicks, sweepSide);
            }
            reconcileClusterEndTouch(cluster, clusterEvalNs, mode, sweepSide);
            captureSweepIntoSnapshot(cluster, clusterEvalNs, mode, sweepSide);
            emitAbsorptionSignalIfChanged(clusterEvalNs);
        }

        recordDepthChange(isBidAggressor ? 0 : -size, isBidAggressor ? -size : 0);
        updateVolatility(priceTick);
        boolean depthTradeActive = isDepthTradeActive();
        if (iceberg.isCancelAddEnabled() || depthTradeActive) {
            byte restingSide = isBidAggressor ? Layouts.SIDE_ASK : Layouts.SIDE_BID;
            int depthAtPrice = book.depthAt(restingSide == Layouts.SIDE_BID, priceTick);
            if (iceberg.isCancelAddEnabled()) {
                iceberg.onAggressiveTrade(priceTick, restingSide, size, depthAtPrice, localTs, reloadSignal);
                if (reloadSignal.detected) {
                    maybeLogReloadBelowAbs(reloadSignal, localTs);
                }
            }
            if (depthTradeActive) {
                int mid = currentMid();
                depthTradeAbsorption.onAggressiveTrade(priceTick, restingSide, size, depthAtPrice, localTs,
                        mid, activeWindowTicks);
            }
        }
        distribution.onTrade(isBidAggressor, size);
        phase7Distribution.onTrade(isBidAggressor, size);
        sampleDistribution(localTs);
        
        return cluster;
    }

    private SweepClusterer.Cluster processFinishedSweepCluster(SweepClusterer.Cluster cluster) {
        if (cluster == null) {
            return null;
        }
        if (!replayAdjacentSweepCompositionEnabled) {
            return cluster;
        }
        if (replayPendingAdjacentClusterActive) {
            if (shouldComposeReplayAdjacentSweep(replayPendingAdjacentCluster, cluster)) {
                mergeReplayAdjacentPendingCluster(cluster);
                if (shouldEmitReplayAdjacentPendingCluster(replayPendingAdjacentCluster)) {
                    SweepClusterer.Cluster emitted = new SweepClusterer.Cluster();
                    copyCluster(replayPendingAdjacentCluster, emitted);
                    if (telemetry != null && emitted.replayAdjacentComposeCount > 0) {
                        telemetry.onReplayAdjacentSweepComposeClusterEmitted();
                    }
                    clearReplayPendingAdjacentCluster();
                    return emitted;
                }
                return null;
            }
            clearReplayPendingAdjacentCluster();
        }
        if (shouldHoldForReplayAdjacentComposition(cluster)) {
            copyCluster(cluster, replayPendingAdjacentCluster);
            replayPendingAdjacentClusterActive = true;
            return null;
        }
        return cluster;
    }

    private boolean shouldHoldForReplayAdjacentComposition(SweepClusterer.Cluster cluster) {
        if (!replayAdjacentSweepCompositionEnabled || cluster == null) {
            return false;
        }
        if (cluster.levelsCleared <= 0 || cluster.levelsCleared >= replayAdjacentSweepCompositionTargetLevels) {
            return false;
        }
        return cluster.zSweep < replayAdjacentSweepCompositionMinZ;
    }

    private boolean shouldEmitReplayAdjacentPendingCluster(SweepClusterer.Cluster cluster) {
        if (cluster == null) {
            return false;
        }
        return cluster.levelsCleared >= replayAdjacentSweepCompositionTargetLevels
                || cluster.zSweep >= replayAdjacentSweepCompositionMinZ;
    }

    private boolean shouldComposeReplayAdjacentSweep(SweepClusterer.Cluster pending, SweepClusterer.Cluster next) {
        if (!replayAdjacentSweepCompositionEnabled || pending == null || next == null) {
            return false;
        }
        if (pending.sellAggressor != next.sellAggressor) {
            return false;
        }
        long interClusterGapNs = next.startNs - pending.endNs;
        if (interClusterGapNs < 0L || interClusterGapNs > replayAdjacentSweepCompositionGapNs) {
            return false;
        }
        int continuationTicks = pending.sellAggressor
                ? pending.minPrice - next.maxPrice
                : next.minPrice - pending.maxPrice;
        return continuationTicks >= 0 && continuationTicks <= REPLAY_ADJACENT_COMPOSE_MAX_PRICE_STEP_TICKS;
    }

    private void mergeReplayAdjacentPendingCluster(SweepClusterer.Cluster next) {
        long interClusterGapNs = Math.max(0L, next.startNs - replayPendingAdjacentCluster.endNs);
        long effectiveGapNs = replayAdjacentComposeEffectiveGapNs(interClusterGapNs);
        long savedGapNs = Math.max(0L, interClusterGapNs - effectiveGapNs);
        int previousLevels = replayPendingAdjacentCluster.levelsCleared;
        long pendingDurationNs = replayPendingAdjacentCluster.effectiveDurationNs > 0L
                ? replayPendingAdjacentCluster.effectiveDurationNs
                : Math.max(1L, replayPendingAdjacentCluster.endNs - replayPendingAdjacentCluster.startNs);
        long nextDurationNs = next.effectiveDurationNs > 0L
                ? next.effectiveDurationNs
                : Math.max(1L, next.endNs - next.startNs);
        replayPendingAdjacentCluster.endPrice = next.endPrice;
        replayPendingAdjacentCluster.minPrice = Math.min(replayPendingAdjacentCluster.minPrice, next.minPrice);
        replayPendingAdjacentCluster.maxPrice = Math.max(replayPendingAdjacentCluster.maxPrice, next.maxPrice);
        replayPendingAdjacentCluster.totalVolume += next.totalVolume;
        replayPendingAdjacentCluster.tradeCount += next.tradeCount;
        replayPendingAdjacentCluster.endNs = Math.max(replayPendingAdjacentCluster.endNs, next.endNs);
        replayPendingAdjacentCluster.effectiveDurationNs = pendingDurationNs + nextDurationNs + effectiveGapNs;
        replayPendingAdjacentCluster.replaySparseBridgeCount += next.replaySparseBridgeCount;
        replayPendingAdjacentCluster.replaySparseGapSavedNs += next.replaySparseGapSavedNs;
        replayPendingAdjacentCluster.replayAdjacentComposeCount += 1 + next.replayAdjacentComposeCount;
        replayPendingAdjacentCluster.replayAdjacentGapNs += savedGapNs + next.replayAdjacentGapNs;
        replayPendingAdjacentCluster.levelsCleared = Math.max(replayPendingAdjacentCluster.levelsCleared,
                (replayPendingAdjacentCluster.maxPrice - replayPendingAdjacentCluster.minPrice) + 1);
        int levelsAdded = Math.max(0, replayPendingAdjacentCluster.levelsCleared - previousLevels);
        replayPendingAdjacentCluster.replayAdjacentLevelsAdded += levelsAdded + next.replayAdjacentLevelsAdded;
        replayPendingAdjacentCluster.zVel = maxAbsSigned(replayPendingAdjacentCluster.zVel, next.zVel);
        replayPendingAdjacentCluster.zVol = maxAbsSigned(replayPendingAdjacentCluster.zVol, next.zVol);
        replayPendingAdjacentCluster.zSweep = Math.max(replayPendingAdjacentCluster.zSweep, next.zSweep);
        replayPendingAdjacentCluster.velocity = replayPendingAdjacentCluster.effectiveDurationNs > 0L
                ? (replayPendingAdjacentCluster.levelsCleared * 1_000_000_000.0)
                / replayPendingAdjacentCluster.effectiveDurationNs
                : Math.max(replayPendingAdjacentCluster.velocity, next.velocity);
        if (telemetry != null) {
            telemetry.onReplayAdjacentSweepCompose(levelsAdded, savedGapNs);
        }
    }

    private long replayAdjacentComposeEffectiveGapNs(long interClusterGapNs) {
        if (interClusterGapNs <= 0L) {
            return 1L;
        }
        long cappedGapNs = sweepGapNs > 0L ? sweepGapNs : SweepClusterer.DEFAULT_GAP_NS;
        return Math.max(1L, Math.min(interClusterGapNs, cappedGapNs));
    }

    private static double maxAbsSigned(double left, double right) {
        return Math.abs(right) > Math.abs(left) ? right : left;
    }

    private void clearReplayPendingAdjacentCluster() {
        replayPendingAdjacentClusterActive = false;
        replayPendingAdjacentCluster.reset();
    }

    private static void copyCluster(SweepClusterer.Cluster src, SweepClusterer.Cluster dst) {
        dst.active = src.active;
        dst.sellAggressor = src.sellAggressor;
        dst.startPrice = src.startPrice;
        dst.endPrice = src.endPrice;
        dst.minPrice = src.minPrice;
        dst.maxPrice = src.maxPrice;
        dst.totalVolume = src.totalVolume;
        dst.levelsCleared = src.levelsCleared;
        dst.tradeCount = src.tradeCount;
        dst.replaySparseBridgeCount = src.replaySparseBridgeCount;
        dst.replayAdjacentComposeCount = src.replayAdjacentComposeCount;
        dst.replayAdjacentLevelsAdded = src.replayAdjacentLevelsAdded;
        dst.startNs = src.startNs;
        dst.endNs = src.endNs;
        dst.effectiveDurationNs = src.effectiveDurationNs;
        dst.replaySparseGapSavedNs = src.replaySparseGapSavedNs;
        dst.replayAdjacentGapNs = src.replayAdjacentGapNs;
        dst.velocity = src.velocity;
        dst.zVel = src.zVel;
        dst.zVol = src.zVol;
        dst.zSweep = src.zSweep;
    }

    private void captureSweepIntoSnapshot(SweepClusterer.Cluster cluster, long nowNs,
                                          com.asd.v12_2.core.EngineConfig.AbsorptionMode mode,
                                          byte expectedSide) {
        if (cluster == null) {
            lastSweepIntoSnapshot = null;
            lastFinishedCluster = null;
            return;
        }
        byte oppositeSide = expectedSide == Layouts.SIDE_BID ? Layouts.SIDE_ASK : Layouts.SIDE_BID;
        double expectedEndZ = absorptionStrengthAtForMode(cluster.endPrice, expectedSide, nowNs, mode);
        double oppositeEndZ = absorptionStrengthAtForMode(cluster.endPrice, oppositeSide, nowNs, mode);
        byte gateSide = absorption.dominantSide();
        int gatePrice = absorption.dominantPrice();
        long gateLastNs = absorption.dominantLastNs();
        double gateStrength = absorption.currentStrength();
        if (expectedSide != Layouts.SIDE_UNKNOWN
                && qualifiesExpectedEndTouchForSnapshot(cluster, expectedEndZ)
                && (gateSide == expectedSide || expectedEndZ + CLUSTER_TOUCH_TIE_EPS >= oppositeEndZ)) {
            gateSide = expectedSide;
            gatePrice = cluster.endPrice;
            gateLastNs = nowNs;
            gateStrength = expectedEndZ;
        } else if (gatePrice == cluster.endPrice) {
            if (gateSide == expectedSide) {
                gateStrength = expectedEndZ;
            } else if (gateSide == oppositeSide) {
                gateStrength = oppositeEndZ;
            }
        }
        lastFinishedCluster = cluster;
        lastSweepIntoSnapshot = new SweepIntoSnapshot(cluster, gateSide, gatePrice,
                gateLastNs, gateStrength, expectedSide, oppositeSide, expectedEndZ, oppositeEndZ);
    }

    private boolean qualifiesExpectedEndTouchForSnapshot(SweepClusterer.Cluster cluster, double expectedEndZ) {
        double zAbsMin = absorption.zAbsMin();
        if (expectedEndZ >= zAbsMin) {
            return true;
        }
        if (cluster == null) {
            return false;
        }
        double softAbsMin = zAbsMin * SNAPSHOT_SOFT_ABSORPTION_RATIO;
        return expectedEndZ >= softAbsMin && Math.abs(cluster.zSweep) >= SNAPSHOT_STRONG_SWEEP_Z;
    }

    private void reconcileClusterEndTouch(SweepClusterer.Cluster cluster, long nowNs,
                                          com.asd.v12_2.core.EngineConfig.AbsorptionMode mode,
                                          byte expectedSide) {
        if (cluster == null || nowNs <= 0L) {
            return;
        }
        if (mode != com.asd.v12_2.core.EngineConfig.AbsorptionMode.DEPTH_TRADE) {
            return;
        }
        if (expectedSide != Layouts.SIDE_BID && expectedSide != Layouts.SIDE_ASK) {
            return;
        }
        int endPrice = cluster.endPrice;
        if (endPrice == Integer.MIN_VALUE) {
            return;
        }
        byte oppositeSide = expectedSide == Layouts.SIDE_BID ? Layouts.SIDE_ASK : Layouts.SIDE_BID;
        double expectedEndZ = depthTradeAbsorption.zAbsAt(endPrice, expectedSide, nowNs);
        double oppositeEndZ = depthTradeAbsorption.zAbsAt(endPrice, oppositeSide, nowNs);
        if (expectedEndZ < absorption.zAbsMin()) {
            return;
        }
        if (expectedEndZ + CLUSTER_TOUCH_TIE_EPS < oppositeEndZ) {
            return;
        }
        boolean alreadyPreferredTouch = absorption.dominantSide() == expectedSide
                && absorption.dominantPrice() == endPrice
                && absorption.currentStrength() + CLUSTER_TOUCH_EPS >= expectedEndZ;
        if (alreadyPreferredTouch) {
            return;
        }
        absorption.promoteClusterTouch(endPrice, expectedSide, expectedEndZ, nowNs);
    }

    private double absorptionStrengthAtForMode(int priceTick, byte side, long nowNs,
                                               com.asd.v12_2.core.EngineConfig.AbsorptionMode mode) {
        if (priceTick == Integer.MIN_VALUE || (side != Layouts.SIDE_BID && side != Layouts.SIDE_ASK)) {
            return 0.0;
        }
        if (mode == com.asd.v12_2.core.EngineConfig.AbsorptionMode.DEPTH_TRADE) {
            return depthTradeAbsorption.zAbsAt(priceTick, side, nowNs);
        }
        return iceberg.zAbsAt(priceTick, side, nowNs);
    }

    private SweepIntoSnapshot snapshotFor(SweepClusterer.Cluster cluster) {
        SweepIntoSnapshot snapshot = lastSweepIntoSnapshot;
        if (snapshot == null || snapshot.cluster != cluster) {
            return null;
        }
        return snapshot;
    }

    private long lastModeLogNs = 0L;
    private static final long MODE_LOG_INTERVAL_NS = 5_000_000_000L; // Log every 5 seconds

    public void onInterval(long localTs) {
        iceberg.onInterval(localTs);
        int mid = currentMid();
        if (isDepthTradeActive()) {
            depthTradeAbsorption.onInterval(localTs, book);
        }
        com.asd.v12_2.core.EngineConfig.AbsorptionMode mode = resolveAbsorptionMode(localTs);
        // Diagnostic logging for mode resolution
        if (DEBUG && localTs - lastModeLogNs > MODE_LOG_INTERVAL_NS) {
            lastModeLogNs = localTs;
            System.out.println(String.format("[ASD][ABS_MODE] mode=%s absAutoResolved=%s effectiveMode=%s mid=%d windowTicks=%d reloadDetected=%d hasLevel=%b",
                    absorptionMode, absAutoResolved, effectiveAbsorptionMode, mid, activeWindowTicks,
                    telemetry != null ? telemetry.icebergReloadDetected() : -1, absorption.hasLevel()));
        }
        if (mode == com.asd.v12_2.core.EngineConfig.AbsorptionMode.DEPTH_TRADE) {
            absorption.updateFromDepthTrade(depthTradeAbsorption, localTs, mid, activeWindowTicks);
        } else {
            // AUTO must follow the resolved runtime mode here; otherwise replay rebuilds can preserve an
            // ICEBERG_RELOAD dominant while interval updates immediately overwrite its current strength with
            // empty depth-trade state.
            absorption.updateFromIceberg(iceberg, localTs, mid, activeWindowTicks);
        }
        emitAbsorptionSignalIfChanged(localTs);
        sampleDistribution(localTs);
    }

    public void reset() {
        iceberg.reset();
        depthTradeAbsorption.reset();
        sweepClusterer.reset();
        distribution.reset();
        absorption.reset();
        distributionSnapshot.reset();
        ofiStats.reset();
        volStats.reset();
        lastFinishedCluster = null;
        lastOfiZ = 0.0;
        lastVolZ = 0.0;
        lastTradePrice = Integer.MIN_VALUE;
        lastLowAbsReloadLogNs = 0L;
        absAutoStartNs = 0L;
        absAutoResolved = false;
        effectiveAbsorptionMode = absorptionMode;
        lastSweepIntoSnapshot = null;
        lastEmittedAbsorptionPrice = Integer.MIN_VALUE;
        lastEmittedAbsorptionSide = Layouts.SIDE_UNKNOWN;
        lastEmittedAbsorptionStrength = Double.NaN;
        lastEmittedAbsorptionActive = false;
        clearReplayPendingAdjacentCluster();
    }

    /**
     * Replay rebuild reset: clear short-lived sweep/distribution state plus per-order detector tracking,
     * but preserve price-level absorption intensity, dominant absorption, and AUTO mode resolution so
     * replay RESYNC/BOOTSTRAP does not restart absorption from zero on every churn event.
     */
    public void resetForReplayRebuild() {
        iceberg.resetForReplayRebuild();
        depthTradeAbsorption.resetForReplayRebuild();
        sweepClusterer.reset();
        distribution.reset();
        phase7Distribution.reset();
        absorption.reset();
        features.reset();
        distributionSnapshot.reset();
        lastFinishedCluster = null;
        lastSweepIntoSnapshot = null;
        lastOfiZ = 0.0;
        lastVolZ = 0.0;
        lastTradePrice = Integer.MIN_VALUE;
        lastLowAbsReloadLogNs = 0L;
        clearReplayPendingAdjacentCluster();
    }

    private boolean isDepthTradeActive() {
        return absorptionMode == com.asd.v12_2.core.EngineConfig.AbsorptionMode.DEPTH_TRADE
                || absorptionMode == com.asd.v12_2.core.EngineConfig.AbsorptionMode.AUTO;
    }

    private static final long ABS_AUTO_WARMUP_NS = 2_000_000_000L;

    private com.asd.v12_2.core.EngineConfig.AbsorptionMode resolveAbsorptionMode(long nowNs) {
        if (absorptionMode != com.asd.v12_2.core.EngineConfig.AbsorptionMode.AUTO) {
            return absorptionMode;
        }
        if (absAutoResolved) {
            return effectiveAbsorptionMode;
        }
        long now = nowNs;
        if (now <= 0L) {
            return effectiveAbsorptionMode;
        }
        if (absAutoStartNs == 0L) {
            absAutoStartNs = now;
            return com.asd.v12_2.core.EngineConfig.AbsorptionMode.ICEBERG_RELOAD;
        }
        if (now - absAutoStartNs < ABS_AUTO_WARMUP_NS) {
            return com.asd.v12_2.core.EngineConfig.AbsorptionMode.ICEBERG_RELOAD;
        }
        long reloads = telemetry != null ? telemetry.icebergReloadDetected() : 0L;
        effectiveAbsorptionMode = reloads > 0
                ? com.asd.v12_2.core.EngineConfig.AbsorptionMode.ICEBERG_RELOAD
                : com.asd.v12_2.core.EngineConfig.AbsorptionMode.DEPTH_TRADE;
        absAutoResolved = true;
        return effectiveAbsorptionMode;
    }

    private void recordDepthChange(int bidDelta, int askDelta) {
        double ofi = bidDelta - askDelta;
        lastOfiZ = ofiStats.score(ofi);
    }

    private void updateVolatility(int priceTick) {
        if (lastTradePrice == Integer.MIN_VALUE) {
            lastTradePrice = priceTick;
            return;
        }
        double delta = Math.abs(priceTick - lastTradePrice);
        lastTradePrice = priceTick;
        lastVolZ = volStats.score(delta);
    }

    private void sampleDistribution(long localTs) {
        // Phase 7: 0–5ms post-sweep window; depth refill ratio + OFI impulse → FADE/VACUUM playbook
        if (phase7Distribution.isWindowActive()) {
            int price = phase7Distribution.getAbsorptionTick();
            byte side = phase7Distribution.getAbsorptionSide();
            int depthAbs = 0;
            if (side == Layouts.SIDE_BID) {
                depthAbs = book.depthAt(true, price);
            } else if (side == Layouts.SIDE_ASK) {
                depthAbs = book.depthAt(false, price);
            }
            int bestBid = book.bestBid();
            int bestAsk = book.bestAsk();
            int bidDepth = bestBid != Integer.MIN_VALUE ? book.depthAt(true, bestBid) : 0;
            int askDepth = bestAsk != Integer.MAX_VALUE ? book.depthAt(false, bestAsk) : 0;
            Phase7DistributionClassifier.Classification c = phase7Distribution.sample(localTs, depthAbs, bestBid, bestAsk,
                    bidDepth, askDepth);
            if (c != null) {
                features.distRefillRatio = c.depthRefillRatio;
                features.distOfiImpulse = c.ofiImpulse;
                features.distRestorationAsym = c.restorationAsym;
                features.distFollowThroughTicks = c.followThroughTicks;
                features.distMaxAdverseExcursionTicks = c.maxAdverseExcursionTicks;
                features.distRetraceRatio = c.retraceRatio;
                features.distContinuationScore = c.continuationScore;
                features.distReversalScore = c.reversalScore;
                features.distSweepProgressTicks = c.sweepProgressTicks;
                features.distReferenceDeltaTicks = c.referenceDeltaTicks;
                features.distNoneReason = mapDistNoneReason(c.noneReason);
                features.distPlaybookConfidence = c.confidence;
                features.distCompleted = c.completed;
                if (c.playbook == Phase7DistributionClassifier.Playbook.FADE) {
                    features.distPlaybook = 1.0;
                } else if (c.playbook == Phase7DistributionClassifier.Playbook.VACUUM) {
                    features.distPlaybook = 2.0;
                } else {
                    features.distPlaybook = 0.0;
                }
                internalEventSink.onDetectorSignal(DetectorSignalEvent.Kind.DISTRIBUTION, localTs,
                        phase7Distribution.getAbsorptionSide(), phase7Distribution.getAbsorptionTick(),
                        features.distPlaybook, c.confidence, 0, c.completed);
                distributionSnapshot.capture(features);
                return;
            }
        }
        // Legacy distribution classifier path
        if (!distribution.isWindowActive()) {
            return;
        }
        int price = distribution.targetPriceTick();
        byte side = distribution.targetSide();
        int depthAbs = 0;
        if (side == Layouts.SIDE_BID) {
            depthAbs = book.depthAt(true, price);
        } else if (side == Layouts.SIDE_ASK) {
            depthAbs = book.depthAt(false, price);
        }
        int bestBid = book.bestBid();
        int bestAsk = book.bestAsk();
        int bidDepth = bestBid != Integer.MIN_VALUE ? book.depthAt(true, bestBid) : 0;
        int askDepth = bestAsk != Integer.MAX_VALUE ? book.depthAt(false, bestAsk) : 0;
        DistributionClassifier.Features df = distribution.sample(localTs, depthAbs, bestBid, bestAsk, bidDepth,
                askDepth);
        if (df == null) {
            return;
        }
        features.distRefillRatio = df.refillRatio;
        features.distOfiImpulse = df.ofiImpulse;
        features.distRestorationAsym = df.restorationAsym;
        features.distFollowThroughTicks = df.followThroughTicks;
        features.distMaxAdverseExcursionTicks = df.maxAdverseExcursionTicks;
        features.distRetraceRatio = df.retraceRatio;
        features.distContinuationScore = df.continuationScore;
        features.distReversalScore = df.reversalScore;
        features.distSweepProgressTicks = df.sweepProgressTicks;
        features.distReferenceDeltaTicks = df.referenceDeltaTicks;
        features.distNoneReason = mapDistNoneReason(df.noneReason);
        features.distPlaybookConfidence = df.playbookConfidence;
        if (df.playbook == DistributionClassifier.Playbook.FADE) {
            features.distPlaybook = 1.0;
        } else if (df.playbook == DistributionClassifier.Playbook.VACUUM) {
            features.distPlaybook = -1.0;
        } else {
            features.distPlaybook = 0.0;
        }
        features.distCompleted = df.completed;
        internalEventSink.onDetectorSignal(DetectorSignalEvent.Kind.DISTRIBUTION, localTs, side, price,
                features.distPlaybook, df.playbookConfidence, 0, df.completed);
        distributionSnapshot.capture(features);
    }

    private static FeatureSet.DistributionNoneReason mapDistNoneReason(Phase7DistributionClassifier.NoneReason reason) {
        if (reason == null) {
            return FeatureSet.DistributionNoneReason.NONE;
        }
        switch (reason) {
            case WINDOW_ACTIVE:
                return FeatureSet.DistributionNoneReason.WINDOW_ACTIVE;
            case NO_REFERENCE_PRICE:
                return FeatureSet.DistributionNoneReason.NO_REFERENCE_PRICE;
            case NO_DISPLACEMENT:
                return FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
            case LOW_CONFIDENCE_CONTINUATION:
                return FeatureSet.DistributionNoneReason.LOW_CONFIDENCE_CONTINUATION;
            case LOW_CONFIDENCE_REVERSAL:
                return FeatureSet.DistributionNoneReason.LOW_CONFIDENCE_REVERSAL;
            case BALANCED_SPLIT:
                return FeatureSet.DistributionNoneReason.BALANCED_SPLIT;
            case NONE:
            default:
                return FeatureSet.DistributionNoneReason.NONE;
        }
    }

    private static FeatureSet.DistributionNoneReason mapDistNoneReason(DistributionClassifier.NoneReason reason) {
        if (reason == null) {
            return FeatureSet.DistributionNoneReason.NONE;
        }
        switch (reason) {
            case WINDOW_ACTIVE:
                return FeatureSet.DistributionNoneReason.WINDOW_ACTIVE;
            case NO_REFERENCE_PRICE:
                return FeatureSet.DistributionNoneReason.NO_REFERENCE_PRICE;
            case NO_DISPLACEMENT:
                return FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
            case LOW_CONFIDENCE_CONTINUATION:
                return FeatureSet.DistributionNoneReason.LOW_CONFIDENCE_CONTINUATION;
            case LOW_CONFIDENCE_REVERSAL:
                return FeatureSet.DistributionNoneReason.LOW_CONFIDENCE_REVERSAL;
            case BALANCED_SPLIT:
                return FeatureSet.DistributionNoneReason.BALANCED_SPLIT;
            case NONE:
            default:
                return FeatureSet.DistributionNoneReason.NONE;
        }
    }

    private void maybeLogReloadBelowAbs(IcebergDetector.MutableReloadSignal signal, long localTs) {
        if (signal == null) {
            return;
        }
        double zAbsMin = absorption.zAbsMin();
        if (signal.zAbs >= zAbsMin) {
            return;
        }
        long nowNs = localTs;
        if (nowNs <= 0L) {
            return;
        }
        if (lastLowAbsReloadLogNs != 0L && nowNs - lastLowAbsReloadLogNs < LOW_ABS_RELOAD_LOG_INTERVAL_NS) {
            return;
        }
        lastLowAbsReloadLogNs = nowNs;
        if (DEBUG) System.out.println(String.format(
                "[ASD][ABS] reloadDetected but zAbs=%.3f < zAbsMin=%.3f (price=%d side=%d)",
                signal.zAbs, zAbsMin, signal.price, signal.side));
    }

    private int currentMid() {
        int bestBid = book.bestBid();
        int bestAsk = book.bestAsk();
        if (bestBid != Integer.MIN_VALUE && bestAsk != Integer.MAX_VALUE) {
            return (bestBid + bestAsk) >>> 1;
        }
        if (bestBid != Integer.MIN_VALUE) {
            return bestBid;
        }
        if (bestAsk != Integer.MAX_VALUE) {
            return bestAsk;
        }
        return Integer.MIN_VALUE;
    }

    private void emitAbsorptionSignalIfChanged(long localTs) {
        int price = absorptionPrice();
        byte side = absorptionSide();
        double strength = absorptionStrength();
        boolean active = absorptionHasLevel();
        boolean strengthChanged = Double.compare(strength, lastEmittedAbsorptionStrength) != 0;
        if (price == lastEmittedAbsorptionPrice && side == lastEmittedAbsorptionSide
                && !strengthChanged && active == lastEmittedAbsorptionActive) {
            return;
        }
        lastEmittedAbsorptionPrice = price;
        lastEmittedAbsorptionSide = side;
        lastEmittedAbsorptionStrength = strength;
        lastEmittedAbsorptionActive = active;
        internalEventSink.onDetectorSignal(DetectorSignalEvent.Kind.ABSORPTION, localTs, side, price,
                strength, absorptionDominantPeakStrength(), 0, active);
    }

    private static final class SweepIntoSnapshot {
        private final SweepClusterer.Cluster cluster;
        private final byte dominantSide;
        private final int dominantPrice;
        private final long dominantLastNs;
        private final double dominantStrength;
        private final byte expectedSide;
        private final byte oppositeSide;
        private final double expectedSideEndZ;
        private final double oppositeSideEndZ;

        private SweepIntoSnapshot(SweepClusterer.Cluster cluster, byte dominantSide, int dominantPrice,
                                  long dominantLastNs, double dominantStrength,
                                  byte expectedSide, byte oppositeSide,
                                  double expectedSideEndZ, double oppositeSideEndZ) {
            this.cluster = cluster;
            this.dominantSide = dominantSide;
            this.dominantPrice = dominantPrice;
            this.dominantLastNs = dominantLastNs;
            this.dominantStrength = dominantStrength;
            this.expectedSide = expectedSide;
            this.oppositeSide = oppositeSide;
            this.expectedSideEndZ = expectedSideEndZ;
            this.oppositeSideEndZ = oppositeSideEndZ;
        }
    }

    private static final class DistributionSnapshot {
        private boolean valid;
        private double playbook;
        private double playbookConfidence;
        private boolean completed;
        private FeatureSet.DistributionNoneReason noneReason = FeatureSet.DistributionNoneReason.NONE;
        private double referenceDeltaTicks;
        private double followThroughTicks;
        private double maxAdverseExcursionTicks;
        private double retraceRatio;
        private double continuationScore;
        private double reversalScore;

        private void beginWindow() {
            valid = true;
            playbook = 0.0;
            playbookConfidence = 0.0;
            completed = false;
            noneReason = FeatureSet.DistributionNoneReason.WINDOW_ACTIVE;
            referenceDeltaTicks = 0.0;
            followThroughTicks = 0.0;
            maxAdverseExcursionTicks = 0.0;
            retraceRatio = 0.0;
            continuationScore = 0.0;
            reversalScore = 0.0;
        }

        private void capture(FeatureSet source) {
            if (source == null) {
                reset();
                return;
            }
            valid = true;
            playbook = source.distPlaybook;
            playbookConfidence = source.distPlaybookConfidence;
            completed = source.distCompleted;
            noneReason = source.distNoneReason != null
                    ? source.distNoneReason
                    : FeatureSet.DistributionNoneReason.NONE;
            referenceDeltaTicks = source.distReferenceDeltaTicks;
            followThroughTicks = source.distFollowThroughTicks;
            maxAdverseExcursionTicks = source.distMaxAdverseExcursionTicks;
            retraceRatio = source.distRetraceRatio;
            continuationScore = source.distContinuationScore;
            reversalScore = source.distReversalScore;
        }

        private void overlay(FeatureSet dest) {
            if (!valid || dest == null) {
                return;
            }
            dest.distPlaybook = playbook;
            dest.distPlaybookConfidence = playbookConfidence;
            dest.distCompleted = completed;
            dest.distNoneReason = noneReason != null ? noneReason : FeatureSet.DistributionNoneReason.NONE;
            dest.distReferenceDeltaTicks = referenceDeltaTicks;
            dest.distFollowThroughTicks = followThroughTicks;
            dest.distMaxAdverseExcursionTicks = maxAdverseExcursionTicks;
            dest.distRetraceRatio = retraceRatio;
            dest.distContinuationScore = continuationScore;
            dest.distReversalScore = reversalScore;
        }

        private void reset() {
            valid = false;
            playbook = 0.0;
            playbookConfidence = 0.0;
            completed = false;
            noneReason = FeatureSet.DistributionNoneReason.NONE;
            referenceDeltaTicks = 0.0;
            followThroughTicks = 0.0;
            maxAdverseExcursionTicks = 0.0;
            retraceRatio = 0.0;
            continuationScore = 0.0;
            reversalScore = 0.0;
        }
    }

    public static final class DistributionSnapshotView {
        public final double playbook;
        public final double playbookConfidence;
        public final boolean completed;
        public final FeatureSet.DistributionNoneReason noneReason;
        public final double referenceDeltaTicks;
        public final double followThroughTicks;
        public final double maxAdverseExcursionTicks;
        public final double retraceRatio;
        public final double continuationScore;
        public final double reversalScore;

        private DistributionSnapshotView(double playbook, double playbookConfidence, boolean completed,
                                         FeatureSet.DistributionNoneReason noneReason, double referenceDeltaTicks,
                                         double followThroughTicks, double maxAdverseExcursionTicks,
                                         double retraceRatio, double continuationScore, double reversalScore) {
            this.playbook = playbook;
            this.playbookConfidence = playbookConfidence;
            this.completed = completed;
            this.noneReason = noneReason;
            this.referenceDeltaTicks = referenceDeltaTicks;
            this.followThroughTicks = followThroughTicks;
            this.maxAdverseExcursionTicks = maxAdverseExcursionTicks;
            this.retraceRatio = retraceRatio;
            this.continuationScore = continuationScore;
            this.reversalScore = reversalScore;
        }
    }

    public static final class SweepIntoSnapshotView {
        public final byte dominantSide;
        public final int dominantPrice;
        public final long dominantLastNs;
        public final double dominantStrength;
        public final byte expectedSide;
        public final byte oppositeSide;
        public final double expectedSideEndZ;
        public final double oppositeSideEndZ;

        private SweepIntoSnapshotView(byte dominantSide, int dominantPrice, long dominantLastNs,
                                      double dominantStrength, byte expectedSide, byte oppositeSide,
                                      double expectedSideEndZ, double oppositeSideEndZ) {
            this.dominantSide = dominantSide;
            this.dominantPrice = dominantPrice;
            this.dominantLastNs = dominantLastNs;
            this.dominantStrength = dominantStrength;
            this.expectedSide = expectedSide;
            this.oppositeSide = oppositeSide;
            this.expectedSideEndZ = expectedSideEndZ;
            this.oppositeSideEndZ = oppositeSideEndZ;
        }
    }

    /**
     * Depth vs trades absorption fallback: compares aggressive volume vs net depth change.
     */
    static final class DepthTradeAbsorption {
        private static final int TABLE_SIZE = 1 << 12;
        private static final int MASK = TABLE_SIZE - 1;
        private static final double LN2 = 0.6931471805599453;
        private static final double GLOBAL_ALPHA = 0.05;
        private static final long DEFAULT_HALF_LIFE_NS =
                com.asd.v12_2.core.EngineConfig.DEFAULT_ABS_DECAY_HALF_LIFE_NS;
        private static final long DEFAULT_WINDOW_NS =
                com.asd.v12_2.core.EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS;

        private final int[] prices = new int[TABLE_SIZE];
        private final byte[] sides = new byte[TABLE_SIZE];
        private final boolean[] used = new boolean[TABLE_SIZE];
        private final double[] intensity = new double[TABLE_SIZE];
        private final long[] lastUpdateNs = new long[TABLE_SIZE];
        private final long[] windowStartNs = new long[TABLE_SIZE];
        private final int[] startDepth = new int[TABLE_SIZE];
        private final int[] lastObservedDepth = new int[TABLE_SIZE];
        private final int[] tradedVol = new int[TABLE_SIZE];

        private final com.asd.v12_2.core.stats.EwmaWelford bidStats =
                new com.asd.v12_2.core.stats.EwmaWelford(GLOBAL_ALPHA);
        private final com.asd.v12_2.core.stats.EwmaWelford askStats =
                new com.asd.v12_2.core.stats.EwmaWelford(GLOBAL_ALPHA);

        private double decayLambda = LN2 / DEFAULT_HALF_LIFE_NS;
        private long halfLifeNs = DEFAULT_HALF_LIFE_NS;
        private long windowNs = DEFAULT_WINDOW_NS;

        void setWindowNs(long windowNs) {
            this.windowNs = windowNs > 0L ? windowNs : DEFAULT_WINDOW_NS;
        }

        void setDecayHalfLifeNs(long halfLifeNs) {
            if (halfLifeNs > 0L) {
                this.halfLifeNs = halfLifeNs;
                this.decayLambda = LN2 / halfLifeNs;
            } else {
                this.halfLifeNs = DEFAULT_HALF_LIFE_NS;
                this.decayLambda = LN2 / DEFAULT_HALF_LIFE_NS;
            }
        }

        void reset() {
            for (int i = 0; i < TABLE_SIZE; i++) {
                used[i] = false;
                prices[i] = 0;
                sides[i] = 0;
                intensity[i] = 0.0;
                lastUpdateNs[i] = 0L;
                windowStartNs[i] = 0L;
                startDepth[i] = 0;
                lastObservedDepth[i] = 0;
                tradedVol[i] = 0;
            }
            // IMPORTANT: Do NOT reset bidStats/askStats here!
            // These are long-running z-score statistics that need to accumulate across resyncs.
            // Resetting them on every resync (which happens frequently in replay mode due to 
            // ORPHAN_UPDATE events) prevents the count from ever reaching 2, causing z-scores
            // to always return 0.
        }

        /**
         * Replay rebuild reset: keep intensity and long-running stats, but clear window bookkeeping that
         * depends on a consistent pre/post depth comparison across snapshot rebuild boundaries.
         */
        void resetForReplayRebuild() {
            for (int i = 0; i < TABLE_SIZE; i++) {
                windowStartNs[i] = 0L;
                startDepth[i] = 0;
                lastObservedDepth[i] = 0;
                tradedVol[i] = 0;
            }
        }
        // Debug counters
        private int debugTradesTracked = 0;
        private int debugTotalCalls = 0;
        private int debugSkipTimestamp = 0;
        private int debugSkipSide = 0;
        private int debugSkipMidInvalid = 0;
        private int debugSkipOutOfWindow = 0;
        private int debugLastOowPrice = Integer.MIN_VALUE;
        private int debugLastOowMid = Integer.MIN_VALUE;

        int debugLastOowPrice() { return debugLastOowPrice; }
        int debugLastOowMid() { return debugLastOowMid; }

        void onAggressiveTrade(int price, byte side, int size, int depthAtPrice, long nowNs, int mid, int windowTicks) {
            debugTotalCalls++;
            if (nowNs <= 0L || size <= 0) {
                debugSkipTimestamp++;
                return;
            }
            if (side != Layouts.SIDE_BID && side != Layouts.SIDE_ASK) {
                debugSkipSide++;
                return;
            }
            if (windowTicks > 0) {
                if (mid == Integer.MIN_VALUE) {
                    debugSkipMidInvalid++;
                    return;
                }
                int lower = mid - windowTicks;
                int upper = mid + windowTicks;
                if (price < lower || price > upper) {
                    debugSkipOutOfWindow++;
                    debugLastOowPrice = price;
                    debugLastOowMid = mid;
                    return;
                }
            }
            debugTradesTracked++;
            int idx = probePrice(price, side);
            used[idx] = true;
            prices[idx] = price;
            sides[idx] = side;
            decayPrice(idx, nowNs);
            long start = windowStartNs[idx];
            if (start != 0L && nowNs - start >= windowNs) {
                evaluateExpiredWindow(idx, side, depthAtPrice);
                windowStartNs[idx] = nowNs;
                startDepth[idx] = depthAtPrice;
                lastObservedDepth[idx] = depthAtPrice;
                tradedVol[idx] = 0;
            } else if (start == 0L) {
                windowStartNs[idx] = nowNs;
                startDepth[idx] = depthAtPrice;
                lastObservedDepth[idx] = depthAtPrice;
                tradedVol[idx] = 0;
            }
            tradedVol[idx] += size;
            if (startDepth[idx] < 0) {
                startDepth[idx] = depthAtPrice;
            }
            lastObservedDepth[idx] = depthAtPrice;
        }

        private void evaluateExpiredWindow(int idx, byte side, int depthNow) {
            debugWindowChecks++;
            int depthStart = startDepth[idx];
            if (depthStart < 0) {
                depthStart = depthNow;
            }
            int traded = tradedVol[idx];
            debugTradedTotal += traded;
            int depthDrop = depthStart - depthNow;
            if (depthDrop < 0) {
                depthDrop = 0;
            }
            int absorption = traded - depthDrop;
            if (absorption > 0) {
                debugAbsorptionPositive++;
                double updated = intensity[idx] + absorption;
                intensity[idx] = updated;
                if (updated > debugMaxIntensity) {
                    debugMaxIntensity = (int) updated;
                }
                com.asd.v12_2.core.stats.EwmaWelford stats = statsFor(side);
                stats.scoreAndUpdate(updated);
                debugStatsUpdateCount++;
                if (side == Layouts.SIDE_BID) {
                    debugBidUpdates++;
                } else if (side == Layouts.SIDE_ASK) {
                    debugAskUpdates++;
                }
            }
        }
        // Debug counters for absorption tracking
        private int debugWindowChecks = 0;
        private int debugAbsorptionPositive = 0;
        private int debugTradedTotal = 0;
        private int debugMaxIntensity = 0;
        private int debugStatsUpdateCount = 0;
        private int debugBidUpdates = 0;
        private int debugAskUpdates = 0;

        String getDebugStats() {
            return String.format("calls=%d trades=%d skipTs=%d skipSide=%d skipMid=%d skipOow=%d lastOowPrice=%d lastOowMid=%d winChk=%d absPos=%d maxInt=%d candCalls=%d candFound=%d nonZero=%d midSkip=%d oowSkip=%d maxDecayDt=%.0fms bidCnt=%d askCnt=%d statsUpd=%d bidUpd=%d askUpd=%d bidM=%.1f bidV=%.1f askM=%.1f askV=%.1f maxZCalc=%.2f lastScanZ=%.2f lastScanInt=%.1f",
                    debugTotalCalls, debugTradesTracked, debugSkipTimestamp, debugSkipSide, debugSkipMidInvalid, debugSkipOutOfWindow,
                    debugLastOowPrice, debugLastOowMid,
                    debugWindowChecks, debugAbsorptionPositive, debugMaxIntensity,
                    debugCandidateCalls, debugCandidatesFound, debugNonZeroIntensity, 
                    debugMidInvalidSkips, debugOutOfWindowSkips, debugMaxDecayDtMs,
                    bidStats.count(), askStats.count(), debugStatsUpdateCount, debugBidUpdates, debugAskUpdates,
                    bidStats.mean(), bidStats.variance(), askStats.mean(), askStats.variance(), 
                    debugMaxZScoreCalculated, debugLastScanMaxZ, debugLastScanMaxIntensity);
        }

        void onInterval(long nowNs, OrderBookMboWindow book) {
            if (nowNs <= 0L || book == null) {
                return;
            }
            for (int i = 0; i < TABLE_SIZE; i++) {
                if (!used[i]) {
                    continue;
                }
                decayPrice(i, nowNs);
                long start = windowStartNs[i];
                if (start == 0L || nowNs - start < windowNs) {
                    continue;
                }
                debugWindowChecks++;
                int price = prices[i];
                byte side = sides[i];
                int depthNow = book.depthAt(side == Layouts.SIDE_BID, price);
                lastObservedDepth[i] = depthNow;
                int depthStart = startDepth[i];
                if (depthStart < 0) {
                    depthStart = depthNow;
                }
                int traded = tradedVol[i];
                debugTradedTotal += traded;
                int depthDrop = depthStart - depthNow;
                if (depthDrop < 0) {
                    depthDrop = 0;
                }
                int absorption = traded - depthDrop;
                if (absorption > 0) {
                    debugAbsorptionPositive++;
                    double updated = intensity[i] + absorption;
                    intensity[i] = updated;
                    if (updated > debugMaxIntensity) {
                        debugMaxIntensity = (int) updated;
                    }
                    // Update stats and track which side
                    com.asd.v12_2.core.stats.EwmaWelford stats = statsFor(side);
                    stats.scoreAndUpdate(updated);
                    debugStatsUpdateCount++;
                    if (side == Layouts.SIDE_BID) {
                        debugBidUpdates++;
                    } else if (side == Layouts.SIDE_ASK) {
                        debugAskUpdates++;
                    }
                }
                windowStartNs[i] = nowNs;
                startDepth[i] = depthNow;
                lastObservedDepth[i] = depthNow;
                tradedVol[i] = 0;
            }
        }

        // Debug counters for dominant candidate
        private int debugCandidateCalls = 0;
        private int debugCandidatesFound = 0;
        private int debugNonZeroIntensity = 0;
        private int debugMidInvalidSkips = 0;
        private int debugOutOfWindowSkips = 0;
        private int debugZeroZScoreLogs = 0;
        private double debugMaxZScoreCalculated = 0.0;
        private double debugLastScanMaxZ = 0.0;  // Max z-score in the LAST scan (reset each call)
        private double debugLastScanMaxIntensity = 0.0;  // Max intensity in the LAST scan
        private int debugLastScanNonZeroCount = 0;  // Non-zero intensity count in LAST scan

        void dominantCandidate(int midTick, int windowTicks, IcebergDetector.MutableCandidate out, long nowNs) {
            dominantCandidate(midTick, windowTicks, Layouts.SIDE_UNKNOWN, out, nowNs);
        }

        void dominantCandidate(int midTick, int windowTicks, byte preferredSide,
                               IcebergDetector.MutableCandidate out, long nowNs) {
            if (out == null) {
                return;
            }
            debugCandidateCalls++;
            debugLastScanMaxZ = 0.0;
            debugLastScanMaxIntensity = 0.0;
            debugLastScanNonZeroCount = 0;
            out.price = Integer.MIN_VALUE;
            out.side = Layouts.SIDE_UNKNOWN;
            out.zAbs = 0.0;
            double candidateIntensity = 0.0;
            int preferredPrice = Integer.MIN_VALUE;
            double preferredZAbs = 0.0;
            double preferredIntensity = 0.0;
            boolean foundPreferred = false;
            if (windowTicks > 0 && midTick == Integer.MIN_VALUE) {
                debugMidInvalidSkips++;
                return;
            }
            int lower = midTick - windowTicks;
            int upper = midTick + windowTicks;
            int nonZeroThisCall = 0;
            int usedCount = 0;
            int outOfWindow = 0;
            for (int i = 0; i < TABLE_SIZE; i++) {
                if (!used[i]) {
                    continue;
                }
                usedCount++;
                int price = prices[i];
                if (windowTicks > 0 && (price < lower || price > upper)) {
                    outOfWindow++;
                    continue;
                }
                byte side = sides[i];
                if (side != Layouts.SIDE_BID && side != Layouts.SIDE_ASK) {
                    continue;
                }
                double val = effectiveIntensity(i, nowNs);
                if (val < 0.01) {
                    continue;
                }
                nonZeroThisCall++;
                debugLastScanNonZeroCount++;
                if (val > debugLastScanMaxIntensity) {
                    debugLastScanMaxIntensity = val;
                }
                com.asd.v12_2.core.stats.EwmaWelford stats = statsFor(side);
                double zAbs = Math.abs(stats.zScore(val));
                if (zAbs > debugLastScanMaxZ) {
                    debugLastScanMaxZ = zAbs;
                }
                if (zAbs > debugMaxZScoreCalculated) {
                    debugMaxZScoreCalculated = zAbs;
                }
                boolean betterZScore = zAbs > out.zAbs;
                boolean tiedZScoreButHigherIntensity = zAbs == out.zAbs && val > candidateIntensity;
                boolean firstCandidate = out.price == Integer.MIN_VALUE;
                if (betterZScore || tiedZScoreButHigherIntensity || firstCandidate) {
                    out.zAbs = zAbs;
                    out.price = price;
                    out.side = side;
                    candidateIntensity = val;
                }
                if (side == preferredSide) {
                    boolean betterPreferredZScore = zAbs > preferredZAbs;
                    boolean tiedPreferredButHigherIntensity =
                            zAbs == preferredZAbs && val > preferredIntensity;
                    boolean firstPreferred = !foundPreferred;
                    if (betterPreferredZScore || tiedPreferredButHigherIntensity || firstPreferred) {
                        preferredZAbs = zAbs;
                        preferredPrice = price;
                        preferredIntensity = val;
                        foundPreferred = true;
                    }
                }
            }
            if (foundPreferred) {
                out.zAbs = preferredZAbs;
                out.price = preferredPrice;
                out.side = preferredSide;
            }
            debugNonZeroIntensity += nonZeroThisCall;
            debugOutOfWindowSkips += outOfWindow;
            if (out.price != Integer.MIN_VALUE) {
                debugCandidatesFound++;
            }
            if (DEBUG && debugCandidateCalls % 50 == 1) {
                System.out.println(String.format("[ASD][CAND_SCAN] calls=%d usedCount=%d nonZero=%d oow=%d midSkip=%d found=%d mid=%d window=%d",
                        debugCandidateCalls, usedCount, nonZeroThisCall, outOfWindow, debugMidInvalidSkips, debugCandidatesFound, midTick, windowTicks));
            }
        }

        double zAbsAt(int price, byte side, long nowNs) {
            if (side != Layouts.SIDE_BID && side != Layouts.SIDE_ASK) {
                return 0.0;
            }
            int idx = probePrice(price, side);
            if (!used[idx]) {
                return 0.0;
            }
            double val = effectiveIntensity(idx, nowNs);
            return Math.abs(statsFor(side).zScore(val));
        }

        private double effectiveIntensity(int idx, long nowNs) {
            decayPrice(idx, nowNs);
            return intensity[idx] + provisionalAbsorption(idx);
        }

        private int provisionalAbsorption(int idx) {
            if (windowStartNs[idx] == 0L || tradedVol[idx] <= 0) {
                return 0;
            }
            int depthStart = startDepth[idx];
            int depthNow = lastObservedDepth[idx];
            if (depthStart < 0) {
                depthStart = depthNow;
            }
            if (depthNow < 0) {
                depthNow = depthStart;
            }
            int depthDrop = depthStart - depthNow;
            if (depthDrop < 0) {
                depthDrop = 0;
            }
            int absorption = tradedVol[idx] - depthDrop;
            return Math.max(0, absorption);
        }

        private com.asd.v12_2.core.stats.EwmaWelford statsFor(byte side) {
            return side == Layouts.SIDE_ASK ? askStats : bidStats;
        }

        private int probePrice(int price, byte side) {
            int idx = mix(price, side) & MASK;
            while (used[idx] && (prices[idx] != price || sides[idx] != side)) {
                idx = (idx + 1) & MASK;
            }
            return idx;
        }

        private int mix(int price, byte side) {
            int x = price * 31 + side;
            x ^= (x << 13);
            x ^= (x >>> 17);
            x ^= (x << 5);
            return x;
        }

        private static long debugDecayCalls = 0;
        private static double debugMaxDecayDtMs = 0;
        
        private void decayPrice(int priceIdx, long nowNs) {
            if (nowNs <= 0L) {
                return;
            }
            long last = lastUpdateNs[priceIdx];
            if (last == 0L) {
                lastUpdateNs[priceIdx] = nowNs;
                return;
            }
            long dt = nowNs - last;
            if (dt <= 0L) {
                return;
            }
            double decay = Math.exp(-decayLambda * dt);
            double before = intensity[priceIdx];
            intensity[priceIdx] *= decay;
            lastUpdateNs[priceIdx] = nowNs;
            debugDecayCalls++;
            double dtMs = dt / 1_000_000.0;
            if (dtMs > debugMaxDecayDtMs) {
                debugMaxDecayDtMs = dtMs;
            }
            if (DEBUG && before > 0.01 && intensity[priceIdx] < 0.01) {
                System.out.println(String.format("[ASD][DECAY_ZERO] idx=%d before=%.2f after=%.6f dtMs=%.1f decay=%.6f",
                        priceIdx, before, intensity[priceIdx], dtMs, decay));
            }
        }
    }

    /** Tracks dominant absorption level. */
    static final class AbsorptionTracker {
        private static final double DOMINANCE_EPS = 1e-6;
        private static int instanceCounter = 0;
        private final int instanceId = ++instanceCounter;

        private final IcebergDetector.MutableCandidate candidate = new IcebergDetector.MutableCandidate();
        private int candidatePrice = Integer.MIN_VALUE;
        private byte candidateSide = Layouts.SIDE_UNKNOWN;
        private double candidateZAbs;
        private long candidateFirstAboveNs;
        private long candidateLastSeenNs;

        private int dominantPrice = Integer.MIN_VALUE;
        private byte dominantSide = Layouts.SIDE_UNKNOWN;
        private double dominantStrength;
        /** Max Z_abs seen at current dominant since promotion; used for sticky entry (gate passes while current >= zAbsExit). */
        private double dominantPeakStrength;
        private long dominantLastNs;
        private long dominantBelowStartNs;
        /** D.6: Event-based clear. C_low increments when A(p*) < θ_A (zAbs < zAbsExit); resets when >= θ_A. Clear when lowCount >= clearAfterLowCount. 0 = disabled (time-based only). */
        private int dominantLowCount = 0;
        private int clearAfterLowCount = 0;
        private StrategyContext.DecisionTelemetry telemetry;

        private double zAbsMin = com.asd.v12_2.core.EngineConfig.DEFAULT_Z_ABS_MIN;
        private long minPersistNs = com.asd.v12_2.core.EngineConfig.DEFAULT_ABS_MIN_PERSIST_NS;
        private long decayHoldNs = com.asd.v12_2.core.EngineConfig.DEFAULT_ABS_MIN_PERSIST_NS; // "Zombie Mode" - how long to hold after z drops
        private double maxZAbsSeen = Double.NaN;
        private long maxCandidatePersistMs = -1L;
        private int debugUpdateCalls = 0;
        private double debugLastNextZAbs = Double.NaN;  // Track last next.zAbs for debugging
        private int debugUpdateFromDetectorCalls = 0;   // Count calls to updateFromDetector
        private int debugZAbsUpdatedCount = 0;  // Count times maxZAbsSeen was updated with z > 1.0
        private int debugTimerLogCount = 0;  // Limit timer trace logs

        double debugLastNextZAbs() { return debugLastNextZAbs; }
        int debugUpdateFromDetectorCalls() { return debugUpdateFromDetectorCalls; }
        int debugZAbsUpdatedCount() { return debugZAbsUpdatedCount; }

        void setThresholds(double zAbsMin, long minPersistNs, long halfLifeNs) {
            if (zAbsMin >= 0.0) {
                this.zAbsMin = zAbsMin;
            }
            if (minPersistNs >= 0L) {
                this.minPersistNs = minPersistNs;
            }
        }

        void setDecayHoldNs(long decayHoldNs) {
            if (decayHoldNs >= 0L) {
                this.decayHoldNs = decayHoldNs;
            }
        }

        /** D.6: N_clear. Event-based clear when dominantLowCount >= clearAfterLowCount. 0 = disabled. */
        void setClearAfterLowCount(int nClear) {
            this.clearAfterLowCount = nClear >= 0 ? nClear : 0;
        }

        void setDecisionTelemetry(StrategyContext.DecisionTelemetry telemetry) {
            this.telemetry = telemetry;
        }

        double zAbsMin() {
            return zAbsMin;
        }

        void updateFromIceberg(IcebergDetector iceberg, long nowNs, int mid, int windowTicks) {
            updateFromDetector(false, iceberg, null, nowNs, mid, windowTicks,
                    Layouts.SIDE_UNKNOWN, false, false);
        }

        void updateFromIceberg(IcebergDetector iceberg, long nowNs, int mid, int windowTicks, byte preferredSide) {
            updateFromDetector(false, iceberg, null, nowNs, mid, windowTicks, preferredSide, true, false);
        }

        void updateFromIcebergCluster(IcebergDetector iceberg, long nowNs, int mid, int windowTicks,
                                      byte preferredSide) {
            updateFromDetector(false, iceberg, null, nowNs, mid, windowTicks, preferredSide, true, true);
        }

        void updateFromDepthTrade(DepthTradeAbsorption depthTrade, long nowNs, int mid, int windowTicks) {
            updateFromDetector(true, null, depthTrade, nowNs, mid, windowTicks,
                    Layouts.SIDE_UNKNOWN, false, false);
        }

        void updateFromDepthTrade(DepthTradeAbsorption depthTrade, long nowNs, int mid, int windowTicks,
                                  byte preferredSide) {
            updateFromDetector(true, null, depthTrade, nowNs, mid, windowTicks, preferredSide, true, false);
        }

        void updateFromDepthTradeCluster(DepthTradeAbsorption depthTrade, long nowNs, int mid, int windowTicks,
                                         byte preferredSide) {
            updateFromDetector(true, null, depthTrade, nowNs, mid, windowTicks, preferredSide, true, true);
        }

        void promoteClusterTouch(int priceTick, byte side, double zAbs, long nowNs) {
            if (side != Layouts.SIDE_BID && side != Layouts.SIDE_ASK) {
                return;
            }
            if (priceTick == Integer.MIN_VALUE || nowNs <= 0L || zAbs < zAbsMin) {
                return;
            }
            promote(priceTick, side, zAbs, nowNs);
        }

        private void updateFromDetector(boolean useDepthTrade,
                                        IcebergDetector iceberg,
                                        DepthTradeAbsorption depthTrade,
                                        long nowNs,
                                        int mid,
                                        int windowTicks,
                                        byte preferredSide,
                                        boolean preferSide,
                                        boolean clusterRefresh) {
            if (nowNs <= 0L) {
                return;
            }
            debugUpdateFromDetectorCalls++;
            if (useDepthTrade) {
                if (depthTrade == null) {
                    return;
                }
                if (preferSide) {
                    depthTrade.dominantCandidate(mid, windowTicks, preferredSide, candidate, nowNs);
                } else {
                    depthTrade.dominantCandidate(mid, windowTicks, candidate, nowNs);
                }
            } else {
                if (iceberg == null) {
                    return;
                }
                if (preferSide) {
                    iceberg.dominantCandidate(mid, windowTicks, preferredSide, candidate);
                } else {
                    iceberg.dominantCandidate(mid, windowTicks, candidate);
                }
            }
            IcebergDetector.MutableCandidate next = candidate;
            debugLastNextZAbs = next.zAbs;  // Track for diagnostics
            boolean hasCandidate = next.side != Layouts.SIDE_UNKNOWN && next.price != Integer.MIN_VALUE;
            boolean sameCandidate = hasCandidate && next.price == candidatePrice && next.side == candidateSide;
            boolean immediatePreferredPromotion = clusterRefresh
                    && preferSide
                    && preferredSide != Layouts.SIDE_UNKNOWN
                    && hasCandidate
                    && next.side == preferredSide
                    && next.zAbs >= zAbsMin
                    && dominantSide != preferredSide;
            // Debug: trace z-score propagation - log when z-score is meaningful
            double beforeMax = maxZAbsSeen;
            updateMaxZAbs(next.zAbs);
            // Log when maxZAbsSeen actually changes to a new higher value
            if (next.zAbs > 1.0 && (Double.isNaN(beforeMax) || next.zAbs > beforeMax)) {
                debugZAbsUpdatedCount++;
            }
            // Hysteresis: Use dual thresholds to prevent timer reset on minor fluctuations
            // Entry threshold: zAbsMin (e.g., 1.8) - must exceed to START timer
            // Exit threshold: 75% of zAbsMin (e.g., 1.35) - must drop BELOW to RESET timer
            double zAbsExit = zAbsMin * 0.75;
            
            // STEP 1: Update candidate identity tracking (but NOT timer yet)
            if (!sameCandidate) {
                candidatePrice = hasCandidate ? next.price : Integer.MIN_VALUE;
                candidateSide = hasCandidate ? next.side : Layouts.SIDE_UNKNOWN;
                candidateZAbs = hasCandidate ? next.zAbs : 0.0;
                candidateLastSeenNs = hasCandidate ? nowNs : 0L;
                // Start timer for new candidate if z is above entry threshold
                candidateFirstAboveNs = hasCandidate && next.zAbs >= zAbsMin ? nowNs : 0L;
            } else {
                // Same candidate: update z and time, and possibly start timer
                candidateZAbs = Math.max(candidateZAbs, next.zAbs); // Track peak z during candidate period
                candidateLastSeenNs = nowNs;
                boolean isTracking = (candidateFirstAboveNs > 0L);
                if (next.zAbs >= zAbsMin && !isTracking) {
                    // Strong signal AND not tracking: start timer now
                    candidateFirstAboveNs = nowNs;
                }
                // Don't reset timer yet - we'll do that after promotion check
            }
            
            // STEP 2: Record persist time for diagnostics (timer is now set if z >= zAbsMin)
            updateMaxCandidatePersist(nowNs);
            if (hasCandidate && candidateFirstAboveNs > 0L && telemetry != null) {
                telemetry.onAbsorptionAttempted();
            }

            if (immediatePreferredPromotion) {
                double promoteZ = Math.max(next.zAbs, candidateZAbs);
                if (Double.isNaN(promoteZ) || promoteZ < next.zAbs) {
                    promoteZ = next.zAbs;
                }
                promote(next.price, next.side, promoteZ, nowNs);
                candidateFirstAboveNs = 0L;
                updateDominantStatus(useDepthTrade, iceberg, depthTrade, nowNs, mid, windowTicks);
                return;
            }
            
            if (DEBUG && hasCandidate && next.zAbs >= zAbsMin && debugTimerLogCount++ < 20) {
                long persistMs = candidateFirstAboveNs > 0L ? (nowNs - candidateFirstAboveNs) / 1_000_000 : -1;
                System.out.println(String.format("[ASD][TIMER_TRACE] zAbs=%.4f zAbsMin=%.4f sameCandidate=%s timerNs=%d persistMs=%d minPersistMs=%d",
                        next.zAbs, zAbsMin, sameCandidate, candidateFirstAboveNs, persistMs, minPersistNs / 1_000_000));
            }
            
            // STEP 3: Check promotion - if timer is running and has exceeded persist threshold
            boolean promoted = false;
            if (hasCandidate && candidateFirstAboveNs > 0L
                    && (nowNs - candidateFirstAboveNs >= minPersistNs)) {
                // Promote with the max z-score we saw during the candidate period
                double promoteZ = Math.max(next.zAbs, candidateZAbs);
                if (Double.isNaN(promoteZ) || promoteZ < next.zAbs) {
                    promoteZ = next.zAbs;
                }
                promote(next.price, next.side, promoteZ, nowNs);
                promoted = true;
                candidateFirstAboveNs = 0L; // Reset timer after promotion
            }
            
            // STEP 4: Only NOW reset timer if z dropped below exit threshold (and we didn't promote)
            if (!promoted && sameCandidate && next.zAbs < zAbsExit) {
                candidateFirstAboveNs = 0L;
            }
            updateDominantStatus(useDepthTrade, iceberg, depthTrade, nowNs, mid, windowTicks);
        }

        void update(int priceTick, byte side, double zAbs, long nowNs, int mid, int windowTicks) {
            if (side == Layouts.SIDE_UNKNOWN || nowNs <= 0L) {
                return;
            }
            if (!inWindow(priceTick, mid, windowTicks)) {
                // Price out of window - apply Zombie Mode delay before clearing
                if (priceTick == dominantPrice && side == dominantSide) {
                    // Start death timer if not already started
                    if (dominantBelowStartNs == 0L) {
                        dominantBelowStartNs = nowNs;
                    } else if (nowNs - dominantBelowStartNs >= decayHoldNs) {
                        clear();
                    }
                }
                if (priceTick == candidatePrice && side == candidateSide) {
                    candidateFirstAboveNs = 0L;
                }
                return;
            }
            // Hysteresis: Use dual thresholds to prevent timer reset on minor fluctuations
            double zAbsExit = zAbsMin * 0.75;
            
            boolean sameCandidate = priceTick == candidatePrice && side == candidateSide;
            
            // STEP 1: Update candidate identity tracking and start timer if needed
            if (!sameCandidate) {
                candidatePrice = priceTick;
                candidateSide = side;
                candidateZAbs = zAbs;
                candidateLastSeenNs = nowNs;
                candidateFirstAboveNs = zAbs >= zAbsMin ? nowNs : 0L;
            } else {
                // Same candidate: update z and time, and possibly start timer
                candidateZAbs = Math.max(candidateZAbs, zAbs); // Track peak z during candidate period
                candidateLastSeenNs = nowNs;
                boolean isTracking = (candidateFirstAboveNs > 0L);
                if (zAbs >= zAbsMin && !isTracking) {
                    candidateFirstAboveNs = nowNs;
                }
                // Don't reset timer yet - we'll do that after promotion check
            }
            
            // STEP 2: Record persist time and track attempts
            updateMaxZAbs(zAbs);
            updateMaxCandidatePersist(nowNs);
            if (candidateFirstAboveNs > 0L && telemetry != null) {
                telemetry.onAbsorptionAttempted();
            }
            
            // STEP 3: Check promotion
            boolean promoted = false;
            if (candidateFirstAboveNs > 0L && (nowNs - candidateFirstAboveNs >= minPersistNs)) {
                double promoteZ = Math.max(zAbs, candidateZAbs);
                if (Double.isNaN(promoteZ) || promoteZ < zAbs) {
                    promoteZ = zAbs;
                }
                promote(priceTick, side, promoteZ, nowNs);
                promoted = true;
                candidateFirstAboveNs = 0L;
            }
            
            // STEP 4: Only NOW reset timer if z dropped below exit threshold (and we didn't promote)
            if (!promoted && sameCandidate && zAbs < zAbsExit) {
                candidateFirstAboveNs = 0L;
            }
            
            // Hysteresis for dominant status maintenance
            if (priceTick == dominantPrice && side == dominantSide) {
                applyDominantClearRule(zAbs, nowNs);
            }
        }

        boolean hasLevel() {
            return dominantSide != Layouts.SIDE_UNKNOWN && dominantPrice != Integer.MIN_VALUE;
        }

        /**
         * Strength used for entry gate. When dominant was promoted at z >= zAbsMin and current z >= zAbsExit,
         * return zAbsMin so Phase7 gate passes (sticky entry). Otherwise return current dominantStrength.
         */
        double strength() {
            if (!hasLevel()) {
                return 0.0;
            }
            double zAbsExit = zAbsMin * 0.75;
            if (dominantPeakStrength >= zAbsMin && dominantStrength >= zAbsExit) {
                return zAbsMin;
            }
            return dominantStrength;
        }

        int dominantPrice() {
            return dominantPrice;
        }

        /** Last update time (nanos) of the dominant level; 0 if none. For BLOCKED_NO_ABSORPTION diagnostic (dominantAgeMs). */
        long dominantLastNs() {
            return dominantLastNs;
        }

        /** Peak Z_abs at current dominant since promotion; for absorption gate debug. */
        double dominantPeakStrength() {
            return dominantPeakStrength;
        }

        double currentStrength() {
            return dominantStrength;
        }

        byte dominantSide() {
            return dominantSide;
        }

        /** Last sub-check that failed when isSweepInto returned false: wrong_side | not_in_range | stale. */
        private volatile String lastSweepIntoFailReason = null;

        /** For BLOCKED_SWEEP_NOT_INTO_ABS diagnostics. */
        String getLastSweepIntoFailReason() {
            return lastSweepIntoFailReason;
        }

        /**
         * Primary pass: dominantPrice in [sweepMin, sweepMax].
         * Fallback: proximity to endPrice, then fresh-time tolerance.
         */
        boolean isSweepInto(SweepClusterer.Cluster cluster, int impactProximityTicks) {
            return isSweepInto(cluster, impactProximityTicks, dominantSide, dominantPrice, dominantLastNs());
        }

        boolean isSweepInto(SweepClusterer.Cluster cluster, int impactProximityTicks,
                            byte evalDominantSide, int evalDominantPrice, long evalDominantLastNs) {
            lastSweepIntoFailReason = null;
            boolean hasEvalLevel = evalDominantSide != Layouts.SIDE_UNKNOWN && evalDominantPrice != Integer.MIN_VALUE;
            if (!hasEvalLevel || cluster == null) {
                lastSweepIntoFailReason = "no_level";
                if (telemetry != null && debugSweepIntoSamples > 0) {
                    debugSweepIntoSamples--;
                    com.asd.v12_2.core.exec.GlobalTradingLock.log(
                            "[SweepInto] REJECT inst=" + instanceId + " hasLevel=" + hasEvalLevel + " cluster=" + (cluster != null)
                            + " dominantPrice=" + evalDominantPrice + " dominantSide=" + evalDominantSide);
                }
                return false;
            }
            // Sweep into absorption requires sweep direction to move toward the absorption level
            boolean directionOk = (evalDominantSide == Layouts.SIDE_BID && cluster.sellAggressor)
                    || (evalDominantSide == Layouts.SIDE_ASK && !cluster.sellAggressor);
            if (!directionOk) {
                lastSweepIntoFailReason = "wrong_side";
                if (telemetry != null && debugSweepIntoSamples > 0) {
                    debugSweepIntoSamples--;
                    com.asd.v12_2.core.exec.GlobalTradingLock.log(
                            "[SweepInto] REJECT_DIRECTION: dominantSide=" + evalDominantSide
                            + " sellAggressor=" + cluster.sellAggressor
                            + " dominantPrice=" + evalDominantPrice + " endPrice=" + cluster.endPrice);
                }
                return false;
            }
            int low = Math.min(cluster.minPrice, cluster.maxPrice);
            int high = Math.max(cluster.minPrice, cluster.maxPrice);
            boolean inRange = evalDominantPrice >= low && evalDominantPrice <= high;
            // Fix A2: Primary pass = dominant in sweep range
            if (inRange) {
                if (telemetry != null) {
                    com.asd.v12_2.core.exec.GlobalTradingLock.log(
                            "[SweepInto] MATCH_RANGE: dominantPrice=" + evalDominantPrice
                            + " sweepRange=[" + low + "," + high + "]");
                }
                return true;
            }
            int proximity = Math.max(0, impactProximityTicks);
            int diff = Math.abs(evalDominantPrice - cluster.endPrice);
            // Fallback: proximity to endPrice
            if (diff <= proximity) {
                if (telemetry != null) {
                    com.asd.v12_2.core.exec.GlobalTradingLock.log(
                            "[SweepInto] MATCH_PROXIMITY: dominantPrice=" + evalDominantPrice
                            + " endPrice=" + cluster.endPrice + " diff=" + diff + " proximity=" + proximity);
                }
                return true;
            }
            // Fresh-time tolerance: ±25ms and extended proximity
            long timeToleranceNs = 25_000_000L;
            int extendedProximity = proximity + 2;
            if (cluster.endNs != 0 && evalDominantLastNs != 0) {
                long dt = Math.abs(cluster.endNs - evalDominantLastNs);
                if (dt <= timeToleranceNs && diff <= extendedProximity) {
                    if (telemetry != null) {
                        com.asd.v12_2.core.exec.GlobalTradingLock.log(
                                "[SweepInto] MATCH_FRESH: dominantPrice=" + evalDominantPrice + " endPrice=" + cluster.endPrice
                                + " diff=" + diff + " extendedProximity=" + extendedProximity + " dtMs=" + (dt / 1_000_000));
                    }
                    return true;
                }
                if (diff <= extendedProximity) {
                    lastSweepIntoFailReason = "stale";
                    if (telemetry != null && debugSweepIntoSamples > 0) {
                        debugSweepIntoSamples--;
                        com.asd.v12_2.core.exec.GlobalTradingLock.log(
                                "[SweepInto] REJECT_STALE dominantPrice=" + evalDominantPrice + " endPrice=" + cluster.endPrice
                                + " diff=" + diff + " extendedProximity=" + extendedProximity + " dtMs=" + (dt / 1_000_000));
                    }
                    return false;
                }
            }
            lastSweepIntoFailReason = "not_in_range";
            if (telemetry != null && debugSweepIntoSamples > 0) {
                debugSweepIntoSamples--;
                com.asd.v12_2.core.exec.GlobalTradingLock.log(
                        "[SweepInto] REJECT subCheck=" + lastSweepIntoFailReason + " dominantSide=" + evalDominantSide
                        + " dominantPrice=" + evalDominantPrice + " sweepEnd=" + cluster.endPrice
                        + " sweepRange=[" + low + "," + high + "] diffTicks=" + diff + " proximityTicks=" + proximity);
            }
            return false;
        }
        
        private int debugSweepIntoSamples = 50; // Log first 50 failures

        void reset() {
            // NOTE: Do NOT call clear() here - we want the dominant absorption state
            // to survive RESYNCs. Data integrity events happen frequently in replay
            // and would otherwise clear our absorption before sweeps could connect.
            // The absorption will naturally expire via the normal decay logic.
            
            // Only reset candidate tracking (not promoted absorption)
            candidatePrice = Integer.MIN_VALUE;
            candidateSide = Layouts.SIDE_UNKNOWN;
            candidateZAbs = 0.0;
            candidateFirstAboveNs = 0L;
            candidateLastSeenNs = 0L;
            // NOTE: Do NOT reset maxZAbsSeen here - it's a diagnostic value that should
            // track the max z-score seen across the entire addon lifecycle for debugging.
            // Frequent resets (due to data integrity resyncs) were clearing this value
            // before it could be observed in diagnostics.
            maxCandidatePersistMs = -1L;
            debugLastNextZAbs = Double.NaN;  // Reset debug field for consistency
            // Don't reset maxZAbsSeen in telemetry either - let it accumulate
        }

        private void updateDominantStatus(boolean useDepthTrade,
                                          IcebergDetector iceberg,
                                          DepthTradeAbsorption depthTrade,
                                          long nowNs,
                                          int mid,
                                          int windowTicks) {
            if (dominantSide == Layouts.SIDE_UNKNOWN || dominantPrice == Integer.MIN_VALUE) {
                return;
            }
            if (!inWindow(dominantPrice, mid, windowTicks)) {
                // Out of window - apply Zombie Mode delay before clearing
                if (dominantBelowStartNs == 0L) {
                    dominantBelowStartNs = nowNs;
                    if (debugClearLogCount < 10) {
                        com.asd.v12_2.core.exec.GlobalTradingLock.log(
                                "[ABS_OUT_OF_WINDOW_START] dominantPrice=" + dominantPrice + " mid=" + mid 
                                + " windowTicks=" + windowTicks + " decayHoldMs=" + (decayHoldNs / 1_000_000));
                    }
                } else if (nowNs - dominantBelowStartNs >= decayHoldNs) {
                    if (debugClearLogCount++ < 10) {
                        com.asd.v12_2.core.exec.GlobalTradingLock.log(
                                "[ABS_CLEAR_OUT_OF_WINDOW] dominantPrice=" + dominantPrice + " mid=" + mid 
                                + " belowForMs=" + ((nowNs - dominantBelowStartNs) / 1_000_000));
                    }
                    clear();
                }
                return;
            }
            double zAbs;
            if (useDepthTrade) {
                if (depthTrade == null) {
                    return;
                }
                zAbs = depthTrade.zAbsAt(dominantPrice, dominantSide, nowNs);
            } else {
                if (iceberg == null) {
                    return;
                }
            zAbs = iceberg.zAbsAt(dominantPrice, dominantSide, nowNs);
            }
            applyDominantClearRule(zAbs, nowNs);
        }
        private int debugClearLogCount = 0;

        private int debugPromoteSamples = 20;

        private void promote(int priceTick, byte side, double zAbs, long nowNs) {
            boolean isSame = priceTick == dominantPrice && side == dominantSide;
            double incumbentStrengthForReplacement = dominantStrength;
            double zAbsExit = zAbsMin * 0.75;
            boolean oppositeSideWhileDominantActive = dominantStrength > 0.0
                    && side != dominantSide
                    && dominantStrength >= zAbsExit;
            if (oppositeSideWhileDominantActive) {
                // Keep opposite-side takeovers from flipping the dominant on minor decay noise.
                incumbentStrengthForReplacement = Math.max(dominantPeakStrength, strength());
            }
            boolean shouldPromote = dominantStrength <= 0.0
                    || zAbs > incumbentStrengthForReplacement + DOMINANCE_EPS;
            if (!isSame && !shouldPromote) {
                if (debugPromoteSamples > 0) {
                    debugPromoteSamples--;
                    com.asd.v12_2.core.exec.GlobalTradingLock.log(
                            "[ABS_PROMOTE_SKIP] isSame=" + isSame + " shouldPromote=" + shouldPromote 
                            + " priceTick=" + priceTick + " dominantPrice=" + dominantPrice 
                            + " zAbs=" + zAbs + " dominantStrength=" + dominantStrength
                            + " dominantPeakStrength=" + dominantPeakStrength
                            + " incumbentStrengthForReplacement=" + incumbentStrengthForReplacement);
                }
                return;
            }
            if (debugPromoteSamples > 0) {
                debugPromoteSamples--;
                com.asd.v12_2.core.exec.GlobalTradingLock.log(
                        "[ABS_PROMOTE] inst=" + instanceId + " priceTick=" + priceTick + " side=" + side + " zAbs=" + zAbs 
                        + " dominantPrice_before=" + dominantPrice + " isSame=" + isSame);
            }
            dominantPrice = priceTick;
            dominantSide = side;
            dominantStrength = zAbs;
            dominantPeakStrength = isSame ? Math.max(dominantPeakStrength, zAbs) : zAbs;
            dominantLastNs = nowNs;
            dominantBelowStartNs = 0L;
            dominantLowCount = 0;
            // Debug: confirm state after promotion
            com.asd.v12_2.core.exec.GlobalTradingLock.log(
                    "[ABS_PROMOTE_DONE] inst=" + instanceId + " dominantPrice=" + dominantPrice + " dominantSide=" + dominantSide 
                    + " hasLevel=" + hasLevel());
            if (telemetry != null) {
                telemetry.onAbsorptionUpdated();
                if (!isSame) {
                    telemetry.onAbsorptionPromoted();
                }
            }
        }

        private void clear() {
            if (debugClearLogCount++ < 20 && dominantPrice != Integer.MIN_VALUE) {
                // Get stack trace to identify caller
                StackTraceElement[] stack = Thread.currentThread().getStackTrace();
                String caller = stack.length > 3 ? stack[3].getMethodName() + ":" + stack[3].getLineNumber() : "unknown";
                com.asd.v12_2.core.exec.GlobalTradingLock.log(
                        "[ABS_CLEAR] inst=" + instanceId + " caller=" + caller + " dominantPrice=" + dominantPrice + " dominantSide=" + dominantSide 
                        + " dominantStrength=" + dominantStrength + " belowStartNs=" + dominantBelowStartNs);
            }
            dominantStrength = 0.0;
            dominantPeakStrength = 0.0;
            dominantPrice = Integer.MIN_VALUE;
            dominantSide = Layouts.SIDE_UNKNOWN;
            dominantLastNs = 0L;
            dominantBelowStartNs = 0L;
            dominantLowCount = 0;
        }

        private boolean applyDominantClearRule(double zAbs, long nowNs) {
            dominantStrength = zAbs;
            dominantPeakStrength = Math.max(dominantPeakStrength, zAbs);
            dominantLastNs = nowNs;

            double zAbsExit = zAbsMin * 0.75;
            if (zAbs >= zAbsExit) {
                dominantBelowStartNs = 0L;
                dominantLowCount = 0;
                return false;
            }

            dominantLowCount++;
            if (clearAfterLowCount > 0 && dominantLowCount >= clearAfterLowCount) {
                clear();
                return true;
            }
            if (decayHoldNs <= 0L) {
                clear();
                return true;
            }
            if (dominantBelowStartNs == 0L) {
                dominantBelowStartNs = nowNs;
                return false;
            }
            if (nowNs - dominantBelowStartNs >= decayHoldNs) {
                if (DEBUG && debugClearLogCount++ < 20) {
                    com.asd.v12_2.core.exec.GlobalTradingLock.log(String.format(
                            "[ABS_CLEAR_ZOMBIE_EXPIRED] zAbs=%.4f zAbsExit=%.4f zAbsMin=%.4f belowForMs=%d decayHoldMs=%d price=%d",
                            zAbs, zAbsExit, zAbsMin, (nowNs - dominantBelowStartNs) / 1_000_000,
                            decayHoldNs / 1_000_000, dominantPrice));
                }
                clear();
                return true;
            }
            return false;
        }

        private void updateMaxZAbs(double zAbs) {
            if (Double.isNaN(zAbs)) {
                return;
            }
            if (Double.isNaN(maxZAbsSeen) || zAbs > maxZAbsSeen) {
                maxZAbsSeen = zAbs;
                if (telemetry != null) {
                    telemetry.recordMaxZAbsSeen(zAbs);
                }
            }
        }

        private void updateMaxCandidatePersist(long nowNs) {
            if (candidateFirstAboveNs == 0L || nowNs <= 0L) {
                return;
            }
            long persistMs = (nowNs - candidateFirstAboveNs) / 1_000_000L;
            if (persistMs < 0L) {
                persistMs = 0L;
            }
            if (maxCandidatePersistMs < 0L || persistMs > maxCandidatePersistMs) {
                maxCandidatePersistMs = persistMs;
                if (telemetry != null) {
                    telemetry.recordMaxAbsCandidatePersistMs(persistMs);
                }
            }
        }

        private boolean inWindow(int priceTick, int mid, int windowTicks) {
            if (windowTicks <= 0) {
                return true;
            }
            if (mid == Integer.MIN_VALUE) {
                return false;
            }
            int lower = mid - windowTicks;
            int upper = mid + windowTicks;
            return priceTick >= lower && priceTick <= upper;
        }
    }
}
