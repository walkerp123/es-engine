package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;

/**
 * Phase 6 ASD (Absorption, Sweep, Distribution) Signal Detectors.
 * 
 * Provides two primary detectors:
 * 1. IcebergDetector: Triggers on MBO_REPLACE events where priceTick is unchanged and newSize > oldSize.
 *    - Calculates IcebergIntensity per-price
 *    - Tracks Z_abs (absolute z-score)
 * 
 * 2. SweepClusterer: Groups consecutive trades on the same side within ≤2ms inter-trade gaps.
 *    - Calculates levelsCleared (price range spanned)
 *    - Calculates velocity (levels/second)
 *    - Tracks Z_sweep = max(Z_vel, Z_vol)
 * 
 * Supports integration with Phase 6 statistics trackers for comprehensive signal analysis.
 */
public final class AsdPhase6Detectors {

    private final IcebergDetector icebergDetector;
    private final SweepClusterer sweepClusterer;
    private final Phase6StatisticsTrackers stats;

    /**
     * Constructor: Initialize both detectors with shared statistics trackers.
     */
    public AsdPhase6Detectors() {
        this.icebergDetector = new IcebergDetector();
        this.sweepClusterer = new SweepClusterer();
        this.stats = new Phase6StatisticsTrackers();
    }

    // ============= Iceberg Detector Interface =============

    /**
     * Process MBO_REPLACE event for iceberg detection.
     * Triggers when priceTick is unchanged and newSize > oldSize; tracks IcebergIntensity and Z_abs.
     * Fills {@code out} in-place. Updates Phase 6 reload-delta EwmaWelford when a reload is detected.
     */
    public void onMboReplace(long orderKey, int fingerprint, byte side,
                             int price, int newSize, long nowNs,
                             IcebergDetector.MutableReloadSignal out) {
        if (out == null) {
            return;
        }
        icebergDetector.onReplace(orderKey, fingerprint, side, price, newSize, nowNs, out);
        if (out.detected && out.delta != 0) {
            stats.trackReloadDelta(out.delta);
        }
    }

    /**
     * Query iceberg intensity at a specific price level. Fills {@code out} in-place (Flyweight). Caller must pass non-null.
     */
    public void queryIcebergIntensity(int price, byte side, long nowNs, IcebergDetector.MutableIntensity out) {
        if (out == null) {
            return;
        }
        icebergDetector.icebergIntensity(price, side, nowNs, out);
    }

    /**
     * Get absolute z-score for iceberg intensity at a price.
     * @param price price tick
     * @param side BID or ASK
     * @param nowNs current timestamp in nanoseconds
     * @return Z_abs for this price level
     */
    public double getIcebergZAbs(int price, byte side, long nowNs) {
        return icebergDetector.zAbsAt(price, side, nowNs);
    }

    /**
     * Find the dominant iceberg candidate (highest Z_abs) within the window. Fills {@code out} in-place (Flyweight). Caller must pass non-null.
     */
    public void getDominantIcebergCandidate(int midTick, int windowTicks, IcebergDetector.MutableCandidate out) {
        if (out == null) {
            return;
        }
        icebergDetector.dominantCandidate(midTick, windowTicks, out);
    }

    // ============= Sweep Clusterer Interface =============

    /**
     * Process TRADE event for sweep clustering.
     * Groups trades by side with ≤2ms inter-trade gaps.
     * 
     * @param price trade price
     * @param size trade size
     * @param sellAggressor true if sells are hitting bids
     * @param nowNs current timestamp in nanoseconds
     * @return SweepClusterer.Cluster if cluster finished (gap or side-flip), null otherwise
     */
    public SweepClusterer.Cluster onTrade(int price, int size, boolean sellAggressor, long nowNs) {
        SweepClusterer.Cluster emitted = sweepClusterer.onTrade(price, size, sellAggressor, nowNs);
        if (emitted != null) {
            // Cluster was just finalized and emitted; update statistics
            stats.trackSweepVolume(emitted.totalVolume);
            stats.trackSweepVelocity(emitted.velocity);
        }
        return emitted;
    }

    /**
     * Get current sweep cluster (active, not yet finalized).
     * @return current Cluster object
     */
    public SweepClusterer.Cluster getCurrentSweepCluster() {
        return sweepClusterer.currentCluster();
    }

    /**
     * Get last finalized sweep cluster.
     * @return last emitted Cluster object
     */
    public SweepClusterer.Cluster getLastSweepCluster() {
        return sweepClusterer.lastEmittedCluster();
    }

    // ============= Phase 6 Statistics Interface =============

    /**
     * Get the Phase6StatisticsTrackers instance.
     * Use for external metric tracking or queries.
     */
    public Phase6StatisticsTrackers statistics() {
        return stats;
    }

    /**
     * Query sweep volume z-score without updating tracker.
     */
    public double querySweepVolumeZ(int totalVolume) {
        return stats.sweepVolumeZScore(totalVolume);
    }

    /**
     * Query sweep velocity z-score without updating tracker.
     */
    public double querySweepVelocityZ(double velocity) {
        return stats.sweepVelocityZScore(velocity);
    }

    /**
     * Query reload delta z-score without updating tracker.
     */
    public double queryReloadDeltaZ(int sizeDelta) {
        return stats.reloadDeltaZScore(sizeDelta);
    }

    // ============= Configuration =============

    /**
     * Set inter-trade gap threshold for sweep clustering (default 2ms).
     */
    public void setSweepGapNs(long gapNs) {
        sweepClusterer.setGapNs(gapNs);
    }

    /**
     * Set decision telemetry callback for signal events.
     */
    public void setDecisionTelemetry(com.asd.v12_2.core.strategy.StrategyContext.DecisionTelemetry telemetry) {
        icebergDetector.setDecisionTelemetry(telemetry);
        sweepClusterer.setDecisionTelemetry(telemetry);
    }

    // ============= Reset & Lifecycle =============

    /**
     * Reset all detectors and statistics to initial state.
     */
    public void reset() {
        icebergDetector.reset();
        sweepClusterer.reset();
        stats.reset();
    }

    /**
     * Reset only sweep-related metrics (volume, velocity stats).
     */
    public void resetSweepMetrics() {
        sweepClusterer.reset();
        stats.resetSweepMetrics();
    }

    /**
     * Reset only reload-related metrics.
     */
    public void resetReloadMetrics() {
        stats.resetReloadMetrics();
    }

    // ============= Introspection =============

    /**
     * Get underlying IcebergDetector for advanced queries.
     */
    public IcebergDetector getIcebergDetector() {
        return icebergDetector;
    }

    /**
     * Get underlying SweepClusterer for advanced queries.
     */
    public SweepClusterer getSweepClusterer() {
        return sweepClusterer;
    }

    /**
     * Debug: Print all detector states.
     */
    @Override
    public String toString() {
        return String.format(
                "AsdPhase6Detectors{\n"
                + "  iceberg: replacesSeen=%d, reloadsFound=%d, zAbsDominant=%.4f\n"
                + "  sweep: gapNs=%dms, vel_samples=%d, vol_samples=%d\n"
                + "  stats: %s\n"
                + "}",
                icebergDetector.replaceSeen(),
                icebergDetector.replaceFound(),
                0.0, // TODO: query dominant z-abs if needed
                sweepClusterer.currentCluster().active ? 0 : sweepClusterer.lastEmittedCluster().endNs - sweepClusterer.lastEmittedCluster().startNs,
                sweepClusterer.velocityStats().count(),
                sweepClusterer.volumeStats().count(),
                stats.toString()
        );
    }
}
