package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.stats.EwmaWelford;

/**
 * Phase 6 statistics trackers using {@link com.asd.v12_2.core.stats.EwmaWelford} for baseline and z-scores.
 * <p>
 * Three EwmaWelford trackers:
 * <ul>
 *   <li><b>Sweep volume</b>: total contracts per sweep cluster (baseline for Z_vol).</li>
 *   <li><b>Sweep velocity</b>: levels cleared per second during sweep (baseline for Z_vel).</li>
 *   <li><b>Iceberg reload delta</b>: size increase (newSize − oldSize) on same-price MBO_REPLACE (baseline for reload z-score).</li>
 * </ul>
 * Score-before-update semantics: z-score is computed from current mean/variance, then the sample is applied.
 */
public final class Phase6StatisticsTrackers {

    /**
     * Alpha values (smoothing factors) for EWMA trackers.
     * Higher alpha = faster adaptation to new conditions.
     */
    private static final double SWEEP_VOLUME_ALPHA = 0.15;    // Medium-speed adaptation
    private static final double SWEEP_VELOCITY_ALPHA = 0.20;  // Slightly faster
    private static final double RELOAD_DELTA_ALPHA = 0.12;    // Slower, more stable

    // Sweep volume tracker: total contracts per cluster
    private final EwmaWelford sweepVolume;

    // Sweep velocity tracker: levels cleared per second
    private final EwmaWelford sweepVelocity;

    // Iceberg reload delta tracker: size delta on same-price replace
    private final EwmaWelford reloadDelta;

    /**
     * Constructor: Initialize all three EWMA trackers with default alpha values.
     */
    public Phase6StatisticsTrackers() {
        this.sweepVolume = new EwmaWelford(SWEEP_VOLUME_ALPHA);
        this.sweepVelocity = new EwmaWelford(SWEEP_VELOCITY_ALPHA);
        this.reloadDelta = new EwmaWelford(RELOAD_DELTA_ALPHA);
    }

    /**
     * Constructor: Allow custom alpha values for testing/tuning.
     */
    public Phase6StatisticsTrackers(double volumeAlpha, double velocityAlpha, double deltaAlpha) {
        this.sweepVolume = new EwmaWelford(volumeAlpha);
        this.sweepVelocity = new EwmaWelford(velocityAlpha);
        this.reloadDelta = new EwmaWelford(deltaAlpha);
    }

    // ============= Sweep Volume Tracking =============

    /**
     * Update sweep volume tracker and return z-score.
     * @param totalVolume total contracts in the sweep cluster
     * @return z-score of this volume relative to baseline (clipped to [-10, 10])
     */
    public double trackSweepVolume(int totalVolume) {
        return sweepVolume.scoreAndUpdate((double) totalVolume);
    }

    /**
     * Get current sweep volume baseline mean.
     */
    public double sweepVolumeMean() {
        return sweepVolume.mean();
    }

    /**
     * Get current sweep volume baseline variance.
     */
    public double sweepVolumeVariance() {
        return sweepVolume.variance();
    }

    /**
     * Get z-score of a volume without updating the tracker.
     */
    public double sweepVolumeZScore(int totalVolume) {
        return sweepVolume.zScore((double) totalVolume);
    }

    // ============= Sweep Velocity Tracking =============

    /**
     * Update sweep velocity tracker and return z-score.
     * @param velocity levels cleared per second during sweep execution
     * @return z-score of this velocity relative to baseline (clipped to [-10, 10])
     */
    public double trackSweepVelocity(double velocity) {
        return sweepVelocity.scoreAndUpdate(velocity);
    }

    /**
     * Get current sweep velocity baseline mean.
     */
    public double sweepVelocityMean() {
        return sweepVelocity.mean();
    }

    /**
     * Get current sweep velocity baseline variance.
     */
    public double sweepVelocityVariance() {
        return sweepVelocity.variance();
    }

    /**
     * Get z-score of a velocity without updating the tracker.
     */
    public double sweepVelocityZScore(double velocity) {
        return sweepVelocity.zScore(velocity);
    }

    // ============= Iceberg Reload Delta Tracking =============

    /**
     * Update reload delta tracker and return z-score.
     * @param sizeDelta size increase (newSize - oldSize) on same-price replace
     * @return z-score of this delta relative to baseline (clipped to [-10, 10])
     */
    public double trackReloadDelta(int sizeDelta) {
        return reloadDelta.scoreAndUpdate((double) Math.abs(sizeDelta));
    }

    /**
     * Get current reload delta baseline mean.
     */
    public double reloadDeltaMean() {
        return reloadDelta.mean();
    }

    /**
     * Get current reload delta baseline variance.
     */
    public double reloadDeltaVariance() {
        return reloadDelta.variance();
    }

    /**
     * Get z-score of a delta without updating the tracker.
     */
    public double reloadDeltaZScore(int sizeDelta) {
        return reloadDelta.zScore((double) Math.abs(sizeDelta));
    }

    // ============= Statistics Reset =============

    /**
     * Reset all trackers to initial state (zero mean/variance).
     */
    public void reset() {
        sweepVolume.reset();
        sweepVelocity.reset();
        reloadDelta.reset();
    }

    /**
     * Reset only sweep trackers (volume and velocity).
     */
    public void resetSweepMetrics() {
        sweepVolume.reset();
        sweepVelocity.reset();
    }

    /**
     * Reset only reload delta tracker.
     */
    public void resetReloadMetrics() {
        reloadDelta.reset();
    }

    // ============= Introspection =============

    /**
     * Get sample count for sweep volume tracker.
     */
    public long sweepVolumeSamples() {
        return sweepVolume.count();
    }

    /**
     * Get sample count for sweep velocity tracker.
     */
    public long sweepVelocitySamples() {
        return sweepVelocity.count();
    }

    /**
     * Get sample count for reload delta tracker.
     */
    public long reloadDeltaSamples() {
        return reloadDelta.count();
    }

    /**
     * Debug: Print all tracker statistics to a string.
     */
    @Override
    public String toString() {
        return String.format(
                "Phase6Stats{volume_mean=%.2f,volume_var=%.2f,volume_n=%d | "
                + "velocity_mean=%.4f,velocity_var=%.4f,velocity_n=%d | "
                + "reload_delta_mean=%.2f,reload_delta_var=%.2f,reload_delta_n=%d}",
                sweepVolume.mean(), sweepVolume.variance(), sweepVolume.count(),
                sweepVelocity.mean(), sweepVelocity.variance(), sweepVelocity.count(),
                reloadDelta.mean(), reloadDelta.variance(), reloadDelta.count()
        );
    }
}
