package com.asd.v12_2.core.stats;

/**
 * Phase 6: Exponentially weighted mean and variance (EWMA-Welford) for online Z-scores.
 * Zero-GC: primitive state only; no allocations in scoreAndUpdate or zScore.
 * <p>
 * Z-score uses previous state; then state is updated with Welford's recurrence adapted for EWMA.
 */
public final class EwmaWelford {

    private static final double Z_CLIP_LO = -10.0;
    private static final double Z_CLIP_HI = 10.0;

    private final double alpha;
    private double mean;
    private double variance;
    private long n;

    /**
     * @param alpha decay factor in (0, 1]; higher = faster adaptation
     */
    public EwmaWelford(double alpha) {
        if (alpha <= 0.0 || alpha > 1.0) {
            throw new IllegalArgumentException("alpha must be in (0,1]");
        }
        this.alpha = alpha;
    }

    /**
     * Computes Z from current mean/variance, clips to [-10, 10], then updates state (EWMA-Welford).
     * Zero allocations.
     */
    public double scoreAndUpdate(double value) {
        double z = zScore(value);
        double clipped = clip(z);
        update(value);
        return clipped;
    }

    /**
     * Z = (value - mean) / sqrt(variance). Returns 0.0 when variance is zero or not yet defined.
     */
    public double zScore(double value) {
        if (n < 2 || variance <= 0.0 || !Double.isFinite(variance)) {
            return 0.0;
        }
        double std = Math.sqrt(variance);
        if (std <= 0.0 || !Double.isFinite(std)) {
            return 0.0;
        }
        return (value - mean) / std;
    }

    /**
     * Update mean and variance using EWMA form of Welford.
     * mean_{n+1} = mean_n + alpha * (value - mean_n)
     * variance_{n+1} = (1 - alpha) * (variance_n + alpha * (value - mean_n)^2)
     */
    public void update(double value) {
        if (n == 0) {
            mean = value;
            variance = 0.0;
            n = 1;
            return;
        }
        double delta = value - mean;
        mean += alpha * delta;
        variance = (1.0 - alpha) * (variance + alpha * delta * delta);
        n++;
    }

    public double mean() {
        return mean;
    }

    public double variance() {
        return variance;
    }

    public long count() {
        return n;
    }

    public void reset() {
        mean = 0.0;
        variance = 0.0;
        n = 0;
    }

    private static double clip(double z) {
        if (z >= Z_CLIP_HI) return Z_CLIP_HI;
        if (z <= Z_CLIP_LO) return Z_CLIP_LO;
        return z;
    }
}
