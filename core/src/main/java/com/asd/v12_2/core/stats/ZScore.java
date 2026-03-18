package com.asd.v12_2.core.stats;

/**
 * Convenience wrapper around EwmaWelford with clipping.
 */
public final class ZScore {

    private final EwmaWelford ewma;

    public ZScore(double alpha) {
        this.ewma = new EwmaWelford(alpha);
    }

    public double score(double sample) {
        return ewma.scoreAndUpdate(sample);
    }

    public double current(double sample) {
        return ewma.zScore(sample);
    }

    public double mean() {
        return ewma.mean();
    }

    public double variance() {
        return ewma.variance();
    }

    public void reset() {
        ewma.reset();
    }
}
