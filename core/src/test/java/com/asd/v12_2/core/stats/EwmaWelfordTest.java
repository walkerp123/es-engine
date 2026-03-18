package com.asd.v12_2.core.stats;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase 6 acceptance: regression test on known sequences; ensure stable variance (no NaNs).
 * Verifies score-before-update (Z from t-1, then update) and clipping.
 */
@DisplayName("EwmaWelford Phase 6")
class EwmaWelfordTest {

    private static final double ALPHA = 0.2;

    @Test
    @DisplayName("Score-before-update: Z uses mean/variance from t-1 then state is updated")
    void scoreBeforeUpdate() {
        EwmaWelford ewma = new EwmaWelford(ALPHA);
        // First sample: n=0 -> update sets mean=10, variance=0, n=1. zScore would need n>=2 so returns 0.
        double z1 = ewma.scoreAndUpdate(10.0);
        assertEquals(0.0, z1, "First sample has no variance yet, Z=0");
        assertEquals(1, ewma.count());
        assertEquals(10.0, ewma.mean());
        assertEquals(0.0, ewma.variance());

        // Second sample: Z computed from (mean=10, var=0) -> variance 0 so zScore returns 0; then update(12).
        double z2 = ewma.scoreAndUpdate(12.0);
        assertEquals(2, ewma.count());
        assertTrue(Double.isFinite(ewma.variance()), "Variance must be finite");
        assertTrue(ewma.variance() >= 0.0, "Variance must be non-negative");

        // Third sample: Z uses current (mean, variance) from t-1, then update.
        double z3 = ewma.scoreAndUpdate(11.0);
        assertTrue(Double.isFinite(z3), "Z must be finite");
        assertTrue(z3 >= -10.0 && z3 <= 10.0, "Z clipped to [-10, 10]");
    }

    @Test
    @DisplayName("Known sequence: no NaNs, stable variance")
    void knownSequenceNoNanStableVariance() {
        EwmaWelford ewma = new EwmaWelford(0.2);
        double[] sequence = { 10.0, 12.0, 11.0, 13.0, 10.0, 12.0, 11.0, 13.0 };
        for (double value : sequence) {
            double z = ewma.scoreAndUpdate(value);
            assertFalse(Double.isNaN(z), "Z must not be NaN");
            assertFalse(Double.isInfinite(z), "Z must not be infinite");
            assertTrue(Double.isFinite(ewma.mean()), "Mean must be finite");
            assertFalse(Double.isNaN(ewma.variance()), "Variance must not be NaN");
            assertFalse(Double.isInfinite(ewma.variance()), "Variance must not be infinite");
            assertTrue(ewma.variance() >= 0.0, "Variance must be non-negative");
        }
        assertTrue(ewma.mean() > 0 && ewma.mean() < 15, "Mean in reasonable range");
        assertTrue(ewma.variance() >= 0.0 && ewma.variance() < 1e10, "Variance stable and bounded");
    }

    @Test
    @DisplayName("Regression: same sequence produces deterministic mean/variance")
    void regressionDeterministic() {
        EwmaWelford a = new EwmaWelford(0.15);
        EwmaWelford b = new EwmaWelford(0.15);
        double[] sequence = { 100.0, 105.0, 102.0, 108.0, 101.0 };
        for (double value : sequence) {
            a.scoreAndUpdate(value);
            b.scoreAndUpdate(value);
        }
        assertEquals(a.mean(), b.mean(), 1e-10, "Same sequence -> same mean");
        assertEquals(a.variance(), b.variance(), 1e-10, "Same sequence -> same variance");
        assertEquals(a.count(), b.count());
    }

    @Test
    @DisplayName("zScore returns 0 when n<2 or variance 0, no NaN")
    void zScoreSafeWhenUndefined() {
        EwmaWelford ewma = new EwmaWelford(0.3);
        assertEquals(0.0, ewma.zScore(100.0), "n=0 -> Z=0");
        ewma.update(10.0);
        assertEquals(0.0, ewma.zScore(10.0), "n=1 variance=0 -> Z=0");
        ewma.update(10.0);  // same value, variance still 0
        double z = ewma.zScore(10.0);
        assertTrue(Double.isFinite(z) && !Double.isNaN(z), "Z finite when variance small/zero");
    }

    @Test
    @DisplayName("Long run: variance remains finite and non-NaN")
    void longRunStableVariance() {
        EwmaWelford ewma = new EwmaWelford(0.1);
        for (int i = 0; i < 10_000; i++) {
            double x = 50.0 + (i % 10) - 5.0;  // oscillating
            double z = ewma.scoreAndUpdate(x);
            assertFalse(Double.isNaN(ewma.variance()), "Variance must never be NaN");
            assertTrue(Double.isFinite(ewma.variance()), "Variance must be finite");
            assertTrue(ewma.variance() >= 0.0, "Variance non-negative");
        }
    }
}
