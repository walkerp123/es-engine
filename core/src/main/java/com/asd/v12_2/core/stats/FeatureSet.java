package com.asd.v12_2.core.stats;

/**
 * Fixed-size feature container for Z-scores used by the selection layer.
 */
public final class FeatureSet {
    public static final int DIM = 11;
    private static final double RESET_SCORE = 0.0;
    public enum DistributionNoneReason {
        NONE,
        WINDOW_ACTIVE,
        NO_REFERENCE_PRICE,
        NO_DISPLACEMENT,
        LOW_CONFIDENCE_CONTINUATION,
        LOW_CONFIDENCE_REVERSAL,
        BALANCED_SPLIT
    }
    public double zAbsorption;
    public double zSweep;
    public double zOfi;
    public double zVolatility;
    public double sweepVelocityZ;
    public double depthImbalance;
    public double distRefillRatio;
    public double distOfiImpulse;
    public double distRestorationAsym;
    public double distPlaybookConfidence;
    public double distPlaybook; // 1.0 = FADE, 2.0 = VACUUM (Phase 7), -1.0 = VACUUM (legacy), 0 = NONE
    public boolean distCompleted;
    // D.8 displacement metrics used by distribution gating/telemetry. These are intentionally kept
    // outside the fixed ML feature vector until the model surface is audited explicitly.
    public double distFollowThroughTicks;
    public double distMaxAdverseExcursionTicks;
    public double distRetraceRatio;
    public double distContinuationScore;
    public double distReversalScore;
    public double distSweepProgressTicks;
    public DistributionNoneReason distNoneReason = DistributionNoneReason.NONE;
    public double distReferenceDeltaTicks;

    public void copyFrom(FeatureSet other) {
        if (other == null) {
            reset();
            return;
        }
        zAbsorption = other.zAbsorption;
        zSweep = other.zSweep;
        zOfi = other.zOfi;
        zVolatility = other.zVolatility;
        sweepVelocityZ = other.sweepVelocityZ;
        depthImbalance = other.depthImbalance;
        distRefillRatio = other.distRefillRatio;
        distOfiImpulse = other.distOfiImpulse;
        distRestorationAsym = other.distRestorationAsym;
        distPlaybookConfidence = other.distPlaybookConfidence;
        distPlaybook = other.distPlaybook;
        distCompleted = other.distCompleted;
        distFollowThroughTicks = other.distFollowThroughTicks;
        distMaxAdverseExcursionTicks = other.distMaxAdverseExcursionTicks;
        distRetraceRatio = other.distRetraceRatio;
        distContinuationScore = other.distContinuationScore;
        distReversalScore = other.distReversalScore;
        distSweepProgressTicks = other.distSweepProgressTicks;
        distNoneReason = other.distNoneReason != null ? other.distNoneReason : DistributionNoneReason.NONE;
        distReferenceDeltaTicks = other.distReferenceDeltaTicks;
    }

    public void reset() {
        zAbsorption = 0.0;
        zSweep = 0.0;
        zOfi = 0.0;
        zVolatility = 0.0;
        sweepVelocityZ = 0.0;
        depthImbalance = 0.0;
        distRefillRatio = 0.0;
        distOfiImpulse = 0.0;
        distRestorationAsym = 0.0;
        distPlaybookConfidence = 0.0;
        distPlaybook = 0.0;
        distCompleted = false;
        distFollowThroughTicks = 0.0;
        distMaxAdverseExcursionTicks = 0.0;
        distRetraceRatio = 0.0;
        distContinuationScore = RESET_SCORE;
        distReversalScore = RESET_SCORE;
        distSweepProgressTicks = 0.0;
        distNoneReason = DistributionNoneReason.NONE;
        distReferenceDeltaTicks = 0.0;
    }

    public double[] toArray(double[] out) {
        if (out == null || out.length < DIM) {
            out = new double[DIM];
        }
        out[0] = zAbsorption;
        out[1] = zSweep;
        out[2] = zOfi;
        out[3] = zVolatility;
        out[4] = sweepVelocityZ;
        out[5] = depthImbalance;
        out[6] = distRefillRatio;
        out[7] = distOfiImpulse;
        out[8] = distRestorationAsym;
        out[9] = distPlaybookConfidence;
        out[10] = distPlaybook;
        return out;
    }

    /**
     * Fill the provided array with the four feature values without allocation.
     */
    public void toPreAllocatedArray(double[] dest) {
        if (dest == null || dest.length < DIM) {
            return;
        }
        dest[0] = zAbsorption;
        dest[1] = zSweep;
        dest[2] = zOfi;
        dest[3] = zVolatility;
        dest[4] = sweepVelocityZ;
        dest[5] = depthImbalance;
        dest[6] = distRefillRatio;
        dest[7] = distOfiImpulse;
        dest[8] = distRestorationAsym;
        dest[9] = distPlaybookConfidence;
        dest[10] = distPlaybook;
    }

    public void toClippedArray(double[] dest) {
        if (dest == null || dest.length < DIM) {
            return;
        }
        dest[0] = clip(zAbsorption);
        dest[1] = clip(zSweep);
        dest[2] = clip(zOfi);
        dest[3] = clip(zVolatility);
        dest[4] = clip(sweepVelocityZ);
        dest[5] = clip(depthImbalance);
        dest[6] = clip(distRefillRatio);
        dest[7] = clip(distOfiImpulse);
        dest[8] = clip(distRestorationAsym);
        dest[9] = clip(distPlaybookConfidence);
        dest[10] = clip(distPlaybook);
    }

    public void toClippedArray(double[] dest, int offset) {
        if (dest == null || dest.length < offset + DIM) {
            return;
        }
        dest[offset] = clip(zAbsorption);
        dest[offset + 1] = clip(zSweep);
        dest[offset + 2] = clip(zOfi);
        dest[offset + 3] = clip(zVolatility);
        dest[offset + 4] = clip(sweepVelocityZ);
        dest[offset + 5] = clip(depthImbalance);
        dest[offset + 6] = clip(distRefillRatio);
        dest[offset + 7] = clip(distOfiImpulse);
        dest[offset + 8] = clip(distRestorationAsym);
        dest[offset + 9] = clip(distPlaybookConfidence);
        dest[offset + 10] = clip(distPlaybook);
    }

    private double clip(double v) {
        if (v > 3.0) {
            return 3.0;
        }
        if (v < -3.0) {
            return -3.0;
        }
        return v;
    }
}
