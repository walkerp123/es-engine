package com.asd.v12_2.core.ml;

/**
 * Phase 7: Online logistic regression for P_dir / P_fill. Zero-GC on predict and trainOnce.
 * <p>
 * Sigmoid σ(x) = 1/(1+e^{-x}); log-loss gradient (p - y)*x; Elastic Net (L1 + L2); L2 gradient clipping.
 */
public final class OnlineLogReg {

    private final double[] w;
    private final double lr;
    private final double lrMin;
    private final double lrMax;
    private final double l1;
    private final double l2;
    private final double gradClipL2;
    private int samplesTrained;

    /**
     * Elastic Net via direct L1/L2 strengths. For mix use l1 = lambda*alpha, l2 = lambda*(1-alpha).
     *
     * @param dim         feature dimension (weights array size)
     * @param lr          learning rate
     * @param l1          L1 (Lasso) strength (>= 0)
     * @param l2          L2 (Ridge) strength (>= 0)
     * @param lrMin       minimum effective learning rate
     * @param lrMax       maximum effective learning rate
     * @param gradClipL2  max L2 norm of gradient vector (cap to prevent explosion)
     */
    public OnlineLogReg(int dim, double lr, double l1, double l2, double lrMin, double lrMax, double gradClipL2) {
        this.w = new double[dim];
        this.lr = lr;
        this.lrMin = lrMin;
        this.lrMax = lrMax;
        this.l1 = Math.max(0.0, l1);
        this.l2 = Math.max(0.0, l2);
        this.gradClipL2 = gradClipL2 > 0.0 ? gradClipL2 : Double.POSITIVE_INFINITY;
    }

    /** Shorthand: no lr bounds, no gradient clip. */
    public OnlineLogReg(int dim, double lr, double l1, double l2) {
        this(dim, lr, l1, l2, lr, lr, Double.POSITIVE_INFINITY);
    }

    /**
     * Predict P(y=1|x) = σ(w·x). No allocations.
     */
    public double predict(double[] x) {
        double z = dot(w, x, 0);
        return sigmoid(z);
    }

    /**
     * Predict using features at offset. No allocations.
     */
    public double predict(double[] x, int offset) {
        double z = dot(w, x, offset);
        return sigmoid(z);
    }

    /**
     * One step of online log-loss + Elastic Net; gradient clipped by L2 norm. No allocations.
     */
    public void trainOnce(double[] features, double label) {
        double p = predict(features, 0);
        double err = p - label;
        int d = w.length;
        double normSq = 0.0;
        for (int i = 0; i < d; i++) {
            double g = err * features[i] + regGrad(i);
            normSq += g * g;
        }
        double norm = Math.sqrt(normSq);
        double scale = (gradClipL2 > 0.0 && norm > gradClipL2 && Double.isFinite(norm))
                ? gradClipL2 / norm : 1.0;
        double step = clamp(lr, lrMin, lrMax);
        for (int i = 0; i < d; i++) {
            double g = err * features[i] + regGrad(i);
            w[i] -= step * scale * g;
        }
        samplesTrained++;
    }

    /**
     * Alias for trainOnce; backward compatible.
     */
    public void update(double[] x, double label) {
        trainOnce(x, label);
    }

    /**
     * Update from feature vector at offset. No allocations.
     */
    public void update(double[] x, int offset, double label) {
        double p = predict(x, offset);
        double err = p - label;
        int d = w.length;
        double normSq = 0.0;
        for (int i = 0; i < d; i++) {
            double g = err * x[offset + i] + regGrad(i);
            normSq += g * g;
        }
        double norm = Math.sqrt(normSq);
        double scale = (gradClipL2 > 0.0 && norm > gradClipL2 && Double.isFinite(norm))
                ? gradClipL2 / norm : 1.0;
        double step = clamp(lr, lrMin, lrMax);
        for (int i = 0; i < d; i++) {
            double g = err * x[offset + i] + regGrad(i);
            w[i] -= step * scale * g;
        }
        samplesTrained++;
    }

    /** Elastic Net: L1 subgradient + L2 gradient for weight i. */
    private double regGrad(int i) {
        double wi = w[i];
        double g = l2 * wi;
        if (wi != 0.0) {
            g += l1 * Math.signum(wi);
        }
        return g;
    }

    private static double dot(double[] w, double[] x, int offset) {
        double sum = 0.0;
        for (int i = 0; i < w.length; i++) {
            sum += w[i] * x[offset + i];
        }
        return sum;
    }

    private static double sigmoid(double x) {
        if (x >= 20.0) return 1.0;
        if (x <= -20.0) return 0.0;
        return 1.0 / (1.0 + Math.exp(-x));
    }

    private static double clamp(double v, double lo, double hi) {
        return Math.max(lo, Math.min(hi, v));
    }

    public int samplesTrained() {
        return samplesTrained;
    }

    public int dim() {
        return w.length;
    }

    /** Copy of weights for persistence (allocation only when called). */
    public double[] getWeights() {
        double[] out = new double[w.length];
        System.arraycopy(w, 0, out, 0, w.length);
        return out;
    }

    public void setWeights(double[] weights) {
        if (weights != null && weights.length == w.length) {
            System.arraycopy(weights, 0, w, 0, w.length);
        }
    }
}
