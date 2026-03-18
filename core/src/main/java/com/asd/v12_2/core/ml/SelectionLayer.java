package com.asd.v12_2.core.ml;

import com.asd.v12_2.core.stats.FeatureSet;

/**
 * v12.2 Selection Layer: Dual-gate ML validation for armed setups.
 *
 * Workflow:
 * 1. ARMED → VALIDATING: VOT record created (simulated fill via queue model)
 * 2. VOT Simulation: Record markouts at 10ms, 1s, 60s intervals
 * 3. Online Training: Logistic regression updates on completed VOT records
 * 4. Dual Gates:
 *    - Gate 1: P_dir >= 0.55 (direction probability)
 *    - Gate 2: P_fill >= 0.6 (fill probability)
 *    - Gate 3: warmupSamples >= 200 (model maturity)
 * 5. VALIDATING: All gates must pass before FIRING
 *
 * Performance:
 * - VOT simulation: O(1) per trade (queue position update)
 * - Markout recording: O(1) per VOT per horizon (10ms, 1s, 60s)
 * - Model training: O(feature_dim) per VOT completion
 * - Prediction: O(feature_dim) per ARMED signal
 * - Memory: 1024 VOT slots × 11 features × 8 bytes = ~88KB
 *
 * Zero-Allocation Design:
 * - Pre-allocated arrays for all VOT data (1024 slots max)
 * - Primitive-first arrays (boolean[], int[], long[], double[])
 * - No intermediate objects on hot path
 * - Feature extraction uses pre-allocated buffers
 *
 * @author ASD Team
 * @version 12.2
 */
public final class SelectionLayer {

    /**
     * Configuration for dual-gate thresholds and model warmup.
     */
    public static final class Config {
        public final double pDirThreshold;     // Default: 0.55 (Gate 1)
        public final double pFillThreshold;    // Default: 0.60 (Gate 2)
        public final int modelWarmupSamples;   // Default: 200 (Gate 3)
        public final boolean enabled;
        public final double warmupHeuristicZAbsMin;   // Warmup fallback: exceptional absorption z-score
        public final double warmupHeuristicZSweepMin; // Warmup fallback: exceptional sweep z-score
        public final double warmupHeuristicDistConfMin; // Warmup fallback: minimum dist confidence

        public Config() {
            this(0.55, 0.60, 200, true, 3.0, 2.5, 0.60);
        }

        public Config(double pDirThreshold, double pFillThreshold, int modelWarmupSamples, boolean enabled) {
            this(pDirThreshold, pFillThreshold, modelWarmupSamples, enabled, 3.0, 2.5, 0.60);
        }

        public Config(double pDirThreshold, double pFillThreshold, int modelWarmupSamples, boolean enabled,
                      double warmupHeuristicZAbsMin, double warmupHeuristicZSweepMin) {
            this(pDirThreshold, pFillThreshold, modelWarmupSamples, enabled,
                 warmupHeuristicZAbsMin, warmupHeuristicZSweepMin, 0.60);
        }

        public Config(double pDirThreshold, double pFillThreshold, int modelWarmupSamples, boolean enabled,
                      double warmupHeuristicZAbsMin, double warmupHeuristicZSweepMin,
                      double warmupHeuristicDistConfMin) {
            this.pDirThreshold = pDirThreshold;
            this.pFillThreshold = pFillThreshold;
            this.modelWarmupSamples = modelWarmupSamples;
            this.enabled = enabled;
            this.warmupHeuristicZAbsMin = warmupHeuristicZAbsMin;
            this.warmupHeuristicZSweepMin = warmupHeuristicZSweepMin;
            this.warmupHeuristicDistConfMin = warmupHeuristicDistConfMin;
        }

        public Config withDirThreshold(double pDirThreshold) {
            return new Config(pDirThreshold, this.pFillThreshold, this.modelWarmupSamples, this.enabled);
        }

        public Config withFillThreshold(double pFillThreshold) {
            return new Config(this.pDirThreshold, pFillThreshold, this.modelWarmupSamples, this.enabled);
        }

        public Config withWarmupSamples(int modelWarmupSamples) {
            return new Config(this.pDirThreshold, this.pFillThreshold, modelWarmupSamples, this.enabled);
        }

        public Config withEnabled(boolean enabled) {
            return new Config(this.pDirThreshold, this.pFillThreshold, this.modelWarmupSamples, enabled);
        }
    }

    /**
     * Dual-gate validation result from the selection layer.
     */
    public static final class SelectionResult {
        public final boolean pDirGatePassed;
        public final boolean pFillGatePassed;
        public final boolean warmupGatePassed;
        public final boolean heuristicFallbackUsed;
        public final boolean allGatesPassed;
        public final double pDir;
        public final double pFill;
        public final int warmupCount;
        public final int totalVotSamples;

        public SelectionResult(boolean pDirGatePassed, boolean pFillGatePassed, boolean warmupGatePassed,
                boolean heuristicFallbackUsed,
                double pDir, double pFill, int warmupCount, int totalVotSamples) {
            this.pDirGatePassed = pDirGatePassed;
            this.pFillGatePassed = pFillGatePassed;
            this.warmupGatePassed = warmupGatePassed;
            this.heuristicFallbackUsed = heuristicFallbackUsed;
            this.allGatesPassed = (pDirGatePassed && pFillGatePassed && warmupGatePassed) || heuristicFallbackUsed;
            this.pDir = pDir;
            this.pFill = pFill;
            this.warmupCount = warmupCount;
            this.totalVotSamples = totalVotSamples;
        }

        @Override
        public String toString() {
            return String.format(
                    "SelectionResult{pDir=%.4f(%.0s), pFill=%.4f(%.0s), warmup=%d/%d, pass=%s}",
                    pDir, pDirGatePassed ? "✓" : "✗",
                    pFill, pFillGatePassed ? "✓" : "✗",
                    warmupCount, totalVotSamples,
                    allGatesPassed ? "YES" : "NO"
            );
        }
    }

    private final Config config;
    private final VotTracker votTracker;

    // Metrics for diagnostics
    private int armedSetups;
    private int gatePassCount;
    private int gateFailCount;
    private int durationNs;

    // ============= Constructor =============

    public SelectionLayer(VotTracker votTracker) {
        this(votTracker, new Config());
    }

    public SelectionLayer(VotTracker votTracker, Config config) {
        this.votTracker = votTracker;
        this.config = config != null ? config : new Config();
        this.armedSetups = 0;
        this.gatePassCount = 0;
        this.gateFailCount = 0;
    }

    // ============= Core Gate Logic =============

    /**
     * Evaluate gates for an ARMED setup.
     *
     * Appendix A8, Rule 4 — Gate 3 (Heuristic Fallback):
     * While samplesTrained &lt; modelWarmupSamples the P_dir and P_fill gates are
     * completely bypassed. The only gate is a raw-signal strength heuristic:
     *   zAbsorption >= 3.0, |zSweep| >= 2.5, distPlaybookConfidence >= 0.60.
     *
     * Post-warmup dual gates:
     *   Gate 1: P_dir >= config.pDirThreshold (default 0.55)
     *   Gate 2: P_fill >= config.pFillThreshold (default 0.60)
     *
     * @param features Current feature set (includes zAbsorption, zSweep, etc.)
     * @param queueAhead Queue position for fill estimation
     * @param spreadTicks Spread in ticks for fill estimation
     * @param placementLatencyNs Placement latency in nanoseconds
     * @return SelectionResult with gate pass/fail flags and probabilities
     */
    public SelectionResult evaluateDualGates(FeatureSet features, int queueAhead, int spreadTicks,
                                              long placementLatencyNs) {
        armedSetups++;

        if (!config.enabled || votTracker == null) {
            return new SelectionResult(true, true, true, false, 1.0, 1.0, config.modelWarmupSamples,
                    config.modelWarmupSamples);
        }

        int warmupCount = votTracker.sampleCount();
        boolean warmupPassed = warmupCount >= config.modelWarmupSamples;

        if (!warmupPassed) {
            // Gate 3: P_dir and P_fill are not evaluated — models are cold. Still compute for telemetry.
            boolean heuristicPass = features != null
                    && features.zAbsorption >= config.warmupHeuristicZAbsMin
                    && Math.abs(features.zSweep) >= config.warmupHeuristicZSweepMin
                    && features.distPlaybookConfidence >= config.warmupHeuristicDistConfMin;
            if (heuristicPass) {
                gatePassCount++;
            } else {
                gateFailCount++;
            }
            double pDir = votTracker.getProbabilityDir(features);
            double pFill = votTracker.getProbabilityFill(features, queueAhead, spreadTicks, placementLatencyNs);
            return new SelectionResult(true, true, false, heuristicPass,
                    pDir, pFill, warmupCount, config.modelWarmupSamples);
        }

        double pDir = votTracker.getProbabilityDir(features);
        double pFill = votTracker.getProbabilityFill(features, queueAhead, spreadTicks, placementLatencyNs);

        boolean pDirPassed = pDir >= config.pDirThreshold;
        boolean pFillPassed = pFill >= config.pFillThreshold;

        boolean allPass = pDirPassed && pFillPassed;
        if (allPass) {
            gatePassCount++;
        } else {
            gateFailCount++;
        }

        return new SelectionResult(pDirPassed, pFillPassed, true, false,
                pDir, pFill, warmupCount, config.modelWarmupSamples);
    }

    /**
     * Simpler overload for evaluating gates when using default queue/spread parameters.
     */
    public SelectionResult evaluateDualGates(FeatureSet features) {
        return evaluateDualGates(features, 0, 0, 0L);
    }

    /**
     * Check if a single setup passes all dual gates.
     * Convenience method for boolean verdict.
     */
    public boolean shouldFire(FeatureSet features, int queueAhead, int spreadTicks, long placementLatencyNs) {
        SelectionResult result = evaluateDualGates(features, queueAhead, spreadTicks, placementLatencyNs);
        return result.allGatesPassed;
    }

    public boolean shouldFire(FeatureSet features) {
        return shouldFire(features, 0, 0, 0L);
    }

    // ============= VOT Simulation Lifecycle =============

    /**
     * Register a virtual order on ARMED (creates VOT record).
     * This is called from Phase7StrategyFsm.ARMED → VALIDATING transition.
     *
     * Simulates:
     * - Queue position via order book depth
     * - Fill via FIFO queue model
     * - Markout at 10ms, 1s, 60s horizons
     * - Direction & fill labels from markout outcomes
     *
     * @param isBuy Buy (long) or sell (short) order
     * @param price Entry price in ticks
     * @param size Order size
     * @param features Current feature set
     * @param nowNs Current time in nanoseconds
     * @param queueAhead Estimated queue position
     * @param spreadTicks Spread at time of order
     * @param placementLatencyNs Latency to placement in nanoseconds
     */
    public void onArmedSetup(boolean isBuy, int price, int size, FeatureSet features, long nowNs,
                             int queueAhead, int spreadTicks, long placementLatencyNs) {
        if (votTracker == null) {
            return;
        }
        // VOT tracker handles simulation internally
        votTracker.onSignal(isBuy, price, size, features, nowNs,
                VotTracker.ORDER_TYPE_LIMIT, placementLatencyNs, queueAhead, spreadTicks);
    }

    /**
     * Process trades for VOT queue simulation (called from market data flow).
     * Updates virtual order fill positions via FIFO queue model.
     */
    public void onTrade(int price, int size, boolean isBidAggressor, long nowNs) {
        if (votTracker == null) {
            return;
        }
        votTracker.onTrade(price, size, isBidAggressor, nowNs);
    }

    /**
     * Periodic markout sampling (called from event loop timer tick).
     * Records markouts at 10ms, 1s, 60s horizons and updates model weights.
     */
    public void onTime(long nowNs) {
        if (votTracker == null) {
            return;
        }
        votTracker.onTime(nowNs);
    }

    // ============= Model & VOT Diagnostics =============

    /**
     * Get current model sample count (VOT records completed and labeled).
     */
    public int votSampleCount() {
        return votTracker != null ? votTracker.sampleCount() : 0;
    }

    /**
     * Get total signal count (ARMED setups registered with VOT).
     */
    public long votSignalCount() {
        return votTracker != null ? votTracker.signalCount() : 0L;
    }

    /**
     * Get warmup gate progress: samples / target.
     */
    public double warmupProgress() {
        int samples = votSampleCount();
        int target = config.modelWarmupSamples;
        if (target <= 0) {
            return 1.0;
        }
        return Math.min(1.0, (double) samples / target);
    }

    /**
     * Check if model is warmed up (ready for real trading).
     */
    public boolean isWarmupComplete() {
        return votSampleCount() >= config.modelWarmupSamples;
    }

    /**
     * Get gate pass rate since creation.
     */
    public double gatePassRate() {
        int total = gatePassCount + gateFailCount;
        if (total == 0) {
            return 0.0;
        }
        return (double) gatePassCount / total;
    }

    /**
     * Get armed setup count since creation.
     */
    public int armedSetupCount() {
        return armedSetups;
    }

    /**
     * Get gate pass count since creation.
     */
    public int gatePassCount() {
        return gatePassCount;
    }

    /**
     * Get gate fail count since creation.
     */
    public int gateFailCount() {
        return gateFailCount;
    }

    /**
     * Get average markout from completed VOTs (diagnostics).
     */
    public double markoutAverage() {
        return votTracker != null ? votTracker.markoutAvg() : 0.0;
    }

    /**
     * Check if VOT markout guardrail is healthy (diagnostics).
     */
    public boolean markoutGuardrailHealthy() {
        return votTracker == null || votTracker.guardrailHealthy();
    }

    /**
     * Reset diagnostics counters (for periodic reporting).
     */
    public void resetDiagnostics() {
        this.armedSetups = 0;
        this.gatePassCount = 0;
        this.gateFailCount = 0;
    }

    // ============= Configuration Access =============

    public double getPDirThreshold() {
        return config.pDirThreshold;
    }

    public double getPFillThreshold() {
        return config.pFillThreshold;
    }

    public int getModelWarmupSamples() {
        return config.modelWarmupSamples;
    }

    public boolean isEnabled() {
        return config.enabled;
    }

    public VotTracker getVotTracker() {
        return votTracker;
    }

    // ============= Utility Methods =============

    /**
     * Format diagnostics for logging.
     */
    public String getDiagnosticsString() {
        return String.format(
                "SelectionLayer{armed=%d, pass=%d, fail=%d, rate=%.2f%%, warmup=%d/%d, healthy=%s}",
                armedSetups, gatePassCount, gateFailCount, gatePassRate() * 100,
                votSampleCount(), config.modelWarmupSamples,
                markoutGuardrailHealthy() ? "OK" : "DEGRADED"
        );
    }

    @Override
    public String toString() {
        return getDiagnosticsString();
    }
}
