package com.asd.v12_2.core.signals;

/**
 * Phase 6 A-S-D SweepClusterer: groups trades by side with inter-trade gap ≤ 2ms (configurable).
 * <p>
 * Consecutive trades on the same side within the gap form one cluster. On gap or side flip the cluster
 * is finalized: <b>levelsCleared</b> (price range spanned), <b>velocity</b> (levels per second), and
 * <b>Z_sweep</b> = max(|Z_vel|, |Z_vol|) from the EWMA baselines (velocity and volume EwmaWelford).
 * Zero-allocation; mutable Cluster reused.
 */
public final class SweepClusterer {

    /** Phase 6: inter-trade gap threshold (default 2ms); trades within this are in the same cluster. */
    public static final long DEFAULT_GAP_NS = 2_000_000L;
    private static final double VEL_ALPHA = 0.2; // EWMA for velocity baseline
    private static final double VOL_ALPHA = 0.2; // EWMA for volume baseline
    private static final int REPLAY_SPARSE_CONTINUATION_MAX_PRICE_STEP_TICKS = 2;

    private final com.asd.v12_2.core.stats.EwmaWelford velocityStats = new com.asd.v12_2.core.stats.EwmaWelford(
            VEL_ALPHA);
    private final com.asd.v12_2.core.stats.EwmaWelford volumeStats = new com.asd.v12_2.core.stats.EwmaWelford(
            VOL_ALPHA);
    private long gapNs = DEFAULT_GAP_NS;
    private boolean replaySparseContinuationEnabled;
    private long replaySparseContinuationGapNs = DEFAULT_GAP_NS;
    private com.asd.v12_2.core.strategy.StrategyContext.DecisionTelemetry telemetry;

    public static final class Cluster {
        public boolean active;
        public boolean sellAggressor; // true if sells are hitting bids
        public int startPrice;
        public int endPrice;
        public int minPrice;
        public int maxPrice;
        public int totalVolume;
        public int levelsCleared;
        public int tradeCount;
        public int replaySparseBridgeCount;
        public int replayAdjacentComposeCount;
        public int replayAdjacentLevelsAdded;
        public long startNs;
        public long endNs;
        public long effectiveDurationNs;
        public long replaySparseGapSavedNs;
        public long replayAdjacentGapNs;
        public double velocity; // contracts per second (levelsCleared / duration_sec)
        public double zVel;      // z-score of velocity
        public double zVol;      // z-score of volume
        public double zSweep;    // Combined sweep confidence = max(|zVel|, |zVol|)

        public void reset() {
            active = false;
            sellAggressor = false;
            startPrice = 0;
            endPrice = 0;
            minPrice = 0;
            maxPrice = 0;
            totalVolume = 0;
            levelsCleared = 0;
            tradeCount = 0;
            replaySparseBridgeCount = 0;
            replayAdjacentComposeCount = 0;
            replayAdjacentLevelsAdded = 0;
            startNs = 0L;
            endNs = 0L;
            effectiveDurationNs = 0L;
            replaySparseGapSavedNs = 0L;
            replayAdjacentGapNs = 0L;
            velocity = 0.0;
            zVel = 0.0;
            zVol = 0.0;
            zSweep = 0.0;
        }
    }

    private final Cluster cluster = new Cluster();
    private final Cluster output = new Cluster();

    /**
     * Add a trade. Returns a finished cluster when a gap or side flip occurs; otherwise null.
     * 
     * Grouping logic:
     * - Gap: if nowNs - cluster.endNs > gapNs (default 2ms), emit cluster and start new one
     * - Side flip: if sellAggressor changes, emit cluster and start new one
     * - Within cluster: accumulate volume, update price range, increment levelsCleared
     */
    public Cluster onTrade(int price, int size, boolean sellAggressor, long nowNs) {
        if (!cluster.active) {
            cluster.active = true;
            cluster.sellAggressor = sellAggressor;
            cluster.startPrice = price;
            cluster.endPrice = price;
            cluster.minPrice = price;
            cluster.maxPrice = price;
            cluster.totalVolume = size;
            cluster.levelsCleared = 1;
            cluster.tradeCount = 1;
            cluster.startNs = nowNs;
            cluster.endNs = nowNs;
            cluster.effectiveDurationNs = 1L;
            return null;
        }
        boolean flip = cluster.sellAggressor != sellAggressor;
        long interTradeGapNs = nowNs - cluster.endNs;
        boolean gap = interTradeGapNs > gapNs;
        boolean bridgedReplaySparseGap = false;
        if (!flip && gap && shouldBridgeReplaySparseContinuation(price, sellAggressor, interTradeGapNs)) {
            gap = false;
            bridgedReplaySparseGap = true;
        }
        if (flip || gap) {
            // emit existing cluster
            finalizeCluster(cluster);
            copyCluster(cluster, output);
            if (telemetry != null) {
                telemetry.onSweepClusterEmitted(cluster.levelsCleared, cluster.replaySparseBridgeCount);
            }
            // start new
            cluster.active = true;
            cluster.sellAggressor = sellAggressor;
            cluster.startPrice = price;
            cluster.endPrice = price;
            cluster.minPrice = price;
            cluster.maxPrice = price;
            cluster.totalVolume = size;
            cluster.levelsCleared = 1;
            cluster.tradeCount = 1;
            cluster.startNs = nowNs;
            cluster.endNs = nowNs;
            cluster.effectiveDurationNs = 1L;
            cluster.replaySparseGapSavedNs = 0L;
            cluster.replaySparseBridgeCount = 0;
            return output;
        }
        // extend current cluster
        long effectiveGapNs = Math.max(1L, interTradeGapNs);
        if (bridgedReplaySparseGap) {
            effectiveGapNs = Math.max(1L, gapNs);
            long savedGapNs = Math.max(0L, interTradeGapNs - effectiveGapNs);
            cluster.replaySparseBridgeCount++;
            cluster.replaySparseGapSavedNs += savedGapNs;
            if (telemetry != null) {
                telemetry.onReplaySparseSweepBridge(savedGapNs);
            }
        }
        cluster.endPrice = price;
        if (price < cluster.minPrice) {
            cluster.minPrice = price;
        }
        if (price > cluster.maxPrice) {
            cluster.maxPrice = price;
        }
        cluster.totalVolume += size;
        cluster.levelsCleared = Math.max(cluster.levelsCleared, (cluster.maxPrice - cluster.minPrice) + 1);
        cluster.tradeCount++;
        cluster.endNs = nowNs;
        cluster.effectiveDurationNs += effectiveGapNs;
        return null;
    }

    public void setGapNs(long gapNs) {
        this.gapNs = gapNs > 0 ? gapNs : DEFAULT_GAP_NS;
    }

    /**
     * Replay-only sparse continuation bridge. This keeps same-side sparse prints together when the
     * next trade is still progressing in the same sweep direction and only slightly beyond the
     * configured gap, which is common on replay tapes with thin timestamp spacing.
     */
    public void configureReplaySparseContinuation(boolean enabled, long continuationGapNs) {
        this.replaySparseContinuationEnabled = enabled;
        this.replaySparseContinuationGapNs = continuationGapNs > 0 ? continuationGapNs : gapNs;
    }

    public void setDecisionTelemetry(com.asd.v12_2.core.strategy.StrategyContext.DecisionTelemetry telemetry) {
        this.telemetry = telemetry;
    }

    public void reset() {
        cluster.reset();
        output.reset();
        velocityStats.reset();
        volumeStats.reset();
    }

    /**
     * Finalize cluster: velocity = levelsCleared / duration_sec; Z_sweep = max(|Z_vel|, |Z_vol|) from EWMA baseline.
     */
    private void finalizeCluster(Cluster c) {
        long duration = Math.max(1L, c.effectiveDurationNs);
        // Velocity defined as levels cleared per second.
        double velocity = (c.levelsCleared * 1_000_000_000.0) / duration;
        c.velocity = velocity;
        c.zVel = velocityStats.scoreAndUpdate(velocity);
        c.zVol = volumeStats.scoreAndUpdate(c.totalVolume);
        // Combined sweep intensity: use maximum absolute z-score
        c.zSweep = Math.max(Math.abs(c.zVel), Math.abs(c.zVol));
    }

    private void copyCluster(Cluster src, Cluster dst) {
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

    private boolean shouldBridgeReplaySparseContinuation(int price, boolean sellAggressor, long interTradeGapNs) {
        if (!replaySparseContinuationEnabled || interTradeGapNs <= gapNs || interTradeGapNs > replaySparseContinuationGapNs) {
            return false;
        }
        if (cluster.sellAggressor != sellAggressor) {
            return false;
        }
        int continuationTicks = sellAggressor ? cluster.endPrice - price : price - cluster.endPrice;
        return continuationTicks >= 0 && continuationTicks <= REPLAY_SPARSE_CONTINUATION_MAX_PRICE_STEP_TICKS;
    }

    // ============= Introspection =============

    /**
     * Get velocity EWMA tracker (for testing or external updates).
     */
    public com.asd.v12_2.core.stats.EwmaWelford velocityStats() {
        return velocityStats;
    }

    /**
     * Get volume EWMA tracker (for testing or external updates).
     */
    public com.asd.v12_2.core.stats.EwmaWelford volumeStats() {
        return volumeStats;
    }

    /**
     * Debug: Get the current (non-finalized) cluster.
     */
    public Cluster currentCluster() {
        return cluster;
    }

    /**
     * Debug: Get the last emitted cluster.
     */
    public Cluster lastEmittedCluster() {
        return output;
    }
}
