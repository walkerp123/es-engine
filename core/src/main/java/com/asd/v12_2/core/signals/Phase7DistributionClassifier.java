package com.asd.v12_2.core.signals;

/**
 * Phase 7: Post-sweep displacement / distribution classifier.
 *
 * BL.3 Appendix D.8 requires continuation and reversal to be scored as separate paths.
 * This classifier therefore measures:
 * - follow-through in the sweep direction
 * - max adverse excursion against the sweep direction
 * - retrace ratio relative to the original sweep
 * - separate continuation and reversal scores
 *
 * Legacy refill / OFI / restoration metrics remain available as supplemental telemetry.
 */
public final class Phase7DistributionClassifier {

    // Default post-sweep observation window: 5ms
    public static final long DEFAULT_WINDOW_NS = 5_000_000L;

    // Refill thresholds: >70% indicates FADE, <30% indicates VACUUM
    private static final double DEFAULT_REFILL_HIGH = 0.70;
    private static final double DEFAULT_REFILL_LOW = 0.30;

    // Confidence threshold: output only if combined confidence ≥ threshold
    private static final double DEFAULT_CONF_MIN = 0.65;
    private static final double SCORE_SCALE = 3.0;
    private static final double SCORE_MARGIN = 0.25;
    private static final double EPS = 1e-9;
    private static final int DEFAULT_REPLAY_SPARSE_BOOK_MAX_ORDERS = 4;
    private static final int DEFAULT_REPLAY_SPARSE_WIDE_SPREAD_TICKS = 8;

    public enum NoneReason {
        NONE,
        WINDOW_ACTIVE,
        NO_REFERENCE_PRICE,
        NO_DISPLACEMENT,
        LOW_CONFIDENCE_CONTINUATION,
        LOW_CONFIDENCE_REVERSAL,
        BALANCED_SPLIT
    }

    // Window state
    private boolean windowActive;
    private long windowEndNs;
    private int absorptionTick;
    private byte absorptionSide;      // SIDE_BID or SIDE_ASK (where sweep was absorbed)
    private boolean sweepIsBuy;       // True if sweep was bid-side (sell aggressor)

    // Snapshot at window start
    private int bestBid0;
    private int bestAsk0;
    private int depthAtAbsorption0;    // Depth at absorption tick at start
    private int bidDepthAtBest0;       // Depth at best bid at start
    private int askDepthAtBest0;       // Depth at best ask at start

    // Tracked during window
    private int lastBestBid;
    private int lastBestAsk;
    private int lastDepthAtAbsorption;
    private int maxBidRestoration;    // Max increase in bid depth since window start
    private int maxAskRestoration;    // Max increase in ask depth since window start
    private long buyVolumeWindow;     // Cumulative buy volume during window
    private long sellVolumeWindow;    // Cumulative sell volume during window
    private int referencePrice0;
    private int lastReferencePrice;
    private double maxFavorableTicks;
    private double maxAdverseTicks;
    private double sweepProgressTicks;

    // Configuration
    private long windowNs = DEFAULT_WINDOW_NS;
    private double refillHigh = DEFAULT_REFILL_HIGH;
    private double refillLow = DEFAULT_REFILL_LOW;
    private double confMin = DEFAULT_CONF_MIN;
    private boolean replaySparseReferenceEnabled;
    private int replaySparseReferenceMaxBookOrders = DEFAULT_REPLAY_SPARSE_BOOK_MAX_ORDERS;
    private int replaySparseReferenceWideSpreadTicks = DEFAULT_REPLAY_SPARSE_WIDE_SPREAD_TICKS;
    private boolean replaySparseReferenceActive;

    // Output structure
    public static final class Classification {
        public double depthRefillRatio;
        public double ofiImpulse;
        public double restorationAsym;
        public double followThroughTicks;
        public double maxAdverseExcursionTicks;
        public double retraceRatio;
        public double continuationScore;
        public double reversalScore;
        public double sweepProgressTicks;
        public double referenceDeltaTicks;
        public NoneReason noneReason;
        public double confidence;
        public Playbook playbook;
        public boolean completed;

        @Override
        public String toString() {
            return String.format("Classification{refill=%.2f, ofi=%.0f, restAsym=%.0f, conf=%.2f, pb=%s, done=%s}",
                    depthRefillRatio, ofiImpulse, restorationAsym, confidence, playbook, completed);
        }
    }

    public enum Playbook {
        NONE(0),
        FADE(1),
        VACUUM(2);

        public final int code;
        Playbook(int code) {
            this.code = code;
        }
    }

    private final Classification classification = new Classification();

    /**
     * Begin a new post-sweep measurement window.
     * Called when a sweep cluster is finalized.
     *
     * @param cluster         The completed sweep cluster
     * @param absorptionSide  SIDE_BID or SIDE_ASK (where the sweep was absorbed)
     * @param absorptionTick  The price tick at which absorption occurred
     * @param bestBid         Current best bid
     * @param bestAsk         Current best ask
     * @param depthAbsorption Depth at absorption tick
     * @param bidDepthBest    Depth at best bid
     * @param askDepthBest    Depth at best ask
     */
    public void begin(SweepClusterer.Cluster cluster, byte absorptionSide, int absorptionTick,
                      int bestBid, int bestAsk, int depthAbsorption,
                      int bidDepthBest, int askDepthBest, int bookOrders) {
        if (cluster == null) {
            return;
        }
        if (absorptionSide == com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN
                || absorptionTick == Integer.MIN_VALUE) {
            return;
        }

        this.sweepIsBuy = !cluster.sellAggressor;
        this.windowEndNs = cluster.endNs + windowNs;
        this.absorptionSide = absorptionSide;
        this.absorptionTick = absorptionTick;

        // Snapshot initial state
        this.bestBid0 = bestBid;
        this.bestAsk0 = bestAsk;
        this.depthAtAbsorption0 = Math.max(0, depthAbsorption);
        this.bidDepthAtBest0 = Math.max(0, bidDepthBest);
        this.askDepthAtBest0 = Math.max(0, askDepthBest);

        // Reset tracking variables
        this.lastBestBid = bestBid;
        this.lastBestAsk = bestAsk;
        this.lastDepthAtAbsorption = this.depthAtAbsorption0;
        this.replaySparseReferenceActive = shouldUseReplaySparseTouchReference(bestBid, bestAsk, bookOrders);
        this.referencePrice0 = resolveReferencePrice(bestBid, bestAsk);
        this.lastReferencePrice = this.referencePrice0;
        this.maxFavorableTicks = 0.0;
        this.maxAdverseTicks = 0.0;
        this.sweepProgressTicks = Math.max(1.0,
                Math.max(Math.abs(cluster.endPrice - cluster.startPrice), cluster.levelsCleared - 1));
        this.maxBidRestoration = 0;
        this.maxAskRestoration = 0;
        this.buyVolumeWindow = 0L;
        this.sellVolumeWindow = 0L;

        // Activate window
        this.windowActive = true;
        classification.completed = false;
        classification.playbook = Playbook.NONE;
        classification.confidence = 0.0;
        classification.noneReason = NoneReason.WINDOW_ACTIVE;
    }

    /**
     * Record trades occurring during the observation window.
     * The direction indicates whether this trade was a buy or sell aggressor.
     */
    public void onTrade(boolean isBidAggressor, long size) {
        if (!windowActive || size <= 0) {
            return;
        }
        if (isBidAggressor) {
            buyVolumeWindow += size;
        } else {
            sellVolumeWindow += size;
        }
    }

    /**
     * Sample the current order book state. Returns the Classification when the window is active.
     * When the window expires, returns Classification with completed=true.
     *
     * @param nowNs               Current timestamp (nanoseconds)
     * @param depthAbsorption     Current depth at absorption tick
     * @param bestBid             Current best bid
     * @param bestAsk             Current best ask
     * @param bidDepthBest        Current depth at best bid
     * @param askDepthBest        Current depth at best ask
     * @return Classification with current metrics, or null if window is not active
     */
    public Classification sample(long nowNs, int depthAbsorption, int bestBid, int bestAsk,
                                  int bidDepthBest, int askDepthBest) {
        if (!windowActive) {
            return null;
        }

        // Update last observation
        lastBestBid = bestBid;
        lastBestAsk = bestAsk;
        lastDepthAtAbsorption = Math.max(0, depthAbsorption);

        // Track maximum restoration at each side
        int bidDelta = Math.max(0, bidDepthBest) - bidDepthAtBest0;
        if (bidDelta > maxBidRestoration) {
            maxBidRestoration = bidDelta;
        }
        int askDelta = Math.max(0, askDepthBest) - askDepthAtBest0;
        if (askDelta > maxAskRestoration) {
            maxAskRestoration = askDelta;
        }
        updateReferenceProgress(bestBid, bestAsk);

        // Check window expiry
        boolean done = nowNs >= windowEndNs;
        updateClassification(done);
        classification.completed = done;
        if (done) {
            windowActive = false;
        }

        return classification;
    }

    /**
     * Check if the observation window is still active.
     */
    public boolean isWindowActive() {
        return windowActive;
    }

    /**
     * Absorption price tick (for sampling depth at absorption level).
     */
    public int getAbsorptionTick() {
        return absorptionTick;
    }

    /**
     * Absorption side (SIDE_BID or SIDE_ASK) for depth sampling.
     */
    public byte getAbsorptionSide() {
        return absorptionSide;
    }

    /**
     * Set the post-sweep observation window duration (in nanoseconds).
     */
    public void setWindowNs(long windowNs) {
        this.windowNs = windowNs > 0 ? windowNs : DEFAULT_WINDOW_NS;
    }

    /**
     * Configure the refill ratio thresholds and confidence threshold.
     * High refill ratio threshold: a level ≥ this triggers FADE classification.
     * Low refill ratio threshold: a level ≤ this triggers VACUUM classification.
     * Confidence threshold: minimum combined confidence to emit a classification.
     */
    public void setThresholds(double refillHigh, double refillLow, double confMin) {
        if (refillHigh >= 0.0) {
            this.refillHigh = refillHigh;
        }
        if (refillLow >= 0.0) {
            this.refillLow = refillLow;
        }
        if (confMin >= 0.0) {
            this.confMin = confMin;
        }
    }

    public void configureReplaySparseReference(boolean enabled, int maxBookOrders, int wideSpreadTicks) {
        this.replaySparseReferenceEnabled = enabled;
        this.replaySparseReferenceMaxBookOrders = maxBookOrders > 0
                ? maxBookOrders
                : DEFAULT_REPLAY_SPARSE_BOOK_MAX_ORDERS;
        this.replaySparseReferenceWideSpreadTicks = wideSpreadTicks > 0
                ? wideSpreadTicks
                : DEFAULT_REPLAY_SPARSE_WIDE_SPREAD_TICKS;
        if (!enabled) {
            this.replaySparseReferenceActive = false;
        }
    }

    public boolean isReplaySparseReferenceActive() {
        return replaySparseReferenceActive;
    }

    /**
     * Reset the classifier to initial state.
     */
    public void reset() {
        windowActive = false;
        sweepIsBuy = false;
        windowEndNs = 0L;
        absorptionTick = Integer.MIN_VALUE;
        absorptionSide = com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN;
        bestBid0 = Integer.MIN_VALUE;
        bestAsk0 = Integer.MAX_VALUE;
        depthAtAbsorption0 = 0;
        bidDepthAtBest0 = 0;
        askDepthAtBest0 = 0;
        lastBestBid = Integer.MIN_VALUE;
        lastBestAsk = Integer.MAX_VALUE;
        lastDepthAtAbsorption = 0;
        maxBidRestoration = 0;
        maxAskRestoration = 0;
        buyVolumeWindow = 0L;
        sellVolumeWindow = 0L;
        referencePrice0 = Integer.MIN_VALUE;
        lastReferencePrice = Integer.MIN_VALUE;
        maxFavorableTicks = 0.0;
        maxAdverseTicks = 0.0;
        sweepProgressTicks = 0.0;
        classification.depthRefillRatio = 0.0;
        classification.ofiImpulse = 0.0;
        classification.restorationAsym = 0.0;
        classification.followThroughTicks = 0.0;
        classification.maxAdverseExcursionTicks = 0.0;
        classification.retraceRatio = 0.0;
        classification.continuationScore = 0.0;
        classification.reversalScore = 0.0;
        classification.sweepProgressTicks = 0.0;
        classification.referenceDeltaTicks = 0.0;
        classification.noneReason = NoneReason.NONE;
        classification.confidence = 0.0;
        classification.playbook = Playbook.NONE;
        classification.completed = false;
        replaySparseReferenceActive = false;
    }

    // ============= Private Methods =============

    /**
     * Compute the final classification when the window completes or upon query.
     * The classification is only emitted if confidence ≥ confMin.
     */
    private void updateClassification(boolean finalize) {
        // Calculate refill ratio
        int denom = depthAtAbsorption0 > 0 ? depthAtAbsorption0 : 1;
        classification.depthRefillRatio = lastDepthAtAbsorption / (double) denom;

        // Calculate OFI impulse (buy volume - sell volume)
        classification.ofiImpulse = buyVolumeWindow - sellVolumeWindow;

        // Calculate restoration asymmetry
        classification.restorationAsym = maxBidRestoration - maxAskRestoration;
        classification.sweepProgressTicks = sweepProgressTicks;
        double finalDirectionalTicks = directionalTicks(lastReferencePrice);
        classification.referenceDeltaTicks = finalDirectionalTicks;
        classification.followThroughTicks = Math.max(0.0, finalDirectionalTicks);
        classification.maxAdverseExcursionTicks = maxAdverseTicks;
        classification.retraceRatio = maxAdverseTicks / Math.max(EPS, sweepProgressTicks);
        double ftNorm = classification.followThroughTicks / Math.max(EPS, sweepProgressTicks);
        double rrNorm = classification.retraceRatio;
        classification.continuationScore = sigmoid(SCORE_SCALE * (ftNorm - rrNorm - SCORE_MARGIN));
        classification.reversalScore = sigmoid(SCORE_SCALE * (rrNorm - ftNorm - SCORE_MARGIN));

        if (!finalize) {
            // During window, classification is NONE until finalization
            classification.playbook = Playbook.NONE;
            classification.confidence = 0.0;
            classification.noneReason = NoneReason.WINDOW_ACTIVE;
            return;
        }
        double continuation = classification.continuationScore;
        double reversal = classification.reversalScore;
        classification.confidence = Math.max(continuation, reversal);
        if (continuation >= confMin && continuation > reversal) {
            classification.playbook = Playbook.VACUUM;
            classification.noneReason = NoneReason.NONE;
        } else if (reversal >= confMin && reversal > continuation) {
            classification.playbook = Playbook.FADE;
            classification.noneReason = NoneReason.NONE;
        } else {
            classification.playbook = Playbook.NONE;
            classification.noneReason = classifyNoneReason(finalDirectionalTicks, continuation, reversal,
                    classification.confidence);
        }
    }

    private NoneReason classifyNoneReason(double finalDirectionalTicks,
                                          double continuation,
                                          double reversal,
                                          double confidence) {
        if (referencePrice0 == Integer.MIN_VALUE || lastReferencePrice == Integer.MIN_VALUE) {
            return NoneReason.NO_REFERENCE_PRICE;
        }
        if (Math.abs(finalDirectionalTicks) < EPS && maxAdverseTicks < EPS) {
            return NoneReason.NO_DISPLACEMENT;
        }
        double delta = Math.abs(continuation - reversal);
        if (delta < 0.05) {
            return NoneReason.BALANCED_SPLIT;
        }
        if (confidence < confMin) {
            return continuation > reversal
                    ? NoneReason.LOW_CONFIDENCE_CONTINUATION
                    : NoneReason.LOW_CONFIDENCE_REVERSAL;
        }
        return NoneReason.BALANCED_SPLIT;
    }

    private void updateReferenceProgress(int bestBid, int bestAsk) {
        int ref = resolveReferencePrice(bestBid, bestAsk);
        if (ref == Integer.MIN_VALUE) {
            return;
        }
        lastReferencePrice = ref;
        double directionalTicks = directionalTicks(ref);
        if (directionalTicks >= 0.0) {
            maxFavorableTicks = Math.max(maxFavorableTicks, directionalTicks);
        } else {
            maxAdverseTicks = Math.max(maxAdverseTicks, -directionalTicks);
        }
    }

    private double directionalTicks(int referencePrice) {
        if (referencePrice == Integer.MIN_VALUE || referencePrice0 == Integer.MIN_VALUE) {
            return 0.0;
        }
        return sweepIsBuy ? (referencePrice - referencePrice0) : (referencePrice0 - referencePrice);
    }

    private int resolveReferencePrice(int bestBid, int bestAsk) {
        if (replaySparseReferenceActive) {
            int touch = sweepIsBuy ? bestAsk : bestBid;
            if (touch == Integer.MIN_VALUE || touch == Integer.MAX_VALUE) {
                touch = bestBid != Integer.MIN_VALUE ? bestBid : bestAsk;
            }
            if (touch != Integer.MIN_VALUE && touch != Integer.MAX_VALUE) {
                return touch;
            }
        }
        int mid = computeMid(bestBid, bestAsk);
        if (mid != Integer.MIN_VALUE) {
            return mid;
        }
        int ref = sweepIsBuy ? bestAsk : bestBid;
        if (ref == Integer.MIN_VALUE || ref == Integer.MAX_VALUE) {
            ref = bestBid != Integer.MIN_VALUE ? bestBid : bestAsk;
        }
        if (ref == Integer.MIN_VALUE || ref == Integer.MAX_VALUE) {
            return absorptionTick;
        }
        return ref;
    }

    /**
     * Compute mid price safely, with fallback to best opposite side.
     */
    private int computeMid(int bestBid, int bestAsk) {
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

    private boolean shouldUseReplaySparseTouchReference(int bestBid, int bestAsk, int bookOrders) {
        if (!replaySparseReferenceEnabled || bookOrders <= 0 || bookOrders > replaySparseReferenceMaxBookOrders) {
            return false;
        }
        boolean hasBid = bestBid != Integer.MIN_VALUE;
        boolean hasAsk = bestAsk != Integer.MAX_VALUE;
        if (hasBid != hasAsk) {
            return true;
        }
        if (!hasBid || !hasAsk) {
            return false;
        }
        return bestAsk - bestBid >= replaySparseReferenceWideSpreadTicks;
    }

    private double safeDenom(double v) {
        return v > 0.0 ? v : 1.0;
    }

    private double clamp01(double v) {
        return Math.max(0.0, Math.min(1.0, v));
    }

    private double sigmoid(double x) {
        return 1.0 / (1.0 + Math.exp(-x));
    }
}
