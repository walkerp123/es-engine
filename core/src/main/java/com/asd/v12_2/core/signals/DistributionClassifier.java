package com.asd.v12_2.core.signals;

/**
 * Post-sweep displacement / distribution classifier.
 *
 * D.8 alignment:
 * - observe a short confirmation window after the sweep
 * - compute follow-through (FT) and max adverse excursion (MAE)
 * - derive retrace ratio (RR = MAE / |delta_sweep|)
 * - score continuation and reversal separately
 * - keep continuation and reversal as distinct playbooks
 *
 * Legacy refill / OFI / restoration metrics are still recorded as supplemental telemetry.
 */
public final class DistributionClassifier {

    public static final long DEFAULT_WINDOW_NS = 5_000_000L; // 5ms
    private static final double DEFAULT_REFILL_HIGH = 0.7;
    private static final double DEFAULT_REFILL_LOW = 0.3;
    private static final double DEFAULT_CONF_MIN = 0.6;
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

    private boolean windowActive;
    private boolean sweepIsBuy;
    private long windowEndNs;
    private int absorptionTick;
    private byte absorptionSide;
    private int bestBid0;
    private int bestAsk0;
    private int midTick0;
    private int depthAbs0;
    private int bidDepth0;
    private int askDepth0;
    private int lastBestBid;
    private int lastBestAsk;
    private int lastDepthAbs;
    private int maxBidRestoration;
    private int maxAskRestoration;
    private int buyVol;
    private int sellVol;
    private int referencePrice0;
    private int lastReferencePrice;
    private double maxFavorableTicks;
    private double maxAdverseTicks;
    private double sweepProgressTicks;
    private long windowNs = DEFAULT_WINDOW_NS;
    private double distRefillHigh = DEFAULT_REFILL_HIGH;
    private double distRefillLow = DEFAULT_REFILL_LOW;
    private double distConfMin = DEFAULT_CONF_MIN;
    private boolean replaySparseReferenceEnabled;
    private int replaySparseReferenceMaxBookOrders = DEFAULT_REPLAY_SPARSE_BOOK_MAX_ORDERS;
    private int replaySparseReferenceWideSpreadTicks = DEFAULT_REPLAY_SPARSE_WIDE_SPREAD_TICKS;
    private boolean replaySparseReferenceActive;

    public static final class Features {
        public double refillRatio;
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
        public double playbookConfidence;
        public Playbook playbook;
        public boolean completed;
    }

    public enum Playbook {
        NONE,
        FADE,
        VACUUM
    }

    private final Features features = new Features();

    /**
     * Start a post-sweep measurement window.
     */
    public void begin(SweepClusterer.Cluster cluster, byte absorptionSide, int absorptionTick,
                      int bestBid, int bestAsk, int depthAtAbsorption,
                      int bidDepthAtBest, int askDepthAtBest, int bookOrders) {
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
        this.bestBid0 = bestBid;
        this.bestAsk0 = bestAsk;
        this.midTick0 = computeMid(bestBid, bestAsk);
        this.depthAbs0 = Math.max(0, depthAtAbsorption);
        this.bidDepth0 = Math.max(0, bidDepthAtBest);
        this.askDepth0 = Math.max(0, askDepthAtBest);
        this.lastBestBid = bestBid;
        this.lastBestAsk = bestAsk;
        this.lastDepthAbs = this.depthAbs0;
        this.replaySparseReferenceActive = shouldUseReplaySparseTouchReference(bestBid, bestAsk, bookOrders);
        this.referencePrice0 = resolveReferencePrice(bestBid, bestAsk);
        this.lastReferencePrice = this.referencePrice0;
        this.maxFavorableTicks = 0.0;
        this.maxAdverseTicks = 0.0;
        this.sweepProgressTicks = Math.max(1.0,
                Math.max(Math.abs(cluster.endPrice - cluster.startPrice), cluster.levelsCleared - 1));
        this.maxBidRestoration = 0;
        this.maxAskRestoration = 0;
        this.buyVol = 0;
        this.sellVol = 0;
        this.windowActive = true;
        features.completed = false;
        features.playbook = Playbook.NONE;
        features.playbookConfidence = 0.0;
        features.noneReason = NoneReason.WINDOW_ACTIVE;
    }

    public void onTrade(boolean isBidAggressor, int size) {
        if (!windowActive || size <= 0) {
            return;
        }
        if (isBidAggressor) {
            buyVol += size;
        } else {
            sellVol += size;
        }
    }

    /**
     * Sample current book state; returns features if the window is active.
     * When the window expires, completed=true and the window is closed.
     */
    public Features sample(long nowNs, int depthAtAbsorption, int bestBid, int bestAsk,
                           int bidDepthAtBest, int askDepthAtBest) {
        if (!windowActive) {
            return null;
        }
        lastBestBid = bestBid;
        lastBestAsk = bestAsk;
        lastDepthAbs = Math.max(0, depthAtAbsorption);
        int bidDelta = Math.max(0, bidDepthAtBest) - bidDepth0;
        if (bidDelta > maxBidRestoration) {
            maxBidRestoration = bidDelta;
        }
        int askDelta = Math.max(0, askDepthAtBest) - askDepth0;
        if (askDelta > maxAskRestoration) {
            maxAskRestoration = askDelta;
        }
        updateReferenceProgress(bestBid, bestAsk);
        boolean done = nowNs >= windowEndNs;
        updateFeatures(done);
        features.completed = done;
        if (done) {
            windowActive = false;
        }
        return features;
    }

    public boolean isWindowActive() {
        return windowActive;
    }

    public int targetPriceTick() {
        return absorptionTick;
    }

    public byte targetSide() {
        return absorptionSide;
    }

    public void setWindowNs(long windowNs) {
        this.windowNs = windowNs > 0 ? windowNs : DEFAULT_WINDOW_NS;
    }

    public void setThresholds(double refillHigh, double refillLow, double confMin) {
        if (refillHigh >= 0.0) {
            this.distRefillHigh = refillHigh;
        }
        if (refillLow >= 0.0) {
            this.distRefillLow = refillLow;
        }
        if (confMin >= 0.0) {
            this.distConfMin = confMin;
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

    public void reset() {
        windowActive = false;
        sweepIsBuy = false;
        windowEndNs = 0L;
        absorptionTick = 0;
        absorptionSide = com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN;
        bestBid0 = 0;
        bestAsk0 = 0;
        midTick0 = 0;
        depthAbs0 = 0;
        bidDepth0 = 0;
        askDepth0 = 0;
        lastBestBid = 0;
        lastBestAsk = 0;
        lastDepthAbs = 0;
        maxBidRestoration = 0;
        maxAskRestoration = 0;
        buyVol = 0;
        sellVol = 0;
        referencePrice0 = Integer.MIN_VALUE;
        lastReferencePrice = Integer.MIN_VALUE;
        maxFavorableTicks = 0.0;
        maxAdverseTicks = 0.0;
        sweepProgressTicks = 0.0;
        features.refillRatio = 0.0;
        features.ofiImpulse = 0.0;
        features.restorationAsym = 0.0;
        features.followThroughTicks = 0.0;
        features.maxAdverseExcursionTicks = 0.0;
        features.retraceRatio = 0.0;
        features.continuationScore = 0.0;
        features.reversalScore = 0.0;
        features.sweepProgressTicks = 0.0;
        features.referenceDeltaTicks = 0.0;
        features.noneReason = NoneReason.NONE;
        features.playbookConfidence = 0.0;
        features.playbook = Playbook.NONE;
        features.completed = false;
        replaySparseReferenceActive = false;
    }

    private void updateFeatures(boolean finalize) {
        int denom = depthAbs0 > 0 ? depthAbs0 : 1;
        features.refillRatio = lastDepthAbs / (double) denom;
        features.ofiImpulse = buyVol - sellVol;
        features.restorationAsym = maxBidRestoration - maxAskRestoration;
        features.sweepProgressTicks = sweepProgressTicks;
        double finalDirectionalTicks = directionalTicks(lastReferencePrice);
        features.referenceDeltaTicks = finalDirectionalTicks;
        features.followThroughTicks = Math.max(0.0, finalDirectionalTicks);
        features.maxAdverseExcursionTicks = maxAdverseTicks;
        features.retraceRatio = maxAdverseTicks / Math.max(EPS, sweepProgressTicks);
        double ftNorm = features.followThroughTicks / Math.max(EPS, sweepProgressTicks);
        double rrNorm = features.retraceRatio;
        features.continuationScore = sigmoid(SCORE_SCALE * (ftNorm - rrNorm - SCORE_MARGIN));
        features.reversalScore = sigmoid(SCORE_SCALE * (rrNorm - ftNorm - SCORE_MARGIN));
        if (!finalize) {
            features.playbook = Playbook.NONE;
            features.playbookConfidence = 0.0;
            features.noneReason = NoneReason.WINDOW_ACTIVE;
            return;
        }
        double continuation = features.continuationScore;
        double reversal = features.reversalScore;
        features.playbookConfidence = Math.max(continuation, reversal);
        if (continuation >= distConfMin && continuation > reversal) {
            features.playbook = Playbook.VACUUM;
            features.noneReason = NoneReason.NONE;
        } else if (reversal >= distConfMin && reversal > continuation) {
            features.playbook = Playbook.FADE;
            features.noneReason = NoneReason.NONE;
        } else {
            features.playbook = Playbook.NONE;
            features.noneReason = classifyNoneReason(finalDirectionalTicks, continuation, reversal,
                    features.playbookConfidence);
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
        if (confidence < distConfMin) {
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
        if (v < 0.0) {
            return 0.0;
        }
        if (v > 1.0) {
            return 1.0;
        }
        return v;
    }

    private double sigmoid(double x) {
        return 1.0 / (1.0 + Math.exp(-x));
    }
}
