package com.asd.v12_2.core.ml;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.stats.FeatureSet;
import com.asd.v12_2.core.ml.MarkoutTracker;

/**
 * Virtual Order Trainer (VOT): simulates FIFO fills for virtual orders and feeds outcomes to the learner.
 * All state is stored in primitive arrays to avoid allocations.
 * 
 * ZERO-GC DESIGN: Model cache uses fixed-size arrays instead of ConcurrentHashMap.
 */
public final class VotTracker {

    /**
     * Snapshot of ML model state for persistence across addon reloads.
     * This prevents warmup samples from resetting to 0 on each reload.
     */
    public static final class ModelSnapshot {
        public final double[] dirWeights;
        public final double[] fillWeights;
        public final int fillLabelCount;
        public final long signalCount;
        public final MarkoutTracker.Snapshot markoutSnapshot;
        public final long createdAtNs;

        public ModelSnapshot(double[] dirWeights, double[] fillWeights, int fillLabelCount, 
                             long signalCount, MarkoutTracker.Snapshot markoutSnapshot) {
            this.dirWeights = dirWeights;
            this.fillWeights = fillWeights;
            this.fillLabelCount = fillLabelCount;
            this.signalCount = signalCount;
            this.markoutSnapshot = markoutSnapshot;
            this.createdAtNs = System.nanoTime();
        }
    }

    /** Maximum number of cached instrument models (fixed-size for zero-GC). */
    private static final int MAX_CACHE_SIZE = 16;

    /**
     * Thread-confined cache: only the engine/strategy thread may call saveToCache, clearCache,
     * clearAllCaches, and restoreFromCache. No synchronization required; pre-allocated parallel
     * arrays are written and read by a single thread.
     */
    private static final String[] CACHE_ALIASES = new String[MAX_CACHE_SIZE];
    private static final ModelSnapshot[] CACHE_SNAPSHOTS = new ModelSnapshot[MAX_CACHE_SIZE];
    private static int cacheSize = 0;

    /** Save current model state to the static cache. Call only from engine/strategy thread. */
    public static void saveToCache(String alias, VotTracker vot) {
        if (alias == null || vot == null) {
            return;
        }
        ModelSnapshot snap = vot.snapshot();
        
        // Linear scan to find existing or empty slot
        for (int i = 0; i < MAX_CACHE_SIZE; i++) {
            if (alias.equals(CACHE_ALIASES[i])) {
                CACHE_SNAPSHOTS[i] = snap;
                return;
            }
            if (CACHE_ALIASES[i] == null && i < cacheSize + 1) {
                CACHE_ALIASES[i] = alias;
                CACHE_SNAPSHOTS[i] = snap;
                if (i == cacheSize) {
                    cacheSize++;
                }
                return;
            }
        }
        // Cache full - evict oldest (LRU could be added but linear scan is fast for N < 20)
        CACHE_ALIASES[0] = alias;
        CACHE_SNAPSHOTS[0] = snap;
    }

    /** Restore model state from the static cache. Returns true if restored. */
    public static boolean restoreFromCache(String alias, VotTracker vot) {
        if (alias == null || vot == null) {
            return false;
        }
        // Linear scan - acceptable for small cache size
        for (int i = 0; i < cacheSize && i < MAX_CACHE_SIZE; i++) {
            if (alias.equals(CACHE_ALIASES[i])) {
                ModelSnapshot snap = CACHE_SNAPSHOTS[i];
                if (snap != null) {
                    vot.restore(snap);
                    return true;
                }
            }
        }
        return false;
    }

    /** Clear the cache for a specific alias. Call only from engine/strategy thread. */
    public static void clearCache(String alias) {
        if (alias == null) {
            return;
        }
        for (int i = 0; i < cacheSize && i < MAX_CACHE_SIZE; i++) {
            if (alias.equals(CACHE_ALIASES[i])) {
                CACHE_ALIASES[i] = null;
                CACHE_SNAPSHOTS[i] = null;
                // Compact array if cleared entry is not last
                if (i < cacheSize - 1) {
                    System.arraycopy(CACHE_ALIASES, i + 1, CACHE_ALIASES, i, cacheSize - i - 1);
                    System.arraycopy(CACHE_SNAPSHOTS, i + 1, CACHE_SNAPSHOTS, i, cacheSize - i - 1);
                    CACHE_ALIASES[cacheSize - 1] = null;
                    CACHE_SNAPSHOTS[cacheSize - 1] = null;
                }
                cacheSize--;
                return;
            }
        }
    }

    /** Clear all cached model snapshots. Call only from engine/strategy thread. */
    public static void clearAllCaches() {
        for (int i = 0; i < MAX_CACHE_SIZE; i++) {
            CACHE_ALIASES[i] = null;
            CACHE_SNAPSHOTS[i] = null;
        }
        cacheSize = 0;
    }

    private static final boolean DEBUG_CACHE_KEYS = false;

    /** Get all cache keys (for debugging). No allocation when DEBUG_CACHE_KEYS is false. */
    public static String cacheKeys() {
        if (!DEBUG_CACHE_KEYS) {
            return "[]";
        }
        StringBuilder sb = new StringBuilder();
        sb.append("[");
        for (int i = 0; i < cacheSize && i < MAX_CACHE_SIZE; i++) {
            if (i > 0) sb.append(", ");
            sb.append(CACHE_ALIASES[i]);
        }
        sb.append("]");
        return sb.toString();
    }

    /** Get cache size (for debugging). */
    public static int cacheSize() {
        return cacheSize;
    }

    public static final byte ORDER_TYPE_LIMIT = 0;
    private static final int EXTRA_FILL_FEATURES = 3;

    private static final int MAX_VO = 1024;

    private final boolean[] active = new boolean[MAX_VO];
    private final boolean[] isLong = new boolean[MAX_VO];
    private final int[] entryPrice = new int[MAX_VO];
    private final int[] entryQty = new int[MAX_VO];
    private final int[] fillQty = new int[MAX_VO];
    private final int[] queueAhead = new int[MAX_VO];
    private final byte[] intendedOrderType = new byte[MAX_VO];
    private final long[] placementLatencyNs = new long[MAX_VO];
    private final long[] createdNs = new long[MAX_VO];
    private final long[] filledNs = new long[MAX_VO];
    private final double[] markout10ms = new double[MAX_VO];
    private final double[] markout1s = new double[MAX_VO];
    private final double[] markout60s = new double[MAX_VO];
    private final boolean[] recorded10ms = new boolean[MAX_VO];
    private final boolean[] recorded1s = new boolean[MAX_VO];
    private final boolean[] recorded60s = new boolean[MAX_VO];
    private final boolean[] fillLabeled = new boolean[MAX_VO];
    private final int[] maxMaeTicks = new int[MAX_VO];
    private final boolean[] recordedToxicity = new boolean[MAX_VO];
    private final int[] toxicityLabel = new int[MAX_VO];
    private final double[] features;
    private final int featureDim;
    private final double[] fillFeatures;
    private final int fillDim;

    private final OnlineLogReg dirModel;
    private final OnlineLogReg fillModel;
    private final double[] tmpFeatures;
    private final double[] tmpFillFeatures;
    private final double thresholdDir;
    private final double thresholdFill;
    private final double directionMarkoutThresholdTicks;
    private final long fillHorizonNs;
    private final long toxicityHorizonNs;
    private final int toxicityMaeThresholdTicks;
    private OrderBookMboWindow book;
    private int lastTradePrice = Integer.MIN_VALUE;
    private final MarkoutTracker markoutTracker;
    private final double guardrailFloor;
    private int guardrailWindow;
    private int fillLabelCount;
    private long signalCount;

    private static final long HORIZON_10MS = 10_000_000L;
    private static final long HORIZON_1S = 1_000_000_000L;
    private static final long HORIZON_60S = 60_000_000_000L;
    private static final double DEFAULT_DIR_MARKOUT_THRESHOLD_TICKS = 0.5;
    private static final long DEFAULT_FILL_HORIZON_NS = 2_000_000_000L;
    private static final long DEFAULT_TOXICITY_HORIZON_NS = 500_000_000L; // 500ms
    private static final int DEFAULT_TOXICITY_MAE_THRESHOLD_TICKS = 2;

    public VotTracker(int featureDim, double lr, double thresholdDir, OrderBookMboWindow book) {
        this(featureDim, lr, lr, lr, thresholdDir, thresholdDir, 0.1, book,
                DEFAULT_DIR_MARKOUT_THRESHOLD_TICKS, DEFAULT_FILL_HORIZON_NS, DEFAULT_TOXICITY_HORIZON_NS,
                DEFAULT_TOXICITY_MAE_THRESHOLD_TICKS);
    }

    public VotTracker(int featureDim, double lr, double thresholdDir, double thresholdFill, OrderBookMboWindow book) {
        this(featureDim, lr, lr, lr, thresholdDir, thresholdFill, 0.1, book,
                DEFAULT_DIR_MARKOUT_THRESHOLD_TICKS, DEFAULT_FILL_HORIZON_NS, DEFAULT_TOXICITY_HORIZON_NS,
                DEFAULT_TOXICITY_MAE_THRESHOLD_TICKS);
    }

    public VotTracker(int featureDim, double lr, double thresholdDir, double thresholdFill, double guardrailFloor,
                      OrderBookMboWindow book) {
        this(featureDim, lr, lr, lr, thresholdDir, thresholdFill, guardrailFloor, book,
                DEFAULT_DIR_MARKOUT_THRESHOLD_TICKS, DEFAULT_FILL_HORIZON_NS, DEFAULT_TOXICITY_HORIZON_NS,
                DEFAULT_TOXICITY_MAE_THRESHOLD_TICKS);
    }

    public VotTracker(int featureDim, double lr, double lrMin, double lrMax,
                      double thresholdDir, double thresholdFill, double guardrailFloor, OrderBookMboWindow book) {
        this(featureDim, lr, lrMin, lrMax, thresholdDir, thresholdFill, guardrailFloor, book,
                DEFAULT_DIR_MARKOUT_THRESHOLD_TICKS, DEFAULT_FILL_HORIZON_NS, DEFAULT_TOXICITY_HORIZON_NS,
                DEFAULT_TOXICITY_MAE_THRESHOLD_TICKS);
    }

    public VotTracker(int featureDim, double lr, double lrMin, double lrMax,
                      double thresholdDir, double thresholdFill, double guardrailFloor, OrderBookMboWindow book,
                      double directionMarkoutThresholdTicks, long fillHorizonNs, long toxicityHorizonNs,
                      int toxicityMaeThresholdTicks) {
        this.dirModel = new OnlineLogReg(featureDim, lr, 0.0, 0.0, lrMin, lrMax, 5.0);
        this.fillDim = FeatureSet.DIM + EXTRA_FILL_FEATURES;
        this.fillModel = new OnlineLogReg(fillDim, lr, 0.0, 0.0, lrMin, lrMax, 5.0);
        this.tmpFeatures = new double[featureDim];
        this.tmpFillFeatures = new double[fillDim];
        this.features = new double[MAX_VO * featureDim];
        this.fillFeatures = new double[MAX_VO * fillDim];
        this.featureDim = featureDim;
        this.thresholdDir = thresholdDir;
        this.thresholdFill = thresholdFill;
        this.directionMarkoutThresholdTicks = directionMarkoutThresholdTicks;
        this.fillHorizonNs = fillHorizonNs;
        this.toxicityHorizonNs = toxicityHorizonNs;
        this.toxicityMaeThresholdTicks = toxicityMaeThresholdTicks;
        this.guardrailFloor = guardrailFloor;
        this.book = book;
        this.markoutTracker = new MarkoutTracker();
    }

    /**
     * Register a virtual order. Queue position is estimated from the live book.
     *
     * @param longSide true if buy, false if sell
     * @param price    entry price (ticks)
     * @param qty      intended size
     * @param f        feature set for this signal
     */
    public void onSignal(boolean longSide, int price, int qty, FeatureSet f, long nowNs) {
        int depth = book != null ? book.depthAt(longSide, price) : 0;
        int spread = computeSpreadTicks();
        onSignal(longSide, price, qty, f, nowNs, ORDER_TYPE_LIMIT, 0L, depth, spread);
    }

    /**
     * Register a virtual order including order intent metadata.
     *
     * @param longSide           true if buy, false if sell
     * @param price              entry price (ticks)
     * @param qty                intended size
     * @param f                  feature set for this signal
     * @param intendedOrderType  intended order type (e.g., LIMIT=0)
     * @param placementLatencyNs intended placement latency in nanoseconds
     */
    public void onSignal(boolean longSide, int price, int qty, FeatureSet f, long nowNs, byte intendedOrderType,
                         long placementLatencyNs) {
        int depth = book != null ? book.depthAt(longSide, price) : 0;
        int spread = computeSpreadTicks();
        onSignal(longSide, price, qty, f, nowNs, intendedOrderType, placementLatencyNs, depth, spread);
    }

    /**
     * Register a virtual order including queue/arrival features for fill modeling.
     */
    public void onSignal(boolean longSide, int price, int qty, FeatureSet f, long nowNs, byte intendedOrderType,
                         long placementLatencyNs, int queueAheadAtSignal, int spreadTicksAtSignal) {
        signalCount++;
        int slot = claimSlot();
        if (slot < 0) {
            return;
        }
        active[slot] = true;
        isLong[slot] = longSide;
        entryPrice[slot] = price;
        entryQty[slot] = Math.max(1, qty);
        fillQty[slot] = 0;
        int depth = Math.max(0, queueAheadAtSignal);
        queueAhead[slot] = depth;
        this.intendedOrderType[slot] = intendedOrderType;
        this.placementLatencyNs[slot] = placementLatencyNs;
        createdNs[slot] = nowNs;
        filledNs[slot] = -1L;
        markout10ms[slot] = Double.NaN;
        markout1s[slot] = Double.NaN;
        markout60s[slot] = Double.NaN;
        recorded10ms[slot] = false;
        recorded1s[slot] = false;
        recorded60s[slot] = false;
        fillLabeled[slot] = false;
        recordedToxicity[slot] = false;
        toxicityLabel[slot] = 0;
        maxMaeTicks[slot] = 0;
        int base = slotOffset(slot);
        f.toClippedArray(features, base);
        int fillBase = fillSlotOffset(slot);
        for (int i = 0; i < featureDim; i++) {
            fillFeatures[fillBase + i] = features[base + i];
        }
        fillFeatures[fillBase + featureDim] = Math.log1p(depth);
        int spread = spreadTicksAtSignal;
        if (spread < 0) {
            spread = 0;
        }
        fillFeatures[fillBase + featureDim + 1] = spread;
        fillFeatures[fillBase + featureDim + 2] = placementLatencyNs * 1e-6; // normalize to milliseconds
    }

    public long signalCount() {
        return signalCount;
    }

    /**
     * Apply an aggressive trade to the virtual order queue simulation.
     *
     * @param price          trade price
     * @param size           trade size
     * @param isBidAggressor true if buyer-initiated; resting side is ask
     */
    public void onTrade(int price, int size, boolean isBidAggressor, long nowNs) {
        if (size <= 0) {
            return;
        }
        lastTradePrice = price;
        byte restingSide = (byte) (isBidAggressor ? 0 : 1); // 0=ask resting, 1=bid resting
        for (int i = 0; i < MAX_VO; i++) {
            if (!active[i]) {
                continue;
            }
            if ((isLong[i] ? 1 : 0) != restingSide) {
                continue;
            }
            if (entryPrice[i] != price) {
                continue;
            }
            queueAhead[i] -= size;
            if (queueAhead[i] <= 0) {
                int availableForFill = -queueAhead[i];
                int need = entryQty[i] - fillQty[i];
                if (need > 0) {
                    int fill = Math.min(need, availableForFill);
                    fillQty[i] += fill;
                    if (fillQty[i] >= entryQty[i] && filledNs[i] < 0L) {
                        filledNs[i] = nowNs;
                    }
                }
                queueAhead[i] = 0;
            }
        }
        // Track maximum adverse excursion within toxicity horizon.
        for (int i = 0; i < MAX_VO; i++) {
            if (!active[i] || filledNs[i] < 0L) {
                continue;
            }
            long elapsedSinceFill = nowNs - filledNs[i];
            if (elapsedSinceFill > toxicityHorizonNs) {
                continue;
            }
            int adverse = isLong[i] ? entryPrice[i] - price : price - entryPrice[i];
            if (adverse > maxMaeTicks[i]) {
                maxMaeTicks[i] = adverse;
            }
        }
    }

    /**
     * Markout handling and model training.
     *
     * Section 2.7: markout is ALWAYS measured from signal creation time (createdNs).
     * Every virtual order trains the direction model — no dependency on queue-sim fills.
     * The fill model label is derived from the OrderBookMboWindow queue simulator outcome.
     */
    public void onTime(long nowNs) {
        for (int i = 0; i < MAX_VO; i++) {
            if (!active[i]) {
                continue;
            }
            boolean filled = filledNs[i] >= 0L;

            if (filled) {
                long elapsedSinceFill = nowNs - filledNs[i];
                if (!recordedToxicity[i] && elapsedSinceFill >= toxicityHorizonNs) {
                    toxicityLabel[i] = maxMaeTicks[i] > toxicityMaeThresholdTicks ? 1 : 0;
                    recordedToxicity[i] = true;
                }
            }

            // Markout always starts from signal time — models learn from virtual data only.
            long elapsed = nowNs - createdNs[i];
            double currentPrice = lastTradePrice == Integer.MIN_VALUE ? entryPrice[i] : lastTradePrice;
            double markout = computeMarkout(entryPrice[i], currentPrice, isLong[i]);

            if (!recorded10ms[i] && elapsed >= HORIZON_10MS) {
                markout10ms[i] = markout;
                recorded10ms[i] = true;
            }

            boolean toxic = recordedToxicity[i] && toxicityLabel[i] == 1;
            if (!recorded1s[i] && elapsed >= HORIZON_1S) {
                markout1s[i] = markout;
                recorded1s[i] = true;
                double yDir = markout1s[i] > directionMarkoutThresholdTicks ? 1.0 : 0.0;
                if (toxic) {
                    yDir = 0.0;
                }
                int base = slotOffset(i);
                for (int j = 0; j < featureDim; j++) {
                    tmpFeatures[j] = features[base + j];
                }
                dirModel.trainOnce(tmpFeatures, yDir);
                double sample = toxic ? Math.min(markout1s[i], 0.0) : markout1s[i];
                markoutTracker.recordMarkout1s(sample);
            }

            if (!recorded60s[i] && elapsed >= HORIZON_60S) {
                markout60s[i] = markout;
                recorded60s[i] = true;
            }

            // Fill model: label derived from queue simulator (OrderBookMboWindow FIFO fill).
            long sinceCreate = nowNs - createdNs[i];
            if (!fillLabeled[i] && sinceCreate >= fillHorizonNs) {
                double yFill = (filledNs[i] >= 0L && (filledNs[i] - createdNs[i]) <= fillHorizonNs) ? 1.0 : 0.0;
                int fillBase = fillSlotOffset(i);
                for (int j = 0; j < fillDim; j++) {
                    tmpFillFeatures[j] = fillFeatures[fillBase + j];
                }
                fillModel.trainOnce(tmpFillFeatures, yFill);
                fillLabelCount++;
                fillLabeled[i] = true;
            }

            if (recorded60s[i] && fillLabeled[i]) {
                active[i] = false;
            }
        }
    }

    public double getProbabilityDir(FeatureSet f) {
        f.toClippedArray(tmpFeatures);
        return dirModel.predict(tmpFeatures);
    }

    public double getProbabilityFill(FeatureSet f) {
        return getProbabilityFill(f, 0, 0, 0L);
    }

    public double getProbabilityFill(FeatureSet f, int queueAheadAtSignal, int spreadTicksAtSignal,
            long placementLatencyNs) {
        f.toClippedArray(tmpFillFeatures);
        int queue = Math.max(0, queueAheadAtSignal);
        int spread = Math.max(0, spreadTicksAtSignal);
        tmpFillFeatures[featureDim] = Math.log1p(queue);
        tmpFillFeatures[featureDim + 1] = spread;
        tmpFillFeatures[featureDim + 2] = placementLatencyNs * 1e-6;
        return fillModel.predict(tmpFillFeatures);
    }

    public boolean shouldFire(FeatureSet f) {
        return getProbabilityDir(f) > thresholdDir && getProbabilityFill(f) > thresholdFill && guardrailHealthy();
    }

    private int claimSlot() {
        for (int i = 0; i < MAX_VO; i++) {
            if (!active[i]) {
                return i;
            }
        }
        return -1;
    }

    private double computeMarkout(int entry, double current, boolean longSide) {
        return longSide ? (current - entry) : (entry - current);
    }

    private int slotOffset(int slot) {
        return slot * featureDim;
    }

    private int fillSlotOffset(int slot) {
        return slot * fillDim;
    }

    private int computeSpreadTicks() {
        if (book == null) {
            return 0;
        }
        int bid = book.bestBid();
        int ask = book.bestAsk();
        if (bid == Integer.MIN_VALUE || ask == Integer.MAX_VALUE || ask < bid) {
            return 0;
        }
        return ask - bid;
    }

    /**
     * Immediate toxicity label once the configured horizon has elapsed.
     */
    public int getToxicityLabel(int slot) {
        if (slot < 0 || slot >= MAX_VO) {
            return 0;
        }
        return recordedToxicity[slot] ? toxicityLabel[slot] : 0;
    }

    public boolean guardrailHealthy() {
        return !markoutTracker.isDegraded(guardrailFloor);
    }

    public double markoutAvg() {
        return markoutTracker.avg();
    }

    public int markoutSampleCount() {
        return markoutTracker.sampleCount();
    }

    public int markoutWindowSize() {
        return markoutTracker.windowSize();
    }

    public void setMarkoutGuardrailWindow(int windowSize) {
        this.guardrailWindow = Math.max(0, windowSize);
        markoutTracker.setWindow(this.guardrailWindow);
    }

    public int sampleCount() {
        return fillLabelCount;
    }

    public void setBook(OrderBookMboWindow book) {
        this.book = book;
    }

    int lastTradePriceTick() {
        return lastTradePrice;
    }


    public MarkoutTracker getMarkoutTracker() {
        return markoutTracker;
    }

    /** Create a snapshot of the current model state for persistence. */
    public ModelSnapshot snapshot() {
        return new ModelSnapshot(
                dirModel.getWeights(),
                fillModel.getWeights(),
                fillLabelCount,
                signalCount,
                markoutTracker.snapshot()
        );
    }

    /** Restore model state from a saved snapshot. */
    public void restore(ModelSnapshot snap) {
        if (snap == null) {
            return;
        }
        dirModel.setWeights(snap.dirWeights);
        fillModel.setWeights(snap.fillWeights);
        this.fillLabelCount = snap.fillLabelCount;
        this.signalCount = snap.signalCount;
        markoutTracker.restore(snap.markoutSnapshot);
    }

    /** Get the current sample count (for diagnostics). */
    public int getFillLabelCount() {
        return fillLabelCount;
    }
}
