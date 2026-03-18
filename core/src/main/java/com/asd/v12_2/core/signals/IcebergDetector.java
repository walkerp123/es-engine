package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.EngineConfig;
import java.util.function.Consumer;

/**
 * Phase 6 A-S-D IcebergDetector: triggers on MBO_REPLACE where priceTick is unchanged and newSize &gt; oldSize.
 * <p>
 * Tracks <b>IcebergIntensity</b> per price (with time decay). On trigger: intensity += delta (size increase),
 * then z-score and <b>Z_abs</b> are computed from the side-specific EwmaWelford baseline (bid/ask stats).
 * Z_abs = |z| so it is non-negative. Uses primitive arrays; Phase 4 collision-guarded order table (key64 + fp32).
 */
public final class IcebergDetector {

    private static final byte EMPTY = 0;
    private static final byte USED = 1;
    private static final byte TOMBSTONE = 2;

    private static final int TABLE_SIZE = 1 << 12; // 4096 buckets
    private static final int MASK = TABLE_SIZE - 1;
    private static final double LN2 = 0.6931471805599453;
    private static final long DEFAULT_HALF_LIFE_NS = 250_000_000L;
    private static final double DEFAULT_DECAY_LAMBDA = LN2 / DEFAULT_HALF_LIFE_NS;
    private static final long DEFAULT_CANCEL_ADD_RECOVERY_NS = 5_000_000L;
    private static final int CANCEL_ADD_MIN_TRADES = 2;
    private static final int CANCEL_ADD_MIN_AGG_VOL = 2;
    private static final long AUTO_WARMUP_NS = 2_000_000_000L;
    private static final long AUTO_LOOKBACK_NS = 2_000_000_000L;
    private static final double GLOBAL_ALPHA = 0.05; // EWMA for global stats

    private long replaceSeen;
    private long replaceFound;
    private long replaceSamePrice;
    private long replaceSizeIncrease;
    private long replaceSizeDecrease;
    private long replacePriceChange;
    private long replaceNotFound;
    private int debugCandidateReloadsRemaining;

    // Per-order tracking for reload qualification
    private final long[] orderKeys = new long[TABLE_SIZE];
    private final int[] orderFps = new int[TABLE_SIZE];
    private final int[] orderPrices = new int[TABLE_SIZE];
    private final int[] orderSizes = new int[TABLE_SIZE];
    private final byte[] orderSides = new byte[TABLE_SIZE];
    private final byte[] orderState = new byte[TABLE_SIZE];

    // Per-price intensity state
    private final int[] prices = new int[TABLE_SIZE];
    private final byte[] priceSides = new byte[TABLE_SIZE];
    private final boolean[] priceUsed = new boolean[TABLE_SIZE];
    private final double[] intensity = new double[TABLE_SIZE];
    private final long[] lastUpdateNs = new long[TABLE_SIZE];
    private double decayLambda = DEFAULT_DECAY_LAMBDA;
    private long halfLifeNs = DEFAULT_HALF_LIFE_NS;
    private boolean cancelAddReloadEnabled;
    private long cancelAddRecoveryNs = DEFAULT_CANCEL_ADD_RECOVERY_NS;
    private EngineConfig.IcebergReloadMode reloadMode = EngineConfig.IcebergReloadMode.REPLACE_ONLY;
    private long autoStartNs;
    private long autoWindowStartNs;
    private int autoReplaceReloads;
    private boolean autoWarned;
    private Consumer<String> logger;
    private final long[] cancelAddLastTradeNs = new long[TABLE_SIZE];
    private final long[] cancelAddMinDepthNs = new long[TABLE_SIZE];
    private final int[] cancelAddStartDepth = new int[TABLE_SIZE];
    private final int[] cancelAddStartTradeSize = new int[TABLE_SIZE];
    private final int[] cancelAddAggVol = new int[TABLE_SIZE];
    private final int[] cancelAddTradeCount = new int[TABLE_SIZE];
    private final int[] cancelAddMinDepth = new int[TABLE_SIZE];

    private final com.asd.v12_2.core.stats.EwmaWelford bidStats = new com.asd.v12_2.core.stats.EwmaWelford(
            GLOBAL_ALPHA);
    private final com.asd.v12_2.core.stats.EwmaWelford askStats = new com.asd.v12_2.core.stats.EwmaWelford(
            GLOBAL_ALPHA);
    private com.asd.v12_2.core.strategy.StrategyContext.DecisionTelemetry telemetry;

    public void setDecisionTelemetry(com.asd.v12_2.core.strategy.StrategyContext.DecisionTelemetry telemetry) {
        this.telemetry = telemetry;
    }

    public void setDebugCandidateReloadSamples(int samples) {
        this.debugCandidateReloadsRemaining = Math.max(0, samples);
    }

    public long replaceSeen() {
        return replaceSeen;
    }

    public long replaceFound() {
        return replaceFound;
    }

    public long replaceSamePrice() {
        return replaceSamePrice;
    }

    public long replaceSizeIncrease() {
        return replaceSizeIncrease;
    }

    public long replaceSizeDecrease() {
        return replaceSizeDecrease;
    }

    public long replacePriceChange() {
        return replacePriceChange;
    }

    public long replaceNotFound() {
        return replaceNotFound;
    }

    public void setAbsDecayHalfLifeNs(long halfLifeNs) {
        if (halfLifeNs > 0L) {
            this.halfLifeNs = halfLifeNs;
            decayLambda = LN2 / halfLifeNs;
        } else {
            this.halfLifeNs = DEFAULT_HALF_LIFE_NS;
            decayLambda = DEFAULT_DECAY_LAMBDA;
        }
    }

    public void setReloadMode(EngineConfig.IcebergReloadMode mode) {
        this.reloadMode = mode != null ? mode : EngineConfig.IcebergReloadMode.REPLACE_ONLY;
        if (this.reloadMode == EngineConfig.IcebergReloadMode.CANCEL_ADD_ONLY) {
            cancelAddReloadEnabled = true;
        } else {
            cancelAddReloadEnabled = false;
        }
        resetAutoState();
    }

    public void setLogger(Consumer<String> logger) {
        this.logger = logger;
    }

    public void setCancelAddReloadEnabled(boolean enabled) {
        this.cancelAddReloadEnabled = enabled;
    }

    public void setCancelAddRecoveryNs(long recoveryNs) {
        if (recoveryNs > 0L) {
            this.cancelAddRecoveryNs = recoveryNs;
        } else {
            this.cancelAddRecoveryNs = DEFAULT_CANCEL_ADD_RECOVERY_NS;
        }
    }

    public boolean isCancelAddEnabled() {
        return cancelAddReloadEnabled;
    }

    public void reset() {
        for (int i = 0; i < TABLE_SIZE; i++) {
            orderState[i] = EMPTY;
            orderKeys[i] = 0L;
            orderFps[i] = 0;
            orderPrices[i] = 0;
            orderSizes[i] = 0;
            orderSides[i] = 0;
            prices[i] = 0;
            priceSides[i] = 0;
            priceUsed[i] = false;
            intensity[i] = 0.0;
            lastUpdateNs[i] = 0L;
            cancelAddLastTradeNs[i] = 0L;
            cancelAddMinDepthNs[i] = 0L;
            cancelAddStartDepth[i] = 0;
            cancelAddStartTradeSize[i] = 0;
            cancelAddAggVol[i] = 0;
            cancelAddTradeCount[i] = 0;
            cancelAddMinDepth[i] = 0;
        }
        bidStats.reset();
        askStats.reset();
        if (reloadMode == EngineConfig.IcebergReloadMode.CANCEL_ADD_ONLY) {
            cancelAddReloadEnabled = true;
        } else {
            cancelAddReloadEnabled = false;
        }
        resetAutoState();
    }

    /**
     * Replay rebuild reset: clear per-order/cancel-add tracking that depends on a consistent live book snapshot,
     * but preserve price-level intensity, z-score baselines, and AUTO mode resolution so absorption continuity
     * survives replay RESYNC/BOOTSTRAP churn.
     */
    public void resetForReplayRebuild() {
        for (int i = 0; i < TABLE_SIZE; i++) {
            orderState[i] = EMPTY;
            orderKeys[i] = 0L;
            orderFps[i] = 0;
            orderPrices[i] = 0;
            orderSizes[i] = 0;
            orderSides[i] = 0;
            cancelAddLastTradeNs[i] = 0L;
            cancelAddMinDepthNs[i] = 0L;
            cancelAddStartDepth[i] = 0;
            cancelAddStartTradeSize[i] = 0;
            cancelAddAggVol[i] = 0;
            cancelAddTradeCount[i] = 0;
            cancelAddMinDepth[i] = 0;
        }
    }

    /** Mutable, reusable struct for reload detection result. Caller must pass a pre-allocated instance (Flyweight). */
    public static class MutableReloadSignal {
        public boolean detected;
        public int price;
        public int delta;
        public byte side;
        public double intensity;
        public double zScore;
        public double zAbs;
    }

    /** Mutable, reusable struct for intensity query result. Caller must pass a pre-allocated instance (Flyweight). */
    public static final class MutableIntensity {
        public int price;
        public double intensity;
        public double zScore;
        public double zAbs;
    }

    /** Mutable, reusable struct for dominant candidate. Caller must pass a pre-allocated instance (Flyweight). */
    public static class MutableCandidate {
        public int price = Integer.MIN_VALUE;
        public byte side = com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN;
        public double zAbs = 0.0;
    }

    /** Compatibility alias for tests; same as MutableReloadSignal. */
    public static final class ReloadSignal extends MutableReloadSignal {}

    /** Compatibility alias for tests; same as MutableCandidate. */
    public static final class Candidate extends MutableCandidate {}


    /**
     * Seed a newly added order.
     */
    public void onAdd(long orderKey, int fingerprint, byte side, int price, int size) {
        int idx = findOrInsertOrderIndex(orderKey, fingerprint);
        if (idx < 0) {
            return;
        }
        orderState[idx] = USED;
        orderKeys[idx] = orderKey;
        orderFps[idx] = fingerprint;
        orderPrices[idx] = price;
        orderSizes[idx] = size;
        orderSides[idx] = side;
    }

    /**
     * Clear tracking for a cancelled order.
     */
    public void onCancel(long orderKey, int fingerprint) {
        int idx = findOrderIndex(orderKey, fingerprint);
        if (idx < 0) {
            return;
        }
        orderState[idx] = TOMBSTONE;
        orderSizes[idx] = 0;
        orderPrices[idx] = 0;
        orderSides[idx] = 0;
        orderKeys[idx] = 0L;
        orderFps[idx] = 0;
    }

    /**
     * Process a replace event; fills the pre-allocated {@code out} in-place (Flyweight). Caller must pass non-null.
     */
    public void onReplace(long orderKey, int fingerprint, byte side, int price, int newSize, long nowNs,
                          MutableReloadSignal out) {
        if (out == null) {
            return;
        }
        if (telemetry != null) {
            telemetry.onIcebergReplaceSeen();
        }
        replaceSeen++;
        resetSignal(out);

        int orderIdx = findOrInsertOrderIndex(orderKey, fingerprint);
        if (orderIdx < 0) {
            replaceNotFound++;
            if (telemetry != null) {
                telemetry.onIcebergReplaceNotFound();
            }
            return;
        }
        boolean found = orderState[orderIdx] == USED
                && orderKeys[orderIdx] == orderKey
                && orderFps[orderIdx] == fingerprint;
        int prevPrice = found ? orderPrices[orderIdx] : Integer.MIN_VALUE;
        int prevSize = found ? orderSizes[orderIdx] : 0;
        boolean samePrice = found && prevPrice == price;
        byte prevSide = found ? orderSides[orderIdx] : com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN;
        byte resolvedSide = side != com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN ? side : prevSide;

        if (found) {
            replaceFound++;
            if (telemetry != null) {
                telemetry.onIcebergReplaceFound();
            }
            if (samePrice) {
                replaceSamePrice++;
                if (telemetry != null) {
                    telemetry.onIcebergReplaceSamePrice();
                }
            } else {
                replacePriceChange++;
                if (telemetry != null) {
                    telemetry.onIcebergReplacePriceChange();
                }
            }
            if (newSize > prevSize) {
                replaceSizeIncrease++;
                if (telemetry != null) {
                    telemetry.onIcebergReplaceSizeIncrease();
                }
            } else if (newSize < prevSize) {
                replaceSizeDecrease++;
                if (telemetry != null) {
                    telemetry.onIcebergReplaceSizeDecrease();
                }
            }
        } else {
            replaceNotFound++;
            if (telemetry != null) {
                telemetry.onIcebergReplaceNotFound();
            }
        }

        orderState[orderIdx] = USED;
        orderKeys[orderIdx] = orderKey;
        orderFps[orderIdx] = fingerprint;
        orderPrices[orderIdx] = price;
        orderSizes[orderIdx] = newSize;
        orderSides[orderIdx] = resolvedSide;

        out.side = resolvedSide;
        if (resolvedSide == com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN) {
            return;
        }
        int priceIdx = probePrice(price, resolvedSide);
        priceUsed[priceIdx] = true;
        prices[priceIdx] = price;
        priceSides[priceIdx] = resolvedSide;
        decayPrice(priceIdx, nowNs);

        // Phase 6: trigger on same priceTick and newSize > oldSize; track IcebergIntensity and Z_abs
        if (samePrice && newSize > prevSize) {
            int delta = newSize - prevSize;
            double updated = intensity[priceIdx] + delta;
            intensity[priceIdx] = updated;
            out.detected = true;
            out.price = price;
            out.delta = delta;
            out.intensity = updated;
            double z = statsFor(resolvedSide).scoreAndUpdate(updated);
            out.zScore = z;
            out.zAbs = Math.abs(z);
            maybeLogCandidateReload(orderKey, fingerprint, found, resolvedSide, price, prevSize, newSize, delta);
            if (telemetry != null) {
                telemetry.onIcebergReloadDetectedReplace();
            }
            recordReplaceReload(nowNs);
            return;
        }
    }

    /**
     * Detect reloads for cancel+add style feeds using aggressive trades + depth behavior.
     * Fills the pre-allocated {@code out} in-place (Flyweight). Caller must pass non-null.
     */
    public void onAggressiveTrade(int price, byte side, int size, int depthAfter, long nowNs,
                                  MutableReloadSignal out) {
        if (out == null) {
            return;
        }
        resetSignal(out);
        if (!cancelAddReloadEnabled || nowNs <= 0L) {
            return;
        }
        if (side == com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN || size <= 0) {
            return;
        }
        if (depthAfter < 0) {
            depthAfter = 0;
        }
        int priceIdx = probePrice(price, side);
        priceUsed[priceIdx] = true;
        prices[priceIdx] = price;
        priceSides[priceIdx] = side;
        decayPrice(priceIdx, nowNs);

        long lastTrade = cancelAddLastTradeNs[priceIdx];
        if (lastTrade == 0L || nowNs - lastTrade > cancelAddRecoveryNs) {
            cancelAddAggVol[priceIdx] = 0;
            cancelAddTradeCount[priceIdx] = 0;
            cancelAddStartDepth[priceIdx] = depthAfter;
            cancelAddStartTradeSize[priceIdx] = size;
            cancelAddMinDepth[priceIdx] = depthAfter;
            cancelAddMinDepthNs[priceIdx] = nowNs;
        }
        cancelAddLastTradeNs[priceIdx] = nowNs;

        int aggVol = cancelAddAggVol[priceIdx] + size;
        cancelAddAggVol[priceIdx] = aggVol;
        int trades = cancelAddTradeCount[priceIdx] + 1;
        cancelAddTradeCount[priceIdx] = trades;

        if (depthAfter < cancelAddMinDepth[priceIdx]) {
            cancelAddMinDepth[priceIdx] = depthAfter;
            cancelAddMinDepthNs[priceIdx] = nowNs;
        }

        boolean sustained = trades >= CANCEL_ADD_MIN_TRADES && aggVol >= CANCEL_ADD_MIN_AGG_VOL;
        int preDepth = cancelAddStartDepth[priceIdx] + cancelAddStartTradeSize[priceIdx];
        if (preDepth < 0) {
            preDepth = 0;
        }
        int actualDrop = preDepth - depthAfter;
        if (actualDrop < 0) {
            actualDrop = 0;
        }
        int dropThreshold = aggVol >> 1;
        if (dropThreshold < 1) {
            dropThreshold = 1;
        }
        boolean noDecay = actualDrop <= dropThreshold;
        boolean recovered = depthAfter - cancelAddMinDepth[priceIdx] >= dropThreshold
                && (nowNs - cancelAddMinDepthNs[priceIdx]) <= cancelAddRecoveryNs;

        if (sustained && (noDecay || recovered)) {
            int delta = Math.max(1, aggVol);
            double updated = intensity[priceIdx] + delta;
            intensity[priceIdx] = updated;
            out.detected = true;
            out.price = price;
            out.delta = delta;
            out.side = side;
            out.intensity = updated;
            double z = statsFor(side).scoreAndUpdate(updated);
            out.zScore = z;
            out.zAbs = Math.abs(z);
            if (telemetry != null) {
                telemetry.onIcebergReloadDetectedCancelAdd();
            }
            cancelAddAggVol[priceIdx] = 0;
            cancelAddTradeCount[priceIdx] = 0;
            cancelAddStartDepth[priceIdx] = depthAfter;
            cancelAddStartTradeSize[priceIdx] = 0;
            cancelAddMinDepth[priceIdx] = depthAfter;
            cancelAddMinDepthNs[priceIdx] = nowNs;
        }
    }

    /**
     * Time-decay all tracked price intensities.
     */
    public void onInterval(long nowNs) {
        if (nowNs <= 0L) {
            return;
        }
        maybeEnableAutoCancelAdd(nowNs);
        for (int i = 0; i < TABLE_SIZE; i++) {
            if (priceUsed[i]) {
                decayPrice(i, nowNs);
            }
        }
    }

    /**
     * Query iceberg intensity for a price; tries BID then ASK. Fills {@code out} in-place (Flyweight). Caller must pass non-null.
     */
    public void icebergIntensity(int price, long nowNs, MutableIntensity out) {
        if (out == null) {
            return;
        }
        icebergIntensity(price, com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID, nowNs, out);
        if (out.intensity != 0.0) {
            return;
        }
        icebergIntensity(price, com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK, nowNs, out);
    }

    /**
     * Query iceberg intensity at a price and side. Fills {@code out} in-place (Flyweight). Caller must pass non-null.
     */
    public void icebergIntensity(int price, byte side, long nowNs, MutableIntensity out) {
        if (out == null) {
            return;
        }
        out.price = price;
        int idx = probePrice(price, side);
        if (!priceUsed[idx]) {
            out.intensity = 0.0;
            out.zScore = 0.0;
            out.zAbs = 0.0;
            return;
        }
        decayPrice(idx, nowNs);
        double val = intensity[idx];
        double z = clip(statsFor(side).zScore(val));
        out.intensity = val;
        out.zScore = z;
        out.zAbs = Math.abs(z);
    }

    public double zAbsAt(int price, byte side, long nowNs) {
        if (side == com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN) {
            return 0.0;
        }
        int idx = probePrice(price, side);
        if (!priceUsed[idx]) {
            return 0.0;
        }
        decayPrice(idx, nowNs);
        double val = intensity[idx];
        return Math.abs(statsFor(side).zScore(val));
    }

    /**
     * Find dominant iceberg candidate (highest Z_abs) in window. Fills {@code out} in-place (Flyweight). Caller must pass non-null.
     */
    public void dominantCandidate(int midTick, int windowTicks, MutableCandidate out) {
        dominantCandidate(midTick, windowTicks, com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN, out);
    }

    /**
     * Find dominant iceberg candidate in window, preferring a specific side when available.
     * Used by sweep-time alignment so the current sweep can evaluate against the resting side it is actually hitting.
     */
    public void dominantCandidate(int midTick, int windowTicks, byte preferredSide, MutableCandidate out) {
        if (out == null) {
            return;
        }
        out.price = Integer.MIN_VALUE;
        out.side = com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN;
        out.zAbs = 0.0;
        double candidateIntensity = 0.0;
        int preferredPrice = Integer.MIN_VALUE;
        double preferredZAbs = 0.0;
        double preferredIntensity = 0.0;
        boolean foundPreferred = false;
        if (windowTicks > 0 && midTick == Integer.MIN_VALUE) {
            return;
        }
        int lower = midTick - windowTicks;
        int upper = midTick + windowTicks;
        for (int i = 0; i < TABLE_SIZE; i++) {
            if (!priceUsed[i]) {
                continue;
            }
            int price = prices[i];
            if (windowTicks > 0 && (price < lower || price > upper)) {
                continue;
            }
            byte side = priceSides[i];
            if (side == com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN) {
                continue;
            }
            double val = intensity[i];
            if (val < 0.01) {
                continue;
            }
            double zAbs = Math.abs(statsFor(side).zScore(val));
            boolean betterZScore = zAbs > out.zAbs;
            boolean tiedZScoreButHigherIntensity = zAbs == out.zAbs && val > candidateIntensity;
            boolean firstCandidate = out.price == Integer.MIN_VALUE;
            if (betterZScore || tiedZScoreButHigherIntensity || firstCandidate) {
                out.zAbs = zAbs;
                out.price = price;
                out.side = side;
                candidateIntensity = val;
            }
            if (side == preferredSide) {
                boolean betterPreferredZScore = zAbs > preferredZAbs;
                boolean tiedPreferredButHigherIntensity = zAbs == preferredZAbs && val > preferredIntensity;
                boolean firstPreferred = !foundPreferred;
                if (betterPreferredZScore || tiedPreferredButHigherIntensity || firstPreferred) {
                    preferredZAbs = zAbs;
                    preferredPrice = price;
                    preferredIntensity = val;
                    foundPreferred = true;
                }
            }
        }
        if (foundPreferred) {
            out.zAbs = preferredZAbs;
            out.price = preferredPrice;
            out.side = preferredSide;
        }
    }

    private com.asd.v12_2.core.stats.EwmaWelford statsFor(byte side) {
        return side == com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK ? askStats : bidStats;
    }

    private int findOrderIndex(long orderKey, int fingerprint) {
        int idx = mixOrder(orderKey, fingerprint) & MASK;
        for (int probes = 0; probes < TABLE_SIZE; probes++) {
            byte state = orderState[idx];
            if (state == EMPTY) {
                return -1;
            }
            if (state == USED && orderKeys[idx] == orderKey && orderFps[idx] == fingerprint) {
                return idx;
            }
            idx = (idx + 1) & MASK;
        }
        return -1;
    }

    private int findOrInsertOrderIndex(long orderKey, int fingerprint) {
        int idx = mixOrder(orderKey, fingerprint) & MASK;
        int firstTombstone = -1;
        for (int probes = 0; probes < TABLE_SIZE; probes++) {
            byte state = orderState[idx];
            if (state == EMPTY) {
                return firstTombstone >= 0 ? firstTombstone : idx;
            }
            if (state == USED) {
                if (orderKeys[idx] == orderKey && orderFps[idx] == fingerprint) {
                    return idx;
                }
            } else if (firstTombstone < 0) {
                firstTombstone = idx;
            }
            idx = (idx + 1) & MASK;
        }
        return firstTombstone >= 0 ? firstTombstone : -1;
    }

    private int probePrice(int price, byte side) {
        int idx = mix(price, side) & MASK;
        while (priceUsed[idx] && (prices[idx] != price || priceSides[idx] != side)) {
            idx = (idx + 1) & MASK;
        }
        return idx;
    }

    private void resetSignal(MutableReloadSignal out) {
        out.detected = false;
        out.price = 0;
        out.delta = 0;
        out.side = com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN;
        out.intensity = 0.0;
        out.zScore = 0.0;
        out.zAbs = 0.0;
    }

    private void resetAutoState() {
        autoStartNs = 0L;
        autoWindowStartNs = 0L;
        autoReplaceReloads = 0;
        autoWarned = false;
    }

    private void recordReplaceReload(long nowNs) {
        if (reloadMode != EngineConfig.IcebergReloadMode.AUTO || nowNs <= 0L) {
            return;
        }
        if (autoWindowStartNs == 0L) {
            autoWindowStartNs = nowNs;
        }
        if (nowNs - autoWindowStartNs > AUTO_LOOKBACK_NS) {
            autoWindowStartNs = nowNs;
            autoReplaceReloads = 0;
        }
        autoReplaceReloads++;
    }

    private void maybeEnableAutoCancelAdd(long nowNs) {
        if (reloadMode != EngineConfig.IcebergReloadMode.AUTO || cancelAddReloadEnabled || nowNs <= 0L) {
            return;
        }
        if (autoStartNs == 0L) {
            autoStartNs = nowNs;
            autoWindowStartNs = nowNs;
            autoReplaceReloads = 0;
            return;
        }
        if (nowNs - autoWindowStartNs > AUTO_LOOKBACK_NS) {
            autoWindowStartNs = nowNs;
            autoReplaceReloads = 0;
        }
        if (nowNs - autoStartNs < AUTO_WARMUP_NS) {
            return;
        }
        if (autoReplaceReloads == 0) {
            cancelAddReloadEnabled = true;
            if (!autoWarned) {
                autoWarned = true;
                String msg = "[ASD] No replace-based reloads observed; enabling cancel+add heuristic";
                if (logger != null) {
                    logger.accept(msg);
                } else {
                    System.err.println(msg);
                }
            }
        }
    }

    private double clip(double z) {
        if (z > 3.0) {
            return 3.0;
        }
        if (z < -3.0) {
            return -3.0;
        }
        return z;
    }

    private int mix(int price, byte side) {
        int x = price * 31 + side;
        x ^= (x << 13);
        x ^= (x >>> 17);
        x ^= (x << 5);
        return x;
    }

    private int mixOrder(long orderKey, int fingerprint) {
        long k = orderKey ^ (orderKey >>> 33) ^ (fingerprint * 0x9E3779B97F4A7C15L);
        k ^= (k << 21);
        k ^= (k >>> 13);
        k ^= (k << 7);
        return (int) k;
    }

    private void decayPrice(int priceIdx, long nowNs) {
        if (nowNs <= 0L) {
            return;
        }
        long last = lastUpdateNs[priceIdx];
        if (last == 0L) {
            lastUpdateNs[priceIdx] = nowNs;
            return;
        }
        long dt = nowNs - last;
        if (dt <= 0L) {
            return;
        }
        double decay = Math.exp(-decayLambda * dt);
        intensity[priceIdx] *= decay;
        lastUpdateNs[priceIdx] = nowNs;
    }

    /**
     * Compatibility overload that decays using current time.
     */
    public void onReplace(long orderKey, int fingerprint, int price, int newSize, MutableReloadSignal out) {
        onReplace(orderKey, fingerprint, com.asd.v12_2.core.bus.codecs.Layouts.SIDE_UNKNOWN, price, newSize,
                0L, out);
    }

    private void maybeLogCandidateReload(long orderKey, int fingerprint, boolean found, byte side, int price,
                                         int prevSize, int newSize, int delta) {
        if (debugCandidateReloadsRemaining <= 0) {
            return;
        }
        debugCandidateReloadsRemaining--;
        String msg = String.format(
                "[ASD][ICEBERG] candidateReload side=%s priceTicks=%d prevSize=%d newSize=%d delta=%d found=%s "
                        + "orderKey=%d fp=%d",
                sideToString(side),
                price,
                prevSize,
                newSize,
                delta,
                found,
                orderKey,
                fingerprint);
        if (logger != null) {
            logger.accept(msg);
        } else {
            System.err.println(msg);
        }
    }

    private static String sideToString(byte side) {
        if (side == com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID) {
            return "BID";
        }
        if (side == com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK) {
            return "ASK";
        }
        return "UNKNOWN";
    }
}
