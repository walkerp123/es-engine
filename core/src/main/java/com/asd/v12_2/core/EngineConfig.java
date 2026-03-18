package com.asd.v12_2.core;

import com.asd.v12_2.core.book.OrderBookMboWindow;

/**
 * Minimal engine configuration: only the parameters the core runtime consumes.
 */
public final class EngineConfig {

    public static final int DEFAULT_RING_CAPACITY_BYTES = 8 * 1024 * 1024;
    public static final int DEFAULT_ACTIVE_WINDOW_TICKS = 32;
    public static final int DEFAULT_BOOK_WINDOW_TICKS = DEFAULT_ACTIVE_WINDOW_TICKS;
    public static final double DEFAULT_GAMMA_DIR = 0.55; // A3 spec: P_dir gate threshold
    public static final double DEFAULT_GAMMA_FILL = 0.60; // A3 spec: P_fill gate threshold
    public static final double DEFAULT_DIR_THRESHOLD = DEFAULT_GAMMA_DIR;
    public static final double DEFAULT_FILL_THRESHOLD = DEFAULT_GAMMA_FILL;
    public static final long DEFAULT_COOLDOWN_MS = 500L; // RTH: more spacing between trades
    public static final long DEFAULT_COOLDOWN_NS = DEFAULT_COOLDOWN_MS * 1_000_000L;
    /** Short cooldown after gate/validation reject (no order sent); avoids reject loops. Post-fire uses full cooldown. */
    public static final long DEFAULT_COOLDOWN_AFTER_REJECT_MS = 100L;
    public static final long DEFAULT_COOLDOWN_AFTER_REJECT_NS = DEFAULT_COOLDOWN_AFTER_REJECT_MS * 1_000_000L;
    public static final int DEFAULT_MAX_POSITION = 1;
    public static final int DEFAULT_MAX_CONSEC_LOSSES = 3; // A3 spec: consecutive losses before cooldown/halt
    public static final int DEFAULT_MAX_TRADES_PER_5MIN = 10; // A3 spec: logic loop protection limit
    public static final int DEFAULT_MAX_REJECTS_PER_MIN = 5;
    public static final int DEFAULT_MAX_INVENTORY = DEFAULT_MAX_POSITION;
    public static final int DEFAULT_MAX_CONSEC_STOPS = DEFAULT_MAX_CONSEC_LOSSES;
    public static final int DEFAULT_MAX_TRADES_PER_WINDOW = DEFAULT_MAX_TRADES_PER_5MIN;
    public static final double DEFAULT_REJECTION_RATE = 0.0;
    public static final int DEFAULT_MAX_REJECTIONS = DEFAULT_MAX_REJECTS_PER_MIN;
    public static final long DEFAULT_TRADE_WINDOW_NS = 300_000_000_000L;
    public static final long DAY_NS = 24L * 60L * 60L * 1_000_000_000L;
    public static final long DEFAULT_SESSION_START_NS = 0L;
    public static final long DEFAULT_SESSION_END_NS = DAY_NS;
    public static final long DEFAULT_LUNCH_START_NS = -1L;
    public static final long DEFAULT_LUNCH_END_NS = -1L;
    public static final int DEFAULT_CAPTURE_BUFFER_BYTES = 64 * 1024;
    public static final int DEFAULT_CAPTURE_QUEUE_DEPTH = 4;
    public static final boolean DEFAULT_CAPTURE_ASYNC = true;
    public static final IdleStrategy DEFAULT_IDLE_STRATEGY = IdleStrategy.BACKOFF;
    public static final long DEFAULT_IDLE_PARK_NS = 100_000L;
    public static final boolean DEFAULT_ALLOW_REPLAY_TIMESTAMP_REWIND = false;
    public static final int DEFAULT_ORDER_QTY = 1;
    public static final int DEFAULT_DEFAULT_QTY = DEFAULT_ORDER_QTY;
    public static final int DEFAULT_TARGET_TICKS = 3;
    public static final int DEFAULT_STOP_TICKS = 2;
    public static final int DEFAULT_KEY_LEVEL_TOLERANCE_TICKS = 1;
    public static final int DEFAULT_SWEEP_MIN_VOLUME = 0;
    public static final long DEFAULT_SWEEP_WINDOW_NS = 0L;
    public static final int DEFAULT_MIN_LEVELS_CLEARED = 3; // A3 spec: min price levels cleared for a sweep
    public static final int DEFAULT_SWEEP_MIN_LEVELS = DEFAULT_MIN_LEVELS_CLEARED;
    public static final int DEFAULT_SWEEP_MAX_VOLUME = 0;
    public static final int DEFAULT_SWEEP_ICEBERG_MAX_DIST_TICKS = 0;
    public static final long DEFAULT_SWEEP_MAX_GAP_MS = 2L;
    public static final long DEFAULT_SWEEP_GAP_NS = DEFAULT_SWEEP_MAX_GAP_MS * 1_000_000L;
    public static final long DEFAULT_DIST_WINDOW_MS = 5L;
    public static final long DEFAULT_DISTRIBUTION_WINDOW_NS = DEFAULT_DIST_WINDOW_MS * 1_000_000L;
    public static final double DEFAULT_DIST_REFILL_HIGH = 0.7;
    public static final double DEFAULT_DIST_REFILL_LOW = 0.3;
    public static final double DEFAULT_DIST_CONF_MIN = 0.50; // RTH: moderate distribution confidence
    /** Default 3 for replay/tape noise; was 1 (too tight for sweep→absorption alignment). */
    public static final int DEFAULT_IMPACT_PROXIMITY_TICKS = 3;
    public static final int DEFAULT_ABSORPTION_TRIGGER_VOLUME = 0;
    public static final long DEFAULT_RELOAD_CLUSTER_WINDOW_NS = 0L;
    public static final double DEFAULT_Z_ABS_MIN = 2.5; // A3 spec: minimum Z_abs for candidate absorption
    public static final long DEFAULT_ABS_MIN_PERSIST_MS = 0L; // RTH: z-score threshold provides quality gating; persistence too strict in replay
    public static final long DEFAULT_ABS_MIN_PERSIST_NS = DEFAULT_ABS_MIN_PERSIST_MS * 1_000_000L;
    /** Appendix D.6 N_clear: clear dominant absorption after this many consecutive below-threshold observations. */
    public static final int DEFAULT_ABS_CLEAR_AFTER_LOW_COUNT = 3;
    public static final long DEFAULT_ABS_DECAY_HALF_LIFE_MS = 250L; // A3 spec: half-life for IcebergIntensity decay
    public static final long DEFAULT_ABS_DECAY_HALF_LIFE_NS = DEFAULT_ABS_DECAY_HALF_LIFE_MS * 1_000_000L;
    public static final long DEFAULT_ABS_DEPTH_TRADE_WINDOW_MS = 300L; // RTH: wider window for trade clusters
    public static final long DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS = DEFAULT_ABS_DEPTH_TRADE_WINDOW_MS * 1_000_000L;
    public static final boolean DEFAULT_ICEBERG_CANCEL_ADD_HEURISTIC = false;
    public static final long DEFAULT_ICEBERG_CANCEL_ADD_RECOVERY_MS = 5L;
    public static final long DEFAULT_ICEBERG_CANCEL_ADD_RECOVERY_NS =
            DEFAULT_ICEBERG_CANCEL_ADD_RECOVERY_MS * 1_000_000L;
    public static final IcebergReloadMode DEFAULT_ICEBERG_RELOAD_MODE = IcebergReloadMode.AUTO;
    public static final AbsorptionMode DEFAULT_ABSORPTION_MODE = AbsorptionMode.AUTO;

    public enum IcebergReloadMode {
        REPLACE_ONLY,
        CANCEL_ADD_ONLY,
        AUTO
    }

    public enum AbsorptionMode {
        ICEBERG_RELOAD,
        DEPTH_TRADE,
        AUTO
    }
    public static final double DEFAULT_Z_SWEEP_MIN = 2.0; // A3 spec: minimum Z_sweep to qualify a sweep
    public static final long DEFAULT_MARKOUT_HORIZON_MS = 1000L;
    public static final double DEFAULT_DIR_LABEL_TICKS = 0.5;
    public static final long DEFAULT_FILL_WINDOW_MS = 2000L;
    public static final int DEFAULT_TOX_MAE_TICKS = 2;
    public static final long DEFAULT_TOX_WINDOW_MS = 500L;
    public static final int DEFAULT_MARKOUT_GUARDRAIL_WINDOW = 200;
    public static final int DEFAULT_MODEL_WARMUP_SAMPLES = 200; // A3 spec: minimum VOT samples before gating
    public static final double DEFAULT_WARMUP_HEURISTIC_Z_ABS_MIN = 3.0; // Warmup fallback: exceptional absorption
    public static final double DEFAULT_WARMUP_HEURISTIC_Z_SWEEP_MIN = 2.5; // Warmup fallback: exceptional sweep
    public static final long DEFAULT_ENTRY_TTL_MS_PASSIVE = 250L;
    public static final long DEFAULT_ENTRY_TTL_MS_MARKETABLE = 50L;
    public static final int DEFAULT_MAX_ENTRY_SLIPPAGE_TICKS = 0; // A3 spec: no chasing
    public static final int DEFAULT_STOP_TICKS_FADE = 2; // A3 spec: stop distance for FADE
    public static final int DEFAULT_TARGET_TICKS_FADE = 2; // A3 spec: target distance for FADE
    public static final int DEFAULT_STOP_TICKS_VACUUM = 5; // Vacuum extension: wider stop for follow-through
    public static final int DEFAULT_TARGET_TICKS_VACUUM = 8; // Vacuum extension: wider target for follow-through
    public static final long DEFAULT_MAX_HOLD_MS = 1500L; // A3 spec: maximum hold time before time-based exit
    // Increased from 3 to 15 to handle noisy MBO feeds with frequent orphan events
    public static final int DEFAULT_ORPHAN_BUDGET_TOKENS = 15;
    /**
     * Orphan budget used when {@link #forceReplayMode} is true and no explicit budget is set.
     * Mid-stream RTH replay has no pristine L3 snapshot, so the shadow book has large gaps and
     * orphan cancels/replaces are normal. A small budget (15) causes OK→RESYNC ping-pong and
     * stalls model warmup. This value keeps replay in OK long enough to validate and reach 200 samples.
     */
    public static final int DEFAULT_ORPHAN_BUDGET_REPLAY_TOKENS = 50_000;
    // Increased from 3 to 10 to handle liquidity mismatch bursts
    public static final int DEFAULT_LIQ_MISMATCH_BUDGET_TOKENS = 10;
    /**
     * Liquidity mismatch budget used when {@link #forceReplayMode} is true and no explicit budget is set.
     * Replay with a gappy book often triggers liquidity mismatch; exhausting the default (10) causes
     * SUSPECT→DIRTY→RESYNC and stalls the run. This value keeps replay in OK (see NO_TRADES_INVESTIGATION §9).
     */
    public static final int DEFAULT_LIQ_MISMATCH_BUDGET_REPLAY_TOKENS = 50_000;
    public static final boolean DEFAULT_ALLOW_ORPHAN_REPLACE_UPSERT = true;
    public static final int DEFAULT_LIQ_MISMATCH_TOLERANCE_LOTS = 0;
    /** Replay-only: quiet intervals after rebuild completion before soft anomalies may fail recovery. */
    public static final int DEFAULT_REPLAY_RECOVERY_QUIET_INTERVALS = 12;
    /** Replay-only: clean OK intervals required to treat replay recovery as converged. */
    public static final int DEFAULT_REPLAY_RECOVERY_STABLE_OK_INTERVALS = 10;
    /** Replay-only: post-recovery cooldown keeps same-family replay chatter from immediately undoing recovery. */
    public static final int DEFAULT_REPLAY_POST_RECOVERY_COOLDOWN_INTERVALS =
            DEFAULT_REPLAY_RECOVERY_STABLE_OK_INTERVALS;
    /** Replay-only: repeated same-family anomaly intervals required before recovery failure is explicit. */
    public static final int DEFAULT_REPLAY_RECOVERY_FAILURE_CONFIRM_INTERVALS = 3;
    /** Replay-only: recovered soft SUSPECT keeps a bounded shield that must last through the stable-OK window. */
    public static final int DEFAULT_REPLAY_SOFT_POST_RECOVERY_COOLDOWN_INTERVALS =
            DEFAULT_REPLAY_RECOVERY_STABLE_OK_INTERVALS;
    /** Replay-only: maximum OK intervals allowed after rebuild without reaching a stable OK window. */
    public static final int DEFAULT_REPLAY_RECOVERY_MAX_UNSTABLE_INTERVALS = 30;
    /** Replay-only: effective AUTO_REBUILD budget per alias/session before replay recovery fails truthfully. */
    public static final int DEFAULT_REPLAY_RECOVERY_REBUILD_BUDGET = 6;
    /** Replay-only: hard-fault AUTO_REBUILD budget per alias/session before replay hard-fault recovery fails truthfully. */
    public static final int DEFAULT_REPLAY_HARD_FAULT_REBUILD_BUDGET = 3;
    public static final int DEFAULT_DEBUG_DECISION_SAMPLES = 0;
    public static final int DEFAULT_DEBUG_DECISION_SAMPLE_RATE = 1;
    public static final boolean DEFAULT_DEBUG_FORCE_ENTRY = false;
    public static final boolean DEFAULT_FORCE_REPLAY_MODE = false;
    public static final boolean DEFAULT_ENABLE_ML_IN_REPLAY = false;

    /** BL.3: Replay validation mode. FULL_FIDELITY = same gating as live; SIGNAL_VALIDATION = in replay only, bypass SelectionLayer P_dir/P_fill thresholds (still compute and log them). */
    public enum ReplayValidationMode {
        FULL_FIDELITY,
        SIGNAL_VALIDATION
    }

    public enum IdleStrategy {
        SPIN,
        YIELD,
        PARK,
        BACKOFF
    }

    public final int ringCapacityBytes;
    public final int bookWindowTicks;
    public final double dirThreshold;
    public final double fillThreshold;
    public final long cooldownNs;
    public final int maxInventory;
    public final int maxConsecStops;
    public final int maxTradesPerWindow;
    public final double rejectionRateLimit;
    public final int maxRejections;
    public final long tradeWindowNs;
    public final boolean sessionGating;
    public final boolean blockLunch;
    public final long sessionStartNs;
    public final long sessionEndNs;
    public final long lunchStartNs;
    public final long lunchEndNs;
    public final boolean captureEnabled;
    public final String capturePath;
    public final int captureBufferBytes;
    public final int captureQueueDepth;
    public final boolean captureAsync;
    public final IdleStrategy idleStrategy;
    public final long idleParkNs;
    public final boolean allowReplayTimestampRewind;
    public final int orderQty;
    public final int targetTicks;
    public final int stopTicks;
    public final int keyLevelToleranceTicks;
    public final int sweepMinVolume;
    public final long sweepWindowNs;
    public final int sweepMinLevels;
    public final int sweepMaxVolume;
    public final int sweepIcebergMaxDistTicks;
    public final long sweepGapNs;
    public final long distributionWindowNs;
    public final int absorptionTriggerVolume;
    public final long reloadClusterWindowNs;
    public final double zAbsMin;
    public final long absMinPersistNs;
    public final long absDecayHalfLifeNs;
    public final AbsorptionMode absorptionMode;
    public final long absDepthTradeWindowNs;
    public final IcebergReloadMode icebergReloadMode;
    public final long icebergCancelAddRecoveryNs;
    public final double zSweepMin;
    public final int modelWarmupSamples;

    // Spec A3-aligned aliases / additional parameters.
    public final int activeWindowTicks;
    public final long absDecayHalfLifeMs;
    public final long absMinPersistMs;
    public final int absClearAfterLowCount;
    public final long absDecayHoldNs;
    public final long absDecayHoldMs;
    public final long absDepthTradeWindowMs;
    public final long icebergCancelAddRecoveryMs;
    public final long sweepMaxGapMs;
    public final int minLevelsCleared;
    public final long distWindowMs;
    public final double distRefillHigh;
    public final double distRefillLow;
    public final double distConfMin;
    public final int impactProximityTicks;
    public final long markoutHorizonMs;
    public final double dirLabelTicks;
    public final long fillWindowMs;
    public final int toxMaeTicks;
    public final long toxWindowMs;
    public final double gammaDir;
    public final double gammaFill;
    public final int markoutGuardrailWindow;
    public final int defaultQty;
    public final long entryTtlMsPassive;
    public final long entryTtlMsMarketable;
    public final int maxEntrySlippageTicks;
    public final int stopTicksFade;
    public final int targetTicksFade;
    public final int stopTicksVacuum;
    public final int targetTicksVacuum;
    public final long maxHoldMs;
    public final long cooldownMs;
    /** Cooldown after gate/validation reject (no order sent); typically 50–100ms. */
    public final long cooldownAfterRejectNs;
    public final int maxPosition;
    public final int maxConsecutiveLosses;
    public final int maxTradesPer5Min;
    public final int maxRejectsPerMin;
    public final double maxDailyLoss;
    public final int orphanBudgetTokens;
    public final int liqMismatchBudgetTokens;
    public final int replayRecoveryQuietIntervals;
    public final int replayRecoveryStableOkIntervals;
    public final int replayRecoveryFailureConfirmIntervals;
    public final int replayRecoveryMaxUnstableIntervals;
    public final int replayRecoveryRebuildBudget;
    public final int replayHardFaultRebuildBudget;
    public final boolean allowOrphanReplaceUpsert;
    public final int liqMismatchToleranceLots;
    public final int debugDecisionSamples;
    public final int debugDecisionSampleRate;
    public final boolean debugForceEntry;
    public final boolean forceReplayMode;
    public final boolean enableMlInReplay;
    /** BL.3: When SIGNAL_VALIDATION and in replay, bypass only SelectionLayer P_dir/P_fill gates; integrity/risk/cooldown unchanged. */
    public final ReplayValidationMode replayValidationMode;
    public final boolean realTrading;
    public final boolean isReplay;

    public static final class A3Params {
        public int activeWindowTicks = DEFAULT_ACTIVE_WINDOW_TICKS;
        public long absDecayHalfLifeMs = DEFAULT_ABS_DECAY_HALF_LIFE_MS;
        
        // ==========================================================================
        // PRODUCTION CONFIG: "Flash & Hold" Strategy
        // ==========================================================================
        
        // --- 1. ABSORPTION (The "Flash & Hold" Strategy) ---
        // Tradable default. For PROD strict use a preset (e.g. zAbsMin=3.5).
        public double zAbsMin = 2.5;          // Tradable default (use 2.0 for replay-heavy testing; 3.5 for strict)
        
        // Instant promotion. Do not wait. Capture the reload immediately.
        public long absMinPersistMs = 0L;     // PROD: Fast. (Was 500 in v1)
        public int absClearAfterLowCount = DEFAULT_ABS_CLEAR_AFTER_LOW_COUNT;

        // The "Zombie Window". If no sweep happens within 4 seconds,
        // the liquidity is gone/stale. Let it go.
        public long absDecayHoldMs = 4000L;   // PROD: Realistic. (Was 2000 in debug)
        
        public AbsorptionMode absorptionMode = DEFAULT_ABSORPTION_MODE;
        public long absDepthTradeWindowMs = DEFAULT_ABS_DEPTH_TRADE_WINDOW_MS;
        public IcebergReloadMode icebergReloadMode;
        public boolean icebergCancelAddHeuristic = DEFAULT_ICEBERG_CANCEL_ADD_HEURISTIC;
        public long icebergCancelAddRecoveryMs = DEFAULT_ICEBERG_CANCEL_ADD_RECOVERY_MS;
        public long sweepMaxGapMs = DEFAULT_SWEEP_MAX_GAP_MS;
        
        // --- 2. SWEEPS (Stop Runs) ---
        // Revert to standard ES volatility. Ignore 2-tick noise.
        public int minLevelsCleared = 3;      // PROD: Standard. (Was 4 in debug)
        public double zSweepMin = 2.0;        // PROD: Moderate. (Was 2.5 in debug)
        
        public long distWindowMs = DEFAULT_DIST_WINDOW_MS;
        public double distRefillHigh = DEFAULT_DIST_REFILL_HIGH;
        public double distRefillLow = DEFAULT_DIST_REFILL_LOW;
        
        // --- 3. GATING (The Safety Net) ---
        // Tradable default. For PROD strict use a preset (e.g. distConfMin=0.80).
        public double distConfMin = 0.60;     // Tradable default (0.50–0.70; use 0.80 for strict)
        
        public int impactProximityTicks = DEFAULT_IMPACT_PROXIMITY_TICKS;
        public long markoutHorizonMs = DEFAULT_MARKOUT_HORIZON_MS;
        public double dirLabelTicks = DEFAULT_DIR_LABEL_TICKS;
        public long fillWindowMs = DEFAULT_FILL_WINDOW_MS;
        public int toxMaeTicks = DEFAULT_TOX_MAE_TICKS;
        public long toxWindowMs = DEFAULT_TOX_WINDOW_MS;
        public double gammaDir = 0.70;        // FEED_BEAST: Higher confidence required (was 0.60)
        public double gammaFill = DEFAULT_GAMMA_FILL;
        public int modelWarmupSamples = DEFAULT_MODEL_WARMUP_SAMPLES;
        public int markoutGuardrailWindow = DEFAULT_MARKOUT_GUARDRAIL_WINDOW;
        public int defaultQty = DEFAULT_DEFAULT_QTY;
        public long entryTtlMsPassive = DEFAULT_ENTRY_TTL_MS_PASSIVE;
        public long entryTtlMsMarketable = DEFAULT_ENTRY_TTL_MS_MARKETABLE;
        
        // --- 4. EXECUTION ---
        // Never pay spread.
        public int maxEntrySlippageTicks = 0; // PROD: No chasing. Limit orders only.
        
        public int stopTicksFade = DEFAULT_STOP_TICKS_FADE;
        public int targetTicksFade = DEFAULT_TARGET_TICKS_FADE;
        public int stopTicksVacuum = DEFAULT_STOP_TICKS_VACUUM;
        public int targetTicksVacuum = DEFAULT_TARGET_TICKS_VACUUM;
        public long maxHoldMs = DEFAULT_MAX_HOLD_MS;
        public long cooldownMs = DEFAULT_COOLDOWN_MS;
        public long cooldownAfterRejectMs = DEFAULT_COOLDOWN_AFTER_REJECT_MS;
        public int maxPosition = DEFAULT_MAX_POSITION;
        public int maxConsecutiveLosses = DEFAULT_MAX_CONSEC_LOSSES;
        public int maxTradesPer5Min = DEFAULT_MAX_TRADES_PER_5MIN;
        public int maxRejectsPerMin = DEFAULT_MAX_REJECTS_PER_MIN;
        public double maxDailyLoss = 0.0;
        public int orphanBudgetTokens = DEFAULT_ORPHAN_BUDGET_TOKENS;
        public int liqMismatchBudgetTokens = DEFAULT_LIQ_MISMATCH_BUDGET_TOKENS;
        public int replayRecoveryQuietIntervals = DEFAULT_REPLAY_RECOVERY_QUIET_INTERVALS;
        public int replayRecoveryStableOkIntervals = DEFAULT_REPLAY_RECOVERY_STABLE_OK_INTERVALS;
        public int replayRecoveryFailureConfirmIntervals = DEFAULT_REPLAY_RECOVERY_FAILURE_CONFIRM_INTERVALS;
        public int replayRecoveryMaxUnstableIntervals = DEFAULT_REPLAY_RECOVERY_MAX_UNSTABLE_INTERVALS;
        public int replayRecoveryRebuildBudget = DEFAULT_REPLAY_RECOVERY_REBUILD_BUDGET;
        public int replayHardFaultRebuildBudget = DEFAULT_REPLAY_HARD_FAULT_REBUILD_BUDGET;
        public boolean allowOrphanReplaceUpsert = DEFAULT_ALLOW_ORPHAN_REPLACE_UPSERT;
        public int liqMismatchToleranceLots = DEFAULT_LIQ_MISMATCH_TOLERANCE_LOTS;
        public int debugDecisionSamples = DEFAULT_DEBUG_DECISION_SAMPLES;
        public int debugDecisionSampleRate = DEFAULT_DEBUG_DECISION_SAMPLE_RATE;
        public boolean debugForceEntry = DEFAULT_DEBUG_FORCE_ENTRY;
        public boolean forceReplayMode = DEFAULT_FORCE_REPLAY_MODE;
        public boolean enableMlInReplay = DEFAULT_ENABLE_ML_IN_REPLAY;
        /** BL.3: 0=FULL_FIDELITY (default), 1=SIGNAL_VALIDATION. Stored as enum in core. */
        public ReplayValidationMode replayValidationMode = ReplayValidationMode.FULL_FIDELITY;
        /** When false, use paper execution (no real orders). When true, use live gateway unless isReplay/forceReplayMode. */
        public boolean realTrading = true;
        /** Set by addon when in replay; with forceReplayMode or !realTrading triggers paper execution. */
        public boolean isReplay = false;
    }

    public EngineConfig(int ringCapacityBytes,
                        int bookWindowTicks,
                        double dirThreshold,
                        double fillThreshold,
                        long cooldownNs,
                        int maxInventory,
                        int maxConsecStops,
                        int maxTradesPerWindow,
                        double rejectionRateLimit,
                        int maxRejections,
                        long tradeWindowNs,
                        boolean sessionGating,
                        boolean blockLunch,
                        long sessionStartNs,
                        long sessionEndNs,
                        long lunchStartNs,
                        long lunchEndNs,
                        boolean captureEnabled,
                        String capturePath,
                        int captureBufferBytes,
                        int captureQueueDepth,
                        boolean captureAsync,
                        IdleStrategy idleStrategy,
                        long idleParkNs) {
        this(ringCapacityBytes,
                bookWindowTicks,
                dirThreshold,
                fillThreshold,
                cooldownNs,
                maxInventory,
                maxConsecStops,
                maxTradesPerWindow,
                rejectionRateLimit,
                maxRejections,
                tradeWindowNs,
                sessionGating,
                blockLunch,
                sessionStartNs,
                sessionEndNs,
                lunchStartNs,
                lunchEndNs,
                captureEnabled,
                capturePath,
                captureBufferBytes,
                captureQueueDepth,
                captureAsync,
                idleStrategy,
                idleParkNs,
                DEFAULT_ALLOW_REPLAY_TIMESTAMP_REWIND);
    }

    public EngineConfig(int ringCapacityBytes,
                        int bookWindowTicks,
                        double dirThreshold,
                        double fillThreshold,
                        long cooldownNs,
                        int maxInventory,
                        int maxConsecStops,
                        int maxTradesPerWindow,
                        double rejectionRateLimit,
                        int maxRejections,
                        long tradeWindowNs,
                        boolean sessionGating,
                        boolean blockLunch,
                        long sessionStartNs,
                        long sessionEndNs,
                        long lunchStartNs,
                        long lunchEndNs,
                        boolean captureEnabled,
                        String capturePath,
                        int captureBufferBytes,
                        int captureQueueDepth,
                        boolean captureAsync,
                        IdleStrategy idleStrategy,
                        long idleParkNs,
                        boolean allowReplayTimestampRewind) {
        this(ringCapacityBytes,
                bookWindowTicks,
                dirThreshold,
                fillThreshold,
                cooldownNs,
                maxInventory,
                maxConsecStops,
                maxTradesPerWindow,
                rejectionRateLimit,
                maxRejections,
                tradeWindowNs,
                sessionGating,
                blockLunch,
                sessionStartNs,
                sessionEndNs,
                lunchStartNs,
                lunchEndNs,
                captureEnabled,
                capturePath,
                captureBufferBytes,
                captureQueueDepth,
                captureAsync,
                idleStrategy,
                idleParkNs,
                allowReplayTimestampRewind,
                DEFAULT_ORDER_QTY,
                DEFAULT_TARGET_TICKS,
                DEFAULT_STOP_TICKS,
                DEFAULT_KEY_LEVEL_TOLERANCE_TICKS,
                DEFAULT_SWEEP_MIN_VOLUME,
                DEFAULT_SWEEP_WINDOW_NS,
                DEFAULT_SWEEP_MIN_LEVELS,
                DEFAULT_SWEEP_MAX_VOLUME,
                DEFAULT_SWEEP_ICEBERG_MAX_DIST_TICKS,
                DEFAULT_SWEEP_GAP_NS,
                DEFAULT_DISTRIBUTION_WINDOW_NS,
                DEFAULT_ABSORPTION_TRIGGER_VOLUME,
                DEFAULT_RELOAD_CLUSTER_WINDOW_NS,
                DEFAULT_Z_ABS_MIN,
                DEFAULT_ABS_MIN_PERSIST_NS,
                DEFAULT_ABS_DECAY_HALF_LIFE_NS,
                DEFAULT_Z_SWEEP_MIN,
                DEFAULT_MODEL_WARMUP_SAMPLES);
    }

    public EngineConfig(int ringCapacityBytes,
                        int bookWindowTicks,
                        double dirThreshold,
                        double fillThreshold,
                        long cooldownNs,
                        int maxInventory,
                        int maxConsecStops,
                        int maxTradesPerWindow,
                        double rejectionRateLimit,
                        int maxRejections,
                        long tradeWindowNs,
                        boolean sessionGating,
                        boolean blockLunch,
                        long sessionStartNs,
                        long sessionEndNs,
                        long lunchStartNs,
                        long lunchEndNs,
                        boolean captureEnabled,
                        String capturePath,
                        int captureBufferBytes,
                        int captureQueueDepth,
                        boolean captureAsync,
                        IdleStrategy idleStrategy,
                        long idleParkNs,
                        boolean allowReplayTimestampRewind,
                        int orderQty,
                        int targetTicks,
                        int stopTicks,
                        int keyLevelToleranceTicks,
                        int sweepMinVolume,
                        long sweepWindowNs,
                        int sweepMinLevels,
                        int sweepMaxVolume,
                        int sweepIcebergMaxDistTicks,
                        long sweepGapNs,
                        long distributionWindowNs,
                        int absorptionTriggerVolume,
                        long reloadClusterWindowNs,
                        double zAbsMin,
                        long absMinPersistNs,
                        long absDecayHalfLifeNs,
                        double zSweepMin,
                        int modelWarmupSamples) {
        this(ringCapacityBytes,
                bookWindowTicks,
                dirThreshold,
                fillThreshold,
                cooldownNs,
                maxInventory,
                maxConsecStops,
                maxTradesPerWindow,
                rejectionRateLimit,
                maxRejections,
                tradeWindowNs,
                sessionGating,
                blockLunch,
                sessionStartNs,
                sessionEndNs,
                lunchStartNs,
                lunchEndNs,
                captureEnabled,
                capturePath,
                captureBufferBytes,
                captureQueueDepth,
                captureAsync,
                idleStrategy,
                idleParkNs,
                allowReplayTimestampRewind,
                orderQty,
                targetTicks,
                stopTicks,
                keyLevelToleranceTicks,
                sweepMinVolume,
                sweepWindowNs,
                sweepMinLevels,
                sweepMaxVolume,
                sweepIcebergMaxDistTicks,
                sweepGapNs,
                distributionWindowNs,
                absorptionTriggerVolume,
                reloadClusterWindowNs,
                zAbsMin,
                absMinPersistNs,
                absDecayHalfLifeNs,
                zSweepMin,
                modelWarmupSamples,
                new A3Params());
    }

    public EngineConfig(int ringCapacityBytes,
                        int bookWindowTicks,
                        double dirThreshold,
                        double fillThreshold,
                        long cooldownNs,
                        int maxInventory,
                        int maxConsecStops,
                        int maxTradesPerWindow,
                        double rejectionRateLimit,
                        int maxRejections,
                        long tradeWindowNs,
                        boolean sessionGating,
                        boolean blockLunch,
                        long sessionStartNs,
                        long sessionEndNs,
                        long lunchStartNs,
                        long lunchEndNs,
                        boolean captureEnabled,
                        String capturePath,
                        int captureBufferBytes,
                        int captureQueueDepth,
                        boolean captureAsync,
                        IdleStrategy idleStrategy,
                        long idleParkNs,
                        boolean allowReplayTimestampRewind,
                        int orderQty,
                        int targetTicks,
                        int stopTicks,
                        int keyLevelToleranceTicks,
                        int sweepMinVolume,
                        long sweepWindowNs,
                        int sweepMinLevels,
                        int sweepMaxVolume,
                        int sweepIcebergMaxDistTicks,
                        long sweepGapNs,
                        long distributionWindowNs,
                        int absorptionTriggerVolume,
                        long reloadClusterWindowNs,
                        double zAbsMin,
                        long absMinPersistNs,
                        long absDecayHalfLifeNs,
                        double zSweepMin,
                        int modelWarmupSamples,
                        A3Params a3Params) {
        A3Params a3 = a3Params != null ? a3Params : new A3Params();
        this.ringCapacityBytes = ringCapacityBytes > 0 ? ringCapacityBytes : DEFAULT_RING_CAPACITY_BYTES;
        this.activeWindowTicks = a3.activeWindowTicks > 0 ? a3.activeWindowTicks : DEFAULT_ACTIVE_WINDOW_TICKS;
        this.bookWindowTicks = bookWindowTicks > 0 ? bookWindowTicks : this.activeWindowTicks;
        this.dirThreshold = dirThreshold > 0.0 ? dirThreshold
                : (a3.gammaDir > 0.0 ? a3.gammaDir : DEFAULT_DIR_THRESHOLD);
        this.fillThreshold = fillThreshold > 0.0 ? fillThreshold
                : (a3.gammaFill > 0.0 ? a3.gammaFill : DEFAULT_FILL_THRESHOLD);
        long resolvedCooldownNs = cooldownNs > 0 ? cooldownNs : DEFAULT_COOLDOWN_NS;
        if (a3.cooldownMs > 0) {
            resolvedCooldownNs = a3.cooldownMs * 1_000_000L;
        }
        this.cooldownNs = resolvedCooldownNs;
        this.cooldownMs = resolvedCooldownNs / 1_000_000L;
        long rejectMs = a3.cooldownAfterRejectMs > 0 ? a3.cooldownAfterRejectMs : DEFAULT_COOLDOWN_AFTER_REJECT_MS;
        this.cooldownAfterRejectNs = rejectMs * 1_000_000L;
        this.maxInventory = maxInventory > 0 ? maxInventory
                : (a3.maxPosition > 0 ? a3.maxPosition : DEFAULT_MAX_INVENTORY);
        this.maxPosition = a3.maxPosition > 0 ? a3.maxPosition : this.maxInventory;
        this.maxConsecStops = maxConsecStops > 0 ? maxConsecStops
                : (a3.maxConsecutiveLosses > 0 ? a3.maxConsecutiveLosses : DEFAULT_MAX_CONSEC_STOPS);
        this.maxConsecutiveLosses = a3.maxConsecutiveLosses > 0 ? a3.maxConsecutiveLosses : this.maxConsecStops;
        this.maxTradesPerWindow = maxTradesPerWindow > 0 ? maxTradesPerWindow
                : (a3.maxTradesPer5Min > 0 ? a3.maxTradesPer5Min : DEFAULT_MAX_TRADES_PER_WINDOW);
        this.maxTradesPer5Min = a3.maxTradesPer5Min > 0 ? a3.maxTradesPer5Min : this.maxTradesPerWindow;
        this.rejectionRateLimit = rejectionRateLimit > 0.0 ? rejectionRateLimit : DEFAULT_REJECTION_RATE;
        this.maxRejections = maxRejections > 0 ? maxRejections
                : (a3.maxRejectsPerMin > 0 ? a3.maxRejectsPerMin : DEFAULT_MAX_REJECTIONS);
        this.maxRejectsPerMin = a3.maxRejectsPerMin > 0 ? a3.maxRejectsPerMin : this.maxRejections;
        this.maxDailyLoss = a3.maxDailyLoss > 0.0 ? a3.maxDailyLoss : 0.0;
        this.tradeWindowNs = tradeWindowNs > 0 ? tradeWindowNs : DEFAULT_TRADE_WINDOW_NS;
        this.sessionGating = sessionGating;
        this.blockLunch = blockLunch;
        this.sessionStartNs = sessionStartNs >= 0 ? sessionStartNs : DEFAULT_SESSION_START_NS;
        this.sessionEndNs = sessionEndNs >= 0 ? sessionEndNs : DEFAULT_SESSION_END_NS;
        this.lunchStartNs = lunchStartNs;
        this.lunchEndNs = lunchEndNs;
        this.captureEnabled = captureEnabled;
        this.capturePath = capturePath;
        this.captureBufferBytes = captureBufferBytes > 0 ? captureBufferBytes : DEFAULT_CAPTURE_BUFFER_BYTES;
        this.captureQueueDepth = captureQueueDepth > 0 ? captureQueueDepth : DEFAULT_CAPTURE_QUEUE_DEPTH;
        this.captureAsync = captureAsync;
        this.idleStrategy = idleStrategy != null ? idleStrategy : DEFAULT_IDLE_STRATEGY;
        this.idleParkNs = idleParkNs > 0 ? idleParkNs : DEFAULT_IDLE_PARK_NS;
        this.allowReplayTimestampRewind = allowReplayTimestampRewind;
        this.orderQty = orderQty > 0 ? orderQty : (a3.defaultQty > 0 ? a3.defaultQty : DEFAULT_ORDER_QTY);
        this.defaultQty = this.orderQty;
        this.targetTicks = targetTicks > 0 ? targetTicks
                : (a3.targetTicksVacuum > 0 ? a3.targetTicksVacuum : DEFAULT_TARGET_TICKS);
        this.stopTicks = stopTicks > 0 ? stopTicks
                : (a3.stopTicksVacuum > 0 ? a3.stopTicksVacuum : DEFAULT_STOP_TICKS);
        this.stopTicksFade = a3.stopTicksFade > 0 ? a3.stopTicksFade : this.stopTicks;
        this.targetTicksFade = a3.targetTicksFade > 0 ? a3.targetTicksFade : this.targetTicks;
        this.stopTicksVacuum = a3.stopTicksVacuum > 0 ? a3.stopTicksVacuum : this.stopTicks;
        this.targetTicksVacuum = a3.targetTicksVacuum > 0 ? a3.targetTicksVacuum : this.targetTicks;
        int proximity = a3.impactProximityTicks > 0 ? a3.impactProximityTicks : DEFAULT_IMPACT_PROXIMITY_TICKS;
        this.keyLevelToleranceTicks = keyLevelToleranceTicks > 0 ? keyLevelToleranceTicks : proximity;
        this.impactProximityTicks = proximity;
        this.sweepMinVolume = Math.max(0, sweepMinVolume);
        this.sweepWindowNs = sweepWindowNs > 0 ? sweepWindowNs : DEFAULT_SWEEP_WINDOW_NS;
        int resolvedMinLevels = sweepMinLevels > 0 ? sweepMinLevels
                : (a3.minLevelsCleared > 0 ? a3.minLevelsCleared : DEFAULT_MIN_LEVELS_CLEARED);
        this.sweepMinLevels = resolvedMinLevels;
        this.minLevelsCleared = resolvedMinLevels;
        this.sweepMaxVolume = Math.max(0, sweepMaxVolume);
        this.sweepIcebergMaxDistTicks = Math.max(0, sweepIcebergMaxDistTicks);
        long resolvedSweepGapNs = sweepGapNs > 0 ? sweepGapNs
                : (a3.sweepMaxGapMs > 0 ? a3.sweepMaxGapMs * 1_000_000L : DEFAULT_SWEEP_GAP_NS);
        this.sweepGapNs = resolvedSweepGapNs;
        this.sweepMaxGapMs = resolvedSweepGapNs / 1_000_000L;
        long resolvedDistWindowNs = distributionWindowNs > 0 ? distributionWindowNs
                : (a3.distWindowMs > 0 ? a3.distWindowMs * 1_000_000L : DEFAULT_DISTRIBUTION_WINDOW_NS);
        this.distributionWindowNs = resolvedDistWindowNs;
        this.distWindowMs = resolvedDistWindowNs / 1_000_000L;
        this.absorptionTriggerVolume = Math.max(0, absorptionTriggerVolume);
        this.reloadClusterWindowNs = reloadClusterWindowNs > 0 ? reloadClusterWindowNs
                : DEFAULT_RELOAD_CLUSTER_WINDOW_NS;
        this.zAbsMin = zAbsMin >= 0.0 ? zAbsMin : a3.zAbsMin;
        // Allow 0 as a valid value for absMinPersistNs (instant promotion)
        long resolvedPersistNs = absMinPersistNs >= 0 ? absMinPersistNs
                : (a3.absMinPersistMs >= 0 ? a3.absMinPersistMs * 1_000_000L : DEFAULT_ABS_MIN_PERSIST_NS);
        this.absMinPersistNs = resolvedPersistNs;
        this.absMinPersistMs = resolvedPersistNs / 1_000_000L;
        this.absClearAfterLowCount = a3.absClearAfterLowCount > 0
                ? a3.absClearAfterLowCount
                : DEFAULT_ABS_CLEAR_AFTER_LOW_COUNT;
        // absDecayHoldMs: "Zombie Mode" - how long absorption stays promoted after z drops below exit threshold
        long resolvedHoldNs = a3.absDecayHoldMs >= 0 ? a3.absDecayHoldMs * 1_000_000L : DEFAULT_ABS_MIN_PERSIST_NS;
        this.absDecayHoldNs = resolvedHoldNs;
        this.absDecayHoldMs = resolvedHoldNs / 1_000_000L;
        long resolvedHalfLifeNs = absDecayHalfLifeNs > 0 ? absDecayHalfLifeNs
                : (a3.absDecayHalfLifeMs > 0 ? a3.absDecayHalfLifeMs * 1_000_000L
                : DEFAULT_ABS_DECAY_HALF_LIFE_NS);
        this.absDecayHalfLifeNs = resolvedHalfLifeNs;
        this.absDecayHalfLifeMs = resolvedHalfLifeNs / 1_000_000L;
        AbsorptionMode resolvedAbsMode = a3.absorptionMode != null
                ? a3.absorptionMode
                : DEFAULT_ABSORPTION_MODE;
        this.absorptionMode = resolvedAbsMode;
        long resolvedDepthWindowNs = a3.absDepthTradeWindowMs > 0
                ? a3.absDepthTradeWindowMs * 1_000_000L
                : DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS;
        this.absDepthTradeWindowNs = resolvedDepthWindowNs;
        this.absDepthTradeWindowMs = resolvedDepthWindowNs / 1_000_000L;
        IcebergReloadMode resolvedReloadMode = a3.icebergReloadMode != null
                ? a3.icebergReloadMode
                : DEFAULT_ICEBERG_RELOAD_MODE;
        if (a3.icebergReloadMode == null && a3.icebergCancelAddHeuristic) {
            resolvedReloadMode = IcebergReloadMode.CANCEL_ADD_ONLY;
        }
        this.icebergReloadMode = resolvedReloadMode;
        long resolvedCancelAddMs = a3.icebergCancelAddRecoveryMs > 0 ? a3.icebergCancelAddRecoveryMs
                : DEFAULT_ICEBERG_CANCEL_ADD_RECOVERY_MS;
        this.icebergCancelAddRecoveryMs = resolvedCancelAddMs;
        this.icebergCancelAddRecoveryNs = resolvedCancelAddMs * 1_000_000L;
        this.zSweepMin = zSweepMin >= 0.0 ? zSweepMin : a3.zSweepMin;
        this.modelWarmupSamples = modelWarmupSamples >= 0 ? modelWarmupSamples : a3.modelWarmupSamples;
        this.distRefillHigh = a3.distRefillHigh > 0.0 ? a3.distRefillHigh : DEFAULT_DIST_REFILL_HIGH;
        this.distRefillLow = a3.distRefillLow > 0.0 ? a3.distRefillLow : DEFAULT_DIST_REFILL_LOW;
        this.distConfMin = a3.distConfMin > 0.0 ? a3.distConfMin : DEFAULT_DIST_CONF_MIN;
        this.markoutHorizonMs = a3.markoutHorizonMs > 0 ? a3.markoutHorizonMs : DEFAULT_MARKOUT_HORIZON_MS;
        this.dirLabelTicks = a3.dirLabelTicks != 0.0 ? a3.dirLabelTicks : DEFAULT_DIR_LABEL_TICKS;
        this.fillWindowMs = a3.fillWindowMs > 0 ? a3.fillWindowMs : DEFAULT_FILL_WINDOW_MS;
        this.toxMaeTicks = a3.toxMaeTicks > 0 ? a3.toxMaeTicks : DEFAULT_TOX_MAE_TICKS;
        this.toxWindowMs = a3.toxWindowMs > 0 ? a3.toxWindowMs : DEFAULT_TOX_WINDOW_MS;
        this.gammaDir = a3.gammaDir > 0.0 ? a3.gammaDir : this.dirThreshold;
        this.gammaFill = a3.gammaFill > 0.0 ? a3.gammaFill : this.fillThreshold;
        this.markoutGuardrailWindow = a3.markoutGuardrailWindow > 0 ? a3.markoutGuardrailWindow
                : DEFAULT_MARKOUT_GUARDRAIL_WINDOW;
        this.entryTtlMsPassive = a3.entryTtlMsPassive > 0 ? a3.entryTtlMsPassive : DEFAULT_ENTRY_TTL_MS_PASSIVE;
        this.entryTtlMsMarketable = a3.entryTtlMsMarketable > 0 ? a3.entryTtlMsMarketable
                : DEFAULT_ENTRY_TTL_MS_MARKETABLE;
        this.maxEntrySlippageTicks = a3.maxEntrySlippageTicks > 0 ? a3.maxEntrySlippageTicks
                : DEFAULT_MAX_ENTRY_SLIPPAGE_TICKS;
        this.maxHoldMs = a3.maxHoldMs > 0 ? a3.maxHoldMs : DEFAULT_MAX_HOLD_MS;
        int effectiveOrphan = a3.orphanBudgetTokens > 0 ? a3.orphanBudgetTokens : DEFAULT_ORPHAN_BUDGET_TOKENS;
        this.orphanBudgetTokens = (a3.forceReplayMode && effectiveOrphan == DEFAULT_ORPHAN_BUDGET_TOKENS)
                ? DEFAULT_ORPHAN_BUDGET_REPLAY_TOKENS : effectiveOrphan;
        int effectiveLiq = a3.liqMismatchBudgetTokens > 0 ? a3.liqMismatchBudgetTokens : DEFAULT_LIQ_MISMATCH_BUDGET_TOKENS;
        this.liqMismatchBudgetTokens = (a3.forceReplayMode && effectiveLiq == DEFAULT_LIQ_MISMATCH_BUDGET_TOKENS)
                ? DEFAULT_LIQ_MISMATCH_BUDGET_REPLAY_TOKENS : effectiveLiq;
        this.replayRecoveryQuietIntervals = a3.replayRecoveryQuietIntervals > 0
                ? a3.replayRecoveryQuietIntervals
                : DEFAULT_REPLAY_RECOVERY_QUIET_INTERVALS;
        this.replayRecoveryStableOkIntervals = a3.replayRecoveryStableOkIntervals > 0
                ? a3.replayRecoveryStableOkIntervals
                : DEFAULT_REPLAY_RECOVERY_STABLE_OK_INTERVALS;
        this.replayRecoveryFailureConfirmIntervals = a3.replayRecoveryFailureConfirmIntervals > 0
                ? a3.replayRecoveryFailureConfirmIntervals
                : DEFAULT_REPLAY_RECOVERY_FAILURE_CONFIRM_INTERVALS;
        this.replayRecoveryMaxUnstableIntervals = a3.replayRecoveryMaxUnstableIntervals > 0
                ? a3.replayRecoveryMaxUnstableIntervals
                : DEFAULT_REPLAY_RECOVERY_MAX_UNSTABLE_INTERVALS;
        this.replayRecoveryRebuildBudget = a3.replayRecoveryRebuildBudget > 0
                ? a3.replayRecoveryRebuildBudget
                : DEFAULT_REPLAY_RECOVERY_REBUILD_BUDGET;
        this.replayHardFaultRebuildBudget = a3.replayHardFaultRebuildBudget > 0
                ? a3.replayHardFaultRebuildBudget
                : DEFAULT_REPLAY_HARD_FAULT_REBUILD_BUDGET;
        this.allowOrphanReplaceUpsert = a3.allowOrphanReplaceUpsert;
        this.liqMismatchToleranceLots = a3.liqMismatchToleranceLots > 0 ? a3.liqMismatchToleranceLots
                : DEFAULT_LIQ_MISMATCH_TOLERANCE_LOTS;
        this.debugDecisionSamples = a3.debugDecisionSamples > 0 ? a3.debugDecisionSamples
                : DEFAULT_DEBUG_DECISION_SAMPLES;
        this.debugDecisionSampleRate = a3.debugDecisionSampleRate > 0 ? a3.debugDecisionSampleRate
                : DEFAULT_DEBUG_DECISION_SAMPLE_RATE;
        this.debugForceEntry = a3.debugForceEntry;
        this.forceReplayMode = a3.forceReplayMode;
        this.enableMlInReplay = a3.enableMlInReplay;
        this.replayValidationMode = a3.replayValidationMode != null ? a3.replayValidationMode : ReplayValidationMode.FULL_FIDELITY;
        this.realTrading = a3.realTrading;
        this.isReplay = a3.isReplay;
    }

    public static EngineConfig defaults() {
        return new EngineConfig(DEFAULT_RING_CAPACITY_BYTES,
                DEFAULT_BOOK_WINDOW_TICKS,
                DEFAULT_DIR_THRESHOLD,
                DEFAULT_FILL_THRESHOLD,
                DEFAULT_COOLDOWN_NS,
                DEFAULT_MAX_INVENTORY,
                DEFAULT_MAX_CONSEC_STOPS,
                DEFAULT_MAX_TRADES_PER_WINDOW,
                DEFAULT_REJECTION_RATE,
                DEFAULT_MAX_REJECTIONS,
                DEFAULT_TRADE_WINDOW_NS,
                false,
                false,
                DEFAULT_SESSION_START_NS,
                DEFAULT_SESSION_END_NS,
                DEFAULT_LUNCH_START_NS,
                DEFAULT_LUNCH_END_NS,
                false,
                null,
                DEFAULT_CAPTURE_BUFFER_BYTES,
                DEFAULT_CAPTURE_QUEUE_DEPTH,
                DEFAULT_CAPTURE_ASYNC,
                DEFAULT_IDLE_STRATEGY,
                DEFAULT_IDLE_PARK_NS,
                DEFAULT_ALLOW_REPLAY_TIMESTAMP_REWIND,
                DEFAULT_ORDER_QTY,
                DEFAULT_TARGET_TICKS,
                DEFAULT_STOP_TICKS,
                DEFAULT_KEY_LEVEL_TOLERANCE_TICKS,
                DEFAULT_SWEEP_MIN_VOLUME,
                DEFAULT_SWEEP_WINDOW_NS,
                DEFAULT_SWEEP_MIN_LEVELS,
                DEFAULT_SWEEP_MAX_VOLUME,
                DEFAULT_SWEEP_ICEBERG_MAX_DIST_TICKS,
                DEFAULT_SWEEP_GAP_NS,
                DEFAULT_DISTRIBUTION_WINDOW_NS,
                DEFAULT_ABSORPTION_TRIGGER_VOLUME,
                DEFAULT_RELOAD_CLUSTER_WINDOW_NS,
                DEFAULT_Z_ABS_MIN,
                DEFAULT_ABS_MIN_PERSIST_NS,
                DEFAULT_ABS_DECAY_HALF_LIFE_NS,
                DEFAULT_Z_SWEEP_MIN,
                DEFAULT_MODEL_WARMUP_SAMPLES);
    }

    public static EngineConfig thinMarketDefaults() {
        A3Params a3 = new A3Params();
        a3.minLevelsCleared = 1;
        a3.zSweepMin = 1.5;
        a3.absDecayHalfLifeMs = 2000L;
        a3.activeWindowTicks = 20;
        a3.absDecayHoldMs = 8000L;
        a3.distConfMin = DEFAULT_DIST_CONF_MIN;
        a3.gammaDir = DEFAULT_GAMMA_DIR;
        a3.gammaFill = DEFAULT_GAMMA_FILL;
        a3.forceReplayMode = true;
        a3.enableMlInReplay = true;
        a3.modelWarmupSamples = 20;  // Reduced for replay/thin market so firing can start sooner
        return new EngineConfig(DEFAULT_RING_CAPACITY_BYTES,
                DEFAULT_BOOK_WINDOW_TICKS,
                DEFAULT_DIR_THRESHOLD,
                DEFAULT_FILL_THRESHOLD,
                DEFAULT_COOLDOWN_NS,
                DEFAULT_MAX_INVENTORY,
                DEFAULT_MAX_CONSEC_STOPS,
                DEFAULT_MAX_TRADES_PER_WINDOW,
                DEFAULT_REJECTION_RATE,
                DEFAULT_MAX_REJECTIONS,
                DEFAULT_TRADE_WINDOW_NS,
                false,
                false,
                DEFAULT_SESSION_START_NS,
                DEFAULT_SESSION_END_NS,
                DEFAULT_LUNCH_START_NS,
                DEFAULT_LUNCH_END_NS,
                false,
                null,
                DEFAULT_CAPTURE_BUFFER_BYTES,
                DEFAULT_CAPTURE_QUEUE_DEPTH,
                DEFAULT_CAPTURE_ASYNC,
                DEFAULT_IDLE_STRATEGY,
                DEFAULT_IDLE_PARK_NS,
                true,
                DEFAULT_ORDER_QTY,
                DEFAULT_TARGET_TICKS,
                DEFAULT_STOP_TICKS,
                DEFAULT_KEY_LEVEL_TOLERANCE_TICKS,
                DEFAULT_SWEEP_MIN_VOLUME,
                DEFAULT_SWEEP_WINDOW_NS,
                1,
                DEFAULT_SWEEP_MAX_VOLUME,
                DEFAULT_SWEEP_ICEBERG_MAX_DIST_TICKS,
                DEFAULT_SWEEP_GAP_NS,
                DEFAULT_DISTRIBUTION_WINDOW_NS,
                DEFAULT_ABSORPTION_TRIGGER_VOLUME,
                DEFAULT_RELOAD_CLUSTER_WINDOW_NS,
                DEFAULT_Z_ABS_MIN,
                DEFAULT_ABS_MIN_PERSIST_NS,
                2000L * 1_000_000L,
                1.5,
                20,  // modelWarmupSamples: reduced for thin market / replay
                a3);
    }

    public EngineConfig withAllowReplayTimestampRewind(boolean allowReplayTimestampRewind) {
        A3Params a3 = new A3Params();
        a3.activeWindowTicks = activeWindowTicks;
        a3.absDecayHalfLifeMs = absDecayHalfLifeMs;
        a3.zAbsMin = zAbsMin;
        a3.absMinPersistMs = absMinPersistMs;
        a3.absorptionMode = absorptionMode;
        a3.absDepthTradeWindowMs = absDepthTradeWindowMs;
        a3.icebergReloadMode = icebergReloadMode;
        a3.icebergCancelAddHeuristic = false;
        a3.icebergCancelAddRecoveryMs = icebergCancelAddRecoveryMs;
        a3.sweepMaxGapMs = sweepMaxGapMs;
        a3.minLevelsCleared = minLevelsCleared;
        a3.zSweepMin = zSweepMin;
        a3.distWindowMs = distWindowMs;
        a3.distRefillHigh = distRefillHigh;
        a3.distRefillLow = distRefillLow;
        a3.distConfMin = distConfMin;
        a3.impactProximityTicks = impactProximityTicks;
        a3.markoutHorizonMs = markoutHorizonMs;
        a3.dirLabelTicks = dirLabelTicks;
        a3.fillWindowMs = fillWindowMs;
        a3.toxMaeTicks = toxMaeTicks;
        a3.toxWindowMs = toxWindowMs;
        a3.gammaDir = gammaDir;
        a3.gammaFill = gammaFill;
        a3.modelWarmupSamples = modelWarmupSamples;
        a3.markoutGuardrailWindow = markoutGuardrailWindow;
        a3.defaultQty = defaultQty;
        a3.entryTtlMsPassive = entryTtlMsPassive;
        a3.entryTtlMsMarketable = entryTtlMsMarketable;
        a3.maxEntrySlippageTicks = maxEntrySlippageTicks;
        a3.stopTicksFade = stopTicksFade;
        a3.targetTicksFade = targetTicksFade;
        a3.stopTicksVacuum = stopTicksVacuum;
        a3.targetTicksVacuum = targetTicksVacuum;
        a3.maxHoldMs = maxHoldMs;
        a3.cooldownMs = cooldownMs;
        a3.maxPosition = maxPosition;
        a3.maxConsecutiveLosses = maxConsecutiveLosses;
        a3.maxTradesPer5Min = maxTradesPer5Min;
        a3.maxRejectsPerMin = maxRejectsPerMin;
        a3.maxDailyLoss = maxDailyLoss;
        a3.orphanBudgetTokens = orphanBudgetTokens;
        a3.liqMismatchBudgetTokens = liqMismatchBudgetTokens;
        a3.replayRecoveryQuietIntervals = replayRecoveryQuietIntervals;
        a3.replayRecoveryStableOkIntervals = replayRecoveryStableOkIntervals;
        a3.replayRecoveryFailureConfirmIntervals = replayRecoveryFailureConfirmIntervals;
        a3.replayRecoveryMaxUnstableIntervals = replayRecoveryMaxUnstableIntervals;
        a3.replayRecoveryRebuildBudget = replayRecoveryRebuildBudget;
        a3.replayHardFaultRebuildBudget = replayHardFaultRebuildBudget;
        a3.allowOrphanReplaceUpsert = allowOrphanReplaceUpsert;
        a3.liqMismatchToleranceLots = liqMismatchToleranceLots;
        a3.debugDecisionSamples = debugDecisionSamples;
        a3.debugDecisionSampleRate = debugDecisionSampleRate;
        a3.debugForceEntry = debugForceEntry;
        a3.forceReplayMode = forceReplayMode;
        a3.enableMlInReplay = enableMlInReplay;
        a3.replayValidationMode = replayValidationMode != null ? replayValidationMode : ReplayValidationMode.FULL_FIDELITY;
        a3.realTrading = realTrading;
        a3.isReplay = isReplay;
        return new EngineConfig(ringCapacityBytes,
                bookWindowTicks,
                dirThreshold,
                fillThreshold,
                cooldownNs,
                maxInventory,
                maxConsecStops,
                maxTradesPerWindow,
                rejectionRateLimit,
                maxRejections,
                tradeWindowNs,
                sessionGating,
                blockLunch,
                sessionStartNs,
                sessionEndNs,
                lunchStartNs,
                lunchEndNs,
                captureEnabled,
                capturePath,
                captureBufferBytes,
                captureQueueDepth,
                captureAsync,
                idleStrategy,
                idleParkNs,
                allowReplayTimestampRewind,
                orderQty,
                targetTicks,
                stopTicks,
                keyLevelToleranceTicks,
                sweepMinVolume,
                sweepWindowNs,
                sweepMinLevels,
                sweepMaxVolume,
                sweepIcebergMaxDistTicks,
                sweepGapNs,
                distributionWindowNs,
                absorptionTriggerVolume,
                reloadClusterWindowNs,
                zAbsMin,
                absMinPersistNs,
                absDecayHalfLifeNs,
                zSweepMin,
                modelWarmupSamples,
                a3);
    }

    /**
     * Returns a copy of this config with enableMlInReplay set to the specified value.
     * When true, ML models are trained and used for gating during replay (no bypass).
     */
    public EngineConfig withEnableMlInReplay(boolean enableMlInReplay) {
        A3Params a3 = new A3Params();
        a3.activeWindowTicks = activeWindowTicks;
        a3.absDecayHalfLifeMs = absDecayHalfLifeMs;
        a3.zAbsMin = zAbsMin;
        a3.absMinPersistMs = absMinPersistMs;
        a3.absClearAfterLowCount = absClearAfterLowCount;
        a3.absDecayHoldMs = absDecayHoldMs;
        a3.absorptionMode = absorptionMode;
        a3.absDepthTradeWindowMs = absDepthTradeWindowMs;
        a3.icebergReloadMode = icebergReloadMode;
        a3.icebergCancelAddHeuristic = false;
        a3.icebergCancelAddRecoveryMs = icebergCancelAddRecoveryMs;
        a3.sweepMaxGapMs = sweepMaxGapMs;
        a3.minLevelsCleared = minLevelsCleared;
        a3.zSweepMin = zSweepMin;
        a3.distWindowMs = distWindowMs;
        a3.distRefillHigh = distRefillHigh;
        a3.distRefillLow = distRefillLow;
        a3.distConfMin = distConfMin;
        a3.impactProximityTicks = impactProximityTicks;
        a3.markoutHorizonMs = markoutHorizonMs;
        a3.dirLabelTicks = dirLabelTicks;
        a3.fillWindowMs = fillWindowMs;
        a3.toxMaeTicks = toxMaeTicks;
        a3.toxWindowMs = toxWindowMs;
        a3.gammaDir = gammaDir;
        a3.gammaFill = gammaFill;
        a3.modelWarmupSamples = modelWarmupSamples;
        a3.markoutGuardrailWindow = markoutGuardrailWindow;
        a3.defaultQty = defaultQty;
        a3.entryTtlMsPassive = entryTtlMsPassive;
        a3.entryTtlMsMarketable = entryTtlMsMarketable;
        a3.maxEntrySlippageTicks = maxEntrySlippageTicks;
        a3.stopTicksFade = stopTicksFade;
        a3.targetTicksFade = targetTicksFade;
        a3.stopTicksVacuum = stopTicksVacuum;
        a3.targetTicksVacuum = targetTicksVacuum;
        a3.maxHoldMs = maxHoldMs;
        a3.cooldownMs = cooldownMs;
        a3.maxPosition = maxPosition;
        a3.maxConsecutiveLosses = maxConsecutiveLosses;
        a3.maxTradesPer5Min = maxTradesPer5Min;
        a3.maxRejectsPerMin = maxRejectsPerMin;
        a3.maxDailyLoss = maxDailyLoss;
        a3.orphanBudgetTokens = orphanBudgetTokens;
        a3.liqMismatchBudgetTokens = liqMismatchBudgetTokens;
        a3.replayRecoveryQuietIntervals = replayRecoveryQuietIntervals;
        a3.replayRecoveryStableOkIntervals = replayRecoveryStableOkIntervals;
        a3.replayRecoveryFailureConfirmIntervals = replayRecoveryFailureConfirmIntervals;
        a3.replayRecoveryMaxUnstableIntervals = replayRecoveryMaxUnstableIntervals;
        a3.replayRecoveryRebuildBudget = replayRecoveryRebuildBudget;
        a3.replayHardFaultRebuildBudget = replayHardFaultRebuildBudget;
        a3.allowOrphanReplaceUpsert = allowOrphanReplaceUpsert;
        a3.liqMismatchToleranceLots = liqMismatchToleranceLots;
        a3.debugDecisionSamples = debugDecisionSamples;
        a3.debugDecisionSampleRate = debugDecisionSampleRate;
        a3.debugForceEntry = debugForceEntry;
        a3.forceReplayMode = forceReplayMode;
        a3.enableMlInReplay = enableMlInReplay;
        a3.replayValidationMode = replayValidationMode != null ? replayValidationMode : ReplayValidationMode.FULL_FIDELITY;
        a3.realTrading = realTrading;
        a3.isReplay = isReplay;
        return new EngineConfig(ringCapacityBytes,
                bookWindowTicks,
                dirThreshold,
                fillThreshold,
                cooldownNs,
                maxInventory,
                maxConsecStops,
                maxTradesPerWindow,
                rejectionRateLimit,
                maxRejections,
                tradeWindowNs,
                sessionGating,
                blockLunch,
                sessionStartNs,
                sessionEndNs,
                lunchStartNs,
                lunchEndNs,
                captureEnabled,
                capturePath,
                captureBufferBytes,
                captureQueueDepth,
                captureAsync,
                idleStrategy,
                idleParkNs,
                allowReplayTimestampRewind,
                orderQty,
                targetTicks,
                stopTicks,
                keyLevelToleranceTicks,
                sweepMinVolume,
                sweepWindowNs,
                sweepMinLevels,
                sweepMaxVolume,
                sweepIcebergMaxDistTicks,
                sweepGapNs,
                distributionWindowNs,
                absorptionTriggerVolume,
                reloadClusterWindowNs,
                zAbsMin,
                absMinPersistNs,
                absDecayHalfLifeNs,
                zSweepMin,
                modelWarmupSamples,
                a3);
    }

    /**
     * Copy with grid-search overrides (detectors + ML gates). For use by ParameterGridSearch.
     */
    public EngineConfig withGridSearchParams(long absDecayHalfLifeMs, double zAbsMin, double zSweepMin,
                                              double gammaDir, double gammaFill) {
        A3Params a3 = new A3Params();
        a3.activeWindowTicks = activeWindowTicks;
        a3.absDecayHalfLifeMs = absDecayHalfLifeMs > 0 ? absDecayHalfLifeMs : this.absDecayHalfLifeMs;
        a3.zAbsMin = zAbsMin >= 0.0 ? zAbsMin : this.zAbsMin;
        a3.absMinPersistMs = absMinPersistMs;
        a3.absDecayHoldMs = absDecayHoldMs;
        a3.absorptionMode = absorptionMode;
        a3.absDepthTradeWindowMs = absDepthTradeWindowMs;
        a3.icebergReloadMode = icebergReloadMode;
        a3.icebergCancelAddHeuristic = false;
        a3.icebergCancelAddRecoveryMs = icebergCancelAddRecoveryMs;
        a3.sweepMaxGapMs = sweepMaxGapMs;
        a3.minLevelsCleared = minLevelsCleared;
        a3.zSweepMin = zSweepMin >= 0.0 ? zSweepMin : this.zSweepMin;
        a3.distWindowMs = distWindowMs;
        a3.distRefillHigh = distRefillHigh;
        a3.distRefillLow = distRefillLow;
        a3.distConfMin = distConfMin;
        a3.impactProximityTicks = impactProximityTicks;
        a3.markoutHorizonMs = markoutHorizonMs;
        a3.dirLabelTicks = dirLabelTicks;
        a3.fillWindowMs = fillWindowMs;
        a3.toxMaeTicks = toxMaeTicks;
        a3.toxWindowMs = toxWindowMs;
        a3.gammaDir = gammaDir > 0.0 ? gammaDir : this.gammaDir;
        a3.gammaFill = gammaFill > 0.0 ? gammaFill : this.gammaFill;
        a3.modelWarmupSamples = modelWarmupSamples;
        a3.markoutGuardrailWindow = markoutGuardrailWindow;
        a3.defaultQty = defaultQty;
        a3.entryTtlMsPassive = entryTtlMsPassive;
        a3.entryTtlMsMarketable = entryTtlMsMarketable;
        a3.maxEntrySlippageTicks = maxEntrySlippageTicks;
        a3.stopTicksFade = stopTicksFade;
        a3.targetTicksFade = targetTicksFade;
        a3.stopTicksVacuum = stopTicksVacuum;
        a3.targetTicksVacuum = targetTicksVacuum;
        a3.maxHoldMs = maxHoldMs;
        a3.cooldownMs = cooldownMs;
        a3.maxPosition = maxPosition;
        a3.maxConsecutiveLosses = maxConsecutiveLosses;
        a3.maxTradesPer5Min = maxTradesPer5Min;
        a3.maxRejectsPerMin = maxRejectsPerMin;
        a3.maxDailyLoss = maxDailyLoss;
        a3.orphanBudgetTokens = orphanBudgetTokens;
        a3.liqMismatchBudgetTokens = liqMismatchBudgetTokens;
        a3.replayRecoveryQuietIntervals = replayRecoveryQuietIntervals;
        a3.replayRecoveryStableOkIntervals = replayRecoveryStableOkIntervals;
        a3.replayRecoveryFailureConfirmIntervals = replayRecoveryFailureConfirmIntervals;
        a3.replayRecoveryMaxUnstableIntervals = replayRecoveryMaxUnstableIntervals;
        a3.replayRecoveryRebuildBudget = replayRecoveryRebuildBudget;
        a3.replayHardFaultRebuildBudget = replayHardFaultRebuildBudget;
        a3.allowOrphanReplaceUpsert = allowOrphanReplaceUpsert;
        a3.liqMismatchToleranceLots = liqMismatchToleranceLots;
        a3.debugDecisionSamples = debugDecisionSamples;
        a3.debugDecisionSampleRate = debugDecisionSampleRate;
        a3.debugForceEntry = debugForceEntry;
        a3.forceReplayMode = forceReplayMode;
        a3.enableMlInReplay = enableMlInReplay;
        a3.replayValidationMode = replayValidationMode != null ? replayValidationMode : ReplayValidationMode.FULL_FIDELITY;
        a3.realTrading = realTrading;
        a3.isReplay = isReplay;
        long halfLifeNs = a3.absDecayHalfLifeMs > 0 ? a3.absDecayHalfLifeMs * 1_000_000L : absDecayHalfLifeNs;
        return new EngineConfig(ringCapacityBytes,
                bookWindowTicks,
                dirThreshold,
                fillThreshold,
                cooldownNs,
                maxInventory,
                maxConsecStops,
                maxTradesPerWindow,
                rejectionRateLimit,
                maxRejections,
                tradeWindowNs,
                sessionGating,
                blockLunch,
                sessionStartNs,
                sessionEndNs,
                lunchStartNs,
                lunchEndNs,
                captureEnabled,
                capturePath,
                captureBufferBytes,
                captureQueueDepth,
                captureAsync,
                idleStrategy,
                idleParkNs,
                allowReplayTimestampRewind,
                orderQty,
                targetTicks,
                stopTicks,
                keyLevelToleranceTicks,
                sweepMinVolume,
                sweepWindowNs,
                sweepMinLevels,
                sweepMaxVolume,
                sweepIcebergMaxDistTicks,
                sweepGapNs,
                distributionWindowNs,
                absorptionTriggerVolume,
                reloadClusterWindowNs,
                a3.zAbsMin,
                absMinPersistNs,
                halfLifeNs,
                a3.zSweepMin,
                modelWarmupSamples,
                a3);
    }

    /**
     * Export current config to an A3Params struct for mutation.
     */
    public A3Params toA3Params() {
        A3Params a3 = new A3Params();
        a3.activeWindowTicks = activeWindowTicks;
        a3.absDecayHalfLifeMs = absDecayHalfLifeMs;
        a3.zAbsMin = zAbsMin;
        a3.absMinPersistMs = absMinPersistMs;
        a3.absDecayHoldMs = absDecayHoldMs;
        a3.absorptionMode = absorptionMode;
        a3.absDepthTradeWindowMs = absDepthTradeWindowMs;
        a3.icebergReloadMode = icebergReloadMode;
        a3.icebergCancelAddHeuristic = false;
        a3.icebergCancelAddRecoveryMs = icebergCancelAddRecoveryMs;
        a3.sweepMaxGapMs = sweepMaxGapMs;
        a3.minLevelsCleared = minLevelsCleared;
        a3.zSweepMin = zSweepMin;
        a3.distWindowMs = distWindowMs;
        a3.distRefillHigh = distRefillHigh;
        a3.distRefillLow = distRefillLow;
        a3.distConfMin = distConfMin;
        a3.impactProximityTicks = impactProximityTicks;
        a3.markoutHorizonMs = markoutHorizonMs;
        a3.dirLabelTicks = dirLabelTicks;
        a3.fillWindowMs = fillWindowMs;
        a3.toxMaeTicks = toxMaeTicks;
        a3.toxWindowMs = toxWindowMs;
        a3.gammaDir = gammaDir;
        a3.gammaFill = gammaFill;
        a3.modelWarmupSamples = modelWarmupSamples;
        a3.markoutGuardrailWindow = markoutGuardrailWindow;
        a3.defaultQty = defaultQty;
        a3.entryTtlMsPassive = entryTtlMsPassive;
        a3.entryTtlMsMarketable = entryTtlMsMarketable;
        a3.maxEntrySlippageTicks = maxEntrySlippageTicks;
        a3.stopTicksFade = stopTicksFade;
        a3.targetTicksFade = targetTicksFade;
        a3.stopTicksVacuum = stopTicksVacuum;
        a3.targetTicksVacuum = targetTicksVacuum;
        a3.maxHoldMs = maxHoldMs;
        a3.cooldownMs = cooldownMs;
        a3.maxPosition = maxPosition;
        a3.maxConsecutiveLosses = maxConsecutiveLosses;
        a3.maxTradesPer5Min = maxTradesPer5Min;
        a3.maxRejectsPerMin = maxRejectsPerMin;
        a3.maxDailyLoss = maxDailyLoss;
        a3.orphanBudgetTokens = orphanBudgetTokens;
        a3.liqMismatchBudgetTokens = liqMismatchBudgetTokens;
        a3.replayRecoveryQuietIntervals = replayRecoveryQuietIntervals;
        a3.replayRecoveryStableOkIntervals = replayRecoveryStableOkIntervals;
        a3.replayRecoveryFailureConfirmIntervals = replayRecoveryFailureConfirmIntervals;
        a3.replayRecoveryMaxUnstableIntervals = replayRecoveryMaxUnstableIntervals;
        a3.replayRecoveryRebuildBudget = replayRecoveryRebuildBudget;
        a3.replayHardFaultRebuildBudget = replayHardFaultRebuildBudget;
        a3.allowOrphanReplaceUpsert = allowOrphanReplaceUpsert;
        a3.liqMismatchToleranceLots = liqMismatchToleranceLots;
        a3.debugDecisionSamples = debugDecisionSamples;
        a3.debugDecisionSampleRate = debugDecisionSampleRate;
        a3.debugForceEntry = debugForceEntry;
        a3.forceReplayMode = forceReplayMode;
        a3.enableMlInReplay = enableMlInReplay;
        a3.replayValidationMode = replayValidationMode != null ? replayValidationMode : ReplayValidationMode.FULL_FIDELITY;
        a3.realTrading = realTrading;
        a3.isReplay = isReplay;
        return a3;
    }

    /**
     * Rebuild config from mutated A3Params. Used for smoke tests and parameter sweeps.
     */
    public EngineConfig rebuildWith(A3Params a3) {
        long halfLifeNs = a3.absDecayHalfLifeMs > 0 ? a3.absDecayHalfLifeMs * 1_000_000L : absDecayHalfLifeNs;
        long persistNs = a3.absMinPersistMs > 0 ? a3.absMinPersistMs * 1_000_000L : absMinPersistNs;
        long sweepGap = a3.sweepMaxGapMs > 0 ? a3.sweepMaxGapMs * 1_000_000L : sweepGapNs;
        long distWinNs = a3.distWindowMs > 0 ? a3.distWindowMs * 1_000_000L : distributionWindowNs;
        return new EngineConfig(ringCapacityBytes,
                bookWindowTicks,
                a3.gammaDir,
                a3.gammaFill,
                a3.cooldownMs > 0 ? a3.cooldownMs * 1_000_000L : cooldownNs,
                a3.maxPosition,
                a3.maxConsecutiveLosses,
                a3.maxTradesPer5Min,
                rejectionRateLimit,
                a3.maxRejectsPerMin,
                tradeWindowNs,
                sessionGating,
                blockLunch,
                sessionStartNs,
                sessionEndNs,
                lunchStartNs,
                lunchEndNs,
                captureEnabled,
                capturePath,
                captureBufferBytes,
                captureQueueDepth,
                captureAsync,
                idleStrategy,
                idleParkNs,
                allowReplayTimestampRewind,
                a3.defaultQty,
                targetTicks,
                stopTicks,
                keyLevelToleranceTicks,
                sweepMinVolume,
                sweepWindowNs,
                a3.minLevelsCleared,
                sweepMaxVolume,
                sweepIcebergMaxDistTicks,
                sweepGap,
                distWinNs,
                absorptionTriggerVolume,
                reloadClusterWindowNs,
                a3.zAbsMin,
                persistNs,
                halfLifeNs,
                a3.zSweepMin,
                a3.modelWarmupSamples,
                a3);
    }
}
