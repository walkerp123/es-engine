package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.ExecutionEngine.ExecutionUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.Gateway;
import com.asd.v12_2.core.exec.ExecutionEngine.IOrderUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.IExecutionUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.IStatusUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.OrderStatusCode;
import com.asd.v12_2.core.exec.ExecutionEngine.OrderUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.StatusUpdate;
import com.asd.v12_2.core.exec.GlobalTradingLock;
import com.asd.v12_2.core.exec.LiveExecutionAdapter;
import com.asd.v12_2.core.exec.PaperExecutionAdapter;
import com.asd.v12_2.core.exec.PaperTelemetrySink;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.events.ExecutionEvent;
import com.asd.v12_2.core.events.InternalEventJournal;
import com.asd.v12_2.core.events.RiskEvent;
import com.asd.v12_2.core.events.SelectionDecisionEvent;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.lifecycle.EngineLifecycleFsm;
import com.asd.v12_2.core.lifecycle.PositionExecutionFsm;
import com.asd.v12_2.core.ml.VotTracker;
import com.asd.v12_2.core.ml.SelectionLayer;
import com.asd.v12_2.core.stats.FeatureSet;
import com.asd.v12_2.core.signals.AsdSignalEngine;
import com.asd.v12_2.core.signals.SweepClusterer;
import com.asd.v12_2.core.telemetry.AsyncConsoleSink;
import com.asd.v12_2.core.time.TimeSource;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.LongSupplier;

/**
 * Strategy plane: wires detectors -> VOT/ML -> FSM -> execution.
 * Hot path is allocation-free; reusable members only.
 */
public final class StrategyContext implements ExecutionEngine.ExecutionListener, PaperTelemetrySink {

    /** Set true only for debugging; JIT eliminates all DEBUG-gated logging when false. */
    private static final boolean DEBUG = false;

    public enum SignalTimebase {
        LOCAL,
        EXCHANGE
    }

    private static final double SWEEP_THRESHOLD = 0.0;
    private static final double DEFAULT_VOT_DIR_MARKOUT_THRESHOLD_TICKS = 0.5;
    private static final long DEFAULT_VOT_FILL_HORIZON_NS = 2_000_000_000L;
    private static final long DEFAULT_VOT_TOXICITY_HORIZON_NS = 500_000_000L;
    private static final int DEFAULT_VOT_TOXICITY_MAE_THRESHOLD_TICKS = 2;
    private static final int DEFAULT_ORDER_QTY = 1;
    private static final int DEFAULT_KEY_LEVEL_TOLERANCE_TICKS = 4;
    private static final int DEFAULT_TARGET_TICKS = 10;
    private static final int DEFAULT_STOP_TICKS = 6;
    private static final long SCORE_BELOW_REARM_SUPPRESSION_NS = 1_000_000_000L;
    private static final long SCORE_BELOW_REARM_SUPPRESSION_ESCALATED_NS = 3_000_000_000L;
    private static final long SCORE_BELOW_REARM_STREAK_WINDOW_NS = 5_000_000_000L;
    private static final int SCORE_BELOW_REARM_PRICE_TOLERANCE_TICKS = 6;
    private static final long WRONG_SIDE_REARM_SUPPRESSION_NS = 1_000_000_000L;
    private static final long WRONG_SIDE_REARM_SUPPRESSION_ESCALATED_NS = 3_000_000_000L;
    private static final long WRONG_SIDE_REARM_STREAK_WINDOW_NS = 5_000_000_000L;
    private static final int WRONG_SIDE_REARM_PRICE_TOLERANCE_TICKS = 6;
    private static final long STALE_REARM_SUPPRESSION_NS = 1_000_000_000L;
    private static final long STALE_REARM_SUPPRESSION_ESCALATED_NS = 3_000_000_000L;
    private static final long STALE_REARM_STREAK_WINDOW_NS = 5_000_000_000L;
    private static final int STALE_REARM_PRICE_TOLERANCE_TICKS = 6;
    private static final long PARKED_SWEEP_ZONE_NS = 5_000_000_000L;
    private static final long PARKED_SWEEP_ZONE_ESCALATED_NS = 9_000_000_000L;
    private static final long PARKED_SWEEP_ZONE_STRONG_NS = 7_000_000_000L;
    private static final long PARKED_SWEEP_ZONE_STRONG_ESCALATED_NS = 12_000_000_000L;
    private static final long PARKED_SWEEP_ZONE_REFRESH_NS = 2_000_000_000L;
    private static final long PARKED_SWEEP_ZONE_STRONG_REFRESH_NS = 4_000_000_000L;
    private static final long PARKED_SWEEP_ZONE_MAX_NS = 18_000_000_000L;
    private static final long PARKED_SWEEP_ZONE_STREAK_WINDOW_NS = 5_000_000_000L;
    private static final int PARKED_SWEEP_ZONE_PRICE_TOLERANCE_TICKS = 6;
    private static final int PARKED_SWEEP_ZONE_MAJOR_SHIFT_TICKS =
            PARKED_SWEEP_ZONE_PRICE_TOLERANCE_TICKS + 2;
    private static final int REPLAY_SPARSE_DISTRIBUTION_MAX_BOOK_ORDERS = 4;
    private static final int REPLAY_SPARSE_DISTRIBUTION_WIDE_SPREAD_TICKS = 8;
    private static final long REPLAY_PAPER_MARKETABLE_ENTRY_GRACE_MIN_NS = 100_000_000L;
    private static final long REPLAY_PAPER_MARKETABLE_ENTRY_GRACE_MAX_NS = 200_000_000L;
    private static final int REPLAY_PAPER_MARKETABLE_ENTRY_TOUCH_SLACK_TICKS = 1;
    private static final long REPLAY_PAPER_PASSIVE_ENTRY_GRACE_MIN_NS = 75_000_000L;
    private static final long REPLAY_PAPER_PASSIVE_ENTRY_GRACE_MAX_NS = 150_000_000L;
    private static final int REPLAY_PAPER_PASSIVE_ENTRY_TOUCH_SLACK_TICKS = 0;
    private static final long REPLAY_SWEEP_WINDOW_GRACE_MIN_NS = 1_000_000L;
    private static final long REPLAY_SWEEP_WINDOW_GRACE_MAX_NS = 4_000_000L;
    private static final long REPLAY_SWEEP_WINDOW_GRACE_PER_SPARSE_BRIDGE_NS = 250_000L;
    private static final long REPLAY_SWEEP_WINDOW_GRACE_PER_ADJACENT_COMPOSE_NS = 750_000L;
    private static final long REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MIN_NS = 500_000L;
    private static final long REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MAX_NS = 20_000_000L;
    private static final long REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_PER_SPARSE_BRIDGE_NS = 600_000L;
    private static final long REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_PER_ADJACENT_COMPOSE_NS = 4_000_000L;
    private static final double REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MIN_Z = 1.20;
    private static final long REPLAY_SWEEP_WINDOW_ARTIFACT_SOFT_CONTINUATION_MAX_NS = 2_500_000L;
    private static final long REPLAY_SWEEP_WINDOW_ARTIFACT_SOFT_CONTINUATION_PER_SPARSE_BRIDGE_NS = 250_000L;
    private static final double REPLAY_SWEEP_WINDOW_ARTIFACT_SOFT_CONTINUATION_MIN_Z = 1.85;
    private static final double REPLAY_SOFT_ABSORPTION_MARGIN_Z = 0.35;
    private static final double REPLAY_SOFT_ABSORPTION_RATIO = 0.85;
    private static final double REPLAY_SOFT_ABSORPTION_STRONG_SWEEP_Z = 1.95;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_MARGIN_Z = 0.60;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_RATIO = 0.78;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_LOCAL_SUPPORT_MARGIN_Z = 0.40;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_LOCAL_SUPPORT_RATIO = 0.84;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_DIRECTION_EDGE_Z = 0.15;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_VACUUM_SUPPORT_MARGIN_Z = 2.25;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_VACUUM_SUPPORT_RATIO = 0.24;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_VACUUM_EXPECTED_MIN_Z = 0.30;
    private static final double REPLAY_SOFT_ABSORPTION_REPLAY_LATE_MARGIN_Z = 0.80;
    private static final double REPLAY_SOFT_ABSORPTION_REPLAY_LATE_RATIO = 0.70;
    private static final double REPLAY_SOFT_ABSORPTION_DOMINANT_NEAR_SWEEP_MARGIN_Z = 0.95;
    private static final double REPLAY_SOFT_ABSORPTION_DOMINANT_NEAR_SWEEP_RATIO = 0.66;
    private static final double REPLAY_SOFT_ABSORPTION_COMPOSED_MARGIN_Z = 1.15;
    private static final double REPLAY_SOFT_ABSORPTION_COMPOSED_RATIO = 0.58;
    private static final double REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_SWEEP_Z = 1.45;
    private static final double REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_SUPPORT_MARGIN_Z = 1.80;
    private static final double REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_SUPPORT_RATIO = 0.34;
    private static final double REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_EXPECTED_MIN_Z = 0.40;
    private static final double REPLAY_SOFT_ABSORPTION_DIRECTION_EPS = 0.05;
    private static final double REPLAY_SOFT_ABSORPTION_DIRECTIONAL_EDGE_Z = 0.05;
    private static final double REPLAY_SOFT_ABSORPTION_DIRECTIONAL_TIE_MARGIN_Z = 0.20;
    private static final double REPLAY_SOFT_ABSORPTION_DOMINANT_TIE_RATIO = 0.90;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_SWEEP_Z = 2.05;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_DOMINANT_SUPPORT_MARGIN_Z = 1.30;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_DOMINANT_SUPPORT_RATIO = 0.52;
    private static final double REPLAY_SOFT_ABSORPTION_ARTIFACT_DOMINANT_EXPECTED_MIN_Z = 0.60;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_SWEEP_Z = 1.35;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_MARGIN_Z = 1.95;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_RATIO = 0.30;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_LOCAL_SUPPORT_MARGIN_Z = 2.15;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_LOCAL_SUPPORT_RATIO = 0.28;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_TIE_MARGIN_Z = 0.34;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_TIE_SUPPORT_MARGIN_Z = 2.15;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_TIE_SUPPORT_RATIO = 0.28;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_TIE_EXPECTED_MARGIN_Z = 1.55;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_TIE_EXPECTED_RATIO = 0.38;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_EXPECTED_MARGIN_Z = 1.60;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_EXPECTED_RATIO = 0.36;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_SUPPORT_MARGIN_Z = 1.95;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_SUPPORT_RATIO = 0.34;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_OPPOSITE_TOLERANCE_Z = 0.10;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_OPPOSITE_TOLERANCE_Z = 0.22;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_DOMINANT_SUPPORT_MARGIN_Z = 1.70;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_DOMINANT_SUPPORT_RATIO = 0.36;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_SWEEP_Z = 1.15;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_MARGIN_Z = 2.05;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_RATIO = 0.22;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_EXPECTED_MIN_Z = 0.45;
    private static final double REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_DOMINANT_WEIGHT = 0.80;
    private static final double REPLAY_FULL_FIDELITY_DENSE_DIRECTIONAL_EXPECTED_MARGIN_Z = 1.30;
    private static final double REPLAY_FULL_FIDELITY_DENSE_DIRECTIONAL_EXPECTED_RATIO = 0.46;
    private static final double REPLAY_FULL_FIDELITY_DENSE_DIRECTIONAL_SUPPORT_MARGIN_Z = 1.20;
    private static final double REPLAY_FULL_FIDELITY_DENSE_DIRECTIONAL_SUPPORT_RATIO = 0.48;
    private static final double REPLAY_FULL_FIDELITY_DENSE_COMPOSITE_SWEEP_Z = 1.35;
    private static final double REPLAY_FULL_FIDELITY_DENSE_COMPOSITE_MARGIN_Z = 1.35;
    private static final double REPLAY_FULL_FIDELITY_DENSE_COMPOSITE_RATIO = 0.46;
    private static final double REPLAY_FULL_FIDELITY_DENSE_COMPOSITE_EXPECTED_MIN_Z = 0.85;
    private static final double REPLAY_FULL_FIDELITY_ARTIFACT_VACUUM_SUPPORT_MARGIN_Z = 1.55;
    private static final double REPLAY_FULL_FIDELITY_ARTIFACT_VACUUM_SUPPORT_RATIO = 0.40;
    private static final double REPLAY_FULL_FIDELITY_ARTIFACT_VACUUM_EXPECTED_MIN_Z = 0.55;
    private static final double REPLAY_FULL_FIDELITY_ARTIFACT_DOMINANT_SUPPORT_MARGIN_Z = 0.90;
    private static final double REPLAY_FULL_FIDELITY_ARTIFACT_DOMINANT_SUPPORT_RATIO = 0.60;
    private static final double REPLAY_FULL_FIDELITY_ARTIFACT_DOMINANT_EXPECTED_MIN_Z = 0.85;
    private static final double REPLAY_SOFT_ABSORPTION_LONG_VACUUM_SWEEP_Z = 1.10;
    private static final double REPLAY_SOFT_ABSORPTION_LONG_VACUUM_SUPPORT_MARGIN_Z = 2.30;
    private static final double REPLAY_SOFT_ABSORPTION_LONG_VACUUM_SUPPORT_RATIO = 0.18;
    private static final double REPLAY_SOFT_ABSORPTION_LONG_VACUUM_EXPECTED_MIN_Z = 0.35;
    private static final double REPLAY_SOFT_ABSORPTION_LONG_VACUUM_CONTINUATION_SCORE = 0.34;
    private static final double REPLAY_SOFT_ABSORPTION_LONG_VACUUM_CONTINUATION_EDGE = 0.08;
    private static final double REPLAY_SOFT_ABSORPTION_LONG_VACUUM_REFERENCE_DELTA_TICKS = 0.45;
    private static final int REPLAY_SOFT_ABSORPTION_DOMINANT_NEAR_SWEEP_EXTRA_TICKS = 2;

    private final StrategyFsm fsm;
    private final ExecutionEngine exec;
    private final ExecutionAdapter adapter;
    private final RiskManager risk;
    private final String alias;
    
    private DataIntegrityFsm integrity;
    /** Previous integrity state for transition telemetry (§4.3: emit all state transitions with timestamps and reasons). */
    private DataIntegrityFsm.State lastIntegrityState;
    private TimeSource timeSource;
    private final Runnable reloadRequester;
    private final DecisionTelemetry decisionTelemetry = new DecisionTelemetry();
    private final InternalEventJournal internalEventJournal = new InternalEventJournal();
    private final EngineLifecycleFsm engineLifecycle = new EngineLifecycleFsm();
    private final PositionExecutionFsm positionExecution = new PositionExecutionFsm();
    private SignalTimebase signalTimebase = SignalTimebase.LOCAL;
    private boolean allowReplayTimestampRewind;
    private long lastSignalTimeNs;
    private long lastSignalExchNs;
    private long lastExchLocalOffsetNs;
    /** Last signal time used for signals (same timebase as absorption tracking); used by getAbsorptionGateDebug(0) for consistent ref. */
    private long lastSignalNowNs;
    private long scoreBelowRearmSuppressionUntilNs;
    private boolean scoreBelowRearmSuppressionSweepIsBuy;
    private int scoreBelowRearmSuppressionEndPrice = Integer.MIN_VALUE;
    private long lastScoreBelowZoneAtNs;
    private boolean lastScoreBelowZoneSweepIsBuy;
    private int lastScoreBelowZonePrice = Integer.MIN_VALUE;
    private int scoreBelowRearmSuppressionStreak;
    private long wrongSideRearmSuppressionUntilNs;
    private boolean wrongSideRearmSuppressionSweepIsBuy;
    private int wrongSideRearmSuppressionEndPrice = Integer.MIN_VALUE;
    private long lastWrongSideZoneAtNs;
    private boolean lastWrongSideZoneSweepIsBuy;
    private int lastWrongSideZonePrice = Integer.MIN_VALUE;
    private int wrongSideRearmSuppressionStreak;
    private long staleRearmSuppressionUntilNs;
    private boolean staleRearmSuppressionSweepIsBuy;
    private int staleRearmSuppressionEndPrice = Integer.MIN_VALUE;
    private long lastStaleZoneAtNs;
    private boolean lastStaleZoneSweepIsBuy;
    private int lastStaleZonePrice = Integer.MIN_VALUE;
    private int staleRearmSuppressionStreak;
    private long parkedSweepZoneUntilNs;
    private boolean parkedSweepZoneSweepIsBuy;
    private int parkedSweepZonePrice = Integer.MIN_VALUE;
    private long lastParkedSweepZoneAtNs;
    private boolean lastParkedSweepZoneSweepIsBuy;
    private int lastParkedSweepZonePrice = Integer.MIN_VALUE;
    private int parkedSweepZoneStreak;

    // Detectors and feature builders
    private FeatureSet features;
    private final FeatureSet validationFeatures = new FeatureSet();
    private OrderBookMboWindow book;
    private AsdSignalEngine signals;
    private final VotTracker vot;
    private double lastRealizedPnl;

    private int orderQty = DEFAULT_ORDER_QTY;
    private double tickSize = 1.0;
    private double dirThreshold = EngineConfig.DEFAULT_DIR_THRESHOLD;
    private double fillThreshold = EngineConfig.DEFAULT_FILL_THRESHOLD;
    private int virtualOrderCount;
    private int keyLevelToleranceTicks = DEFAULT_KEY_LEVEL_TOLERANCE_TICKS;
    private int sweepIcebergMaxDistTicks;
    private int sweepMinVolume;
    private int sweepMinLevels;
    private int sweepMaxVolume;
    private long sweepWindowNs;
    private long sweepGapNs;
    private long distributionWindowNs;
    private double distRefillHigh;
    private double distRefillLow;
    private int absorptionTriggerVolume;
    private int activeWindowTicks;
    private int impactProximityTicks;
    private long entryTtlPassiveNs;
    private long entryTtlMarketableNs;
    private int maxEntrySlippageTicks;
    private double zAbsMin;
    /** When false, absorption gate is bypassed (sweepInto forced true) to prove pipeline. Default true. */
    private boolean absorptionGateEnabled = true;
    private long absMinPersistNs;
    private int absClearAfterLowCount;
    private long absDecayHalfLifeNs;
    private long absDecayHoldNs; // Zombie Mode: how long absorption stays promoted after z drops
    private EngineConfig.AbsorptionMode absorptionMode;
    private long absDepthTradeWindowNs;
    private EngineConfig.IcebergReloadMode icebergReloadMode;
    private long icebergCancelAddRecoveryNs;
    private double zSweepMin;
    private double distConfMin;
    private int modelWarmupSamples;
    private int targetTicks = DEFAULT_TARGET_TICKS;
    private int stopTicks = DEFAULT_STOP_TICKS;
    private int targetTicksFade;
    private int stopTicksFade;
    private int targetTicksVacuum;
    private int stopTicksVacuum;
    private int currentPosition;
    private int debugDecisionSamplesRemaining;
    private int debugDecisionSampleRate;
    private int debugDecisionSampleCounter;
    private int debugIcebergReloadSamples;
    private boolean bracketsPlaced;
    private int livePosition;
    private boolean selectionEnabled = true;
    private double roundTripPnl;
    private int lastTradePrice = Integer.MIN_VALUE;
    private int lastDepthPriceTick = Integer.MIN_VALUE;
    private int lastDepthSize = 0;
    private byte lastDepthSide = Layouts.SIDE_UNKNOWN;
    private long lastDepthExchTs = 0L;
    private long internalIntervalEventCount;
    private int lastPublishedBestBid = Integer.MIN_VALUE;
    private int lastPublishedBestAsk = Integer.MAX_VALUE;
    private static final int DEPTH_TRACK_SIZE = 1 << 10;
    private static final int DEPTH_TRACK_MASK = DEPTH_TRACK_SIZE - 1;
    private final int[] depthPrices = new int[DEPTH_TRACK_SIZE];
    private final int[] depthSizes = new int[DEPTH_TRACK_SIZE];
    private final byte[] depthSides = new byte[DEPTH_TRACK_SIZE];
    private final long[] depthExchTs = new long[DEPTH_TRACK_SIZE];
    private final byte[] depthState = new byte[DEPTH_TRACK_SIZE];
    private final Gates gates;
    private boolean reloadRequestedInFlight;
    private boolean reloadCircuitBreaker;
    private long reloadRequestedCount;
    private long reloadSuppressedCooldown;
    private long reloadSuppressedInFlight;
    private long reloadCircuitBreakerTripped;
    private long lastReloadRequestNs;
    private int reloadAttempts;
    private boolean reloadRecoveryCycleActive;
    private boolean enabled = true;
    private boolean disabledReasonLogged;
    private boolean smokeTestMode;
    private boolean debugForceEntry;
    private boolean forceReplayMode;
    /** §6.2: When true, DIRTY triggers flatten. When false (default), DIRTY only cancels entries and preserves exits. */
    private boolean flattenOnIntegrityDirty = false;
    private boolean enableMlInReplay;
    /** BL.3: Replay validation mode; SIGNAL_VALIDATION bypasses only SelectionLayer P_dir/P_fill in replay. */
    private EngineConfig.ReplayValidationMode replayValidationMode = EngineConfig.ReplayValidationMode.FULL_FIDELITY;
    private long entryStartNs;
    private long maxHoldNs;
    private boolean timeExitTriggered;
    private long lastTradeExchTs;
    private long lastExchangeWarnNs;
    private static final long RELOAD_COOLDOWN_NS = 10_000_000_000L;

    // Heartbeat logging (1 Hz per spec section 0 / A11)
    private static final long HEARTBEAT_INTERVAL_NS = 1_000_000_000L; // 1 second
    private long lastHeartbeatNs;
    private long intervalCount;
    private final AsyncConsoleSink asyncConsoleSink = new AsyncConsoleSink();
    private static final long EXCHANGE_TS_WARN_INTERVAL_NS = 60_000_000_000L;
    private static final int RELOAD_MAX_ATTEMPTS = 3;
    private static final long REPLAY_SPARSE_SWEEP_CONTINUATION_GAP_CAP_NS = 6_000_000L;
    private static final long REPLAY_ADJACENT_SWEEP_COMPOSITION_GAP_CAP_NS = 12_000_000L;

    /**
     * Startup warmup period: engine will not arm/fire during this window after creation.
     * This prevents re-firing on replayed historical data when the addon is reloaded in the same session.
     */
    private static final long STARTUP_WARMUP_NS = 2_000_000_000L; // 2 seconds
    private final long creationTimeNs;
    private boolean startupWarmupComplete = false;
    private boolean startupWarmupLoggedOnce = false;

    public StrategyContext(String alias, double tickSize, Gateway gateway,
                           LongSupplier clock, EngineConfig config, Runnable reloadRequester) {
        this(alias, tickSize, gateway, TimeSource.of(clock, clock), config, reloadRequester);
    }

    public StrategyContext(String alias, double tickSize, Gateway gateway,
                           TimeSource timeSource, EngineConfig config, Runnable reloadRequester) {
        this.alias = alias;
        this.timeSource = timeSource != null ? timeSource : TimeSource.of(System::nanoTime, System::nanoTime);
        this.reloadRequester = reloadRequester;
        this.creationTimeNs = this.timeSource.nowLocalNs();
        if (DEBUG) System.out.println("[StrategyContext] Created alias=" + alias + " warmupUntilNs=" + (creationTimeNs + STARTUP_WARMUP_NS));
        refreshEngineLifecycle(this.creationTimeNs);
        decisionTelemetry.recordPositionState(positionExecution.state());

        EngineConfig params = config != null ? config : EngineConfig.defaults();

        this.tickSize = tickSize > 0.0 ? tickSize : 1.0;
        this.orderQty = params.orderQty > 0 ? params.orderQty : Math.max(1, params.maxInventory);
        this.targetTicks = params.targetTicks > 0 ? params.targetTicks : DEFAULT_TARGET_TICKS;
        this.stopTicks = params.stopTicks > 0 ? params.stopTicks : DEFAULT_STOP_TICKS;
        this.targetTicksFade = params.targetTicksFade > 0 ? params.targetTicksFade : this.targetTicks;
        this.stopTicksFade = params.stopTicksFade > 0 ? params.stopTicksFade : this.stopTicks;
        this.targetTicksVacuum = params.targetTicksVacuum > 0 ? params.targetTicksVacuum : this.targetTicks;
        this.stopTicksVacuum = params.stopTicksVacuum > 0 ? params.stopTicksVacuum : this.stopTicks;
        this.keyLevelToleranceTicks = params.keyLevelToleranceTicks > 0 ? params.keyLevelToleranceTicks
                : DEFAULT_KEY_LEVEL_TOLERANCE_TICKS;
        this.sweepIcebergMaxDistTicks = Math.max(0, params.sweepIcebergMaxDistTicks);
        this.sweepMinVolume = 0;
        this.sweepMinLevels = Math.max(0, params.sweepMinLevels);
        this.sweepMaxVolume = 0;
        this.sweepWindowNs = params.sweepWindowNs;
        this.sweepGapNs = params.sweepGapNs;
        this.distributionWindowNs = params.distributionWindowNs;
        this.distRefillHigh = params.distRefillHigh;
        this.distRefillLow = params.distRefillLow;
        this.absorptionTriggerVolume = 0;
        this.activeWindowTicks = Math.max(0, params.activeWindowTicks);
        this.impactProximityTicks = Math.max(0, params.impactProximityTicks);
        this.entryTtlPassiveNs = params.entryTtlMsPassive > 0 ? params.entryTtlMsPassive * 1_000_000L : 0L;
        this.entryTtlMarketableNs = params.entryTtlMsMarketable > 0 ? params.entryTtlMsMarketable * 1_000_000L : 0L;
        this.maxEntrySlippageTicks = Math.max(0, params.maxEntrySlippageTicks);
        this.maxHoldNs = params.maxHoldMs > 0 ? params.maxHoldMs * 1_000_000L : 0L;
        this.zAbsMin = params.zAbsMin;
        this.absMinPersistNs = params.absMinPersistNs;
        this.absClearAfterLowCount = params.absClearAfterLowCount;
        this.absDecayHalfLifeNs = params.absDecayHalfLifeNs;
        this.absDecayHoldNs = params.absDecayHoldNs; // Zombie Mode
        this.absorptionMode = params.absorptionMode;
        this.absDepthTradeWindowNs = params.absDepthTradeWindowNs;
        this.icebergReloadMode = params.icebergReloadMode;
        this.icebergCancelAddRecoveryNs = params.icebergCancelAddRecoveryNs;
        this.zSweepMin = params.zSweepMin;
        this.distConfMin = params.distConfMin;
        this.modelWarmupSamples = params.modelWarmupSamples;
        this.debugDecisionSamplesRemaining = Math.max(0, params.debugDecisionSamples);
        this.debugDecisionSampleRate = Math.max(1, params.debugDecisionSampleRate);
        this.debugIcebergReloadSamples = Math.max(0, params.debugDecisionSamples);
        this.debugForceEntry = params.debugForceEntry;
        this.forceReplayMode = params.forceReplayMode;
        this.enableMlInReplay = params.enableMlInReplay;
        this.replayValidationMode = params.replayValidationMode != null ? params.replayValidationMode : EngineConfig.ReplayValidationMode.FULL_FIDELITY;
        this.dirThreshold = params.dirThreshold;
        this.fillThreshold = params.fillThreshold;
        long cooldownNs = params.cooldownNs;
        long cooldownAfterRejectNs = params.cooldownAfterRejectNs;
        this.gates = new Gates(params.sessionGating, params.blockLunch, params.sessionStartNs, params.sessionEndNs,
                params.lunchStartNs, params.lunchEndNs);
        double votDirMarkoutThresholdTicks = params.dirLabelTicks;
        long votFillHorizonNs = params.fillWindowMs * 1_000_000L;
        long votToxicityHorizonNs = params.toxWindowMs * 1_000_000L;
        int votToxicityMaeThresholdTicks = params.toxMaeTicks;
        int riskMaxTradesPerWindow = params.maxTradesPerWindow;
        long riskTradeWindowNs = params.tradeWindowNs;
        int riskMaxRejectsPerWindow = params.maxRejectsPerMin > 0 ? params.maxRejectsPerMin : params.maxRejections;
        this.exec = new ExecutionEngine(gateway, () -> this.timeSource.nowLocalNs());
        long rejectWindowNs = 60_000_000_000L;
        this.risk = new RiskManager(params.maxInventory, params.maxConsecStops, riskMaxTradesPerWindow,
                riskMaxRejectsPerWindow, riskTradeWindowNs, rejectWindowNs);
        this.risk.setClock(() -> this.timeSource.nowLocalNs());
        this.risk.setMaxDailyLoss(params.maxDailyLoss);
        GlobalTradingLock.setClock(() -> this.timeSource.nowLocalNs());
        boolean usePaper = !params.realTrading || forceReplayMode || params.isReplay;
        this.adapter = usePaper
                ? new PaperExecutionAdapter(() -> timeSource.nowLocalNs(), this)
                : new LiveExecutionAdapter(exec);
        this.adapter.setInstrument(alias, this.tickSize);
        if (usePaper && this.adapter.getExecMode() == ExecutionAdapter.ExecMode.PAPER) {
            ((PaperExecutionAdapter) this.adapter).configureReplaySoftMarketableEntries(forceReplayMode,
                    entryTtlMarketableNs, replayPaperMarketableEntryGraceNs(),
                    REPLAY_PAPER_MARKETABLE_ENTRY_TOUCH_SLACK_TICKS);
            ((PaperExecutionAdapter) this.adapter).configureReplaySoftPassiveEntries(forceReplayMode,
                    entryTtlPassiveNs, replayPaperPassiveEntryGraceNs(),
                    REPLAY_PAPER_PASSIVE_ENTRY_TOUCH_SLACK_TICKS);
        }
        this.adapter.setListener(this);
        this.adapter.setRiskManager(this.risk);
        decisionTelemetry.setExecMode(this.adapter.getExecMode().name());
        this.fsm = new StrategyFsm(dirThreshold, fillThreshold, adapter, risk, cooldownNs, cooldownAfterRejectNs);
        this.fsm.setDecisionTelemetry(decisionTelemetry);
        this.fsm.setInternalEventSink(internalEventJournal);
        this.fsm.setPositionExecutionListener(new StrategyFsm.PositionExecutionListener() {
            @Override
            public void onEntryTimeoutNoFill(long nowNs) {
                transitionPositionExecution(fsm -> fsm.onEntryCancelled(PositionExecutionFsm.Reason.ENTRY_CANCELLED, nowNs));
            }

            @Override
            public void onFlattenRequested(String reason, long nowNs) {
                transitionPositionExecution(fsm -> fsm.onFlattening(nowNs));
            }
        });
        this.fsm.setSelectionEnabled(selectionEnabled);
        this.fsm.setModelWarmupSamples(modelWarmupSamples);
        this.fsm.setWarmupGate(zSweepMin);
        this.fsm.setDistConfidenceMin(distConfMin);
        this.fsm.setDebugForceEntry(debugForceEntry);
        this.fsm.setForceReplayMode(forceReplayMode);
        this.fsm.setEnableMlInReplay(enableMlInReplay);
        this.fsm.setReplayValidationMode(replayValidationMode);
        // CRITICAL: Wire up live position provider to prevent entries while exchange position exists.
        // This prevents double-entries when FSM is reset during integrity halt but position is still open.
        this.fsm.setLivePositionProvider(() -> this.livePosition);
        this.vot = new VotTracker(FeatureSet.DIM, 0.1, 0.1, 0.1, dirThreshold, fillThreshold,
                this.tickSize > 0.0 ? 0.0 : 0.0, null, votDirMarkoutThresholdTicks, votFillHorizonNs,
                votToxicityHorizonNs, votToxicityMaeThresholdTicks);
        this.vot.setMarkoutGuardrailWindow(params.markoutGuardrailWindow);
        SelectionLayer selectionLayer = new SelectionLayer(this.vot,
                new SelectionLayer.Config(params.gammaDir, params.gammaFill, params.modelWarmupSamples, true));
        this.fsm.setSelectionLayer(selectionLayer);
        // Restore VOT model state from static cache if available (preserves warmup samples across reloads)
        boolean restored = VotTracker.restoreFromCache(alias, this.vot);
        if (DEBUG) {
            System.err.println("[ASD][VOT] Cache check for alias=" + alias + " restored=" + restored + " samples=" + this.vot.sampleCount() + " cacheSize=" + VotTracker.cacheSize());
            if (restored) System.err.println("[ASD][VOT] Restored model state from cache for " + alias + " (samples=" + this.vot.sampleCount() + ")");
        }
    }

    /** Save VOT model state to cache before shutdown/reload. */
    public void saveVotState() {
        if (vot != null && alias != null) {
            VotTracker.saveToCache(alias, vot);
            if (DEBUG) System.err.println("[ASD][VOT] Saved model state to cache for " + alias + " (samples=" + vot.sampleCount() + ")");
        }
    }

    public void bind(OrderBookMboWindow book, DataIntegrityFsm integrity) {
        this.book = book;
        this.integrity = integrity;
        if (this.integrity != null) {
            this.integrity.setClock(() -> this.timeSource.nowLocalNs());
        }
        this.lastIntegrityState = integrity != null ? integrity.state() : null;
        transitionEngineLifecycle(lifecycle -> lifecycle.onBound(resolveLifecycleNow(0L)));
        this.signals = new AsdSignalEngine(book);
        this.signals.setDecisionTelemetry(decisionTelemetry);
        this.signals.setInternalEventSink(internalEventJournal);
        this.signals.setIcebergReloadLogger(StrategyContext::logReload);
        this.signals.setIcebergReloadDebugSamples(debugIcebergReloadSamples);
        this.signals.setSweepGapNs(sweepGapNs);
        this.signals.configureReplaySparseSweepContinuation(forceReplayMode, replaySparseSweepContinuationGapNs());
        this.signals.configureReplayAdjacentSweepComposition(forceReplayMode,
                replayAdjacentSweepCompositionGapNs(), sweepMinLevels, zSweepMin);
        this.signals.configureReplaySparseDistributionReference(forceReplayMode,
                REPLAY_SPARSE_DISTRIBUTION_MAX_BOOK_ORDERS, REPLAY_SPARSE_DISTRIBUTION_WIDE_SPREAD_TICKS);
        this.signals.setDistributionWindowNs(distributionWindowNs);
        this.signals.setDistributionThresholds(distRefillHigh, distRefillLow, distConfMin);
        this.signals.setActiveWindowTicks(activeWindowTicks);
        this.signals.setAbsorptionThresholds(zAbsMin, absMinPersistNs, absDecayHalfLifeNs);
        this.signals.setAbsorptionClearAfterLowCount(absClearAfterLowCount);
        this.signals.setAbsorptionDecayHoldNs(absDecayHoldNs); // Zombie Mode
        this.signals.setAbsorptionMode(absorptionMode, absDepthTradeWindowNs);
        this.signals.setIcebergReloadMode(icebergReloadMode, icebergCancelAddRecoveryNs);
        this.fsm.setEntryTtlNs(entryTtlPassiveNs, entryTtlMarketableNs);
        this.fsm.setMaxEntrySlippageTicks(maxEntrySlippageTicks);
        this.fsm.setAbsorptionMin(zAbsMin);
        this.features = signals.features();
        this.vot.setBook(book);
        // Phase 8 / Appendix A9: synthetic OCO (STOP + TARGET) on entry fill; offsets from entry price
        this.adapter.configureAutoBracketWithOffsets(targetTicks, stopTicks, stopTicks);
    }

    private long replaySparseSweepContinuationGapNs() {
        if (!forceReplayMode || sweepGapNs <= 0L) {
            return sweepGapNs;
        }
        long widenedGapNs = sweepGapNs * 3L;
        if (widenedGapNs < 0L) {
            widenedGapNs = Long.MAX_VALUE;
        }
        return Math.max(sweepGapNs, Math.min(widenedGapNs, REPLAY_SPARSE_SWEEP_CONTINUATION_GAP_CAP_NS));
    }

    private long replayAdjacentSweepCompositionGapNs() {
        if (!forceReplayMode || sweepGapNs <= 0L || sweepMinLevels <= 1 || zSweepMin <= 0.0) {
            return 0L;
        }
        long widenedGapNs = sweepGapNs * 6L;
        if (widenedGapNs < 0L) {
            widenedGapNs = Long.MAX_VALUE;
        }
        return Math.max(sweepGapNs, Math.min(widenedGapNs, REPLAY_ADJACENT_SWEEP_COMPOSITION_GAP_CAP_NS));
    }

    private long replayPaperMarketableEntryGraceNs() {
        if (!forceReplayMode || entryTtlMarketableNs <= 0L) {
            return 0L;
        }
        long computedGraceNs = Math.max(REPLAY_PAPER_MARKETABLE_ENTRY_GRACE_MIN_NS, entryTtlMarketableNs * 2L);
        return Math.max(0L, Math.min(REPLAY_PAPER_MARKETABLE_ENTRY_GRACE_MAX_NS, computedGraceNs));
    }

    private long replayPaperPassiveEntryGraceNs() {
        if (!forceReplayMode || entryTtlPassiveNs <= 0L) {
            return 0L;
        }
        long computedGraceNs = Math.max(REPLAY_PAPER_PASSIVE_ENTRY_GRACE_MIN_NS, entryTtlPassiveNs / 3L);
        return Math.max(0L, Math.min(REPLAY_PAPER_PASSIVE_ENTRY_GRACE_MAX_NS, computedGraceNs));
    }

    public void onMboAdd(long orderKey, int fingerprint, byte side, int priceTick, int size, long exchTs, long seq) {
        if (size <= 0) {
            return;
        }
        if (signals != null) {
            long localNow = timeSource.nowLocalNs();
            long signalNow = resolveSignalTimeNs(exchTs, localNow);
            signals.onMboAdd(orderKey, fingerprint, side, priceTick, size, signalNow);
            publishBboIfChanged(localNow, exchTs, "MBO_ADD");
        }
    }

    public void onMboReplace(long orderKey, int fingerprint, byte side, int priceTick, int newSize, long exchTs,
                             long seq) {
        if (signals != null) {
            long localNow = timeSource.nowLocalNs();
            long signalNow = resolveSignalTimeNs(exchTs, localNow);
            signals.onMboReplace(orderKey, fingerprint, side, priceTick, newSize, signalNow);
            publishBboIfChanged(localNow, exchTs, "MBO_REPLACE");
        }
    }

    public void onMboCancel(long orderKey, int fingerprint, long exchTs, long seq) {
        if (signals != null) {
            long localNow = timeSource.nowLocalNs();
            long signalNow = resolveSignalTimeNs(exchTs, localNow);
            signals.onMboCancel(orderKey, fingerprint, signalNow);
            publishBboIfChanged(localNow, exchTs, "MBO_CANCEL");
        }
    }

    public void onTrade(int priceTick, int size, boolean isBidAggressor, long exchTs, long localTs) {
        if (size <= 0) {
            return;
        }
        internalEventJournal.onTradePrint(localTs, exchTs, priceTick, size, isBidAggressor);
        maybeWarnBadExchangeTimestamps(exchTs, localTs);
        lastTradePrice = priceTick;
        long signalNow = resolveSignalTimeNs(exchTs, localTs);
        lastSignalNowNs = signalNow;
        // Update execution engine's exchange time for global lock cooldown
        adapter.updateExchangeTime(signalNow);
        SweepClusterer.Cluster cluster = signals != null ? signals.onTrade(priceTick, size, isBidAggressor, signalNow)
                : null;
        adapter.updatePosition(currentPosition, lastTradePrice);
        if (adapter != null) {
            adapter.onTrade(priceTick, !isBidAggressor, size, signalNow);
        }
        vot.onTrade(priceTick, size, isBidAggressor, signalNow);
        vot.onTime(signalNow);
        if (cluster == null) {
            publishBboIfChanged(localTs > 0L ? localTs : timeSource.nowLocalNs(), exchTs, "TRADE");
            return;
        }
        long localNow = localTs > 0L ? localTs : timeSource.nowLocalNs();
        long clusterSignalNow = cluster.endNs > 0L ? cluster.endNs : signalNow;
        handleSweepCluster(cluster, clusterSignalNow, localNow);
        publishBboIfChanged(localNow, exchTs, "TRADE");
    }

    private void maybeWarnBadExchangeTimestamps(long exchTs, long localTs) {
        boolean missing = exchTs <= 0L;
        boolean notAdvancing = !missing && lastTradeExchTs > 0L && exchTs <= lastTradeExchTs;
        if (!missing && !notAdvancing) {
            lastTradeExchTs = exchTs;
            return;
        }
        long nowNs = localTs > 0L ? localTs : timeSource.nowLocalNs();
        if (nowNs <= 0L) {
            nowNs = timeSource.nowLocalNs();
        }
        if (lastExchangeWarnNs != 0L && nowNs - lastExchangeWarnNs < EXCHANGE_TS_WARN_INTERVAL_NS) {
            return;
        }
        lastExchangeWarnNs = nowNs;
        String detail = missing ? "missing" : "not advancing";
        logReload("[ASD][REPLAY] Exchange timestamps " + detail
                + "; sweep clustering will use local time; "
                + "widen sweepMaxGapMs for replay or fix timestamp feed.");
        if (!missing && exchTs > lastTradeExchTs) {
            lastTradeExchTs = exchTs;
        }
    }

    public void onDepth(byte side, int priceTick, int size, long exchTs, long seq) {
        long localNow = timeSource.nowLocalNs();
        lastDepthSide = side;
        lastDepthPriceTick = priceTick;
        lastDepthSize = size;
        if (exchTs > 0L) {
            lastDepthExchTs = exchTs;
        }
        internalEventJournal.onDepthUpdate(localNow, exchTs, side, priceTick, size, seq);
        int idx = mixDepthKey(priceTick, side) & DEPTH_TRACK_MASK;
        for (int probes = 0; probes < DEPTH_TRACK_SIZE; probes++) {
            byte state = depthState[idx];
            if (state == 0 || (depthPrices[idx] == priceTick && depthSides[idx] == side)) {
                depthState[idx] = 1;
                depthPrices[idx] = priceTick;
                depthSizes[idx] = size;
                depthSides[idx] = side;
                depthExchTs[idx] = exchTs;
                publishBboIfChanged(localNow, exchTs, "DEPTH");
                return;
            }
            idx = (idx + 1) & DEPTH_TRACK_MASK;
        }
    }

    public void onInterval(long localTs) {
        internalEventJournal.onInterval(localTs, ++internalIntervalEventCount);
        long signalNow = resolveSignalTimeNs(0L, localTs);
        lastSignalNowNs = signalNow;
        intervalCount++;
        updateStartupWarmupState(localTs);
        refreshEngineLifecycle(localTs);
        if (adapter != null && book != null) {
            adapter.onMarketTick(signalNow, book.bestBid(), book.bestAsk());
        }
        // 1 Hz heartbeat logging per spec section 0 / A11
        if (localTs - lastHeartbeatNs >= HEARTBEAT_INTERVAL_NS) {
            lastHeartbeatNs = localTs;
            emitHeartbeat(localTs);
        }
        
        // Keep detectors warm even when the engine is disabled; FSM remains gated below.
        if (signals != null) {
            signals.onInterval(signalNow);
        }
        vot.onTime(signalNow);
        if (maxHoldNs > 0L && currentPosition != 0 && entryStartNs > 0L && !timeExitTriggered
                && localTs > 0L && localTs - entryStartNs >= maxHoldNs) {
            timeExitTriggered = true;
            if (exec != null && canManageExecution()) {
                adapter.cancelBracketOrders();
                adapter.flatten();
            }
            logReload("[ASD] maxHold exit triggered");
        }
        // §10.3: Reconciliation - if no gateway update for entry within timeout, treat as divergence and flatten
        if (adapter != null && adapter.checkReconciliation(localTs > 0L ? localTs : 0L)) {
            transitionPositionExecution(fsm -> fsm.onErrorRecovery(PositionExecutionFsm.Reason.ERROR_DIVERGENCE,
                    resolveLifecycleNow(localTs)));
            fsm.reset();
            bracketsPlaced = false;
            currentPosition = 0;
            livePosition = 0;
            entryStartNs = 0L;
            timeExitTriggered = false;
            logReload("[ASD] ERROR_RECOVERY: execution divergence (no gateway update), flattened");
        }
        reconcilePositionExecutionState(localTs);
        if (!enabled) {
            if (!disabledReasonLogged) {
                logReload("[ASD] enabled=false reason=FSM not stepped because engine disabled");
                disabledReasonLogged = true;
            }
            return;
        }
        if (integrity != null && features != null) {
            FeatureSet stepFeatures = features;
            if (signals != null) {
                validationFeatures.copyFrom(features);
                fsm.overlayPendingValidationSnapshot(validationFeatures);
                signals.overlayFrozenDistribution(validationFeatures);
                stepFeatures = validationFeatures;
            }
            fsm.onEvent(integrity, stepFeatures, vot, adapter, risk, localTs);
        }
    }

    /**
     * Called when the 200ms holdoff period expires after transitioning to OK state.
     * At this point, signals can safely be activated without risk of stale data.
     */
    public void onHoldoffExpired(long localTs) {
        // Log for visibility
        logReload("[HOLDOFF] expired - trading signals ungated at " + localTs);
    }

    public void onControlResync(int reasonCode, long localTs) {
        if (reasonCode == Layouts.CONTROL_REASON_BUS_OVERFLOW) {
            resetSignals();
            requestReloadIfEligible(localTs);
            fsm.reset(localTs);
            return;
        }
        if (reasonCode == Layouts.CONTROL_REASON_SNAPSHOT_REQUEST) {
            resetSignalsForSnapshotResync();
            requestReloadIfEligible(localTs);
            if (!forceReplayMode) {
                fsm.reset(localTs);
            }
        } else if (reasonCode == Layouts.CONTROL_REASON_SNAPSHOT_START) {
            resetSignalsForSnapshotResync();
            if (!forceReplayMode) {
                fsm.reset(localTs);
            }
        } else if (reasonCode == Layouts.CONTROL_REASON_SNAPSHOT_END) {
            if (!forceReplayMode) {
                fsm.reset(localTs);
            }
            clearReloadRecoveryState();
        }
    }

    public void onIntegrityStateChange(DataIntegrityFsm.State newState, long localTs) {
        if (newState == null) {
            return;
        }
        // §4.3: Emit all state transitions to telemetry with timestamps and reasons
        DataIntegrityFsm.State prev = lastIntegrityState;
        DataIntegrityFsm.Reason reason = integrity != null ? integrity.lastReason() : DataIntegrityFsm.Reason.NONE;
        if (prev != newState) {
            String transition = String.format("at %d %s -> %s reason=%s",
                    localTs, prev != null ? prev.name() : "?", newState.name(), reason);
            logReload("[INTEGRITY] " + transition);
            if (decisionTelemetry != null) {
                decisionTelemetry.recordIntegrityTransition(transition);
            }
            lastIntegrityState = newState;
        }
        switch (newState) {
            case SUSPECT:
                // CRITICAL: Only cancel if we truly have no position AND no active brackets
                // Previously this would cancel brackets right after entry when position update
                // hadn't arrived yet (currentPosition still 0 but brackets just placed)
                if (currentPosition == 0 && !bracketsPlaced) {
                    if (exec != null && canManageExecution()) {
                        adapter.cancelAll();
                    }
                }
                break;
            case DIRTY:
                requestReloadIfEligible(localTs);
                handleIntegrityHalt();
                break;
            case RESYNC:
                requestReloadIfEligible(localTs);
                break;
            case OK:
                clearReloadRecoveryState();
                break;
            default:
                break;
        }
    }

    public void onIntegrityStateChange(DataIntegrityFsm.State newState) {
        onIntegrityStateChange(newState, 0L);
    }

    public void onHalt() {
        transitionEngineLifecycle(lifecycle -> lifecycle.onHalt(resolveLifecycleNow(0L)));
        handleIntegrityHalt();
        reconcilePositionExecutionState(0L);
    }

    public void stop() {
        // CRITICAL FIX: Do NOT cancel brackets if we have a live position!
        // Cancelling brackets on reload leaves the position unprotected (orphan trade).
        // Only cancel working ENTRY orders (which haven't filled yet).
        // Brackets must remain active to protect any existing position.
        // EXCEPTION: In replay mode, always cancel brackets - no real positions to protect.
        if (exec != null) {
            adapter.cancelAll();  // Cancel unfilled entry orders only
            // BUG FIX: Previously called exec.cancelBracketOrders() unconditionally,
            // which orphaned positions on reload. Now we preserve brackets.
            // Brackets will be cancelled naturally when TP/SL fills, or manually by user.
            // REPLAY MODE: Always cancel brackets in replay since there's no real position.
            if (forceReplayMode) {
                // In replay mode, always cancel to prevent orphan simulated orders on restart
                adapter.cancelBracketOrders();
                if (DEBUG) System.out.println("[ASD] stop() REPLAY MODE: cancelling all brackets (no real position to protect)");
            } else if (currentPosition == 0 && !bracketsPlaced) {
                // Only cancel brackets if we have no position and no brackets were placed
                // This handles the case where entry order was working but never filled
                adapter.cancelBracketOrders();
            } else if (currentPosition != 0 || bracketsPlaced) {
                if (DEBUG) System.out.println("[ASD] stop() PRESERVING BRACKETS: currentPosition=" + currentPosition + " bracketsPlaced=" + bracketsPlaced);
            }
        }
        fsm.reset();
        // Close async telemetry sink to drain remaining messages
        if (asyncConsoleSink != null) {
            asyncConsoleSink.close();
        }
    }

    public void onOrderUpdate(IOrderUpdate update, long localTs) {
        if (update == null) {
            return;
        }
        if (exec != null) {
            adapter.onOrderUpdate(update);
        }
        OrderStatusCode status = update.getStatus();
        int priceTicks = toPriceTicks(update.getAverageFillPrice());
        if (status == OrderStatusCode.REJECTED) {
            internalEventJournal.onExecutionEvent(ExecutionEvent.Kind.REJECT, localTs, update.getOrderId(),
                    update.getClientId(), update.isBuy(), priceTicks, update.getFilled(), status.name());
        } else if (status == OrderStatusCode.CANCELLED) {
            internalEventJournal.onExecutionEvent(ExecutionEvent.Kind.CANCEL, localTs, update.getOrderId(),
                    update.getClientId(), update.isBuy(), priceTicks, update.getFilled(), status.name());
        } else if (status != null) {
            internalEventJournal.onExecutionEvent(ExecutionEvent.Kind.ACK, localTs, update.getOrderId(),
                    update.getClientId(), update.isBuy(), priceTicks, update.getFilled(), status.name());
        }
        if (status == OrderStatusCode.REJECTED) {
            decisionTelemetry.onOrderRejected();
            if (risk != null) {
                risk.onOrderRejected(localTs);
            }
            internalEventJournal.onRiskEvent(RiskEvent.Kind.ORDER_REJECTED, localTs, "HALT",
                    RiskManager.RiskReason.MAX_REJECTS.name(), update.getFilled() + update.getUnfilled());
            fsm.onReject(localTs);
        }
        if (status == OrderStatusCode.REJECTED) {
            if (update.getFilled() > 0) {
                transitionPositionExecution(fsm -> fsm.onPositionOpened(update.isBuy() ? update.getFilled() : -update.getFilled(),
                        resolveLifecycleNow(localTs)));
            } else {
                transitionPositionExecution(fsm -> fsm.onEntryCancelled(PositionExecutionFsm.Reason.ENTRY_REJECTED,
                        resolveLifecycleNow(localTs)));
            }
        } else if (status == OrderStatusCode.CANCELLED) {
            if (update.getFilled() > 0) {
                transitionPositionExecution(fsm -> fsm.onPositionOpened(update.isBuy() ? update.getFilled() : -update.getFilled(),
                        resolveLifecycleNow(localTs)));
            } else {
                transitionPositionExecution(fsm -> fsm.onEntryCancelled(PositionExecutionFsm.Reason.ENTRY_CANCELLED,
                        resolveLifecycleNow(localTs)));
            }
        }
        reconcilePositionExecutionState(localTs);
    }

    public void onExecution(IExecutionUpdate executionUpdate, long localTs) {
        if (exec != null && executionUpdate != null) {
            adapter.onExecution(executionUpdate);
            internalEventJournal.onExecutionEvent(ExecutionEvent.Kind.FILL, localTs, executionUpdate.getOrderId(),
                    null, false, toPriceTicks(executionUpdate.getPrice()), executionUpdate.getSize(), "FILL");
        }
    }

    public void onStatus(IStatusUpdate statusUpdate, long localTs) {
        if (statusUpdate == null) {
            return;
        }
        double realizedPnl = statusUpdate.getRealizedPnl();
        int position = statusUpdate.getPosition();
        if (DEBUG) System.out.println("[ASD] onStatus: position=" + position + " prevPosition=" + currentPosition + " realizedPnl=" + realizedPnl);
        double delta = realizedPnl - lastRealizedPnl;
        lastRealizedPnl = realizedPnl;
        int prevPosition = currentPosition;
        currentPosition = position;
        adapter.updatePosition(currentPosition, lastTradePrice);
        risk.onPositionUpdate(position);
        livePosition = position;
        if (prevPosition == 0 && position != 0) {
            if (DEBUG) System.out.println("[ASD] onStatus: position changed from 0 to " + position + " - deferring brackets to onEntryFilled");
            roundTripPnl = 0.0;
            entryStartNs = localTs;
            timeExitTriggered = false;
            transitionPositionExecution(fsm -> fsm.onPositionOpened(position, resolveLifecycleNow(localTs)));
            fsm.onEntryFilled(localTs);
            // NOTE: Brackets are placed by onEntryFilled callback from ExecutionEngine,
            // which has the actual fill price. Do NOT place brackets here with limit price.
        } else {
            if (prevPosition != 0) {
                roundTripPnl += delta;
            }
            if (prevPosition != 0 && position == 0) {
                if (exec != null) {
                    if (canManageExecution()) {
                        adapter.cancelBracketOrders();
                    }
                    adapter.clearWorkingFlag();
                }
                bracketsPlaced = false;
                entryStartNs = 0L;
                timeExitTriggered = false;
                risk.onExecutionComplete(roundTripPnl, localTs);
                fsm.onExit(roundTripPnl, localTs);
                fsm.onPositionFlat(localTs);
                transitionPositionExecution(fsm -> fsm.onFlat(PositionExecutionFsm.Reason.EXIT_FILLED, resolveLifecycleNow(localTs)));
                roundTripPnl = 0.0;
                return;
            }
        }
        if (position == 0) {
            adapter.clearWorkingFlag();
        }
        reconcilePositionExecutionState(localTs);
    }

    public void onStatus(double realizedPnl, int position, double avgPrice, long localTs) {
        onStatus(new StatusUpdate(realizedPnl, position, avgPrice), localTs);
    }

    /**
     * Called when an entry order fills - fallback mechanism to place brackets
     * when position updates from Bookmap don't arrive (e.g., in replay mode).
     */
    @Override
    public void onEntrySubmitted(boolean isBuy, int priceTicks, int size, long submitNs) {
        transitionPositionExecution(fsm -> fsm.onEntrySubmitted(isBuy, submitNs));
    }

    @Override
    public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
        // CRITICAL: Transition FSM to IN_TRADE state to block new entries
        long nowNs = timeSource.nowLocalNs();
        fsm.onEntryFilled(nowNs);
        transitionPositionExecution(fsm -> fsm.onPositionOpened(isBuy ? Math.max(1, filledQty) : -Math.max(1, filledQty), nowNs));
        
        if (bracketsPlaced) {
            reconcilePositionExecutionState(nowNs);
            return;
        }
        // Phase 8: ExecutionEngine auto-submits synthetic OCO (STOP + TARGET) when configured
        if (adapter != null && adapter.isAutoBracketEnabled()) {
            bracketsPlaced = true;
            transitionPositionExecution(fsm -> fsm.onExitOrdersWorking(nowNs));
            return;
        }
        // Fallback: manual bracket placement (e.g. playbook-specific ticks)
        int position = isBuy ? filledQty : -filledQty;
        placeBracketsWithPrice(position, fillPriceTicks);
    }

    @Override
    public void onEntryExpiredNoFill(long nowNs) {
        long eventNowNs = nowNs > 0L ? nowNs : timeSource.nowLocalNs();
        if (adapter != null) {
            adapter.clearWorkingFlag();
        }
        if (fsm != null && fsm.state() == StrategyFsm.State.FIRING) {
            fsm.onEntryTimeout(eventNowNs);
        }
        transitionPositionExecution(fsm -> fsm.onEntryCancelled(PositionExecutionFsm.Reason.ENTRY_CANCELLED,
                resolveLifecycleNow(eventNowNs)));
    }

    /**
     * Called when bracket fully exits (target or stop completely filled).
     * This transitions FSM out of IN_TRADE so new entries can be taken.
     */
    @Override
    public void onBracketExited(int filledQty, boolean targetHit) {
        long nowNs = timeSource.nowLocalNs();
        internalEventJournal.onExecutionEvent(ExecutionEvent.Kind.BRACKET_EXIT, nowNs, null, null, !targetHit,
                0, filledQty, targetHit ? "TARGET" : "STOP");
        if (DEBUG) System.out.println("[ASD] onBracketExited: filledQty=" + filledQty + " targetHit=" + targetHit
                + " -> calling fsm.onPositionFlat, clearing bracketsPlaced");
        // Clear brackets placed flag so next entry can place new brackets
        bracketsPlaced = false;
        // CRITICAL: Tell FSM position is flat so it can transition to COOLDOWN
        // This is the missing link - without this, FSM stays IN_TRADE forever in replay
        fsm.onPositionFlat(nowNs);
        transitionPositionExecution(fsm -> fsm.onFlat(PositionExecutionFsm.Reason.EXIT_FILLED, nowNs));
        // Global lock is released in ExecutionEngine.notifyBracketExit() - no duplicate release needed
    }

    @Override
    public void onBracketPlacementFailed(String reason) {
        if (DEBUG) System.out.println("[ASD] onBracketPlacementFailed: " + reason + " -> flatten (fail-safe)");
        transitionPositionExecution(fsm -> fsm.onErrorRecovery(PositionExecutionFsm.Reason.BRACKET_FAILED,
                resolveLifecycleNow(0L)));
        if (adapter != null && canManageExecution()) {
            adapter.flatten();
        }
        fsm.reset();
        bracketsPlaced = false;
        currentPosition = 0;
        livePosition = 0;
        entryStartNs = 0L;
        timeExitTriggered = false;
    }

    public StrategyFsm getStrategyFsm() {
        return fsm;
    }

    /** For tests / Phase 8: access execution engine (e.g. to disable auto-bracket for playbook-specific brackets). */
    public ExecutionEngine getExecutionEngine() {
        return adapter != null ? adapter.getExecutionEngine() : null;
    }

    /** For tests and addon: access execution adapter (e.g. to set paper diagnostics log sink or assert PAPER mode). */
    public ExecutionAdapter getExecutionAdapter() {
        return adapter;
    }

    /** When set, paper adapter (if any) will log FIRE, [PAPER] ENTRY_FILL, [PAPER] OCO_EXIT to this sink. Call after bind() from addon. */
    public void setPaperDiagnosticsLogSink(java.util.function.Consumer<String> sink) {
        if (adapter != null && adapter.getExecMode() == ExecutionAdapter.ExecMode.PAPER) {
            ((PaperExecutionAdapter) adapter).setPaperDiagnosticsLogSink(sink);
        }
    }

    @Override
    public void onPaperEntryFill(long entryNs, int entryPriceTicks, int size) {
        decisionTelemetry.recordPaperEntryFill(entryNs, entryPriceTicks, size);
    }

    @Override
    public void onPaperEntryFill(long entryNs, int entryPriceTicks, int size,
                                 boolean replaySoftFill, String replaySoftMode) {
        decisionTelemetry.recordPaperEntryFill(entryNs, entryPriceTicks, size,
                DecisionTelemetry.PaperEntryFillMode.fromPaperReplaySoft(replaySoftFill, replaySoftMode));
    }

    @Override
    public void onPaperTrade(long entryNs, long exitNs, int entryPriceTicks, int exitPriceTicks,
                             String exitReason, double pnlTicks, double pnlUsd) {
        decisionTelemetry.recordPaperTrade(entryNs, exitNs, entryPriceTicks, exitPriceTicks, exitReason, pnlTicks, pnlUsd);
    }

    public DecisionTelemetry decisionTelemetry() {
        return decisionTelemetry;
    }

    public InternalEventJournal internalEventJournal() {
        return internalEventJournal;
    }

    /** For grid search: average markout from SelectionLayer (0 if no selection layer). */
    public double getMarkoutAverage() {
        com.asd.v12_2.core.ml.SelectionLayer sl = fsm.getSelectionLayer();
        return sl != null ? sl.markoutAverage() : 0.0;
    }

    public boolean isTradingEnabled() {
        return runtimeStatusSnapshot(0L).tradingEnabled();
    }

    public boolean integrityAllowsEntries() {
        return runtimeStatusSnapshot(0L).integrityAllowsEntries();
    }

    public boolean isIntegrityHoldoffActive() {
        return runtimeStatusSnapshot(0L).integrityHoldoffActive();
    }

    public long integrityHoldoffRemainingMs(long nowNs) {
        return runtimeStatusSnapshot(nowNs).integrityHoldoffRemainingMs();
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
        if (enabled) {
            disabledReasonLogged = false;
        }
        refreshEngineLifecycle(0L);
    }

    public void setSmokeTestMode(boolean smokeTestMode) {
        this.smokeTestMode = smokeTestMode;
        if (fsm != null) {
            fsm.setSmokeTestMode(smokeTestMode);
        }
    }

    public void setDebugForceEntry(boolean debugForceEntry) {
        this.debugForceEntry = debugForceEntry;
        if (fsm != null) {
            fsm.setDebugForceEntry(debugForceEntry);
        }
    }

    public boolean isDebugForceEntry() {
        return debugForceEntry;
    }

    public void setForceReplayMode(boolean forceReplayMode) {
        this.forceReplayMode = forceReplayMode;
        if (fsm != null) {
            fsm.setForceReplayMode(forceReplayMode);
        }
        if (signals != null) {
            signals.configureReplaySparseSweepContinuation(forceReplayMode, replaySparseSweepContinuationGapNs());
            signals.configureReplayAdjacentSweepComposition(forceReplayMode,
                    replayAdjacentSweepCompositionGapNs(), sweepMinLevels, zSweepMin);
            signals.configureReplaySparseDistributionReference(forceReplayMode,
                    REPLAY_SPARSE_DISTRIBUTION_MAX_BOOK_ORDERS, REPLAY_SPARSE_DISTRIBUTION_WIDE_SPREAD_TICKS);
        }
    }

    /** §6.2: When true, integrity DIRTY triggers flatten. When false (default), DIRTY only cancels entries and preserves exits. */
    public void setFlattenOnIntegrityDirty(boolean flattenOnIntegrityDirty) {
        this.flattenOnIntegrityDirty = flattenOnIntegrityDirty;
    }

    public boolean isForceReplayMode() {
        return forceReplayMode;
    }

    /** When false, absorption gate is bypassed (sweepInto forced true) so pipeline can fire. Use for one run to prove execution path. */
    public void setAbsorptionGateEnabled(boolean enabled) {
        this.absorptionGateEnabled = enabled;
    }

    public boolean isAbsorptionGateEnabled() {
        return absorptionGateEnabled;
    }

    public boolean isSelectionEnabled() {
        return selectionEnabled;
    }

    public void setEnableMlInReplay(boolean enableMlInReplay) {
        this.enableMlInReplay = enableMlInReplay;
        if (fsm != null) {
            fsm.setEnableMlInReplay(enableMlInReplay);
        }
    }

    public boolean isEnableMlInReplay() {
        return enableMlInReplay;
    }

    /** BL.3: Replay validation mode (FULL_FIDELITY or SIGNAL_VALIDATION). */
    public EngineConfig.ReplayValidationMode getReplayValidationMode() {
        return replayValidationMode != null ? replayValidationMode : EngineConfig.ReplayValidationMode.FULL_FIDELITY;
    }

    /** ML gate threshold for P_dir (gammaDir); for NO_TRADES_DIAG. */
    public double getGammaDir() {
        return dirThreshold;
    }

    /** ML gate threshold for P_fill (gammaFill); for NO_TRADES_DIAG. */
    public double getGammaFill() {
        return fillThreshold;
    }

    public boolean hasBracketsActive() {
        return bracketsPlaced;
    }

    public int reloadAttempts() {
        return Math.max(reloadAttempts, reloadRecoveryCycleActive ? 1 : 0);
    }

    public long lastReloadRequestNs() {
        return lastReloadRequestNs;
    }

    OrderBookMboWindow getBook() {
        return book;
    }

    public DataIntegrityFsm getIntegrityFsm() {
        return integrity;
    }

    public int getVirtualOrderCount() {
        return virtualOrderCount;
    }

    public int getImpactProximityTicks() {
        return impactProximityTicks;
    }

    double getLastOfiZ() {
        return signals.lastOfiZ();
    }

    double getLastVolZ() {
        return signals.lastVolZ();
    }

    public String getDepthTradeDebugStats() {
        return signals != null ? signals.getDepthTradeDebugStats() : "null";
    }

    public double debugAbsLastNextZAbs() {
        return signals != null ? signals.debugAbsLastNextZAbs() : Double.NaN;
    }

    public int debugAbsUpdateCalls() {
        return signals != null ? signals.debugAbsUpdateCalls() : -1;
    }

    public int debugAbsZUpdatedCount() {
        return signals != null ? signals.debugAbsZUpdatedCount() : -1;
    }

    public void setDeterminismRecorder(StrategyFsm.DeterminismRecorder recorder) {
        fsm.setDeterminismRecorder(recorder);
    }

    public void setFsmTraceLog(java.util.function.Consumer<String> log) {
        if (fsm != null) {
            fsm.setTraceLog(log);
        }
    }

    public void setTimeSource(TimeSource timeSource) {
        if (timeSource != null) {
            this.timeSource = timeSource;
            if (risk != null) {
                risk.setClock(() -> this.timeSource.nowLocalNs());
            }
            if (integrity != null) {
                integrity.setClock(() -> this.timeSource.nowLocalNs());
            }
            GlobalTradingLock.setClock(() -> this.timeSource.nowLocalNs());
        }
    }

    public void setSignalTimebase(SignalTimebase timebase) {
        if (timebase != null) {
            this.signalTimebase = timebase;
        }
    }

    public SignalTimebase signalTimebase() {
        return signalTimebase;
    }

    public void setAllowReplayTimestampRewind(boolean allow) {
        this.allowReplayTimestampRewind = allow;
    }

    public boolean isAllowReplayTimestampRewind() {
        return allowReplayTimestampRewind;
    }

    public void setSelectionEnabled(boolean enabled) {
        this.selectionEnabled = enabled;
        if (fsm != null) {
            fsm.setSelectionEnabled(enabled);
        }
    }

    public void setMaxDailyLoss(double maxDailyLoss) {
        if (risk != null) {
            risk.setMaxDailyLoss(maxDailyLoss);
        }
    }

    public boolean isFlatAndIdle() {
        boolean hasInventory = risk != null && risk.currentInventory() != 0;
        boolean activeEntry = adapter != null && adapter.hasActiveEntry();
        boolean workingOrder = adapter != null && adapter.hasWorkingOrder();
        return !hasInventory && !activeEntry && !workingOrder
                && positionExecution.state() == PositionExecutionFsm.State.FLAT;
    }

    public boolean canSendOrdersNow() {
        return runtimeStatusSnapshot(0L).coreCanSendOrders();
    }

    public RuntimeStatusSnapshot runtimeStatusSnapshot(long localTs) {
        long nowNs = resolveLifecycleNow(localTs);
        updateStartupWarmupState(nowNs);
        refreshEngineLifecycle(nowNs);
        EngineLifecycleFsm.State lifecycleState = engineLifecycle.state();
        PositionExecutionFsm.State positionState = positionExecution.state();
        StrategyFsm.State strategyState = fsm != null ? fsm.state() : null;
        DataIntegrityFsm.State integrityState = integrity != null ? integrity.state() : null;
        long integrityHoldoffRemainingMs = integrity != null
                ? integrity.holdoffRemainingMs(nowNs)
                : 0L;
        boolean integrityHoldoffActive = integrityState == DataIntegrityFsm.State.OK
                && integrityHoldoffRemainingMs > 0L;
        boolean integrityAllowsEntries = integrity == null
                || (integrityState == DataIntegrityFsm.State.OK && !integrityHoldoffActive);
        boolean tradingEnabled = integrityAllowsEntries && lifecycleState == EngineLifecycleFsm.State.ACTIVE;
        boolean coreCanSendOrders = lifecycleState == EngineLifecycleFsm.State.ACTIVE
                && !smokeTestMode
                && !debugForceEntry;
        return new RuntimeStatusSnapshot(
                lifecycleState,
                positionState,
                strategyState,
                integrityState,
                integrityHoldoffActive,
                integrityHoldoffRemainingMs,
                integrityAllowsEntries,
                tradingEnabled,
                coreCanSendOrders);
    }

    static void classifyIntegrityBlockCause(RuntimeStatusSnapshot runtimeStatus, DecisionTelemetry telemetry) {
        if (telemetry == null) {
            return;
        }
        if (runtimeStatus == null) {
            telemetry.onIntegrityBlockDueToStaleCarry();
            return;
        }
        DataIntegrityFsm.State integrityState = runtimeStatus.integrityState();
        if (integrityState == DataIntegrityFsm.State.SUSPECT || integrityState == DataIntegrityFsm.State.DIRTY) {
            telemetry.onIntegrityBlockDueToState();
            return;
        }
        if (integrityState == DataIntegrityFsm.State.RESYNC) {
            telemetry.onIntegrityBlockDueToRecoveryCooldown();
            return;
        }
        if (runtimeStatus.integrityHoldoffActive()) {
            telemetry.onIntegrityBlockDueToHoldoff();
            return;
        }
        telemetry.onIntegrityBlockDueToStaleCarry();
    }

    public RiskStatusSnapshot riskStatusSnapshot() {
        return new RiskStatusSnapshot(
                decisionTelemetry.lastRiskResult(),
                risk != null ? risk.lastReason() : RiskManager.RiskReason.NONE,
                risk != null ? risk.currentInventory() : 0,
                risk != null ? risk.consecutiveLosses() : 0,
                risk != null ? risk.windowTrades() : 0,
                risk != null ? risk.windowRejections() : 0,
                risk != null ? risk.maxConsecutiveLosses() : 0,
                risk != null ? risk.maxTradesPerWindow() : 0,
                risk != null ? risk.maxRejectsPerWindow() : 0,
                risk != null ? risk.cumulativeSessionPnl() : 0.0,
                risk != null ? risk.maxDailyLoss() : 0.0);
    }

    private void handleSweepCluster(SweepClusterer.Cluster cluster, long signalNowNs, long localNowNs) {
        if (signals == null || book == null) {
            return;
        }
        long rawSweepDurationNs = clusterRawDurationNs(cluster);
        long effectiveSweepDurationNs = clusterEffectiveDurationNs(cluster);
        int replaySparseBridgeCount = cluster != null ? Math.max(0, cluster.replaySparseBridgeCount) : 0;
        int replayAdjacentComposeCount = cluster != null ? Math.max(0, cluster.replayAdjacentComposeCount) : 0;
        DecisionTelemetry.AdmissionPath admissionPath = classifyReplayBaseAdmissionPath(cluster);
        long sweepWindowGraceNs = replaySweepWindowGraceNs(cluster);
        decisionTelemetry.recordSweepWindowContext(sweepWindowNs, sweepWindowGraceNs);
        // Startup warmup gate: prevent arming/firing during warmup period after creation (replay and live).
        if (isStartupWarmupPending(localNowNs)) {
            decisionTelemetry.onBlockedStartupWarmup();
            publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                    cluster.endPrice, Math.max(1, orderQty), DecisionTelemetry.Reason.BLOCKED_STARTUP_WARMUP,
                    Double.NaN, Double.NaN);
            return;
        }
        boolean logDebug = shouldLogDecisionDebug();
        refreshEngineLifecycle(localNowNs);
        EngineLifecycleFsm.State lifecycleState = engineLifecycle.state();
        if (lifecycleState == EngineLifecycleFsm.State.READY
                || lifecycleState == EngineLifecycleFsm.State.HALTED
                || lifecycleState == EngineLifecycleFsm.State.ERROR) {
            publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                    cluster.endPrice, Math.max(1, orderQty), DecisionTelemetry.Reason.DISABLED,
                    Double.NaN, Double.NaN);
            decisionTelemetry.onGateReject(DecisionTelemetry.Reason.DISABLED);
            logDecisionDebug(logDebug, cluster, "BLOCKED_ENGINE_" + lifecycleState.name());
            return;
        }
        features.reset();
        features.zAbsorption = signals.absorptionStrength();
        features.zSweep = cluster.zSweep;
        features.zOfi = signals.lastOfiZ();
        features.zVolatility = signals.lastVolZ();
        features.sweepVelocityZ = cluster.zVel;
        int refPrice = cluster.endPrice;
        int absorptionPrice = signals.absorptionPrice();
        if (absorptionPrice != Integer.MIN_VALUE) {
            refPrice = absorptionPrice;
        }
        int preBid = book.depthAt(true, refPrice);
        int preAsk = book.depthAt(false, refPrice);
        int depthSum = preBid + preAsk;
        features.depthImbalance = depthSum > 0 ? (preBid - preAsk) / (double) depthSum : 0.0;

        // BL.3 strict path requires a positive sweep signal; negative/flat z-scores do not qualify.
        boolean validSignal = features.zSweep > SWEEP_THRESHOLD;
        if (!validSignal) {
            decisionTelemetry.onRejectSweepZ();
            decisionTelemetry.recordRejectedSweepMetrics(features.zSweep, cluster.levelsCleared,
                    DecisionTelemetry.Reason.REJECT_SWEEP_Z,
                    rawSweepDurationNs, effectiveSweepDurationNs, replaySparseBridgeCount,
                    replayAdjacentComposeCount);
            publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                    cluster.endPrice, Math.max(1, orderQty), DecisionTelemetry.Reason.REJECT_SWEEP_Z,
                    Double.NaN, Double.NaN);
            logDecisionDebug(logDebug, cluster, "REJECT_SWEEP_THRESHOLD");
            return;
        }
        boolean minLevelsOk = sweepMinLevels <= 0 || cluster.levelsCleared >= sweepMinLevels;
        // Per spec A5: Z_sweep >= zSweepMin (not abs), negative Z never qualifies
        boolean zOk = zSweepMin <= 0.0 || features.zSweep >= zSweepMin;
        boolean strictSweepQualification = !forceReplayMode
                || replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY;
        boolean sweepQualified = strictSweepQualification
                ? (minLevelsOk && zOk)
                : (minLevelsOk || zOk);
        if (!sweepQualified) {
            if (!minLevelsOk) {
                decisionTelemetry.onRejectSweepMinLevels();
            }
            if (!zOk) {
                decisionTelemetry.onRejectSweepZ();
            }
            DecisionTelemetry.Reason rejectReason = !zOk
                    ? DecisionTelemetry.Reason.REJECT_SWEEP_Z
                    : DecisionTelemetry.Reason.REJECT_SWEEP_MIN_LEVELS;
            decisionTelemetry.recordRejectedSweepMetrics(features.zSweep, cluster.levelsCleared, rejectReason,
                    rawSweepDurationNs, effectiveSweepDurationNs, replaySparseBridgeCount,
                    replayAdjacentComposeCount);
            // Log ML scores even when sweep is rejected (for diagnostic purposes when enableMlInReplay is set)
            if (enableMlInReplay && vot != null && vot.sampleCount() >= modelWarmupSamples) {
                double diagPDir = vot.getProbabilityDir(features);
                decisionTelemetry.recordPDir(diagPDir);
                logReload(String.format(
                        "[ML_DIAG] Rejected sweep pDir=%.4f (threshold=%.2f) zSweep=%.2f levelsCleared=%d samples=%d",
                        diagPDir, dirThreshold, features.zSweep, cluster.levelsCleared, vot.sampleCount()));
            }
            publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                    cluster.endPrice, Math.max(1, orderQty), rejectReason, Double.NaN, Double.NaN);
            logDecisionDebug(logDebug, cluster, "REJECT_MIN_LEVELS_OR_Z");
            return;
        }
        if (isStrictBaselineAdmissionPath(admissionPath)) {
            decisionTelemetry.onStrictSweepQualified();
        }
        // Deprecated sweep volume gates are disabled per spec; keep counters unused.
        long effectiveSweepWindowNs = sweepWindowNs > 0L ? sweepWindowNs + sweepWindowGraceNs : sweepWindowNs;
        if (sweepWindowNs > 0 && effectiveSweepDurationNs > effectiveSweepWindowNs) {
            if (qualifiesReplayLateSweepWindowContinuation(cluster, effectiveSweepDurationNs,
                    effectiveSweepWindowNs, features.zSweep)) {
                decisionTelemetry.onReplaySweepWindowSoftContinuation();
                if (isReplayLongVacuumCandidate(cluster) && cluster.replayAdjacentComposeCount > 0) {
                    decisionTelemetry.onReplayLongVacuumSweepWindowSoftContinuation();
                }
                admissionPath = DecisionTelemetry.AdmissionPath.REPLAY_LATE_SWEEP;
                logDecisionDebug(logDebug, cluster, "REPLAY_SOFT_SWEEP_WINDOW_CONTINUE");
            } else {
                decisionTelemetry.onRejectSweepWindow(hasReplayWindowArtifacts(cluster));
                decisionTelemetry.recordRejectedSweepMetrics(features.zSweep, cluster.levelsCleared,
                        DecisionTelemetry.Reason.REJECT_SWEEP_WINDOW,
                        rawSweepDurationNs, effectiveSweepDurationNs, replaySparseBridgeCount,
                        replayAdjacentComposeCount);
                publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                        cluster.endPrice, Math.max(1, orderQty), DecisionTelemetry.Reason.REJECT_SWEEP_WINDOW,
                        Double.NaN, Double.NaN);
                logDecisionDebug(logDebug, cluster,
                        hasReplayWindowArtifacts(cluster) ? "REJECT_SWEEP_WINDOW_REPLAY_LATE" : "REJECT_SWEEP_WINDOW");
                return;
            }
        }
        if (sweepWindowNs > 0L && sweepWindowGraceNs > 0L && effectiveSweepDurationNs > sweepWindowNs) {
            decisionTelemetry.onReplaySweepWindowGraceApplied();
        }
        RuntimeStatusSnapshot integrityRuntime = runtimeStatusSnapshot(localNowNs);
        if (!integrityRuntime.integrityAllowsEntries()) {
            decisionTelemetry.onBlockedIntegrityNotOk();
            classifyIntegrityBlockCause(integrityRuntime, decisionTelemetry);
            publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                    cluster.endPrice, Math.max(1, orderQty),
                    DecisionTelemetry.Reason.BLOCKED_INTEGRITY_NOT_OK, Double.NaN, Double.NaN);
            logDecisionDebug(logDebug, cluster, "BLOCKED_INTEGRITY");
            if (!forceReplayMode) {
                return;
            }
            // In replay, continue so we can arm and generate VOT for training even when integrity is not OK
        }
        boolean sweepInto = signals.isSweepInto(cluster, impactProximityTicks);
        if (!sweepInto && debugForceEntry && !canSendOrders()) {
            logReload(String.format(
                    "[ASD][DEBUG_FORCE_ENTRY] bypassing absorption: zSweep=%.3f levelsCleared=%d endPrice=%d "
                            + "absZ=%.3f absPrice=%d",
                    features != null ? features.zSweep : 0.0,
                    cluster.levelsCleared,
                    cluster.endPrice,
                    features != null ? features.zAbsorption : 0.0,
                    absorptionPrice));
            sweepInto = true;
        }
        AsdSignalEngine.SweepIntoSnapshotView sweepSnapshot =
                signals != null ? signals.sweepIntoSnapshot(cluster) : null;
        double sweepAbsorptionZ = sweepSnapshot != null ? sweepSnapshot.dominantStrength : features.zAbsorption;
        int sweepAbsorptionPrice = sweepSnapshot != null ? sweepSnapshot.dominantPrice : absorptionPrice;
        if (!sweepInto) {
            if (!absorptionGateEnabled) {
                sweepInto = true;
            } else {
                String subCheck = signals != null ? signals.getLastSweepIntoFailReason() : null;
                byte expectedSide = cluster != null && cluster.sellAggressor ? Layouts.SIDE_BID : Layouts.SIDE_ASK;
                byte oppositeSide = expectedSide == Layouts.SIDE_BID ? Layouts.SIDE_ASK : Layouts.SIDE_BID;
                double expectedSideEndZ = sweepSnapshot != null ? sweepSnapshot.expectedSideEndZ
                        : (signals != null && cluster != null)
                        ? signals.absorptionStrengthAt(cluster.endPrice, expectedSide, localNowNs)
                        : 0.0;
                double oppositeSideEndZ = sweepSnapshot != null ? sweepSnapshot.oppositeSideEndZ
                        : (signals != null && cluster != null)
                        ? signals.absorptionStrengthAt(cluster.endPrice, oppositeSide, localNowNs)
                        : 0.0;
                double dominantStrengthAtSweep = sweepSnapshot != null ? sweepSnapshot.dominantStrength
                        : features.zAbsorption;
                boolean hasLevelAtSweep = sweepSnapshot != null
                        ? sweepSnapshot.dominantPrice != Integer.MIN_VALUE
                        : signals != null && signals.absorptionHasLevel();
                if (sweepSnapshot != null) {
                    decisionTelemetry.onFrozenLocalEndTouchTruthUsed();
                }
                String whyFail = classifyAbsorptionFailReason(features.zAbsorption, dominantStrengthAtSweep,
                        hasLevelAtSweep, subCheck, expectedSideEndZ, oppositeSideEndZ);
                DecisionTelemetry.AdmissionPath replayAbsorptionAdmissionPath =
                        "score_below".equals(whyFail)
                                ? classifyReplayNearThresholdAbsorptionAdmissionPath(cluster, expectedSideEndZ,
                                oppositeSideEndZ, dominantStrengthAtSweep, sweepAbsorptionPrice, hasLevelAtSweep)
                                : DecisionTelemetry.AdmissionPath.NONE;
                boolean replayLongVacuumSupportSweep =
                        "score_below".equals(whyFail)
                                && isReplayLongVacuumSupportSweep(cluster, expectedSideEndZ, oppositeSideEndZ,
                                dominantStrengthAtSweep, sweepAbsorptionPrice, hasLevelAtSweep,
                                Math.abs(features.zSweep), replayDenseCompositeSupportZ(expectedSideEndZ,
                                        oppositeSideEndZ, dominantStrengthAtSweep, hasLevelAtSweep));
                if (isNearThresholdAbsorptionShortfallReason(whyFail)
                        && replayAbsorptionAdmissionPath != DecisionTelemetry.AdmissionPath.NONE) {
                    sweepInto = true;
                    double replayLocalSupportZ = replayDenseCompositeSupportZ(expectedSideEndZ, oppositeSideEndZ,
                            dominantStrengthAtSweep, hasLevelAtSweep);
                    sweepAbsorptionZ = Math.max(sweepAbsorptionZ, replayLocalSupportZ);
                    if (sweepAbsorptionPrice == Integer.MIN_VALUE) {
                        sweepAbsorptionPrice = cluster.endPrice;
                    }
                    features.zAbsorption = Math.max(features.zAbsorption, sweepAbsorptionZ);
                    decisionTelemetry.onReplayNearThresholdAbsorptionContinuation(
                            replayLongVacuumSupportSweep
                                    ? DecisionTelemetry.AdmissionPath.REPLAY_LONG_VACUUM
                                    : replayAbsorptionAdmissionPath);
                    admissionPath = replayAbsorptionAdmissionPath;
                    logDecisionDebug(logDebug, cluster, "REPLAY_SOFT_ABSORPTION_CONTINUE");
                } else if (isSweepIntoAbsorptionFailReason(whyFail)) {
                    decisionTelemetry.recordAbsorptionFailReason(whyFail);
                    if (isStrictBaselineAdmissionPath(admissionPath)) {
                        decisionTelemetry.recordStrictAbsorptionFailure(whyFail, hasLevelAtSweep);
                    }
                    decisionTelemetry.recordSweepMetrics(features.zSweep, cluster.levelsCleared,
                            sweepAbsorptionZ, sweepAbsorptionPrice, false,
                            rawSweepDurationNs, effectiveSweepDurationNs, replaySparseBridgeCount,
                            replayAdjacentComposeCount);
                    int localSweepAnchorPrice = cluster != null ? cluster.endPrice : Integer.MIN_VALUE;
                    if ("wrong_side".equals(whyFail)
                            && shouldSuppressRepeatedWrongSide(cluster, localSweepAnchorPrice, localNowNs)) {
                        decisionTelemetry.onSuppressedWrongSideRearm();
                        logDecisionDebug(logDebug, cluster, "SUPPRESSED_WRONG_SIDE_REARM");
                        return;
                    }
                    if ("stale".equals(whyFail)
                            && shouldSuppressRepeatedStale(cluster, localSweepAnchorPrice, localNowNs)) {
                        decisionTelemetry.onSuppressedStaleRearm();
                        logDecisionDebug(logDebug, cluster, "SUPPRESSED_STALE_REARM");
                        return;
                    }
                    if ("wrong_side".equals(whyFail)) {
                        rememberWrongSideRearm(cluster, localSweepAnchorPrice, localNowNs);
                    } else if ("stale".equals(whyFail)) {
                        rememberStaleRearm(cluster, localSweepAnchorPrice, localNowNs);
                    }
                    if (isStrictBaselineAdmissionPath(admissionPath)) {
                        decisionTelemetry.onStrictSweepIntoAbsFailed();
                    }
                    decisionTelemetry.onBlockedSweepNotIntoAbs();
                    // Fix A1: log dominant/sweep/diff and which sub-check failed for tuning
                    int domPrice = sweepSnapshot != null ? sweepSnapshot.dominantPrice
                            : (signals != null ? signals.absorptionPrice() : Integer.MIN_VALUE);
                    byte domSide = sweepSnapshot != null ? sweepSnapshot.dominantSide
                            : (signals != null ? signals.absorptionSide() : (byte) -1);
                    int low = cluster != null ? Math.min(cluster.minPrice, cluster.maxPrice) : Integer.MIN_VALUE;
                    int high = cluster != null ? Math.max(cluster.minPrice, cluster.maxPrice) : Integer.MIN_VALUE;
                    int bestBid = book != null ? book.bestBid() : Integer.MIN_VALUE;
                    int bestAskRaw = book != null ? book.bestAsk() : Integer.MAX_VALUE;
                    int bestAsk = bestAskRaw == Integer.MAX_VALUE ? Integer.MIN_VALUE : bestAskRaw;
                    decisionTelemetry.recordSweepBlockDetails(cluster.sellAggressor, low, high,
                            cluster != null ? cluster.endPrice : Integer.MIN_VALUE,
                            domSide, domPrice, impactProximityTicks, bestBid, bestAsk,
                            expectedSideEndZ, oppositeSideEndZ, subCheck);
                    int diffTicks = (domPrice != Integer.MIN_VALUE && cluster != null)
                            ? Math.abs(domPrice - cluster.endPrice) : -1;
                    com.asd.v12_2.core.exec.GlobalTradingLock.log(String.format(
                            "[ASD][BLOCKED_SWEEP_NOT_INTO_ABS] dominantAbsSide=%s dominantAbsPrice=%d sweepSide=%s sweepMin=%d sweepMax=%d sweepEnd=%d diffTicks=%d subCheck=%s",
                            domSide == Layouts.SIDE_BID ? "BID" : (domSide == Layouts.SIDE_ASK ? "ASK" : "?"),
                            domPrice,
                            cluster.sellAggressor ? "SELL" : "BUY",
                            cluster != null ? Math.min(cluster.minPrice, cluster.maxPrice) : 0,
                            cluster != null ? Math.max(cluster.minPrice, cluster.maxPrice) : 0,
                            cluster != null ? cluster.endPrice : 0,
                            diffTicks,
                            subCheck != null ? subCheck : "unknown"));
                    logDecisionDebug(logDebug, cluster, "BLOCKED_SWEEP_NOT_INTO_ABS");
                    publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs,
                            !cluster.sellAggressor, cluster.endPrice, Math.max(1, orderQty),
                            DecisionTelemetry.Reason.BLOCKED_SWEEP_NOT_INTO_ABS, Double.NaN, Double.NaN);
                } else {
                    decisionTelemetry.recordAbsorptionFailReason(whyFail);
                    if (isStrictBaselineAdmissionPath(admissionPath)) {
                        decisionTelemetry.recordStrictAbsorptionFailure(whyFail, hasLevelAtSweep);
                    }
                    decisionTelemetry.recordSweepMetrics(features.zSweep, cluster.levelsCleared,
                            sweepAbsorptionZ, sweepAbsorptionPrice, false,
                            rawSweepDurationNs, effectiveSweepDurationNs, replaySparseBridgeCount,
                            replayAdjacentComposeCount);
                    int scoreBelowAnchorPrice = cluster != null ? cluster.endPrice : Integer.MIN_VALUE;
                    if ("score_below".equals(whyFail)
                            && shouldSuppressRepeatedScoreBelow(cluster, scoreBelowAnchorPrice, localNowNs)) {
                        decisionTelemetry.onSuppressedScoreBelowRearm();
                        logDecisionDebug(logDebug, cluster, "SUPPRESSED_SCORE_BELOW_REARM");
                        return;
                    }
                    if ("score_below".equals(whyFail)) {
                        rememberScoreBelowRearm(cluster, scoreBelowAnchorPrice, localNowNs);
                    }
                    decisionTelemetry.onBlockedNoAbsorption(admissionPath, telemetryPlaybook(features));
                    int noAbsPrice = sweepSnapshot != null ? sweepSnapshot.dominantPrice : absorptionPrice;
                    logNoAbsorptionDiagnostic(dominantStrengthAtSweep, noAbsPrice, cluster,
                            expectedSideEndZ, oppositeSideEndZ, localNowNs);
                    logDecisionDebug(logDebug, cluster, "BLOCKED_NO_ABSORPTION");
                    publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs,
                            !cluster.sellAggressor, cluster.endPrice, Math.max(1, orderQty),
                            DecisionTelemetry.Reason.BLOCKED_NO_ABSORPTION, Double.NaN, Double.NaN);
                }
                return;
            }
        }
        decisionTelemetry.recordSweepMetrics(features.zSweep, cluster.levelsCleared,
                sweepAbsorptionZ, sweepAbsorptionPrice, true,
                rawSweepDurationNs, effectiveSweepDurationNs, replaySparseBridgeCount,
                replayAdjacentComposeCount);
        if (isStrictBaselineAdmissionPath(admissionPath)) {
            decisionTelemetry.onStrictSweepIntoAbsPassed();
        }
        decisionTelemetry.onSweepIntoAbsorption();
        if (smokeTestMode) {
            logSmoke(String.format(
                    "[ASD][SMOKE] WOULD_SWEEP_INTO_ABSORPTION dir=%s levelsCleared=%d zSweep=%.3f zAbs=%.3f "
                            + "impactProximityTicks=%d endPrice=%d absorptionPrice=%d",
                    cluster.sellAggressor ? "SELL" : "BUY",
                    cluster.levelsCleared,
                    features != null ? features.zSweep : 0.0,
                    features != null ? features.zAbsorption : 0.0,
                    impactProximityTicks,
                    cluster.endPrice,
                    absorptionPrice));
        }
        StrategyFsm.State currentState = fsm.state();
        if (currentState != StrategyFsm.State.WATCHING && currentState != StrategyFsm.State.IDLE) {
            if (currentState == StrategyFsm.State.COOLDOWN) {
                decisionTelemetry.onBlockedInCooldown();
                logDecisionDebug(logDebug, cluster, "BLOCKED_COOLDOWN");
                publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                        cluster.endPrice, Math.max(1, orderQty), DecisionTelemetry.Reason.BLOCKED_IN_COOLDOWN,
                        Double.NaN, Double.NaN);
            } else if (currentState == StrategyFsm.State.HALT) {
                decisionTelemetry.onBlockedRiskHalt();
                logDecisionDebug(logDebug, cluster, "BLOCKED_RISK_HALT");
                publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                        cluster.endPrice, Math.max(1, orderQty), DecisionTelemetry.Reason.BLOCKED_RISK_HALT,
                        Double.NaN, Double.NaN);
            } else if (currentState == StrategyFsm.State.IN_TRADE) {
                decisionTelemetry.onBlockedPositionNotFlat();
                logDecisionDebug(logDebug, cluster, "BLOCKED_POSITION_NOT_FLAT");
                publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                        cluster.endPrice, Math.max(1, orderQty),
                        DecisionTelemetry.Reason.BLOCKED_POSITION_NOT_FLAT, Double.NaN, Double.NaN);
            } else {
                decisionTelemetry.onBlockedPendingEntry();
                logDecisionDebug(logDebug, cluster, "BLOCKED_PENDING_ENTRY_" + currentState);
                publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                        cluster.endPrice, Math.max(1, orderQty),
                        DecisionTelemetry.Reason.BLOCKED_PENDING_ENTRY, Double.NaN, Double.NaN);
            }
            return;
        }
        if (currentState == StrategyFsm.State.IDLE) {
            fsm.forceState(StrategyFsm.State.WATCHING);
        }
        long sessionNowNs = timeSource.nowSessionNs();
        long gateNowNs = sessionNowNs > 0L ? sessionNowNs : signalNowNs;
        if (gates != null && !gates.allowEntries(gateNowNs)) {
            decisionTelemetry.onBlockedSessionGate();
            logDecisionDebug(logDebug, cluster, "BLOCKED_SESSION_GATE");
            publishSelectionDecision(SelectionDecisionEvent.Decision.NO_TRADE, localNowNs, !cluster.sellAggressor,
                    cluster.endPrice, Math.max(1, orderQty), DecisionTelemetry.Reason.BLOCKED_SESSION_GATE,
                    Double.NaN, Double.NaN);
            return;
        }

        int qty = Math.max(1, orderQty);
        int queueAheadBid = book.depthAt(true, cluster.endPrice);
        int queueAheadAsk = book.depthAt(false, cluster.endPrice);
        int bid = book.bestBid();
        int ask = book.bestAsk();
        int spreadTicksAtSignal = (bid != Integer.MIN_VALUE && ask != Integer.MAX_VALUE && ask >= bid) ? ask - bid : 0;

        decisionTelemetry.onFsmArmed();
        logDecisionDebug(logDebug, cluster, "ARMED");
        if (smokeTestMode) {
            logSmoke(String.format(
                    "[ASD][SMOKE] WOULD_ARM dir=%s price=%d qty=%d spreadTicks=%d queueAheadBid=%d queueAheadAsk=%d "
                            + "zSweep=%.3f zAbs=%.3f",
                    cluster.sellAggressor ? "SELL" : "BUY",
                    cluster.endPrice,
                    qty,
                    spreadTicksAtSignal,
                    queueAheadBid,
                    queueAheadAsk,
                    features != null ? features.zSweep : 0.0,
                    features != null ? features.zAbsorption : 0.0));
        }
        boolean sweepIsBuy = !cluster.sellAggressor;
        AsdSignalEngine.SweepIntoSnapshotView armedSweepSnapshot =
                signals != null ? signals.sweepIntoSnapshot(cluster) : null;
        byte armedAbsSide = armedSweepSnapshot != null ? armedSweepSnapshot.dominantSide
                : (signals != null ? signals.absorptionSide() : Layouts.SIDE_UNKNOWN);
        int armedAbsPrice = armedSweepSnapshot != null ? armedSweepSnapshot.dominantPrice
                : (signals != null ? signals.absorptionPrice() : Integer.MIN_VALUE);
        double armedAbsZ = armedSweepSnapshot != null ? armedSweepSnapshot.dominantStrength
                : (features != null ? features.zAbsorption : Double.NaN);
        if (armedAbsSide == Layouts.SIDE_UNKNOWN && signals != null) {
            armedAbsSide = signals.absorptionSide();
        }
        if (armedAbsPrice == Integer.MIN_VALUE && signals != null) {
            armedAbsPrice = signals.absorptionPrice();
        }
        if (Double.isNaN(armedAbsZ) && features != null) {
            armedAbsZ = features.zAbsorption;
        }
        fsm.rememberPendingValidationSnapshot(features);
        fsm.armDeferred(sweepIsBuy, cluster.endPrice, qty, null, queueAheadBid, queueAheadAsk,
                spreadTicksAtSignal, 0L, localNowNs, distributionWindowNs, armedAbsPrice, bid, ask,
                armedAbsZ,
                features != null ? features.zSweep : Double.NaN,
                admissionPath);
        virtualOrderCount++;

        signals.beginDistribution(cluster, armedAbsSide, armedAbsPrice);
    }

    private long resolveSignalTimeNs(long exchTs, long localTs) {
        long localNow = localTs;
        if (localNow <= 0L) {
            localNow = timeSource.nowLocalNs();
        }
        if (exchTs > 0L) {
            lastSignalExchNs = exchTs;
            if (localNow > 0L) {
                lastExchLocalOffsetNs = exchTs - localNow;
            }
        }
        long candidate;
        if (signalTimebase == SignalTimebase.EXCHANGE) {
            if (exchTs > 0L) {
                candidate = exchTs;
            } else if (lastSignalExchNs > 0L && localNow > 0L) {
                candidate = localNow + lastExchLocalOffsetNs;
            } else if (lastSignalExchNs > 0L) {
                candidate = lastSignalExchNs;
            } else {
                candidate = localNow;
            }
        } else {
            candidate = localNow > 0L ? localNow : exchTs;
        }
        if (candidate <= 0L) {
            return candidate;
        }
        if (lastSignalTimeNs != 0L && candidate < lastSignalTimeNs) {
            if (allowReplayTimestampRewind) {
                handleSignalTimeRewind(lastSignalTimeNs, candidate, localNow);
            } else {
                candidate = lastSignalTimeNs;
            }
        }
        lastSignalTimeNs = candidate;
        return candidate;
    }

    private boolean shouldSuppressRepeatedScoreBelow(SweepClusterer.Cluster cluster, int anchorPrice, long nowNs) {
        if (cluster == null || nowNs <= 0L) {
            return false;
        }
        int candidatePrice = resolveSweepSuppressionAnchorPrice(cluster, anchorPrice);
        if (shouldSuppressParkedSweepZone(!cluster.sellAggressor, candidatePrice, nowNs,
                PARKED_SWEEP_ZONE_STRONG_REFRESH_NS, true)) {
            return true;
        }
        if (scoreBelowRearmSuppressionUntilNs <= 0L || nowNs >= scoreBelowRearmSuppressionUntilNs) {
            return false;
        }
        return scoreBelowRearmSuppressionSweepIsBuy == !cluster.sellAggressor
                && scoreBelowRearmSuppressionEndPrice != Integer.MIN_VALUE
                && candidatePrice != Integer.MIN_VALUE
                && Math.abs(scoreBelowRearmSuppressionEndPrice - candidatePrice)
                <= SCORE_BELOW_REARM_PRICE_TOLERANCE_TICKS;
    }

    private void rememberScoreBelowRearm(SweepClusterer.Cluster cluster, int anchorPrice, long nowNs) {
        if (cluster == null || nowNs <= 0L) {
            return;
        }
        boolean sweepIsBuy = !cluster.sellAggressor;
        int candidatePrice = resolveSweepSuppressionAnchorPrice(cluster, anchorPrice);
        boolean sameZone = lastScoreBelowZonePrice != Integer.MIN_VALUE
                && candidatePrice != Integer.MIN_VALUE
                && lastScoreBelowZoneSweepIsBuy == sweepIsBuy
                && Math.abs(lastScoreBelowZonePrice - candidatePrice) <= SCORE_BELOW_REARM_PRICE_TOLERANCE_TICKS;
        boolean withinStreakWindow = lastScoreBelowZoneAtNs > 0L
                && nowNs - lastScoreBelowZoneAtNs <= SCORE_BELOW_REARM_STREAK_WINDOW_NS;
        if (sameZone && withinStreakWindow) {
            scoreBelowRearmSuppressionStreak = Math.min(scoreBelowRearmSuppressionStreak + 1, 8);
        } else {
            scoreBelowRearmSuppressionStreak = 1;
        }
        long durationNs = scoreBelowRearmSuppressionStreak >= 2
                ? SCORE_BELOW_REARM_SUPPRESSION_ESCALATED_NS
                : SCORE_BELOW_REARM_SUPPRESSION_NS;
        scoreBelowRearmSuppressionUntilNs = nowNs + durationNs;
        scoreBelowRearmSuppressionSweepIsBuy = sweepIsBuy;
        scoreBelowRearmSuppressionEndPrice = candidatePrice;
        lastScoreBelowZoneAtNs = nowNs;
        lastScoreBelowZoneSweepIsBuy = sweepIsBuy;
        lastScoreBelowZonePrice = candidatePrice;
        if (forceReplayMode || scoreBelowRearmSuppressionStreak >= 2) {
            rememberParkedSweepZone(sweepIsBuy, candidatePrice, nowNs, true);
        }
    }

    private boolean shouldSuppressRepeatedWrongSide(SweepClusterer.Cluster cluster, int anchorPrice, long nowNs) {
        if (cluster == null || nowNs <= 0L) {
            return false;
        }
        int candidatePrice = resolveSweepSuppressionAnchorPrice(cluster, anchorPrice);
        if (shouldSuppressParkedSweepZone(!cluster.sellAggressor, candidatePrice, nowNs,
                PARKED_SWEEP_ZONE_REFRESH_NS, false)) {
            return true;
        }
        if (wrongSideRearmSuppressionUntilNs <= 0L || nowNs >= wrongSideRearmSuppressionUntilNs) {
            return false;
        }
        return wrongSideRearmSuppressionSweepIsBuy == !cluster.sellAggressor
                && wrongSideRearmSuppressionEndPrice != Integer.MIN_VALUE
                && candidatePrice != Integer.MIN_VALUE
                && Math.abs(wrongSideRearmSuppressionEndPrice - candidatePrice)
                <= WRONG_SIDE_REARM_PRICE_TOLERANCE_TICKS;
    }

    private void rememberWrongSideRearm(SweepClusterer.Cluster cluster, int anchorPrice, long nowNs) {
        if (cluster == null || nowNs <= 0L) {
            return;
        }
        boolean sweepIsBuy = !cluster.sellAggressor;
        int candidatePrice = resolveSweepSuppressionAnchorPrice(cluster, anchorPrice);
        boolean sameZone = lastWrongSideZonePrice != Integer.MIN_VALUE
                && candidatePrice != Integer.MIN_VALUE
                && lastWrongSideZoneSweepIsBuy == sweepIsBuy
                && Math.abs(lastWrongSideZonePrice - candidatePrice) <= WRONG_SIDE_REARM_PRICE_TOLERANCE_TICKS;
        boolean withinStreakWindow = lastWrongSideZoneAtNs > 0L
                && nowNs - lastWrongSideZoneAtNs <= WRONG_SIDE_REARM_STREAK_WINDOW_NS;
        if (sameZone && withinStreakWindow) {
            wrongSideRearmSuppressionStreak = Math.min(wrongSideRearmSuppressionStreak + 1, 8);
        } else {
            wrongSideRearmSuppressionStreak = 1;
        }
        long durationNs = wrongSideRearmSuppressionStreak >= 2
                ? WRONG_SIDE_REARM_SUPPRESSION_ESCALATED_NS
                : WRONG_SIDE_REARM_SUPPRESSION_NS;
        wrongSideRearmSuppressionUntilNs = nowNs + durationNs;
        wrongSideRearmSuppressionSweepIsBuy = sweepIsBuy;
        wrongSideRearmSuppressionEndPrice = candidatePrice;
        lastWrongSideZoneAtNs = nowNs;
        lastWrongSideZoneSweepIsBuy = sweepIsBuy;
        lastWrongSideZonePrice = candidatePrice;
        if (forceReplayMode || wrongSideRearmSuppressionStreak >= 2) {
            rememberParkedSweepZone(sweepIsBuy, candidatePrice, nowNs, false);
        }
    }

    private boolean shouldSuppressRepeatedStale(SweepClusterer.Cluster cluster, int anchorPrice, long nowNs) {
        if (cluster == null || nowNs <= 0L) {
            return false;
        }
        int candidatePrice = resolveSweepSuppressionAnchorPrice(cluster, anchorPrice);
        if (shouldSuppressParkedSweepZone(!cluster.sellAggressor, candidatePrice, nowNs,
                PARKED_SWEEP_ZONE_STRONG_REFRESH_NS, true)) {
            return true;
        }
        if (staleRearmSuppressionUntilNs <= 0L || nowNs >= staleRearmSuppressionUntilNs) {
            return false;
        }
        return staleRearmSuppressionSweepIsBuy == !cluster.sellAggressor
                && staleRearmSuppressionEndPrice != Integer.MIN_VALUE
                && candidatePrice != Integer.MIN_VALUE
                && Math.abs(staleRearmSuppressionEndPrice - candidatePrice)
                <= STALE_REARM_PRICE_TOLERANCE_TICKS;
    }

    private void rememberStaleRearm(SweepClusterer.Cluster cluster, int anchorPrice, long nowNs) {
        if (cluster == null || nowNs <= 0L) {
            return;
        }
        boolean sweepIsBuy = !cluster.sellAggressor;
        int candidatePrice = resolveSweepSuppressionAnchorPrice(cluster, anchorPrice);
        boolean sameZone = lastStaleZonePrice != Integer.MIN_VALUE
                && candidatePrice != Integer.MIN_VALUE
                && lastStaleZoneSweepIsBuy == sweepIsBuy
                && Math.abs(lastStaleZonePrice - candidatePrice) <= STALE_REARM_PRICE_TOLERANCE_TICKS;
        boolean withinStreakWindow = lastStaleZoneAtNs > 0L
                && nowNs - lastStaleZoneAtNs <= STALE_REARM_STREAK_WINDOW_NS;
        if (sameZone && withinStreakWindow) {
            staleRearmSuppressionStreak = Math.min(staleRearmSuppressionStreak + 1, 8);
        } else {
            staleRearmSuppressionStreak = 1;
        }
        long durationNs = staleRearmSuppressionStreak >= 2
                ? STALE_REARM_SUPPRESSION_ESCALATED_NS
                : STALE_REARM_SUPPRESSION_NS;
        staleRearmSuppressionUntilNs = nowNs + durationNs;
        staleRearmSuppressionSweepIsBuy = sweepIsBuy;
        staleRearmSuppressionEndPrice = candidatePrice;
        lastStaleZoneAtNs = nowNs;
        lastStaleZoneSweepIsBuy = sweepIsBuy;
        lastStaleZonePrice = candidatePrice;
        if (forceReplayMode || staleRearmSuppressionStreak >= 2) {
            rememberParkedSweepZone(sweepIsBuy, candidatePrice, nowNs, true);
        }
    }

    private boolean shouldSuppressParkedSweepZone(boolean sweepIsBuy, int candidatePrice, long nowNs,
                                                  long desiredRefreshNs, boolean strongReason) {
        clearExpiredParkedSweepZone(nowNs);
        releaseParkedSweepZoneIfMoved(sweepIsBuy, candidatePrice);
        int priceToleranceTicks = forceReplayMode
                ? PARKED_SWEEP_ZONE_MAJOR_SHIFT_TICKS
                : PARKED_SWEEP_ZONE_PRICE_TOLERANCE_TICKS;
        boolean hit = parkedSweepZoneUntilNs > 0L
                && nowNs > 0L
                && nowNs < parkedSweepZoneUntilNs
                && (forceReplayMode || parkedSweepZoneSweepIsBuy == sweepIsBuy)
                && parkedSweepZonePrice != Integer.MIN_VALUE
                && candidatePrice != Integer.MIN_VALUE
                && Math.abs(parkedSweepZonePrice - candidatePrice) <= priceToleranceTicks;
        if (hit) {
            decisionTelemetry.onParkedZoneHit();
            maybeExtendParkedSweepZone(nowNs, desiredRefreshNs, strongReason);
        }
        return hit;
    }

    private void rememberParkedSweepZone(boolean sweepIsBuy, int candidatePrice, long nowNs,
                                         boolean strongReason) {
        if (candidatePrice == Integer.MIN_VALUE || nowNs <= 0L) {
            return;
        }
        boolean sameZone = lastParkedSweepZonePrice != Integer.MIN_VALUE
                && lastParkedSweepZoneSweepIsBuy == sweepIsBuy
                && Math.abs(lastParkedSweepZonePrice - candidatePrice) <= PARKED_SWEEP_ZONE_PRICE_TOLERANCE_TICKS;
        boolean withinStreakWindow = lastParkedSweepZoneAtNs > 0L
                && nowNs - lastParkedSweepZoneAtNs <= PARKED_SWEEP_ZONE_STREAK_WINDOW_NS;
        if (sameZone && withinStreakWindow) {
            parkedSweepZoneStreak = Math.min(parkedSweepZoneStreak + 1, 8);
        } else {
            parkedSweepZoneStreak = 1;
        }
        long baseDurationNs = strongReason ? PARKED_SWEEP_ZONE_STRONG_NS : PARKED_SWEEP_ZONE_NS;
        long escalatedDurationNs = strongReason
                ? PARKED_SWEEP_ZONE_STRONG_ESCALATED_NS
                : PARKED_SWEEP_ZONE_ESCALATED_NS;
        long durationNs = parkedSweepZoneStreak >= 2 ? escalatedDurationNs : baseDurationNs;
        parkedSweepZoneUntilNs = nowNs + durationNs;
        parkedSweepZoneSweepIsBuy = sweepIsBuy;
        parkedSweepZonePrice = candidatePrice;
        lastParkedSweepZoneAtNs = nowNs;
        lastParkedSweepZoneSweepIsBuy = sweepIsBuy;
        lastParkedSweepZonePrice = candidatePrice;
        if (strongReason) {
            decisionTelemetry.onParkedZoneStrongDurationApplied();
        }
    }

    private void maybeExtendParkedSweepZone(long nowNs, long desiredRefreshNs, boolean strongReason) {
        if (parkedSweepZoneUntilNs <= 0L || nowNs <= 0L || desiredRefreshNs <= 0L) {
            return;
        }
        long remainingNs = parkedSweepZoneUntilNs - nowNs;
        if (remainingNs >= desiredRefreshNs) {
            return;
        }
        long candidateUntilNs = nowNs + desiredRefreshNs;
        long maxUntilNs = nowNs + PARKED_SWEEP_ZONE_MAX_NS;
        long extendedUntilNs = Math.min(candidateUntilNs, maxUntilNs);
        if (extendedUntilNs <= parkedSweepZoneUntilNs) {
            return;
        }
        parkedSweepZoneUntilNs = extendedUntilNs;
        decisionTelemetry.onParkedZoneExtendedOnHit();
        if (strongReason) {
            decisionTelemetry.onParkedZoneStrongDurationApplied();
        }
    }

    private void clearExpiredParkedSweepZone(long nowNs) {
        if (parkedSweepZoneUntilNs <= 0L || nowNs <= 0L || nowNs < parkedSweepZoneUntilNs) {
            return;
        }
        parkedSweepZoneUntilNs = 0L;
        parkedSweepZonePrice = Integer.MIN_VALUE;
        decisionTelemetry.onParkedZoneReleasedByExpiry();
    }

    private void releaseParkedSweepZoneIfMoved(boolean sweepIsBuy, int candidatePrice) {
        if (parkedSweepZoneUntilNs <= 0L || parkedSweepZonePrice == Integer.MIN_VALUE
                || candidatePrice == Integer.MIN_VALUE) {
            return;
        }
        int deltaTicks = Math.abs(parkedSweepZonePrice - candidatePrice);
        if (forceReplayMode) {
            if (parkedSweepZoneSweepIsBuy != sweepIsBuy
                    && deltaTicks <= PARKED_SWEEP_ZONE_MAJOR_SHIFT_TICKS) {
                decisionTelemetry.onParkedZoneMinorAnchorDriftIgnored();
                return;
            }
            if (deltaTicks <= PARKED_SWEEP_ZONE_MAJOR_SHIFT_TICKS) {
                if (deltaTicks > PARKED_SWEEP_ZONE_PRICE_TOLERANCE_TICKS) {
                    decisionTelemetry.onParkedZoneMinorAnchorDriftIgnored();
                }
                return;
            }
        }
        if (parkedSweepZoneSweepIsBuy != sweepIsBuy) {
            parkedSweepZoneUntilNs = 0L;
            parkedSweepZonePrice = Integer.MIN_VALUE;
            decisionTelemetry.onParkedZoneReleasedByAnchorShift();
            decisionTelemetry.onParkedZoneReleasedByMajorAnchorShift();
            return;
        }
        if (deltaTicks <= PARKED_SWEEP_ZONE_PRICE_TOLERANCE_TICKS) {
            return;
        }
        parkedSweepZoneUntilNs = 0L;
        parkedSweepZonePrice = Integer.MIN_VALUE;
        decisionTelemetry.onParkedZoneReleasedByDelta();
        decisionTelemetry.onParkedZoneReleasedByMajorAnchorShift();
    }

    private int resolveSweepSuppressionAnchorPrice(SweepClusterer.Cluster cluster, int anchorPrice) {
        if (cluster != null && cluster.endPrice != Integer.MIN_VALUE) {
            return cluster.endPrice;
        }
        if (anchorPrice != Integer.MIN_VALUE) {
            return anchorPrice;
        }
        return cluster != null ? cluster.endPrice : Integer.MIN_VALUE;
    }

    private void publishBboIfChanged(long localTs, long exchTs, String source) {
        if (book == null) {
            return;
        }
        int bestBid = book.bestBid();
        int bestAsk = book.bestAsk();
        if (bestBid == lastPublishedBestBid && bestAsk == lastPublishedBestAsk) {
            return;
        }
        lastPublishedBestBid = bestBid;
        lastPublishedBestAsk = bestAsk;
        internalEventJournal.onBboUpdate(localTs, exchTs, bestBid, bestAsk, source);
    }

    private void publishSelectionDecision(SelectionDecisionEvent.Decision decision, long localTs, boolean isBuy,
                                          int priceTick, int size, DecisionTelemetry.Reason reason,
                                          double pDir, double pFill) {
        internalEventJournal.onSelectionDecision(decision, localTs, isBuy, priceTick, size,
                decision == SelectionDecisionEvent.Decision.NO_TRADE
                        ? DecisionTelemetry.toSpecBlockReasonCode(reason)
                        : null,
                pDir, pFill);
    }

    private int toPriceTicks(double price) {
        if (!(price > 0.0) || !(tickSize > 0.0)) {
            return 0;
        }
        return (int) Math.round(price / tickSize);
    }

    private void handleSignalTimeRewind(long previousNs, long nowNs, long localNow) {
        resetSignals();
        if (!forceReplayMode) {
            if (localNow > 0L) {
                fsm.reset(localNow);
            } else {
                fsm.reset();
            }
        }
        if (reloadRequester != null) {
            reloadRequester.run();
        }
    }

    private boolean shouldLogDecisionDebug() {
        if (debugDecisionSamplesRemaining <= 0) {
            return false;
        }
        int count = debugDecisionSampleCounter++;
        return (count % debugDecisionSampleRate) == 0;
    }

    /**
     * One-line absorption gate debug for DIAG: mode, side, price, dominant age, raw current score,
     * sticky gate score, peak score, and fail reason.
     */
    public String getAbsorptionGateDebug(long nowNs) {
        if (signals == null) {
            return "absGate absMode=unknown absSide=? absPrice=NA lastPromotedTs=0 absAgeMs=-1 "
                    + "absScoreCurrent=0.000 absScoreGate=0.000 absScorePeak=0.000 absPass=false whyAbsFail=no_signals";
        }
        // Use the last signal timeline by default so dominant age is computed in the same clock domain
        // as absorption promotion and sweep clustering.
        long refNow = nowNs > 0L ? nowNs : lastSignalNowNs;
        if (refNow <= 0L) {
            long sessionNow = timeSource.nowSessionNs();
            refNow = sessionNow > 0L ? sessionNow : timeSource.nowLocalNs();
        }
        long lastNs = signals.absorptionDominantLastNs();
        long absAgeMs = (refNow > 0L && lastNs > 0L) ? (refNow - lastNs) / 1_000_000L : -1L;
        double absScoreCurrent = signals.absorptionCurrentStrength();
        double absScoreGate = signals.absorptionStrength();
        double absScorePeak = signals.absorptionDominantPeakStrength();
        boolean hasLevel = signals.absorptionHasLevel();
        boolean absPass = hasLevel && absScoreGate >= zAbsMin;
        String absMode = String.valueOf(signals.effectiveAbsorptionMode());
        String absSide = formatAbsorptionSide(signals.absorptionSide());
        String absPrice = signals.absorptionPrice() == Integer.MIN_VALUE
                ? "NA"
                : Integer.toString(signals.absorptionPrice());
        String why = decisionTelemetry != null ? decisionTelemetry.lastAbsorptionFailReason() : null;
        if (why == null) {
            why = absPass ? "ok" : (hasLevel ? "not_in_range" : "no_level");
        }
        return String.format("absGate absMode=%s absSide=%s absPrice=%s lastPromotedTs=%d absAgeMs=%d "
                        + "absScoreCurrent=%.3f absScoreGate=%.3f absScorePeak=%.3f absPass=%s whyAbsFail=%s",
                absMode, absSide, absPrice, lastNs, absAgeMs, absScoreCurrent, absScoreGate, absScorePeak,
                absPass, why != null ? why : "unknown");
    }

    public String getLastSweepBlockDebug() {
        if (decisionTelemetry == null || !decisionTelemetry.hasSweepBlockDetails()) {
            return "";
        }
        return String.format("sweepBlock sweepSide=%s expectedAbsSide=%s dominantSide=%s dominantPrice=%s "
                        + "sweepMin=%s sweepMax=%s sweepEnd=%s diffTicks=%s inRange=%s withinProximity=%s "
                        + "impactProximityTicks=%s directionOk=%s bestBid=%s bestAsk=%s expectedSideEndZ=%.3f "
                        + "oppositeSideEndZ=%.3f subCheck=%s",
                decisionTelemetry.lastBlockedSweepSide(),
                decisionTelemetry.lastBlockedSweepExpectedAbsorptionSide(),
                decisionTelemetry.lastBlockedSweepDominantSide(),
                formatDebugInt(decisionTelemetry.lastBlockedSweepDominantPrice()),
                formatDebugInt(decisionTelemetry.lastBlockedSweepMinPrice()),
                formatDebugInt(decisionTelemetry.lastBlockedSweepMaxPrice()),
                formatDebugInt(decisionTelemetry.lastBlockedSweepEndPrice()),
                formatDebugInt(decisionTelemetry.lastBlockedSweepDiffTicks()),
                formatDebugBool(decisionTelemetry.lastBlockedSweepInRange()),
                formatDebugBool(decisionTelemetry.lastBlockedSweepWithinProximity()),
                formatDebugInt(decisionTelemetry.lastBlockedSweepImpactProximityTicks()),
                formatDebugBool(decisionTelemetry.lastBlockedSweepDirectionOk()),
                formatDebugInt(decisionTelemetry.lastBlockedSweepBestBid()),
                formatDebugInt(decisionTelemetry.lastBlockedSweepBestAsk()),
                decisionTelemetry.lastBlockedSweepExpectedSideEndZ(),
                decisionTelemetry.lastBlockedSweepOppositeSideEndZ(),
                decisionTelemetry.lastBlockedSweepSubCheck());
    }

    public String getLastDistributionDebug() {
        AsdSignalEngine.DistributionSnapshotView snapshot = signals != null ? signals.distributionSnapshot() : null;
        if (snapshot != null) {
            return String.format("distDebug playbook=%.1f conf=%.3f completed=%s noneReason=%s refDeltaTicks=%.3f "
                            + "ft=%.3f mae=%.3f rr=%.3f dCont=%.3f dRev=%.3f",
                    snapshot.playbook,
                    snapshot.playbookConfidence,
                    snapshot.completed,
                    snapshot.noneReason != null ? snapshot.noneReason : FeatureSet.DistributionNoneReason.NONE,
                    snapshot.referenceDeltaTicks,
                    snapshot.followThroughTicks,
                    snapshot.maxAdverseExcursionTicks,
                    snapshot.retraceRatio,
                    snapshot.continuationScore,
                    snapshot.reversalScore);
        }
        if (features == null) {
            return "";
        }
        return String.format("distDebug playbook=%.1f conf=%.3f completed=%s noneReason=%s refDeltaTicks=%.3f "
                        + "ft=%.3f mae=%.3f rr=%.3f dCont=%.3f dRev=%.3f",
                features.distPlaybook,
                features.distPlaybookConfidence,
                features.distCompleted,
                features.distNoneReason != null ? features.distNoneReason : FeatureSet.DistributionNoneReason.NONE,
                features.distReferenceDeltaTicks,
                features.distFollowThroughTicks,
                features.distMaxAdverseExcursionTicks,
                features.distRetraceRatio,
                features.distContinuationScore,
                features.distReversalScore);
    }

    private static String formatAbsorptionSide(byte side) {
        if (side == Layouts.SIDE_BID) {
            return "BID";
        }
        if (side == Layouts.SIDE_ASK) {
            return "ASK";
        }
        return "?";
    }

    private static String formatDebugInt(int value) {
        return value == Integer.MIN_VALUE ? "NA" : Integer.toString(value);
    }

    private static String formatDebugBool(byte value) {
        if (value > 0) {
            return "true";
        }
        if (value == 0) {
            return "false";
        }
        return "unknown";
    }

    private String classifyAbsorptionFailReason(double zAbsorption, double dominantStrengthAtSweep,
                                                boolean hasLevel, String subCheck,
                                                double expectedSideEndZ, double oppositeSideEndZ) {
        double strongestEndTouchZ = Math.max(expectedSideEndZ, oppositeSideEndZ);
        if (!hasLevel) {
            return strongestEndTouchZ > 0.0 ? "score_below" : "no_level";
        }
        // Keep no-absorption truth local to the armed sweep end-touch snapshot.
        // Global/live dominant strength can drift after the sweep and should not
        // turn a locally-qualified setup into score_below during deferred handling.
        if (strongestEndTouchZ < zAbsMin) {
            return "score_below";
        }
        if (subCheck == null || subCheck.isBlank()) {
            return "not_in_range";
        }
        return subCheck;
    }

    private boolean isNearThresholdAbsorptionShortfallReason(String reason) {
        return "score_below".equals(reason);
    }

    private boolean isSweepIntoAbsorptionFailReason(String reason) {
        return "wrong_side".equals(reason) || "not_in_range".equals(reason) || "stale".equals(reason);
    }

    /** When BLOCKED_NO_ABSORPTION: log root-cause so triage can tell "no absorption promoted" vs "threshold too high" vs "promotion bug". */
    private void logNoAbsorptionDiagnostic(double zAbsorption, int absorptionPrice, SweepClusterer.Cluster cluster,
                                           double expectedSideEndZ, double oppositeSideEndZ, long nowNs) {
        boolean hasLevel = signals != null && signals.absorptionHasLevel();
        long dominantLastNs = signals != null ? signals.absorptionDominantLastNs() : 0L;
        long dominantAgeMs = (nowNs > 0L && dominantLastNs > 0L) ? (nowNs - dominantLastNs) / 1_000_000L : -1L;
        int sweepEndPrice = cluster != null ? cluster.endPrice : Integer.MIN_VALUE;
        double strongestEndTouchZ = Math.max(expectedSideEndZ, oppositeSideEndZ);
        com.asd.v12_2.core.exec.GlobalTradingLock.log(String.format(
                "[ASD][NO_ABSORPTION] zAbsorption=%.4f zAbsMin=%.4f absorptionPrice=%d trackerHasLevel=%s "
                        + "dominantAgeMs=%d sweepEndPrice=%d expectedSideEndZ=%.4f oppositeSideEndZ=%.4f strongestEndTouchZ=%.4f",
                zAbsorption, zAbsMin, absorptionPrice, hasLevel, dominantAgeMs,
                sweepEndPrice, expectedSideEndZ, oppositeSideEndZ, strongestEndTouchZ));
    }

    private void logDecisionDebug(boolean logThis, SweepClusterer.Cluster cluster, String reason) {
        if (!logThis || cluster == null) {
            return;
        }
        if (!DEBUG && debugDecisionSamplesRemaining <= 0) {
            return;
        }
        if (debugDecisionSamplesRemaining > 0) {
            debugDecisionSamplesRemaining--;
        }
        int absorptionPrice = signals != null ? signals.absorptionPrice() : Integer.MIN_VALUE;
        double absorptionStrength = signals != null ? signals.absorptionStrength() : 0.0;
        double zAbsorption = features != null ? features.zAbsorption : 0.0;
        double zSweep = features != null ? features.zSweep : 0.0;
        String integrityState = integrity != null ? String.valueOf(integrity.state()) : "UNKNOWN";
        long rawDurationNs = clusterRawDurationNs(cluster);
        long effectiveDurationNs = clusterEffectiveDurationNs(cluster);
        StringBuilder sb = new StringBuilder(160);
        sb.append("[ASD][DECISION] totalVol=").append(cluster.totalVolume)
                .append(" levelsCleared=").append(cluster.levelsCleared)
                .append(" rawDurationMs=").append(rawDurationNs / 1_000_000L)
                .append(" effectiveDurationMs=").append(effectiveDurationNs / 1_000_000L)
                .append(" replaySparseBridges=").append(Math.max(0, cluster.replaySparseBridgeCount))
                .append(" replayAdjacentComposes=").append(Math.max(0, cluster.replayAdjacentComposeCount))
                .append(" zSweep=").append(zSweep)
                .append(" sweepMinLevels=").append(sweepMinLevels)
                .append(" zSweepMin=").append(zSweepMin)
                .append(" endPrice=").append(cluster.endPrice)
                .append(" absorptionPrice=").append(absorptionPrice)
                .append(" absorptionZ=").append(zAbsorption)
                .append(" absorptionStrength=").append(absorptionStrength)
                .append(" impactProximityTicks=").append(impactProximityTicks)
                .append(" integrity=").append(integrityState)
                .append(" reason=").append(reason);
        System.out.println(sb.toString());
    }

    private long clusterRawDurationNs(SweepClusterer.Cluster cluster) {
        if (cluster == null) {
            return -1L;
        }
        return Math.max(1L, cluster.endNs - cluster.startNs);
    }

    private long clusterEffectiveDurationNs(SweepClusterer.Cluster cluster) {
        if (cluster == null) {
            return -1L;
        }
        long rawDurationNs = clusterRawDurationNs(cluster);
        if ((cluster.replaySparseBridgeCount > 0 || cluster.replayAdjacentComposeCount > 0)
                && cluster.effectiveDurationNs > 0L) {
            return Math.max(1L, cluster.effectiveDurationNs);
        }
        return rawDurationNs;
    }

    private boolean hasReplayWindowArtifacts(SweepClusterer.Cluster cluster) {
        return forceReplayMode
                && cluster != null
                && (cluster.replaySparseBridgeCount > 0 || cluster.replayAdjacentComposeCount > 0);
    }

    private boolean isReplaySparseArtifactCluster(SweepClusterer.Cluster cluster) {
        return forceReplayMode
                && cluster != null
                && cluster.replaySparseBridgeCount > 0
                && cluster.replayAdjacentComposeCount <= 0;
    }

    private DecisionTelemetry.AdmissionPath classifyReplayBaseAdmissionPath(SweepClusterer.Cluster cluster) {
        if (!forceReplayMode || cluster == null) {
            return DecisionTelemetry.AdmissionPath.STRICT;
        }
        if (replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY) {
            return DecisionTelemetry.AdmissionPath.STRICT;
        }
        if (cluster.replayAdjacentComposeCount > 0) {
            return DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP;
        }
        if (cluster.replaySparseBridgeCount > 0) {
            return DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP;
        }
        return DecisionTelemetry.AdmissionPath.STRICT;
    }

    private static boolean isStrictBaselineAdmissionPath(DecisionTelemetry.AdmissionPath admissionPath) {
        return admissionPath == null
                || admissionPath == DecisionTelemetry.AdmissionPath.NONE
                || admissionPath == DecisionTelemetry.AdmissionPath.STRICT;
    }

    private long replaySweepWindowGraceNs(SweepClusterer.Cluster cluster) {
        if (replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY) {
            return 0L;
        }
        if (!hasReplayWindowArtifacts(cluster) || sweepWindowNs <= 0L) {
            return 0L;
        }
        long savedGapNs = Math.max(0L, cluster.replaySparseGapSavedNs) + Math.max(0L, cluster.replayAdjacentGapNs);
        long countGraceNs = (long) Math.max(0, cluster.replaySparseBridgeCount) * REPLAY_SWEEP_WINDOW_GRACE_PER_SPARSE_BRIDGE_NS
                + (long) Math.max(0, cluster.replayAdjacentComposeCount) * REPLAY_SWEEP_WINDOW_GRACE_PER_ADJACENT_COMPOSE_NS;
        long computedGraceNs = (savedGapNs / 4L) + countGraceNs;
        long maxGraceNs = Math.min(REPLAY_SWEEP_WINDOW_GRACE_MAX_NS, Math.max(REPLAY_SWEEP_WINDOW_GRACE_MIN_NS, sweepWindowNs / 2L));
        return Math.max(0L, Math.min(maxGraceNs, computedGraceNs));
    }

    private long replaySweepWindowSoftContinuationBudgetNs(SweepClusterer.Cluster cluster) {
        if (replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY) {
            return 0L;
        }
        if (!hasReplayWindowArtifacts(cluster) || sweepWindowNs <= 0L) {
            return 0L;
        }
        long savedGapNs = Math.max(0L, cluster.replaySparseGapSavedNs) + Math.max(0L, cluster.replayAdjacentGapNs);
        long countBudgetNs = (long) Math.max(0, cluster.replaySparseBridgeCount)
                * REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_PER_SPARSE_BRIDGE_NS
                + (long) Math.max(0, cluster.replayAdjacentComposeCount)
                * REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_PER_ADJACENT_COMPOSE_NS;
        long computedBudgetNs = (savedGapNs / 3L) + countBudgetNs;
        return Math.max(0L, Math.min(REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MAX_NS,
                Math.max(REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MIN_NS, computedBudgetNs)));
    }

    private long replayArtifactSoftContinuationBudgetNs(SweepClusterer.Cluster cluster) {
        if (replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY) {
            return 0L;
        }
        if (!isReplaySparseArtifactCluster(cluster) || sweepWindowNs <= 0L) {
            return 0L;
        }
        long savedGapNs = Math.max(0L, cluster.replaySparseGapSavedNs);
        long computedBudgetNs = (savedGapNs / 6L)
                + (long) Math.max(0, cluster.replaySparseBridgeCount)
                * REPLAY_SWEEP_WINDOW_ARTIFACT_SOFT_CONTINUATION_PER_SPARSE_BRIDGE_NS;
        return Math.max(REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MIN_NS,
                Math.min(REPLAY_SWEEP_WINDOW_ARTIFACT_SOFT_CONTINUATION_MAX_NS, computedBudgetNs));
    }

    private double replayArtifactSoftAbsorptionMin() {
        return Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_ARTIFACT_LOCAL_SUPPORT_MARGIN_Z,
                zAbsMin * REPLAY_SOFT_ABSORPTION_ARTIFACT_LOCAL_SUPPORT_RATIO);
    }

    private boolean isReplayLongVacuumCandidate(SweepClusterer.Cluster cluster) {
        if (!forceReplayMode || cluster == null || !cluster.sellAggressor || features == null) {
            return false;
        }
        boolean vacuumPlaybook = features.distPlaybook == 2.0 || features.distPlaybook == -1.0;
        if (!vacuumPlaybook || features.distPlaybookConfidence < distConfMin) {
            return false;
        }
        return features.distContinuationScore >= REPLAY_SOFT_ABSORPTION_LONG_VACUUM_CONTINUATION_SCORE
                && features.distContinuationScore
                >= features.distReversalScore + REPLAY_SOFT_ABSORPTION_LONG_VACUUM_CONTINUATION_EDGE
                && Math.abs(features.distReferenceDeltaTicks)
                >= REPLAY_SOFT_ABSORPTION_LONG_VACUUM_REFERENCE_DELTA_TICKS;
    }

    private boolean isReplayArtifactVacuumCandidate(SweepClusterer.Cluster cluster) {
        return isReplaySparseArtifactCluster(cluster) && isReplayLongVacuumCandidate(cluster);
    }

    private DecisionTelemetry.TelemetryPlaybook telemetryPlaybook(FeatureSet featureSet) {
        if (featureSet == null) {
            return DecisionTelemetry.TelemetryPlaybook.NONE;
        }
        if (featureSet.distPlaybook == 1.0) {
            return DecisionTelemetry.TelemetryPlaybook.FADE;
        }
        if (featureSet.distPlaybook == 2.0 || featureSet.distPlaybook == -1.0) {
            return DecisionTelemetry.TelemetryPlaybook.VACUUM;
        }
        return DecisionTelemetry.TelemetryPlaybook.NONE;
    }

    private boolean isReplayLongVacuumSupportSweep(SweepClusterer.Cluster cluster,
                                                   double expectedSideEndZ,
                                                   double oppositeSideEndZ,
                                                   double dominantStrengthAtSweep,
                                                   int dominantPriceAtSweep,
                                                   boolean hasLevelAtSweep,
                                                   double absSweepZ,
                                                   double denseCompositeSupportZ) {
        if (!isReplayLongVacuumCandidate(cluster)) {
            return false;
        }
        boolean dominantNearSweep = hasLevelAtSweep
                && dominantPriceAtSweep != Integer.MIN_VALUE
                && Math.abs(dominantPriceAtSweep - cluster.endPrice)
                <= Math.max(1, impactProximityTicks + REPLAY_SOFT_ABSORPTION_DOMINANT_NEAR_SWEEP_EXTRA_TICKS);
        double replayLongVacuumSupportFloor = Math.max(
                zAbsMin - REPLAY_SOFT_ABSORPTION_LONG_VACUUM_SUPPORT_MARGIN_Z,
                zAbsMin * REPLAY_SOFT_ABSORPTION_LONG_VACUUM_SUPPORT_RATIO);
        return absSweepZ >= REPLAY_SOFT_ABSORPTION_LONG_VACUUM_SWEEP_Z
                && expectedSideEndZ >= REPLAY_SOFT_ABSORPTION_LONG_VACUUM_EXPECTED_MIN_Z
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DENSE_OPPOSITE_TOLERANCE_Z >= oppositeSideEndZ
                && Math.max(denseCompositeSupportZ, dominantNearSweep ? dominantStrengthAtSweep : 0.0)
                >= replayLongVacuumSupportFloor;
    }

    private boolean isReplayLateSweepWindowCluster(SweepClusterer.Cluster cluster) {
        if (!hasReplayWindowArtifacts(cluster) || sweepWindowNs <= 0L) {
            return false;
        }
        long effectiveSweepWindowNs = sweepWindowNs + replaySweepWindowGraceNs(cluster);
        return clusterEffectiveDurationNs(cluster) > effectiveSweepWindowNs;
    }

    private boolean qualifiesReplayLateSweepWindowContinuation(SweepClusterer.Cluster cluster,
                                                              long effectiveSweepDurationNs,
                                                              long effectiveSweepWindowNs,
                                                              double sweepZ) {
        if (!forceReplayMode || cluster == null || effectiveSweepWindowNs <= 0L || !hasReplayWindowArtifacts(cluster)) {
            return false;
        }
        if (replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY) {
            return false;
        }
        long overshootNs = effectiveSweepDurationNs - effectiveSweepWindowNs;
        if (overshootNs <= 0L) {
            return false;
        }
        long softBudgetNs = replaySweepWindowSoftContinuationBudgetNs(cluster);
        if (isReplaySparseArtifactCluster(cluster)) {
            long artifactBudgetNs = replayArtifactSoftContinuationBudgetNs(cluster);
            if (artifactBudgetNs <= 0L) {
                return false;
            }
            softBudgetNs = Math.min(softBudgetNs, artifactBudgetNs);
        } else if (isReplayLongVacuumCandidate(cluster) && cluster.replayAdjacentComposeCount > 0) {
            softBudgetNs = Math.min(REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MAX_NS, softBudgetNs + 2_000_000L);
        }
        if (softBudgetNs <= 0L || overshootNs > softBudgetNs) {
            return false;
        }
        double effectiveSweepZ = !Double.isNaN(sweepZ) ? sweepZ : cluster.zSweep;
        double replaySoftMinZ = isReplaySparseArtifactCluster(cluster)
                ? Math.max(REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MIN_Z,
                REPLAY_SWEEP_WINDOW_ARTIFACT_SOFT_CONTINUATION_MIN_Z)
                : REPLAY_SWEEP_WINDOW_SOFT_CONTINUATION_MIN_Z;
        if (isReplayLongVacuumCandidate(cluster) && cluster.replayAdjacentComposeCount > 0) {
            replaySoftMinZ = Math.min(replaySoftMinZ, 1.05);
        }
        if (Math.abs(effectiveSweepZ) < replaySoftMinZ) {
            return false;
        }
        int replayMinLevels = cluster.replayAdjacentComposeCount > 0
                ? Math.max(1, sweepMinLevels)
                : Math.max(2, sweepMinLevels);
        if (isReplaySparseArtifactCluster(cluster)) {
            replayMinLevels = Math.max(2, sweepMinLevels + 1);
        }
        return cluster.levelsCleared >= replayMinLevels;
    }

    private DecisionTelemetry.AdmissionPath classifyReplayNearThresholdAbsorptionAdmissionPath(
            SweepClusterer.Cluster cluster,
            double expectedSideEndZ,
            double oppositeSideEndZ,
            double dominantStrengthAtSweep,
            int dominantPriceAtSweep,
            boolean hasLevelAtSweep) {
        if (!forceReplayMode || cluster == null) {
            return DecisionTelemetry.AdmissionPath.NONE;
        }
        boolean fullFidelityReplay = replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY;
        if (fullFidelityReplay) {
            return DecisionTelemetry.AdmissionPath.NONE;
        }
        boolean replaySparseArtifactCluster = isReplaySparseArtifactCluster(cluster);
        boolean replayComposedSweep = cluster.replayAdjacentComposeCount > 0;
        boolean replayLongVacuumCandidate = isReplayLongVacuumCandidate(cluster);
        boolean dominantNearSweep = hasLevelAtSweep
                && dominantPriceAtSweep != Integer.MIN_VALUE
                && Math.abs(dominantPriceAtSweep - cluster.endPrice)
                <= Math.max(1, impactProximityTicks + REPLAY_SOFT_ABSORPTION_DOMINANT_NEAR_SWEEP_EXTRA_TICKS);
        double localSupportZ = expectedSideEndZ;
        if (dominantNearSweep && dominantStrengthAtSweep > 0.0) {
            localSupportZ = Math.max(localSupportZ, dominantStrengthAtSweep);
        } else if (hasLevelAtSweep && dominantStrengthAtSweep > 0.0) {
            localSupportZ = Math.max(localSupportZ, Math.min(dominantStrengthAtSweep, zAbsMin));
        }
        double denseCompositeSupportZ = replayDenseCompositeSupportZ(expectedSideEndZ, oppositeSideEndZ,
                dominantStrengthAtSweep, hasLevelAtSweep);
        if (localSupportZ <= 0.0) {
            return DecisionTelemetry.AdmissionPath.NONE;
        }
        double sweepZ = features != null ? features.zSweep : cluster.zSweep;
        double absSweepZ = Math.abs(sweepZ);
        double replayArtifactSupportFloor = replayArtifactSoftAbsorptionMin();
        double replayDirectionalExpectedFloor = Math.max(
                zAbsMin - REPLAY_FULL_FIDELITY_DENSE_DIRECTIONAL_EXPECTED_MARGIN_Z,
                zAbsMin * REPLAY_FULL_FIDELITY_DENSE_DIRECTIONAL_EXPECTED_RATIO);
        double replayDirectionalSupportFloor = Math.max(
                zAbsMin - REPLAY_FULL_FIDELITY_DENSE_DIRECTIONAL_SUPPORT_MARGIN_Z,
                zAbsMin * REPLAY_FULL_FIDELITY_DENSE_DIRECTIONAL_SUPPORT_RATIO);
        double replayDenseCompositeSupportFloor = Math.max(
                zAbsMin - REPLAY_FULL_FIDELITY_DENSE_COMPOSITE_MARGIN_Z,
                zAbsMin * REPLAY_FULL_FIDELITY_DENSE_COMPOSITE_RATIO);
        boolean replayArtifactSweep = replaySparseArtifactCluster
                && absSweepZ >= REPLAY_SOFT_ABSORPTION_ARTIFACT_SWEEP_Z;
        boolean replayLateSweep = !replaySparseArtifactCluster && isReplayLateSweepWindowCluster(cluster);
        boolean strongDirectionalLocalSupport = expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DIRECTION_EPS
                >= oppositeSideEndZ + REPLAY_SOFT_ABSORPTION_DIRECTIONAL_EDGE_Z;
        boolean replayDirectionalTie = dominantNearSweep
                && !replaySparseArtifactCluster
                && (replayLateSweep || replayComposedSweep)
                && dominantStrengthAtSweep >= Math.max(localSupportZ, zAbsMin * REPLAY_SOFT_ABSORPTION_DOMINANT_TIE_RATIO)
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DIRECTIONAL_TIE_MARGIN_Z >= oppositeSideEndZ;
        boolean replayDenseDirectionalTie = !fullFidelityReplay
                && !replaySparseArtifactCluster
                && absSweepZ >= REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_SWEEP_Z
                && expectedSideEndZ >= Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_TIE_EXPECTED_MARGIN_Z,
                        zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_TIE_EXPECTED_RATIO)
                && localSupportZ >= Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_TIE_SUPPORT_MARGIN_Z,
                        zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_TIE_SUPPORT_RATIO)
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DENSE_TIE_MARGIN_Z >= oppositeSideEndZ;
        boolean replayDenseDirectionalNearTie = !fullFidelityReplay
                && !replaySparseArtifactCluster
                && absSweepZ >= REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_SWEEP_Z
                && expectedSideEndZ >= Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_EXPECTED_MARGIN_Z,
                        zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_EXPECTED_RATIO)
                && localSupportZ >= Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_SUPPORT_MARGIN_Z,
                        zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_SUPPORT_RATIO)
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DENSE_NEAR_TIE_OPPOSITE_TOLERANCE_Z >= oppositeSideEndZ;
        boolean replayDenseDominantSupportSweep = !replaySparseArtifactCluster
                && hasLevelAtSweep
                && absSweepZ >= REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_SWEEP_Z
                && dominantStrengthAtSweep >= Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_DOMINANT_SUPPORT_MARGIN_Z,
                        zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_DOMINANT_SUPPORT_RATIO)
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DENSE_OPPOSITE_TOLERANCE_Z >= oppositeSideEndZ;
        boolean replayDenseCompositeSupportSweep = !replaySparseArtifactCluster
                && hasLevelAtSweep
                && absSweepZ >= (fullFidelityReplay
                ? REPLAY_FULL_FIDELITY_DENSE_COMPOSITE_SWEEP_Z
                : REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_SWEEP_Z)
                && expectedSideEndZ >= (fullFidelityReplay
                ? Math.max(REPLAY_FULL_FIDELITY_DENSE_COMPOSITE_EXPECTED_MIN_Z, replayDirectionalExpectedFloor)
                : REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_EXPECTED_MIN_Z)
                && denseCompositeSupportZ >= (fullFidelityReplay
                ? replayDenseCompositeSupportFloor
                : Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_MARGIN_Z,
                        zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_RATIO))
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DENSE_OPPOSITE_TOLERANCE_Z >= oppositeSideEndZ;
        double replayLongVacuumSupportFloor = Math.max(
                zAbsMin - REPLAY_SOFT_ABSORPTION_LONG_VACUUM_SUPPORT_MARGIN_Z,
                zAbsMin * REPLAY_SOFT_ABSORPTION_LONG_VACUUM_SUPPORT_RATIO);
        boolean replayLongVacuumSupportSweep = isReplayLongVacuumSupportSweep(cluster, expectedSideEndZ,
                oppositeSideEndZ, dominantStrengthAtSweep, dominantPriceAtSweep, hasLevelAtSweep,
                absSweepZ, denseCompositeSupportZ);
        boolean replayComposedDominantSupportSweep = !replaySparseArtifactCluster
                && replayComposedSweep
                && hasLevelAtSweep
                && absSweepZ >= REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_SWEEP_Z
                && expectedSideEndZ >= REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_EXPECTED_MIN_Z
                && dominantStrengthAtSweep >= Math.max(
                zAbsMin - REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_SUPPORT_MARGIN_Z,
                zAbsMin * REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_SUPPORT_RATIO)
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DENSE_OPPOSITE_TOLERANCE_Z >= oppositeSideEndZ;
        boolean replayArtifactLocalSupportSweep = replayArtifactSweep
                && expectedSideEndZ >= replayArtifactSupportFloor
                && expectedSideEndZ >= oppositeSideEndZ + REPLAY_SOFT_ABSORPTION_ARTIFACT_DIRECTION_EDGE_Z
                && strongDirectionalLocalSupport
                && (!hasLevelAtSweep || dominantNearSweep || dominantStrengthAtSweep >= replayArtifactSupportFloor);
        double replayArtifactVacuumSupportFloor = Math.max(
                zAbsMin - (fullFidelityReplay
                ? REPLAY_FULL_FIDELITY_ARTIFACT_VACUUM_SUPPORT_MARGIN_Z
                : REPLAY_SOFT_ABSORPTION_ARTIFACT_VACUUM_SUPPORT_MARGIN_Z),
                zAbsMin * (fullFidelityReplay
                ? REPLAY_FULL_FIDELITY_ARTIFACT_VACUUM_SUPPORT_RATIO
                : REPLAY_SOFT_ABSORPTION_ARTIFACT_VACUUM_SUPPORT_RATIO));
        boolean replayArtifactVacuumSupportSweep = replayArtifactSweep
                && isReplayArtifactVacuumCandidate(cluster)
                && expectedSideEndZ >= (fullFidelityReplay
                ? REPLAY_FULL_FIDELITY_ARTIFACT_VACUUM_EXPECTED_MIN_Z
                : REPLAY_SOFT_ABSORPTION_ARTIFACT_VACUUM_EXPECTED_MIN_Z)
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DENSE_OPPOSITE_TOLERANCE_Z >= oppositeSideEndZ
                && Math.max(denseCompositeSupportZ, dominantNearSweep ? dominantStrengthAtSweep : localSupportZ)
                >= replayArtifactVacuumSupportFloor;
        double replayArtifactDominantSupportFloor = Math.max(
                zAbsMin - (fullFidelityReplay
                ? REPLAY_FULL_FIDELITY_ARTIFACT_DOMINANT_SUPPORT_MARGIN_Z
                : REPLAY_SOFT_ABSORPTION_ARTIFACT_DOMINANT_SUPPORT_MARGIN_Z),
                zAbsMin * (fullFidelityReplay
                ? REPLAY_FULL_FIDELITY_ARTIFACT_DOMINANT_SUPPORT_RATIO
                : REPLAY_SOFT_ABSORPTION_ARTIFACT_DOMINANT_SUPPORT_RATIO));
        boolean replayArtifactDominantSupportSweep = replayArtifactSweep
                && hasLevelAtSweep
                && dominantNearSweep
                && expectedSideEndZ >= (fullFidelityReplay
                ? REPLAY_FULL_FIDELITY_ARTIFACT_DOMINANT_EXPECTED_MIN_Z
                : REPLAY_SOFT_ABSORPTION_ARTIFACT_DOMINANT_EXPECTED_MIN_Z)
                && expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DIRECTIONAL_EDGE_Z >= oppositeSideEndZ
                && dominantStrengthAtSweep >= replayArtifactDominantSupportFloor;
        if (expectedSideEndZ + REPLAY_SOFT_ABSORPTION_DIRECTION_EPS < oppositeSideEndZ
                && !replayDirectionalTie
                && !replayDenseDirectionalTie
                && !replayDenseDirectionalNearTie
                && !replayDenseDominantSupportSweep
                && !replayDenseCompositeSupportSweep
                && !replayLongVacuumSupportSweep
                && !replayComposedDominantSupportSweep
                && !replayArtifactVacuumSupportSweep
                && !replayArtifactLocalSupportSweep
                && !replayArtifactDominantSupportSweep) {
            return DecisionTelemetry.AdmissionPath.NONE;
        }
        boolean replayDirectionalArtifactSweep = !fullFidelityReplay
                && strongDirectionalLocalSupport
                && !replaySparseArtifactCluster
                && (replayComposedSweep || replayLateSweep)
                && absSweepZ >= REPLAY_SOFT_ABSORPTION_ARTIFACT_SWEEP_Z;
        boolean replayDenseDirectionalSweep = !replaySparseArtifactCluster
                && dominantNearSweep
                && strongDirectionalLocalSupport
                && absSweepZ >= REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_SWEEP_Z
                && (!fullFidelityReplay
                || (expectedSideEndZ >= replayDirectionalExpectedFloor
                && localSupportZ >= replayDirectionalSupportFloor));
        boolean replayDenseLocalSupportSweep = !fullFidelityReplay
                && !replaySparseArtifactCluster
                && strongDirectionalLocalSupport
                && absSweepZ >= REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_SWEEP_Z
                && localSupportZ >= Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_LOCAL_SUPPORT_MARGIN_Z,
                        zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_LOCAL_SUPPORT_RATIO);
        if (absSweepZ < REPLAY_SOFT_ABSORPTION_STRONG_SWEEP_Z
                && !replayArtifactLocalSupportSweep
                && !replayArtifactDominantSupportSweep
                && !replayArtifactVacuumSupportSweep
                && !replayDirectionalArtifactSweep
                && !replayDenseDirectionalSweep
                && !replayDenseLocalSupportSweep
                && !replayDenseDirectionalTie
                && !replayDenseDirectionalNearTie
                && !replayDenseDominantSupportSweep
                && !replayDenseCompositeSupportSweep
                && !replayLongVacuumSupportSweep
                && !replayComposedDominantSupportSweep) {
            return DecisionTelemetry.AdmissionPath.NONE;
        }
        double replaySoftAbsorptionMin = Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_MARGIN_Z,
                zAbsMin * REPLAY_SOFT_ABSORPTION_RATIO);
        if (replayArtifactLocalSupportSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    replayArtifactSupportFloor);
        }
        if (replayArtifactVacuumSupportSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin, replayArtifactVacuumSupportFloor);
        }
        if (replayArtifactDominantSupportSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    replayArtifactDominantSupportFloor);
        }
        if (replayLateSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_REPLAY_LATE_MARGIN_Z,
                            zAbsMin * REPLAY_SOFT_ABSORPTION_REPLAY_LATE_RATIO));
        }
        if (dominantNearSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DOMINANT_NEAR_SWEEP_MARGIN_Z,
                            zAbsMin * REPLAY_SOFT_ABSORPTION_DOMINANT_NEAR_SWEEP_RATIO));
        }
        if (replayComposedSweep && strongDirectionalLocalSupport) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_COMPOSED_MARGIN_Z,
                            zAbsMin * REPLAY_SOFT_ABSORPTION_COMPOSED_RATIO));
        }
        if (replayComposedDominantSupportSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_SUPPORT_MARGIN_Z,
                            zAbsMin * REPLAY_SOFT_ABSORPTION_COMPOSED_DOMINANT_SUPPORT_RATIO));
        }
        if (replayDenseDirectionalSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_MARGIN_Z,
                            zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_DIRECTIONAL_RATIO));
        }
        if (replayDenseLocalSupportSweep || replayDenseDirectionalNearTie) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_LOCAL_SUPPORT_MARGIN_Z,
                            zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_LOCAL_SUPPORT_RATIO));
        }
        if (replayDenseDirectionalTie) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_TIE_SUPPORT_MARGIN_Z,
                            zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_TIE_SUPPORT_RATIO));
        }
        if (replayDenseDominantSupportSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_DOMINANT_SUPPORT_MARGIN_Z,
                            zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_DOMINANT_SUPPORT_RATIO));
        }
        if (replayDenseCompositeSupportSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin,
                    fullFidelityReplay
                            ? replayDenseCompositeSupportFloor
                            : Math.max(zAbsMin - REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_MARGIN_Z,
                                    zAbsMin * REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_RATIO));
        }
        if (replayLongVacuumSupportSweep) {
            replaySoftAbsorptionMin = Math.min(replaySoftAbsorptionMin, replayLongVacuumSupportFloor);
        }
        double effectiveSupportZ = localSupportZ;
        if (replayDenseCompositeSupportSweep) {
            effectiveSupportZ = Math.max(effectiveSupportZ, denseCompositeSupportZ);
        }
        if (replayArtifactVacuumSupportSweep) {
            effectiveSupportZ = Math.max(effectiveSupportZ,
                    Math.max(denseCompositeSupportZ, dominantNearSweep ? dominantStrengthAtSweep : 0.0));
        }
        if (replayLongVacuumSupportSweep) {
            effectiveSupportZ = Math.max(effectiveSupportZ,
                    Math.max(denseCompositeSupportZ, dominantNearSweep ? dominantStrengthAtSweep : 0.0));
        }
        if (replayComposedDominantSupportSweep || replayArtifactDominantSupportSweep) {
            effectiveSupportZ = Math.max(effectiveSupportZ, dominantStrengthAtSweep);
        }
        boolean qualifies;
        if (effectiveSupportZ >= zAbsMin) {
            qualifies = (dominantNearSweep || strongDirectionalLocalSupport || replayDirectionalTie
                    || replayDenseDirectionalTie || replayDenseDirectionalNearTie
                    || replayDenseDominantSupportSweep || replayDenseCompositeSupportSweep
                    || replayLongVacuumSupportSweep
                    || replayComposedDominantSupportSweep
                    || replayArtifactVacuumSupportSweep
                    || replayArtifactLocalSupportSweep || replayArtifactDominantSupportSweep)
                    && (replayArtifactLocalSupportSweep || replayLateSweep || replayComposedSweep
                    || replayDenseDirectionalSweep || replayDenseLocalSupportSweep
                    || replayDenseDirectionalNearTie || replayDenseDominantSupportSweep
                    || replayDenseCompositeSupportSweep || replayLongVacuumSupportSweep
                    || replayComposedDominantSupportSweep
                    || replayArtifactVacuumSupportSweep
                    || replayArtifactDominantSupportSweep);
        } else {
            qualifies = effectiveSupportZ >= replaySoftAbsorptionMin;
        }
        if (!qualifies) {
            return DecisionTelemetry.AdmissionPath.NONE;
        }
        if (replayComposedDominantSupportSweep) {
            return DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP;
        }
        if (replayDenseCompositeSupportSweep) {
            return DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE;
        }
        if (replayLongVacuumSupportSweep) {
            if (replayComposedSweep) {
                return DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP;
            }
            if (replaySparseArtifactCluster) {
                return DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_VACUUM;
            }
            return DecisionTelemetry.AdmissionPath.REPLAY_DENSE_COMPOSITE;
        }
        if (replayArtifactVacuumSupportSweep) {
            return DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_VACUUM;
        }
        if (replayDenseDominantSupportSweep) {
            return DecisionTelemetry.AdmissionPath.REPLAY_DENSE_DOMINANT_SUPPORT;
        }
        if (replayDenseDirectionalTie || replayDenseDirectionalNearTie || replayDirectionalTie) {
            return DecisionTelemetry.AdmissionPath.REPLAY_DENSE_TIE;
        }
        if (replayDenseLocalSupportSweep || replayDenseDirectionalSweep) {
            return DecisionTelemetry.AdmissionPath.REPLAY_DENSE_LOCAL_SUPPORT;
        }
        if (replayArtifactLocalSupportSweep || replayArtifactDominantSupportSweep
                || replayDirectionalArtifactSweep) {
            return DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP;
        }
        if (replayLateSweep) {
            return DecisionTelemetry.AdmissionPath.REPLAY_LATE_SWEEP;
        }
        if (replayComposedSweep) {
            return DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP;
        }
        return DecisionTelemetry.AdmissionPath.NONE;
    }

    private boolean qualifiesReplayNearThresholdAbsorptionContinuation(SweepClusterer.Cluster cluster,
                                                                      double expectedSideEndZ,
                                                                      double oppositeSideEndZ,
                                                                      double dominantStrengthAtSweep,
                                                                      int dominantPriceAtSweep,
                                                                      boolean hasLevelAtSweep) {
        return classifyReplayNearThresholdAbsorptionAdmissionPath(cluster, expectedSideEndZ, oppositeSideEndZ,
                dominantStrengthAtSweep, dominantPriceAtSweep, hasLevelAtSweep)
                != DecisionTelemetry.AdmissionPath.NONE;
    }

    // Replay dense tapes often split same-side support between local end-touch and the
    // dominant-at-sweep snapshot. Use a bounded composite so we do not require either
    // signal to clear the full threshold on its own.
    private double replayDenseCompositeSupportZ(double expectedSideEndZ,
                                                double oppositeSideEndZ,
                                                double dominantStrengthAtSweep,
                                                boolean hasLevelAtSweep) {
        double localSupportZ = Math.max(0.0, expectedSideEndZ);
        if (!hasLevelAtSweep || dominantStrengthAtSweep <= 0.0) {
            return localSupportZ;
        }
        double dominantStrengthClamped = Math.min(dominantStrengthAtSweep, zAbsMin);
        double dominantEdgeZ = Math.max(0.0, dominantStrengthClamped - Math.max(0.0, oppositeSideEndZ));
        double compositeSupportZ = expectedSideEndZ
                + dominantEdgeZ * REPLAY_SOFT_ABSORPTION_DENSE_COMPOSITE_DOMINANT_WEIGHT;
        return Math.max(Math.max(localSupportZ, dominantStrengthClamped),
                Math.min(zAbsMin, compositeSupportZ));
    }

    private void resetSignals() {
        if (signals != null) {
            signals.reset();
        }
        if (features != null) {
            features.reset();
        }
    }

    private void resetSignalsForSnapshotResync() {
        if (signals != null) {
            if (forceReplayMode) {
                signals.resetForReplayRebuild();
            } else {
                signals.reset();
            }
        }
        if (features != null) {
            features.reset();
        }
    }

    private boolean canSendOrders() {
        return runtimeStatusSnapshot(0L).coreCanSendOrders();
    }

    private boolean canManageExecution() {
        return !smokeTestMode;
    }

    private static void logSmoke(String message) {
        if (!DEBUG) return;
        System.out.println(message);
    }

    private void placeBrackets(int position) {
        // Delegate to placeBracketsWithPrice using FSM entry price or fallback
        int entry = fsm != null ? fsm.lastEntryPriceTicks() : Integer.MIN_VALUE;
        if (entry == Integer.MIN_VALUE) {
            entry = lastTradePrice == Integer.MIN_VALUE ? 0 : lastTradePrice;
        }
        placeBracketsWithPrice(position, entry);
    }

    private void placeBracketsWithPrice(int position, int entryPrice) {
        if (DEBUG) System.out.println("[ASD] placeBracketsWithPrice called: position=" + position + " entryPrice=" + entryPrice + " bracketsPlaced=" + bracketsPlaced + " exec=" + (exec != null) + " canManageExecution=" + canManageExecution());
        if (bracketsPlaced || exec == null || !canManageExecution()) {
            if (DEBUG) System.out.println("[ASD] placeBracketsWithPrice blocked: bracketsPlaced=" + bracketsPlaced + " execNull=" + (exec == null) + " canManageExecution=" + canManageExecution());
            return;
        }
        int sign = Integer.compare(position, 0);
        if (sign == 0) {
            return;
        }
        int entry = entryPrice;
        if (entry == Integer.MIN_VALUE || entry <= 0) {
            // Fallback if no valid entry price passed
            entry = fsm != null ? fsm.lastEntryPriceTicks() : Integer.MIN_VALUE;
            if (entry == Integer.MIN_VALUE || entry <= 0) {
                entry = lastTradePrice == Integer.MIN_VALUE ? 0 : lastTradePrice;
            }
        }
        // Sanity check - don't place brackets with invalid prices
        if (entry <= 0) {
            if (DEBUG) System.out.println("[ASD] placeBracketsWithPrice aborted: invalid entry price " + entry);
            return;
        }
        int stopTicksUse = stopTicks;
        int targetTicksUse = targetTicks;
        if (fsm != null) {
            com.asd.v12_2.core.signals.DistributionClassifier.Playbook playbook = fsm.activePlaybook();
            if (playbook == com.asd.v12_2.core.signals.DistributionClassifier.Playbook.FADE) {
                stopTicksUse = stopTicksFade;
                targetTicksUse = targetTicksFade;
            } else if (playbook == com.asd.v12_2.core.signals.DistributionClassifier.Playbook.VACUUM) {
                stopTicksUse = stopTicksVacuum;
                targetTicksUse = targetTicksVacuum;
            }
        }
        int targetPrice = entry + sign * targetTicksUse;
        int stopPrice = entry - sign * stopTicksUse;
        int size = Math.abs(position);
        
        // Validate stop price against current market to avoid immediate rejection
        // For LONG position (sign > 0): exit is SELL, stop is below entry, valid if stopPrice < bestBid
        // For SHORT position (sign < 0): exit is BUY, stop is above entry, valid if stopPrice > bestAsk
        // Log bracket placement - stop will trigger immediately if market has already moved through
        int currentBid = book != null ? book.bestBid() : 0;
        int currentAsk = book != null ? book.bestAsk() : 0;
        boolean stopMayTriggerImmediately = (sign > 0 && stopPrice >= currentBid) || (sign < 0 && stopPrice <= currentAsk);
        if (DEBUG && stopMayTriggerImmediately) {
            GlobalTradingLock.log("[StrategyContext] Stop may trigger immediately: stopPrice=" + stopPrice + " bid=" + currentBid + " ask=" + currentAsk + " sign=" + sign);
        }
        String playbookName = fsm != null ? fsm.activePlaybook().name() : "NONE";
        if (DEBUG) System.out.println("[ASD] placing bracket: playbook=" + playbookName + " entry=" + entry + " target=" + targetPrice + " stop=" + stopPrice + " targetTicks=" + targetTicksUse + " stopTicks=" + stopTicksUse + " size=" + size + " stopMayTriggerImmediately=" + stopMayTriggerImmediately);
        adapter.placeBracket(sign < 0, targetPrice, stopPrice, size);
        bracketsPlaced = true;
        transitionPositionExecution(fsm -> fsm.onExitOrdersWorking(resolveLifecycleNow(0L)));
        logReload("[ASD] bracket placed entry=" + entry + " target=" + targetPrice + " stop=" + stopPrice);
    }

    private void handleIntegrityHalt() {
        if (exec != null && canManageExecution()) {
            if (flattenOnIntegrityDirty) {
                transitionPositionExecution(fsm -> fsm.onFlattening(resolveLifecycleNow(0L)));
                adapter.flatten();
            } else {
                // §6.2: Preserve exits (brackets); cancel pending entry intents only
                adapter.cancelAll();
            }
        }
        fsm.reset();
        if (flattenOnIntegrityDirty) {
            bracketsPlaced = false;
            currentPosition = 0;
            livePosition = 0;
            entryStartNs = 0L;
            timeExitTriggered = false;
        }
    }

    public void onResyncTimeout(long localTs) {
        if (reloadCircuitBreaker) {
            return;
        }
        reloadCircuitBreaker = true;
        reloadCircuitBreakerTripped++;
        reloadRequestedInFlight = false;
        transitionEngineLifecycle(lifecycle -> lifecycle.onError(EngineLifecycleFsm.Reason.RESYNC_TIMEOUT,
                resolveLifecycleNow(localTs)));
        transitionPositionExecution(fsm -> fsm.onErrorRecovery(PositionExecutionFsm.Reason.ERROR_DIVERGENCE,
                resolveLifecycleNow(localTs)));
        logReload("[ASD] ERROR: resyncTimeout tripped. "
                + "reloadCircuitBreakerTripped=" + reloadCircuitBreakerTripped);
        handleIntegrityHalt();
    }

    private void requestReload(long localTs) {
        if (reloadCircuitBreaker) {
            reloadCircuitBreakerTripped++;
            logReload("[ASD] reloadCircuitBreakerTripped=" + reloadCircuitBreakerTripped);
            return;
        }
        // CRITICAL: Suppress reloads when we have active brackets in replay mode!
        // Reloading with active brackets causes the old addon instance to cancel them,
        // leaving the simulated position unprotected (orphan trade).
        if (forceReplayMode && bracketsPlaced) {
            reloadSuppressedInFlight++;
            logReload("[ASD] reloadSuppressedBracketsActive: suppressing reload while brackets are active in replay mode");
            return;
        }
        if (reloadRequestedInFlight) {
            reloadSuppressedInFlight++;
            logReload("[ASD] reloadSuppressedInFlight=" + reloadSuppressedInFlight);
            return;
        }
        long nowNs = localTs > 0L ? localTs : timeSource.nowLocalNs();
        if (lastReloadRequestNs != 0L && nowNs - lastReloadRequestNs < RELOAD_COOLDOWN_NS) {
            reloadSuppressedCooldown++;
            logReload("[ASD] reloadSuppressedCooldown=" + reloadSuppressedCooldown);
            return;
        }
        if (reloadAttempts >= RELOAD_MAX_ATTEMPTS) {
            reloadCircuitBreaker = true;
            reloadCircuitBreakerTripped++;
            transitionEngineLifecycle(lifecycle -> lifecycle.onError(EngineLifecycleFsm.Reason.RELOAD_CIRCUIT_BREAKER,
                    resolveLifecycleNow(localTs)));
            transitionPositionExecution(fsm -> fsm.onErrorRecovery(PositionExecutionFsm.Reason.ERROR_DIVERGENCE,
                    resolveLifecycleNow(localTs)));
            logReload("[ASD] ERROR: reloadCircuitBreakerTripped=" + reloadCircuitBreakerTripped
                    + " (maxAttempts=" + RELOAD_MAX_ATTEMPTS + ")");
            handleIntegrityHalt();
            return;
        }
        reloadAttempts++;
        reloadRequestedInFlight = true;
        lastReloadRequestNs = nowNs;
        reloadRequestedCount++;
        logReload("[ASD] reloadRequested=" + reloadRequestedCount);
        if (reloadRequester != null) {
            reloadRequester.run();
        }
    }

    private void requestReloadIfEligible(long localTs) {
        if (!forceReplayMode) {
            requestReload(localTs);
            return;
        }
        DataIntegrityFsm.Reason rebuildReason = integrity != null
                ? integrity.autoRebuildEligibilityReason()
                : DataIntegrityFsm.Reason.NONE;
        if (rebuildReason == null || !rebuildReason.isValidAutoRebuildReason()) {
            reloadRecoveryCycleActive = true;
            logReload("[ASD] reloadSuppressedNoEligibility reason="
                    + (rebuildReason != null ? rebuildReason : DataIntegrityFsm.Reason.NONE));
            return;
        }
        requestReload(localTs);
    }

    private void clearReloadRecoveryState() {
        reloadRequestedInFlight = false;
        lastReloadRequestNs = 0L;
        reloadAttempts = 0;
        reloadRecoveryCycleActive = false;
    }

    private static void logReload(String message) {
        if (!DEBUG) return;
        System.err.println(message);
    }

    /**
     * Emit 1 Hz heartbeat per spec section 0 / A11.
     * Shows: intervalCount, DataFSM state, StrategyFSM state, BBO, key telemetry counters.
     * This proves liveness even when zero trades occur.
     */
    private void emitHeartbeat(long nowNs) {
        String dataState = integrity != null ? integrity.state().name() : "NULL";
        String engineState = engineLifecycle.state().name();
        String fsmState = fsm != null ? fsm.state().name() : "NULL";
        int bestBid = book != null ? book.bestBid() : Integer.MIN_VALUE;
        int bestAsk = book != null ? book.bestAsk() : Integer.MAX_VALUE;
        int bookSize = book != null ? book.size() : 0;
        long absPromoted = decisionTelemetry.absorptionPromoted();
        long sweepInto = decisionTelemetry.sweepIntoAbsorption();
        long armed = decisionTelemetry.fsmArmed();
        long validated = decisionTelemetry.fsmValidated();
        long fired = decisionTelemetry.fsmFired();
        long sent = decisionTelemetry.orderSent();
        DecisionTelemetry.Reason lastReason = decisionTelemetry.lastReason();
        if (DEBUG) {
            String heartbeatMsg = String.format(
                "[ASD][HEARTBEAT] interval=%d thread=%s dataFsm=%s stratFsm=%s bid=%d ask=%d bookSize=%d | absPromoted=%d sweepInto=%d armed=%d validated=%d fired=%d sent=%d last=%s",
                intervalCount, Thread.currentThread().getName(), dataState, engineState + "/" + fsmState, bestBid, bestAsk, bookSize,
                absPromoted, sweepInto, armed, validated, fired, sent, lastReason);
            asyncConsoleSink.log(heartbeatMsg);
        }
    }

    public EngineLifecycleFsm.State engineLifecycleState() {
        updateStartupWarmupState(resolveLifecycleNow(0L));
        refreshEngineLifecycle(0L);
        return engineLifecycle.state();
    }

    public EngineLifecycleFsm.Reason engineLifecycleReason() {
        updateStartupWarmupState(resolveLifecycleNow(0L));
        refreshEngineLifecycle(0L);
        return engineLifecycle.lastReason();
    }

    public PositionExecutionFsm.State positionExecutionState() {
        return positionExecution.state();
    }

    public PositionExecutionFsm.Reason positionExecutionReason() {
        return positionExecution.lastReason();
    }

    private void refreshEngineLifecycle(long localTs) {
        transitionEngineLifecycle(lifecycle -> {
            long nowNs = resolveLifecycleNow(localTs);
            lifecycle.setOperatorEnabled(enabled, nowNs);
            lifecycle.setStartupWarmupComplete(startupWarmupComplete, nowNs);
        });
    }

    private void transitionEngineLifecycle(java.util.function.Consumer<EngineLifecycleFsm> mutation) {
        if (mutation == null) {
            return;
        }
        EngineLifecycleFsm.State prev = engineLifecycle.state();
        mutation.accept(engineLifecycle);
        decisionTelemetry.recordEngineState(engineLifecycle.state());
        if (prev != engineLifecycle.state()) {
            String transition = String.format("at %d %s -> %s reason=%s",
                    engineLifecycle.lastTransitionNs(),
                    prev.name(),
                    engineLifecycle.state().name(),
                    engineLifecycle.lastReason());
            decisionTelemetry.recordEngineTransition(transition);
            logReload("[ENGINE] " + transition);
        }
    }

    private void reconcilePositionExecutionState(long localTs) {
        transitionPositionExecution(fsm -> fsm.reconcile(currentPosition,
                adapter != null && adapter.hasActiveEntry(),
                bracketsPlaced || (adapter != null && adapter.getActiveOcoPairs() > 0),
                resolveLifecycleNow(localTs)));
    }

    private void transitionPositionExecution(java.util.function.Consumer<PositionExecutionFsm> mutation) {
        if (mutation == null) {
            return;
        }
        PositionExecutionFsm.State prev = positionExecution.state();
        mutation.accept(positionExecution);
        decisionTelemetry.recordPositionState(positionExecution.state());
        if (prev != positionExecution.state()) {
            String transition = String.format("at %d %s -> %s reason=%s",
                    positionExecution.lastTransitionNs(),
                    prev.name(),
                    positionExecution.state().name(),
                    positionExecution.lastReason());
            decisionTelemetry.recordPositionTransition(transition);
            logReload("[POSITION] " + transition);
        }
    }

    private long resolveLifecycleNow(long localTs) {
        long nowNs = localTs > 0L ? localTs : timeSource.nowLocalNs();
        return nowNs > 0L ? nowNs : creationTimeNs;
    }

    private void updateStartupWarmupState(long localNowNs) {
        if (!startupWarmupComplete) {
            isStartupWarmupPending(localNowNs);
        }
    }

    private boolean isStartupWarmupPending(long localNowNs) {
        if (startupWarmupComplete) {
            return false;
        }
        long elapsed = localNowNs - creationTimeNs;
        if (elapsed < STARTUP_WARMUP_NS) {
            if (!startupWarmupLoggedOnce) {
                startupWarmupLoggedOnce = true;
                logReload(String.format(
                        "[ASD][WARMUP] Startup warmup active: blocking signal processing for %.1fs",
                        (STARTUP_WARMUP_NS - elapsed) / 1_000_000_000.0));
            }
            return true;
        }
        startupWarmupComplete = true;
        refreshEngineLifecycle(localNowNs);
        logReload("[ASD][WARMUP] Startup warmup complete: signal processing enabled");
        return false;
    }

    private static int mixDepthKey(int priceTick, byte side) {
        int h = priceTick * 31 + side;
        h ^= (h >>> 16);
        return h;
    }

    public static final class RuntimeStatusSnapshot {
        private final EngineLifecycleFsm.State engineLifecycleState;
        private final PositionExecutionFsm.State positionExecutionState;
        private final StrategyFsm.State strategyFsmState;
        private final DataIntegrityFsm.State integrityState;
        private final boolean integrityHoldoffActive;
        private final long integrityHoldoffRemainingMs;
        private final boolean integrityAllowsEntries;
        private final boolean tradingEnabled;
        private final boolean coreCanSendOrders;

        RuntimeStatusSnapshot(EngineLifecycleFsm.State engineLifecycleState,
                              PositionExecutionFsm.State positionExecutionState,
                              StrategyFsm.State strategyFsmState,
                              DataIntegrityFsm.State integrityState,
                              boolean integrityHoldoffActive,
                              long integrityHoldoffRemainingMs,
                              boolean integrityAllowsEntries,
                              boolean tradingEnabled,
                              boolean coreCanSendOrders) {
            this.engineLifecycleState = engineLifecycleState;
            this.positionExecutionState = positionExecutionState;
            this.strategyFsmState = strategyFsmState;
            this.integrityState = integrityState;
            this.integrityHoldoffActive = integrityHoldoffActive;
            this.integrityHoldoffRemainingMs = integrityHoldoffRemainingMs;
            this.integrityAllowsEntries = integrityAllowsEntries;
            this.tradingEnabled = tradingEnabled;
            this.coreCanSendOrders = coreCanSendOrders;
        }

        public EngineLifecycleFsm.State engineLifecycleState() {
            return engineLifecycleState;
        }

        public PositionExecutionFsm.State positionExecutionState() {
            return positionExecutionState;
        }

        public StrategyFsm.State strategyFsmState() {
            return strategyFsmState;
        }

        public DataIntegrityFsm.State integrityState() {
            return integrityState;
        }

        public boolean integrityHoldoffActive() {
            return integrityHoldoffActive;
        }

        public long integrityHoldoffRemainingMs() {
            return integrityHoldoffRemainingMs;
        }

        public boolean integrityAllowsEntries() {
            return integrityAllowsEntries;
        }

        public boolean tradingEnabled() {
            return tradingEnabled;
        }

        public boolean coreCanSendOrders() {
            return coreCanSendOrders;
        }
    }

    public static final class RiskStatusSnapshot {
        private final RiskManager.RiskResult lastResult;
        private final RiskManager.RiskReason lastReason;
        private final int currentInventory;
        private final int consecutiveLosses;
        private final int windowTrades;
        private final int windowRejections;
        private final int maxConsecutiveLosses;
        private final int maxTradesPerWindow;
        private final int maxRejectsPerWindow;
        private final double cumulativeSessionPnl;
        private final double maxDailyLoss;

        RiskStatusSnapshot(RiskManager.RiskResult lastResult,
                           RiskManager.RiskReason lastReason,
                           int currentInventory,
                           int consecutiveLosses,
                           int windowTrades,
                           int windowRejections,
                           int maxConsecutiveLosses,
                           int maxTradesPerWindow,
                           int maxRejectsPerWindow,
                           double cumulativeSessionPnl,
                           double maxDailyLoss) {
            this.lastResult = lastResult;
            this.lastReason = lastReason;
            this.currentInventory = currentInventory;
            this.consecutiveLosses = consecutiveLosses;
            this.windowTrades = windowTrades;
            this.windowRejections = windowRejections;
            this.maxConsecutiveLosses = maxConsecutiveLosses;
            this.maxTradesPerWindow = maxTradesPerWindow;
            this.maxRejectsPerWindow = maxRejectsPerWindow;
            this.cumulativeSessionPnl = cumulativeSessionPnl;
            this.maxDailyLoss = maxDailyLoss;
        }

        public RiskManager.RiskResult lastResult() {
            return lastResult;
        }

        public RiskManager.RiskReason lastReason() {
            return lastReason;
        }

        public int currentInventory() {
            return currentInventory;
        }

        public int consecutiveLosses() {
            return consecutiveLosses;
        }

        public int windowTrades() {
            return windowTrades;
        }

        public int windowRejections() {
            return windowRejections;
        }

        public int maxConsecutiveLosses() {
            return maxConsecutiveLosses;
        }

        public int maxTradesPerWindow() {
            return maxTradesPerWindow;
        }

        public int maxRejectsPerWindow() {
            return maxRejectsPerWindow;
        }

        public double cumulativeSessionPnl() {
            return cumulativeSessionPnl;
        }

        public double maxDailyLoss() {
            return maxDailyLoss;
        }
    }

    public static final class DecisionTelemetry {
        public enum AdmissionPath {
            NONE("none"),
            STRICT("strict"),
            REPLAY_ARTIFACT_SWEEP("artifact"),
            REPLAY_ARTIFACT_VACUUM("artifact_vacuum"),
            REPLAY_COMPOSED_SWEEP("composed"),
            REPLAY_LATE_SWEEP("replay_late"),
            REPLAY_LONG_VACUUM("long_vacuum"),
            REPLAY_DENSE_LOCAL_SUPPORT("dense_local"),
            REPLAY_DENSE_TIE("dense_tie"),
            REPLAY_DENSE_DOMINANT_SUPPORT("dense_dom"),
            REPLAY_DENSE_COMPOSITE("dense_composite"),
            REPLAY_NO_DISPLACEMENT_EXTENSION("no_disp_ext");

            private final String label;

            AdmissionPath(String label) {
                this.label = label;
            }

            public String label() {
                return label;
            }
        }

        public enum TelemetryPlaybook {
            NONE("none"),
            FADE("fade"),
            VACUUM("vacuum");

            private final String label;

            TelemetryPlaybook(String label) {
                this.label = label;
            }

            public String label() {
                return label;
            }
        }

        public enum PaperEntryFillMode {
            NONE("none"),
            NATURAL("natural"),
            SOFT_MARKETABLE("soft_marketable"),
            SOFT_PASSIVE_TOUCH("soft_passive");

            private final String label;

            PaperEntryFillMode(String label) {
                this.label = label;
            }

            public String label() {
                return label;
            }

            static PaperEntryFillMode fromPaperReplaySoft(boolean replaySoftFill, String replaySoftMode) {
                if (!replaySoftFill) {
                    return NATURAL;
                }
                if ("MARKETABLE".equalsIgnoreCase(replaySoftMode)) {
                    return SOFT_MARKETABLE;
                }
                if ("PASSIVE_TOUCH".equalsIgnoreCase(replaySoftMode)) {
                    return SOFT_PASSIVE_TOUCH;
                }
                return NATURAL;
            }
        }

        public enum Reason {
            NONE,
            ICEBERG_RELOAD_DETECTED,
            ABSORPTION_UPDATED,
            SWEEP_CLUSTER_EMITTED,
            SWEEP_INTO_ABSORPTION,
            FSM_ARMED,
            FSM_VALIDATED,
            FSM_FIRED,
            ORDER_SENT,
            ORDER_REJECTED,
            DATA_NOT_OK,
            DIST_NONE,
            NO_DISPLACEMENT,
            DIST_CONF_LOW,
            MODEL_WARMUP,
            P_DIR_LOW,
            P_FILL_LOW,
            MARKOUT_GUARDRAIL,
            RISK_CAP,
            THROTTLE,
            REJECT_BREAKER,
            BLOCKED_NO_ABSORPTION,
            /** Absorption candidate exists but sweep did not hit it (wrong_side / not_in_range / stale). */
            BLOCKED_SWEEP_NOT_INTO_ABS,
            BLOCKED_VOT,
            BLOCKED_INTEGRITY_NOT_OK,
            BLOCKED_IN_COOLDOWN,
            BLOCKED_RISK_HALT,
            BLOCKED_STARTUP_WARMUP,
            BLOCKED_SESSION_GATE,
            BLOCKED_POSITION_NOT_FLAT,
            BLOCKED_PENDING_ENTRY,
            STALE_FIRING_REPAIR,
            DISABLED,
            REJECT_SWEEP_MIN_VOL,
            REJECT_SWEEP_WINDOW,
            REJECT_SWEEP_MIN_LEVELS,
            REJECT_SWEEP_Z,
            REJECT_DIST_CONFIDENCE,
            REJECT_GUARDRAIL,
            REJECT_P_DIR,
            REJECT_P_FILL,
            REJECT_RISK,
            REJECT_ARTIFACT_FADE,
            REJECT_COMPOSED_FADE,
            REJECT_STRICT_FADE,
            REJECT_SHORT_VACUUM
        }

        /**
         * §8.3 minimum block-reason categories for selection output.
         * More specific internal reasons remain available in telemetry; selection decisions publish
         * these canonical codes so NO_TRADE output is spec-normalized.
         */
        public static String toSpecBlockReasonCode(Reason reason) {
            if (reason == null || reason == Reason.NONE) {
                return Reason.NONE.name();
            }
            switch (reason) {
                case DATA_NOT_OK:
                case BLOCKED_INTEGRITY_NOT_OK:
                    return "INTEGRITY_NOT_OK";
                case MODEL_WARMUP:
                    return "MODEL_WARMUP";
                case RISK_CAP:
                case THROTTLE:
                case REJECT_BREAKER:
                case BLOCKED_RISK_HALT:
                case REJECT_RISK:
                    return "RISK_LOCK";
                case BLOCKED_SESSION_GATE:
                    return "SESSION_FILTER";
                case BLOCKED_IN_COOLDOWN:
                    return "COOLDOWN";
                case BLOCKED_POSITION_NOT_FLAT:
                case BLOCKED_PENDING_ENTRY:
                    return "POSITION_NOT_FLAT";
                case DISABLED:
                case BLOCKED_STARTUP_WARMUP:
                    return "DISABLED";
                case P_FILL_LOW:
                case REJECT_P_FILL:
                    return "LOW_FILLABILITY";
                default:
                    return "LOW_CONFIDENCE";
            }
        }

        private volatile long icebergReloadDetected;
        private volatile long icebergReloadDetectedReplace;
        private volatile long icebergReloadDetectedCancelAdd;
        private volatile long icebergReplaceSeen;
        private volatile long icebergReplaceFound;
        private volatile long icebergReplaceSamePrice;
        private volatile long icebergReplaceSizeIncrease;
        private volatile long icebergReplaceSizeDecrease;
        private volatile long icebergReplacePriceChange;
        private volatile long icebergReplaceNotFound;
        private volatile long absorptionAttempted;
        private volatile long absorptionPromoted;
        private volatile long absorptionUpdated;
        private volatile long votGenerated;
        private volatile long virtualOnlyDueToIntegrity;
        private volatile long sweepClusterEmitted;
        private volatile long replaySparseSweepBridge;
        private volatile long replaySparseSweepBridgeClusters;
        private volatile long replaySparseSweepGapSavedNs;
        private volatile long replayAdjacentSweepCompose;
        private volatile long replayAdjacentSweepComposeClusters;
        private volatile long replayAdjacentSweepComposeGapNs;
        private volatile long replayAdjacentSweepComposeLevelsAdded;
        private volatile long singleLevelSweepClusters;
        private volatile long sweepIntoAbsorption;
        private volatile long fsmArmed;
        private volatile long fsmValidated;
        private volatile long fsmFired;
        private volatile long staleFiringRepair;
        private volatile long orderSent;
        private volatile long orderRejected;
        private volatile long paperTrades;
        private volatile long paperEntryFills;
        private volatile long paperExitFills;
        private volatile long paperEntryTimeouts;
        private volatile long lastPaperEntryFillNs;
        private volatile int lastPaperEntryFillPriceTicks;
        private volatile int lastPaperEntryFillSize;
        private volatile long lastPaperEntryNs;
        private volatile long lastPaperExitNs;
        private volatile int lastPaperEntryPriceTicks;
        private volatile int lastPaperExitPriceTicks;
        private volatile String lastPaperExitReason;
        private volatile double lastPaperPnlTicks;
        private volatile double lastPaperPnlUsd;
        private volatile double paperPnlTicksTotal;
        private volatile double paperPnlUsdTotal;
        private volatile String execMode = "LIVE";
        private final AtomicLongArray firedByAdmissionPath = new AtomicLongArray(AdmissionPath.values().length);
        private final AtomicLongArray paperTargetByAdmissionPath = new AtomicLongArray(AdmissionPath.values().length);
        private final AtomicLongArray paperStopByAdmissionPath = new AtomicLongArray(AdmissionPath.values().length);
        private final AtomicLongArray paperTimeoutByAdmissionPath = new AtomicLongArray(AdmissionPath.values().length);
        private final AtomicLongArray replayNearThresholdContinuationByAdmissionPath =
                new AtomicLongArray(AdmissionPath.values().length);
        private final AtomicLongArray blockedNoAbsorptionByAdmissionPath =
                new AtomicLongArray(AdmissionPath.values().length);
        private final AtomicLongArray noDisplacementByAdmissionPath =
                new AtomicLongArray(AdmissionPath.values().length);
        private volatile long strictBaselineAdmitted;
        private volatile long replayExceptionAdmitted;
        private volatile long strictBaselineBlockNoAbs;
        private volatile long replayExceptionBlockNoAbs;
        private volatile long strictBaselineNoDisplacement;
        private volatile long replayExceptionNoDisplacement;
        private volatile long strictBaselineRejectSweepWindow;
        private volatile long replayExceptionRejectSweepWindow;
        private volatile long strictSweepQualified;
        private volatile long strictSweepIntoAbsPassed;
        private volatile long strictSweepIntoAbsFailed;
        private volatile long strictAbsNoObserved;
        private volatile long strictAbsBelowFloor;
        private volatile long strictAbsExpired;
        private volatile long strictAbsInsufficientPersistence;
        private volatile long strictNoDisplacementObserved;
        private volatile long strictNoDisplacementExpired;
        private volatile long strictNoDisplacementKilled;
        private volatile long strictNoDisplacementRecovered;
        private volatile long strictPlaybookFadeSelected;
        private volatile long strictPlaybookVacuumSelected;
        private volatile long strictPlaybookNone;
        private final AtomicLongArray blockedNoAbsorptionByPlaybook =
                new AtomicLongArray(TelemetryPlaybook.values().length);
        private final AtomicLongArray noDisplacementByPlaybook =
                new AtomicLongArray(TelemetryPlaybook.values().length);
        private final AtomicLongArray firedByPlaybook = new AtomicLongArray(TelemetryPlaybook.values().length);
        private final AtomicLongArray paperTargetByPlaybook = new AtomicLongArray(TelemetryPlaybook.values().length);
        private final AtomicLongArray paperStopByPlaybook = new AtomicLongArray(TelemetryPlaybook.values().length);
        private final AtomicLongArray paperTimeoutByPlaybook = new AtomicLongArray(TelemetryPlaybook.values().length);
        private final AtomicLongArray paperEntryFillsByMode = new AtomicLongArray(PaperEntryFillMode.values().length);
        private final AtomicLongArray paperTargetByFillMode = new AtomicLongArray(PaperEntryFillMode.values().length);
        private final AtomicLongArray paperStopByFillMode = new AtomicLongArray(PaperEntryFillMode.values().length);
        private final AtomicLongArray paperTimeoutByFillMode = new AtomicLongArray(PaperEntryFillMode.values().length);
        private volatile AdmissionPath lastFiredAdmissionPath = AdmissionPath.NONE;
        private volatile AdmissionPath lastSentAdmissionPath = AdmissionPath.NONE;
        private volatile AdmissionPath activePaperAdmissionPath = AdmissionPath.NONE;
        private volatile AdmissionPath lastPaperTradeAdmissionPath = AdmissionPath.NONE;
        private volatile AdmissionPath lastReplayNearThresholdContinuationPath = AdmissionPath.NONE;
        private volatile TelemetryPlaybook lastFiredPlaybook = TelemetryPlaybook.NONE;
        private volatile TelemetryPlaybook lastSentPlaybook = TelemetryPlaybook.NONE;
        private volatile TelemetryPlaybook activePaperPlaybook = TelemetryPlaybook.NONE;
        private volatile TelemetryPlaybook lastPaperTradePlaybook = TelemetryPlaybook.NONE;
        private volatile PaperEntryFillMode lastPaperEntryFillMode = PaperEntryFillMode.NONE;
        private volatile PaperEntryFillMode activePaperFillMode = PaperEntryFillMode.NONE;
        private volatile PaperEntryFillMode lastPaperTradeFillMode = PaperEntryFillMode.NONE;
        /** Absorption gate debug sub-check: no_level | score_below | wrong_side | not_in_range | stale. */
        private volatile String lastAbsorptionFailReason;
        private volatile long replayNearThresholdAbsorptionContinuation;
        private volatile long replayLongVacuumSweepWindowSoftContinuation;
        private volatile long blockedNoAbsorption;
        private volatile long blockedSweepNotIntoAbs;
        private volatile long suppressedScoreBelowRearm;
        private volatile long suppressedWrongSideRearm;
        private volatile long suppressedStaleRearm;
        private volatile long suppressedNoDisplacementRearm;
        private volatile long suppressedPDirRearm;
        private volatile long suppressedPFillRearm;
        private volatile long frozenLocalEndTouchTruthUsed;
        private volatile long extendedNoDisplacementObservation;
        private volatile long strongNoDisplacementZoneParked;
        private volatile long parkedZoneHits;
        private volatile long parkedZoneReleasedByExpiry;
        private volatile long parkedZoneReleasedByDelta;
        private volatile long parkedZoneReleasedByAnchorShift;
        private volatile long parkedZoneReleasedByMajorAnchorShift;
        private volatile long parkedZoneMinorAnchorDriftIgnored;
        private volatile long parkedZoneExtendedOnHit;
        private volatile long parkedZoneStrongDurationApplied;
        private volatile long absFailNoLevel;
        private volatile long absFailScoreBelow;
        private volatile long absFailWrongSide;
        private volatile long absFailNotInRange;
        private volatile long absFailStale;
        private volatile long blockedVot;
        private volatile long blockedIntegrityNotOk;
        private volatile long integrityBlocksDueToActiveState;
        private volatile long integrityBlocksDueToHoldoff;
        private volatile long integrityBlocksDueToRecoveryCooldown;
        private volatile long integrityBlocksDueToStaleCarry;
        private volatile long integrityBlocksCleared;
        private volatile String latestIntegrityBlockCause = "notBlocked";
        private volatile long blockedInCooldown;
        private volatile long blockedRiskHalt;
        private volatile long blockedStartupWarmup;
        private volatile long blockedSessionGate;
        private volatile long blockedPositionNotFlat;
        private volatile long blockedPendingEntry;
        private volatile long blockedDisabled;
        private volatile long rejectSweepMinVol;
        private volatile long rejectSweepWindow;
        private volatile long rejectSweepWindowReplayLate;
        private volatile long rejectSweepWindowStrict;
        private volatile long replaySweepWindowSoftContinuation;
        private volatile long replaySweepWindowGraceApplied;
        private volatile long replaySparseDistributionReferenceWindows;
        private volatile long rejectSweepMinLevels;
        private volatile long rejectSweepZ;
        private volatile long rejectDistConfidence;
        private volatile long rejectGuardrail;
        private volatile long rejectPDir;
        private volatile long rejectPFill;
        private volatile long rejectRisk;
        private volatile long rejectArtifactFade;
        private volatile long rejectComposedFade;
        private volatile long rejectStrictFade;
        private volatile long rejectShortVacuum;
        private volatile long dataNotOk;
        private volatile long distNone;
        private volatile long noDisplacement;
        private volatile long distConfLow;
        private volatile long modelWarmup;
        private volatile long pDirLow;
        private volatile long pFillLow;
        private volatile long markoutGuardrail;
        private volatile long riskCap;
        private volatile long throttle;
        private volatile long rejectBreaker;
        private volatile long riskPositionLimit;
        private volatile long riskConsecutiveLoss;
        private volatile long riskMaxTrades;
        private volatile long riskMaxRejects;
        private volatile long riskMaxDailyLoss;
        private volatile Reason lastReason = Reason.NONE;
        /** §4.3: Last integrity state transition (prev -> next reason=... at timestamp) for telemetry. */
        private volatile String lastIntegrityTransition;
        private volatile String engineState = EngineLifecycleFsm.State.INIT.name();
        private volatile String lastEngineTransition;
        private volatile String positionState = PositionExecutionFsm.State.FLAT.name();
        private volatile String lastPositionTransition;
        private volatile double lastSweepZ = Double.NaN;
        private volatile int lastLevelsCleared = Integer.MIN_VALUE;
        private volatile long lastSweepRawDurationNs = -1L;
        private volatile long lastSweepEffectiveDurationNs = -1L;
        private volatile long lastSweepWindowThresholdNs = -1L;
        private volatile long lastSweepWindowGraceNs = 0L;
        private volatile int lastSweepReplaySparseBridgeCount = 0;
        private volatile int lastSweepReplayAdjacentComposeCount = 0;
        private volatile double lastAcceptedSweepZ = Double.NaN;
        private volatile int lastAcceptedLevelsCleared = Integer.MIN_VALUE;
        private volatile double lastRejectedSweepZ = Double.NaN;
        private volatile int lastRejectedLevelsCleared = Integer.MIN_VALUE;
        private volatile Reason lastRejectedSweepReason;
        private volatile double lastAbsorptionZ = Double.NaN;
        private volatile int lastAbsorptionPrice = Integer.MIN_VALUE;
        private volatile byte lastSweepIntoAbs = -1;
        private volatile double lastPDir = Double.NaN;
        private volatile double lastPFill = Double.NaN;
        private volatile int lastWarmupSamples = -1;
        private volatile int lastWarmupTotal = -1;
        private volatile RiskManager.RiskResult lastRiskResult;
        private volatile RiskManager.RiskReason lastRiskReason = RiskManager.RiskReason.NONE;
        private volatile double maxZAbsSeen = Double.NaN;
        private volatile long maxAbsCandidatePersistMs = -1L;
        private volatile byte lastBlockedSweepSellAggressor = -1;
        private volatile byte lastBlockedSweepDominantSide = Layouts.SIDE_UNKNOWN;
        private volatile int lastBlockedSweepMinPrice = Integer.MIN_VALUE;
        private volatile int lastBlockedSweepMaxPrice = Integer.MIN_VALUE;
        private volatile int lastBlockedSweepEndPrice = Integer.MIN_VALUE;
        private volatile int lastBlockedSweepDominantPrice = Integer.MIN_VALUE;
        private volatile int lastBlockedSweepImpactProximityTicks = Integer.MIN_VALUE;
        private volatile int lastBlockedSweepBestBid = Integer.MIN_VALUE;
        private volatile int lastBlockedSweepBestAsk = Integer.MIN_VALUE;
        private volatile double lastBlockedSweepExpectedSideEndZ = Double.NaN;
        private volatile double lastBlockedSweepOppositeSideEndZ = Double.NaN;
        private volatile byte lastBlockedSweepDirectionOk = -1;
        private volatile byte lastBlockedSweepInRange = -1;
        private volatile byte lastBlockedSweepWithinProximity = -1;
        private volatile String lastBlockedSweepSubCheck;

        // P_dir and P_fill histogram tracking (10 buckets: 0.0-0.1, 0.1-0.2, ... 0.9-1.0)
        private final long[] pDirHistogram = new long[10];
        private final long[] pFillHistogram = new long[10];
        private volatile long pDirSampleCount = 0;
        private volatile long pFillSampleCount = 0;
        private volatile double pDirSum = 0.0;
        private volatile double pFillSum = 0.0;
        private volatile double pDirSumSq = 0.0;
        private volatile double pFillSumSq = 0.0;
        private volatile double pDirMin = Double.MAX_VALUE;
        private volatile double pDirMax = Double.MIN_VALUE;
        private volatile double pFillMin = Double.MAX_VALUE;
        private volatile double pFillMax = Double.MIN_VALUE;

        public void onIcebergReloadDetected() {
            onIcebergReloadDetectedReplace();
        }

        public void onIcebergReloadDetectedReplace() {
            icebergReloadDetectedReplace++;
            icebergReloadDetected++;
            lastReason = Reason.ICEBERG_RELOAD_DETECTED;
        }

        public void onIcebergReloadDetectedCancelAdd() {
            icebergReloadDetectedCancelAdd++;
            icebergReloadDetected++;
            lastReason = Reason.ICEBERG_RELOAD_DETECTED;
        }

        public void onIcebergReplaceSeen() {
            icebergReplaceSeen++;
        }

        public void onIcebergReplaceFound() {
            icebergReplaceFound++;
        }

        public void onIcebergReplaceSamePrice() {
            icebergReplaceSamePrice++;
        }

        public void onIcebergReplaceSizeIncrease() {
            icebergReplaceSizeIncrease++;
        }

        public void onIcebergReplaceSizeDecrease() {
            icebergReplaceSizeDecrease++;
        }

        public void onIcebergReplacePriceChange() {
            icebergReplacePriceChange++;
        }

        public void onIcebergReplaceNotFound() {
            icebergReplaceNotFound++;
        }

        public void onAbsorptionAttempted() {
            absorptionAttempted++;
        }

        public void onAbsorptionPromoted() {
            absorptionPromoted++;
        }

        public long icebergReloadDetected() {
            return icebergReloadDetected;
        }

        public long icebergReplaceSeen() {
            return icebergReplaceSeen;
        }

        public long icebergReplaceFound() {
            return icebergReplaceFound;
        }

        public long icebergReplaceSamePrice() {
            return icebergReplaceSamePrice;
        }

        public long icebergReplaceSizeIncrease() {
            return icebergReplaceSizeIncrease;
        }

        public long icebergReplaceSizeDecrease() {
            return icebergReplaceSizeDecrease;
        }

        public long icebergReplacePriceChange() {
            return icebergReplacePriceChange;
        }

        public long icebergReplaceNotFound() {
            return icebergReplaceNotFound;
        }

        public long icebergReloadDetectedReplace() {
            return icebergReloadDetectedReplace;
        }

        public long icebergReloadDetectedCancelAdd() {
            return icebergReloadDetectedCancelAdd;
        }

        public long absorptionAttempted() {
            return absorptionAttempted;
        }

        public long absorptionPromoted() {
            return absorptionPromoted;
        }

        public void onAbsorptionUpdated() {
            absorptionUpdated++;
            lastReason = Reason.ABSORPTION_UPDATED;
        }

        public void onVotGenerated() {
            votGenerated++;
        }

        public void onVirtualOnlyDueToIntegrity() {
            virtualOnlyDueToIntegrity++;
            lastReason = Reason.DATA_NOT_OK;
        }

        public void onSweepClusterEmitted(int levelsCleared, int replaySparseBridgeCount) {
            sweepClusterEmitted++;
            if (levelsCleared <= 1) {
                singleLevelSweepClusters++;
            }
            if (replaySparseBridgeCount > 0) {
                replaySparseSweepBridgeClusters++;
            }
            lastReason = Reason.SWEEP_CLUSTER_EMITTED;
        }

        public void onReplaySparseSweepBridge(long savedGapNs) {
            replaySparseSweepBridge++;
            if (savedGapNs > 0L) {
                replaySparseSweepGapSavedNs += savedGapNs;
            }
        }

        public void onReplayAdjacentSweepCompose(int levelsAdded, long gapNs) {
            replayAdjacentSweepCompose++;
            if (levelsAdded > 0) {
                replayAdjacentSweepComposeLevelsAdded += levelsAdded;
            }
            if (gapNs > 0L) {
                replayAdjacentSweepComposeGapNs += gapNs;
            }
        }

        public void onReplayAdjacentSweepComposeClusterEmitted() {
            replayAdjacentSweepComposeClusters++;
        }

        public void onSweepIntoAbsorption() {
            sweepIntoAbsorption++;
            lastReason = Reason.SWEEP_INTO_ABSORPTION;
        }

        public void onFsmArmed() {
            fsmArmed++;
            lastReason = Reason.FSM_ARMED;
        }

        public void onFsmValidated() {
            fsmValidated++;
            lastReason = Reason.FSM_VALIDATED;
        }

        public void onFsmFired() {
            onFsmFired(AdmissionPath.STRICT, TelemetryPlaybook.NONE);
        }

        public void onFsmFired(AdmissionPath admissionPath) {
            onFsmFired(admissionPath, TelemetryPlaybook.NONE);
        }

        public void onFsmFired(AdmissionPath admissionPath, TelemetryPlaybook playbook) {
            fsmFired++;
            lastReason = Reason.FSM_FIRED;
            AdmissionPath normalized = normalizeAdmissionPath(admissionPath);
            TelemetryPlaybook normalizedPlaybook = normalizePlaybook(playbook);
            lastFiredAdmissionPath = normalized;
            lastFiredPlaybook = normalizedPlaybook;
            firedByAdmissionPath.incrementAndGet(normalized.ordinal());
            firedByPlaybook.incrementAndGet(normalizedPlaybook.ordinal());
            if (isReplayExceptionAdmissionPath(normalized)) {
                replayExceptionAdmitted++;
            } else {
                strictBaselineAdmitted++;
            }
        }

        public void onStaleFiringRepair() {
            staleFiringRepair++;
            lastReason = Reason.STALE_FIRING_REPAIR;
        }

        public void onOrderSent() {
            onOrderSent(lastFiredAdmissionPath, lastFiredPlaybook);
        }

        public void onOrderSent(AdmissionPath admissionPath) {
            onOrderSent(admissionPath, lastFiredPlaybook);
        }

        public void onOrderSent(AdmissionPath admissionPath, TelemetryPlaybook playbook) {
            orderSent++;
            lastReason = Reason.ORDER_SENT;
            AdmissionPath normalized = normalizeAdmissionPath(admissionPath);
            TelemetryPlaybook normalizedPlaybook = normalizePlaybook(playbook);
            lastSentAdmissionPath = normalized;
            lastSentPlaybook = normalizedPlaybook;
            if ("PAPER".equals(execMode)) {
                activePaperAdmissionPath = normalized;
                activePaperPlaybook = normalizedPlaybook;
            }
        }

        public void recordPaperEntryFill(long entryNs, int entryPriceTicks, int size) {
            recordPaperEntryFill(entryNs, entryPriceTicks, size, PaperEntryFillMode.NATURAL);
        }

        public void recordPaperEntryFill(long entryNs, int entryPriceTicks, int size, PaperEntryFillMode fillMode) {
            paperEntryFills++;
            lastPaperEntryFillNs = entryNs;
            lastPaperEntryFillPriceTicks = entryPriceTicks;
            lastPaperEntryFillSize = size;
            PaperEntryFillMode normalizedFillMode = normalizePaperEntryFillMode(fillMode);
            lastPaperEntryFillMode = normalizedFillMode;
            activePaperFillMode = normalizedFillMode;
            paperEntryFillsByMode.incrementAndGet(normalizedFillMode.ordinal());
        }

        public void recordPaperTrade(long entryNs, long exitNs, int entryPriceTicks, int exitPriceTicks,
                                     String exitReason, double pnlTicks, double pnlUsd) {
            AdmissionPath admissionPath = activePaperAdmissionPath != AdmissionPath.NONE
                    ? activePaperAdmissionPath
                    : normalizeAdmissionPath(lastSentAdmissionPath != AdmissionPath.NONE
                    ? lastSentAdmissionPath : lastFiredAdmissionPath);
            TelemetryPlaybook playbook = activePaperPlaybook != TelemetryPlaybook.NONE
                    ? activePaperPlaybook
                    : normalizePlaybook(lastSentPlaybook != TelemetryPlaybook.NONE
                    ? lastSentPlaybook : lastFiredPlaybook);
            PaperEntryFillMode fillMode = activePaperFillMode != PaperEntryFillMode.NONE
                    ? activePaperFillMode
                    : (com.asd.v12_2.core.exec.PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT.equals(exitReason)
                    ? PaperEntryFillMode.NONE
                    : lastPaperEntryFillMode);
            if (com.asd.v12_2.core.exec.PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT.equals(exitReason)) {
                paperEntryTimeouts++;
                paperTimeoutByAdmissionPath.incrementAndGet(admissionPath.ordinal());
                paperTimeoutByPlaybook.incrementAndGet(playbook.ordinal());
                paperTimeoutByFillMode.incrementAndGet(normalizePaperEntryFillMode(fillMode).ordinal());
            } else {
                paperTrades++;
                paperExitFills++;
                if (com.asd.v12_2.core.exec.PaperExecutionAdapter.EXIT_TARGET_HIT.equals(exitReason)) {
                    paperTargetByAdmissionPath.incrementAndGet(admissionPath.ordinal());
                    paperTargetByPlaybook.incrementAndGet(playbook.ordinal());
                    paperTargetByFillMode.incrementAndGet(normalizePaperEntryFillMode(fillMode).ordinal());
                } else if (com.asd.v12_2.core.exec.PaperExecutionAdapter.EXIT_STOP_HIT.equals(exitReason)) {
                    paperStopByAdmissionPath.incrementAndGet(admissionPath.ordinal());
                    paperStopByPlaybook.incrementAndGet(playbook.ordinal());
                    paperStopByFillMode.incrementAndGet(normalizePaperEntryFillMode(fillMode).ordinal());
                }
            }
            lastPaperEntryNs = entryNs;
            lastPaperExitNs = exitNs;
            lastPaperEntryPriceTicks = entryPriceTicks;
            lastPaperExitPriceTicks = exitPriceTicks;
            lastPaperExitReason = exitReason;
            lastPaperPnlTicks = pnlTicks;
            lastPaperPnlUsd = pnlUsd;
            paperPnlTicksTotal += pnlTicks;
            paperPnlUsdTotal += pnlUsd;
            lastPaperTradeAdmissionPath = admissionPath;
            lastPaperTradePlaybook = playbook;
            lastPaperTradeFillMode = normalizePaperEntryFillMode(fillMode);
            activePaperAdmissionPath = AdmissionPath.NONE;
            activePaperPlaybook = TelemetryPlaybook.NONE;
            activePaperFillMode = PaperEntryFillMode.NONE;
        }

        public void setExecMode(String mode) {
            execMode = mode != null ? mode : "LIVE";
        }

        public void onOrderRejected() {
            orderRejected++;
            lastReason = Reason.ORDER_REJECTED;
        }

        public void onBlockedNoAbsorption() {
            onBlockedNoAbsorption(AdmissionPath.NONE, TelemetryPlaybook.NONE);
        }

        public void onBlockedNoAbsorption(AdmissionPath admissionPath) {
            onBlockedNoAbsorption(admissionPath, TelemetryPlaybook.NONE);
        }

        public void onBlockedNoAbsorption(AdmissionPath admissionPath, TelemetryPlaybook playbook) {
            blockedNoAbsorption++;
            AdmissionPath normalized = normalizeAdmissionPath(admissionPath);
            TelemetryPlaybook normalizedPlaybook = normalizePlaybook(playbook);
            blockedNoAbsorptionByAdmissionPath.incrementAndGet(normalized.ordinal());
            if (normalizedPlaybook != TelemetryPlaybook.NONE) {
                blockedNoAbsorptionByPlaybook.incrementAndGet(normalizedPlaybook.ordinal());
            }
            if (isReplayExceptionAdmissionPath(normalized)) {
                replayExceptionBlockNoAbs++;
            } else {
                strictBaselineBlockNoAbs++;
            }
            lastReason = Reason.BLOCKED_NO_ABSORPTION;
        }

        public void onBlockedSweepNotIntoAbs() {
            blockedSweepNotIntoAbs++;
            lastReason = Reason.BLOCKED_SWEEP_NOT_INTO_ABS;
        }

        public void onSuppressedScoreBelowRearm() {
            suppressedScoreBelowRearm++;
            lastReason = Reason.BLOCKED_NO_ABSORPTION;
        }

        public void onSuppressedWrongSideRearm() {
            suppressedWrongSideRearm++;
            lastReason = Reason.BLOCKED_SWEEP_NOT_INTO_ABS;
        }

        public void onSuppressedStaleRearm() {
            suppressedStaleRearm++;
            lastReason = Reason.BLOCKED_SWEEP_NOT_INTO_ABS;
        }

        public void onSuppressedNoDisplacementRearm() {
            suppressedNoDisplacementRearm++;
            lastReason = Reason.NO_DISPLACEMENT;
        }

        public void onSuppressedPDirRearm() {
            suppressedPDirRearm++;
            lastReason = Reason.P_DIR_LOW;
        }

        public void onSuppressedPFillRearm() {
            suppressedPFillRearm++;
            lastReason = Reason.P_FILL_LOW;
        }

        public void onFrozenLocalEndTouchTruthUsed() {
            frozenLocalEndTouchTruthUsed++;
        }

        public void onReplayNearThresholdAbsorptionContinuation() {
            onReplayNearThresholdAbsorptionContinuation(AdmissionPath.NONE);
        }

        public void onReplayNearThresholdAbsorptionContinuation(AdmissionPath admissionPath) {
            replayNearThresholdAbsorptionContinuation++;
            AdmissionPath normalized = admissionPath == null ? AdmissionPath.NONE : admissionPath;
            lastReplayNearThresholdContinuationPath = normalized;
            if (normalized != AdmissionPath.NONE) {
                replayNearThresholdContinuationByAdmissionPath.incrementAndGet(normalized.ordinal());
            }
            lastAbsorptionFailReason = "ok";
        }

        public void onReplaySweepWindowGraceApplied() {
            replaySweepWindowGraceApplied++;
        }

        public void onReplaySweepWindowSoftContinuation() {
            replaySweepWindowSoftContinuation++;
        }

        public void onReplayLongVacuumSweepWindowSoftContinuation() {
            replayLongVacuumSweepWindowSoftContinuation++;
        }

        public void onReplaySparseDistributionReferenceWindow() {
            replaySparseDistributionReferenceWindows++;
        }

        public void recordSweepWindowContext(long thresholdNs, long graceNs) {
            lastSweepWindowThresholdNs = thresholdNs;
            lastSweepWindowGraceNs = Math.max(0L, graceNs);
        }

        public void onExtendedNoDisplacementObservation() {
            extendedNoDisplacementObservation++;
            lastReason = Reason.NO_DISPLACEMENT;
        }

        public void onStrongNoDisplacementZoneParked() {
            strongNoDisplacementZoneParked++;
            lastReason = Reason.NO_DISPLACEMENT;
        }

        public void onParkedZoneHit() {
            parkedZoneHits++;
        }

        public void onParkedZoneReleasedByExpiry() {
            parkedZoneReleasedByExpiry++;
        }

        public void onParkedZoneReleasedByDelta() {
            parkedZoneReleasedByDelta++;
        }

        public void onParkedZoneReleasedByAnchorShift() {
            parkedZoneReleasedByAnchorShift++;
        }

        public void onParkedZoneReleasedByMajorAnchorShift() {
            parkedZoneReleasedByMajorAnchorShift++;
        }

        public void onParkedZoneMinorAnchorDriftIgnored() {
            parkedZoneMinorAnchorDriftIgnored++;
        }

        public void onParkedZoneExtendedOnHit() {
            parkedZoneExtendedOnHit++;
        }

        public void onParkedZoneStrongDurationApplied() {
            parkedZoneStrongDurationApplied++;
        }

        public void onBlockedVot() {
            blockedVot++;
            lastReason = Reason.BLOCKED_VOT;
        }

        public void onBlockedIntegrityNotOk() {
            blockedIntegrityNotOk++;
            lastReason = Reason.BLOCKED_INTEGRITY_NOT_OK;
        }

        public void onIntegrityBlockDueToState() {
            integrityBlocksDueToActiveState++;
            latestIntegrityBlockCause = "activeIntegrityState";
        }

        public void onIntegrityBlockDueToActiveState() {
            onIntegrityBlockDueToState();
        }

        public void onIntegrityBlockDueToHoldoff() {
            integrityBlocksDueToHoldoff++;
            latestIntegrityBlockCause = "holdoff";
        }

        public void onIntegrityBlockDueToRecoveryCooldown() {
            integrityBlocksDueToRecoveryCooldown++;
            latestIntegrityBlockCause = "recoveryCooldown";
        }

        public void onIntegrityBlockDueToStaleCarry() {
            integrityBlocksDueToStaleCarry++;
            latestIntegrityBlockCause = "staleCarry";
        }

        public void onIntegrityBlocksCleared() {
            integrityBlocksCleared++;
            latestIntegrityBlockCause = "notBlocked";
        }

        public void onBlockedInCooldown() {
            blockedInCooldown++;
            lastReason = Reason.BLOCKED_IN_COOLDOWN;
        }

        public void onBlockedRiskHalt() {
            blockedRiskHalt++;
            lastReason = Reason.BLOCKED_RISK_HALT;
        }

        public void onBlockedStartupWarmup() {
            blockedStartupWarmup++;
            lastReason = Reason.BLOCKED_STARTUP_WARMUP;
        }

        public void onBlockedSessionGate() {
            blockedSessionGate++;
            lastReason = Reason.BLOCKED_SESSION_GATE;
        }

        public void onBlockedPositionNotFlat() {
            blockedPositionNotFlat++;
            lastReason = Reason.BLOCKED_POSITION_NOT_FLAT;
        }

        public void onBlockedPendingEntry() {
            blockedPendingEntry++;
            lastReason = Reason.BLOCKED_PENDING_ENTRY;
        }

        public void onRejectSweepMinVol() {
            // Deprecated in v12.2.2: sweep min-volume gate is disabled.
        }

        public void onRejectSweepWindow(boolean replayLate) {
            rejectSweepWindow++;
            if (replayLate) {
                rejectSweepWindowReplayLate++;
                replayExceptionRejectSweepWindow++;
            } else {
                rejectSweepWindowStrict++;
                strictBaselineRejectSweepWindow++;
            }
            lastReason = Reason.REJECT_SWEEP_WINDOW;
        }

        public void onRejectSweepMinLevels() {
            rejectSweepMinLevels++;
            lastReason = Reason.REJECT_SWEEP_MIN_LEVELS;
        }

        public void onRejectSweepZ() {
            rejectSweepZ++;
            lastReason = Reason.REJECT_SWEEP_Z;
        }

        public void onStrictSweepQualified() {
            strictSweepQualified++;
        }

        public void onStrictSweepIntoAbsPassed() {
            strictSweepIntoAbsPassed++;
        }

        public void onStrictSweepIntoAbsFailed() {
            strictSweepIntoAbsFailed++;
        }

        public void recordStrictAbsorptionFailure(String reason, boolean hasLevel) {
            if (reason == null) {
                return;
            }
            switch (reason) {
                case "no_level":
                    strictAbsNoObserved++;
                    break;
                case "score_below":
                    if (hasLevel) {
                        strictAbsBelowFloor++;
                    } else {
                        strictAbsInsufficientPersistence++;
                    }
                    break;
                case "stale":
                    strictAbsExpired++;
                    break;
                default:
                    break;
            }
        }

        public void onStrictNoDisplacementObserved() {
            strictNoDisplacementObserved++;
        }

        public void onStrictNoDisplacementExpired() {
            strictNoDisplacementExpired++;
        }

        public void onStrictNoDisplacementKilled() {
            strictNoDisplacementKilled++;
        }

        public void onStrictNoDisplacementRecovered() {
            strictNoDisplacementRecovered++;
        }

        public void onStrictPlaybookFadeSelected() {
            strictPlaybookFadeSelected++;
        }

        public void onStrictPlaybookVacuumSelected() {
            strictPlaybookVacuumSelected++;
        }

        public void onStrictPlaybookNone() {
            strictPlaybookNone++;
        }

        public void onRejectDistConfidence() {
            rejectDistConfidence++;
            lastReason = Reason.REJECT_DIST_CONFIDENCE;
        }

        public void onRejectGuardrail() {
            rejectGuardrail++;
            lastReason = Reason.REJECT_GUARDRAIL;
        }

        public void onRejectPDir() {
            rejectPDir++;
            lastReason = Reason.REJECT_P_DIR;
        }

        public void onRejectPFill() {
            rejectPFill++;
            lastReason = Reason.REJECT_P_FILL;
        }

        public void onRejectRisk() {
            rejectRisk++;
            lastReason = Reason.REJECT_RISK;
        }

        public void onGateReject(Reason reason) {
            onGateReject(reason, AdmissionPath.NONE, TelemetryPlaybook.NONE);
        }

        public void onGateReject(Reason reason, AdmissionPath admissionPath) {
            onGateReject(reason, admissionPath, TelemetryPlaybook.NONE);
        }

        public void onGateReject(Reason reason, AdmissionPath admissionPath, TelemetryPlaybook playbook) {
            if (reason == null) {
                return;
            }
            AdmissionPath normalized = normalizeAdmissionPath(admissionPath);
            TelemetryPlaybook normalizedPlaybook = normalizePlaybook(playbook);
            switch (reason) {
                case DATA_NOT_OK:
                    dataNotOk++;
                    break;
                case DIST_NONE:
                    distNone++;
                    break;
                case NO_DISPLACEMENT:
                    noDisplacement++;
                    noDisplacementByAdmissionPath.incrementAndGet(normalized.ordinal());
                    if (normalizedPlaybook != TelemetryPlaybook.NONE) {
                        noDisplacementByPlaybook.incrementAndGet(normalizedPlaybook.ordinal());
                    }
                    if (isReplayExceptionAdmissionPath(normalized)) {
                        replayExceptionNoDisplacement++;
                    } else {
                        strictBaselineNoDisplacement++;
                    }
                    break;
                case DIST_CONF_LOW:
                    distConfLow++;
                    rejectDistConfidence++;
                    break;
                case MODEL_WARMUP:
                    modelWarmup++;
                    break;
                case P_DIR_LOW:
                    pDirLow++;
                    rejectPDir++;  // Also increment for ALIVE message
                    break;
                case P_FILL_LOW:
                    pFillLow++;
                    rejectPFill++;  // Also increment for ALIVE message
                    break;
                case MARKOUT_GUARDRAIL:
                    markoutGuardrail++;
                    rejectGuardrail++;  // Also increment for ALIVE message
                    break;
                case RISK_CAP:
                    riskCap++;
                    rejectRisk++;  // Also increment for ALIVE message
                    break;
                case REJECT_ARTIFACT_FADE:
                    rejectArtifactFade++;
                    break;
                case REJECT_COMPOSED_FADE:
                    rejectComposedFade++;
                    break;
                case REJECT_STRICT_FADE:
                    rejectStrictFade++;
                    break;
                case REJECT_SHORT_VACUUM:
                    rejectShortVacuum++;
                    break;
                case THROTTLE:
                    throttle++;
                    break;
                case REJECT_BREAKER:
                    rejectBreaker++;
                    break;
                case DISABLED:
                    blockedDisabled++;
                    break;
                default:
                    break;
            }
            lastReason = reason;
        }

        public void recordSweepMetrics(double sweepZ, int levelsCleared, double absZ,
                                       int absPrice, boolean sweepIntoAbs,
                                       long rawDurationNs, long effectiveDurationNs,
                                       int replaySparseBridgeCount,
                                       int replayAdjacentComposeCount) {
            lastSweepZ = sweepZ;
            lastLevelsCleared = levelsCleared;
            lastSweepRawDurationNs = rawDurationNs;
            lastSweepEffectiveDurationNs = effectiveDurationNs;
            lastSweepReplaySparseBridgeCount = replaySparseBridgeCount;
            lastSweepReplayAdjacentComposeCount = replayAdjacentComposeCount;
            lastAbsorptionZ = absZ;
            lastAbsorptionPrice = absPrice;
            lastSweepIntoAbs = (byte) (sweepIntoAbs ? 1 : 0);
            if (sweepIntoAbs) {
                lastAbsorptionFailReason = "ok";
                lastAcceptedSweepZ = sweepZ;
                lastAcceptedLevelsCleared = levelsCleared;
            }
        }

        public void recordRejectedSweepMetrics(double sweepZ, int levelsCleared, Reason reason,
                                               long rawDurationNs, long effectiveDurationNs,
                                               int replaySparseBridgeCount,
                                               int replayAdjacentComposeCount) {
            lastRejectedSweepZ = sweepZ;
            lastRejectedLevelsCleared = levelsCleared;
            lastRejectedSweepReason = reason;
            lastSweepZ = sweepZ;
            lastLevelsCleared = levelsCleared;
            lastSweepRawDurationNs = rawDurationNs;
            lastSweepEffectiveDurationNs = effectiveDurationNs;
            lastSweepReplaySparseBridgeCount = replaySparseBridgeCount;
            lastSweepReplayAdjacentComposeCount = replayAdjacentComposeCount;
            lastSweepIntoAbs = -1;
        }

        public void recordWarmupSamples(int samples, int total) {
            lastWarmupSamples = samples;
            lastWarmupTotal = total;
        }

        public void recordPDir(double value) {
            lastPDir = value;
            // Update histogram and running stats
            if (!Double.isNaN(value) && value >= 0.0 && value <= 1.0) {
                int bucket = Math.min(9, (int) (value * 10));
                pDirHistogram[bucket]++;
                pDirSampleCount++;
                pDirSum += value;
                pDirSumSq += value * value;
                if (value < pDirMin) pDirMin = value;
                if (value > pDirMax) pDirMax = value;
            }
        }

        public void recordPFill(double value) {
            lastPFill = value;
            // Update histogram and running stats
            if (!Double.isNaN(value) && value >= 0.0 && value <= 1.0) {
                int bucket = Math.min(9, (int) (value * 10));
                pFillHistogram[bucket]++;
                pFillSampleCount++;
                pFillSum += value;
                pFillSumSq += value * value;
                if (value < pFillMin) pFillMin = value;
                if (value > pFillMax) pFillMax = value;
            }
        }

        public void recordRiskResult(RiskManager.RiskResult result) {
            recordRiskResult(result, RiskManager.RiskReason.NONE);
        }

        public void recordRiskResult(RiskManager.RiskResult result, RiskManager.RiskReason reason) {
            lastRiskResult = result;
            lastRiskReason = reason != null ? reason : RiskManager.RiskReason.NONE;
            if (reason == null || reason == RiskManager.RiskReason.NONE) {
                return;
            }
            switch (reason) {
                case POSITION_LIMIT:
                    riskPositionLimit++;
                    break;
                case CONSEC_LOSS:
                    riskConsecutiveLoss++;
                    break;
                case MAX_TRADES:
                    riskMaxTrades++;
                    break;
                case MAX_REJECTS:
                    riskMaxRejects++;
                    break;
                case MAX_DAILY_LOSS:
                    riskMaxDailyLoss++;
                    break;
                default:
                    break;
            }
        }

        public void recordMaxZAbsSeen(double value) {
            maxZAbsSeen = value;
        }

        public void recordMaxAbsCandidatePersistMs(long value) {
            maxAbsCandidatePersistMs = value;
        }

        public void recordSweepBlockDetails(boolean sellAggressor, int minPrice, int maxPrice, int endPrice,
                                            byte dominantSide, int dominantPrice, int impactProximityTicks,
                                            int bestBid, int bestAsk, double expectedSideEndZ,
                                            double oppositeSideEndZ, String subCheck) {
            lastBlockedSweepSellAggressor = (byte) (sellAggressor ? 1 : 0);
            lastBlockedSweepMinPrice = minPrice;
            lastBlockedSweepMaxPrice = maxPrice;
            lastBlockedSweepEndPrice = endPrice;
            lastBlockedSweepDominantSide = dominantSide;
            lastBlockedSweepDominantPrice = dominantPrice;
            lastBlockedSweepImpactProximityTicks = impactProximityTicks;
            lastBlockedSweepBestBid = bestBid;
            lastBlockedSweepBestAsk = bestAsk;
            lastBlockedSweepExpectedSideEndZ = expectedSideEndZ;
            lastBlockedSweepOppositeSideEndZ = oppositeSideEndZ;
            boolean directionOk = (dominantSide == Layouts.SIDE_BID && sellAggressor)
                    || (dominantSide == Layouts.SIDE_ASK && !sellAggressor);
            lastBlockedSweepDirectionOk = (byte) (directionOk ? 1 : 0);
            boolean inRange = dominantPrice != Integer.MIN_VALUE
                    && minPrice != Integer.MIN_VALUE
                    && maxPrice != Integer.MIN_VALUE
                    && dominantPrice >= Math.min(minPrice, maxPrice)
                    && dominantPrice <= Math.max(minPrice, maxPrice);
            lastBlockedSweepInRange = (byte) (inRange ? 1 : 0);
            boolean withinProximity = false;
            if (dominantPrice != Integer.MIN_VALUE && endPrice != Integer.MIN_VALUE && impactProximityTicks >= 0) {
                withinProximity = Math.abs(dominantPrice - endPrice) <= impactProximityTicks;
            }
            lastBlockedSweepWithinProximity = (byte) (withinProximity ? 1 : 0);
            lastBlockedSweepSubCheck = subCheck != null ? subCheck : "unknown";
        }

        public double lastSweepZ() {
            return lastSweepZ;
        }

        public int lastLevelsCleared() {
            return lastLevelsCleared;
        }

        public long lastSweepRawDurationNs() {
            return lastSweepRawDurationNs;
        }

        public long lastSweepEffectiveDurationNs() {
            return lastSweepEffectiveDurationNs;
        }

        public long lastSweepWindowThresholdNs() {
            return lastSweepWindowThresholdNs;
        }

        public long lastSweepWindowGraceNs() {
            return lastSweepWindowGraceNs;
        }

        public int lastSweepReplaySparseBridgeCount() {
            return lastSweepReplaySparseBridgeCount;
        }

        public int lastSweepReplayAdjacentComposeCount() {
            return lastSweepReplayAdjacentComposeCount;
        }

        public double lastAcceptedSweepZ() {
            return lastAcceptedSweepZ;
        }

        public int lastAcceptedLevelsCleared() {
            return lastAcceptedLevelsCleared;
        }

        public double lastRejectedSweepZ() {
            return lastRejectedSweepZ;
        }

        public int lastRejectedLevelsCleared() {
            return lastRejectedLevelsCleared;
        }

        public Reason lastRejectedSweepReason() {
            return lastRejectedSweepReason;
        }

        public double lastAbsorptionZ() {
            return lastAbsorptionZ;
        }

        public int lastAbsorptionPrice() {
            return lastAbsorptionPrice;
        }

        public byte lastSweepIntoAbs() {
            return lastSweepIntoAbs;
        }

        public double lastPDir() {
            return lastPDir;
        }

        public double lastPFill() {
            return lastPFill;
        }

        public int lastWarmupSamples() {
            return lastWarmupSamples;
        }

        public int lastWarmupTotal() {
            return lastWarmupTotal;
        }

        public RiskManager.RiskResult lastRiskResult() {
            return lastRiskResult;
        }

        public RiskManager.RiskReason lastRiskReason() {
            return lastRiskReason;
        }

        public double maxZAbsSeen() {
            return maxZAbsSeen;
        }

        public long maxAbsCandidatePersistMs() {
            return maxAbsCandidatePersistMs;
        }

        public boolean hasSweepBlockDetails() {
            return lastBlockedSweepEndPrice != Integer.MIN_VALUE;
        }

        public String lastBlockedSweepSide() {
            if (lastBlockedSweepSellAggressor > 0) {
                return "SELL";
            }
            if (lastBlockedSweepSellAggressor == 0) {
                return "BUY";
            }
            return "unknown";
        }

        public String lastBlockedSweepExpectedAbsorptionSide() {
            if (lastBlockedSweepSellAggressor > 0) {
                return "BID";
            }
            if (lastBlockedSweepSellAggressor == 0) {
                return "ASK";
            }
            return "unknown";
        }

        public String lastBlockedSweepDominantSide() {
            if (lastBlockedSweepDominantSide == Layouts.SIDE_BID) {
                return "BID";
            }
            if (lastBlockedSweepDominantSide == Layouts.SIDE_ASK) {
                return "ASK";
            }
            return "unknown";
        }

        public int lastBlockedSweepMinPrice() {
            return lastBlockedSweepMinPrice;
        }

        public int lastBlockedSweepMaxPrice() {
            return lastBlockedSweepMaxPrice;
        }

        public int lastBlockedSweepEndPrice() {
            return lastBlockedSweepEndPrice;
        }

        public int lastBlockedSweepDominantPrice() {
            return lastBlockedSweepDominantPrice;
        }

        public int lastBlockedSweepImpactProximityTicks() {
            return lastBlockedSweepImpactProximityTicks;
        }

        public int lastBlockedSweepBestBid() {
            return lastBlockedSweepBestBid;
        }

        public int lastBlockedSweepBestAsk() {
            return lastBlockedSweepBestAsk;
        }

        public double lastBlockedSweepExpectedSideEndZ() {
            return Double.isNaN(lastBlockedSweepExpectedSideEndZ) ? 0.0 : lastBlockedSweepExpectedSideEndZ;
        }

        public double lastBlockedSweepOppositeSideEndZ() {
            return Double.isNaN(lastBlockedSweepOppositeSideEndZ) ? 0.0 : lastBlockedSweepOppositeSideEndZ;
        }

        public int lastBlockedSweepDiffTicks() {
            if (lastBlockedSweepDominantPrice == Integer.MIN_VALUE || lastBlockedSweepEndPrice == Integer.MIN_VALUE) {
                return Integer.MIN_VALUE;
            }
            return Math.abs(lastBlockedSweepDominantPrice - lastBlockedSweepEndPrice);
        }

        public byte lastBlockedSweepDirectionOk() {
            return lastBlockedSweepDirectionOk;
        }

        public byte lastBlockedSweepInRange() {
            return lastBlockedSweepInRange;
        }

        public byte lastBlockedSweepWithinProximity() {
            return lastBlockedSweepWithinProximity;
        }

        public String lastBlockedSweepSubCheck() {
            return lastBlockedSweepSubCheck != null ? lastBlockedSweepSubCheck : "unknown";
        }

        public long absorptionUpdated() {
            return absorptionUpdated;
        }

        public long votGenerated() {
            return votGenerated;
        }

        public long virtualOnlyDueToIntegrity() {
            return virtualOnlyDueToIntegrity;
        }

        public long sweepClusterEmitted() {
            return sweepClusterEmitted;
        }

        public long replaySparseSweepBridge() {
            return replaySparseSweepBridge;
        }

        public long replaySparseSweepBridgeClusters() {
            return replaySparseSweepBridgeClusters;
        }

        public long replaySparseSweepGapSavedNs() {
            return replaySparseSweepGapSavedNs;
        }

        public long replayAdjacentSweepCompose() {
            return replayAdjacentSweepCompose;
        }

        public long replayAdjacentSweepComposeClusters() {
            return replayAdjacentSweepComposeClusters;
        }

        public long replayAdjacentSweepComposeGapNs() {
            return replayAdjacentSweepComposeGapNs;
        }

        public long replayAdjacentSweepComposeLevelsAdded() {
            return replayAdjacentSweepComposeLevelsAdded;
        }

        public long singleLevelSweepClusters() {
            return singleLevelSweepClusters;
        }

        public long sweepIntoAbsorption() {
            return sweepIntoAbsorption;
        }

        public long fsmArmed() {
            return fsmArmed;
        }

        public long fsmValidated() {
            return fsmValidated;
        }

        public long fsmFired() {
            return fsmFired;
        }

        public long staleFiringRepair() {
            return staleFiringRepair;
        }

        public long orderSent() {
            return orderSent;
        }

        public long orderRejected() {
            return orderRejected;
        }

        public long paperTrades() { return paperTrades; }
        public long paperEntryFills() { return paperEntryFills; }
        public long paperExitFills() { return paperExitFills; }
        public long paperEntryTimeouts() { return paperEntryTimeouts; }
        public long lastPaperEntryFillNs() { return lastPaperEntryFillNs; }
        public int lastPaperEntryFillPriceTicks() { return lastPaperEntryFillPriceTicks; }
        public int lastPaperEntryFillSize() { return lastPaperEntryFillSize; }
        public long lastPaperEntryNs() { return lastPaperEntryNs; }
        public long lastPaperExitNs() { return lastPaperExitNs; }
        public int lastPaperEntryPriceTicks() { return lastPaperEntryPriceTicks; }
        public int lastPaperExitPriceTicks() { return lastPaperExitPriceTicks; }
        public String lastPaperExitReason() { return lastPaperExitReason; }
        public double lastPaperPnlTicks() { return lastPaperPnlTicks; }
        public double lastPaperPnlUsd() { return lastPaperPnlUsd; }
        public double paperPnlTicksTotal() { return paperPnlTicksTotal; }
        public double paperPnlUsdTotal() { return paperPnlUsdTotal; }
        public String execMode() { return execMode; }
        public AdmissionPath lastFiredAdmissionPath() { return lastFiredAdmissionPath; }
        public AdmissionPath lastSentAdmissionPath() { return lastSentAdmissionPath; }
        public AdmissionPath activePaperAdmissionPath() { return activePaperAdmissionPath; }
        public AdmissionPath lastPaperTradeAdmissionPath() { return lastPaperTradeAdmissionPath; }
        public TelemetryPlaybook lastFiredPlaybook() { return lastFiredPlaybook; }
        public TelemetryPlaybook lastSentPlaybook() { return lastSentPlaybook; }
        public TelemetryPlaybook activePaperPlaybook() { return activePaperPlaybook; }
        public TelemetryPlaybook lastPaperTradePlaybook() { return lastPaperTradePlaybook; }
        public PaperEntryFillMode lastPaperEntryFillMode() { return lastPaperEntryFillMode; }
        public PaperEntryFillMode activePaperFillMode() { return activePaperFillMode; }
        public PaperEntryFillMode lastPaperTradeFillMode() { return lastPaperTradeFillMode; }
        public long firedByAdmissionPath(AdmissionPath admissionPath) {
            return firedByAdmissionPath.get(normalizeAdmissionPath(admissionPath).ordinal());
        }
        public long paperTargetsByAdmissionPath(AdmissionPath admissionPath) {
            return paperTargetByAdmissionPath.get(normalizeAdmissionPath(admissionPath).ordinal());
        }
        public long paperStopsByAdmissionPath(AdmissionPath admissionPath) {
            return paperStopByAdmissionPath.get(normalizeAdmissionPath(admissionPath).ordinal());
        }
        public long paperTimeoutsByAdmissionPath(AdmissionPath admissionPath) {
            return paperTimeoutByAdmissionPath.get(normalizeAdmissionPath(admissionPath).ordinal());
        }
        public long firedByPlaybook(TelemetryPlaybook playbook) {
            return firedByPlaybook.get(normalizePlaybook(playbook).ordinal());
        }
        public long paperTargetsByPlaybook(TelemetryPlaybook playbook) {
            return paperTargetByPlaybook.get(normalizePlaybook(playbook).ordinal());
        }
        public long paperStopsByPlaybook(TelemetryPlaybook playbook) {
            return paperStopByPlaybook.get(normalizePlaybook(playbook).ordinal());
        }
        public long paperTimeoutsByPlaybook(TelemetryPlaybook playbook) {
            return paperTimeoutByPlaybook.get(normalizePlaybook(playbook).ordinal());
        }
        public long paperEntryFillsByMode(PaperEntryFillMode fillMode) {
            return paperEntryFillsByMode.get(normalizePaperEntryFillMode(fillMode).ordinal());
        }
        public long paperTargetsByFillMode(PaperEntryFillMode fillMode) {
            return paperTargetByFillMode.get(normalizePaperEntryFillMode(fillMode).ordinal());
        }
        public long paperStopsByFillMode(PaperEntryFillMode fillMode) {
            return paperStopByFillMode.get(normalizePaperEntryFillMode(fillMode).ordinal());
        }
        public long paperTimeoutsByFillMode(PaperEntryFillMode fillMode) {
            return paperTimeoutByFillMode.get(normalizePaperEntryFillMode(fillMode).ordinal());
        }
        public String firedAdmissionPathSummary() {
            return admissionPathSummary(firedByAdmissionPath, strictBaselineAdmitted, replayExceptionAdmitted);
        }
        public String paperTargetAdmissionPathSummary() { return admissionPathSummary(paperTargetByAdmissionPath); }
        public String paperStopAdmissionPathSummary() { return admissionPathSummary(paperStopByAdmissionPath); }
        public String paperTimeoutAdmissionPathSummary() { return admissionPathSummary(paperTimeoutByAdmissionPath); }
        public String blockedNoAbsorptionAdmissionPathSummary() {
            return admissionPathSummary(blockedNoAbsorptionByAdmissionPath, strictBaselineBlockNoAbs, replayExceptionBlockNoAbs);
        }
        public String noDisplacementAdmissionPathSummary() {
            return admissionPathSummary(noDisplacementByAdmissionPath, strictBaselineNoDisplacement, replayExceptionNoDisplacement);
        }
        public String blockedNoAbsorptionPlaybookSummary() { return playbookSummary(blockedNoAbsorptionByPlaybook); }
        public String noDisplacementPlaybookSummary() { return playbookSummary(noDisplacementByPlaybook); }
        public String firedPlaybookSummary() { return playbookSummary(firedByPlaybook); }
        public String paperTargetPlaybookSummary() { return playbookSummary(paperTargetByPlaybook); }
        public String paperStopPlaybookSummary() { return playbookSummary(paperStopByPlaybook); }
        public String paperTimeoutPlaybookSummary() { return playbookSummary(paperTimeoutByPlaybook); }
        public String paperEntryFillModeSummary() { return fillModeSummary(paperEntryFillsByMode); }
        public String paperTargetFillModeSummary() { return fillModeSummary(paperTargetByFillMode); }
        public String paperStopFillModeSummary() { return fillModeSummary(paperStopByFillMode); }
        public String paperTimeoutFillModeSummary() { return fillModeSummary(paperTimeoutByFillMode); }
        public String strictPathSummary() {
            StringBuilder sb = new StringBuilder(384);
            sb.append("strictBaselineAdmitted=").append(strictBaselineAdmitted)
                    .append(",strictBaselineBlockNoAbs=").append(strictBaselineBlockNoAbs)
                    .append(",strictBaselineNoDisplacement=").append(strictBaselineNoDisplacement)
                    .append(",strictBaselineRejectSweepWindow=").append(strictBaselineRejectSweepWindow)
                    .append(",strictSweepQualified=").append(strictSweepQualified)
                    .append(",strictSweepIntoAbsPassed=").append(strictSweepIntoAbsPassed)
                    .append(",strictSweepIntoAbsFailed=").append(strictSweepIntoAbsFailed)
                    .append(",strictAbsNoObserved=").append(strictAbsNoObserved)
                    .append(",strictAbsBelowFloor=").append(strictAbsBelowFloor)
                    .append(",strictAbsExpired=").append(strictAbsExpired)
                    .append(",strictAbsInsufficientPersistence=").append(strictAbsInsufficientPersistence)
                    .append(",strictNoDisplacementObserved=").append(strictNoDisplacementObserved)
                    .append(",strictNoDisplacementExpired=").append(strictNoDisplacementExpired)
                    .append(",strictNoDisplacementKilled=").append(strictNoDisplacementKilled)
                    .append(",strictNoDisplacementRecovered=").append(strictNoDisplacementRecovered)
                    .append(",strictPlaybookFadeSelected=").append(strictPlaybookFadeSelected)
                    .append(",strictPlaybookVacuumSelected=").append(strictPlaybookVacuumSelected)
                    .append(",strictPlaybookNone=").append(strictPlaybookNone);
            return sb.toString();
        }

        public void recordAbsorptionFailReason(String reason) {
            lastAbsorptionFailReason = reason != null ? reason : "unknown";
            if (reason == null) {
                return;
            }
            switch (reason) {
                case "no_level":
                    absFailNoLevel++;
                    break;
                case "score_below":
                    absFailScoreBelow++;
                    break;
                case "wrong_side":
                    absFailWrongSide++;
                    break;
                case "not_in_range":
                    absFailNotInRange++;
                    break;
                case "stale":
                    absFailStale++;
                    break;
                default:
                    break;
            }
        }
        public String lastAbsorptionFailReason() { return lastAbsorptionFailReason; }

        public long blockedNoAbsorption() {
            return blockedNoAbsorption;
        }

        public long replayNearThresholdAbsorptionContinuation() {
            return replayNearThresholdAbsorptionContinuation;
        }

        public long replayNearThresholdAbsorptionContinuationByAdmissionPath(AdmissionPath admissionPath) {
            AdmissionPath path = admissionPath == null ? AdmissionPath.NONE : admissionPath;
            return replayNearThresholdContinuationByAdmissionPath.get(path.ordinal());
        }

        public AdmissionPath lastReplayNearThresholdContinuationPath() {
            return lastReplayNearThresholdContinuationPath;
        }

        public String replayNearThresholdContinuationAdmissionPathSummary() {
            return admissionPathSummary(replayNearThresholdContinuationByAdmissionPath, 0L,
                    replayNearThresholdAbsorptionContinuation);
        }

        public long strictBaselineAdmitted() {
            return strictBaselineAdmitted;
        }

        public long replayExceptionAdmitted() {
            return replayExceptionAdmitted;
        }

        public long strictBaselineBlockNoAbs() {
            return strictBaselineBlockNoAbs;
        }

        public long replayExceptionBlockNoAbs() {
            return replayExceptionBlockNoAbs;
        }

        public long strictBaselineNoDisplacement() {
            return strictBaselineNoDisplacement;
        }

        public long replayExceptionNoDisplacement() {
            return replayExceptionNoDisplacement;
        }

        public long strictBaselineRejectSweepWindow() {
            return strictBaselineRejectSweepWindow;
        }

        public long replayExceptionRejectSweepWindow() {
            return replayExceptionRejectSweepWindow;
        }

        public long strictSweepQualified() {
            return strictSweepQualified;
        }

        public long strictSweepIntoAbsPassed() {
            return strictSweepIntoAbsPassed;
        }

        public long strictSweepIntoAbsFailed() {
            return strictSweepIntoAbsFailed;
        }

        public long strictAbsNoObserved() {
            return strictAbsNoObserved;
        }

        public long strictAbsBelowFloor() {
            return strictAbsBelowFloor;
        }

        public long strictAbsExpired() {
            return strictAbsExpired;
        }

        public long strictAbsInsufficientPersistence() {
            return strictAbsInsufficientPersistence;
        }

        public long strictNoDisplacementObserved() {
            return strictNoDisplacementObserved;
        }

        public long strictNoDisplacementExpired() {
            return strictNoDisplacementExpired;
        }

        public long strictNoDisplacementKilled() {
            return strictNoDisplacementKilled;
        }

        public long strictNoDisplacementRecovered() {
            return strictNoDisplacementRecovered;
        }

        public long strictPlaybookFadeSelected() {
            return strictPlaybookFadeSelected;
        }

        public long strictPlaybookVacuumSelected() {
            return strictPlaybookVacuumSelected;
        }

        public long strictPlaybookNone() {
            return strictPlaybookNone;
        }

        public long blockedSweepNotIntoAbs() {
            return blockedSweepNotIntoAbs;
        }

        public long suppressedScoreBelowRearm() {
            return suppressedScoreBelowRearm;
        }

        public long suppressedWrongSideRearm() {
            return suppressedWrongSideRearm;
        }

        public long suppressedStaleRearm() {
            return suppressedStaleRearm;
        }

        public long suppressedNoDisplacementRearm() {
            return suppressedNoDisplacementRearm;
        }

        public long suppressedPDirRearm() {
            return suppressedPDirRearm;
        }

        public long suppressedPFillRearm() {
            return suppressedPFillRearm;
        }

        public long frozenLocalEndTouchTruthUsed() {
            return frozenLocalEndTouchTruthUsed;
        }

        public long extendedNoDisplacementObservation() {
            return extendedNoDisplacementObservation;
        }

        public long strongNoDisplacementZoneParked() {
            return strongNoDisplacementZoneParked;
        }

        public long parkedZoneHits() {
            return parkedZoneHits;
        }

        public long parkedZoneReleasedByExpiry() {
            return parkedZoneReleasedByExpiry;
        }

        public long parkedZoneReleasedByDelta() {
            return parkedZoneReleasedByDelta;
        }

        public long parkedZoneReleasedByAnchorShift() {
            return parkedZoneReleasedByAnchorShift;
        }

        public long parkedZoneReleasedByMajorAnchorShift() {
            return parkedZoneReleasedByMajorAnchorShift;
        }

        public long parkedZoneMinorAnchorDriftIgnored() {
            return parkedZoneMinorAnchorDriftIgnored;
        }

        public long parkedZoneExtendedOnHit() {
            return parkedZoneExtendedOnHit;
        }

        public long parkedZoneStrongDurationApplied() {
            return parkedZoneStrongDurationApplied;
        }

        public long absFailNoLevel() {
            return absFailNoLevel;
        }

        public long absFailScoreBelow() {
            return absFailScoreBelow;
        }

        public long absFailWrongSide() {
            return absFailWrongSide;
        }

        public long absFailNotInRange() {
            return absFailNotInRange;
        }

        public long absFailStale() {
            return absFailStale;
        }

        public long blockedVot() {
            return blockedVot;
        }

        public long blockedIntegrityNotOk() {
            return blockedIntegrityNotOk;
        }

        public long integrityBlocksDueToState() {
            return integrityBlocksDueToActiveState;
        }

        public long integrityBlocksDueToActiveState() {
            return integrityBlocksDueToActiveState;
        }

        public long integrityBlocksDueToHoldoff() {
            return integrityBlocksDueToHoldoff;
        }

        public long integrityBlocksDueToRecoveryCooldown() {
            return integrityBlocksDueToRecoveryCooldown;
        }

        public long integrityBlocksDueToStaleCarry() {
            return integrityBlocksDueToStaleCarry;
        }

        public long integrityBlocksCleared() {
            return integrityBlocksCleared;
        }

        public String latestIntegrityBlockCause() {
            return latestIntegrityBlockCause;
        }

        public long blockedInCooldown() {
            return blockedInCooldown;
        }

        public long blockedRiskHalt() {
            return blockedRiskHalt;
        }

        public long blockedStartupWarmup() {
            return blockedStartupWarmup;
        }

        public long blockedSessionGate() {
            return blockedSessionGate;
        }

        public long blockedPositionNotFlat() {
            return blockedPositionNotFlat;
        }

        public long blockedPendingEntry() {
            return blockedPendingEntry;
        }

        public long blockedDisabled() {
            return blockedDisabled;
        }

        public long rejectSweepMinVol() {
            return rejectSweepMinVol;
        }

        public long rejectSweepWindow() {
            return rejectSweepWindow;
        }

        public long rejectSweepWindowReplayLate() {
            return rejectSweepWindowReplayLate;
        }

        public long rejectSweepWindowStrict() {
            return rejectSweepWindowStrict;
        }

        public long replaySweepWindowSoftContinuation() {
            return replaySweepWindowSoftContinuation;
        }

        public long replayLongVacuumSweepWindowSoftContinuation() {
            return replayLongVacuumSweepWindowSoftContinuation;
        }

        public long replaySweepWindowGraceApplied() {
            return replaySweepWindowGraceApplied;
        }

        public long replaySparseDistributionReferenceWindows() {
            return replaySparseDistributionReferenceWindows;
        }

        public long rejectSweepMinLevels() {
            return rejectSweepMinLevels;
        }

        public long rejectSweepZ() {
            return rejectSweepZ;
        }

        public long rejectDistConfidence() {
            return rejectDistConfidence;
        }

        public long rejectGuardrail() {
            return rejectGuardrail;
        }

        public long rejectPDir() {
            return rejectPDir;
        }

        public long rejectPFill() {
            return rejectPFill;
        }

        public long rejectRisk() {
            return rejectRisk;
        }

        public long rejectArtifactFade() {
            return rejectArtifactFade;
        }

        public long rejectComposedFade() {
            return rejectComposedFade;
        }

        public long rejectStrictFade() {
            return rejectStrictFade;
        }

        public long rejectShortVacuum() {
            return rejectShortVacuum;
        }

        public long dataNotOk() {
            return dataNotOk;
        }

        public long distNone() {
            return distNone;
        }

        public long noDisplacement() {
            return noDisplacement;
        }

        public long distConfLow() {
            return distConfLow;
        }

        public long modelWarmup() {
            return modelWarmup;
        }

        public long pDirLow() {
            return pDirLow;
        }

        public long pFillLow() {
            return pFillLow;
        }

        public long markoutGuardrail() {
            return markoutGuardrail;
        }

        public long riskCap() {
            return riskCap;
        }

        public long throttle() {
            return throttle;
        }

        public long rejectBreaker() {
            return rejectBreaker;
        }

        public long riskPositionLimit() {
            return riskPositionLimit;
        }

        public long riskConsecutiveLoss() {
            return riskConsecutiveLoss;
        }

        public long riskMaxTrades() {
            return riskMaxTrades;
        }

        public long riskMaxRejects() {
            return riskMaxRejects;
        }

        public long riskMaxDailyLoss() {
            return riskMaxDailyLoss;
        }

        public Reason lastReason() {
            return lastReason;
        }

        /** §4.3: Record integrity state transition for telemetry (timestamp, prev→next, reason). */
        public void recordIntegrityTransition(String transition) {
            this.lastIntegrityTransition = transition;
        }

        /** Last integrity transition string (e.g. "at 12345 OK -> SUSPECT reason=ORPHAN_UPDATE") or null. */
        public String lastIntegrityTransition() {
            return lastIntegrityTransition;
        }

        public void recordEngineState(EngineLifecycleFsm.State state) {
            this.engineState = state != null ? state.name() : "UNKNOWN";
        }

        public String engineState() {
            return engineState;
        }

        public void recordEngineTransition(String transition) {
            this.lastEngineTransition = transition;
        }

        public String lastEngineTransition() {
            return lastEngineTransition;
        }

        public void recordPositionState(PositionExecutionFsm.State state) {
            this.positionState = state != null ? state.name() : "UNKNOWN";
        }

        public String positionState() {
            return positionState;
        }

        public void recordPositionTransition(String transition) {
            this.lastPositionTransition = transition;
        }

        public String lastPositionTransition() {
            return lastPositionTransition;
        }

        // ============== Signal Quality Metrics ==============

        /**
         * Returns the P_dir histogram buckets (0.0-0.1, 0.1-0.2, ... 0.9-1.0).
         */
        public long[] pDirHistogram() {
            return pDirHistogram.clone();
        }

        /**
         * Returns the P_fill histogram buckets (0.0-0.1, 0.1-0.2, ... 0.9-1.0).
         */
        public long[] pFillHistogram() {
            return pFillHistogram.clone();
        }

        public long pDirSampleCount() {
            return pDirSampleCount;
        }

        public long pFillSampleCount() {
            return pFillSampleCount;
        }

        /**
         * Returns mean P_dir value across all samples.
         */
        public double pDirMean() {
            return pDirSampleCount > 0 ? pDirSum / pDirSampleCount : Double.NaN;
        }

        /**
         * Returns mean P_fill value across all samples.
         */
        public double pFillMean() {
            return pFillSampleCount > 0 ? pFillSum / pFillSampleCount : Double.NaN;
        }

        /**
         * Returns standard deviation of P_dir values.
         */
        public double pDirStdDev() {
            if (pDirSampleCount < 2) return Double.NaN;
            double mean = pDirSum / pDirSampleCount;
            double variance = (pDirSumSq / pDirSampleCount) - (mean * mean);
            return variance > 0 ? Math.sqrt(variance) : 0.0;
        }

        /**
         * Returns standard deviation of P_fill values.
         */
        public double pFillStdDev() {
            if (pFillSampleCount < 2) return Double.NaN;
            double mean = pFillSum / pFillSampleCount;
            double variance = (pFillSumSq / pFillSampleCount) - (mean * mean);
            return variance > 0 ? Math.sqrt(variance) : 0.0;
        }

        public double pDirMin() {
            return pDirMin == Double.MAX_VALUE ? Double.NaN : pDirMin;
        }

        public double pDirMax() {
            return pDirMax == Double.MIN_VALUE ? Double.NaN : pDirMax;
        }

        public double pFillMin() {
            return pFillMin == Double.MAX_VALUE ? Double.NaN : pFillMin;
        }

        public double pFillMax() {
            return pFillMax == Double.MIN_VALUE ? Double.NaN : pFillMax;
        }

        /**
         * Returns a formatted summary of signal quality metrics for logging.
         */
        public String signalQualitySummary() {
            StringBuilder sb = new StringBuilder(768);
            sb.append("SignalQuality[");
            sb.append("engineState=").append(engineState)
              .append(" positionState=").append(positionState)
              .append(" | ");
            
            // Pipeline funnel
            sb.append("funnel: sweep=").append(sweepClusterEmitted)
              .append("→sweepInto=").append(sweepIntoAbsorption)
              .append("→armed=").append(fsmArmed)
              .append("→validated=").append(fsmValidated)
              .append("→fired=").append(fsmFired)
              .append("→sent=").append(orderSent);
            
            // Blocking reasons
            sb.append(" | blocks: warmup=").append(blockedStartupWarmup)
              .append(" noAbs=").append(blockedNoAbsorption)
              .append(" sweepNotIntoAbs=").append(blockedSweepNotIntoAbs)
              .append(" disabled=").append(blockedDisabled)
              .append(" cooldown=").append(blockedInCooldown)
              .append(" integrity=").append(blockedIntegrityNotOk)
              .append(" integrityActiveState=").append(integrityBlocksDueToActiveState)
              .append(" integrityHoldoff=").append(integrityBlocksDueToHoldoff)
              .append(" integrityRecoveryCooldown=").append(integrityBlocksDueToRecoveryCooldown)
              .append(" integrityStaleCarry=").append(integrityBlocksDueToStaleCarry)
              .append(" integrityCleared=").append(integrityBlocksCleared)
              .append(" integrityLastBlockCause=").append(latestIntegrityBlockCause)
              .append(" risk=").append(blockedRiskHalt)
              .append(" sessionGate=").append(blockedSessionGate)
              .append(" posNotFlat=").append(blockedPositionNotFlat)
              .append(" pendingEntry=").append(blockedPendingEntry);
            
            // Rejection reasons (after validation)
            sb.append(" | rejects: distConf=").append(rejectDistConfidence)
              .append(" pDir=").append(rejectPDir)
              .append(" pFill=").append(rejectPFill)
              .append(" guardrail=").append(rejectGuardrail)
              .append(" risk=").append(rejectRisk);

            sb.append(" | strict: ").append(strictPathSummary());
            
            // P_dir stats
            if (pDirSampleCount > 0) {
                sb.append(" | P_dir: n=").append(pDirSampleCount)
                  .append(" mean=").append(String.format("%.3f", pDirMean()))
                  .append(" std=").append(String.format("%.3f", pDirStdDev()))
                  .append(" range=[").append(String.format("%.3f", pDirMin()))
                  .append(",").append(String.format("%.3f", pDirMax())).append("]");
            }
            
            // P_fill stats
            if (pFillSampleCount > 0) {
                sb.append(" | P_fill: n=").append(pFillSampleCount)
                  .append(" mean=").append(String.format("%.3f", pFillMean()))
                  .append(" std=").append(String.format("%.3f", pFillStdDev()))
                  .append(" range=[").append(String.format("%.3f", pFillMin()))
                  .append(",").append(String.format("%.3f", pFillMax())).append("]");
            }
            
            sb.append("]");
            return sb.toString();
        }

        /**
         * Returns a compact histogram string for P_dir (for logging).
         * Format: [bucket0|bucket1|...|bucket9] where each bucket is 0.1 wide.
         */
        public String pDirHistogramString() {
            StringBuilder sb = new StringBuilder(64);
            sb.append("P_dir[");
            for (int i = 0; i < 10; i++) {
                if (i > 0) sb.append("|");
                sb.append(pDirHistogram[i]);
            }
            sb.append("]");
            return sb.toString();
        }

        /**
         * Returns a compact histogram string for P_fill (for logging).
         */
        public String pFillHistogramString() {
            StringBuilder sb = new StringBuilder(64);
            sb.append("P_fill[");
            for (int i = 0; i < 10; i++) {
                if (i > 0) sb.append("|");
                sb.append(pFillHistogram[i]);
            }
            sb.append("]");
            return sb.toString();
        }

        private static AdmissionPath normalizeAdmissionPath(AdmissionPath admissionPath) {
            return admissionPath == null || admissionPath == AdmissionPath.NONE
                    ? AdmissionPath.STRICT
                    : admissionPath;
        }

        private static TelemetryPlaybook normalizePlaybook(TelemetryPlaybook playbook) {
            return playbook == null ? TelemetryPlaybook.NONE : playbook;
        }

        private static PaperEntryFillMode normalizePaperEntryFillMode(PaperEntryFillMode fillMode) {
            return fillMode == null ? PaperEntryFillMode.NONE : fillMode;
        }

        private static String admissionPathSummary(AtomicLongArray counts) {
            return admissionPathSummary(counts, -1L, -1L);
        }

        private static String admissionPathSummary(AtomicLongArray counts, long strictBaselineCount,
                                                   long replayExceptionCount) {
            StringBuilder sb = new StringBuilder(128);
            if (strictBaselineCount >= 0L || replayExceptionCount >= 0L) {
                sb.append("strict_baseline=").append(Math.max(0L, strictBaselineCount))
                        .append(",replay_exception=").append(Math.max(0L, replayExceptionCount))
                        .append(";paths=");
            }
            boolean sawAny = false;
            for (AdmissionPath admissionPath : AdmissionPath.values()) {
                if (admissionPath == AdmissionPath.NONE) {
                    continue;
                }
                long count = counts.get(admissionPath.ordinal());
                if (count <= 0L) {
                    continue;
                }
                if (sawAny) {
                    sb.append(',');
                }
                sb.append(admissionPath.label()).append(':').append(count);
                sawAny = true;
            }
            if (!sawAny) {
                if (strictBaselineCount >= 0L || replayExceptionCount >= 0L) {
                    sb.append("none");
                    return sb.toString();
                }
                return "none";
            }
            return sb.toString();
        }

        private static boolean isReplayExceptionAdmissionPath(AdmissionPath admissionPath) {
            AdmissionPath normalized = normalizeAdmissionPath(admissionPath);
            return normalized != AdmissionPath.STRICT;
        }

        private static String playbookSummary(AtomicLongArray counts) {
            StringBuilder sb = new StringBuilder(64);
            boolean sawAny = false;
            for (TelemetryPlaybook playbook : TelemetryPlaybook.values()) {
                if (playbook == TelemetryPlaybook.NONE) {
                    continue;
                }
                long count = counts.get(playbook.ordinal());
                if (count <= 0L) {
                    continue;
                }
                if (sawAny) {
                    sb.append(',');
                }
                sb.append(playbook.label()).append(':').append(count);
                sawAny = true;
            }
            return sawAny ? sb.toString() : "none";
        }

        private static String fillModeSummary(AtomicLongArray counts) {
            StringBuilder sb = new StringBuilder(96);
            boolean sawAny = false;
            for (PaperEntryFillMode fillMode : PaperEntryFillMode.values()) {
                if (fillMode == PaperEntryFillMode.NONE) {
                    continue;
                }
                long count = counts.get(fillMode.ordinal());
                if (count <= 0L) {
                    continue;
                }
                if (sawAny) {
                    sb.append(',');
                }
                sb.append(fillMode.label()).append(':').append(count);
                sawAny = true;
            }
            return sawAny ? sb.toString() : "none";
        }
    }
}
