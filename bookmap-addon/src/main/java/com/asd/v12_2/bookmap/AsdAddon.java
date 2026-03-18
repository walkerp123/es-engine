package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.ExecutionEngine.ExecutionUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.OrderStatusCode;
import com.asd.v12_2.core.exec.ExecutionEngine.OrderUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.StatusUpdate;
import com.asd.v12_2.core.exec.GlobalTradingLock;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.id.IdKeyCodec;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.replay.ReplaySnapshotRebuildCoordinator;
import com.asd.v12_2.core.strategy.StrategyContext;
import com.asd.v12_2.core.ml.VotTracker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.UUID;
import java.util.function.LongSupplier;
import java.util.concurrent.atomic.AtomicBoolean;
import velox.api.layer1.Layer1ApiProvider;
import velox.api.layer1.data.Layer1ApiProviderSupportedFeatures;
import velox.api.layer1.messages.Layer1ApiUserMessageNotification;
import velox.api.layer1.annotations.Layer1ApiVersion;
import velox.api.layer1.annotations.Layer1ApiVersionValue;
import velox.api.layer1.annotations.Layer1SimpleAttachable;
import velox.api.layer1.annotations.Layer1StrategyName;
import velox.api.layer1.annotations.Layer1TradingStrategy;
import velox.api.layer1.data.ExecutionInfo;
import velox.api.layer1.data.InstrumentInfo;
import velox.api.layer1.data.OrderInfoUpdate;
import velox.api.layer1.data.StatusInfo;
import velox.api.layer1.data.TradeInfo;
import velox.api.layer1.simplified.Api;
import velox.api.layer1.simplified.CustomModuleAdapter;
import velox.api.layer1.simplified.InitialState;
import velox.api.layer1.simplified.IntervalListener;
import velox.api.layer1.simplified.Intervals;
import velox.api.layer1.simplified.MarketByOrderDepthDataListener;
import velox.api.layer1.simplified.NoAutosubscription;
import velox.api.layer1.simplified.OrdersListener;
import velox.api.layer1.simplified.Parameter;
import velox.api.layer1.simplified.PositionListener;
import velox.api.layer1.simplified.SnapshotEndListener;
import velox.api.layer1.simplified.TimeListener;
import velox.api.layer1.simplified.TradeDataListener;

/**
 * v12.2.2 main entry point: central orchestrator for DI and lifecycle only.
 * <p>
 * Initialization: create gateway → StrategyContext → Engine (creates AgronaRingBus and consumer thread)
 * → bind BookmapIngress to bus → register listeners → optional CONTROL_RESYNC(STARTUP).
 * <p>
 * Shutdown (strict order): (1) HALT Ingress (2) Push CONTROL_RESYNC(SHUTDOWN) and flush ring
 * (3) Stop consumer (Engine.closeGracefully → join) (4) Capture flushed/closed inside Engine.
 * <p>
 * No strategy logic, event parsing, or ML in this class; listener methods delegate to BookmapIngress
 * or Engine/StrategyContext.
 */
@Layer1SimpleAttachable
@Layer1TradingStrategy
@Layer1StrategyName("ASD_ES_Engine_v2")
@Layer1ApiVersion(Layer1ApiVersionValue.VERSION1)
@NoAutosubscription
public class AsdAddon implements CustomModuleAdapter,
        MarketByOrderDepthDataListener, TradeDataListener,
        IntervalListener, OrdersListener, TimeListener, SnapshotEndListener,
        PositionListener {

    @Parameter(name = "Enable engine", step = 1, minimum = 0, maximum = 1)
    public Boolean ENABLED = true;
    @Parameter(name = "Active window ticks", step = 1, minimum = 1, maximum = 200)
    public Integer ACTIVE_WINDOW_TICKS = 32;
    public Integer ABS_TRIGGER_VOLUME = 0;
    public Integer RELOAD_CLUSTER_WINDOW_MS = 0;
    public Integer STOP_MIN_VOL = 0;
    public Integer STOP_WINDOW_MS = 0;
    @Parameter(name = "Min levels cleared", step = 1, minimum = 1, maximum = 20)
    public Integer STOP_MIN_LEVELS = 3;
    public Integer SWEEP_MAX_VOL = 0;
    public Integer SWEEP_ICEBERG_MAX_DIST_TICKS = 0;
    @Parameter(name = "Sweep max inter-trade gap (ms)", step = 1, minimum = 1, maximum = 20)
    public Integer SWEEP_MAX_GAP_MS = 2;
    @Parameter(name = "Distribution window (ms)", step = 1, minimum = 1, maximum = 20)
    public Integer DISTRIBUTION_WINDOW_MS = 5;
    @Parameter(name = "Distribution refill high", step = 0.05, minimum = 0, maximum = 1)
    public Double DIST_REFILL_HIGH = 0.7;
    @Parameter(name = "Distribution refill low", step = 0.05, minimum = 0, maximum = 1)
    public Double DIST_REFILL_LOW = 0.3;
    @Parameter(name = "Distribution confidence min", step = 0.05, minimum = 0, maximum = 1)
    public Double DIST_CONF_MIN = 0.50;
    @Parameter(name = "Sweep z-min", step = 0.1, minimum = 0, maximum = 10)
    public Double SWEEP_ZMIN = 2.0;
    @Parameter(name = "Absorption zAbs min", step = 0.1, minimum = 0, maximum = 10)
    public Double ABS_ZABS_MIN = 2.5;
    @Parameter(name = "Absorption min persist (ms)", step = 10, minimum = 0, maximum = 2000)
    public Integer ABS_MIN_PERSIST_MS = 0;
    @Parameter(name = "Absorption decay half-life (ms)", step = 10, minimum = 0, maximum = 10000)
    public Integer ABS_DECAY_HALF_LIFE_MS = 250;
    @Parameter(name = "Absorption mode")
    public String ABS_MODE = "AUTO";
    @Parameter(name = "Absorption depth-trade window (ms)", step = 10, minimum = 10, maximum = 2000)
    public Integer ABS_DEPTH_TRADE_WINDOW_MS = 300;
    @Parameter(name = "Iceberg reload mode")
    public String ICEBERG_RELOAD_MODE = "AUTO";
    public Boolean ICEBERG_CANCEL_ADD_HEURISTIC = false;
    @Parameter(name = "Impact proximity ticks", step = 1, minimum = 0, maximum = 10)
    public Integer IMPACT_PROX_TICKS = 2;
    public Integer CONFLUENCE_THRESHOLD = 0;
    public Boolean ENABLE_FADE = false;
    @Parameter(name = "Default quantity", step = 1, minimum = 1, maximum = 10)
    public Integer ORDER_QTY = 1;
    @Parameter(name = "Stop ticks fade", step = 1, minimum = 0, maximum = 20)
    public Integer STOP_TICKS_FADE = 2;
    @Parameter(name = "Target ticks fade", step = 1, minimum = 0, maximum = 20)
    public Integer TARGET_TICKS_FADE = 2;
    @Parameter(name = "Stop ticks vacuum", step = 1, minimum = 0, maximum = 20)
    public Integer STOP_TICKS_VACUUM = 5;
    @Parameter(name = "Target ticks vacuum", step = 1, minimum = 0, maximum = 20)
    public Integer TARGET_TICKS_VACUUM = 8;
    public Integer TARGET_TICKS = 0;
    public Integer STOP_TICKS = 0;
    public Integer KEY_LEVEL_TOLERANCE_TICKS = 0;
    public Double VWAP_LEVEL = 0.0;
    public Double ONH_LEVEL = 0.0;
    public Double ONL_LEVEL = 0.0;
    public Integer WATCH_TIMEOUT_SECONDS = 120;
    public Integer ARMED_TIMEOUT_SECONDS = 60;
    @Parameter(name = "Cooldown (ms)", step = 10, minimum = 0, maximum = 5000)
    public Integer COOLDOWN_MS = 500;
    public Integer COOLDOWN_SECONDS = 0;
    public Boolean VALIDATION_MODE = false;
    @Parameter(name = "Max consecutive losses", step = 1, minimum = 0, maximum = 10)
    public Integer MAX_CONSEC_STOPS = 3;
    @Parameter(name = "Max rejects per minute", step = 1, minimum = 0, maximum = 100)
    public Integer MAX_REJECTS_PER_MIN = 5;
    @Parameter(name = "Max trades per 5 min", step = 1, minimum = 0, maximum = 100)
    public Integer MAX_TRADES_PER_5MIN = 10;
    public Integer MAX_REJECTIONS = 0;
    public Double MAX_DAILY_LOSS = 0.0;
    @Parameter(name = "Max position", step = 1, minimum = 1, maximum = 10)
    public Integer MAX_INVENTORY = 1;
    public Boolean SESSION_GATING = false;
    public Boolean BLOCK_LUNCH = false;
    public Boolean SELECTION_ENABLED = true;
    @Parameter(name = "Direction label ticks", step = 0.1, minimum = 0, maximum = 10)
    public Double VOT_DIR_MARKOUT_THRESHOLD_TICKS = 0.5;
    @Parameter(name = "Fill window (ms)", step = 10, minimum = 0, maximum = 10000)
    public Integer VOT_FILL_HORIZON_MS = 2000;
    @Parameter(name = "Tox window (ms)", step = 10, minimum = 0, maximum = 5000)
    public Integer VOT_TOXICITY_HORIZON_MS = 500;
    @Parameter(name = "Tox MAE ticks", step = 1, minimum = 0, maximum = 50)
    public Integer VOT_TOXICITY_MAE_THRESHOLD_TICKS = 2;
    @Parameter(name = "Markout horizon (ms)", step = 10, minimum = 0, maximum = 5000)
    public Integer MARKOUT_HORIZON_MS = 1000;
    @Parameter(name = "Markout guardrail window", step = 10, minimum = 0, maximum = 1000)
    public Integer MARKOUT_GUARDRAIL_WINDOW = 200;
    @Parameter(name = "Gamma dir", step = 0.01, minimum = 0, maximum = 1)
    public Double GAMMA_DIR = 0.55;
    @Parameter(name = "Gamma fill", step = 0.01, minimum = 0, maximum = 1)
    public Double GAMMA_FILL = 0.60;
    @Parameter(name = "Model warmup samples", step = 10, minimum = 0, maximum = 2000)
    public Integer MODEL_WARMUP_SAMPLES = 200;
    @Parameter(name = "Entry TTL passive (ms)", step = 10, minimum = 0, maximum = 10000)
    public Integer ENTRY_TTL_MS_PASSIVE = 250;
    @Parameter(name = "Entry TTL marketable (ms)", step = 10, minimum = 0, maximum = 10000)
    public Integer ENTRY_TTL_MS_MARKETABLE = 50;
    @Parameter(name = "Max entry slippage (ticks)", step = 1, minimum = 0, maximum = 10)
    public Integer MAX_ENTRY_SLIPPAGE_TICKS = 0;
    @Parameter(name = "Max hold (ms)", step = 10, minimum = 0, maximum = 10000)
    public Integer MAX_HOLD_MS = 1500;
    public Boolean CAPTURE_ENABLED = false;
    public String CAPTURE_PATH = "";
    public Boolean CAPTURE_ASYNC = true;
    public Integer CAPTURE_BUFFER_MB = 0;
    public Integer CAPTURE_POOL_SIZE = 0;
    public Boolean PROOF_CAPTURE = false;
    public Boolean RESET_TO_SPEC_DEFAULTS = false;
    @Parameter(name = "Info")
    public String INFO = defaultInfo();
    public Integer DEBUG_DECISIONS_N = 0;
    public Integer DEBUG_DECISION_SAMPLE_RATE = 1;
    @Parameter(name = "Diagnostics enabled", step = 1, minimum = 0, maximum = 1)
    public Boolean DIAGNOSTICS_ENABLED = false;
    @Parameter(name = "No trades triage sec", step = 1, minimum = 0, maximum = 600)
    public Integer NO_TRADES_TRIAGE_SEC = 60;
    public Boolean FORCE_REPLAY_MODE = false;
    public Boolean ENABLE_ML_IN_REPLAY = false;
    @Parameter(name = "Replay validation mode (0=FULL,1=SIGNAL)", step = 1, minimum = 0, maximum = 1)
    public Integer REPLAY_VALIDATION_MODE = 0;
    public Boolean ALLOW_REPLAY_TIMESTAMP_REWIND = true;
    public Boolean RESTART_REQUIRED = true;
    public Integer SETTINGS_SCHEMA = 0;
    @Parameter(name = "Smoke test mode (no orders)", step = 1, minimum = 0, maximum = 1)
    public Boolean SMOKE_TEST_MODE = false;
    public Boolean DEBUG_FORCE_ENTRY = false;
    public Boolean SEND_TEST_ORDER_ON_STARTUP = false;
    public Integer TEST_ORDER_OFFSET_TICKS = 5;
    @Parameter(name = "Apply & Reload", step = 1, minimum = 0, maximum = 1)
    public Boolean APPLY_AND_RELOAD = false;
    @Parameter(name = "Auto re-enable after reload", step = 1, minimum = 0, maximum = 1)
    public Boolean AUTO_REENABLE_AFTER_RELOAD = false;
    public Boolean AUTO_ENABLE_IN_REPLAY = true;
    public Boolean ABS_GATE_ENABLED = true;

    enum MutabilityClass {
        STARTUP_ONLY,
        RUNTIME_MUTABLE,
        LATCHED_UNTIL_FLAT,
        DEBUG_ONLY
    }

    enum ParameterSurface {
        MAIN_UI,
        HIDDEN,
        REMOVED
    }

    enum ParameterDecision {
        KEEP,
        HIDE,
        REMOVE,
        MERGE
    }

    enum ReloadRequestMode {
        AUTO_REBUILD,
        APPLY_AND_RELOAD
    }

    enum ControlPlanePhase {
        INITIALIZING,
        MODE_UNRESOLVED,
        MODE_RESOLVED,
        CONFIG_PROVISIONAL,
        CONFIG_FINAL,
        RELOAD_PENDING,
        RELOAD_APPLIED
    }

    enum StartupProfile {
        BASELINE_PROFILE,
        RTH_PROFILE,
        DEBUG_PROFILE
    }

    static final class RuntimeTruthSnapshot {
        private final boolean replayDetected;
        private final boolean forceReplay;
        private final EngineConfig.ReplayValidationMode replayValidationMode;
        private final String execMode;
        private final boolean allowReplayTimestampRewind;

        RuntimeTruthSnapshot(boolean replayDetected,
                             boolean forceReplay,
                             EngineConfig.ReplayValidationMode replayValidationMode,
                             String execMode,
                             boolean allowReplayTimestampRewind) {
            this.replayDetected = replayDetected;
            this.forceReplay = forceReplay;
            this.replayValidationMode = replayValidationMode != null
                    ? replayValidationMode
                    : EngineConfig.ReplayValidationMode.FULL_FIDELITY;
            this.execMode = execMode != null ? execMode : "LIVE";
            this.allowReplayTimestampRewind = allowReplayTimestampRewind;
        }

        boolean replayDetected() {
            return replayDetected;
        }

        boolean forceReplay() {
            return forceReplay;
        }

        EngineConfig.ReplayValidationMode replayValidationMode() {
            return replayValidationMode;
        }

        String execMode() {
            return execMode;
        }

        boolean allowReplayTimestampRewind() {
            return allowReplayTimestampRewind;
        }
    }

    static final class AutoRebuildGovernorStats {
        private final long requested;
        private final long suppressedDuplicate;
        private final long suppressedInProgress;
        private final long suppressedBudgetExhausted;
        private final long allowedAfterCooldown;
        private final long allowedReasonEscalation;
        private final long rejectedInvalidReason;
        private final long effectiveRebuildsStarted;
        private final int budgetRemaining;
        private final boolean budgetExhausted;
        private final long hardFaultEffectiveRebuildsStarted;
        private final int hardFaultBudgetRemaining;
        private final boolean hardFaultBudgetExhausted;
        private final long rebuildEpoch;

        AutoRebuildGovernorStats(long requested,
                                 long suppressedDuplicate,
                                 long suppressedInProgress,
                                 long suppressedBudgetExhausted,
                                 long allowedAfterCooldown,
                                 long allowedReasonEscalation,
                                 long rejectedInvalidReason,
                                 long effectiveRebuildsStarted,
                                 int budgetRemaining,
                                 boolean budgetExhausted,
                                 long hardFaultEffectiveRebuildsStarted,
                                 int hardFaultBudgetRemaining,
                                 boolean hardFaultBudgetExhausted,
                                 long rebuildEpoch) {
            this.requested = requested;
            this.suppressedDuplicate = suppressedDuplicate;
            this.suppressedInProgress = suppressedInProgress;
            this.suppressedBudgetExhausted = suppressedBudgetExhausted;
            this.allowedAfterCooldown = allowedAfterCooldown;
            this.allowedReasonEscalation = allowedReasonEscalation;
            this.rejectedInvalidReason = rejectedInvalidReason;
            this.effectiveRebuildsStarted = effectiveRebuildsStarted;
            this.budgetRemaining = budgetRemaining;
            this.budgetExhausted = budgetExhausted;
            this.hardFaultEffectiveRebuildsStarted = hardFaultEffectiveRebuildsStarted;
            this.hardFaultBudgetRemaining = hardFaultBudgetRemaining;
            this.hardFaultBudgetExhausted = hardFaultBudgetExhausted;
            this.rebuildEpoch = rebuildEpoch;
        }

        long requested() {
            return requested;
        }

        long suppressedDuplicate() {
            return suppressedDuplicate;
        }

        long suppressedInProgress() {
            return suppressedInProgress;
        }

        long suppressedBudgetExhausted() {
            return suppressedBudgetExhausted;
        }

        long allowedAfterCooldown() {
            return allowedAfterCooldown;
        }

        long allowedReasonEscalation() {
            return allowedReasonEscalation;
        }

        long rejectedInvalidReason() {
            return rejectedInvalidReason;
        }

        long effectiveRebuildsStarted() {
            return effectiveRebuildsStarted;
        }

        int budgetRemaining() {
            return budgetRemaining;
        }

        boolean budgetExhausted() {
            return budgetExhausted;
        }

        long hardFaultEffectiveRebuildsStarted() {
            return hardFaultEffectiveRebuildsStarted;
        }

        int hardFaultBudgetRemaining() {
            return hardFaultBudgetRemaining;
        }

        boolean hardFaultBudgetExhausted() {
            return hardFaultBudgetExhausted;
        }

        long rebuildEpoch() {
            return rebuildEpoch;
        }
    }

    static final class IntegrityTruthSnapshot {
        private final long replayRecoveryStableOkWindows;
        private final long replayRecoveryFailures;
        private final long replayRecoveryBudgetUsed;
        private final int replayRecoveryBudgetRemaining;
        private final boolean replayRecoveryBudgetExhausted;
        private final DataIntegrityFsm.Reason lastRecoveryFailureReason;
        private final long replayRecentBurstMemoryApplied;
        private final long replayPostRebuildQuietSuppressions;
        private final long replayHardFaultObserved;
        private final long replayHardFaultSuppressedQuietWindow;
        private final long replayHardFaultSuppressedBurstMemory;
        private final long replayHardFaultRecoveryFailures;
        private final long replayHardFaultBudgetUsed;
        private final int replayHardFaultBudgetRemaining;
        private final boolean replayHardFaultBudgetExhausted;
        private final long replayStableOkWindowsAfterHardFault;
        private final DataIntegrityFsm.Reason lastHardFaultRecoveryFailureReason;
        private final String replayHardFaultTruth;

        IntegrityTruthSnapshot(long replayRecoveryStableOkWindows,
                               long replayRecoveryFailures,
                               long replayRecoveryBudgetUsed,
                               int replayRecoveryBudgetRemaining,
                               boolean replayRecoveryBudgetExhausted,
                               DataIntegrityFsm.Reason lastRecoveryFailureReason,
                               long replayRecentBurstMemoryApplied,
                               long replayPostRebuildQuietSuppressions,
                               long replayHardFaultObserved,
                               long replayHardFaultSuppressedQuietWindow,
                               long replayHardFaultSuppressedBurstMemory,
                               long replayHardFaultRecoveryFailures,
                               long replayHardFaultBudgetUsed,
                               int replayHardFaultBudgetRemaining,
                               boolean replayHardFaultBudgetExhausted,
                               long replayStableOkWindowsAfterHardFault,
                               DataIntegrityFsm.Reason lastHardFaultRecoveryFailureReason,
                               String replayHardFaultTruth) {
            this.replayRecoveryStableOkWindows = replayRecoveryStableOkWindows;
            this.replayRecoveryFailures = replayRecoveryFailures;
            this.replayRecoveryBudgetUsed = replayRecoveryBudgetUsed;
            this.replayRecoveryBudgetRemaining = replayRecoveryBudgetRemaining;
            this.replayRecoveryBudgetExhausted = replayRecoveryBudgetExhausted;
            this.lastRecoveryFailureReason = lastRecoveryFailureReason;
            this.replayRecentBurstMemoryApplied = replayRecentBurstMemoryApplied;
            this.replayPostRebuildQuietSuppressions = replayPostRebuildQuietSuppressions;
            this.replayHardFaultObserved = replayHardFaultObserved;
            this.replayHardFaultSuppressedQuietWindow = replayHardFaultSuppressedQuietWindow;
            this.replayHardFaultSuppressedBurstMemory = replayHardFaultSuppressedBurstMemory;
            this.replayHardFaultRecoveryFailures = replayHardFaultRecoveryFailures;
            this.replayHardFaultBudgetUsed = replayHardFaultBudgetUsed;
            this.replayHardFaultBudgetRemaining = replayHardFaultBudgetRemaining;
            this.replayHardFaultBudgetExhausted = replayHardFaultBudgetExhausted;
            this.replayStableOkWindowsAfterHardFault = replayStableOkWindowsAfterHardFault;
            this.lastHardFaultRecoveryFailureReason = lastHardFaultRecoveryFailureReason;
            this.replayHardFaultTruth = replayHardFaultTruth;
        }

        long replayRecoveryStableOkWindows() {
            return replayRecoveryStableOkWindows;
        }

        long replayRecoveryFailures() {
            return replayRecoveryFailures;
        }

        long replayRecoveryBudgetUsed() {
            return replayRecoveryBudgetUsed;
        }

        int replayRecoveryBudgetRemaining() {
            return replayRecoveryBudgetRemaining;
        }

        boolean replayRecoveryBudgetExhausted() {
            return replayRecoveryBudgetExhausted;
        }

        DataIntegrityFsm.Reason lastRecoveryFailureReason() {
            return lastRecoveryFailureReason;
        }

        long replayRecentBurstMemoryApplied() {
            return replayRecentBurstMemoryApplied;
        }

        long replayPostRebuildQuietSuppressions() {
            return replayPostRebuildQuietSuppressions;
        }

        long replayHardFaultObserved() {
            return replayHardFaultObserved;
        }

        long replayHardFaultSuppressedQuietWindow() {
            return replayHardFaultSuppressedQuietWindow;
        }

        long replayHardFaultSuppressedBurstMemory() {
            return replayHardFaultSuppressedBurstMemory;
        }

        long replayHardFaultRecoveryFailures() {
            return replayHardFaultRecoveryFailures;
        }

        long replayHardFaultBudgetUsed() {
            return replayHardFaultBudgetUsed;
        }

        int replayHardFaultBudgetRemaining() {
            return replayHardFaultBudgetRemaining;
        }

        boolean replayHardFaultBudgetExhausted() {
            return replayHardFaultBudgetExhausted;
        }

        long replayStableOkWindowsAfterHardFault() {
            return replayStableOkWindowsAfterHardFault;
        }

        DataIntegrityFsm.Reason lastHardFaultRecoveryFailureReason() {
            return lastHardFaultRecoveryFailureReason;
        }

        String replayHardFaultTruth() {
            return replayHardFaultTruth;
        }
    }

    private static final class AutoRebuildGovernorState {
        long lastAllowedNs;
        long lastCompletedNs;
        long lastSuppressedDuplicateLogNs;
        long lastSuppressedInProgressLogNs;
        long lastAllowedEpoch;
        int suppressedDuplicateBurstCount;
        int suppressedInProgressBurstCount;
        com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason lastAllowedReason =
                com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
        com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason lastCompletedReason =
                com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
    }

    record ParameterContract(
            String fieldName,
            String uiLabel,
            MutabilityClass mutabilityClass,
            ParameterSurface surface,
            ParameterDecision decision) {
    }

    private static final java.util.Map<String, ParameterContract> PARAMETER_CONTRACTS =
            buildParameterContracts();

    // Global trading lock is now in com.asd.v12_2.core.exec.GlobalTradingLock
    // Using the centralized lock ensures proper lock/unlock across all components

    private LongSupplier clock = System::nanoTime;
    private InstrumentInfo instrumentInfo;
    private ExecutionEngine.Gateway orderGateway;
    private StrategyContext stateMachine;
    private EventBus eventBus;
    private Api api;
    private Engine engine;
    private final BookmapIngress ingress = new BookmapIngress();
    private double tickSize;
    private String alias;
    private long lastAliveIntervalCount = 0L;
    private long lastEngineIntervalCount = 0L;
    private long stallIntervalCount = 0L;
    private com.asd.v12_2.core.integrity.DataIntegrityFsm.State lastIntegrityState;
    private long lastIntegrityCountersLogNs;
    private long lastDiagnosticsLogNs;
    private long lastNoTradesTriageNs;
    private long lastNoTradesDiagNs;
    private long lastTradeGateSummaryNs;
    private long fillsSeen;
    private final StringBuilder noTradesSb = new StringBuilder(220);
    private final StringBuilder noTradesDiagSb = new StringBuilder(320);
    private final StringBuilder tradeGateSb = new StringBuilder(320);
    private boolean captureEnabled;
    private boolean proofCaptureEnabled;
    private boolean startupMarkerPublished;
    private boolean shutdownMarkerPublished;
    private final AtomicBoolean reloadRequested = new AtomicBoolean(false);
    private boolean isReplayMode;
    private boolean staleSettingsAutoResetDone;
    private boolean replayResyncActive;
    private int replayResyncIntervalsRemaining;
    private long replayResyncStartLocalTs;
    private long lastReplayRebuildEventVersion;
    private long reloadRequestedLocalTs;
    private static final String PROP_CAPTURE_ENABLED = "asd.capture.enabled";
    private static final String PROP_CAPTURE_PATH = "asd.capture.path";
    private static final String PROP_CAPTURE_ASYNC = "asd.capture.async";
    private static final String PROP_CAPTURE_BUFFER_MB = "asd.capture.bufferMb";
    private static final String PROP_CAPTURE_POOL_SIZE = "asd.capture.poolSize";
    private static final String ENV_CAPTURE_ENABLED = "ASD_CAPTURE_ENABLED";
    private static final String ENV_CAPTURE_PATH = "ASD_CAPTURE_PATH";
    private static final String ENV_CAPTURE_ASYNC = "ASD_CAPTURE_ASYNC";
    private static final String ENV_CAPTURE_BUFFER_MB = "ASD_CAPTURE_BUFFER_MB";
    private static final String ENV_CAPTURE_POOL_SIZE = "ASD_CAPTURE_POOL_SIZE";
    private static final String PROP_HEARTBEAT_EVERY_INTERVALS = "asd.heartbeat.everyIntervals";
    private static final String ENV_HEARTBEAT_EVERY_INTERVALS = "ASD_HEARTBEAT_EVERY_INTERVALS";
    private static final String ADDON_VERSION = "12.2.2";
    private static final int CURRENT_SETTINGS_SCHEMA = 3;
    private static final int REQUIRED_JAVA_MAJOR = 17;
    private static final long STALL_INTERVAL_THRESHOLD = 100L;
    private static final long HEARTBEAT_EVERY_INTERVALS = resolveHeartbeatEveryIntervals();
    private static final long NO_TRADES_DIAG_INTERVAL_NS = 5_000_000_000L;
    private static final long TRADE_GATE_SUMMARY_INTERVAL_NS = 30_000_000_000L;
    private static final long PROOF_CAPTURE_MIN_INTERVALS = 5L;
    /** Option A: when using deterministic rebuild, only emit SNAPSHOT_END as failsafe after this many intervals (30s at 100ms). */
    private static final int REPLAY_RESYNC_FAILSAFE_INTERVALS = 300;
    private static final long RESYNC_FAILSAFE_NS = 10_000_000_000L;
    private static final long TEST_ORDER_CANCEL_DELAY_NS = 1_500_000_000L;
    private static final String SMOKE_TEST_NOTICE = "SMOKE_TEST_MODE enabled: no orders will be sent.";
    private static final int ADDON_TRADING = 1;
    private static final int ADDON_ANALYZER = 2;
    private static final java.util.concurrent.ConcurrentHashMap<String, Integer> ADDON_REGISTRY = new java.util.concurrent.ConcurrentHashMap<>();
    private final String instanceId = shortInstanceId();
    private boolean resyncStartEmitted;
    private long resyncStartNs;
    private Boolean lastEnabledFlag = null;
    private Boolean lastSmokeTestFlag = null;
    private Boolean lastDebugForceEntryFlag = null;
    private boolean smokeTestWarned;
    private String replayDetectSource = "unknown";
    private boolean disabledOnLoadNoticeLogged;
    private boolean disabledOnLoadNoticeDelivered;
    private final java.util.Set<String> previousSessionDisableWarningDeliveredPhases =
            java.util.concurrent.ConcurrentHashMap.newKeySet();
    private boolean sessionReachedStableTradableWindow;
    private boolean applyReloadPending;
    private boolean applyReloadPrevEnabled;
    private boolean applyReloadLatched;
    private boolean resetDefaultsLatched;
    private boolean tradingSupportedFlag;
    private boolean testOrderSent;
    private boolean testOrderCancelSent;
    private boolean testOrderBlockedLogged;
    private boolean parameterSelfTestDone;
    private long testOrderSentNs;
    private long testOrderCancelAfterNs;
    private String testOrderClientId;
    private String testOrderOrderId;
    private static volatile AddonArtifactInfo cachedArtifactInfo;
    private java.util.Map<String, String> activeRequestedValues = new java.util.LinkedHashMap<>();
    private java.util.Map<String, String> stagedLatchedValues = new java.util.LinkedHashMap<>();
    private java.util.Set<String> pendingStartupOnlyFields = new java.util.LinkedHashSet<>();
    private java.util.Map<String, String> lastEffectiveValues = new java.util.LinkedHashMap<>();
    private java.util.List<String> lastOverrideReasons = new java.util.ArrayList<>();
    private ReloadRequestMode reloadRequestMode = ReloadRequestMode.AUTO_REBUILD;
    private ReloadRequestMode activeReloadRequestMode = ReloadRequestMode.AUTO_REBUILD;
    private ReloadExecutionPlan activeReloadPlan = ReloadExecutionPlan.NO_OP;
    private ControlPlanePhase controlPlanePhase = ControlPlanePhase.INITIALIZING;
    private StartupProfile activeStartupProfile = StartupProfile.BASELINE_PROFILE;
    private boolean controlPlaneModeResolved;
    private boolean controlPlaneConfigFinal;
    private boolean reloadCompletionPending;
    private String lastControlPlaneSnapshotKey = "";
    private String addonManifestVersion = ADDON_VERSION;
    private String addonBuildTime = "unknown";
    private int controlPlaneFinalizationCount;
    private RuntimeTruthSnapshot finalizedRuntimeTruth = new RuntimeTruthSnapshot(
            false,
            false,
            EngineConfig.ReplayValidationMode.FULL_FIDELITY,
            "LIVE",
            false);
    private static final long AUTO_REBUILD_DEDUPE_WINDOW_NS = 2_000_000_000L;
    private static final long AUTO_REBUILD_COMPLETION_COOLDOWN_NS = 5_000_000_000L;
    private static final long AUTO_REBUILD_SUPPRESSION_LOG_WINDOW_NS = 5_000_000_000L;
    private final Object autoRebuildGovernorLock = new Object();
    private final java.util.Map<String, AutoRebuildGovernorState> autoRebuildGovernorStates =
            new java.util.concurrent.ConcurrentHashMap<>();
    private long replaySessionGeneration = 1L;
    private long rebuildEpoch;
    private long autoRebuildRequestedCount;
    private long autoRebuildSuppressedDuplicateCount;
    private long autoRebuildSuppressedInProgressCount;
    private long autoRebuildSuppressedBudgetExhaustedCount;
    private long autoRebuildAllowedAfterCooldownCount;
    private long autoRebuildAllowedReasonEscalationCount;
    private long autoRebuildRejectedInvalidReasonCount;
    private long autoRebuildEffectiveCount;
    private int replayRecoveryRebuildBudget = EngineConfig.DEFAULT_REPLAY_RECOVERY_REBUILD_BUDGET;
    private boolean replayRecoveryBudgetExhausted;
    private long autoRebuildHardFaultEffectiveCount;
    private int replayHardFaultRebuildBudget = EngineConfig.DEFAULT_REPLAY_HARD_FAULT_REBUILD_BUDGET;
    private boolean replayHardFaultBudgetExhausted;
    private String pendingAutoRebuildBurstFamily = "";
    private String pendingAutoRebuildBurstKey = "";
    private long pendingAutoRebuildEpoch;
    private com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason pendingAutoRebuildReason =
            com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
    private String activeAutoRebuildBurstFamily = "";
    private String activeAutoRebuildBurstKey = "";
    private long activeAutoRebuildEpoch;
    private com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason activeAutoRebuildReason =
            com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
    private String lastCompletedAutoRebuildBurstFamily = "";
    private com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason lastCompletedAutoRebuildReason =
            com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
    private long lastCompletedAutoRebuildNs;
    private String pendingReloadSource = "startup";
    private String pendingReloadReasonClass = "NONE";
    private String pendingReloadReason = "NONE";
    private Engine lastIntegrityHarvestEngine;
    private long lastHarvestedReplayRecoveryStableOkWindows;
    private long lastHarvestedReplayRecoveryFailures;
    private long lastHarvestedReplayRecentBurstMemoryApplied;
    private long lastHarvestedReplayPostRebuildQuietSuppressions;
    private long lastHarvestedReplayHardFaultObserved;
    private long lastHarvestedReplayHardFaultSuppressedQuietWindow;
    private long lastHarvestedReplayHardFaultSuppressedBurstMemory;
    private long lastHarvestedReplayHardFaultRecoveryFailures;
    private long lastHarvestedReplayStableOkWindowsAfterHardFault;
    private long integrityTruthReplayRecoveryStableOkWindows;
    private long integrityTruthReplayRecoveryFailures;
    private long integrityTruthReplayRecentBurstMemoryApplied;
    private long integrityTruthReplayPostRebuildQuietSuppressions;
    private long integrityTruthReplayHardFaultObserved;
    private long integrityTruthReplayHardFaultSuppressedQuietWindow;
    private long integrityTruthReplayHardFaultSuppressedBurstMemory;
    private long integrityTruthReplayHardFaultRecoveryFailures;
    private long integrityTruthReplayStableOkWindowsAfterHardFault;
    private DataIntegrityFsm.Reason integrityTruthLastRecoveryFailureReason = DataIntegrityFsm.Reason.NONE;
    private DataIntegrityFsm.Reason integrityTruthLastHardFaultRecoveryFailureReason = DataIntegrityFsm.Reason.NONE;
    private static final java.util.concurrent.atomic.AtomicLong PREVIOUS_SESSION_WARNING_SESSION_GENERATION =
            new java.util.concurrent.atomic.AtomicLong(1L);
    private static final String PREVIOUS_SESSION_DISABLE_WARNING_PROPERTY_PREFIX =
            "asd.previousSessionDisableWarning.";
    private static final java.util.Set<String> PREVIOUS_SESSION_DISABLE_WARNING_SESSION_KEYS =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    private static final boolean RTH_PROFILE_ENABLED = !Boolean.getBoolean("asd.noRthForce");
    private static final java.util.Map<String, Integer> RTH_PROFILE_INT_OVERRIDES = java.util.Map.ofEntries(
            java.util.Map.entry("MAX_CONSEC_STOPS", EngineConfig.DEFAULT_MAX_CONSEC_LOSSES),
            java.util.Map.entry("MAX_TRADES_PER_5MIN", EngineConfig.DEFAULT_MAX_TRADES_PER_5MIN),
            java.util.Map.entry("STOP_TICKS_VACUUM", EngineConfig.DEFAULT_STOP_TICKS_VACUUM),
            java.util.Map.entry("TARGET_TICKS_VACUUM", EngineConfig.DEFAULT_TARGET_TICKS_VACUUM),
            java.util.Map.entry("ABS_MIN_PERSIST_MS", (int) EngineConfig.DEFAULT_ABS_MIN_PERSIST_MS),
            java.util.Map.entry("ABS_DECAY_HALF_LIFE_MS", (int) EngineConfig.DEFAULT_ABS_DECAY_HALF_LIFE_MS),
            java.util.Map.entry("MODEL_WARMUP_SAMPLES", EngineConfig.DEFAULT_MODEL_WARMUP_SAMPLES),
            java.util.Map.entry("COOLDOWN_MS", (int) EngineConfig.DEFAULT_COOLDOWN_MS),
            java.util.Map.entry("ABS_DEPTH_TRADE_WINDOW_MS", (int) EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_MS),
            java.util.Map.entry("STOP_TICKS_FADE", EngineConfig.DEFAULT_STOP_TICKS_FADE),
            java.util.Map.entry("TARGET_TICKS_FADE", EngineConfig.DEFAULT_TARGET_TICKS_FADE),
            java.util.Map.entry("MAX_HOLD_MS", (int) EngineConfig.DEFAULT_MAX_HOLD_MS));
    private static final java.util.Map<String, Double> RTH_PROFILE_DOUBLE_OVERRIDES = java.util.Map.ofEntries(
            java.util.Map.entry("DIST_CONF_MIN", EngineConfig.DEFAULT_DIST_CONF_MIN));
    private static final java.util.Map<String, Integer> DEBUG_PROFILE_INT_OVERRIDES = java.util.Map.ofEntries(
            java.util.Map.entry("STOP_MIN_LEVELS", 1),
            java.util.Map.entry("ABS_MIN_PERSIST_MS", 0),
            java.util.Map.entry("MODEL_WARMUP_SAMPLES", 1));
    private static final java.util.Map<String, Double> DEBUG_PROFILE_DOUBLE_OVERRIDES = java.util.Map.ofEntries(
            java.util.Map.entry("GAMMA_DIR", 0.01),
            java.util.Map.entry("GAMMA_FILL", 0.01),
            java.util.Map.entry("SWEEP_ZMIN", 0.5),
            java.util.Map.entry("ABS_ZABS_MIN", 1.0),
            java.util.Map.entry("DIST_CONF_MIN", 0.10));

    private static java.util.Map<String, ParameterContract> buildParameterContracts() {
        java.util.LinkedHashMap<String, ParameterContract> contracts = new java.util.LinkedHashMap<>();
        addContract(contracts, "ENABLED", "Enable engine", MutabilityClass.RUNTIME_MUTABLE, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ACTIVE_WINDOW_TICKS", "Active window ticks", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ABS_TRIGGER_VOLUME", "Absorption trigger volume", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "RELOAD_CLUSTER_WINDOW_MS", "Reload cluster window (ms)", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "STOP_MIN_VOL", "Sweep min volume", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "STOP_WINDOW_MS", "Sweep window (ms)", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "STOP_MIN_LEVELS", "Min levels cleared", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "SWEEP_MAX_VOL", "Sweep max volume", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "SWEEP_ICEBERG_MAX_DIST_TICKS", "Sweep iceberg max distance", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "SWEEP_MAX_GAP_MS", "Sweep max inter-trade gap (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "DISTRIBUTION_WINDOW_MS", "Distribution window (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "DIST_REFILL_HIGH", "Distribution refill high", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "DIST_REFILL_LOW", "Distribution refill low", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "DIST_CONF_MIN", "Distribution confidence min", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "SWEEP_ZMIN", "Sweep z-min", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ABS_ZABS_MIN", "Absorption zAbs min", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ABS_MIN_PERSIST_MS", "Absorption min persist (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ABS_DECAY_HALF_LIFE_MS", "Absorption decay half-life (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ABS_MODE", "Absorption mode", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ABS_DEPTH_TRADE_WINDOW_MS", "Absorption depth-trade window (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ICEBERG_RELOAD_MODE", "Iceberg reload mode", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ICEBERG_CANCEL_ADD_HEURISTIC", "Iceberg cancel+add heuristic", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "IMPACT_PROX_TICKS", "Impact proximity ticks", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "CONFLUENCE_THRESHOLD", "Confluence threshold", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "ENABLE_FADE", "Enable fade playbook", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "ORDER_QTY", "Default quantity", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "STOP_TICKS_FADE", "Stop ticks fade", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "TARGET_TICKS_FADE", "Target ticks fade", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "STOP_TICKS_VACUUM", "Stop ticks vacuum", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "TARGET_TICKS_VACUUM", "Target ticks vacuum", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "TARGET_TICKS", "Target ticks", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "STOP_TICKS", "Stop ticks", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "KEY_LEVEL_TOLERANCE_TICKS", "Key level tolerance", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "VWAP_LEVEL", "VWAP level", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "ONH_LEVEL", "Overnight high", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "ONL_LEVEL", "Overnight low", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "WATCH_TIMEOUT_SECONDS", "Watch timeout (s)", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "ARMED_TIMEOUT_SECONDS", "Armed timeout (s)", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "COOLDOWN_MS", "Cooldown (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "COOLDOWN_SECONDS", "Cooldown (s)", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "VALIDATION_MODE", "Validation mode (lower thresholds)", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "MAX_CONSEC_STOPS", "Max consecutive losses", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "MAX_REJECTS_PER_MIN", "Max rejects per minute", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "MAX_TRADES_PER_5MIN", "Max trades per 5 min", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "MAX_REJECTIONS", "Max consecutive rejections", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "MAX_DAILY_LOSS", "Max daily loss", MutabilityClass.RUNTIME_MUTABLE, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "MAX_INVENTORY", "Max position", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "SESSION_GATING", "Session gating", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "BLOCK_LUNCH", "Block lunch window", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "SELECTION_ENABLED", "Selection enabled", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "VOT_DIR_MARKOUT_THRESHOLD_TICKS", "Direction label ticks", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "VOT_FILL_HORIZON_MS", "Fill window (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "VOT_TOXICITY_HORIZON_MS", "Tox window (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "VOT_TOXICITY_MAE_THRESHOLD_TICKS", "Tox MAE ticks", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "MARKOUT_HORIZON_MS", "Markout horizon (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "MARKOUT_GUARDRAIL_WINDOW", "Markout guardrail window", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "GAMMA_DIR", "Gamma dir", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "GAMMA_FILL", "Gamma fill", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "MODEL_WARMUP_SAMPLES", "Model warmup samples", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ENTRY_TTL_MS_PASSIVE", "Entry TTL passive (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ENTRY_TTL_MS_MARKETABLE", "Entry TTL marketable (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "MAX_ENTRY_SLIPPAGE_TICKS", "Max entry slippage (ticks)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "MAX_HOLD_MS", "Max hold (ms)", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "CAPTURE_ENABLED", "Capture enabled", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "CAPTURE_PATH", "Capture path", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "CAPTURE_ASYNC", "Capture async", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "CAPTURE_BUFFER_MB", "Capture buffer (MB)", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "CAPTURE_POOL_SIZE", "Capture pool size", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "PROOF_CAPTURE", "Proof capture mode", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "RESET_TO_SPEC_DEFAULTS", "Reset to spec defaults", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "INFO", "Info", MutabilityClass.RUNTIME_MUTABLE, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "DEBUG_DECISIONS_N", "Debug decisions (first N)", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "DEBUG_DECISION_SAMPLE_RATE", "Debug decision sample rate", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "DIAGNOSTICS_ENABLED", "Diagnostics enabled", MutabilityClass.RUNTIME_MUTABLE, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "NO_TRADES_TRIAGE_SEC", "No trades triage sec", MutabilityClass.RUNTIME_MUTABLE, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "FORCE_REPLAY_MODE", "Force replay mode", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "ENABLE_ML_IN_REPLAY", "Enable ML gates in replay", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "REPLAY_VALIDATION_MODE", "Replay validation mode", MutabilityClass.STARTUP_ONLY, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "ALLOW_REPLAY_TIMESTAMP_REWIND", "Replay: allow timestamp rewind", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "RESTART_REQUIRED", "Restart required for changes", MutabilityClass.DEBUG_ONLY, ParameterSurface.REMOVED, ParameterDecision.REMOVE);
        addContract(contracts, "SETTINGS_SCHEMA", "Settings schema", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "SMOKE_TEST_MODE", "Smoke test mode (no orders)", MutabilityClass.RUNTIME_MUTABLE, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "DEBUG_FORCE_ENTRY", "Debug force entry", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "SEND_TEST_ORDER_ON_STARTUP", "Send test order on startup", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "TEST_ORDER_OFFSET_TICKS", "Test order offset ticks", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "APPLY_AND_RELOAD", "Apply & Reload", MutabilityClass.RUNTIME_MUTABLE, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "AUTO_REENABLE_AFTER_RELOAD", "Auto re-enable after reload", MutabilityClass.RUNTIME_MUTABLE, ParameterSurface.MAIN_UI, ParameterDecision.KEEP);
        addContract(contracts, "AUTO_ENABLE_IN_REPLAY", "Auto-enable in replay", MutabilityClass.DEBUG_ONLY, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        addContract(contracts, "ABS_GATE_ENABLED", "Absorption gate enabled", MutabilityClass.LATCHED_UNTIL_FLAT, ParameterSurface.HIDDEN, ParameterDecision.HIDE);
        return java.util.Collections.unmodifiableMap(contracts);
    }

    private static void addContract(java.util.Map<String, ParameterContract> contracts,
            String fieldName,
            String uiLabel,
            MutabilityClass mutabilityClass,
            ParameterSurface surface,
            ParameterDecision decision) {
        contracts.put(fieldName, new ParameterContract(fieldName, uiLabel, mutabilityClass, surface, decision));
    }

    static java.util.Map<String, ParameterContract> parameterContracts() {
        return PARAMETER_CONTRACTS;
    }

    static java.util.Set<String> mainUiParameterFields() {
        java.util.LinkedHashSet<String> fields = new java.util.LinkedHashSet<>();
        for (ParameterContract contract : PARAMETER_CONTRACTS.values()) {
            if (contract.surface() == ParameterSurface.MAIN_UI) {
                fields.add(contract.fieldName());
            }
        }
        return java.util.Collections.unmodifiableSet(fields);
    }

    EngineConfig buildParamsForTest() {
        return buildParams();
    }

    void syncControlPlaneForTest(String source) {
        syncControlPlaneSettings(source);
    }

    int pendingStartupOnlyChangeCount() {
        return pendingStartupOnlyFields.size();
    }

    int stagedLatchedChangeCount() {
        return stagedLatchedValues.size();
    }

    java.util.Map<String, String> effectiveConfigValuesForTest() {
        return new java.util.LinkedHashMap<>(lastEffectiveValues);
    }

    java.util.List<String> overrideReasonsForTest() {
        return new java.util.ArrayList<>(lastOverrideReasons);
    }

    void primeRequestedValuesForTest() {
        this.activeRequestedValues = captureRequestedValues();
        this.pendingStartupOnlyFields = new java.util.LinkedHashSet<>();
        this.stagedLatchedValues = new java.util.LinkedHashMap<>();
    }

    void setStateMachineForTest(StrategyContext stateMachine) {
        this.stateMachine = stateMachine;
    }

    void setAliasForTest(String alias) {
        this.alias = alias;
    }

    ControlPlanePhase controlPlanePhaseForTest() {
        return controlPlanePhase;
    }

    boolean controlPlaneConfigFinalForTest() {
        return controlPlaneConfigFinal;
    }

    int controlPlaneFinalizationCountForTest() {
        return controlPlaneFinalizationCount;
    }

    StartupProfile startupProfileForTest() {
        return activeStartupProfile;
    }

    void beginControlPlaneForTest(boolean modeResolved, String reason) {
        beginControlPlaneInitialization(modeResolved, reason);
    }

    void resolveModeForTest(boolean replayDetected, String source) {
        if (replayDetected) {
            if (resolveReplayModeTransition(source, false)) {
                finalizeControlPlaneSnapshot("startup", null, true, "replay-mode-resolved:" + source);
            }
        } else {
            maybeFinalizeModeResolution(source);
        }
    }

    void resetToSpecDefaultsForTest() {
        resetToSpecDefaults();
    }

    String infoForTest() {
        return INFO;
    }

    boolean reloadRequestedForTest() {
        return reloadRequested.get();
    }

    RuntimeTruthSnapshot runtimeTruthForTest() {
        return currentRuntimeTruth(null);
    }

    IntegrityTruthSnapshot integrityTruthForTest() {
        return currentIntegrityTruthSnapshot(engine);
    }

    boolean stableTradableWindowReachedForTest() {
        return sessionReachedStableTradableWindow;
    }

    void observeStableTradableWindowForTest(boolean integrityAllowsEntries,
                                            long replayRecoveryStableOkWindows,
                                            long replayStableOkWindowsAfterHardFault) {
        observeStableTradableWindow(
                integrityAllowsEntries,
                replayRecoveryStableOkWindows,
                replayStableOkWindowsAfterHardFault);
    }

    AutoRebuildGovernorStats autoRebuildGovernorStatsForTest() {
        synchronized (autoRebuildGovernorLock) {
            int budgetRemaining = Math.max(0, replayRecoveryRebuildBudget - (int) autoRebuildEffectiveCount);
            int hardFaultBudgetRemaining = Math.max(0,
                    replayHardFaultRebuildBudget - (int) autoRebuildHardFaultEffectiveCount);
            return new AutoRebuildGovernorStats(
                    autoRebuildRequestedCount,
                    autoRebuildSuppressedDuplicateCount,
                    autoRebuildSuppressedInProgressCount,
                    autoRebuildSuppressedBudgetExhaustedCount,
                    autoRebuildAllowedAfterCooldownCount,
                    autoRebuildAllowedReasonEscalationCount,
                    autoRebuildRejectedInvalidReasonCount,
                    autoRebuildEffectiveCount,
                    budgetRemaining,
                    replayRecoveryBudgetExhausted,
                    autoRebuildHardFaultEffectiveCount,
                    hardFaultBudgetRemaining,
                    replayHardFaultBudgetExhausted,
                    rebuildEpoch);
        }
    }

    String activeAutoRebuildBurstKeyForTest() {
        synchronized (autoRebuildGovernorLock) {
            return activeAutoRebuildBurstKey;
        }
    }

    String pendingAutoRebuildBurstKeyForTest() {
        synchronized (autoRebuildGovernorLock) {
            return pendingAutoRebuildBurstKey;
        }
    }

    void clearReloadRequestedForTest() {
        reloadRequested.set(false);
    }

    void setReplayRecoveryBudgetForTest(int budget) {
        synchronized (autoRebuildGovernorLock) {
            replayRecoveryRebuildBudget = Math.max(1, budget);
            replayRecoveryBudgetExhausted = autoRebuildEffectiveCount >= replayRecoveryRebuildBudget;
        }
    }

    void setReplayHardFaultBudgetForTest(int budget) {
        synchronized (autoRebuildGovernorLock) {
            replayHardFaultRebuildBudget = Math.max(1, budget);
            replayHardFaultBudgetExhausted =
                    autoRebuildHardFaultEffectiveCount >= replayHardFaultRebuildBudget;
        }
    }

    void setReloadInProgressForTest(boolean inProgress) {
        reloadCompletionPending = inProgress;
        replayResyncActive = inProgress;
        resyncStartEmitted = inProgress;
        synchronized (autoRebuildGovernorLock) {
            if (!inProgress) {
                activeAutoRebuildBurstFamily = "";
                activeAutoRebuildBurstKey = "";
                activeAutoRebuildEpoch = 0L;
                activeAutoRebuildReason = com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
            }
        }
    }

    void logEnabledStatusForTest(String source) {
        logEnabledStatus(source);
    }

    static void resetPreviousSessionDisableWarningsForTest() {
        PREVIOUS_SESSION_DISABLE_WARNING_SESSION_KEYS.clear();
        java.util.Set<String> propertyNames = new java.util.HashSet<>(System.getProperties().stringPropertyNames());
        for (String propertyName : propertyNames) {
            if (propertyName.startsWith(PREVIOUS_SESSION_DISABLE_WARNING_PROPERTY_PREFIX)) {
                System.clearProperty(propertyName);
            }
        }
        PREVIOUS_SESSION_WARNING_SESSION_GENERATION.set(1L);
    }

    static void advancePreviousSessionDisableWarningsForTest() {
        PREVIOUS_SESSION_WARNING_SESSION_GENERATION.incrementAndGet();
    }

    static void clearPreviousSessionDisableWarningMemoryForTest() {
        PREVIOUS_SESSION_DISABLE_WARNING_SESSION_KEYS.clear();
    }

    int previousSessionDisableWarningCountForTest() {
        return PREVIOUS_SESSION_DISABLE_WARNING_SESSION_KEYS.size();
    }

    void requestAutoReloadForTest(com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason reason, long localTs) {
        requestReload(ReloadRequestMode.AUTO_REBUILD, reason, localTs, "test-auto-rebuild");
    }

    void startAutoReloadForTest(String reason) {
        reloadRequested.set(false);
        reloadRequestMode = ReloadRequestMode.AUTO_REBUILD;
        markControlPlaneReloadPending(reason);
    }

    void completeAutoReloadForTest(String source, long localTs) {
        this.clock = () -> localTs;
        reloadRequested.set(false);
        reloadCompletionPending = true;
        activeReloadPlan = ReloadExecutionPlan.DETERMINISTIC_REBUILD;
        markControlPlaneReloadApplied(source, true);
        finalizeControlPlaneSnapshot("reload", null, true, source);
    }

    void pollApplyAndReloadForTest() {
        pollApplyAndReloadButton();
    }

    void completeReloadForTest(String source, boolean startupOnlyApplied) {
        reloadRequested.set(false);
        reloadCompletionPending = true;
        activeReloadPlan = startupOnlyApplied ? ReloadExecutionPlan.API_RELOAD : ReloadExecutionPlan.DETERMINISTIC_REBUILD;
        markControlPlaneReloadApplied(source, startupOnlyApplied);
        finalizeControlPlaneSnapshot("reload", null, true, source);
    }

    @Override
    public void initialize(String alias, InstrumentInfo info, Api api, InitialState initialState) {
        try {
            String javaVersion = System.getProperty("java.version");
            String apiVersion = detectBookmapApiVersion(api);
            AddonArtifactInfo artifactInfo = resolveAddonArtifactInfo();
            velox.api.layer1.common.Log.info(String.format(
                    "%s Startup: java=%s addon=%s bookmapApi=%s",
                    logPrefixBase(), javaVersion, ADDON_VERSION, apiVersion));
            runParameterBindingSelfTest();
            String jarName = artifactInfo.jarName();
            String buildTime = artifactInfo.buildTime();
            this.addonManifestVersion = artifactInfo.implementationVersion();
            this.addonBuildTime = buildTime;
            this.finalizedRuntimeTruth = computeRuntimeTruth(null);
            velox.api.layer1.common.Log.info(String.format(
                    "%s Addon banner: version=%s jar=%s buildTime=%s",
                    logPrefixBase(), ADDON_VERSION, jarName, buildTime));
            int javaMajor = parseJavaMajor(javaVersion);
            if (javaMajor > 0 && javaMajor < REQUIRED_JAVA_MAJOR) {
                velox.api.layer1.common.Log.error(String.format(
                        "%s Unsupported Java version %s (need %d+). Addon disabled.",
                        logPrefixBase(), javaVersion, REQUIRED_JAVA_MAJOR), (Throwable) null);
                return;
            }
            this.alias = alias;
            this.instrumentInfo = info;
            this.api = api;
            this.tickSize = info.pips;
            this.replaySessionGeneration = 1L;
            synchronized (autoRebuildGovernorLock) {
                this.rebuildEpoch = 0L;
                this.autoRebuildGovernorStates.clear();
                this.pendingAutoRebuildBurstFamily = "";
                this.pendingAutoRebuildBurstKey = "";
                this.pendingAutoRebuildEpoch = 0L;
                this.pendingAutoRebuildReason = com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
                this.activeAutoRebuildBurstFamily = "";
                this.activeAutoRebuildBurstKey = "";
                this.activeAutoRebuildEpoch = 0L;
                this.activeAutoRebuildReason = com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
                this.lastCompletedAutoRebuildBurstFamily = "";
                this.lastCompletedAutoRebuildReason = com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
                this.lastCompletedAutoRebuildNs = 0L;
                this.autoRebuildRequestedCount = 0L;
                this.autoRebuildSuppressedDuplicateCount = 0L;
                this.autoRebuildSuppressedInProgressCount = 0L;
                this.autoRebuildSuppressedBudgetExhaustedCount = 0L;
                this.autoRebuildAllowedAfterCooldownCount = 0L;
                this.autoRebuildAllowedReasonEscalationCount = 0L;
                this.autoRebuildRejectedInvalidReasonCount = 0L;
                this.autoRebuildEffectiveCount = 0L;
                this.autoRebuildHardFaultEffectiveCount = 0L;
                this.replayRecoveryBudgetExhausted = false;
                this.replayHardFaultBudgetExhausted = false;
            }
            // Route GlobalTradingLock logs to Bookmap logger
            GlobalTradingLock.setLogger(msg -> velox.api.layer1.common.Log.info(msg));
            if (!isAnalyzerContext()) {
                if (SMOKE_TEST_MODE != null && SMOKE_TEST_MODE) {
                    velox.api.layer1.common.Log.warn(
                            logPrefix("STATUS") + " Forcing SMOKE_TEST_MODE=false on startup.");
                    SMOKE_TEST_MODE = false;
                }
                if (ENABLED != null && !ENABLED) {
                    velox.api.layer1.common.Log.warn(
                            logPrefix("STATUS") + " Forcing ENABLED=true on startup.");
                    ENABLED = true;
                }
            }
            registerAddonPresence(alias, isAnalyzerContext());
            if (isAnalyzerContext()) {
                velox.api.layer1.common.Log.warn(
                        logPrefix("STATUS")
                                + " WARNING: ANALYZER mode detected; trading gateway disabled (NO ORDERS).");
                this.orderGateway = new NoopOrderGateway();
            } else {
                this.orderGateway = createGateway(api, alias, this.tickSize);
            }
            // CRITICAL: Cancel any orphan orders from a previous session (e.g., replay restart)
            // This prevents stale simulated orders from appearing on the chart after reload.
            if (this.orderGateway != null) {
                try {
                    this.orderGateway.cancelAll();
                    velox.api.layer1.common.Log.info(logPrefix("STARTUP") + " Cancelled orphan orders from previous session");
                } catch (Exception e) {
                    velox.api.layer1.common.Log.warn(logPrefix("STARTUP") + " Failed to cancel orphan orders: " + e.getMessage());
                }
            }
            if (FORCE_REPLAY_MODE != null && FORCE_REPLAY_MODE) {
                enableReplayMode("forced", false);
            }
            if (APPLY_AND_RELOAD != null && APPLY_AND_RELOAD) {
                applyReloadLatched = true;
                velox.api.layer1.common.Log.warn(
                        logPrefix("RELOAD")
                                + " Apply & Reload is ON from saved workspace; uncheck it to avoid auto reload.");
            }
            if (RESET_TO_SPEC_DEFAULTS != null && RESET_TO_SPEC_DEFAULTS) {
                resetDefaultsLatched = true;
                velox.api.layer1.common.Log.warn(
                        logPrefix("CONFIG")
                                + " Reset to Spec Defaults is ON from saved workspace; uncheck it to avoid auto reset.");
            }
            logEnabledStatus("initialize");
            notifyDisabledOnLoadIfNeeded("initialize");
            this.isReplayMode = this.isReplayMode || detectReplayMode(initialState, info, api);
            beginControlPlaneInitialization(this.isReplayMode, this.isReplayMode
                    ? "startup-mode-detected:" + replayDetectSource
                    : "startup-mode-unresolved");
            String tradingSupported = resolveTradingSupported(api);
            this.tradingSupportedFlag = "true".equalsIgnoreCase(tradingSupported);
            if (!staleSettingsAutoResetDone && hasStaleReplaySettings(this.isReplayMode, SETTINGS_SCHEMA)) {
                staleSettingsAutoResetDone = true;
                velox.api.layer1.common.Log.warn(String.format(
                        "[ASD] Stale settings detected (schema %s < %d). Auto-resetting to spec defaults before startup build (replay only).",
                        SETTINGS_SCHEMA, CURRENT_SETTINGS_SCHEMA));
                resetToSpecDefaults();
            }
            // NOTE: enableReplayMode() is called AFTER stateMachine creation to ensure timebase is set

            EngineConfig params = buildParams();
            this.captureEnabled = params.captureEnabled;
            this.replayRecoveryRebuildBudget = params.replayRecoveryRebuildBudget;
            this.replayHardFaultRebuildBudget = params.replayHardFaultRebuildBudget;
            this.clock = () -> engine != null ? engine.now() : System.nanoTime();

            boolean effectiveBypassSelectionMl = params.forceReplayMode
                    && params.replayValidationMode == EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION;
            velox.api.layer1.common.Log.info(String.format(
                    "[ASD][EFFECTIVE] replayDetected=%s forceReplay=%s replayMode=%s enableMlReplay=%s bypassSelectionMl=%s "
                            + "allowReplayTimestampRewind=%s modelWarmupSamples=%d gammaDir=%.2f gammaFill=%.2f",
                    isReplayMode, params.forceReplayMode,
                    (params.replayValidationMode == EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION ? "SIGNAL" : "FULL"),
                    params.enableMlInReplay, effectiveBypassSelectionMl, params.allowReplayTimestampRewind,
                    params.modelWarmupSamples, params.gammaDir, params.gammaFill));

            // --- v12.2.2 INIT: Gateway → StrategyContext → Engine (owns AgronaRingBus + consumer thread) ---
            this.stateMachine = new StrategyContext(alias, this.tickSize, orderGateway, clock, params,
                    this::requestReload);

            // Wire FSM trace logging to Bookmap log
            this.stateMachine.setFsmTraceLog(msg -> velox.api.layer1.common.Log.warn(msg));
            this.stateMachine.setPaperDiagnosticsLogSink(msg ->
                    velox.api.layer1.common.Log.info(logPrefix("PAPER") + " " + msg));

            // Apply replay mode settings AFTER stateMachine exists
            if (isReplayMode) {
                enableReplayMode(replayDetectSource, false);
            }

            boolean selectionEnabled = SELECTION_ENABLED == null || SELECTION_ENABLED;
            this.stateMachine.setSelectionEnabled(selectionEnabled);
            this.stateMachine.setAbsorptionGateEnabled(ABS_GATE_ENABLED == null || ABS_GATE_ENABLED);
            this.activeRequestedValues = captureRequestedValues();
            this.pendingStartupOnlyFields = new java.util.LinkedHashSet<>();
            this.stagedLatchedValues = new java.util.LinkedHashMap<>();
            updateSmokeTestMode("initialize");
            updateDebugForceEntry("initialize");

            this.engine = Engine.start(stateMachine, params);
            this.eventBus = engine.bus();
            ingress.bind(eventBus, tickSize);
            // Apply effective enabled (replay + AUTO_ENABLE_IN_REPLAY can override Bookmap's disabled)
            boolean enabledEffective = isEffectivelyEnabled();
            stateMachine.setEnabled(enabledEffective);
            // Fix E: one authoritative line at init so logs show why engine is enabled/disabled
            velox.api.layer1.common.Log.info(String.format(
                    "%s enabledEffective=%s enabledSetting=%s replayMode=%s autoEnableInReplay=%s",
                    logPrefix("INIT"),
                    enabledEffective,
                    ENABLED != null ? ENABLED : "null",
                    isReplayMode,
                    AUTO_ENABLE_IN_REPLAY != null ? AUTO_ENABLE_IN_REPLAY : "null"));
            logTradeGateSummary("initialize", clock != null ? clock.getAsLong() : System.nanoTime(), true);

            // v12.2.2: Emit CONTROL_RESYNC(STARTUP) marker (Engine also writes to capture in its ctor)
            if (this.eventBus != null) {
                boolean ok = this.eventBus.controlResync(Layouts.CONTROL_REASON_STARTUP);
                if (!ok && captureEnabled) {
                    velox.api.layer1.common.Log.error(
                            logPrefixBase() + " ERROR: Failed to publish CONTROL_RESYNC STARTUP (capture enabled).",
                            (Throwable) null);
                }
                if (ok) {
                    startupMarkerPublished = true;
                }
                if (captureEnabled) {
                    this.eventBus.flush(250L);
                }
            }
            logCaptureConfig(params);
            logStrategyConfig(params);
            finalizeControlPlaneSnapshot("startup", params, controlPlaneModeResolved,
                    controlPlaneModeResolved ? "startup-mode-resolved" : "mode-unresolved");
            refreshOperatorInfo();
            if (proofCaptureEnabled) {
                velox.api.layer1.common.Log.info(
                        logPrefixBase() + " Proof capture enabled (forcing capture on startup).");
            }

            // v12.2.2: Bind Bookmap callbacks to this orchestrator (delegate to ingress / stateMachine)
            if (api != null) {
                try {
                    api.addMarketByOrderDepthDataListeners(this);
                } catch (Exception e) {
                    velox.api.layer1.common.Log
                            .warn(logPrefixBase() + " Failed to add market depth listener: " + e.getMessage());
                }
                try {
                    api.addTradeDataListeners(this);
                } catch (Exception e) {
                    velox.api.layer1.common.Log
                            .warn(logPrefixBase() + " Failed to add trade listener: " + e.getMessage());
                }
                try {
                    api.addIntervalListeners(this);
                } catch (Exception e) {
                    velox.api.layer1.common.Log.warn(
                            logPrefixBase() + " Failed to add interval listener: " + e.getMessage());
                }
                try {
                    api.addOrdersListeners(this);
                } catch (Exception e) {
                    velox.api.layer1.common.Log.warn(
                            logPrefixBase() + " Failed to add orders listener: " + e.getMessage());
                }
                try {
                    api.addTimeListeners(this);
                } catch (Exception e) {
                    velox.api.layer1.common.Log.warn(
                            logPrefixBase() + " Failed to add time listener: " + e.getMessage());
                }
                try {
                    api.addSnapshotEndListeners(this);
                } catch (Exception e) {
                    velox.api.layer1.common.Log
                            .warn(logPrefixBase() + " Failed to add snapshot-end listener: " + e.getMessage());
                }
                try {
                    api.addStatusListeners(this);
                } catch (Exception e) {
                    velox.api.layer1.common.Log
                            .warn(logPrefixBase() + " Failed to add simplified status listener: " + e.getMessage());
                }
            }
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void stop() {
        try {
            // Pre-shutdown: save state and cancel working orders before releasing lock
            if (stateMachine != null) {
                try {
                    stateMachine.saveVotState();
                } catch (Exception e) {
                    velox.api.layer1.common.Log.warn(logPrefixBase() + " Error saving VOT state: " + e.getMessage());
                }
                try {
                    stateMachine.stop();
                } catch (Exception e) {
                    velox.api.layer1.common.Log.warn(logPrefixBase() + " Error in stateMachine.stop(): " + e.getMessage());
                }
            }
            if (alias != null) {
                GlobalTradingLock.forceRelease(alias);
            }

            // --- v12.2.2 SHUTDOWN (strict order) ---
            // (1) HALT INGRESS: no new callbacks pushed to ring
            ingress.halt();

            EventBus bus = eventBus;
            Engine localEngine = engine;
            long shutdownTimeoutMs = captureEnabled ? 5_000L : 500L;

            // (2) DRAIN RING & EMIT MARKER: push CONTROL_RESYNC(SHUTDOWN), flush
            if (bus != null) {
                try {
                    boolean ok = bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
                    if (!ok && captureEnabled) {
                        bus.flush(250L);
                        ok = bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
                    }
                    if (!ok && captureEnabled) {
                        velox.api.layer1.common.Log.error(
                                logPrefixBase()
                                        + " ERROR: Failed to publish CONTROL_RESYNC SHUTDOWN (capture enabled).",
                                (Throwable) null);
                    }
                    if (ok) {
                        shutdownMarkerPublished = true;
                    }
                    bus.flush(250L);
                } catch (Exception ignored) {
                }
            }

            // (3) STOP CONSUMER: signal and join engine thread (drains remaining events)
            if (localEngine != null) {
                try {
                    localEngine.closeGracefully(shutdownTimeoutMs);
                } catch (Exception ignored) {
                }
                harvestIntegrityTruth(localEngine);
            }

            // (4) FLUSH CAPTURE: done inside Engine.closeGracefully() via closeCaptureOnce()
            if (bus != null) {
                try {
                    bus.flush(shutdownTimeoutMs);
                } catch (Exception ignored) {
                }
                try {
                    bus.close();
                } catch (Exception ignored) {
                }
            }
            long processed = localEngine != null ? localEngine.processedEvents() : 0L;
            long dropped = localEngine != null ? localEngine.captureDroppedRecords() : 0L;
            String integrity = localEngine != null ? String.valueOf(localEngine.integrityState()) : "UNKNOWN";
            velox.api.layer1.common.Log.info(String.format(
                    "%s Stop complete: processedEvents=%d captureDropped=%d integrity=%s",
                    logPrefixBase(), processed, dropped, integrity));
            if (localEngine != null) {
                logIntegrityTruthSummary(localEngine, stateMachine);
                com.asd.v12_2.core.telemetry.CaptureStats stats = localEngine.captureStats();
                velox.api.layer1.common.Log.info(String.format(
                        "%s Capture shutdown: intervals=%d captureDropped=%d captureBytes=%d "
                                + "startupMarker=%s shutdownMarker=%s",
                        logPrefixBase(),
                        localEngine.intervalCount(),
                        localEngine.captureDroppedRecords(),
                        stats.bytesWritten,
                        startupMarkerPublished,
                        shutdownMarkerPublished));
            }
            if (localEngine != null) {
                com.asd.v12_2.core.telemetry.Metrics metrics = localEngine.snapshotMetrics();
                velox.api.layer1.common.Log.info(String.format(
                        "%s Engine metrics: suspect=%d dirty=%d resync=%d halt=%d overflow=%d controlResync=%d "
                                + "driftMaxNs=%d p50us=%d p99us=%d p999us=%d intervalCount=%d bookSize=%d "
                                + "ringSizeBytes=%d",
                        logPrefixBase(),
                        metrics.suspectCount,
                        metrics.dirtyCount,
                        metrics.resyncCount,
                        metrics.haltCount,
                        metrics.overflowCount,
                        metrics.controlResyncCount,
                        metrics.maxTimestampDriftNs,
                        metrics.consumerP50Micros,
                        metrics.consumerP99Micros,
                        metrics.consumerP999Micros,
                        localEngine.intervalCount(),
                        localEngine.bookSize(),
                        localEngine.ringSizeBytes()));
                com.asd.v12_2.core.telemetry.CaptureStats captureStats = localEngine.captureStats();
                velox.api.layer1.common.Log.info(logPrefixBase() + " captureStats=" + captureStats);
                if (captureEnabled || proofCaptureEnabled) {
                    long intervals = captureStats.intervalCount;
                    boolean missingShutdown = !shutdownMarkerPublished;
                    boolean missingStartup = !startupMarkerPublished;
                    boolean shortRun = intervals < PROOF_CAPTURE_MIN_INTERVALS;
                    if (missingStartup || missingShutdown || shortRun) {
                        velox.api.layer1.common.Log.warn(String.format(
                                "%s WARNING: proof capture incomplete: intervals=%d (min=%d) "
                                        + "startupMarker=%s shutdownMarker=%s",
                                logPrefixBase(),
                                intervals,
                                PROOF_CAPTURE_MIN_INTERVALS,
                                startupMarkerPublished,
                                shutdownMarkerPublished));
                    }
                    if (intervals == 0L) {
                        velox.api.layer1.common.Log.error(
                                logPrefixBase()
                                        + " SHORT RUN / SHORT-CIRCUIT: capture contains no interval records.");
                    }
                }
            }
            velox.api.layer1.common.Log.info(String.format(
                    "%s Ingress callbacks: send=%d replace=%d cancel=%d depth=%d trade=%d interval=%d "
                            + "timestamp=%d droppedEvents=%d",
                    logPrefixBase(),
                    ingress.sendCallbackCount(),
                    ingress.replaceCallbackCount(),
                    ingress.cancelCallbackCount(),
                    ingress.depthCallbackCount(),
                    ingress.tradeCallbackCount(),
                    ingress.intervalCallbackCount(),
                    ingress.timestampCallbackCount(),
                    ingress.droppedEvents()));
            engine = null;
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void send(String orderId, boolean isBid, int price, int size) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            ingress.send(orderId, isBid, price, size);
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void replace(String orderId, int price, int size) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            ingress.replace(orderId, price, size);
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void cancel(String orderId) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            ingress.cancel(orderId);
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    public void onDepth(boolean isBid, int price, int size) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            ingress.onDepth(isBid, price, size);
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void onTrade(double price, int size, TradeInfo tradeInfo) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            ingress.onTrade(price, size, tradeInfo);
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void onOrderUpdated(OrderInfoUpdate orderInfoUpdate) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            captureTestOrderId(orderInfoUpdate);
            if (engine != null) {
                engine.enqueueOrderUpdate(convert(orderInfoUpdate), clock != null ? clock.getAsLong() : 0L);
            } else if (stateMachine != null) {
                stateMachine.onOrderUpdate(convert(orderInfoUpdate), clock.getAsLong());
            }
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void onOrderExecuted(ExecutionInfo executionInfo) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            if (executionInfo != null && executionInfo.size > 0) {
                fillsSeen += executionInfo.size;
            }
            if (engine != null) {
                engine.enqueueOrderExec(convert(executionInfo), clock != null ? clock.getAsLong() : 0L);
            } else if (stateMachine != null) {
                stateMachine.onExecution(convert(executionInfo), clock.getAsLong());
            }
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void onPositionUpdate(StatusInfo statusInfo) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            int pos = statusInfo != null ? statusInfo.position : 0;
            double pnl = statusInfo != null ? statusInfo.realizedPnl : 0.0;
            velox.api.layer1.common.Log.info("[ASD] onPositionUpdate: position=" + pos + " realizedPnl=" + pnl);
            forwardStatus(statusInfo, "simplified");
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    private void forwardStatus(StatusInfo st, String src) {
        if (ingress.isHalted()) {
            return;
        }
        int pos = st != null ? st.position : 0;
        velox.api.layer1.common.Log.info("[ASD] forwardStatus: position=" + pos + " src=" + src + " engine=" + (engine != null) + " stateMachine=" + (stateMachine != null));
        if (engine != null) {
            engine.enqueueStatusUpdate(convert(st), clock != null ? clock.getAsLong() : 0L);
        } else if (stateMachine != null) {
            stateMachine.onStatus(convert(st), clock.getAsLong());
        }
    }

    @Override
    public void onInterval() {
        try {
            if (ingress.isHalted()) {
                return;
            }
            boolean threadReplay = shouldLatchReplayFromThread();
            boolean replayTransitioned = false;
            if (threadReplay && !isReplayMode) {
                replayTransitioned = resolveReplayModeTransition("thread-heuristic", true);
            } else if (!controlPlaneModeResolved) {
                maybeFinalizeModeResolution("interval-mode-resolved:live");
            }
            if (!staleSettingsAutoResetDone && hasStaleReplaySettings(this.isReplayMode, SETTINGS_SCHEMA)) {
                staleSettingsAutoResetDone = true;
                velox.api.layer1.common.Log.warn(String.format(
                        "%s stale replay settings absorbed during %s finalization (schema=%s current=%d)",
                        logPrefix("CONTROL"),
                        controlPlaneConfigFinal ? "final" : "provisional",
                        SETTINGS_SCHEMA,
                        CURRENT_SETTINGS_SCHEMA));
                resetToSpecDefaults();
                activeRequestedValues = captureRequestedValues();
                updatePendingStartupOnlyFields(activeRequestedValues);
                if (!replayTransitioned) {
                    finalizeControlPlaneSnapshot("startup", null, controlPlaneModeResolved,
                            "stale-settings-absorbed");
                }
            }
            if (replayTransitioned) {
                finalizeControlPlaneSnapshot("startup", null, true,
                        "replay-mode-resolved:" + replayDetectSource);
            }
            if (stateMachine != null && eventBus != null) {
                ingress.onInterval();
            }
            logEnabledStatus("interval");
            if (isReplayMode && stateMachine != null) {
                stateMachine.setEnabled(isEffectivelyEnabled());
            }
            notifyDisabledOnLoadIfNeeded("interval");
            updateSmokeTestMode("interval");
            updateDebugForceEntry("interval");
            syncControlPlaneSettings("interval");
            if (RESET_TO_SPEC_DEFAULTS == null || !RESET_TO_SPEC_DEFAULTS) {
                resetDefaultsLatched = false;
            } else if (!resetDefaultsLatched) {
                resetDefaultsLatched = true;
                resetToSpecDefaults();
                RESET_TO_SPEC_DEFAULTS = false;
                activeRequestedValues = captureRequestedValues();
                updatePendingStartupOnlyFields(activeRequestedValues);
                velox.api.layer1.common.Log.warn(logPrefix("CONFIG")
                        + " Reset to spec defaults applied to hidden/debug controls only.");
                finalizeControlPlaneSnapshot("runtime", null, controlPlaneModeResolved,
                        "reset-to-spec-defaults");
            }
            pollApplyAndReloadButton();
            long nowNs = clock != null ? clock.getAsLong() : System.nanoTime();
            Engine localEngine = engine;
            if (replayResyncActive) {
                ReplaySnapshotRebuildCoordinator.Phase rebuildPhase = localEngine != null
                        ? localEngine.replayRebuildPhase()
                        : ReplaySnapshotRebuildCoordinator.Phase.IDLE;
                if (rebuildPhase == ReplaySnapshotRebuildCoordinator.Phase.COMPLETE) {
                    replayResyncActive = false;
                    maybeRestoreEnabledAfterReload("replay-rebuild-complete");
                    resyncStartEmitted = false;
                } else if (--replayResyncIntervalsRemaining <= 0) {
                    replayResyncActive = false;
                    EventBus bus = this.eventBus;
                    if (bus != null) {
                        bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_END);
                    }
                    velox.api.layer1.common.Log.info(
                            logPrefix("RELOAD") + " replay failsafe SNAPSHOT_END emitted (no snapshot callback; engine may have recovered via rebuild).");
                    maybeRestoreEnabledAfterReload("replay-failsafe");
                    resyncStartEmitted = false;
                }
            }
            if (resyncStartEmitted && !replayResyncActive) {
                long elapsedNs = nowNs - resyncStartNs;
                if (elapsedNs > RESYNC_FAILSAFE_NS) {
                    EventBus bus = this.eventBus;
                    if (bus != null) {
                        bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_END);
                    }
                    velox.api.layer1.common.Log.warn(
                            logPrefix("RELOAD") + " fail-safe SNAPSHOT_END emitted after timeout.");
                    maybeRestoreEnabledAfterReload("failsafe-timeout");
                    resyncStartEmitted = false;
                }
            }
            if (reloadRequested.get()) {
                // CRITICAL: Suppress reloads when brackets are active in replay mode!
                // Reloading destroys the old addon instance which cancels active brackets,
                // leaving the simulated position unprotected.
                boolean effectiveReplay = isReplayMode || threadReplay;
                StrategyContext ctx = stateMachine;
                if (effectiveReplay && ctx != null && ctx.hasBracketsActive()) {
                    velox.api.layer1.common.Log.warn(
                            logPrefix("RELOAD") + " SUPPRESSED: brackets active in replay mode - protecting position");
                    reloadRequested.set(false);
                    return;
                }
                long localTs = reloadRequestedLocalTs != 0L ? reloadRequestedLocalTs : nowNs;
                if (reloadCompletionPending || replayResyncActive || resyncStartEmitted) {
                    velox.api.layer1.common.Log.info(String.format(
                            "%s alias=%s requestMode=%s reasonClass=%s reason=%s burstKey=%s rebuildEpoch=%d inFlight=%s suppressionDecision=already_in_progress",
                            logPrefix("RELOAD_SKIPPED_ALREADY_IN_PROGRESS"),
                            alias != null ? alias : "unknown",
                            reloadRequestMode,
                            pendingReloadReasonClass,
                            pendingReloadReason,
                            pendingAutoRebuildBurstKey != null && !pendingAutoRebuildBurstKey.isEmpty() ? pendingAutoRebuildBurstKey : "manual",
                            Math.max(rebuildEpoch, pendingAutoRebuildEpoch),
                            true));
                    reloadRequested.set(false);
                    reloadRequestMode = ReloadRequestMode.AUTO_REBUILD;
                    return;
                }
                Api targetApi = api;
                ReloadExecutionPlan reloadPlan = determineReloadExecutionPlan(
                        reloadRequestMode,
                        pendingStartupOnlyFields.size(),
                        targetApi != null);
                activeReloadPlan = reloadPlan;
                if (reloadPlan == ReloadExecutionPlan.NO_OP) {
                    velox.api.layer1.common.Log.info(
                            logPrefix("APPLY_DEFERRED") + " no-op: no startup-only config deltas are pending.");
                    reloadRequested.set(false);
                    reloadRequestMode = ReloadRequestMode.AUTO_REBUILD;
                    refreshOperatorInfo();
                    return;
                }
                if (reloadPlan == ReloadExecutionPlan.DETERMINISTIC_REBUILD) {
                    markControlPlaneReloadPending("deterministic-rebuild:" + pendingReloadSource
                            + ":" + pendingReloadReasonClass + ":" + pendingReloadReason);
                    if (reloadRequestMode == ReloadRequestMode.APPLY_AND_RELOAD && pendingStartupOnlyFields.size() > 0) {
                        velox.api.layer1.common.Log.warn(
                                logPrefix("APPLY_DEFERRED")
                                        + " api.reload unavailable; startup-only changes remain pending until a real reload occurs.");
                    }
                    velox.api.layer1.common.Log.warn(
                            logPrefix("RELOAD") + " deterministic rebuild selected; requested="
                                    + reloadRequestMode + " pendingReload=" + pendingStartupOnlyFields.size());
                    EventBus bus = this.eventBus;
                    if (bus != null) {
                        bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_START);
                    }
                    replayResyncActive = true;
                    replayResyncIntervalsRemaining = REPLAY_RESYNC_FAILSAFE_INTERVALS;
                    replayResyncStartLocalTs = localTs;
                    reloadRequested.set(false);
                    reloadRequestMode = ReloadRequestMode.AUTO_REBUILD;
                    return;
                }
                markControlPlaneReloadPending("api-reload:" + pendingReloadSource
                        + ":" + pendingReloadReasonClass + ":" + pendingReloadReason);
                EventBus bus = this.eventBus;
                if (bus != null) {
                    bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_START);
                }
                resyncStartEmitted = true;
                resyncStartNs = localTs;
                boolean reloadAttempted = false;
                boolean reloadSucceeded = false;
                try {
                    String instrument = alias != null ? alias : "unknown";
                    velox.api.layer1.common.Log.info(String.format(
                            "%s calling api.reload alias=%s localTs=%d replayMode=%s pendingReload=%d",
                            logPrefix("RELOAD"),
                            instrument,
                            localTs,
                            effectiveReplay,
                            pendingStartupOnlyFields.size()));
                    reloadAttempted = true;
                    targetApi.reload();
                    reloadSucceeded = true;
                } catch (Exception e) {
                    velox.api.layer1.common.Log.warn(
                            logPrefix("RELOAD") + " api.reload failed; using deterministic replay rebuild (SNAPSHOT_START).", e);
                }
                if (!reloadSucceeded) {
                    if (bus != null) {
                        bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_START);
                    }
                    replayResyncActive = true;
                    replayResyncIntervalsRemaining = REPLAY_RESYNC_FAILSAFE_INTERVALS;
                    replayResyncStartLocalTs = localTs;
                    velox.api.layer1.common.Log.info(String.format(
                            "%s replay rebuild active (attemptedReload=%s effectiveReplay=%s)",
                            logPrefix("RELOAD"),
                            reloadAttempted,
                            effectiveReplay));
                }
                reloadRequested.set(false);
                reloadRequestMode = ReloadRequestMode.AUTO_REBUILD;
            }
            if (localEngine != null) {
                logIntegrityTransitionIfNeeded(localEngine);
                logReplayRebuildIfNeeded(localEngine);
                observeStableTradableWindow(localEngine);
                logAliveIfNeeded(localEngine);
                logDiagnosticsIfNeeded(localEngine);
                checkConsumerStall(localEngine);
                maybeHandleStartupTestOrder(localEngine, nowNs);
            }
            logTradeGateSummary("interval", nowNs, false);
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public long getInterval() {
        return Intervals.INTERVAL_100_MILLISECONDS;
    }

    @Override
    public void onTimestamp(long l) {
        try {
            if (ingress.isHalted()) {
                return;
            }
            ingress.onTimestamp(l);
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    @Override
    public void onSnapshotEnd() {
        try {
            if (ingress.isHalted()) {
                return;
            }
            String instrument = alias != null ? alias : "unknown";
            velox.api.layer1.common.Log.info(
                    logPrefix("RELOAD") + " snapshotEnd received alias=" + instrument);
            EventBus bus = this.eventBus;
            if (bus != null) {
                bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_END);
            }
            maybeRestoreEnabledAfterReload("snapshot-end");
        } catch (Throwable t) {
            handleCallbackFailure(t);
        }
    }

    private void pollApplyAndReloadButton() {
        if (APPLY_AND_RELOAD == null || !APPLY_AND_RELOAD) {
            applyReloadLatched = false;
            return;
        }
        if (applyReloadLatched) {
            return;
        }
        applyReloadLatched = true;
        velox.api.layer1.common.Log.info(
                logPrefix("APPLY_REQUESTED") + " Apply & Reload edge-triggered; uncheck to trigger again.");
        APPLY_AND_RELOAD = false;
        if (pendingStartupOnlyFields.isEmpty()) {
            velox.api.layer1.common.Log.info(
                    logPrefix("APPLY_DEFERRED") + " Apply & Reload ignored: no startup-only parameter changes are pending.");
            refreshOperatorInfo();
            return;
        }
        boolean enabled = ENABLED == null || ENABLED;
        applyReloadPending = true;
        applyReloadPrevEnabled = enabled;
        boolean autoReenable = AUTO_REENABLE_AFTER_RELOAD != null && AUTO_REENABLE_AFTER_RELOAD;
        if (enabled) {
            ENABLED = false;
            if (autoReenable) {
                INFO = "Apply & Reload pressed: engine disabled temporarily; startup-only settings will reload. "
                        + defaultInfo();
                velox.api.layer1.common.Log.warn(
                        logPrefix("RELOAD") + " Apply & Reload: disabling engine; reload will apply "
                                + pendingStartupOnlyFields.size() + " startup-only params. "
                                + "Auto re-enable after reload.");
            } else {
                INFO = "Apply & Reload pressed: engine disabled. Re-enable 'Enable engine' to restart after "
                        + pendingStartupOnlyFields.size() + " startup-only params reload. "
                        + defaultInfo();
                velox.api.layer1.common.Log.warn(
                        logPrefix("RELOAD") + " Apply & Reload: disabling engine; reload will apply "
                                + pendingStartupOnlyFields.size() + " startup-only params. "
                                + "Re-enable manually after reload.");
            }
        } else {
            INFO = "Apply & Reload pressed: reload will apply " + pendingStartupOnlyFields.size()
                    + " startup-only params. "
                    + "Re-enable 'Enable engine' when ready. " + defaultInfo();
            velox.api.layer1.common.Log.info(
                    logPrefix("RELOAD") + " Apply & Reload: engine already disabled; reloading "
                            + pendingStartupOnlyFields.size() + " startup-only params.");
        }
        requestReload(ReloadRequestMode.APPLY_AND_RELOAD);
    }

    private void maybeRestoreEnabledAfterReload(String source) {
        reloadRequested.set(false);
        if (reloadCompletionPending) {
            boolean startupOnlyApplied = activeReloadPlan == ReloadExecutionPlan.API_RELOAD
                    || pendingStartupOnlyFields.isEmpty();
            markControlPlaneReloadApplied(source, startupOnlyApplied);
            finalizeControlPlaneSnapshot("reload", null, true, source);
        }
        if (!applyReloadPending) {
            return;
        }
        applyReloadPending = false;
        if (AUTO_REENABLE_AFTER_RELOAD == null || !AUTO_REENABLE_AFTER_RELOAD) {
            return;
        }
        if (!applyReloadPrevEnabled) {
            return;
        }
        boolean enabled = ENABLED == null || ENABLED;
        if (enabled) {
            return;
        }
        ENABLED = true;
        INFO = "Reload complete: engine re-enabled. " + defaultInfo();
        velox.api.layer1.common.Log.info(String.format(
                "%s Apply & Reload: restoring enabled=true after reload (source=%s).",
                logPrefix("RELOAD"),
                source));
        logEnabledStatus("reload-complete");
    }

    private void beginControlPlaneInitialization(boolean modeResolved, String reason) {
        controlPlaneModeResolved = modeResolved;
        controlPlaneConfigFinal = false;
        controlPlanePhase = modeResolved ? ControlPlanePhase.MODE_RESOLVED : ControlPlanePhase.MODE_UNRESOLVED;
        velox.api.layer1.common.Log.info(formatControlPlaneTransition(
                logPrefix("CONTROL"),
                controlPlanePhase,
                reason,
                pendingStartupOnlyFields.size(),
                stagedLatchedValues.size()));
    }

    private void markControlPlaneReloadPending(String reason) {
        controlPlanePhase = ControlPlanePhase.RELOAD_PENDING;
        reloadCompletionPending = true;
        activeReloadRequestMode = reloadRequestMode;
        String instrument = alias != null ? alias : "unknown";
        String burstKey = "manual";
        long epoch = rebuildEpoch;
        boolean inFlight = true;
        synchronized (autoRebuildGovernorLock) {
            if (reloadRequestMode == ReloadRequestMode.AUTO_REBUILD && !pendingAutoRebuildBurstFamily.isEmpty()) {
                activeAutoRebuildBurstFamily = pendingAutoRebuildBurstFamily;
                activeAutoRebuildBurstKey = pendingAutoRebuildBurstKey;
                activeAutoRebuildEpoch = pendingAutoRebuildEpoch;
                activeAutoRebuildReason = pendingAutoRebuildReason;
                rebuildEpoch = Math.max(rebuildEpoch, pendingAutoRebuildEpoch);
                autoRebuildEffectiveCount++;
                if (isHardFaultAutoRebuildReason(activeAutoRebuildReason)) {
                    autoRebuildHardFaultEffectiveCount++;
                }
                replayRecoveryBudgetExhausted = autoRebuildEffectiveCount >= replayRecoveryRebuildBudget;
                replayHardFaultBudgetExhausted =
                        autoRebuildHardFaultEffectiveCount >= replayHardFaultRebuildBudget;
                epoch = activeAutoRebuildEpoch;
                burstKey = activeAutoRebuildBurstKey;
                pendingAutoRebuildBurstFamily = "";
                pendingAutoRebuildBurstKey = "";
                pendingAutoRebuildEpoch = 0L;
                pendingAutoRebuildReason = com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
            }
        }
        velox.api.layer1.common.Log.info(String.format(
                "%s alias=%s requestMode=%s reasonClass=%s reason=%s burstKey=%s rebuildEpoch=%d inFlight=%s suppressionDecision=started phase=%s reloadReason=%s pendingReload=%d staged=%d",
                logPrefix("RELOAD_STARTED"),
                instrument,
                activeReloadRequestMode,
                pendingReloadReasonClass,
                pendingReloadReason,
                burstKey,
                epoch,
                inFlight,
                controlPlanePhase,
                reason,
                pendingStartupOnlyFields.size(),
                stagedLatchedValues.size()));
    }

    private void markControlPlaneReloadApplied(String reason, boolean startupOnlyApplied) {
        long nowNs = clock != null ? clock.getAsLong() : System.nanoTime();
        String instrument = alias != null ? alias : "unknown";
        String burstKey = "manual";
        long epoch = rebuildEpoch;
        ReloadRequestMode completedRequestMode = activeReloadRequestMode;
        String completedReasonClass = pendingReloadReasonClass;
        String completedReason = pendingReloadReason;
        synchronized (autoRebuildGovernorLock) {
            if (!activeAutoRebuildBurstFamily.isEmpty()) {
                AutoRebuildGovernorState state = autoRebuildGovernorStates.computeIfAbsent(
                        activeAutoRebuildBurstFamily,
                        ignored -> new AutoRebuildGovernorState());
                state.lastCompletedNs = nowNs;
                state.lastCompletedReason = activeAutoRebuildReason;
                lastCompletedAutoRebuildBurstFamily = activeAutoRebuildBurstFamily;
                lastCompletedAutoRebuildReason = activeAutoRebuildReason;
                lastCompletedAutoRebuildNs = nowNs;
                burstKey = activeAutoRebuildBurstKey;
                epoch = activeAutoRebuildEpoch;
                activeAutoRebuildBurstFamily = "";
                activeAutoRebuildBurstKey = "";
                activeAutoRebuildEpoch = 0L;
                activeAutoRebuildReason = com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
            }
        }
        reloadCompletionPending = false;
        activeReloadPlan = ReloadExecutionPlan.NO_OP;
        pendingReloadSource = "idle";
        pendingReloadReasonClass = "NONE";
        pendingReloadReason = "NONE";
        activeReloadRequestMode = ReloadRequestMode.AUTO_REBUILD;
        if (startupOnlyApplied) {
            activeRequestedValues = captureRequestedValues();
            pendingStartupOnlyFields = new java.util.LinkedHashSet<>();
        }
        controlPlanePhase = ControlPlanePhase.RELOAD_APPLIED;
        velox.api.layer1.common.Log.info(String.format(
                "%s alias=%s requestMode=%s reasonClass=%s reason=%s burstKey=%s rebuildEpoch=%d inFlight=%s phase=%s reloadReason=%s startupOnlyApplied=%s pendingReload=%d staged=%d",
                logPrefix("RELOAD_COMPLETED"),
                instrument,
                completedRequestMode,
                completedReasonClass,
                completedReason,
                burstKey,
                epoch,
                false,
                controlPlanePhase,
                reason,
                startupOnlyApplied,
                pendingStartupOnlyFields.size(),
                stagedLatchedValues.size()));
    }

    private void finalizeControlPlaneSnapshot(String phase, EngineConfig config, boolean finalSnapshot, String reason) {
        EngineConfig effectiveConfig = config != null ? config : buildParams(false);
        RuntimeTruthSnapshot runtimeTruth = computeRuntimeTruth(effectiveConfig);
        ControlPlanePhase snapshotPhase = finalSnapshot ? ControlPlanePhase.CONFIG_FINAL : ControlPlanePhase.CONFIG_PROVISIONAL;
        controlPlanePhase = snapshotPhase;
        controlPlaneConfigFinal = finalSnapshot;
        if (finalSnapshot) {
            finalizedRuntimeTruth = runtimeTruth;
        }
        java.util.Map<String, String> requestedSummary = buildRequestedConfigSummary(effectiveConfig, runtimeTruth);
        java.util.Map<String, String> effectiveSummary = buildEffectiveConfigSummary(effectiveConfig, runtimeTruth);
        boolean differs = !requestedSummary.equals(effectiveSummary)
                || !pendingStartupOnlyFields.isEmpty()
                || !stagedLatchedValues.isEmpty();
        String key = phase + "|" + snapshotPhase + "|" + effectiveSummary + "|" + pendingStartupOnlyFields.size()
                + "|" + stagedLatchedValues.size() + "|" + reason;
        if (java.util.Objects.equals(lastControlPlaneSnapshotKey, key)) {
            return;
        }
        lastControlPlaneSnapshotKey = key;
        velox.api.layer1.common.Log.warn(formatStartupStatus(
                logPrefix("STATUS"),
                alias != null ? alias : "unknown",
                ENABLED == null || ENABLED,
                SMOKE_TEST_MODE != null && SMOKE_TEST_MODE,
                SELECTION_ENABLED == null || SELECTION_ENABLED,
                ABS_GATE_ENABLED == null || ABS_GATE_ENABLED,
                runtimeTruth.replayDetected(),
                runtimeTruth.forceReplay(),
                runtimeTruth.execMode(),
                Boolean.toString(tradingSupportedFlag),
                addonManifestVersion,
                addonBuildTime,
                runtimeTruth.allowReplayTimestampRewind(),
                runtimeTruth.replayValidationMode(),
                snapshotPhase,
                activeStartupProfile,
                differs,
                stagedLatchedValues.size(),
                pendingStartupOnlyFields.size()));
        velox.api.layer1.common.Log.info(formatRequestedConfigSummary(
                logPrefix("CONFIG_REQUESTED"),
                phase,
                snapshotPhase,
                requestedSummary,
                pendingStartupOnlyFields.size(),
                stagedLatchedValues.size()));
        velox.api.layer1.common.Log.info(formatEffectiveConfigSummary(
                logPrefix(finalSnapshot ? "CONFIG_EFFECTIVE_FINAL" : "CONFIG_EFFECTIVE_PROVISIONAL"),
                phase,
                snapshotPhase,
                effectiveSummary,
                differs,
                lastOverrideReasons));
        if (finalSnapshot) {
            controlPlaneFinalizationCount++;
            velox.api.layer1.common.Log.info(formatControlPlaneTransition(
                    logPrefix("CONFIG_FINALIZED"),
                    snapshotPhase,
                    reason,
                    pendingStartupOnlyFields.size(),
                    stagedLatchedValues.size()));
        }
        refreshOperatorInfo();
    }

    private java.util.Map<String, String> buildRequestedConfigSummary(EngineConfig config, RuntimeTruthSnapshot runtimeTruth) {
        java.util.Map<String, String> requestedValues = captureRequestedValues();
        java.util.LinkedHashMap<String, String> requestedSummary = new java.util.LinkedHashMap<>();
        requestedSummary.put("enabled", requestedValues.get("ENABLED"));
        requestedSummary.put("smokeTestMode", requestedValues.get("SMOKE_TEST_MODE"));
        requestedSummary.put("selectionEnabled", requestedValues.get("SELECTION_ENABLED"));
        requestedSummary.put("absorptionGateEnabled", requestedValues.get("ABS_GATE_ENABLED"));
        requestedSummary.put("replayDetected", Boolean.toString(runtimeTruth.replayDetected()));
        requestedSummary.put("forceReplay", requestedValues.get("FORCE_REPLAY_MODE"));
        requestedSummary.put("replayValidationMode",
                Integer.valueOf(1).toString().equals(requestedValues.get("REPLAY_VALIDATION_MODE"))
                        ? EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION.name()
                        : EngineConfig.ReplayValidationMode.FULL_FIDELITY.name());
        requestedSummary.put("execMode", runtimeTruth.execMode());
        requestedSummary.put("activeProfile", activeStartupProfile.name());
        requestedSummary.put("allowReplayTimestampRewind", requestedValues.get("ALLOW_REPLAY_TIMESTAMP_REWIND"));
        requestedSummary.put("activeWindowTicks", requestedValues.get("ACTIVE_WINDOW_TICKS"));
        requestedSummary.put("distConfMin", requestedValues.get("DIST_CONF_MIN"));
        requestedSummary.put("gammaDir", requestedValues.get("GAMMA_DIR"));
        requestedSummary.put("gammaFill", requestedValues.get("GAMMA_FILL"));
        requestedSummary.put("modelWarmupSamples", requestedValues.get("MODEL_WARMUP_SAMPLES"));
        requestedSummary.put("maxPosition", requestedValues.get("MAX_INVENTORY"));
        requestedSummary.put("maxTradesPer5Min", requestedValues.get("MAX_TRADES_PER_5MIN"));
        requestedSummary.put("maxRejectsPerMin", requestedValues.get("MAX_REJECTS_PER_MIN"));
        requestedSummary.put("maxDailyLoss", requestedValues.get("MAX_DAILY_LOSS"));
        return requestedSummary;
    }

    private java.util.Map<String, String> buildEffectiveConfigSummary(EngineConfig config, RuntimeTruthSnapshot runtimeTruth) {
        java.util.LinkedHashMap<String, String> effectiveSummary = new java.util.LinkedHashMap<>(lastEffectiveValues);
        effectiveSummary.put("replayDetected", Boolean.toString(runtimeTruth.replayDetected()));
        effectiveSummary.put("forceReplay", Boolean.toString(runtimeTruth.forceReplay()));
        effectiveSummary.put("replayValidationMode", String.valueOf(runtimeTruth.replayValidationMode()));
        effectiveSummary.put("execMode", runtimeTruth.execMode());
        effectiveSummary.put("activeProfile", activeStartupProfile.name());
        effectiveSummary.put("allowReplayTimestampRewind", Boolean.toString(runtimeTruth.allowReplayTimestampRewind()));
        return effectiveSummary;
    }

    private boolean resolveRuntimeReplayDetected(EngineConfig config) {
        return currentRuntimeTruth(config).replayDetected();
    }

    private boolean resolveRuntimeAllowReplayTimestampRewind(EngineConfig config) {
        return currentRuntimeTruth(config).allowReplayTimestampRewind();
    }

    private String resolveRuntimeExecMode(EngineConfig config) {
        return currentRuntimeTruth(config).execMode();
    }

    private RuntimeTruthSnapshot currentRuntimeTruth(EngineConfig config) {
        if (controlPlaneConfigFinal && !reloadCompletionPending) {
            return finalizedRuntimeTruth;
        }
        return computeRuntimeTruth(config);
    }

    private RuntimeTruthSnapshot computeRuntimeTruth(EngineConfig config) {
        StrategyContext ctx = stateMachine;
        boolean forceReplay = (ctx != null && ctx.isForceReplayMode()) || (config != null && config.forceReplayMode);
        boolean replayDetected = forceReplay || isReplayMode || (config != null && config.isReplay);
        boolean allowReplayTimestampRewind = ctx != null
                ? ctx.isAllowReplayTimestampRewind()
                : config != null && config.allowReplayTimestampRewind;
        EngineConfig.ReplayValidationMode replayValidationMode = config != null && config.replayValidationMode != null
                ? config.replayValidationMode
                : (ctx != null && ctx.getReplayValidationMode() != null
                        ? ctx.getReplayValidationMode()
                        : EngineConfig.ReplayValidationMode.FULL_FIDELITY);
        String execMode;
        if (forceReplay || replayDetected || (config != null && !config.realTrading)) {
            execMode = "PAPER";
        } else if (ctx != null && ctx.getExecutionAdapter() != null && ctx.getExecutionAdapter().getExecMode() != null) {
            execMode = ctx.getExecutionAdapter().getExecMode().name();
        } else {
            execMode = "LIVE";
        }
        return new RuntimeTruthSnapshot(
                replayDetected,
                forceReplay,
                replayValidationMode,
                execMode,
                allowReplayTimestampRewind);
    }

    private void maybeFinalizeModeResolution(String source) {
        if (controlPlaneModeResolved) {
            return;
        }
        controlPlaneModeResolved = true;
        velox.api.layer1.common.Log.info(formatControlPlaneTransition(
                logPrefix("CONTROL"),
                ControlPlanePhase.MODE_RESOLVED,
                source,
                pendingStartupOnlyFields.size(),
                stagedLatchedValues.size()));
        finalizeControlPlaneSnapshot("startup", null, true, source);
    }

    private boolean resolveReplayModeTransition(String source, boolean heuristic) {
        if (isReplayMode) {
            return false;
        }
        enableReplayMode(source, heuristic);
        controlPlaneModeResolved = true;
        return true;
    }

    private StartupProfile resolveStartupProfile(boolean engineEnabled) {
        if (PIPELINE_PROOF && engineEnabled) {
            return StartupProfile.DEBUG_PROFILE;
        }
        if (RTH_PROFILE_ENABLED && engineEnabled) {
            return StartupProfile.RTH_PROFILE;
        }
        return StartupProfile.BASELINE_PROFILE;
    }

    private static int applyProfileIntOverride(
            String fieldName,
            int currentValue,
            Object requestedValue,
            StartupProfile profile,
            java.util.List<String> overrideReasons) {
        Integer override = switch (profile) {
            case RTH_PROFILE -> RTH_PROFILE_INT_OVERRIDES.get(fieldName);
            case DEBUG_PROFILE -> DEBUG_PROFILE_INT_OVERRIDES.get(fieldName);
            case BASELINE_PROFILE -> null;
        };
        if (override == null) {
            return currentValue;
        }
        if (currentValue != override) {
            overrideReasons.add(fieldName + " requested=" + requestedValue + " effective=" + override
                    + " reason=profile:" + profile.name());
        }
        return override;
    }

    private static double applyProfileDoubleOverride(
            String fieldName,
            double currentValue,
            Object requestedValue,
            StartupProfile profile,
            java.util.List<String> overrideReasons) {
        Double override = switch (profile) {
            case RTH_PROFILE -> RTH_PROFILE_DOUBLE_OVERRIDES.get(fieldName);
            case DEBUG_PROFILE -> DEBUG_PROFILE_DOUBLE_OVERRIDES.get(fieldName);
            case BASELINE_PROFILE -> null;
        };
        if (override == null) {
            return currentValue;
        }
        if (Double.compare(currentValue, override) != 0) {
            overrideReasons.add(fieldName + " requested=" + requestedValue + " effective=" + formatDouble(override)
                    + " reason=profile:" + profile.name());
        }
        return override;
    }

    private static void addLegacyFieldIgnored(java.util.List<String> overrideReasons, String fieldName, Object value) {
        if (value == null) {
            return;
        }
        if (value instanceof Number number && Double.compare(number.doubleValue(), 0.0) == 0) {
            return;
        }
        if (value instanceof Boolean bool && !bool) {
            return;
        }
        if (value instanceof String text && text.isBlank()) {
            return;
        }
        overrideReasons.add(fieldName + " ignored reason=legacy-detached");
    }

    public void flush() {
        if (eventBus != null) {
            eventBus.flush(250L);
        }
    }

    public void setReplayMetadata(long exchTimestampNs, long seq) {
        ingress.setReplayMetadata(exchTimestampNs, seq);
        enableReplayMode("replay-metadata", false);
    }

    private static final boolean PIPELINE_PROOF = Boolean.getBoolean("asd.pipelineProof");

    private EngineConfig buildParams() {
        return buildParams(true);
    }

    private EngineConfig buildParams(boolean logLegacyWarnings) {
        java.util.List<String> overrideReasons = new java.util.ArrayList<>();
        boolean engineEnabled = ENABLED == null || ENABLED;
        StartupProfile profile = resolveStartupProfile(engineEnabled);
        activeStartupProfile = profile;
        double dirThreshold = applyProfileDoubleOverride(
                "GAMMA_DIR",
                GAMMA_DIR != null ? GAMMA_DIR : EngineConfig.DEFAULT_GAMMA_DIR,
                GAMMA_DIR,
                profile,
                overrideReasons);
        double fillThreshold = applyProfileDoubleOverride(
                "GAMMA_FILL",
                GAMMA_FILL != null ? GAMMA_FILL : EngineConfig.DEFAULT_GAMMA_FILL,
                GAMMA_FILL,
                profile,
                overrideReasons);
        addLegacyFieldIgnored(overrideReasons, "VALIDATION_MODE", VALIDATION_MODE);
        addLegacyFieldIgnored(overrideReasons, "CONFLUENCE_THRESHOLD", CONFLUENCE_THRESHOLD);

        int activeWindowTicks = ACTIVE_WINDOW_TICKS != null ? ACTIVE_WINDOW_TICKS
                : EngineConfig.DEFAULT_ACTIVE_WINDOW_TICKS;
        int maxInventory = MAX_INVENTORY != null ? MAX_INVENTORY : EngineConfig.DEFAULT_MAX_POSITION;
        int maxConsecStops = applyProfileIntOverride(
                "MAX_CONSEC_STOPS",
                MAX_CONSEC_STOPS != null ? MAX_CONSEC_STOPS : EngineConfig.DEFAULT_MAX_CONSEC_LOSSES,
                MAX_CONSEC_STOPS,
                profile,
                overrideReasons);
        int maxTradesPerWindow = applyProfileIntOverride(
                "MAX_TRADES_PER_5MIN",
                MAX_TRADES_PER_5MIN != null ? MAX_TRADES_PER_5MIN : EngineConfig.DEFAULT_MAX_TRADES_PER_5MIN,
                MAX_TRADES_PER_5MIN,
                profile,
                overrideReasons);
        int maxRejections = EngineConfig.DEFAULT_MAX_REJECTIONS;
        addLegacyFieldIgnored(overrideReasons, "MAX_REJECTIONS", MAX_REJECTIONS);
        int maxRejectsPerMin = MAX_REJECTS_PER_MIN != null ? MAX_REJECTS_PER_MIN
                : EngineConfig.DEFAULT_MAX_REJECTS_PER_MIN;
        int orderQty = ORDER_QTY != null ? ORDER_QTY : EngineConfig.DEFAULT_DEFAULT_QTY;
        int targetTicks = applyProfileIntOverride(
                "TARGET_TICKS_VACUUM",
                TARGET_TICKS_VACUUM != null ? TARGET_TICKS_VACUUM : EngineConfig.DEFAULT_TARGET_TICKS_VACUUM,
                TARGET_TICKS_VACUUM,
                profile,
                overrideReasons);
        int stopTicks = applyProfileIntOverride(
                "STOP_TICKS_VACUUM",
                STOP_TICKS_VACUUM != null ? STOP_TICKS_VACUUM : EngineConfig.DEFAULT_STOP_TICKS_VACUUM,
                STOP_TICKS_VACUUM,
                profile,
                overrideReasons);
        int impactProximityTicks = IMPACT_PROX_TICKS != null ? IMPACT_PROX_TICKS
                : EngineConfig.DEFAULT_IMPACT_PROXIMITY_TICKS;
        int keyLevelToleranceTicks = impactProximityTicks;
        addLegacyFieldIgnored(overrideReasons, "KEY_LEVEL_TOLERANCE_TICKS", KEY_LEVEL_TOLERANCE_TICKS);
        int sweepMinVolume = 0;
        int sweepMinLevels = STOP_MIN_LEVELS != null ? STOP_MIN_LEVELS : EngineConfig.DEFAULT_MIN_LEVELS_CLEARED;
        sweepMinLevels = applyProfileIntOverride(
                "STOP_MIN_LEVELS",
                sweepMinLevels,
                STOP_MIN_LEVELS,
                profile,
                overrideReasons);
        int sweepMaxVolume = 0;
        int sweepIcebergMaxDistTicks = EngineConfig.DEFAULT_SWEEP_ICEBERG_MAX_DIST_TICKS;
        addLegacyFieldIgnored(overrideReasons, "SWEEP_ICEBERG_MAX_DIST_TICKS", SWEEP_ICEBERG_MAX_DIST_TICKS);
        long sweepWindowNs = EngineConfig.DEFAULT_SWEEP_WINDOW_NS;
        addLegacyFieldIgnored(overrideReasons, "STOP_WINDOW_MS", STOP_WINDOW_MS);
        long sweepGapNs = SWEEP_MAX_GAP_MS != null ? SWEEP_MAX_GAP_MS * 1_000_000L
                : EngineConfig.DEFAULT_SWEEP_GAP_NS;
        long distributionWindowNs = DISTRIBUTION_WINDOW_MS != null ? DISTRIBUTION_WINDOW_MS * 1_000_000L
                : EngineConfig.DEFAULT_DISTRIBUTION_WINDOW_NS;
        double zSweepMin = applyProfileDoubleOverride(
                "SWEEP_ZMIN",
                SWEEP_ZMIN != null ? SWEEP_ZMIN : EngineConfig.DEFAULT_Z_SWEEP_MIN,
                SWEEP_ZMIN,
                profile,
                overrideReasons);
        double zAbsMin = applyProfileDoubleOverride(
                "ABS_ZABS_MIN",
                ABS_ZABS_MIN != null ? ABS_ZABS_MIN : EngineConfig.DEFAULT_Z_ABS_MIN,
                ABS_ZABS_MIN,
                profile,
                overrideReasons);
        int absMinPersistMs = applyProfileIntOverride(
                "ABS_MIN_PERSIST_MS",
                ABS_MIN_PERSIST_MS != null ? ABS_MIN_PERSIST_MS : (int) EngineConfig.DEFAULT_ABS_MIN_PERSIST_MS,
                ABS_MIN_PERSIST_MS,
                profile,
                overrideReasons);
        long absMinPersistNs = absMinPersistMs * 1_000_000L;
        int absDecayHalfLifeMs = applyProfileIntOverride(
                "ABS_DECAY_HALF_LIFE_MS",
                ABS_DECAY_HALF_LIFE_MS != null ? ABS_DECAY_HALF_LIFE_MS : (int) EngineConfig.DEFAULT_ABS_DECAY_HALF_LIFE_MS,
                ABS_DECAY_HALF_LIFE_MS,
                profile,
                overrideReasons);
        long absDecayHalfLifeNs = absDecayHalfLifeMs * 1_000_000L;
        int modelWarmupSamples = applyProfileIntOverride(
                "MODEL_WARMUP_SAMPLES",
                MODEL_WARMUP_SAMPLES != null ? MODEL_WARMUP_SAMPLES : EngineConfig.DEFAULT_MODEL_WARMUP_SAMPLES,
                MODEL_WARMUP_SAMPLES,
                profile,
                overrideReasons);
        velox.api.layer1.common.Log.info(String.format(
                "%s params(sweep/abs): SWEEP_ZMIN=%s STOP_MIN_LEVELS=%s ABS_ZABS_MIN=%s -> resolved zSweepMin=%.2f minLevelsCleared=%d zAbsMin=%.2f",
                logPrefix("CONFIG"), SWEEP_ZMIN, STOP_MIN_LEVELS, ABS_ZABS_MIN, zSweepMin, sweepMinLevels, zAbsMin));
        int absorptionTriggerVolume = 0;
        long reloadClusterWindowNs = 0L;
        if (logLegacyWarnings && STOP_MIN_VOL != null && STOP_MIN_VOL != 0) {
            velox.api.layer1.common.Log.warn(String.format(
                    "%s Ignoring deprecated param STOP_MIN_VOL=%d; spec does not use it",
                    logPrefix("CONFIG"),
                    STOP_MIN_VOL));
            overrideReasons.add("STOP_MIN_VOL ignored reason=legacy-detached");
        }
        if (logLegacyWarnings && SWEEP_MAX_VOL != null && SWEEP_MAX_VOL != 0) {
            velox.api.layer1.common.Log.warn(String.format(
                    "%s Ignoring deprecated param STOP_MAX_VOL=%d; spec does not use it",
                    logPrefix("CONFIG"),
                    SWEEP_MAX_VOL));
            overrideReasons.add("SWEEP_MAX_VOL ignored reason=legacy-detached");
        }
        if (logLegacyWarnings && ABS_TRIGGER_VOLUME != null && ABS_TRIGGER_VOLUME != 0) {
            velox.api.layer1.common.Log.warn(String.format(
                    "%s Ignoring deprecated param ABS_TRIGGER_VOLUME=%d; spec does not use it",
                    logPrefix("CONFIG"),
                    ABS_TRIGGER_VOLUME));
            overrideReasons.add("ABS_TRIGGER_VOLUME ignored reason=legacy-detached");
        }
        if (logLegacyWarnings && RELOAD_CLUSTER_WINDOW_MS != null && RELOAD_CLUSTER_WINDOW_MS != 0) {
            velox.api.layer1.common.Log.warn(String.format(
                    "%s Ignoring deprecated param RELOAD_CLUSTER_WINDOW_MS=%d; spec does not use it",
                    logPrefix("CONFIG"),
                    RELOAD_CLUSTER_WINDOW_MS));
            overrideReasons.add("RELOAD_CLUSTER_WINDOW_MS ignored reason=legacy-detached");
        }
        int cooldownMs = applyProfileIntOverride(
                "COOLDOWN_MS",
                COOLDOWN_MS != null ? COOLDOWN_MS : (int) EngineConfig.DEFAULT_COOLDOWN_MS,
                COOLDOWN_MS,
                profile,
                overrideReasons);
        long cooldownNs = cooldownMs > 0 ? cooldownMs * 1_000_000L : 0L;
        addLegacyFieldIgnored(overrideReasons, "COOLDOWN_SECONDS", COOLDOWN_SECONDS);
        boolean captureEnabled = readBoolean(PROP_CAPTURE_ENABLED, ENV_CAPTURE_ENABLED, CAPTURE_ENABLED, false);
        boolean proofCapture = PROOF_CAPTURE != null && PROOF_CAPTURE;
        if (proofCapture && engineEnabled) {
            captureEnabled = true;
        }
        if (profile == StartupProfile.RTH_PROFILE && engineEnabled) {
            captureEnabled = true;
        }
        this.proofCaptureEnabled = proofCapture && engineEnabled;
        boolean captureAsync = readBoolean(PROP_CAPTURE_ASYNC, ENV_CAPTURE_ASYNC, CAPTURE_ASYNC,
                EngineConfig.DEFAULT_CAPTURE_ASYNC);
        String capturePath = readString(PROP_CAPTURE_PATH, ENV_CAPTURE_PATH, CAPTURE_PATH);
        if (captureEnabled && (capturePath == null || capturePath.isEmpty())) {
            capturePath = defaultCapturePath();
        }
        if (captureEnabled && capturePath != null && !capturePath.isEmpty()) {
            capturePath = normalizeCapturePath(capturePath);
            ensureCaptureDirectory(capturePath);
        }
        int captureBufferMb = readInt(PROP_CAPTURE_BUFFER_MB, ENV_CAPTURE_BUFFER_MB, CAPTURE_BUFFER_MB);
        int capturePoolSize = readInt(PROP_CAPTURE_POOL_SIZE, ENV_CAPTURE_POOL_SIZE, CAPTURE_POOL_SIZE);
        int captureBufferBytes = captureBufferMb > 0 ? captureBufferMb * 1024 * 1024
                : EngineConfig.DEFAULT_CAPTURE_BUFFER_BYTES;
        int captureQueueDepth = capturePoolSize > 0 ? capturePoolSize : EngineConfig.DEFAULT_CAPTURE_QUEUE_DEPTH;
        EngineConfig.A3Params a3 = new EngineConfig.A3Params();
        a3.activeWindowTicks = activeWindowTicks;
        a3.absDecayHalfLifeMs = absDecayHalfLifeMs;
        a3.zAbsMin = zAbsMin;
        a3.absMinPersistMs = absMinPersistMs;
        a3.absorptionMode = parseAbsorptionMode(ABS_MODE);
        a3.absDepthTradeWindowMs = applyProfileIntOverride(
                "ABS_DEPTH_TRADE_WINDOW_MS",
                ABS_DEPTH_TRADE_WINDOW_MS != null ? ABS_DEPTH_TRADE_WINDOW_MS
                        : (int) EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_MS,
                ABS_DEPTH_TRADE_WINDOW_MS,
                profile,
                overrideReasons);
        a3.icebergReloadMode = parseIcebergReloadMode(ICEBERG_RELOAD_MODE);
        a3.icebergCancelAddHeuristic = false;
        addLegacyFieldIgnored(overrideReasons, "ICEBERG_CANCEL_ADD_HEURISTIC", ICEBERG_CANCEL_ADD_HEURISTIC);
        a3.sweepMaxGapMs = SWEEP_MAX_GAP_MS != null ? SWEEP_MAX_GAP_MS : EngineConfig.DEFAULT_SWEEP_MAX_GAP_MS;
        a3.minLevelsCleared = sweepMinLevels;
        a3.zSweepMin = zSweepMin;
        a3.distWindowMs = DISTRIBUTION_WINDOW_MS != null ? DISTRIBUTION_WINDOW_MS : EngineConfig.DEFAULT_DIST_WINDOW_MS;
        a3.distRefillHigh = DIST_REFILL_HIGH != null ? DIST_REFILL_HIGH : EngineConfig.DEFAULT_DIST_REFILL_HIGH;
        a3.distRefillLow = DIST_REFILL_LOW != null ? DIST_REFILL_LOW : EngineConfig.DEFAULT_DIST_REFILL_LOW;
        a3.distConfMin = applyProfileDoubleOverride(
                "DIST_CONF_MIN",
                DIST_CONF_MIN != null ? DIST_CONF_MIN : EngineConfig.DEFAULT_DIST_CONF_MIN,
                DIST_CONF_MIN,
                profile,
                overrideReasons);
        a3.impactProximityTicks = impactProximityTicks;
        a3.markoutHorizonMs = MARKOUT_HORIZON_MS != null ? MARKOUT_HORIZON_MS
                : (int) EngineConfig.DEFAULT_MARKOUT_HORIZON_MS;
        a3.dirLabelTicks = VOT_DIR_MARKOUT_THRESHOLD_TICKS != null ? VOT_DIR_MARKOUT_THRESHOLD_TICKS
                : EngineConfig.DEFAULT_DIR_LABEL_TICKS;
        a3.fillWindowMs = VOT_FILL_HORIZON_MS != null ? VOT_FILL_HORIZON_MS
                : (int) EngineConfig.DEFAULT_FILL_WINDOW_MS;
        a3.toxMaeTicks = VOT_TOXICITY_MAE_THRESHOLD_TICKS != null ? VOT_TOXICITY_MAE_THRESHOLD_TICKS
                : EngineConfig.DEFAULT_TOX_MAE_TICKS;
        a3.toxWindowMs = VOT_TOXICITY_HORIZON_MS != null ? VOT_TOXICITY_HORIZON_MS
                : (int) EngineConfig.DEFAULT_TOX_WINDOW_MS;
        a3.gammaDir = dirThreshold;
        a3.gammaFill = fillThreshold;
        a3.modelWarmupSamples = modelWarmupSamples;
        a3.markoutGuardrailWindow = MARKOUT_GUARDRAIL_WINDOW != null ? MARKOUT_GUARDRAIL_WINDOW
                : EngineConfig.DEFAULT_MARKOUT_GUARDRAIL_WINDOW;
        a3.defaultQty = orderQty;
        a3.entryTtlMsPassive = ENTRY_TTL_MS_PASSIVE != null ? ENTRY_TTL_MS_PASSIVE
                : (int) EngineConfig.DEFAULT_ENTRY_TTL_MS_PASSIVE;
        a3.entryTtlMsMarketable = ENTRY_TTL_MS_MARKETABLE != null ? ENTRY_TTL_MS_MARKETABLE
                : (int) EngineConfig.DEFAULT_ENTRY_TTL_MS_MARKETABLE;
        a3.maxEntrySlippageTicks = MAX_ENTRY_SLIPPAGE_TICKS != null ? MAX_ENTRY_SLIPPAGE_TICKS
                : EngineConfig.DEFAULT_MAX_ENTRY_SLIPPAGE_TICKS;
        a3.stopTicksFade = applyProfileIntOverride(
                "STOP_TICKS_FADE",
                STOP_TICKS_FADE != null ? STOP_TICKS_FADE : EngineConfig.DEFAULT_STOP_TICKS_FADE,
                STOP_TICKS_FADE,
                profile,
                overrideReasons);
        a3.targetTicksFade = applyProfileIntOverride(
                "TARGET_TICKS_FADE",
                TARGET_TICKS_FADE != null ? TARGET_TICKS_FADE : EngineConfig.DEFAULT_TARGET_TICKS_FADE,
                TARGET_TICKS_FADE,
                profile,
                overrideReasons);
        a3.stopTicksVacuum = stopTicks;
        a3.targetTicksVacuum = targetTicks;
        a3.maxHoldMs = applyProfileIntOverride(
                "MAX_HOLD_MS",
                MAX_HOLD_MS != null ? MAX_HOLD_MS : (int) EngineConfig.DEFAULT_MAX_HOLD_MS,
                MAX_HOLD_MS,
                profile,
                overrideReasons);
        a3.cooldownMs = cooldownMs;
        a3.maxPosition = maxInventory;
        a3.maxConsecutiveLosses = maxConsecStops;
        a3.maxTradesPer5Min = maxTradesPerWindow;
        a3.maxRejectsPerMin = maxRejectsPerMin;
        a3.maxDailyLoss = MAX_DAILY_LOSS != null ? MAX_DAILY_LOSS : 0.0;
        a3.debugDecisionSamples = DEBUG_DECISIONS_N != null ? DEBUG_DECISIONS_N
                : EngineConfig.DEFAULT_DEBUG_DECISION_SAMPLES;
        a3.debugDecisionSampleRate = DEBUG_DECISION_SAMPLE_RATE != null ? DEBUG_DECISION_SAMPLE_RATE
                : EngineConfig.DEFAULT_DEBUG_DECISION_SAMPLE_RATE;
        a3.debugForceEntry = DEBUG_FORCE_ENTRY != null && DEBUG_FORCE_ENTRY;
        boolean uiForceReplay = FORCE_REPLAY_MODE != null && FORCE_REPLAY_MODE;
        boolean detectedReplay = this.isReplayMode;
        a3.forceReplayMode = uiForceReplay || detectedReplay;
        if (a3.forceReplayMode != uiForceReplay) {
            overrideReasons.add("FORCE_REPLAY_MODE requested=" + uiForceReplay + " effective=" + a3.forceReplayMode + " reason=replay-detected");
        }
        boolean uiEnableMlReplay = ENABLE_ML_IN_REPLAY != null && ENABLE_ML_IN_REPLAY;
        a3.enableMlInReplay = uiEnableMlReplay;
        EngineConfig.ReplayValidationMode replayValidationMode = (REPLAY_VALIDATION_MODE != null && REPLAY_VALIDATION_MODE == 1)
                ? EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION
                : EngineConfig.ReplayValidationMode.FULL_FIDELITY;
        a3.replayValidationMode = replayValidationMode;
        a3.realTrading = tradingSupportedFlag && !isAnalyzerContext();
        a3.isReplay = isReplayMode;
        boolean allowReplayTimestampRewind =
                a3.forceReplayMode && (ALLOW_REPLAY_TIMESTAMP_REWIND != null && ALLOW_REPLAY_TIMESTAMP_REWIND);
        if (!allowReplayTimestampRewind && Boolean.TRUE.equals(ALLOW_REPLAY_TIMESTAMP_REWIND) && !a3.forceReplayMode) {
            overrideReasons.add("ALLOW_REPLAY_TIMESTAMP_REWIND requested=true effective=false reason=replay-not-active");
        }

        EngineConfig config = new EngineConfig(EngineConfig.DEFAULT_RING_CAPACITY_BYTES,
                activeWindowTicks,
                dirThreshold,
                fillThreshold,
                cooldownNs,
                maxInventory,
                maxConsecStops,
                maxTradesPerWindow,
                EngineConfig.DEFAULT_REJECTION_RATE,
                maxRejections,
                EngineConfig.DEFAULT_TRADE_WINDOW_NS,
                false,
                false,
                EngineConfig.DEFAULT_SESSION_START_NS,
                EngineConfig.DEFAULT_SESSION_END_NS,
                EngineConfig.DEFAULT_LUNCH_START_NS,
                EngineConfig.DEFAULT_LUNCH_END_NS,
                captureEnabled,
                capturePath,
                captureBufferBytes,
                captureQueueDepth,
                captureAsync,
                EngineConfig.DEFAULT_IDLE_STRATEGY,
                EngineConfig.DEFAULT_IDLE_PARK_NS,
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
        addLegacyFieldIgnored(overrideReasons, "SESSION_GATING", SESSION_GATING);
        addLegacyFieldIgnored(overrideReasons, "BLOCK_LUNCH", BLOCK_LUNCH);
        java.util.LinkedHashMap<String, String> effectiveValues = new java.util.LinkedHashMap<>();
        effectiveValues.put("enabled", normalizeConfigValue(ENABLED));
        effectiveValues.put("smokeTestMode", normalizeConfigValue(SMOKE_TEST_MODE));
        effectiveValues.put("selectionEnabled", normalizeConfigValue(SELECTION_ENABLED));
        effectiveValues.put("absorptionGateEnabled", normalizeConfigValue(ABS_GATE_ENABLED));
        effectiveValues.put("replayDetected", Boolean.toString(isReplayMode));
        effectiveValues.put("forceReplay", Boolean.toString(config.forceReplayMode));
        effectiveValues.put("replayValidationMode", String.valueOf(config.replayValidationMode));
        effectiveValues.put("execMode", config.forceReplayMode || !config.realTrading ? "PAPER" : "LIVE");
        effectiveValues.put("activeProfile", profile.name());
        effectiveValues.put("allowReplayTimestampRewind", Boolean.toString(config.allowReplayTimestampRewind));
        effectiveValues.put("activeWindowTicks", Integer.toString(config.activeWindowTicks));
        effectiveValues.put("distConfMin", formatDouble(config.distConfMin));
        effectiveValues.put("gammaDir", formatDouble(config.gammaDir));
        effectiveValues.put("gammaFill", formatDouble(config.gammaFill));
        effectiveValues.put("modelWarmupSamples", Integer.toString(config.modelWarmupSamples));
        effectiveValues.put("maxPosition", Integer.toString(config.maxPosition));
        effectiveValues.put("maxTradesPer5Min", Integer.toString(config.maxTradesPer5Min));
        effectiveValues.put("maxRejectsPerMin", Integer.toString(config.maxRejectsPerMin));
        effectiveValues.put("maxDailyLoss", formatDouble(config.maxDailyLoss));
        this.lastEffectiveValues = effectiveValues;
        this.lastOverrideReasons = overrideReasons;
        return config;
    }

    private void logCaptureConfig(EngineConfig config) {
        if (config == null) {
            return;
        }
        velox.api.layer1.common.Log.info(String.format(
                "%s Capture enabled=%s path=%s async=%s bufferBytes=%d poolSize=%d",
                logPrefix("CONFIG"),
                config.captureEnabled,
                config.capturePath,
                config.captureAsync,
                config.captureBufferBytes,
                config.captureQueueDepth));
    }

    private void logStrategyConfig(EngineConfig config) {
        if (config == null) {
            return;
        }
        velox.api.layer1.common.Log.info(String.format(
                "%s A3 config: detector{activeWindowTicks=%d absDecayHalfLifeMs=%d zAbsMin=%.2f "
                        + "absMinPersistMs=%d absClearAfterLowCount=%d absMode=%s absDepthTradeWindowMs=%d "
                        + "sweepMaxGapMs=%d minLevelsCleared=%d zSweepMin=%.2f "
                        + "distWindowMs=%d distRefillHigh=%.2f distRefillLow=%.2f distConfMin=%.2f "
                        + "impactProximityTicks=%d} model{markoutHorizonMs=%d dirLabelTicks=%.2f fillWindowMs=%d "
                        + "toxMaeTicks=%d toxWindowMs=%d gammaDir=%.2f gammaFill=%.2f modelWarmupSamples=%d "
                        + "markoutGuardrailWindow=%d} exec{defaultQty=%d entryTtlMsPassive=%d "
                        + "entryTtlMsMarketable=%d maxEntrySlippageTicks=%d stopTicksFade=%d targetTicksFade=%d "
                        + "stopTicksVacuum=%d targetTicksVacuum=%d maxHoldMs=%d cooldownMs=%d} "
                        + "risk{maxPosition=%d maxConsecutiveLosses=%d maxTradesPer5Min=%d maxRejectsPerMin=%d maxDailyLoss=%.2f} "
                        + "replay{forceReplayMode=%s enableMlInReplay=%s replayValidationMode=%s}",
                logPrefix("CONFIG"),
                config.activeWindowTicks,
                config.absDecayHalfLifeMs,
                config.zAbsMin,
                config.absMinPersistMs,
                config.absClearAfterLowCount,
                config.absorptionMode,
                config.absDepthTradeWindowMs,
                config.sweepMaxGapMs,
                config.minLevelsCleared,
                config.zSweepMin,
                config.distWindowMs,
                config.distRefillHigh,
                config.distRefillLow,
                config.distConfMin,
                config.impactProximityTicks,
                config.markoutHorizonMs,
                config.dirLabelTicks,
                config.fillWindowMs,
                config.toxMaeTicks,
                config.toxWindowMs,
                config.gammaDir,
                config.gammaFill,
                config.modelWarmupSamples,
                config.markoutGuardrailWindow,
                config.defaultQty,
                config.entryTtlMsPassive,
                config.entryTtlMsMarketable,
                config.maxEntrySlippageTicks,
                config.stopTicksFade,
                config.targetTicksFade,
                config.stopTicksVacuum,
                config.targetTicksVacuum,
                config.maxHoldMs,
                config.cooldownMs,
                config.maxPosition,
                config.maxConsecutiveLosses,
                config.maxTradesPer5Min,
                config.maxRejectsPerMin,
                config.maxDailyLoss,
                config.forceReplayMode,
                config.enableMlInReplay,
                config.replayValidationMode != null ? config.replayValidationMode : EngineConfig.ReplayValidationMode.FULL_FIDELITY));
        velox.api.layer1.common.Log.info(formatDeprecatedGates(logPrefix("CONFIG"), config,
                STOP_MIN_VOL,
                SWEEP_MAX_VOL,
                ABS_TRIGGER_VOLUME,
                RELOAD_CLUSTER_WINDOW_MS,
                STOP_WINDOW_MS,
                SWEEP_ICEBERG_MAX_DIST_TICKS,
                KEY_LEVEL_TOLERANCE_TICKS));
    }

    static String formatDeprecatedGates(String prefix,
            EngineConfig config,
            Integer sweepMinVolSaved,
            Integer sweepMaxVolSaved,
            Integer absorptionTriggerSaved,
            Integer reloadClusterWindowSaved,
            Integer sweepWindowMsSaved,
            Integer sweepIcebergMaxDistSaved,
            Integer keyLevelToleranceSaved) {
        long sweepWindowMs = config.sweepWindowNs / 1_000_000L;
        long reloadClusterWindowMs = config.reloadClusterWindowNs / 1_000_000L;
        return String.format(
                "%s Deprecated gates: sweepMinVolume=%d sweepMaxVolume=%d absorptionTriggerVolume=%d "
                        + "reloadClusterWindowMs=%d sweepWindowMs=%d sweepIcebergMaxDistTicks=%d "
                        + "keyLevelToleranceTicks=%d saved{STOP_MIN_VOL=%d STOP_MAX_VOL=%d "
                        + "ABS_TRIGGER_VOLUME=%d RELOAD_CLUSTER_WINDOW_MS=%d STOP_WINDOW_MS=%d "
                        + "SWEEP_ICEBERG_MAX_DIST_TICKS=%d KEY_LEVEL_TOLERANCE_TICKS=%d}",
                prefix,
                config.sweepMinVolume,
                config.sweepMaxVolume,
                config.absorptionTriggerVolume,
                reloadClusterWindowMs,
                sweepWindowMs,
                config.sweepIcebergMaxDistTicks,
                config.keyLevelToleranceTicks,
                sweepMinVolSaved != null ? sweepMinVolSaved : 0,
                sweepMaxVolSaved != null ? sweepMaxVolSaved : 0,
                absorptionTriggerSaved != null ? absorptionTriggerSaved : 0,
                reloadClusterWindowSaved != null ? reloadClusterWindowSaved : 0,
                sweepWindowMsSaved != null ? sweepWindowMsSaved : 0,
                sweepIcebergMaxDistSaved != null ? sweepIcebergMaxDistSaved : 0,
                keyLevelToleranceSaved != null ? keyLevelToleranceSaved : 0);
    }

    static String formatStartupStatus(String prefix,
            String symbol,
            boolean enabled,
            boolean smokeTestMode,
            boolean selectionEnabled,
            boolean absorptionGateEnabled,
            boolean replayMode,
            boolean forceReplay,
            String execMode,
            String tradingSupported,
            String manifestVersion,
            String buildTime,
            boolean allowReplayTimestampRewind,
            EngineConfig.ReplayValidationMode replayValidationMode,
            ControlPlanePhase controlPlanePhase,
            StartupProfile activeProfile,
            boolean runtimeConfigDiffers,
            int stagedCount,
            int pendingReloadCount) {
        return String.format(
                "%s symbol=%s enabled=%s smokeTestMode=%s selectionEnabled=%s replayMode=%s tradingSupported=%s "
                        + "absorptionGateEnabled=%s forceReplay=%s execMode=%s manifestVersion=%s buildTime=%s "
                        + "allowReplayTimestampRewind=%s replayValidationMode=%s controlPlanePhase=%s "
                        + "activeProfile=%s runtimeConfigDiffers=%s stagedCount=%d pendingReloadCount=%d",
                prefix,
                symbol,
                enabled,
                smokeTestMode,
                selectionEnabled,
                replayMode,
                tradingSupported,
                absorptionGateEnabled,
                forceReplay,
                execMode,
                manifestVersion,
                buildTime,
                allowReplayTimestampRewind,
                replayValidationMode != null ? replayValidationMode : EngineConfig.ReplayValidationMode.FULL_FIDELITY,
                controlPlanePhase != null ? controlPlanePhase : ControlPlanePhase.INITIALIZING,
                activeProfile != null ? activeProfile : StartupProfile.BASELINE_PROFILE,
                runtimeConfigDiffers,
                stagedCount,
                pendingReloadCount);
    }

    enum ReloadExecutionPlan {
        NO_OP,
        API_RELOAD,
        DETERMINISTIC_REBUILD
    }

    private static final java.util.List<String> CONTROL_PLANE_STATUS_FIELDS = java.util.List.of(
            "enabled",
            "smokeTestMode",
            "selectionEnabled",
            "absorptionGateEnabled",
            "replayDetected",
            "forceReplay",
            "replayValidationMode",
            "execMode",
            "activeProfile",
            "allowReplayTimestampRewind",
            "activeWindowTicks",
            "distConfMin",
            "gammaDir",
            "gammaFill",
            "modelWarmupSamples",
            "maxPosition",
            "maxTradesPer5Min",
            "maxRejectsPerMin",
            "maxDailyLoss");

    static ReloadExecutionPlan determineReloadExecutionPlan(
            ReloadRequestMode requestMode,
            int pendingStartupOnlyChanges,
            boolean apiAvailable) {
        if (requestMode == ReloadRequestMode.APPLY_AND_RELOAD && pendingStartupOnlyChanges <= 0) {
            return ReloadExecutionPlan.NO_OP;
        }
        if (requestMode == ReloadRequestMode.APPLY_AND_RELOAD && apiAvailable) {
            return ReloadExecutionPlan.API_RELOAD;
        }
        return ReloadExecutionPlan.DETERMINISTIC_REBUILD;
    }

    static String formatRequestedConfigSummary(String prefix,
            String phase,
            ControlPlanePhase controlPlanePhase,
            java.util.Map<String, String> requested,
            int pendingReloadCount,
            int stagedCount) {
        return String.format(
                "%s phase=%s controlPlanePhase=%s requested{%s} pendingReload=%d staged=%d",
                prefix,
                phase,
                controlPlanePhase != null ? controlPlanePhase : ControlPlanePhase.INITIALIZING,
                summarizeConfigValues(requested, CONTROL_PLANE_STATUS_FIELDS),
                pendingReloadCount,
                stagedCount);
    }

    static String formatEffectiveConfigSummary(String prefix,
            String phase,
            ControlPlanePhase controlPlanePhase,
            java.util.Map<String, String> effective,
            boolean differsFromRequested,
            java.util.List<String> overrides) {
        String overrideSummary = (overrides == null || overrides.isEmpty())
                ? "none"
                : String.join(" | ", overrides);
        return String.format(
                "%s phase=%s controlPlanePhase=%s effective{%s} differsFromRequested=%s overrides=%s",
                prefix,
                phase,
                controlPlanePhase != null ? controlPlanePhase : ControlPlanePhase.INITIALIZING,
                summarizeConfigValues(effective, CONTROL_PLANE_STATUS_FIELDS),
                differsFromRequested,
                overrideSummary);
    }

    static String formatControlPlaneTransition(String prefix,
            ControlPlanePhase phase,
            String reason,
            int pendingReloadCount,
            int stagedCount) {
        return String.format(
                "%s phase=%s reason=%s pendingReload=%d staged=%d",
                prefix,
                phase != null ? phase : ControlPlanePhase.INITIALIZING,
                reason != null ? reason : "unspecified",
                pendingReloadCount,
                stagedCount);
    }

    private static String summarizeConfigValues(
            java.util.Map<String, String> values,
            java.util.List<String> fields) {
        if (values == null || values.isEmpty()) {
            return "none";
        }
        StringBuilder sb = new StringBuilder(192);
        boolean first = true;
        for (String field : fields) {
            if (!values.containsKey(field)) {
                continue;
            }
            if (!first) {
                sb.append(' ');
            }
            first = false;
            sb.append(field).append('=').append(values.get(field));
        }
        return first ? "none" : sb.toString();
    }

    private static String normalizeConfigValue(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Double d) {
            return formatDouble(d);
        }
        if (value instanceof Float f) {
            return formatDouble(f.doubleValue());
        }
        return String.valueOf(value);
    }

    private static String formatDouble(double value) {
        if (Double.isNaN(value)) {
            return "null";
        }
        return String.format(java.util.Locale.US, "%.4f", value);
    }

    private java.util.Map<String, String> captureRequestedValues() {
        java.util.LinkedHashMap<String, String> values = new java.util.LinkedHashMap<>();
        for (ParameterContract contract : PARAMETER_CONTRACTS.values()) {
            try {
                java.lang.reflect.Field field = getClass().getField(contract.fieldName());
                values.put(contract.fieldName(), normalizeConfigValue(field.get(this)));
            } catch (ReflectiveOperationException e) {
                values.put(contract.fieldName(), "error");
            }
        }
        return values;
    }

    private void syncControlPlaneSettings(String source) {
        java.util.Map<String, String> requestedValues = captureRequestedValues();
        applyStagedLatchedSettingsIfFlat(source);
        for (ParameterContract contract : PARAMETER_CONTRACTS.values()) {
            if (isTransientOperatorField(contract.fieldName())) {
                continue;
            }
            String requestedValue = requestedValues.get(contract.fieldName());
            String activeValue = activeRequestedValues.get(contract.fieldName());
            if (java.util.Objects.equals(requestedValue, activeValue)) {
                continue;
            }
            switch (contract.mutabilityClass()) {
                case RUNTIME_MUTABLE -> applyRuntimeMutableSetting(contract.fieldName(), requestedValue, source);
                case LATCHED_UNTIL_FLAT -> stageOrApplyLatchedSetting(contract.fieldName(), requestedValue, source);
                case STARTUP_ONLY -> {
                    // Reported via pending reload count; never fake hot-apply.
                }
                case DEBUG_ONLY -> {
                    // Hidden controls remain compatibility-only in normal operator mode.
                }
            }
        }
        updatePendingStartupOnlyFields(requestedValues);
        refreshOperatorInfo();
    }

    private void applyRuntimeMutableSetting(String fieldName, String requestedValue, String source) {
        switch (fieldName) {
            case "ENABLED" -> {
                logEnabledStatus(source + "-runtime");
                lastEffectiveValues.put("enabled", requestedValue);
            }
            case "SMOKE_TEST_MODE" -> {
                updateSmokeTestMode(source + "-runtime");
                lastEffectiveValues.put("smokeTestMode", requestedValue);
            }
            case "DIAGNOSTICS_ENABLED", "NO_TRADES_TRIAGE_SEC", "AUTO_REENABLE_AFTER_RELOAD" -> {
                // Read directly from the fields on every interval; only the active requested snapshot changes.
            }
            case "MAX_DAILY_LOSS" -> {
                if (stateMachine != null) {
                    double maxDailyLoss = MAX_DAILY_LOSS != null ? MAX_DAILY_LOSS : 0.0;
                    stateMachine.setMaxDailyLoss(maxDailyLoss);
                }
                lastEffectiveValues.put("maxDailyLoss", requestedValue);
            }
            case "INFO" -> {
                // INFO is system-owned status text; operator edits are overwritten by refreshOperatorInfo().
            }
            default -> {
            }
        }
        activeRequestedValues.put(fieldName, requestedValue);
        velox.api.layer1.common.Log.info(String.format(
                "%s runtime-applied field=%s value=%s source=%s",
                logPrefix("CONFIG"),
                fieldName,
                requestedValue,
                source));
    }

    private void stageOrApplyLatchedSetting(String fieldName, String requestedValue, String source) {
        if (isFlatAndIdle()) {
            applyLatchedSetting(fieldName, requestedValue, source, "latched-active");
            stagedLatchedValues.remove(fieldName);
            return;
        }
        String stagedValue = stagedLatchedValues.get(fieldName);
        if (!java.util.Objects.equals(stagedValue, requestedValue)) {
            stagedLatchedValues.put(fieldName, requestedValue);
            velox.api.layer1.common.Log.warn(String.format(
                    "%s staged field=%s value=%s source=%s reason=not-flat",
                    logPrefix("CONFIG"),
                    fieldName,
                    requestedValue,
                    source));
        }
    }

    private void applyStagedLatchedSettingsIfFlat(String source) {
        if (stagedLatchedValues.isEmpty() || !isFlatAndIdle()) {
            return;
        }
        java.util.Map<String, String> staged = new java.util.LinkedHashMap<>(stagedLatchedValues);
        stagedLatchedValues.clear();
        for (java.util.Map.Entry<String, String> entry : staged.entrySet()) {
            applyLatchedSetting(entry.getKey(), entry.getValue(), source, "latched-active");
        }
    }

    private void applyLatchedSetting(String fieldName, String requestedValue, String source, String action) {
        if ("ABS_GATE_ENABLED".equals(fieldName) && stateMachine != null) {
            stateMachine.setAbsorptionGateEnabled(ABS_GATE_ENABLED == null || ABS_GATE_ENABLED);
        }
        if ("ABS_GATE_ENABLED".equals(fieldName)) {
            lastEffectiveValues.put("absorptionGateEnabled", requestedValue);
        }
        activeRequestedValues.put(fieldName, requestedValue);
        velox.api.layer1.common.Log.info(String.format(
                "%s %s field=%s value=%s source=%s",
                logPrefix("CONFIG"),
                action,
                fieldName,
                requestedValue,
                source));
    }

    private void updatePendingStartupOnlyFields(java.util.Map<String, String> requestedValues) {
        java.util.LinkedHashSet<String> pending = new java.util.LinkedHashSet<>();
        for (ParameterContract contract : PARAMETER_CONTRACTS.values()) {
            if (contract.mutabilityClass() != MutabilityClass.STARTUP_ONLY) {
                continue;
            }
            if (isTransientOperatorField(contract.fieldName())) {
                continue;
            }
            String requested = requestedValues.get(contract.fieldName());
            String active = activeRequestedValues.get(contract.fieldName());
            if (!java.util.Objects.equals(requested, active)) {
                pending.add(contract.fieldName());
            }
        }
        pendingStartupOnlyFields = pending;
    }

    boolean isFlatAndIdle() {
        return stateMachine == null || stateMachine.isFlatAndIdle();
    }

    private boolean isTransientOperatorField(String fieldName) {
        return "APPLY_AND_RELOAD".equals(fieldName)
                || "RESET_TO_SPEC_DEFAULTS".equals(fieldName)
                || "INFO".equals(fieldName);
    }

    private void refreshOperatorInfo() {
        if (applyReloadPending) {
            return;
        }
        RuntimeTruthSnapshot runtimeTruth = currentRuntimeTruth(null);
        StringBuilder info = new StringBuilder(defaultInfo());
        info.append(" ControlPlane=").append(controlPlaneConfigFinal ? "FINAL" : "PROVISIONAL")
                .append('/').append(activeStartupProfile.name())
                .append('/').append(runtimeTruth.execMode()).append('.');
        if (!pendingStartupOnlyFields.isEmpty()) {
            info.append(" Pending reload=").append(pendingStartupOnlyFields.size())
                    .append("[").append(summarizeFieldNames(pendingStartupOnlyFields)).append("].");
        }
        if (!stagedLatchedValues.isEmpty()) {
            info.append(" Staged until flat=").append(stagedLatchedValues.size())
                    .append("[").append(summarizeFieldNames(stagedLatchedValues.keySet())).append("].");
        }
        if (isReplayMode) {
            info.append(" Reload path=").append(api != null ? "api.reload-or-rebuild" : "deterministic-replay-rebuild").append('.');
        }
        INFO = info.toString().trim();
        updateSmokeTestInfo(SMOKE_TEST_MODE != null && SMOKE_TEST_MODE);
    }

    private static String summarizeFieldNames(java.util.Collection<String> fieldNames) {
        if (fieldNames == null || fieldNames.isEmpty()) {
            return "none";
        }
        StringBuilder sb = new StringBuilder(64);
        int shown = 0;
        for (String fieldName : fieldNames) {
            if (shown > 0) {
                sb.append(',');
            }
            sb.append(fieldName);
            shown++;
            if (shown == 4 && fieldNames.size() > shown) {
                sb.append(",...");
                break;
            }
        }
        return sb.toString();
    }

    private void logRequestedVsEffectiveConfig(String phase, EngineConfig config) {
        RuntimeTruthSnapshot runtimeTruth = currentRuntimeTruth(config);
        velox.api.layer1.common.Log.info(formatRequestedConfigSummary(
                logPrefix("CONFIG_REQUESTED"),
                phase,
                controlPlanePhase,
                buildRequestedConfigSummary(config, runtimeTruth),
                pendingStartupOnlyFields.size(),
                stagedLatchedValues.size()));
        velox.api.layer1.common.Log.info(formatEffectiveConfigSummary(
                logPrefix("CONFIG_EFFECTIVE"),
                phase,
                controlPlanePhase,
                buildEffectiveConfigSummary(config, runtimeTruth),
                !pendingStartupOnlyFields.isEmpty() || !stagedLatchedValues.isEmpty(),
                lastOverrideReasons));
    }

    private void resetToSpecDefaults() {
        ABS_TRIGGER_VOLUME = 0;
        RELOAD_CLUSTER_WINDOW_MS = 0;
        STOP_MIN_VOL = 0;
        SWEEP_MAX_VOL = 0;
        SWEEP_ICEBERG_MAX_DIST_TICKS = 0;
        ICEBERG_CANCEL_ADD_HEURISTIC = EngineConfig.DEFAULT_ICEBERG_CANCEL_ADD_HEURISTIC;
        CONFLUENCE_THRESHOLD = 0;
        ENABLE_FADE = false;
        TARGET_TICKS = 0;
        STOP_TICKS = 0;
        KEY_LEVEL_TOLERANCE_TICKS = 0;
        VWAP_LEVEL = 0.0;
        ONH_LEVEL = 0.0;
        ONL_LEVEL = 0.0;
        WATCH_TIMEOUT_SECONDS = 0;
        ARMED_TIMEOUT_SECONDS = 0;
        COOLDOWN_SECONDS = 0;
        VALIDATION_MODE = false;
        MAX_REJECTIONS = 0;
        SESSION_GATING = false;
        BLOCK_LUNCH = false;
        SETTINGS_SCHEMA = CURRENT_SETTINGS_SCHEMA;
        REPLAY_VALIDATION_MODE = 0;
        ALLOW_REPLAY_TIMESTAMP_REWIND = true;
        ENABLE_ML_IN_REPLAY = false;
        FORCE_REPLAY_MODE = false;
        CAPTURE_ENABLED = false;
        CAPTURE_PATH = "";
        CAPTURE_ASYNC = EngineConfig.DEFAULT_CAPTURE_ASYNC;
        CAPTURE_BUFFER_MB = 0;
        CAPTURE_POOL_SIZE = 0;
        PROOF_CAPTURE = false;
        DEBUG_DECISIONS_N = EngineConfig.DEFAULT_DEBUG_DECISION_SAMPLES;
        DEBUG_DECISION_SAMPLE_RATE = EngineConfig.DEFAULT_DEBUG_DECISION_SAMPLE_RATE;
        DEBUG_FORCE_ENTRY = false;
        SEND_TEST_ORDER_ON_STARTUP = false;
        TEST_ORDER_OFFSET_TICKS = 5;
        velox.api.layer1.common.Log.info(String.format(
                "[ASD] resetToSpecDefaults applied: schema=%s replayValidationMode=%s allowReplayTimestampRewind=%s enableMlReplay=%s forceReplay=%s",
                SETTINGS_SCHEMA, REPLAY_VALIDATION_MODE, ALLOW_REPLAY_TIMESTAMP_REWIND, ENABLE_ML_IN_REPLAY, FORCE_REPLAY_MODE));
    }

    /** Effective enabled: true if UI enabled or (in replay and AUTO_ENABLE_IN_REPLAY). Prevents Bookmap load/rewind from leaving engine disabled. */
    private boolean isEffectivelyEnabled() {
        if (ENABLED != null && ENABLED) {
            return true;
        }
        if (AUTO_ENABLE_IN_REPLAY != null && AUTO_ENABLE_IN_REPLAY && isReplayMode) {
            return true;
        }
        return ENABLED == null;
    }

    private void logEnabledStatus(String source) {
        Boolean enabledFlag = ENABLED;
        boolean enabled = enabledFlag == null || enabledFlag;
        boolean effective = isEffectivelyEnabled();
        String warningAlias = (!enabled && !effective)
                ? normalizedPreviousSessionWarningAlias()
                : null;
        String warningPhase = previousSessionWarningPhase(source);
        boolean warningPhaseDelivered = warningPhase != null
                && previousSessionDisableWarningDeliveredPhases.contains(warningPhase);
        boolean needsPreviousSessionWarningCheck = !enabled
                && !effective
                && warningPhase != null
                && !warningPhaseDelivered
                && warningAlias != null
                && !warningAlias.isEmpty();
        if (lastEnabledFlag != null
                && enabledFlag != null
                && enabledFlag.equals(lastEnabledFlag)
                && !needsPreviousSessionWarningCheck) {
            return;
        }
        lastEnabledFlag = enabledFlag;
        if (stateMachine != null) {
            stateMachine.setEnabled(effective);
        }
        if (enabled) {
            INFO = defaultInfo();
        }
        boolean smoke = SMOKE_TEST_MODE != null && SMOKE_TEST_MODE;
        updateSmokeTestInfo(smoke);
        maybeWarnSmokeTestMode(smoke);
        String instrument = alias != null ? alias : "unknown";
        velox.api.layer1.common.Log.info(String.format(
                "%s alias=%s enabled=%s source=%s",
                logPrefix("STATUS"),
                instrument,
                enabled,
                source));
        if (!enabled && !effective) {
            if (warningAlias == null || warningAlias.isEmpty()
                    || warningPhaseDelivered
                    || warningPhase == null) {
                return;
            }
            String warningSessionKey = previousSessionWarningSessionKey(
                    warningAlias,
                    effectivePreviousSessionWarningGeneration(),
                    warningPhase);
            previousSessionDisableWarningDeliveredPhases.add(warningPhase);
            if (rememberPreviousSessionDisableWarning(warningSessionKey, warningPhase)) {
                velox.api.layer1.common.Log.warn(String.format(
                        "%s alias=%s enabled=false (settings from previous session loaded, disabling…)",
                        logPrefix("STATUS"),
                        warningAlias));
            }
        }
    }

    private String normalizedPreviousSessionWarningAlias() {
        if (alias == null) {
            return null;
        }
        String normalized = alias.trim();
        if (normalized.isEmpty() || "unknown".equalsIgnoreCase(normalized)) {
            return null;
        }
        return normalized;
    }

    private String previousSessionWarningPhase(String source) {
        String normalized = source != null ? source.trim().toLowerCase(Locale.ROOT) : "startup";
        if (normalized.contains("runtime")) {
            return null;
        }
        if (normalized.contains("reload") || normalized.contains("rebuild")) {
            return "reload";
        }
        return "startup";
    }

    private long effectivePreviousSessionWarningGeneration() {
        return Math.max(replaySessionGeneration, PREVIOUS_SESSION_WARNING_SESSION_GENERATION.get());
    }

    private String previousSessionWarningSessionKey(String warningAlias, long sessionGeneration, String warningPhase) {
        String normalizedPhase = warningPhase != null && !warningPhase.isBlank() ? warningPhase : "startup";
        return warningAlias + "|" + sessionGeneration + "|" + normalizedPhase;
    }

    private String previousSessionWarningPropertyKey(String warningSessionKey) {
        return PREVIOUS_SESSION_DISABLE_WARNING_PROPERTY_PREFIX + warningSessionKey;
    }

    private boolean rememberPreviousSessionDisableWarning(String warningSessionKey, String warningPhase) {
        if (warningSessionKey == null || warningSessionKey.isEmpty()) {
            return false;
        }
        String propertyKey = previousSessionWarningPropertyKey(warningSessionKey);
        if (System.getProperty(propertyKey) != null) {
            PREVIOUS_SESSION_DISABLE_WARNING_SESSION_KEYS.add(warningSessionKey);
            return false;
        }
        String priorPhase = System.setProperty(propertyKey, warningPhase != null ? warningPhase : "startup");
        if (priorPhase != null) {
            PREVIOUS_SESSION_DISABLE_WARNING_SESSION_KEYS.add(warningSessionKey);
            return false;
        }
        PREVIOUS_SESSION_DISABLE_WARNING_SESSION_KEYS.add(warningSessionKey);
        return true;
    }

    private void notifyDisabledOnLoadIfNeeded(String source) {
        if (disabledOnLoadNoticeDelivered) {
            return;
        }
        boolean enabled = ENABLED == null || ENABLED;
        if (enabled) {
            return;
        }
        if (!disabledOnLoadNoticeLogged) {
            velox.api.layer1.common.Log.warn(
                    logPrefix("STATUS")
                            + " Strategy is DISABLED (Bookmap auto-disabled trading strategies on workspace load). "
                            + "Set 'Enable engine' = true to allow trading.");
            disabledOnLoadNoticeLogged = true;
        }
        Api localApi = api;
        if (localApi == null) {
            return;
        }
        try {
            String instrument = alias != null ? alias : "unknown";
            String text = "Strategy is DISABLED (Bookmap auto-disabled trading strategies on workspace load). "
                    + "Set 'Enable engine' = true to allow trading.";
            Layer1ApiUserMessageNotification msg = new Layer1ApiUserMessageNotification(
                    instrument,
                    Layer1ApiUserMessageNotification.getNextId(),
                    text,
                    true,
                    360,
                    null);
            localApi.sendUserMessage(msg);
            disabledOnLoadNoticeDelivered = true;
            velox.api.layer1.common.Log.warn(
                    logPrefix("STATUS") + " Disabled strategy notice sent to UI.");
        } catch (Throwable t) {
            velox.api.layer1.common.Log.warn(
                    logPrefixBase() + " Failed to send disabled strategy notification: " + t.getMessage());
        }
    }

    private void updateSmokeTestMode(String source) {
        boolean smoke = SMOKE_TEST_MODE != null && SMOKE_TEST_MODE;
        if (lastSmokeTestFlag != null && lastSmokeTestFlag == smoke) {
            return;
        }
        lastSmokeTestFlag = smoke;
        if (stateMachine != null) {
            stateMachine.setSmokeTestMode(smoke);
        }
        updateSmokeTestInfo(smoke);
        maybeWarnSmokeTestMode(smoke);
        String instrument = alias != null ? alias : "unknown";
        velox.api.layer1.common.Log.info(String.format(
                "%s alias=%s smokeTestMode=%s source=%s",
                logPrefix("STATUS"),
                instrument,
                smoke,
                source));
    }

    private void updateSmokeTestInfo(boolean smoke) {
        if (smoke) {
            String base = INFO != null ? INFO : defaultInfo();
            if (!base.startsWith(SMOKE_TEST_NOTICE)) {
                INFO = SMOKE_TEST_NOTICE + " " + base;
            }
        } else if (INFO != null && INFO.startsWith(SMOKE_TEST_NOTICE)) {
            INFO = defaultInfo();
        }
    }

    protected String instanceId() {
        return instanceId;
    }

    protected String logPrefixBase() {
        return "[ASD][" + getClass().getSimpleName() + "#" + instanceId + "]";
    }

    protected String logPrefix(String tag) {
        return logPrefixBase() + "[" + tag + "]";
    }

    protected static String defaultInfo() {
        return "Disable strategy to edit settings, then re-enable. "
                + "Bookmap locks trading strategy params while running.";
    }

    private boolean isAnalyzerContext() {
        if (this instanceof AsdAnalyzerAddon) {
            return true;
        }
        String info = INFO;
        if (info == null) {
            return false;
        }
        return info.toLowerCase(Locale.ROOT).contains("analyzer");
    }

    private void maybeWarnSmokeTestMode(boolean smoke) {
        if (smoke) {
            if (!smokeTestWarned) {
                velox.api.layer1.common.Log.warn(logPrefix("STATUS") + " " + SMOKE_TEST_NOTICE);
                smokeTestWarned = true;
            }
        } else {
            smokeTestWarned = false;
        }
    }

    private void updateDebugForceEntry(String source) {
        boolean debugForce = DEBUG_FORCE_ENTRY != null && DEBUG_FORCE_ENTRY;
        if (lastDebugForceEntryFlag != null && lastDebugForceEntryFlag == debugForce) {
            return;
        }
        lastDebugForceEntryFlag = debugForce;
        if (stateMachine != null) {
            stateMachine.setDebugForceEntry(debugForce);
        }
        String instrument = alias != null ? alias : "unknown";
        velox.api.layer1.common.Log.warn(String.format(
                "%s alias=%s debugForceEntry=%s source=%s (virtual-only)",
                logPrefix("STATUS"),
                instrument,
                debugForce,
                source));
    }

    private void registerAddonPresence(String alias, boolean analyzer) {
        String key = (alias != null && !alias.trim().isEmpty()) ? alias.trim() : "unknown";
        int flag = analyzer ? ADDON_ANALYZER : ADDON_TRADING;
        int updated = ADDON_REGISTRY.compute(key, (k, v) -> (v == null ? 0 : v) | flag);
        if ((updated & (ADDON_TRADING | ADDON_ANALYZER)) == (ADDON_TRADING | ADDON_ANALYZER)) {
            velox.api.layer1.common.Log.warn(String.format(
                    "%s WARNING: Both analyzer and trading addons loaded for alias=%s. "
                            + "Analyzer is non-trading; trades only come from AsdAddon.",
                    logPrefix("STATUS"),
                    key));
        }
    }

    private void runParameterBindingSelfTest() {
        if (parameterSelfTestDone) {
            return;
        }
        parameterSelfTestDone = true;
        boolean ok = true;
        Class<?> cls = getClass();
        while (cls != null) {
            java.lang.reflect.Field[] fields = cls.getDeclaredFields();
            for (java.lang.reflect.Field field : fields) {
                if (field.isSynthetic()) {
                    continue;
                }
                if (field.getAnnotation(velox.api.layer1.simplified.Parameter.class) == null) {
                    continue;
                }
                int mods = field.getModifiers();
                boolean writable = !java.lang.reflect.Modifier.isStatic(mods)
                        && !java.lang.reflect.Modifier.isFinal(mods);
                boolean publicAccess = java.lang.reflect.Modifier.isPublic(mods);
                if (!writable || !publicAccess) {
                    ok = false;
                    velox.api.layer1.common.Log.error(String.format(
                            "%s ERROR: @Parameter field not writable (static/final or non-public): %s.%s",
                            logPrefix("CONFIG"),
                            cls.getSimpleName(),
                            field.getName()), (Throwable) null);
                }
            }
            cls = cls.getSuperclass();
        }
        if (!ok) {
            velox.api.layer1.common.Log.error(
                    logPrefix("CONFIG")
                            + " ERROR: Parameter binding self-test failed. Bookmap may not apply settings.",
                    (Throwable) null);
        }
    }

    private void logTradeGateSummary(String source, long nowNs, boolean force) {
        long now = nowNs > 0L ? nowNs : System.nanoTime();
        if (!force && lastTradeGateSummaryNs != 0L
                && now - lastTradeGateSummaryNs < TRADE_GATE_SUMMARY_INTERVAL_NS) {
            return;
        }
        lastTradeGateSummaryNs = now;

        boolean enabled = isEffectivelyEnabled();
        boolean smoke = SMOKE_TEST_MODE != null && SMOKE_TEST_MODE;
        boolean analyzerMode = isAnalyzerContext();
        boolean tradingSupported = tradingSupportedFlag;
        boolean debugForce = DEBUG_FORCE_ENTRY != null && DEBUG_FORCE_ENTRY;
        StrategyContext ctx = stateMachine;
        StrategyContext.RuntimeStatusSnapshot runtime = ctx != null ? ctx.runtimeStatusSnapshot(nowNs) : null;
        boolean tradingEnabled = runtime != null && runtime.tradingEnabled();
        boolean integrityHoldoff = runtime != null && runtime.integrityHoldoffActive();
        long integrityHoldoffMs = runtime != null ? runtime.integrityHoldoffRemainingMs() : 0L;
        String engineState = runtime != null && runtime.engineLifecycleState() != null
                ? runtime.engineLifecycleState().name()
                : "UNKNOWN";
        String positionState = runtime != null && runtime.positionExecutionState() != null
                ? runtime.positionExecutionState().name()
                : "UNKNOWN";
        boolean coreCanSend = runtime != null ? runtime.coreCanSendOrders() : (enabled && !smoke && !debugForce);
        boolean canSendOrders = coreCanSend && tradingSupported && !analyzerMode && tradingEnabled;
        String reason = determineTradeGateReason(enabled, smoke, analyzerMode, tradingSupported, engineState,
                integrityHoldoff, tradingEnabled, coreCanSend);

        StrategyContext.DecisionTelemetry telemetry = ctx != null ? ctx.decisionTelemetry() : null;
        StrategyContext.DecisionTelemetry.Reason lastGate = telemetry != null ? telemetry.lastReason() : null;
        StrategyContext.DecisionTelemetry.Reason lastRejectedReason = telemetry != null
                ? telemetry.lastRejectedSweepReason()
                : null;
        if (lastGate == StrategyContext.DecisionTelemetry.Reason.NONE) {
            lastGate = null;
        }
        if (lastRejectedReason == StrategyContext.DecisionTelemetry.Reason.NONE) {
            lastRejectedReason = null;
        }
        double lastAbsZ = telemetry != null ? telemetry.lastAbsorptionZ() : Double.NaN;
        double lastSweepZ = telemetry != null ? telemetry.lastSweepZ() : Double.NaN;
        int lastLevelsCleared = telemetry != null ? telemetry.lastLevelsCleared() : Integer.MIN_VALUE;
        long lastSweepRawDurationNs = telemetry != null ? telemetry.lastSweepRawDurationNs() : -1L;
        long lastSweepEffectiveDurationNs = telemetry != null ? telemetry.lastSweepEffectiveDurationNs() : -1L;
        long lastSweepWindowThresholdNs = telemetry != null ? telemetry.lastSweepWindowThresholdNs() : -1L;
        long lastSweepWindowGraceNs = telemetry != null ? telemetry.lastSweepWindowGraceNs() : 0L;
        int lastSweepReplaySparseBridges = telemetry != null ? telemetry.lastSweepReplaySparseBridgeCount() : 0;
        int lastSweepReplayAdjacentComposes = telemetry != null ? telemetry.lastSweepReplayAdjacentComposeCount() : 0;

        tradeGateSb.setLength(0);
        tradeGateSb.append(logPrefix("TRADE_GATE")).append(" TRADE GATE SUMMARY");
        tradeGateSb.append(" enabled=").append(enabled);
        tradeGateSb.append(" smokeTestMode=").append(smoke);
        tradeGateSb.append(" analyzerMode=").append(analyzerMode);
        tradeGateSb.append(" tradingSupported=").append(tradingSupported);
        tradeGateSb.append(" engineState=").append(engineState);
        tradeGateSb.append(" positionState=").append(positionState);
        tradeGateSb.append(" tradingEnabled=").append(tradingEnabled);
        tradeGateSb.append(" integrityHoldoffActive=").append(integrityHoldoff);
        tradeGateSb.append(" integrityHoldoffMs=").append(integrityHoldoffMs);
        tradeGateSb.append(" canSendOrders=").append(canSendOrders);
        tradeGateSb.append(" reason=").append(reason);
        tradeGateSb.append(" lastGate=").append(lastGate != null ? lastGate : "null");
        tradeGateSb.append(" lastRejectedReason=").append(lastRejectedReason != null ? lastRejectedReason : "null");
        tradeGateSb.append(" lastAbsZ=");
        appendNullableDouble(tradeGateSb, lastAbsZ);
        tradeGateSb.append(" lastSweepZ=");
        appendNullableDouble(tradeGateSb, lastSweepZ);
        tradeGateSb.append(" lastLevelsCleared=");
        appendNullableInt(tradeGateSb, lastLevelsCleared);
        tradeGateSb.append(" lastSweepRawDurationMs=");
        appendNullableLong(tradeGateSb, lastSweepRawDurationNs >= 0L ? lastSweepRawDurationNs / 1_000_000L : -1L);
        tradeGateSb.append(" lastSweepEffectiveDurationMs=");
        appendNullableLong(tradeGateSb,
                lastSweepEffectiveDurationNs >= 0L ? lastSweepEffectiveDurationNs / 1_000_000L : -1L);
        tradeGateSb.append(" lastSweepWindowLimitMs=");
        appendNullableLong(tradeGateSb,
                lastSweepWindowThresholdNs >= 0L ? (lastSweepWindowThresholdNs + lastSweepWindowGraceNs) / 1_000_000L : -1L);
        tradeGateSb.append(" lastSweepWindowGraceMs=");
        appendNullableLong(tradeGateSb, lastSweepWindowGraceNs > 0L ? lastSweepWindowGraceNs / 1_000_000L : -1L);
        tradeGateSb.append(" lastSweepReplaySparseBridges=");
        appendNullableInt(tradeGateSb, lastSweepReplaySparseBridges);
        tradeGateSb.append(" lastSweepReplayAdjacentComposes=");
        appendNullableInt(tradeGateSb, lastSweepReplayAdjacentComposes);
        tradeGateSb.append(" source=").append(source);
        if (ctx != null && lastGate == StrategyContext.DecisionTelemetry.Reason.BLOCKED_SWEEP_NOT_INTO_ABS) {
            String sweepBlockDebug = ctx.getLastSweepBlockDebug();
            if (sweepBlockDebug != null && !sweepBlockDebug.isEmpty()) {
                tradeGateSb.append(" | ").append(sweepBlockDebug);
            }
        }
        velox.api.layer1.common.Log.warn(tradeGateSb.toString());
    }

    private void captureTestOrderId(OrderInfoUpdate orderInfoUpdate) {
        if (!testOrderSent || testOrderOrderId != null || orderInfoUpdate == null) {
            return;
        }
        if (testOrderClientId == null) {
            return;
        }
        String clientId = orderInfoUpdate.clientId;
        if (clientId == null || !clientId.equals(testOrderClientId)) {
            return;
        }
        String orderId = orderInfoUpdate.orderId;
        if (orderId != null && !orderId.isEmpty()) {
            testOrderOrderId = orderId;
            velox.api.layer1.common.Log.warn(String.format(
                    "%s TEST_ORDER_ID_ASSIGNED orderId=%s clientId=%s",
                    logPrefix("STATUS"),
                    testOrderOrderId,
                    testOrderClientId));
        }
    }

    private void maybeHandleStartupTestOrder(Engine localEngine, long nowNs) {
        if (testOrderCancelSent) {
            return;
        }
        if (SEND_TEST_ORDER_ON_STARTUP == null || !SEND_TEST_ORDER_ON_STARTUP) {
            return;
        }
        if (localEngine == null) {
            return;
        }
        StrategyContext ctx = stateMachine;
        boolean enabled = isEffectivelyEnabled();
        boolean smoke = SMOKE_TEST_MODE != null && SMOKE_TEST_MODE;
        boolean analyzer = isAnalyzerContext();
        boolean debugForce = DEBUG_FORCE_ENTRY != null && DEBUG_FORCE_ENTRY;
        StrategyContext.RuntimeStatusSnapshot runtime = ctx != null ? ctx.runtimeStatusSnapshot(nowNs) : null;
        boolean tradingEnabled = runtime != null && runtime.tradingEnabled();
        boolean integrityHoldoff = runtime != null && runtime.integrityHoldoffActive();
        String engineState = runtime != null && runtime.engineLifecycleState() != null
                ? runtime.engineLifecycleState().name()
                : "UNKNOWN";
        boolean coreCanSend = runtime != null ? runtime.coreCanSendOrders() : (enabled && !smoke && !debugForce);
        boolean canSendOrders = enabled && !smoke && !analyzer && tradingSupportedFlag && tradingEnabled && coreCanSend;
        if (!canSendOrders) {
            if (!testOrderBlockedLogged) {
                String reason = determineTradeGateReason(enabled, smoke, analyzer, tradingSupportedFlag, engineState,
                        integrityHoldoff, tradingEnabled, coreCanSend);
                velox.api.layer1.common.Log.warn(String.format(
                        "%s TEST_ORDER_BLOCKED reason=%s enabled=%s smokeTestMode=%s analyzerMode=%s "
                                + "tradingSupported=%s engineState=%s tradingEnabled=%s integrityHoldoffActive=%s canSendOrders=%s",
                        logPrefix("STATUS"),
                        reason,
                        enabled,
                        smoke,
                        analyzer,
                        tradingSupportedFlag,
                        engineState,
                        tradingEnabled,
                        integrityHoldoff,
                        canSendOrders));
                testOrderBlockedLogged = true;
            }
            return;
        }
        ExecutionEngine.Gateway gateway = orderGateway;
        if (gateway == null) {
            return;
        }
        long now = nowNs > 0L ? nowNs : System.nanoTime();
        if (!testOrderSent) {
            int bestBid = localEngine.bestBid();
            int bestAsk = localEngine.bestAsk();
            int offset = TEST_ORDER_OFFSET_TICKS != null ? TEST_ORDER_OFFSET_TICKS : 5;
            if (offset < 1) {
                offset = 1;
            }
            boolean isBuy;
            int priceTicks;
            if (bestBid != Integer.MIN_VALUE && bestBid > offset) {
                isBuy = true;
                priceTicks = bestBid - offset;
            } else if (bestAsk != Integer.MAX_VALUE && bestAsk < Integer.MAX_VALUE - offset) {
                isBuy = false;
                priceTicks = bestAsk + offset;
            } else {
                return;
            }
            int qty = 1;
            testOrderClientId = "startup-test-" + instanceId;
            gateway.sendLimit(isBuy, priceTicks, qty, testOrderClientId);
            testOrderSent = true;
            testOrderSentNs = now;
            testOrderCancelAfterNs = now + TEST_ORDER_CANCEL_DELAY_NS;
            velox.api.layer1.common.Log.warn(String.format(
                    "%s TEST_ORDER_SENT orderId=%s side=%s priceTicks=%d qty=%d clientId=%s",
                    logPrefix("STATUS"),
                    testOrderOrderId != null ? testOrderOrderId : "pending",
                    isBuy ? "BUY" : "SELL",
                    priceTicks,
                    qty,
                    testOrderClientId));
        }
        if (testOrderSent && !testOrderCancelSent && now >= testOrderCancelAfterNs) {
            if (testOrderOrderId != null) {
                gateway.cancel(testOrderOrderId);
                velox.api.layer1.common.Log.warn(String.format(
                        "%s TEST_ORDER_CANCEL_SENT orderId=%s clientId=%s result=sent",
                        logPrefix("STATUS"),
                        testOrderOrderId,
                        testOrderClientId));
            } else {
                velox.api.layer1.common.Log.warn(String.format(
                        "%s TEST_ORDER_CANCEL_SKIPPED orderId=null clientId=%s result=missingOrderId",
                        logPrefix("STATUS"),
                        testOrderClientId));
            }
            testOrderCancelSent = true;
        }
    }

    private void logDiagnosticsIfNeeded(Engine localEngine) {
        if (DIAGNOSTICS_ENABLED == null || !DIAGNOSTICS_ENABLED) {
            return;
        }
        long nowNs = localEngine.now();
        if (nowNs <= 0L) {
            return; // Skip this diagnostics cycle; avoid mixing wall-clock into replay-sensitive logging.
        }
        if (lastDiagnosticsLogNs != 0L && nowNs - lastDiagnosticsLogNs < 1_000_000_000L) {
            return;
        }
        lastDiagnosticsLogNs = nowNs;
        StrategyContext ctx = stateMachine;
        StrategyContext.DecisionTelemetry telemetry = ctx != null ? ctx.decisionTelemetry() : null;
        String line = formatDiagnosticsLine(
                logPrefix("DIAG"),
                alias,
                Boolean.valueOf(isEffectivelyEnabled()),
                currentRuntimeTruth(null),
                ctx,
                localEngine,
                telemetry,
                nowNs);
        velox.api.layer1.common.Log.info(line);
    }

    static String formatDiagnosticsLine(String prefix,
            String alias,
            Boolean enabledFlag,
            RuntimeTruthSnapshot runtimeTruth,
            StrategyContext ctx,
            Engine localEngine,
            StrategyContext.DecisionTelemetry telemetry,
            long nowNs) {
        String instrument = alias != null ? alias : "unknown";
        boolean enabled = enabledFlag == null || enabledFlag;
        StrategyContext.RuntimeStatusSnapshot runtime = ctx != null ? ctx.runtimeStatusSnapshot(nowNs) : null;
        boolean tradingEnabled = runtime != null && runtime.tradingEnabled();
        boolean integrityHoldoff = runtime != null && runtime.integrityHoldoffActive();
        long integrityHoldoffMs = runtime != null ? runtime.integrityHoldoffRemainingMs() : 0L;
        String engineState = runtime != null && runtime.engineLifecycleState() != null
                ? runtime.engineLifecycleState().name()
                : "UNKNOWN";
        String positionState = runtime != null && runtime.positionExecutionState() != null
                ? runtime.positionExecutionState().name()
                : "UNKNOWN";
        String integrityState = runtime != null && runtime.integrityState() != null
                ? runtime.integrityState().name()
                : "UNKNOWN";
        int bookSize = localEngine != null ? localEngine.bookSize() : 0;

        long sweep = telemetry != null ? telemetry.sweepClusterEmitted() : 0L;
        long sweepInto = telemetry != null ? telemetry.sweepIntoAbsorption() : 0L;
        long armed = telemetry != null ? telemetry.fsmArmed() : 0L;
        long validated = telemetry != null ? telemetry.fsmValidated() : 0L;
        long fired = telemetry != null ? telemetry.fsmFired() : 0L;
        long sent = telemetry != null ? telemetry.orderSent() : 0L;
        long paperTrades = telemetry != null ? telemetry.paperTrades() : 0L;
        long paperEntryFills = telemetry != null ? telemetry.paperEntryFills() : 0L;
        long paperExitFills = telemetry != null ? telemetry.paperExitFills() : 0L;
        long paperEntryTimeouts = telemetry != null ? telemetry.paperEntryTimeouts() : 0L;
        double paperPnlTicks = telemetry != null ? telemetry.paperPnlTicksTotal() : 0.0;
        double paperPnlUsd = telemetry != null ? telemetry.paperPnlUsdTotal() : 0.0;
        long virtualOnlyIntegrity = telemetry != null ? telemetry.virtualOnlyDueToIntegrity() : 0L;
        String lastReason = telemetry != null ? String.valueOf(telemetry.lastReason()) : "NONE";
        String execMode = runtimeTruth != null ? runtimeTruth.execMode() : "LIVE";
        boolean replayDetected = runtimeTruth != null && runtimeTruth.replayDetected();
        boolean forceReplay = runtimeTruth != null && runtimeTruth.forceReplay();

        String topReasons = formatTopReasons(telemetry);
        StringBuilder sb = new StringBuilder(280);
        sb.append(prefix).append(" alias=").append(instrument)
                .append(" enabled=").append(enabled)
                .append(" engineState=").append(engineState)
                .append(" positionState=").append(positionState)
                .append(" tradingEnabled=").append(tradingEnabled)
                .append(" integrityHoldoffActive=").append(integrityHoldoff)
                .append(" integrityHoldoffMs=").append(integrityHoldoffMs)
                .append(" integrity=").append(integrityState)
                .append(" replayDetected=").append(replayDetected)
                .append(" forceReplay=").append(forceReplay)
                .append(" bookSize=").append(bookSize)
                .append(" sweep=").append(sweep)
                .append(" sweepInto=").append(sweepInto)
                .append(" armed=").append(armed)
                .append(" validated=").append(validated)
                .append(" fired=").append(fired)
                .append(" sent=").append(sent)
                .append(" execMode=").append(execMode)
                .append(" paperTrades=").append(paperTrades)
                .append(" paperEntryFills=").append(paperEntryFills)
                .append(" paperExitFills=").append(paperExitFills)
                .append(" paperPnlTicks=").append(String.format(java.util.Locale.US, "%.2f", paperPnlTicks))
                .append(" paperPnlUsd=").append(String.format(java.util.Locale.US, "%.2f", paperPnlUsd))
                .append(" virtualOnlyDueToIntegrity=").append(virtualOnlyIntegrity)
                .append(" top=").append(topReasons)
                .append(" last=").append(lastReason);
        if (ctx != null) {
            sb.append(" | ").append(ctx.getAbsorptionGateDebug(0L));
            if (telemetry != null
                    && telemetry.lastReason() == StrategyContext.DecisionTelemetry.Reason.BLOCKED_SWEEP_NOT_INTO_ABS) {
                String sweepBlockDebug = ctx.getLastSweepBlockDebug();
                if (sweepBlockDebug != null && !sweepBlockDebug.isEmpty()) {
                    sb.append(" | ").append(sweepBlockDebug);
                }
            } else if (telemetry != null
                    && (telemetry.lastReason() == StrategyContext.DecisionTelemetry.Reason.DIST_NONE
                    || telemetry.lastReason() == StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT
                    || telemetry.lastReason() == StrategyContext.DecisionTelemetry.Reason.DIST_CONF_LOW)) {
                String distDebug = ctx.getLastDistributionDebug();
                if (distDebug != null && !distDebug.isEmpty()) {
                    sb.append(" | ").append(distDebug);
                }
            }
        }
        return sb.toString();
    }

    static String determineTradeGateReason(boolean enabled,
            boolean smoke,
            boolean analyzerMode,
            boolean tradingSupported,
            String engineState,
            boolean integrityHoldoff,
            boolean tradingEnabled,
            boolean coreCanSend) {
        if (!enabled) {
            return "disabled";
        }
        if (smoke) {
            return "smokeTestMode";
        }
        if (analyzerMode) {
            return "analyzerMode";
        }
        if (!tradingSupported) {
            return "tradingNotSupported";
        }
        if (!"ACTIVE".equals(engineState)) {
            return "notActive";
        }
        if (integrityHoldoff) {
            return "integrityHoldoff";
        }
        if (!tradingEnabled) {
            return "dataNotOk";
        }
        if (!coreCanSend) {
            return "debugForceEntry";
        }
        return "ok";
    }

    static boolean shouldWarnIntegrityMismatch(String engineState,
            DataIntegrityFsm.State integrityState,
            boolean tradingEnabled,
            boolean integrityHoldoff) {
        return integrityState == DataIntegrityFsm.State.OK
                && "ACTIVE".equals(engineState)
                && !tradingEnabled
                && !integrityHoldoff;
    }

    private static String formatTopReasons(StrategyContext.DecisionTelemetry telemetry) {
        if (telemetry == null) {
            return "none";
        }
        String[] names = {
                "blockNoAbs", "blockSweepNotIntoAbs", "blockIntegrity", "blockCooldown", "blockRisk",
                "rejectMinLevels", "rejectZSweep", "rejectSweepWindow",
                "rejectGuardrail", "rejectPDir", "rejectPFill", "rejectRisk", "rejectArtifactFade",
                "rejectComposedFade", "rejectStrictFade", "rejectShortVacuum",
                "noDisplacement", "distNone", "distConfLow", "dataNotOk", "modelWarmup",
                "pDirLow", "pFillLow", "markoutGuardrail", "riskCap", "throttle", "rejectBreaker",
                "riskPositionLimit", "riskConsecLoss", "riskMaxTrades", "riskMaxRejects", "riskMaxDailyLoss"
        };
        long[] counts = {
                telemetry.blockedNoAbsorption(),
                telemetry.blockedSweepNotIntoAbs(),
                telemetry.blockedIntegrityNotOk(),
                telemetry.blockedInCooldown(),
                telemetry.blockedRiskHalt(),
                telemetry.rejectSweepMinLevels(),
                telemetry.rejectSweepZ(),
                telemetry.rejectSweepWindow(),
                telemetry.rejectGuardrail(),
                telemetry.rejectPDir(),
                telemetry.rejectPFill(),
                telemetry.rejectRisk(),
                telemetry.rejectArtifactFade(),
                telemetry.rejectComposedFade(),
                telemetry.rejectStrictFade(),
                telemetry.rejectShortVacuum(),
                telemetry.noDisplacement(),
                telemetry.distNone(),
                telemetry.distConfLow(),
                telemetry.dataNotOk(),
                telemetry.modelWarmup(),
                telemetry.pDirLow(),
                telemetry.pFillLow(),
                telemetry.markoutGuardrail(),
                telemetry.riskCap(),
                telemetry.throttle(),
                telemetry.rejectBreaker(),
                telemetry.riskPositionLimit(),
                telemetry.riskConsecutiveLoss(),
                telemetry.riskMaxTrades(),
                telemetry.riskMaxRejects(),
                telemetry.riskMaxDailyLoss()
        };
        int top1 = -1;
        int top2 = -1;
        int top3 = -1;
        for (int i = 0; i < counts.length; i++) {
            if (counts[i] <= 0) {
                continue;
            }
            if (top1 == -1 || counts[i] > counts[top1]) {
                top3 = top2;
                top2 = top1;
                top1 = i;
            } else if (top2 == -1 || counts[i] > counts[top2]) {
                top3 = top2;
                top2 = i;
            } else if (top3 == -1 || counts[i] > counts[top3]) {
                top3 = i;
            }
        }
        if (top1 == -1) {
            return "none";
        }
        StringBuilder sb = new StringBuilder(96);
        sb.append(names[top1]).append('=').append(counts[top1]);
        if (top2 != -1) {
            sb.append(',').append(names[top2]).append('=').append(counts[top2]);
        }
        if (top3 != -1) {
            sb.append(',').append(names[top3]).append('=').append(counts[top3]);
        }
        return sb.toString();
    }

    private void maybeLogNoTradesTriage(Engine localEngine,
            StrategyContext ctx,
            StrategyContext.DecisionTelemetry telemetry,
            long nowNs) {
        int intervalSec = NO_TRADES_TRIAGE_SEC != null ? NO_TRADES_TRIAGE_SEC : 60;
        if (intervalSec <= 0) {
            return;
        }
        if (nowNs <= 0L) {
            return; // Skip; avoid mixing wall-clock into replay-sensitive triage.
        }
        long intervalNs = intervalSec * 1_000_000_000L;
        if (lastNoTradesTriageNs != 0L && nowNs - lastNoTradesTriageNs < intervalNs) {
            return;
        }
        long ordersSent = telemetry != null ? telemetry.orderSent() : 0L;
        if (ordersSent > 0 || fillsSeen > 0) {
            lastNoTradesTriageNs = nowNs;
            return;
        }
        lastNoTradesTriageNs = nowNs;
        StrategyContext.RuntimeStatusSnapshot runtime = ctx != null ? ctx.runtimeStatusSnapshot(nowNs) : null;
        String integrityState = runtime != null && runtime.integrityState() != null
                ? runtime.integrityState().name()
                : "UNKNOWN";
        boolean integrityHoldoff = runtime != null && runtime.integrityHoldoffActive();
        long integrityHoldoffMs = runtime != null ? runtime.integrityHoldoffRemainingMs() : 0L;
        String fsmState = runtime != null && runtime.strategyFsmState() != null
                ? runtime.strategyFsmState().name()
                : "UNKNOWN";
        long lastDispatchNs = localEngine != null ? localEngine.lastDispatchNs() : 0L;
        long lastEventAgeMs = (nowNs > 0L && lastDispatchNs > 0L)
                ? Math.max(0L, (nowNs - lastDispatchNs) / 1_000_000L)
                : -1L;
        String topReason = topGateReason(telemetry);
        long armed = telemetry != null ? telemetry.fsmArmed() : 0L;
        long validated = telemetry != null ? telemetry.fsmValidated() : 0L;
        long fired = telemetry != null ? telemetry.fsmFired() : 0L;

        boolean forceReplayMode = ctx != null && ctx.isForceReplayMode();
        boolean enableMlInReplay = ctx != null && ctx.isEnableMlInReplay();
        boolean debugForceEntry = ctx != null && ctx.isDebugForceEntry();
        EngineConfig.ReplayValidationMode replayValidationMode = ctx != null ? ctx.getReplayValidationMode()
                : EngineConfig.ReplayValidationMode.FULL_FIDELITY;
        boolean bypassMl = debugForceEntry;
        boolean bypassSelectionMl = forceReplayMode
                && replayValidationMode == EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION;
        boolean mlReplayEffective = forceReplayMode && !bypassMl;

        noTradesSb.setLength(0);
        noTradesSb.append(logPrefix("TRIAGE")).append(" noTrades")
                .append(" integrity=").append(integrityState)
                .append(" integrityHoldoffActive=").append(integrityHoldoff)
                .append(" integrityHoldoffMs=").append(integrityHoldoffMs)
                .append(" fsm=").append(fsmState)
                .append(" lastEventAgeMs=").append(lastEventAgeMs)
                .append(" top=").append(topReason)
                .append(" armed=").append(armed)
                .append(" validated=").append(validated)
                .append(" firedAttempts=").append(fired)
                .append(" replayForce=").append(forceReplayMode)
                .append(" mlReplayConfig=").append(enableMlInReplay)
                .append(" mlReplayEffective=").append(mlReplayEffective)
                .append(" bypassMl=").append(bypassMl)
                .append(" replayValidationMode=").append(replayValidationMode)
                .append(" bypassSelectionMl=").append(bypassSelectionMl);
        if (replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY && mlReplayEffective
                && fired == 0L) {
            noTradesSb.append(" [ML thresholds may be blocking; try Replay validation mode=SIGNAL_VALIDATION(1) for analysis]");
        }
        velox.api.layer1.common.Log.info(noTradesSb.toString());
    }

    private void maybeLogNoTradesDiag(Engine localEngine,
            StrategyContext ctx,
            StrategyContext.DecisionTelemetry telemetry,
            long nowNs) {
        long sent = telemetry != null ? telemetry.orderSent() : 0L;
        if (sent > 0L) {
            return;
        }
        if (nowNs <= 0L) {
            return; // Skip; avoid mixing wall-clock into replay-sensitive NO_TRADES_DIAG.
        }
        if (lastNoTradesDiagNs != 0L && nowNs - lastNoTradesDiagNs < NO_TRADES_DIAG_INTERVAL_NS) {
            return;
        }
        lastNoTradesDiagNs = nowNs;

        double lastSweepZ = telemetry != null ? telemetry.lastSweepZ() : Double.NaN;
        int lastLevelsCleared = telemetry != null ? telemetry.lastLevelsCleared() : Integer.MIN_VALUE;
        long lastSweepRawDurationNs = telemetry != null ? telemetry.lastSweepRawDurationNs() : -1L;
        long lastSweepEffectiveDurationNs = telemetry != null ? telemetry.lastSweepEffectiveDurationNs() : -1L;
        long lastSweepWindowThresholdNs = telemetry != null ? telemetry.lastSweepWindowThresholdNs() : -1L;
        long lastSweepWindowGraceNs = telemetry != null ? telemetry.lastSweepWindowGraceNs() : 0L;
        int lastSweepReplaySparseBridges = telemetry != null ? telemetry.lastSweepReplaySparseBridgeCount() : 0;
        int lastSweepReplayAdjacentComposes = telemetry != null ? telemetry.lastSweepReplayAdjacentComposeCount() : 0;
        double lastAcceptedSweepZ = telemetry != null ? telemetry.lastAcceptedSweepZ() : Double.NaN;
        int lastAcceptedLevelsCleared = telemetry != null ? telemetry.lastAcceptedLevelsCleared() : Integer.MIN_VALUE;
        double lastRejectedSweepZ = telemetry != null ? telemetry.lastRejectedSweepZ() : Double.NaN;
        int lastRejectedLevelsCleared = telemetry != null ? telemetry.lastRejectedLevelsCleared() : Integer.MIN_VALUE;
        StrategyContext.DecisionTelemetry.Reason lastRejectedReason = telemetry != null
                ? telemetry.lastRejectedSweepReason()
                : null;
        double lastAbsZ = telemetry != null ? telemetry.lastAbsorptionZ() : Double.NaN;
        int lastAbsPrice = telemetry != null ? telemetry.lastAbsorptionPrice() : Integer.MIN_VALUE;
        byte lastSweepInto = telemetry != null ? telemetry.lastSweepIntoAbs() : -1;
        double maxZAbsSeen = telemetry != null ? telemetry.maxZAbsSeen() : Double.NaN;
        long maxAbsPersistMs = telemetry != null ? telemetry.maxAbsCandidatePersistMs() : -1L;
        int warmupSamples = telemetry != null ? telemetry.lastWarmupSamples() : -1;
        int warmupTotal = telemetry != null ? telemetry.lastWarmupTotal() : -1;
        double pDir = telemetry != null ? telemetry.lastPDir() : Double.NaN;
        double pFill = telemetry != null ? telemetry.lastPFill() : Double.NaN;
        EngineConfig.ReplayValidationMode replayValidationModeDiag = ctx != null ? ctx.getReplayValidationMode() : EngineConfig.ReplayValidationMode.FULL_FIDELITY;
        boolean forceReplayModeDiag = ctx != null && ctx.isForceReplayMode();
        boolean bypassSelectionMlDiag = forceReplayModeDiag && replayValidationModeDiag == EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION;
        boolean enableMlInReplayDiag = ctx != null && ctx.isEnableMlInReplay();
        boolean debugForceEntryDiag = ctx != null && ctx.isDebugForceEntry();
        boolean mlReplayEffectiveDiag = forceReplayModeDiag && !debugForceEntryDiag;
        double gammaDir = ctx != null ? ctx.getGammaDir() : Double.NaN;
        double gammaFill = ctx != null ? ctx.getGammaFill() : Double.NaN;
        long rejectPDirCount = telemetry != null ? telemetry.rejectPDir() : 0L;
        long rejectPFillCount = telemetry != null ? telemetry.rejectPFill() : 0L;
        RiskManager.RiskResult risk = telemetry != null ? telemetry.lastRiskResult() : null;
        RiskManager.RiskReason riskReason = telemetry != null ? telemetry.lastRiskReason() : RiskManager.RiskReason.NONE;
        StrategyContext.DecisionTelemetry.Reason lastGate = telemetry != null ? telemetry.lastReason() : null;
        if (lastGate == StrategyContext.DecisionTelemetry.Reason.NONE) {
            lastGate = null;
        }
        if (lastRejectedReason == StrategyContext.DecisionTelemetry.Reason.NONE) {
            lastRejectedReason = null;
        }
        StrategyContext.RuntimeStatusSnapshot runtime = ctx != null ? ctx.runtimeStatusSnapshot(nowNs) : null;
        StrategyContext.RiskStatusSnapshot riskSnapshot = ctx != null ? ctx.riskStatusSnapshot() : null;
        String dataState = runtime != null && runtime.integrityState() != null
                ? runtime.integrityState().name()
                : "null";
        boolean integrityHoldoff = runtime != null && runtime.integrityHoldoffActive();
        long integrityHoldoffMs = runtime != null ? runtime.integrityHoldoffRemainingMs() : 0L;
        ExecutionAdapter execDiag = ctx != null ? ctx.getExecutionAdapter() : null;
        long diagAcks = execDiag != null ? execDiag.getOrderAcks() : 0L;
        long diagCancels = execDiag != null ? execDiag.getOrderCancels() : 0L;
        long diagFills = execDiag != null ? execDiag.getOrderFills() : 0L;
        boolean diagActiveEntry = execDiag != null && execDiag.hasActiveEntry();
        boolean diagWorkingOrder = execDiag != null && execDiag.hasWorkingOrder();
        int diagActiveOco = execDiag != null ? execDiag.getActiveOcoPairs() : 0;
        long diagLastOrderNs = execDiag != null ? execDiag.getLastOrderActionTimestampNs() : 0L;

        noTradesDiagSb.setLength(0);
        noTradesDiagSb.append(logPrefix("NO_TRADES_DIAG")).append(" sentOrders=0");
        noTradesDiagSb.append(" execAcks=").append(diagAcks);
        noTradesDiagSb.append(" execCancels=").append(diagCancels);
        noTradesDiagSb.append(" execFills=").append(diagFills);
        noTradesDiagSb.append(" activeEntry=").append(diagActiveEntry);
        noTradesDiagSb.append(" workingOrder=").append(diagWorkingOrder);
        noTradesDiagSb.append(" activeOcoPairs=").append(diagActiveOco);
        noTradesDiagSb.append(" lastOrderActionNs=").append(diagLastOrderNs);
        noTradesDiagSb.append(" lastSweepZ=");
        appendNullableDouble(noTradesDiagSb, lastSweepZ);
        noTradesDiagSb.append(" lastLevelsCleared=");
        appendNullableInt(noTradesDiagSb, lastLevelsCleared);
        noTradesDiagSb.append(" lastSweepRawDurationMs=");
        appendNullableLong(noTradesDiagSb, lastSweepRawDurationNs >= 0L ? lastSweepRawDurationNs / 1_000_000L : -1L);
        noTradesDiagSb.append(" lastSweepEffectiveDurationMs=");
        appendNullableLong(noTradesDiagSb,
                lastSweepEffectiveDurationNs >= 0L ? lastSweepEffectiveDurationNs / 1_000_000L : -1L);
        noTradesDiagSb.append(" lastSweepWindowLimitMs=");
        appendNullableLong(noTradesDiagSb,
                lastSweepWindowThresholdNs >= 0L ? (lastSweepWindowThresholdNs + lastSweepWindowGraceNs) / 1_000_000L : -1L);
        noTradesDiagSb.append(" lastSweepWindowGraceMs=");
        appendNullableLong(noTradesDiagSb, lastSweepWindowGraceNs > 0L ? lastSweepWindowGraceNs / 1_000_000L : -1L);
        noTradesDiagSb.append(" lastSweepReplaySparseBridges=");
        appendNullableInt(noTradesDiagSb, lastSweepReplaySparseBridges);
        noTradesDiagSb.append(" lastSweepReplayAdjacentComposes=");
        appendNullableInt(noTradesDiagSb, lastSweepReplayAdjacentComposes);
        noTradesDiagSb.append(" lastAcceptedSweepZ=");
        appendNullableDouble(noTradesDiagSb, lastAcceptedSweepZ);
        noTradesDiagSb.append(" lastAcceptedLevelsCleared=");
        appendNullableInt(noTradesDiagSb, lastAcceptedLevelsCleared);
        noTradesDiagSb.append(" lastRejectedSweepZ=");
        appendNullableDouble(noTradesDiagSb, lastRejectedSweepZ);
        noTradesDiagSb.append(" lastRejectedLevelsCleared=");
        appendNullableInt(noTradesDiagSb, lastRejectedLevelsCleared);
        noTradesDiagSb.append(" lastRejectedReason=").append(lastRejectedReason != null ? lastRejectedReason : "null");
        noTradesDiagSb.append(" lastAbsZ=");
        appendNullableDouble(noTradesDiagSb, lastAbsZ);
        noTradesDiagSb.append(" lastAbsPrice=");
        appendNullableInt(noTradesDiagSb, lastAbsPrice);
        noTradesDiagSb.append(" isSweepIntoAbs=");
        appendNullableBool(noTradesDiagSb, lastSweepInto);
        noTradesDiagSb.append(" maxZAbsSeen=");
        appendNullableDouble(noTradesDiagSb, maxZAbsSeen);
        noTradesDiagSb.append(" maxAbsCandidatePersistMs=");
        appendNullableLong(noTradesDiagSb, maxAbsPersistMs);
        noTradesDiagSb.append(" warmupSamples=");
        if (warmupSamples < 0) {
            noTradesDiagSb.append("null");
        } else {
            noTradesDiagSb.append(warmupSamples);
            if (warmupTotal >= 0) {
                noTradesDiagSb.append('/').append(warmupTotal);
            }
        }
        noTradesDiagSb.append(" votCache=").append(VotTracker.cacheSize());
        noTradesDiagSb.append(" votCacheKeys=").append(VotTracker.cacheKeys());
        noTradesDiagSb.append(" replayMode=").append(replayValidationModeDiag);
        noTradesDiagSb.append(" bypassSelectionMl=").append(bypassSelectionMlDiag);
        noTradesDiagSb.append(" mlReplayConfig=").append(enableMlInReplayDiag);
        noTradesDiagSb.append(" mlReplayEffective=").append(mlReplayEffectiveDiag);
        noTradesDiagSb.append(" bypassMl=").append(debugForceEntryDiag);
        noTradesDiagSb.append(" pDir=");
        appendNullableDouble(noTradesDiagSb, pDir);
        noTradesDiagSb.append(" gammaDir=");
        appendNullableDouble(noTradesDiagSb, gammaDir);
        noTradesDiagSb.append(" pFill=");
        appendNullableDouble(noTradesDiagSb, pFill);
        noTradesDiagSb.append(" gammaFill=");
        appendNullableDouble(noTradesDiagSb, gammaFill);
        noTradesDiagSb.append(" rejectPDir=").append(rejectPDirCount);
        noTradesDiagSb.append(" rejectPFill=").append(rejectPFillCount);
        noTradesDiagSb.append(" risk=");
        noTradesDiagSb.append(risk != null ? risk : "null");
        noTradesDiagSb.append(" riskReason=").append(riskReason != null ? riskReason : RiskManager.RiskReason.NONE);
        noTradesDiagSb.append(" riskInventory=").append(riskSnapshot != null ? riskSnapshot.currentInventory() : 0);
        noTradesDiagSb.append(" riskConsecLosses=");
        noTradesDiagSb.append(riskSnapshot != null ? riskSnapshot.consecutiveLosses() : 0);
        noTradesDiagSb.append('/');
        noTradesDiagSb.append(riskSnapshot != null ? riskSnapshot.maxConsecutiveLosses() : 0);
        noTradesDiagSb.append(" riskTradesWindow=");
        noTradesDiagSb.append(riskSnapshot != null ? riskSnapshot.windowTrades() : 0);
        noTradesDiagSb.append('/');
        noTradesDiagSb.append(riskSnapshot != null ? riskSnapshot.maxTradesPerWindow() : 0);
        noTradesDiagSb.append(" riskRejectsWindow=");
        noTradesDiagSb.append(riskSnapshot != null ? riskSnapshot.windowRejections() : 0);
        noTradesDiagSb.append('/');
        noTradesDiagSb.append(riskSnapshot != null ? riskSnapshot.maxRejectsPerWindow() : 0);
        noTradesDiagSb.append(" riskSessionPnl=");
        noTradesDiagSb.append(String.format(java.util.Locale.US, "%.2f",
                riskSnapshot != null ? riskSnapshot.cumulativeSessionPnl() : 0.0));
        noTradesDiagSb.append(" dataState=").append(dataState);
        noTradesDiagSb.append(" integrityHoldoffActive=").append(integrityHoldoff);
        noTradesDiagSb.append(" integrityHoldoffMs=").append(integrityHoldoffMs);
        String lastIntegrityTransition = telemetry != null ? telemetry.lastIntegrityTransition() : null;
        if (lastIntegrityTransition != null && !lastIntegrityTransition.isEmpty()) {
            noTradesDiagSb.append(" lastIntegrityTransition=").append(lastIntegrityTransition);
        }
        noTradesDiagSb.append(" lastGate=").append(lastGate != null ? lastGate : "null");
        // Absorption z-score flow: lastNextZAbs = raw candidate zAbs from detector (confirm scale vs zAbsMin; if never > ~1.2, threshold may be wrong scale).
        if (localEngine != null) {
            noTradesDiagSb.append(" absUpdCalls=").append(localEngine.debugAbsUpdateCalls());
            noTradesDiagSb.append(" zUpd=").append(localEngine.debugAbsZUpdatedCount());
            noTradesDiagSb.append(" lastNextZAbs=");
            appendNullableDouble(noTradesDiagSb, localEngine.debugAbsLastNextZAbs());
        }
        // Add depth trade debug stats
        if (localEngine != null) {
            noTradesDiagSb.append(" depthTrade=").append(localEngine.getDepthTradeDebugStats());
        }
        // Add signal quality summary with P_dir/P_fill histograms
        if (telemetry != null && telemetry.pDirSampleCount() > 0) {
            noTradesDiagSb.append(" ").append(telemetry.pDirHistogramString());
            noTradesDiagSb.append(" pDirMean=");
            appendNullableDouble(noTradesDiagSb, telemetry.pDirMean());
        }
        if (telemetry != null && telemetry.pFillSampleCount() > 0) {
            noTradesDiagSb.append(" ").append(telemetry.pFillHistogramString());
            noTradesDiagSb.append(" pFillMean=");
            appendNullableDouble(noTradesDiagSb, telemetry.pFillMean());
        }
        if (telemetry != null) {
            noTradesDiagSb.append(" strictPathSummary=").append(telemetry.strictPathSummary());
        }
        if (ctx != null && lastGate == StrategyContext.DecisionTelemetry.Reason.BLOCKED_SWEEP_NOT_INTO_ABS) {
            String sweepBlockDebug = ctx.getLastSweepBlockDebug();
            if (sweepBlockDebug != null && !sweepBlockDebug.isEmpty()) {
                noTradesDiagSb.append(" ").append(sweepBlockDebug);
            }
        } else if (ctx != null && (lastGate == StrategyContext.DecisionTelemetry.Reason.DIST_NONE
                || lastGate == StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT
                || lastGate == StrategyContext.DecisionTelemetry.Reason.DIST_CONF_LOW)) {
            String distDebug = ctx.getLastDistributionDebug();
            if (distDebug != null && !distDebug.isEmpty()) {
                noTradesDiagSb.append(" ").append(distDebug);
            }
        }
        velox.api.layer1.common.Log.info(noTradesDiagSb.toString());
    }

    private static void appendNullableDouble(StringBuilder sb, double value) {
        if (Double.isNaN(value)) {
            sb.append("null");
        } else {
            sb.append(value);
        }
    }

    private static void appendNullableInt(StringBuilder sb, int value) {
        if (value == Integer.MIN_VALUE) {
            sb.append("null");
        } else {
            sb.append(value);
        }
    }

    private static void appendNullableLong(StringBuilder sb, long value) {
        if (value < 0L) {
            sb.append("null");
        } else {
            sb.append(value);
        }
    }

    private static void appendNullableBool(StringBuilder sb, byte value) {
        if (value < 0) {
            sb.append("null");
        } else {
            sb.append(value == 1 ? "true" : "false");
        }
    }

    private static String topGateReason(StrategyContext.DecisionTelemetry telemetry) {
        if (telemetry == null) {
            return "none";
        }
        long topCount = 0L;
        String topName = "none";

        long count = telemetry.blockedNoAbsorption();
        if (count > topCount) {
            topCount = count;
            topName = "blockNoAbs";
        }
        count = telemetry.blockedSweepNotIntoAbs();
        if (count > topCount) {
            topCount = count;
            topName = "blockSweepNotIntoAbs";
        }
        count = telemetry.blockedIntegrityNotOk();
        if (count > topCount) {
            topCount = count;
            topName = "blockIntegrity";
        }
        count = telemetry.blockedInCooldown();
        if (count > topCount) {
            topCount = count;
            topName = "blockCooldown";
        }
        count = telemetry.blockedRiskHalt();
        if (count > topCount) {
            topCount = count;
            topName = "blockRisk";
        }
        count = telemetry.rejectSweepMinLevels();
        if (count > topCount) {
            topCount = count;
            topName = "rejectMinLevels";
        }
        count = telemetry.rejectSweepZ();
        if (count > topCount) {
            topCount = count;
            topName = "rejectZSweep";
        }
        count = telemetry.rejectSweepWindow();
        if (count > topCount) {
            topCount = count;
            topName = "rejectSweepWindow";
        }
        count = telemetry.rejectGuardrail();
        if (count > topCount) {
            topCount = count;
            topName = "rejectGuardrail";
        }
        count = telemetry.rejectPDir();
        if (count > topCount) {
            topCount = count;
            topName = "rejectPDir";
        }
        count = telemetry.rejectPFill();
        if (count > topCount) {
            topCount = count;
            topName = "rejectPFill";
        }
        count = telemetry.rejectRisk();
        if (count > topCount) {
            topCount = count;
            topName = "rejectRisk";
        }
        count = telemetry.rejectArtifactFade();
        if (count > topCount) {
            topCount = count;
            topName = "rejectArtifactFade";
        }
        count = telemetry.rejectComposedFade();
        if (count > topCount) {
            topCount = count;
            topName = "rejectComposedFade";
        }
        count = telemetry.rejectStrictFade();
        if (count > topCount) {
            topCount = count;
            topName = "rejectStrictFade";
        }
        count = telemetry.rejectShortVacuum();
        if (count > topCount) {
            topCount = count;
            topName = "rejectShortVacuum";
        }
        count = telemetry.noDisplacement();
        if (count > topCount) {
            topCount = count;
            topName = "noDisplacement";
        }
        count = telemetry.distNone();
        if (count > topCount) {
            topCount = count;
            topName = "distNone";
        }
        count = telemetry.distConfLow();
        if (count > topCount) {
            topCount = count;
            topName = "distConfLow";
        }
        count = telemetry.dataNotOk();
        if (count > topCount) {
            topCount = count;
            topName = "dataNotOk";
        }
        count = telemetry.modelWarmup();
        if (count > topCount) {
            topCount = count;
            topName = "modelWarmup";
        }
        count = telemetry.pDirLow();
        if (count > topCount) {
            topCount = count;
            topName = "pDirLow";
        }
        count = telemetry.pFillLow();
        if (count > topCount) {
            topCount = count;
            topName = "pFillLow";
        }
        count = telemetry.markoutGuardrail();
        if (count > topCount) {
            topCount = count;
            topName = "markoutGuardrail";
        }
        count = telemetry.riskCap();
        if (count > topCount) {
            topCount = count;
            topName = "riskCap";
        }
        count = telemetry.throttle();
        if (count > topCount) {
            topCount = count;
            topName = "throttle";
        }
        count = telemetry.rejectBreaker();
        if (count > topCount) {
            topCount = count;
            topName = "rejectBreaker";
        }

        return topCount > 0L ? topName + "=" + topCount : "none";
    }

    private static boolean readBoolean(String propKey, String envKey, Boolean fallback, boolean defaultValue) {
        String raw = firstNonEmpty(System.getProperty(propKey), System.getenv(envKey));
        if (raw != null) {
            return parseBoolean(raw);
        }
        if (fallback != null) {
            return fallback;
        }
        return defaultValue;
    }

    private static int readInt(String propKey, String envKey, Integer fallback) {
        String raw = firstNonEmpty(System.getProperty(propKey), System.getenv(envKey));
        Integer parsed = parseInt(raw);
        if (parsed != null) {
            return parsed;
        }
        return fallback != null ? fallback : 0;
    }

    private static String readString(String propKey, String envKey, String fallback) {
        String raw = firstNonEmpty(System.getProperty(propKey), System.getenv(envKey));
        if (raw != null) {
            return raw;
        }
        return (fallback != null && !fallback.trim().isEmpty()) ? fallback.trim() : null;
    }

    private EngineConfig.IcebergReloadMode parseIcebergReloadMode(String raw) {
        if (raw == null) {
            return null;
        }
        String normalized = raw.trim();
        if (normalized.isEmpty()) {
            return null;
        }
        try {
            return EngineConfig.IcebergReloadMode.valueOf(normalized.toUpperCase());
        } catch (IllegalArgumentException ex) {
            velox.api.layer1.common.Log.warn(String.format(
                    "%s Unknown Iceberg reload mode '%s' (expected REPLACE_ONLY, CANCEL_ADD_ONLY, AUTO)",
                    logPrefix("CONFIG"),
                    normalized));
            return null;
        }
    }

    private EngineConfig.AbsorptionMode parseAbsorptionMode(String raw) {
        if (raw == null) {
            return null;
        }
        String normalized = raw.trim();
        if (normalized.isEmpty()) {
            return null;
        }
        String upper = normalized.toUpperCase(Locale.ROOT);
        if ("ICEBERG".equals(upper)) {
            upper = "ICEBERG_RELOAD";
        } else if ("DEPTH_TRADE".equals(upper) || "DEPTHVS_TRADE".equals(upper) || "DEPTH_VS_TRADE".equals(upper)
                || "DEPTH_TRADES".equals(upper)) {
            upper = "DEPTH_TRADE";
        }
        try {
            return EngineConfig.AbsorptionMode.valueOf(upper);
        } catch (IllegalArgumentException ex) {
            velox.api.layer1.common.Log.warn(String.format(
                    "%s Unknown absorption mode '%s' (expected ICEBERG_RELOAD, DEPTH_TRADE, AUTO)",
                    logPrefix("CONFIG"),
                    normalized));
            return null;
        }
    }

    private static Integer parseInt(String raw) {
        if (raw == null) {
            return null;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static boolean parseBoolean(String raw) {
        if (raw == null) {
            return false;
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        return "true".equals(normalized) || "1".equals(normalized) || "yes".equals(normalized)
                || "y".equals(normalized);
    }

    private static String firstNonEmpty(String first, String second) {
        if (first != null && !first.trim().isEmpty()) {
            return first.trim();
        }
        if (second != null && !second.trim().isEmpty()) {
            return second.trim();
        }
        return null;
    }

    static void ensureCaptureDirectory(String capturePath) {
        try {
            Path path = Path.of(capturePath);
            Path parent = path.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
        } catch (Exception ignored) {
        }
    }

    static String normalizeCapturePath(String capturePath) {
        if (capturePath == null || capturePath.isEmpty()) {
            return capturePath;
        }
        return resolveCapturePath(capturePath,
                System.getProperty("os.name"),
                System.getProperty("user.home"),
                System.getenv("APPDATA"),
                System.getenv("XDG_DATA_HOME"))
                        .toString();
    }

    static Path resolveCapturePath(String capturePath,
            String osName,
            String userHome,
            String appData,
            String xdgDataHome) {
        Path configured = Path.of(capturePath);
        if (configured.isAbsolute()) {
            return configured.normalize();
        }
        return captureBaseDirectory(osName, userHome, appData, xdgDataHome)
                .resolve(configured)
                .normalize();
    }

    static Path captureBaseDirectory(String osName, String userHome, String appData, String xdgDataHome) {
        if (userHome == null || userHome.isBlank()) {
            return Path.of(".").toAbsolutePath().normalize();
        }
        String normalizedOs = osName == null ? "" : osName.toLowerCase(Locale.ROOT);
        if (normalizedOs.contains("mac")) {
            return Path.of(userHome, "Library", "Application Support", "Bookmap");
        }
        if (normalizedOs.contains("win") && appData != null && !appData.isBlank()) {
            return Path.of(appData, "Bookmap");
        }
        if (xdgDataHome != null && !xdgDataHome.isBlank()) {
            return Path.of(xdgDataHome, "Bookmap");
        }
        return Path.of(userHome, ".local", "share", "Bookmap");
    }

    private String defaultCapturePath() {
        String symbol = alias != null ? alias : "unknown";
        String safeSymbol = symbol.replaceAll("[^A-Za-z0-9._-]", "_");
        String date = LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE);
        return normalizeCapturePath(Path.of("captures", safeSymbol + "-" + date + ".bin").toString());
    }

    public StrategyContext getStateMachine() {
        return stateMachine;
    }

    // P0.4: Expose engine for replay metrics access
    public Engine getEngine() {
        return engine;
    }

    private void logIntegrityTransitionIfNeeded(Engine localEngine) {
        com.asd.v12_2.core.integrity.DataIntegrityFsm.State state = localEngine.integrityState();
        if (state == null) {
            return;
        }
        if (lastIntegrityState == null) {
            lastIntegrityState = state;
            return;
        }
        if (state == lastIntegrityState) {
            return;
        }
        long nowNs = localEngine.now();
        if (nowNs <= 0L) {
            nowNs = System.nanoTime();
        }
        boolean includeCounters = nowNs - lastIntegrityCountersLogNs >= 1_000_000_000L;
        if (includeCounters) {
            lastIntegrityCountersLogNs = nowNs;
            velox.api.layer1.common.Log.info(String.format(
                    "%s %s->%s reason=%s "
                            + "orphanCount=%d seqGapCount=%d overflowCount=%d negativeSizeCount=%d "
                            + "liquidityMismatchCount=%d crossedCount=%d crossedTotalCount=%d "
                            + "timestampJitterCount=%d softAnomalies=%d hardAnomalies=%d",
                    logPrefix("INTEGRITY"),
                    lastIntegrityState,
                    state,
                    localEngine.integrityLastReason(),
                    localEngine.integrityOrphanCount(),
                    localEngine.integritySeqGapCount(),
                    localEngine.integrityOverflowCount(),
                    localEngine.integrityNegativeSizeCount(),
                    localEngine.integrityLiquidityMismatchCount(),
                    localEngine.integrityCrossedCount(),
                    localEngine.integrityCrossedTotalCount(),
                    localEngine.integrityTimestampJitterCount(),
                    localEngine.integritySoftAnomalyCount(),
                    localEngine.integrityHardAnomalyCount()));
        } else {
            velox.api.layer1.common.Log.info(String.format(
                    "%s %s->%s reason=%s",
                    logPrefix("INTEGRITY"),
                    lastIntegrityState,
                    state,
                    localEngine.integrityLastReason()));
        }
        lastIntegrityState = state;
    }

    private void requestReload() {
        requestReload(ReloadRequestMode.AUTO_REBUILD);
    }

    private void requestReload(ReloadRequestMode requestMode) {
        String source = requestMode == ReloadRequestMode.APPLY_AND_RELOAD
                ? "manual-apply-reload"
                : "integrity-auto-rebuild";
        com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason reason = requestMode == ReloadRequestMode.AUTO_REBUILD
                ? currentAutoRebuildReason()
                : currentIntegrityReason();
        if (requestMode == ReloadRequestMode.AUTO_REBUILD
                && (reason == null || !reason.isValidAutoRebuildReason())) {
            return;
        }
        requestReload(requestMode, reason, clock != null ? clock.getAsLong() : System.nanoTime(), source);
    }

    private void requestReload(ReloadRequestMode requestMode,
            com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason integrityReason,
            long localTs,
            String source) {
        updatePendingStartupOnlyFields(captureRequestedValues());
        com.asd.v12_2.core.integrity.DataIntegrityFsm.State integrityState = null;
        Engine localEngine = engine;
        if (localEngine != null) {
            integrityState = localEngine.integrityState();
            if (integrityReason == null) {
                integrityReason = localEngine.integrityLastReason();
            }
        } else if (stateMachine != null && stateMachine.getIntegrityFsm() != null) {
            integrityState = stateMachine.getIntegrityFsm().state();
            if (integrityReason == null) {
                integrityReason = stateMachine.getIntegrityFsm().lastReason();
            }
        }
        com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason safeReason =
                integrityReason != null ? integrityReason : com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
        if (localTs <= 0L) {
            localTs = clock != null ? clock.getAsLong() : System.nanoTime();
        }
        ReloadRequestMode effectiveRequestMode = requestMode != null ? requestMode : ReloadRequestMode.AUTO_REBUILD;
        if (effectiveRequestMode == ReloadRequestMode.APPLY_AND_RELOAD
                && (reloadRequested.get() || reloadCompletionPending || replayResyncActive || resyncStartEmitted)) {
            velox.api.layer1.common.Log.info(String.format(
                    "%s alias=%s requestMode=%s reasonClass=%s reason=%s burstKey=%s rebuildEpoch=%d inFlight=%s suppressionDecision=already_in_progress",
                    logPrefix("RELOAD_SKIPPED_ALREADY_IN_PROGRESS"),
                    alias != null ? alias : "unknown",
                    effectiveRequestMode,
                    "MANUAL",
                    effectiveRequestMode.name(),
                    "manual",
                    rebuildEpoch,
                    true));
            return;
        }
        if (effectiveRequestMode == ReloadRequestMode.AUTO_REBUILD) {
            if (!handleAutoRebuildRequest(safeReason, localTs, source)) {
                return;
            }
        } else {
            pendingReloadSource = source;
            pendingReloadReasonClass = "MANUAL";
            pendingReloadReason = effectiveRequestMode.name();
            pendingAutoRebuildBurstFamily = "";
            pendingAutoRebuildBurstKey = "manual";
            pendingAutoRebuildEpoch = rebuildEpoch;
            pendingAutoRebuildReason = com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
        }
        reloadRequestMode = effectiveRequestMode;
        reloadRequestedLocalTs = localTs;
        reloadRequested.set(true);
    }

    private com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason currentIntegrityReason() {
        Engine localEngine = engine;
        if (localEngine != null && localEngine.integrityLastReason() != null) {
            return localEngine.integrityLastReason();
        }
        if (stateMachine != null && stateMachine.getIntegrityFsm() != null && stateMachine.getIntegrityFsm().lastReason() != null) {
            return stateMachine.getIntegrityFsm().lastReason();
        }
        return com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
    }

    private com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason currentAutoRebuildReason() {
        Engine localEngine = engine;
        if (localEngine != null && localEngine.integrityAutoRebuildReason() != null) {
            return localEngine.integrityAutoRebuildReason();
        }
        if (stateMachine != null && stateMachine.getIntegrityFsm() != null
                && stateMachine.getIntegrityFsm().autoRebuildEligibilityReason() != null) {
            return stateMachine.getIntegrityFsm().autoRebuildEligibilityReason();
        }
        return com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
    }

    private boolean handleAutoRebuildRequest(com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason integrityReason,
            long localTs,
            String source) {
        com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason safeReason = integrityReason != null
                ? integrityReason
                : com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
        RuntimeTruthSnapshot runtimeTruth = currentRuntimeTruth(null);
        boolean replayAutoRebuild = runtimeTruth.replayDetected() || runtimeTruth.forceReplay();
        boolean hardFaultReason = replayAutoRebuild && isHardFaultAutoRebuildReason(safeReason);
        if (!safeReason.isValidAutoRebuildReason()) {
            synchronized (autoRebuildGovernorLock) {
                autoRebuildRejectedInvalidReasonCount++;
            }
            velox.api.layer1.common.Log.warn(String.format(
                    "%s alias=%s requestMode=%s reasonClass=%s reason=%s burstKey=%s rebuildEpoch=%d inFlight=%s suppressionDecision=invalid_reason",
                    logPrefix("REBUILD_REQUEST_REJECTED_INVALID_REASON"),
                    alias != null ? alias : "unknown",
                    ReloadRequestMode.AUTO_REBUILD,
                    safeReason.rebuildDedupClass(),
                    safeReason,
                    "invalid",
                    rebuildEpoch,
                    reloadRequested.get() || reloadCompletionPending || replayResyncActive || resyncStartEmitted));
            return false;
        }
        String burstFamily = buildAutoRebuildBurstFamily(alias, ReloadRequestMode.AUTO_REBUILD, safeReason, replaySessionGeneration);
        synchronized (autoRebuildGovernorLock) {
            AutoRebuildGovernorState state = autoRebuildGovernorStates.computeIfAbsent(
                    burstFamily,
                    ignored -> new AutoRebuildGovernorState());
            long candidateEpoch = rebuildEpoch + 1L;
            String candidateBurstKey = buildAutoRebuildBurstKey(burstFamily, candidateEpoch);
            boolean inFlight = reloadRequested.get() || reloadCompletionPending || replayResyncActive || resyncStartEmitted;
            if (hardFaultReason && autoRebuildHardFaultEffectiveCount >= replayHardFaultRebuildBudget) {
                replayHardFaultBudgetExhausted = true;
                autoRebuildSuppressedBudgetExhaustedCount++;
                if (localTs - state.lastSuppressedDuplicateLogNs >= AUTO_REBUILD_SUPPRESSION_LOG_WINDOW_NS) {
                    logAutoRebuildLifecycle(
                            "AUTO_REBUILD_SUPPRESSED_BUDGET_EXHAUSTED",
                            safeReason,
                            source,
                            candidateBurstKey,
                            candidateEpoch,
                            inFlight,
                            "hard_fault_budget_exhausted",
                            1);
                    state.lastSuppressedDuplicateLogNs = localTs;
                }
                return false;
            }
            if (autoRebuildEffectiveCount >= replayRecoveryRebuildBudget) {
                replayRecoveryBudgetExhausted = true;
                autoRebuildSuppressedBudgetExhaustedCount++;
                if (localTs - state.lastSuppressedDuplicateLogNs >= AUTO_REBUILD_SUPPRESSION_LOG_WINDOW_NS) {
                    logAutoRebuildLifecycle(
                            "AUTO_REBUILD_SUPPRESSED_BUDGET_EXHAUSTED",
                            safeReason,
                            source,
                            candidateBurstKey,
                            candidateEpoch,
                            inFlight,
                            "budget_exhausted",
                            1);
                    state.lastSuppressedDuplicateLogNs = localTs;
                }
                return false;
            }
            if (inFlight) {
                autoRebuildSuppressedInProgressCount++;
                state.suppressedInProgressBurstCount++;
                if (localTs - state.lastSuppressedInProgressLogNs >= AUTO_REBUILD_SUPPRESSION_LOG_WINDOW_NS) {
                    logAutoRebuildLifecycle(
                            "AUTO_REBUILD_SUPPRESSED_IN_PROGRESS",
                            safeReason,
                            source,
                            activeAutoRebuildBurstKey.isEmpty() ? candidateBurstKey : activeAutoRebuildBurstKey,
                            activeAutoRebuildEpoch != 0L ? activeAutoRebuildEpoch : rebuildEpoch,
                            true,
                            "in_progress",
                            state.suppressedInProgressBurstCount);
                    state.lastSuppressedInProgressLogNs = localTs;
                    state.suppressedInProgressBurstCount = 0;
                }
                return false;
            }
            if (state.lastAllowedNs > 0L && localTs - state.lastAllowedNs < AUTO_REBUILD_DEDUPE_WINDOW_NS) {
                autoRebuildSuppressedDuplicateCount++;
                state.suppressedDuplicateBurstCount++;
                if (localTs - state.lastSuppressedDuplicateLogNs >= AUTO_REBUILD_SUPPRESSION_LOG_WINDOW_NS) {
                    logAutoRebuildLifecycle(
                            "AUTO_REBUILD_SUPPRESSED_DUPLICATE",
                            safeReason,
                            source,
                            candidateBurstKey,
                            candidateEpoch,
                            false,
                            "duplicate_window",
                            state.suppressedDuplicateBurstCount);
                    state.lastSuppressedDuplicateLogNs = localTs;
                    state.suppressedDuplicateBurstCount = 0;
                }
                return false;
            }
            boolean sameFamilyCoolingDown = state.lastCompletedNs > 0L
                    && localTs - state.lastCompletedNs < AUTO_REBUILD_COMPLETION_COOLDOWN_NS;
            if (sameFamilyCoolingDown) {
                autoRebuildSuppressedDuplicateCount++;
                state.suppressedDuplicateBurstCount++;
                if (localTs - state.lastSuppressedDuplicateLogNs >= AUTO_REBUILD_SUPPRESSION_LOG_WINDOW_NS) {
                    logAutoRebuildLifecycle(
                            "AUTO_REBUILD_SUPPRESSED_DUPLICATE",
                            safeReason,
                            source,
                            candidateBurstKey,
                            candidateEpoch,
                            false,
                            "post_completion_cooldown",
                            state.suppressedDuplicateBurstCount);
                    state.lastSuppressedDuplicateLogNs = localTs;
                    state.suppressedDuplicateBurstCount = 0;
                }
                return false;
            }
            boolean allowedByCooldown = state.lastCompletedNs > 0L
                    && localTs - state.lastCompletedNs >= AUTO_REBUILD_COMPLETION_COOLDOWN_NS;
            boolean allowedByEscalation = lastCompletedAutoRebuildNs > 0L
                    && localTs - lastCompletedAutoRebuildNs < AUTO_REBUILD_COMPLETION_COOLDOWN_NS
                    && !burstFamily.equals(lastCompletedAutoRebuildBurstFamily)
                    && safeReason.isMaterialRebuildEscalationOver(lastCompletedAutoRebuildReason);
            if (allowedByCooldown) {
                autoRebuildAllowedAfterCooldownCount++;
                logAutoRebuildLifecycle(
                        "AUTO_REBUILD_ALLOWED_AFTER_COOLDOWN",
                        safeReason,
                        source,
                        candidateBurstKey,
                        candidateEpoch,
                        false,
                        "cooldown_expired",
                        0);
            } else if (allowedByEscalation) {
                autoRebuildAllowedReasonEscalationCount++;
                logAutoRebuildLifecycle(
                        "AUTO_REBUILD_ALLOWED_REASON_ESCALATION",
                        safeReason,
                        source,
                        candidateBurstKey,
                        candidateEpoch,
                        false,
                        "reason_escalation",
                        0);
            }
            state.lastAllowedNs = localTs;
            state.lastAllowedEpoch = candidateEpoch;
            state.lastAllowedReason = safeReason;
            pendingReloadSource = source;
            pendingReloadReasonClass = safeReason.rebuildDedupClass().name();
            pendingReloadReason = safeReason.name();
            pendingAutoRebuildBurstFamily = burstFamily;
            pendingAutoRebuildBurstKey = candidateBurstKey;
            pendingAutoRebuildEpoch = candidateEpoch;
            pendingAutoRebuildReason = safeReason;
            autoRebuildRequestedCount++;
            logAutoRebuildLifecycle(
                    "AUTO_REBUILD_REQUESTED",
                    safeReason,
                    source,
                    candidateBurstKey,
                    candidateEpoch,
                    false,
                    "allowed",
                    0);
            return true;
        }
    }

    private void logAutoRebuildLifecycle(String event,
            com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason reason,
            String source,
            String burstKey,
            long rebuildEpochValue,
            boolean inFlight,
            String suppressionDecision,
            int suppressedCount) {
        String instrument = alias != null ? alias : "unknown";
        StringBuilder line = new StringBuilder(224)
                .append(logPrefix(event))
                .append(" alias=").append(instrument)
                .append(" requestMode=").append(ReloadRequestMode.AUTO_REBUILD)
                .append(" reasonClass=").append(reason != null ? reason.rebuildDedupClass() : com.asd.v12_2.core.integrity.DataIntegrityFsm.RebuildDedupClass.NONE)
                .append(" reason=").append(reason != null ? reason : com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE)
                .append(" source=").append(source != null ? source : "unknown")
                .append(" burstKey=").append(burstKey != null && !burstKey.isEmpty() ? burstKey : "none")
                .append(" rebuildEpoch=").append(rebuildEpochValue)
                .append(" inFlight=").append(inFlight)
                .append(" suppressionDecision=").append(suppressionDecision != null ? suppressionDecision : "none");
        if (suppressedCount > 0) {
            line.append(" suppressedCount=").append(suppressedCount);
        }
        velox.api.layer1.common.Log.info(line.toString());
    }

    private static String buildAutoRebuildBurstFamily(String alias,
            ReloadRequestMode requestMode,
            com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason reason,
            long replaySessionGeneration) {
        String instrument = alias != null ? alias : "unknown";
        com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason safeReason = reason != null
                ? reason
                : com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE;
        return instrument
                + "|" + (requestMode != null ? requestMode : ReloadRequestMode.AUTO_REBUILD)
                + "|" + safeReason.rebuildDedupClass().name()
                + "|" + safeReason.name()
                + "|session=" + replaySessionGeneration;
    }

    private static String buildAutoRebuildBurstKey(String burstFamily, long rebuildEpoch) {
        return (burstFamily != null ? burstFamily : "unknown") + "|epoch=" + rebuildEpoch;
    }

    private static boolean isHardFaultAutoRebuildReason(
            com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason reason) {
        return reason != null
                && reason.rebuildDedupClass() == com.asd.v12_2.core.integrity.DataIntegrityFsm.RebuildDedupClass.HARD_FAULT;
    }

    private boolean detectReplayMode(InitialState initialState, InstrumentInfo info, Api api) {
        String[] methods = { "isReplay", "isReplaying", "isHistorical", "isReplayMode", "isPlayback" };
        if (api != null) {
            for (String name : methods) {
                Boolean val = invokeBool(api, name);
                if (val != null && val) {
                    replayDetectSource = "api." + name;
                    return true;
                }
            }
            Object provider = invokeObject(api, "getProvider");
            if (provider != null) {
                for (String name : methods) {
                    Boolean val = invokeBool(provider, name);
                    if (val != null && val) {
                        replayDetectSource = "provider." + name;
                        return true;
                    }
                }
                String providerName = provider.getClass().getName().toLowerCase(Locale.ROOT);
                if (providerName.contains("replay") || providerName.contains("historical")) {
                    replayDetectSource = "provider.class";
                    return true;
                }
            }
            Object platform = invokeObject(api, "getPlatform");
            if (platform != null) {
                String name = platform.toString().toLowerCase(Locale.ROOT);
                if (name.contains("replay") || name.contains("historical")) {
                    replayDetectSource = "platform.toString";
                    return true;
                }
                Boolean val = invokeBool(platform, "isReplay");
                if (val != null && val) {
                    replayDetectSource = "platform.isReplay";
                    return true;
                }
            }
        }
        if (initialState != null) {
            for (String name : methods) {
                Boolean val = invokeBool(initialState, name);
                if (val != null) {
                    if (val) {
                        replayDetectSource = "initialState." + name;
                        return true;
                    }
                }
            }
        }
        if (info != null) {
            for (String name : methods) {
                Boolean val = invokeBool(info, name);
                if (val != null) {
                    if (val) {
                        replayDetectSource = "instrumentInfo." + name;
                        return true;
                    }
                }
            }
        }
        if (api != null) {
            // handled above
        }
        return false;
    }

    private static Boolean invokeBool(Object target, String methodName) {
        try {
            java.lang.reflect.Method m = target.getClass().getMethod(methodName);
            Object result = m.invoke(target);
            if (result instanceof Boolean) {
                return (Boolean) result;
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    private static Object invokeObject(Object target, String methodName) {
        try {
            java.lang.reflect.Method m = target.getClass().getMethod(methodName);
            return m.invoke(target);
        } catch (Exception ignored) {
            return null;
        }
    }

    private void enableReplayMode(String source, boolean heuristic) {
        if (isReplayMode) {
            return;
        }
        isReplayMode = true;
        replayDetectSource = source != null ? source : replayDetectSource;
        if (heuristic) {
            velox.api.layer1.common.Log.warn(String.format(
                    "%s Replay mode inferred (%s). Using replay-safe resync behavior.",
                    logPrefix("REPLAY"),
                    replayDetectSource));
        } else {
            velox.api.layer1.common.Log.info(String.format(
                    "%s Replay mode detected (%s). Using replay-safe resync behavior.",
                    logPrefix("REPLAY"),
                    replayDetectSource));
        }
        Engine localEngine = engine;
        if (localEngine != null) {
            localEngine.setAllowReplayTimestampRewind(true);
        }
        StrategyContext localState = stateMachine;
        if (localState != null) {
            localState.setForceReplayMode(true);
            localState.setAllowReplayTimestampRewind(true);
            // Use LOCAL timebase in replay so absorption/decay/cooldown use same clock as engine loop (avoids negative absAgeMs).
            localState.setSignalTimebase(StrategyContext.SignalTimebase.LOCAL);
        }
    }

    private boolean shouldLatchReplayFromThread() {
        Thread t = Thread.currentThread();
        if (t == null) {
            return false;
        }
        String name = t.getName();
        if (name == null) {
            return false;
        }
        String lower = name.toLowerCase(Locale.ROOT);
        return lower.contains("replay") || lower.contains("historical") || lower.contains("player");
    }

    private static OrderUpdate convert(OrderInfoUpdate src) {
        if (src == null) {
            return null;
        }
        long key64 = IdKeyCodec.hashKey(src.orderId);
        int fp32 = IdKeyCodec.hashFingerprint(src.orderId);
        return new OrderUpdate(key64, fp32, src.orderId, src.clientId, src.isBuy, src.filled, src.unfilled,
                src.averageFillPrice, mapStatus(src.status));
    }

    private static ExecutionUpdate convert(ExecutionInfo src) {
        if (src == null) {
            return null;
        }
        long key64 = IdKeyCodec.hashKey(src.orderId);
        int fp32 = IdKeyCodec.hashFingerprint(src.orderId);
        return new ExecutionUpdate(key64, fp32, src.orderId, src.size, src.price);
    }

    private static StatusUpdate convert(StatusInfo src) {
        if (src == null) {
            return null;
        }
        return new StatusUpdate(src.realizedPnl, src.position, src.averagePrice);
    }

    private static OrderStatusCode mapStatus(velox.api.layer1.data.OrderStatus status) {
        if (status == null) {
            return OrderStatusCode.UNKNOWN;
        }
        switch (status) {
            case WORKING:
                return OrderStatusCode.WORKING;
            case CANCELLED:
                return OrderStatusCode.CANCELLED;
            case FILLED:
                return OrderStatusCode.FILLED;
            case INACTIVE:
                return OrderStatusCode.INACTIVE;
            case REJECTED:
                return OrderStatusCode.REJECTED;
            case PENDING_CANCEL:
                return OrderStatusCode.PENDING_CANCEL;
            case PENDING_SUBMIT:
                return OrderStatusCode.PENDING_SUBMIT;
            case PENDING_MODIFY:
                return OrderStatusCode.PENDING_MODIFY;
            case SUSPENDED:
                return OrderStatusCode.SUSPENDED;
            case DISCONNECTED:
                return OrderStatusCode.DISCONNECTED;
            default:
                return OrderStatusCode.UNKNOWN;
        }
    }

    protected ExecutionEngine.Gateway createGateway(Api api, String alias, double tickSize) {
        return new BookmapOrderGateway(api, alias, tickSize);
    }

    private void resetIntegrityHarvestCursor(Engine localEngine) {
        lastIntegrityHarvestEngine = localEngine;
        lastHarvestedReplayRecoveryStableOkWindows = 0L;
        lastHarvestedReplayRecoveryFailures = 0L;
        lastHarvestedReplayRecentBurstMemoryApplied = 0L;
        lastHarvestedReplayPostRebuildQuietSuppressions = 0L;
        lastHarvestedReplayHardFaultObserved = 0L;
        lastHarvestedReplayHardFaultSuppressedQuietWindow = 0L;
        lastHarvestedReplayHardFaultSuppressedBurstMemory = 0L;
        lastHarvestedReplayHardFaultRecoveryFailures = 0L;
        lastHarvestedReplayStableOkWindowsAfterHardFault = 0L;
    }

    private static long positiveDelta(long current, long prior) {
        return current >= prior ? current - prior : current;
    }

    private void harvestIntegrityTruth(Engine localEngine) {
        if (localEngine == null) {
            return;
        }
        if (lastIntegrityHarvestEngine != localEngine) {
            resetIntegrityHarvestCursor(localEngine);
        }
        long currentReplayRecoveryStableOkWindows = localEngine.integrityReplayRecoveryStableOkWindows();
        long currentReplayRecoveryFailures = localEngine.integrityReplayRecoveryFailures();
        long currentReplayRecentBurstMemoryApplied = localEngine.integrityReplayRecentBurstMemoryApplied();
        long currentReplayPostRebuildQuietSuppressions = localEngine.integrityReplayPostRebuildQuietSuppressions();
        long currentReplayHardFaultObserved = localEngine.integrityReplayHardFaultObserved();
        long currentReplayHardFaultSuppressedQuietWindow = localEngine.integrityReplayHardFaultSuppressedQuietWindow();
        long currentReplayHardFaultSuppressedBurstMemory = localEngine.integrityReplayHardFaultSuppressedBurstMemory();
        long currentReplayHardFaultRecoveryFailures = localEngine.integrityReplayHardFaultRecoveryFailures();
        long currentReplayStableOkWindowsAfterHardFault = localEngine.integrityReplayStableOkWindowsAfterHardFault();
        integrityTruthReplayRecoveryStableOkWindows += positiveDelta(
                currentReplayRecoveryStableOkWindows, lastHarvestedReplayRecoveryStableOkWindows);
        integrityTruthReplayRecoveryFailures += positiveDelta(
                currentReplayRecoveryFailures, lastHarvestedReplayRecoveryFailures);
        integrityTruthReplayRecentBurstMemoryApplied += positiveDelta(
                currentReplayRecentBurstMemoryApplied, lastHarvestedReplayRecentBurstMemoryApplied);
        integrityTruthReplayPostRebuildQuietSuppressions += positiveDelta(
                currentReplayPostRebuildQuietSuppressions, lastHarvestedReplayPostRebuildQuietSuppressions);
        integrityTruthReplayHardFaultObserved += positiveDelta(
                currentReplayHardFaultObserved, lastHarvestedReplayHardFaultObserved);
        integrityTruthReplayHardFaultSuppressedQuietWindow += positiveDelta(
                currentReplayHardFaultSuppressedQuietWindow, lastHarvestedReplayHardFaultSuppressedQuietWindow);
        integrityTruthReplayHardFaultSuppressedBurstMemory += positiveDelta(
                currentReplayHardFaultSuppressedBurstMemory, lastHarvestedReplayHardFaultSuppressedBurstMemory);
        integrityTruthReplayHardFaultRecoveryFailures += positiveDelta(
                currentReplayHardFaultRecoveryFailures, lastHarvestedReplayHardFaultRecoveryFailures);
        integrityTruthReplayStableOkWindowsAfterHardFault += positiveDelta(
                currentReplayStableOkWindowsAfterHardFault, lastHarvestedReplayStableOkWindowsAfterHardFault);
        DataIntegrityFsm.Reason currentRecoveryFailureReason = localEngine.integrityLastRecoveryFailureReason();
        if (currentRecoveryFailureReason != null && currentRecoveryFailureReason != DataIntegrityFsm.Reason.NONE) {
            integrityTruthLastRecoveryFailureReason = currentRecoveryFailureReason;
        }
        DataIntegrityFsm.Reason currentHardFaultFailureReason = localEngine.integrityLastHardFaultRecoveryFailureReason();
        if (currentHardFaultFailureReason != null && currentHardFaultFailureReason != DataIntegrityFsm.Reason.NONE) {
            integrityTruthLastHardFaultRecoveryFailureReason = currentHardFaultFailureReason;
        }
        lastHarvestedReplayRecoveryStableOkWindows = currentReplayRecoveryStableOkWindows;
        lastHarvestedReplayRecoveryFailures = currentReplayRecoveryFailures;
        lastHarvestedReplayRecentBurstMemoryApplied = currentReplayRecentBurstMemoryApplied;
        lastHarvestedReplayPostRebuildQuietSuppressions = currentReplayPostRebuildQuietSuppressions;
        lastHarvestedReplayHardFaultObserved = currentReplayHardFaultObserved;
        lastHarvestedReplayHardFaultSuppressedQuietWindow = currentReplayHardFaultSuppressedQuietWindow;
        lastHarvestedReplayHardFaultSuppressedBurstMemory = currentReplayHardFaultSuppressedBurstMemory;
        lastHarvestedReplayHardFaultRecoveryFailures = currentReplayHardFaultRecoveryFailures;
        lastHarvestedReplayStableOkWindowsAfterHardFault = currentReplayStableOkWindowsAfterHardFault;
    }

    private IntegrityTruthSnapshot currentIntegrityTruthSnapshot(Engine localEngine) {
        harvestIntegrityTruth(localEngine);
        long replayRecoveryBudgetUsed;
        int replayRecoveryBudgetRemaining;
        boolean replayRecoveryBudgetExhaustedLocal;
        long replayHardFaultBudgetUsed;
        int replayHardFaultBudgetRemaining;
        boolean replayHardFaultBudgetExhaustedLocal;
        synchronized (autoRebuildGovernorLock) {
            replayRecoveryBudgetUsed = autoRebuildEffectiveCount;
            replayRecoveryBudgetRemaining = Math.max(0, replayRecoveryRebuildBudget - (int) autoRebuildEffectiveCount);
            replayRecoveryBudgetExhaustedLocal = replayRecoveryBudgetExhausted;
            replayHardFaultBudgetUsed = autoRebuildHardFaultEffectiveCount;
            replayHardFaultBudgetRemaining = Math.max(0,
                    replayHardFaultRebuildBudget - (int) autoRebuildHardFaultEffectiveCount);
            replayHardFaultBudgetExhaustedLocal = replayHardFaultBudgetExhausted;
        }
        long authoritativeHardFaultObserved = integrityTruthReplayHardFaultObserved;
        long minimumSuppressedObserved = integrityTruthReplayHardFaultSuppressedQuietWindow
                + integrityTruthReplayHardFaultSuppressedBurstMemory
                + integrityTruthReplayHardFaultRecoveryFailures;
        if (authoritativeHardFaultObserved < minimumSuppressedObserved) {
            authoritativeHardFaultObserved = minimumSuppressedObserved;
        }
        boolean inferredObservedFromBudget = false;
        if (authoritativeHardFaultObserved == 0L && replayHardFaultBudgetUsed > 0L) {
            authoritativeHardFaultObserved = replayHardFaultBudgetUsed;
            inferredObservedFromBudget = true;
        }
        DataIntegrityFsm.Reason effectiveLastRecoveryFailureReason =
                integrityTruthLastRecoveryFailureReason != null
                        ? integrityTruthLastRecoveryFailureReason
                        : DataIntegrityFsm.Reason.NONE;
        DataIntegrityFsm.Reason effectiveLastHardFaultRecoveryFailureReason =
                integrityTruthLastHardFaultRecoveryFailureReason != null
                        ? integrityTruthLastHardFaultRecoveryFailureReason
                        : DataIntegrityFsm.Reason.NONE;
        String replayHardFaultTruth = "none";
        if (effectiveLastHardFaultRecoveryFailureReason != DataIntegrityFsm.Reason.NONE) {
            replayHardFaultTruth = "explicit_recovery_failure";
        } else if (replayHardFaultBudgetUsed > 0L) {
            replayHardFaultTruth = inferredObservedFromBudget
                    ? "budget_consumed_without_runtime_counter"
                    : "budget_consumed_without_explicit_failure";
        } else if (minimumSuppressedObserved > 0L) {
            replayHardFaultTruth = "suppressed_or_watched_without_explicit_failure";
        } else if (authoritativeHardFaultObserved > 0L) {
            replayHardFaultTruth = "observed_without_budget";
        }
        return new IntegrityTruthSnapshot(
                integrityTruthReplayRecoveryStableOkWindows,
                integrityTruthReplayRecoveryFailures,
                replayRecoveryBudgetUsed,
                replayRecoveryBudgetRemaining,
                replayRecoveryBudgetExhaustedLocal,
                effectiveLastRecoveryFailureReason,
                integrityTruthReplayRecentBurstMemoryApplied,
                integrityTruthReplayPostRebuildQuietSuppressions,
                authoritativeHardFaultObserved,
                integrityTruthReplayHardFaultSuppressedQuietWindow,
                integrityTruthReplayHardFaultSuppressedBurstMemory,
                integrityTruthReplayHardFaultRecoveryFailures,
                replayHardFaultBudgetUsed,
                replayHardFaultBudgetRemaining,
                replayHardFaultBudgetExhaustedLocal,
                integrityTruthReplayStableOkWindowsAfterHardFault,
                effectiveLastHardFaultRecoveryFailureReason,
                replayHardFaultTruth);
    }

    private void observeStableTradableWindow(Engine localEngine) {
        StrategyContext ctx = stateMachine;
        if (ctx == null || localEngine == null) {
            return;
        }
        StrategyContext.RuntimeStatusSnapshot runtime = ctx.runtimeStatusSnapshot(localEngine.now());
        IntegrityTruthSnapshot integrityTruth = currentIntegrityTruthSnapshot(localEngine);
        observeStableTradableWindow(
                runtime != null && runtime.integrityAllowsEntries(),
                integrityTruth != null ? integrityTruth.replayRecoveryStableOkWindows() : 0L,
                integrityTruth != null ? integrityTruth.replayStableOkWindowsAfterHardFault() : 0L);
    }

    private void observeStableTradableWindow(boolean integrityAllowsEntries,
                                             long replayRecoveryStableOkWindows,
                                             long replayStableOkWindowsAfterHardFault) {
        if (!integrityAllowsEntries) {
            return;
        }
        if (replayRecoveryStableOkWindows > 0L || replayStableOkWindowsAfterHardFault > 0L) {
            sessionReachedStableTradableWindow = true;
        }
    }

    static String integrityBlockedReason(DataIntegrityFsm.State integrityState,
                                         boolean integrityAllowsEntries,
                                         boolean integrityHoldoffActive,
                                         String latestIntegrityBlockCause,
                                         long integrityBlocksDueToState,
                                         long integrityBlocksDueToHoldoff,
                                         long integrityBlocksDueToRecoveryCooldown,
                                         long integrityBlocksDueToStaleCarry) {
        if (integrityState == DataIntegrityFsm.State.SUSPECT || integrityState == DataIntegrityFsm.State.DIRTY) {
            return "activeIntegrityState";
        }
        if (integrityState == DataIntegrityFsm.State.RESYNC) {
            return "recoveryCooldown";
        }
        if (integrityHoldoffActive) {
            return "holdoff";
        }
        if ("staleCarry".equals(latestIntegrityBlockCause)) {
            return "staleCarry";
        }
        if (integrityAllowsEntries) {
            return "notBlocked";
        }
        boolean dueToState = integrityBlocksDueToState > 0L;
        boolean dueToHoldoff = integrityBlocksDueToHoldoff > 0L;
        boolean dueToRecoveryCooldown = integrityBlocksDueToRecoveryCooldown > 0L;
        boolean dueToStaleCarry = integrityBlocksDueToStaleCarry > 0L;
        int causeCount = 0;
        causeCount += dueToState ? 1 : 0;
        causeCount += dueToHoldoff ? 1 : 0;
        causeCount += dueToRecoveryCooldown ? 1 : 0;
        causeCount += dueToStaleCarry ? 1 : 0;
        if (causeCount > 1) {
            return "mixed";
        }
        if (dueToState) {
            return "activeIntegrityState";
        }
        if (dueToHoldoff) {
            return "holdoff";
        }
        if (dueToRecoveryCooldown) {
            return "recoveryCooldown";
        }
        if (dueToStaleCarry) {
            return "staleCarry";
        }
        return "notBlocked";
    }

    private void logIntegrityTruthSummary(Engine localEngine, StrategyContext ctx) {
        IntegrityTruthSnapshot integrityTruth = currentIntegrityTruthSnapshot(localEngine);
        StrategyContext.DecisionTelemetry telemetry = ctx != null ? ctx.decisionTelemetry() : null;
        DataIntegrityFsm integrityFsm = ctx != null ? ctx.getIntegrityFsm() : null;
        StrategyContext.RuntimeStatusSnapshot runtime = localEngine != null && ctx != null
                ? ctx.runtimeStatusSnapshot(localEngine.now())
                : null;
        DataIntegrityFsm.State integrityState = runtime != null && runtime.integrityState() != null
                ? runtime.integrityState()
                : (localEngine != null ? localEngine.integrityState() : DataIntegrityFsm.State.DIRTY);
        long orphanCount = integrityFsm != null ? integrityFsm.orphanCount() : 0L;
        long mismatchCount = integrityFsm != null ? integrityFsm.liquidityMismatchCount() : 0L;
        long crossedCount = integrityFsm != null ? integrityFsm.crossedTotalCount() : 0L;
        long softAnomalies = integrityFsm != null ? integrityFsm.softAnomalyCount() : 0L;
        long hardAnomalies = integrityFsm != null ? integrityFsm.hardAnomalyCount() : 0L;
        long stateTransitions = integrityFsm != null ? integrityFsm.stateTransitionCount() : 0L;
        long okToSuspectTransitions = integrityFsm != null ? integrityFsm.okToSuspectTransitions() : 0L;
        long suspectToOkTransitions = integrityFsm != null ? integrityFsm.suspectToOkTransitions() : 0L;
        long suspectToDirtyTransitions = integrityFsm != null ? integrityFsm.suspectToDirtyTransitions() : 0L;
        long dirtyToResyncTransitions = integrityFsm != null ? integrityFsm.dirtyToResyncTransitions() : 0L;
        long resyncToOkTransitions = integrityFsm != null ? integrityFsm.resyncToOkTransitions() : 0L;
        long replayResyncRecoveryDeferredIntervals = integrityFsm != null
                ? integrityFsm.replayResyncRecoveryDeferredIntervals() : 0L;
        long replayResyncObservedOrphanIntervals = integrityFsm != null
                ? integrityFsm.replayResyncObservedOrphanIntervals() : 0L;
        long replayResyncObservedMismatchIntervals = integrityFsm != null
                ? integrityFsm.replayResyncObservedMismatchIntervals() : 0L;
        long replayResyncObservedMixedSoftIntervals = integrityFsm != null
                ? integrityFsm.replayResyncObservedMixedSoftIntervals() : 0L;
        long replayResyncObservedCrossedBookIntervals = integrityFsm != null
                ? integrityFsm.replayResyncObservedCrossedBookIntervals() : 0L;
        long replayPostRecoveryCooldownApplied = integrityFsm != null
                ? integrityFsm.replayPostRecoveryCooldownApplied() : 0L;
        long replayRecentRecoveryFamilyMemoryApplied = integrityFsm != null
                ? integrityFsm.replayRecentRecoveryFamilyMemoryApplied() : 0L;
        int replayPostRecoveryCooldownIntervalsRemaining = integrityFsm != null
                ? integrityFsm.replayPostRecoveryCooldownIntervalsRemaining() : 0;
        long replaySoftPostRecoveryCooldownApplied = integrityFsm != null
                ? integrityFsm.replaySoftPostRecoveryCooldownApplied() : 0L;
        long replaySoftFamilyMemoryApplied = integrityFsm != null
                ? integrityFsm.replaySoftFamilyMemoryApplied() : 0L;
        int replaySoftCooldownIntervalsRemaining = integrityFsm != null
                ? integrityFsm.replaySoftCooldownIntervalsRemaining() : 0;
        long replaySoftFastRecoverableSuspects = integrityFsm != null
                ? integrityFsm.replaySoftFastRecoverableSuspects() : 0L;
        long replaySoftFastRecoveries = integrityFsm != null
                ? integrityFsm.replaySoftFastRecoveries() : 0L;
        boolean integrityAllowsEntries = runtime != null && runtime.integrityAllowsEntries();
        boolean integrityHoldoffActive = runtime != null && runtime.integrityHoldoffActive();
        observeStableTradableWindow(
                integrityAllowsEntries,
                integrityTruth.replayRecoveryStableOkWindows(),
                integrityTruth.replayStableOkWindowsAfterHardFault());
        long integrityBlocksDueToState = telemetry != null ? telemetry.integrityBlocksDueToState() : 0L;
        long integrityBlocksDueToHoldoff = telemetry != null ? telemetry.integrityBlocksDueToHoldoff() : 0L;
        long integrityBlocksDueToRecoveryCooldown =
                telemetry != null ? telemetry.integrityBlocksDueToRecoveryCooldown() : 0L;
        long integrityBlocksDueToStaleCarry = telemetry != null ? telemetry.integrityBlocksDueToStaleCarry() : 0L;
        long integrityBlocksCleared = telemetry != null ? telemetry.integrityBlocksCleared() : 0L;
        String sessionOutcome = integritySessionOutcome(integrityTruth, integrityState);
        String latestIntegrityBlockCause = telemetry != null ? telemetry.latestIntegrityBlockCause() : "notBlocked";
        String blockedReason = integrityBlockedReason(
                integrityState,
                integrityAllowsEntries,
                integrityHoldoffActive,
                latestIntegrityBlockCause,
                integrityBlocksDueToState,
                integrityBlocksDueToHoldoff,
                integrityBlocksDueToRecoveryCooldown,
                integrityBlocksDueToStaleCarry);
        velox.api.layer1.common.Log.info(String.format(
                "%s alias=%s integrityState=%s integrityAllowsEntries=%s integrityHoldoffActive=%s stableTradableWindowReached=%s sessionBlockedBy=%s integrityLatestBlockCause=%s sessionOutcome=%s anomalies[orphan=%d mismatch=%d crossed=%d soft=%d hard=%d] transitions[total=%d okToSuspect=%d suspectToOk=%d suspectToDirty=%d dirtyToResync=%d resyncToOk=%d] replayResync[deferred=%d orphan=%d mismatch=%d mixedSoft=%d crossed=%d] replayRecoveryStableOkWindows=%d replayRecoveryFailures=%d replayRecoveryBudgetUsed=%d replayRecoveryBudgetRemaining=%d replayRecoveryBudgetExhausted=%s lastRecoveryFailureReason=%s replayRecentBurstMemoryApplied=%d replayPostRebuildQuietSuppressions=%d replayPostRecoveryCooldownApplied=%d replayRecentRecoveryFamilyMemoryApplied=%d replayPostRecoveryCooldownIntervalsRemaining=%d replaySoftFastRecoverableSuspects=%d replaySoftFastRecoveries=%d replaySoftPostRecoveryCooldownApplied=%d replaySoftFamilyMemoryApplied=%d replaySoftCooldownIntervalsRemaining=%d replayHardFaultObserved=%d replayHardFaultSuppressedQuietWindow=%d replayHardFaultSuppressedBurstMemory=%d replayHardFaultRecoveryFailures=%d replayHardFaultBudgetUsed=%d replayHardFaultBudgetRemaining=%d replayHardFaultBudgetExhausted=%s replayStableOkWindowsAfterHardFault=%d lastHardFaultRecoveryFailureReason=%s replayHardFaultTruth=%s rebuilds[requested=%d effective=%d hardFaultEffective=%d suppressedDuplicate=%d suppressedInProgress=%d suppressedBudget=%d epoch=%d] integrityBlocksDueToActiveState=%d integrityBlocksDueToHoldoff=%d integrityBlocksDueToRecoveryCooldown=%d integrityBlocksDueToStaleCarry=%d integrityBlocksCleared=%d",
                logPrefix("INTEGRITY_SUMMARY"),
                alias != null ? alias : "unknown",
                integrityState,
                integrityAllowsEntries,
                integrityHoldoffActive,
                sessionReachedStableTradableWindow,
                blockedReason,
                latestIntegrityBlockCause,
                sessionOutcome,
                orphanCount,
                mismatchCount,
                crossedCount,
                softAnomalies,
                hardAnomalies,
                stateTransitions,
                okToSuspectTransitions,
                suspectToOkTransitions,
                suspectToDirtyTransitions,
                dirtyToResyncTransitions,
                resyncToOkTransitions,
                replayResyncRecoveryDeferredIntervals,
                replayResyncObservedOrphanIntervals,
                replayResyncObservedMismatchIntervals,
                replayResyncObservedMixedSoftIntervals,
                replayResyncObservedCrossedBookIntervals,
                integrityTruth.replayRecoveryStableOkWindows(),
                integrityTruth.replayRecoveryFailures(),
                integrityTruth.replayRecoveryBudgetUsed(),
                integrityTruth.replayRecoveryBudgetRemaining(),
                integrityTruth.replayRecoveryBudgetExhausted(),
                integrityTruth.lastRecoveryFailureReason(),
                integrityTruth.replayRecentBurstMemoryApplied(),
                integrityTruth.replayPostRebuildQuietSuppressions(),
                replayPostRecoveryCooldownApplied,
                replayRecentRecoveryFamilyMemoryApplied,
                replayPostRecoveryCooldownIntervalsRemaining,
                replaySoftFastRecoverableSuspects,
                replaySoftFastRecoveries,
                replaySoftPostRecoveryCooldownApplied,
                replaySoftFamilyMemoryApplied,
                replaySoftCooldownIntervalsRemaining,
                integrityTruth.replayHardFaultObserved(),
                integrityTruth.replayHardFaultSuppressedQuietWindow(),
                integrityTruth.replayHardFaultSuppressedBurstMemory(),
                integrityTruth.replayHardFaultRecoveryFailures(),
                integrityTruth.replayHardFaultBudgetUsed(),
                integrityTruth.replayHardFaultBudgetRemaining(),
                integrityTruth.replayHardFaultBudgetExhausted(),
                integrityTruth.replayStableOkWindowsAfterHardFault(),
                integrityTruth.lastHardFaultRecoveryFailureReason(),
                integrityTruth.replayHardFaultTruth(),
                autoRebuildRequestedCount,
                autoRebuildEffectiveCount,
                autoRebuildHardFaultEffectiveCount,
                autoRebuildSuppressedDuplicateCount,
                autoRebuildSuppressedInProgressCount,
                autoRebuildSuppressedBudgetExhaustedCount,
                rebuildEpoch,
                integrityBlocksDueToState,
                integrityBlocksDueToHoldoff,
                integrityBlocksDueToRecoveryCooldown,
                integrityBlocksDueToStaleCarry,
                integrityBlocksCleared));
    }

    private String integritySessionOutcome(IntegrityTruthSnapshot integrityTruth, DataIntegrityFsm.State integrityState) {
        if (integrityTruth == null) {
            return "unknown";
        }
        if (integrityTruth.lastRecoveryFailureReason() != DataIntegrityFsm.Reason.NONE
                || integrityTruth.lastHardFaultRecoveryFailureReason() != DataIntegrityFsm.Reason.NONE
                || integrityTruth.replayRecoveryBudgetExhausted()
                || integrityTruth.replayHardFaultBudgetExhausted()) {
            return "failed_truthfully";
        }
        if (integrityState == DataIntegrityFsm.State.OK
                && (integrityTruth.replayRecoveryStableOkWindows() > 0
                || integrityTruth.replayStableOkWindowsAfterHardFault() > 0)) {
            return "converged";
        }
        if (integrityTruth.replayRecoveryStableOkWindows() > 0
                || integrityTruth.replayStableOkWindowsAfterHardFault() > 0) {
            return "partially_converged";
        }
        return "still_unstable";
    }

    private void logAliveIfNeeded(Engine localEngine) {
        IntegrityTruthSnapshot integrityTruth = currentIntegrityTruthSnapshot(localEngine);
        long count = localEngine.intervalCount();
        if (count - lastAliveIntervalCount < HEARTBEAT_EVERY_INTERVALS) {
            return;
        }
        lastAliveIntervalCount = count;
        long nowNs = localEngine.now();
        long lastIntervalNs = localEngine.lastIntervalLocalTs();
        long consumerTid = localEngine.consumerThreadId();
        long ingressIntervals = ingress.intervalCallbackCount();
        long processed = localEngine.processedEvents();
        long mboAddSeen = localEngine.mboAddSeen();
        long mboReplaceSeen = localEngine.mboReplaceSeen();
        long mboCancelSeen = localEngine.mboCancelSeen();
        long mboDroppedResync = localEngine.mboDroppedDueToResync();
        long agoMs = (nowNs > 0L && lastIntervalNs > 0L) ? (nowNs - lastIntervalNs) / 1_000_000L : -1L;
        StrategyContext ctx = stateMachine;
        StrategyContext.DecisionTelemetry telemetry = ctx != null ? ctx.decisionTelemetry() : null;
        boolean engineEnabled = isEffectivelyEnabled();
        StrategyContext.RuntimeStatusSnapshot runtime = ctx != null ? ctx.runtimeStatusSnapshot(nowNs) : null;
        boolean tradingEnabled = runtime != null && runtime.tradingEnabled();
        boolean integrityHoldoff = runtime != null && runtime.integrityHoldoffActive();
        long integrityHoldoffMs = runtime != null ? runtime.integrityHoldoffRemainingMs() : 0L;
        String engineState = runtime != null && runtime.engineLifecycleState() != null
                ? runtime.engineLifecycleState().name()
                : "UNKNOWN";
        String positionState = runtime != null && runtime.positionExecutionState() != null
                ? runtime.positionExecutionState().name()
                : "UNKNOWN";
        String fsmState = runtime != null && runtime.strategyFsmState() != null
                ? runtime.strategyFsmState().name()
                : "UNKNOWN";
        DataIntegrityFsm.State integrityState = runtime != null ? runtime.integrityState() : localEngine.integrityState();
        if (shouldWarnIntegrityMismatch(engineState, integrityState, tradingEnabled, integrityHoldoff)) {
            String instrument = alias != null ? alias : "unknown";
            velox.api.layer1.common.Log.warn(String.format(
                    "%s mismatch alias=%s integrityState=%s tradingEnabled=%s integrityHoldoffMs=%d lastReason=%s",
                    logPrefix("INTEGRITY"),
                    instrument,
                    integrityState,
                    tradingEnabled,
                    integrityHoldoffMs,
                    localEngine.integrityLastReason()));
        }
        long replaceSeen = telemetry != null ? telemetry.icebergReplaceSeen() : 0L;
        long replaceFound = telemetry != null ? telemetry.icebergReplaceFound() : 0L;
        long replaceSamePrice = telemetry != null ? telemetry.icebergReplaceSamePrice() : 0L;
        long replaceSizeIncrease = telemetry != null ? telemetry.icebergReplaceSizeIncrease() : 0L;
        long replaceSizeDecrease = telemetry != null ? telemetry.icebergReplaceSizeDecrease() : 0L;
        long replacePriceChange = telemetry != null ? telemetry.icebergReplacePriceChange() : 0L;
        long replaceNotFound = telemetry != null ? telemetry.icebergReplaceNotFound() : 0L;
        long reloadDetected = telemetry != null ? telemetry.icebergReloadDetected() : 0L;
        long reloadDetectedReplace = telemetry != null ? telemetry.icebergReloadDetectedReplace() : 0L;
        long reloadDetectedCancelAdd = telemetry != null ? telemetry.icebergReloadDetectedCancelAdd() : 0L;
        long absAttempted = telemetry != null ? telemetry.absorptionAttempted() : 0L;
        long absPromoted = telemetry != null ? telemetry.absorptionPromoted() : 0L;
        long absorption = telemetry != null ? telemetry.absorptionUpdated() : 0L;
        long sweep = telemetry != null ? telemetry.sweepClusterEmitted() : 0L;
        long replaySparseSweepBridge = telemetry != null ? telemetry.replaySparseSweepBridge() : 0L;
        long replaySparseSweepBridgeClusters = telemetry != null ? telemetry.replaySparseSweepBridgeClusters() : 0L;
        long replaySparseSweepGapSavedMs = telemetry != null ? telemetry.replaySparseSweepGapSavedNs() / 1_000_000L : 0L;
        long singleLevelSweepClusters = telemetry != null ? telemetry.singleLevelSweepClusters() : 0L;
        long sweepInto = telemetry != null ? telemetry.sweepIntoAbsorption() : 0L;
        long armed = telemetry != null ? telemetry.fsmArmed() : 0L;
        long validated = telemetry != null ? telemetry.fsmValidated() : 0L;
        long fired = telemetry != null ? telemetry.fsmFired() : 0L;
        long sent = telemetry != null ? telemetry.orderSent() : 0L;
        long rejected = telemetry != null ? telemetry.orderRejected() : 0L;
        long blockedNoAbs = telemetry != null ? telemetry.blockedNoAbsorption() : 0L;
        long replayNearThresholdAbsorptionContinuation = telemetry != null
                ? telemetry.replayNearThresholdAbsorptionContinuation() : 0L;
        long replayLongVacuumAbsorptionContinuation = telemetry != null
                ? telemetry.replayNearThresholdAbsorptionContinuationByAdmissionPath(
                StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_LONG_VACUUM) : 0L;
        long blockedSweepNotIntoAbs = telemetry != null ? telemetry.blockedSweepNotIntoAbs() : 0L;
        long suppressedScoreBelowRearm = telemetry != null ? telemetry.suppressedScoreBelowRearm() : 0L;
        long suppressedWrongSideRearm = telemetry != null ? telemetry.suppressedWrongSideRearm() : 0L;
        long suppressedStaleRearm = telemetry != null ? telemetry.suppressedStaleRearm() : 0L;
        long suppressedNoDisplacementRearm = telemetry != null ? telemetry.suppressedNoDisplacementRearm() : 0L;
        long suppressedPDirRearm = telemetry != null ? telemetry.suppressedPDirRearm() : 0L;
        long suppressedPFillRearm = telemetry != null ? telemetry.suppressedPFillRearm() : 0L;
        long frozenLocalEndTouchTruthUsed = telemetry != null ? telemetry.frozenLocalEndTouchTruthUsed() : 0L;
        long extendedNoDisplacementObservation = telemetry != null ? telemetry.extendedNoDisplacementObservation() : 0L;
        long strongNoDisplacementZoneParked = telemetry != null ? telemetry.strongNoDisplacementZoneParked() : 0L;
        long parkedZoneHits = telemetry != null ? telemetry.parkedZoneHits() : 0L;
        long parkedZoneReleasedByExpiry = telemetry != null ? telemetry.parkedZoneReleasedByExpiry() : 0L;
        long parkedZoneReleasedByDelta = telemetry != null ? telemetry.parkedZoneReleasedByDelta() : 0L;
        long parkedZoneReleasedByAnchorShift = telemetry != null ? telemetry.parkedZoneReleasedByAnchorShift() : 0L;
        long parkedZoneReleasedByMajorAnchorShift = telemetry != null ? telemetry.parkedZoneReleasedByMajorAnchorShift() : 0L;
        long parkedZoneMinorAnchorDriftIgnored = telemetry != null ? telemetry.parkedZoneMinorAnchorDriftIgnored() : 0L;
        long parkedZoneExtendedOnHit = telemetry != null ? telemetry.parkedZoneExtendedOnHit() : 0L;
        long parkedZoneStrongDurationApplied = telemetry != null ? telemetry.parkedZoneStrongDurationApplied() : 0L;
        DataIntegrityFsm integrityFsm = ctx != null ? ctx.getIntegrityFsm() : null;
        long blockedIntegrity = telemetry != null ? telemetry.blockedIntegrityNotOk() : 0L;
        long integrityBlocksDueToState = telemetry != null ? telemetry.integrityBlocksDueToState() : 0L;
        long integrityBlocksDueToHoldoff = telemetry != null ? telemetry.integrityBlocksDueToHoldoff() : 0L;
        long integrityBlocksDueToRecoveryCooldown =
                telemetry != null ? telemetry.integrityBlocksDueToRecoveryCooldown() : 0L;
        long integrityBlocksDueToStaleCarry = telemetry != null ? telemetry.integrityBlocksDueToStaleCarry() : 0L;
        long integrityBlocksCleared = telemetry != null ? telemetry.integrityBlocksCleared() : 0L;
        String latestIntegrityBlockCause = telemetry != null ? telemetry.latestIntegrityBlockCause() : "notBlocked";
        long replayPostRecoveryCooldownApplied = integrityFsm != null
                ? integrityFsm.replayPostRecoveryCooldownApplied() : 0L;
        long replayRecentRecoveryFamilyMemoryApplied = integrityFsm != null
                ? integrityFsm.replayRecentRecoveryFamilyMemoryApplied() : 0L;
        int replayPostRecoveryCooldownIntervalsRemaining = integrityFsm != null
                ? integrityFsm.replayPostRecoveryCooldownIntervalsRemaining() : 0;
        long replaySoftPostRecoveryCooldownApplied = integrityFsm != null
                ? integrityFsm.replaySoftPostRecoveryCooldownApplied() : 0L;
        long replaySoftFamilyMemoryApplied = integrityFsm != null
                ? integrityFsm.replaySoftFamilyMemoryApplied() : 0L;
        int replaySoftCooldownIntervalsRemaining = integrityFsm != null
                ? integrityFsm.replaySoftCooldownIntervalsRemaining() : 0;
        long replayResyncRecoveryDeferredIntervals = integrityFsm != null
                ? integrityFsm.replayResyncRecoveryDeferredIntervals() : 0L;
        long replayResyncObservedOrphanIntervals = integrityFsm != null
                ? integrityFsm.replayResyncObservedOrphanIntervals() : 0L;
        long replayResyncObservedMismatchIntervals = integrityFsm != null
                ? integrityFsm.replayResyncObservedMismatchIntervals() : 0L;
        long replayResyncObservedMixedSoftIntervals = integrityFsm != null
                ? integrityFsm.replayResyncObservedMixedSoftIntervals() : 0L;
        long replayResyncObservedCrossedBookIntervals = integrityFsm != null
                ? integrityFsm.replayResyncObservedCrossedBookIntervals() : 0L;
        long blockedCooldown = telemetry != null ? telemetry.blockedInCooldown() : 0L;
        long blockedRisk = telemetry != null ? telemetry.blockedRiskHalt() : 0L;
        long blockedWarmup = telemetry != null ? telemetry.blockedStartupWarmup() : 0L;
        long replayTinyOrphanIntervalsIgnored = localEngine != null ? localEngine.integrityReplayTinyOrphanIntervalsIgnored() : 0L;
        long replayTinyMismatchIntervalsIgnored = localEngine != null ? localEngine.integrityReplayTinyMismatchIntervalsIgnored() : 0L;
        long replayMediumOrphanIntervalsIgnored = localEngine != null ? localEngine.integrityReplayMediumOrphanIntervalsIgnored() : 0L;
        long replayMediumMismatchIntervalsIgnored = localEngine != null ? localEngine.integrityReplayMediumMismatchIntervalsIgnored() : 0L;
        long replayBurstOrphanIntervalsIgnored = localEngine != null ? localEngine.integrityReplayBurstOrphanIntervalsIgnored() : 0L;
        long replayBurstMismatchIntervalsIgnored = localEngine != null ? localEngine.integrityReplayBurstMismatchIntervalsIgnored() : 0L;
        long replayRecentOrphanBurstMemoryApplied = localEngine != null ? localEngine.integrityReplayRecentOrphanBurstMemoryApplied() : 0L;
        long replayRecentMismatchBurstMemoryApplied = localEngine != null ? localEngine.integrityReplayRecentMismatchBurstMemoryApplied() : 0L;
        long integritySuspectTransitionsOrphanUpdate = localEngine != null ? localEngine.integritySuspectTransitionsOrphanUpdate() : 0L;
        long integritySuspectTransitionsLiquidityMismatch = localEngine != null ? localEngine.integritySuspectTransitionsLiquidityMismatch() : 0L;
        long replaySoftFastRecoverableSuspects = localEngine != null ? localEngine.integrityReplaySoftFastRecoverableSuspects() : 0L;
        long replaySoftFastRecoveries = localEngine != null ? localEngine.integrityReplaySoftFastRecoveries() : 0L;
        int integrityLastIntervalOrphanActivityCount = localEngine != null ? localEngine.integrityLastIntervalOrphanActivityCount() : 0;
        int integrityLastIntervalLiquidityMismatchCount = localEngine != null ? localEngine.integrityLastIntervalLiquidityMismatchCount() : 0;
        int integrityLastIntervalMismatchMaxRemaining = localEngine != null ? localEngine.integrityLastIntervalMismatchMaxRemaining() : 0;
        long rejectMinVol = telemetry != null ? telemetry.rejectSweepMinVol() : 0L;
        long rejectSweepWindow = telemetry != null ? telemetry.rejectSweepWindow() : 0L;
        long rejectSweepWindowReplayLate = telemetry != null ? telemetry.rejectSweepWindowReplayLate() : 0L;
        long rejectSweepWindowStrict = telemetry != null ? telemetry.rejectSweepWindowStrict() : 0L;
        long replaySweepWindowSoftContinuation = telemetry != null ? telemetry.replaySweepWindowSoftContinuation() : 0L;
        long replayLongVacuumSweepWindowSoftContinuation = telemetry != null
                ? telemetry.replayLongVacuumSweepWindowSoftContinuation() : 0L;
        long replaySweepWindowGraceApplied = telemetry != null ? telemetry.replaySweepWindowGraceApplied() : 0L;
        long replaySparseDistributionReferenceWindows = telemetry != null
                ? telemetry.replaySparseDistributionReferenceWindows() : 0L;
        long rejectMinLevels = telemetry != null ? telemetry.rejectSweepMinLevels() : 0L;
        long rejectZSweep = telemetry != null ? telemetry.rejectSweepZ() : 0L;
        long rejectDistConfidence = telemetry != null ? telemetry.rejectDistConfidence() : 0L;
        long rejectGuardrail = telemetry != null ? telemetry.rejectGuardrail() : 0L;
        long rejectPDir = telemetry != null ? telemetry.rejectPDir() : 0L;
        long rejectPFill = telemetry != null ? telemetry.rejectPFill() : 0L;
        long rejectRisk = telemetry != null ? telemetry.rejectRisk() : 0L;
        long rejectArtifactFade = telemetry != null ? telemetry.rejectArtifactFade() : 0L;
        long rejectComposedFade = telemetry != null ? telemetry.rejectComposedFade() : 0L;
        long rejectStrictFade = telemetry != null ? telemetry.rejectStrictFade() : 0L;
        long rejectShortVacuum = telemetry != null ? telemetry.rejectShortVacuum() : 0L;
        long riskPositionLimit = telemetry != null ? telemetry.riskPositionLimit() : 0L;
        long riskConsecutiveLoss = telemetry != null ? telemetry.riskConsecutiveLoss() : 0L;
        long riskMaxTrades = telemetry != null ? telemetry.riskMaxTrades() : 0L;
        long riskMaxRejects = telemetry != null ? telemetry.riskMaxRejects() : 0L;
        long riskMaxDailyLoss = telemetry != null ? telemetry.riskMaxDailyLoss() : 0L;
        RiskManager.RiskReason lastRiskReasonAlive = telemetry != null ? telemetry.lastRiskReason() : RiskManager.RiskReason.NONE;
        StrategyContext.RiskStatusSnapshot riskStatus = ctx != null ? ctx.riskStatusSnapshot() : null;
        com.asd.v12_2.core.book.OrderBookMboWindow.Stats bookStats = localEngine != null ? localEngine.bookStats()
                : null;
        long ignoredCancelEvicted = bookStats != null ? bookStats.ignoredCancelForEvictedOrder : 0L;
        long ignoredReplaceEvicted = bookStats != null ? bookStats.ignoredReplaceForEvictedOrder : 0L;
        long ignoredCancelRetired = bookStats != null ? bookStats.ignoredCancelForRetiredOrder : 0L;
        long ignoredReplaceRetired = bookStats != null ? bookStats.ignoredReplaceForRetiredOrder : 0L;
        long ignoredCancelReplayClear = bookStats != null ? bookStats.ignoredCancelForReplayClear : 0L;
        long ignoredReplaceReplayClear = bookStats != null ? bookStats.ignoredReplaceForReplayClear : 0L;
        long ignoredCancelSeenBeforeEvictInReplay = bookStats != null ? bookStats.ignoredCancelSeenBeforeEvictInReplay : 0L;
        long ignoredReplaceSeenBeforeEvictInReplay = bookStats != null ? bookStats.ignoredReplaceSeenBeforeEvictInReplay : 0L;
        long ignoredReplaceNeverSeenInReplay = bookStats != null ? bookStats.ignoredReplaceNeverSeenInReplay : 0L;
        long orphanCancelMiss = bookStats != null ? bookStats.orphanCancelMiss : 0L;
        long orphanCancelMissKeyAbsent = bookStats != null ? bookStats.orphanCancelMissKeyAbsent : 0L;
        long orphanCancelMissSeenBefore = bookStats != null ? bookStats.orphanCancelMissSeenBefore : 0L;
        long orphanCancelMissNeverSeen = bookStats != null ? bookStats.orphanCancelMissNeverSeen : 0L;
        long orphanCancelMissSeenBeforeCancel = bookStats != null ? bookStats.orphanCancelMissSeenBeforeCancel : 0L;
        long orphanCancelMissSeenBeforeTrade = bookStats != null ? bookStats.orphanCancelMissSeenBeforeTrade : 0L;
        long orphanCancelMissSeenBeforeEvict = bookStats != null ? bookStats.orphanCancelMissSeenBeforeEvict : 0L;
        long orphanCancelMissSeenBeforeReplayClear = bookStats != null ? bookStats.orphanCancelMissSeenBeforeReplayClear : 0L;
        long orphanCancelMissSeenBeforeUnknown = bookStats != null ? bookStats.orphanCancelMissSeenBeforeUnknown : 0L;
        long orphanCancelMissFpMismatchLive = bookStats != null ? bookStats.orphanCancelMissFpMismatchLive : 0L;
        long orphanCancelMissFpMismatchTombstone = bookStats != null ? bookStats.orphanCancelMissFpMismatchTombstone : 0L;
        long orphanCancelMissDuringReplayRecovery = bookStats != null ? bookStats.orphanCancelMissDuringReplayRecovery : 0L;
        long ignoredCancelNeverSeenInReplay = bookStats != null ? bookStats.ignoredCancelNeverSeenInReplay : 0L;
        long orphanReplaceMiss = bookStats != null ? bookStats.orphanReplaceMiss : 0L;
        long orphanReplaceUpsert = bookStats != null ? bookStats.orphanReplaceUpsert : 0L;
        long tradeAggressorFlippedByBook = bookStats != null ? bookStats.tradeAggressorFlippedByBook : 0L;
        long tradeMismatchNoLevel = bookStats != null ? bookStats.tradeMismatchNoLevel : 0L;
        long tradeMismatchNoLevelOppositeTouch = bookStats != null ? bookStats.tradeMismatchNoLevelOppositeTouch : 0L;
        long tradeMismatchNoLevelInsideSpread = bookStats != null ? bookStats.tradeMismatchNoLevelInsideSpread : 0L;
        long tradeMismatchNoLevelInsideSpreadDisplacedTouch = bookStats != null ? bookStats.tradeMismatchNoLevelInsideSpreadDisplacedTouch : 0L;
        long tradeMismatchNoLevelInsideSpreadMidGap = bookStats != null ? bookStats.tradeMismatchNoLevelInsideSpreadMidGap : 0L;
        long tradeMismatchNoLevelOffBook = bookStats != null ? bookStats.tradeMismatchNoLevelOffBook : 0L;
        long tradeMismatchEmptyLevel = bookStats != null ? bookStats.tradeMismatchEmptyLevel : 0L;
        long tradeMismatchInsufficientQty = bookStats != null ? bookStats.tradeMismatchInsufficientQty : 0L;
        long tradeMismatchInsufficientQtyAtTouch = bookStats != null ? bookStats.tradeMismatchInsufficientQtyAtTouch : 0L;
        long tradeMismatchInsufficientQtyAwayFromTouch = bookStats != null ? bookStats.tradeMismatchInsufficientQtyAwayFromTouch : 0L;
        long tradeMismatchDuringReplayRecovery = bookStats != null ? bookStats.tradeMismatchDuringReplayRecovery : 0L;
        long ignoredTradeMismatchNoLevelInsideSpreadDisplacedTouch = bookStats != null ? bookStats.ignoredTradeMismatchNoLevelInsideSpreadDisplacedTouch : 0L;
        long ignoredTradeMismatchNoLevelInsideSpreadMidGap = bookStats != null ? bookStats.ignoredTradeMismatchNoLevelInsideSpreadMidGap : 0L;
        long ignoredTradeMismatchNoLevelOffBook = bookStats != null ? bookStats.ignoredTradeMismatchNoLevelOffBook : 0L;
        long ignoredTradeMismatchNoLevelOffBookEmptyBook = bookStats != null ? bookStats.ignoredTradeMismatchNoLevelOffBookEmptyBook : 0L;
        long ignoredTradeMismatchNoLevelOffBookOneSided = bookStats != null ? bookStats.ignoredTradeMismatchNoLevelOffBookOneSided : 0L;
        long ignoredTradeMismatchInsufficientQtyAtTouch = bookStats != null ? bookStats.ignoredTradeMismatchInsufficientQtyAtTouch : 0L;
        long tradesOutsideWindow = localEngine != null ? localEngine.bookTradesOutsideWindow() : 0L;
        String lastReason = telemetry != null ? String.valueOf(telemetry.lastReason()) : "NONE";
        ExecutionAdapter exec = ctx != null ? ctx.getExecutionAdapter() : null;
        long orderAcks = exec != null ? exec.getOrderAcks() : 0L;
        long orderCancels = exec != null ? exec.getOrderCancels() : 0L;
        long orderFills = exec != null ? exec.getOrderFills() : 0L;
        boolean activeEntry = exec != null && exec.hasActiveEntry();
        boolean workingOrder = exec != null && exec.hasWorkingOrder();
        int activeOcoPairs = exec != null ? exec.getActiveOcoPairs() : 0;
        long lastOrderActionNs = exec != null ? exec.getLastOrderActionTimestampNs() : 0L;
        maybeLogNoTradesTriage(localEngine, ctx, telemetry, nowNs);
        maybeLogNoTradesDiag(localEngine, ctx, telemetry, nowNs);
        RuntimeTruthSnapshot runtimeTruth = currentRuntimeTruth(null);
        boolean forceReplay = runtimeTruth.forceReplay();
        boolean debugForce = ctx != null && ctx.isDebugForceEntry();
        EngineConfig.ReplayValidationMode replayValidationModeAlive = runtimeTruth.replayValidationMode();
        boolean bypassSelectionMlAlive = forceReplay && replayValidationModeAlive == EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION;
        ReplaySnapshotRebuildCoordinator.Phase replayRebuildPhase = localEngine.replayRebuildPhase();
        long replayRebuildEvents = localEngine.replayRebuildEventVersion();
        int replayRebuildRetries = localEngine.replayRebuildRetryCount();
        String replayRebuildLastValidation = localEngine.replayRebuildLastValidationReason();
        long replayRebuildOrphans = localEngine.replayRebuildOrphanCount();
        long replayRebuildMismatches = localEngine.replayRebuildMismatchCount();
        long replayRecoveryStableOkWindows = integrityTruth.replayRecoveryStableOkWindows();
        long replayRecoveryFailures = integrityTruth.replayRecoveryFailures();
        long replayHardFaultObserved = integrityTruth.replayHardFaultObserved();
        long replayHardFaultSuppressedQuietWindow = integrityTruth.replayHardFaultSuppressedQuietWindow();
        long replayHardFaultSuppressedBurstMemory = integrityTruth.replayHardFaultSuppressedBurstMemory();
        long replayHardFaultRecoveryFailures = integrityTruth.replayHardFaultRecoveryFailures();
        long replayStableOkWindowsAfterHardFault = integrityTruth.replayStableOkWindowsAfterHardFault();
        long replayRecentBurstMemoryApplied = integrityTruth.replayRecentBurstMemoryApplied();
        long replayPostRebuildQuietSuppressions = integrityTruth.replayPostRebuildQuietSuppressions();
        com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason lastRecoveryFailureReason =
                integrityTruth.lastRecoveryFailureReason();
        com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason lastHardFaultRecoveryFailureReason =
                integrityTruth.lastHardFaultRecoveryFailureReason();
        long replayRecoveryBudgetUsed = integrityTruth.replayRecoveryBudgetUsed();
        int replayRecoveryBudgetRemaining = integrityTruth.replayRecoveryBudgetRemaining();
        boolean replayRecoveryBudgetExhaustedLocal = integrityTruth.replayRecoveryBudgetExhausted();
        long replayHardFaultBudgetUsed = integrityTruth.replayHardFaultBudgetUsed();
        int replayHardFaultBudgetRemaining = integrityTruth.replayHardFaultBudgetRemaining();
        boolean replayHardFaultBudgetExhaustedLocal = integrityTruth.replayHardFaultBudgetExhausted();
        String replayHardFaultTruth = integrityTruth.replayHardFaultTruth();
        String execMode = runtimeTruth.execMode();
        long paperTrades = telemetry != null ? telemetry.paperTrades() : 0L;
        long paperEntryFills = telemetry != null ? telemetry.paperEntryFills() : 0L;
        long paperExitFills = telemetry != null ? telemetry.paperExitFills() : 0L;
        long paperEntryTimeouts = telemetry != null ? telemetry.paperEntryTimeouts() : 0L;
        double paperPnlTicks = telemetry != null ? telemetry.paperPnlTicksTotal() : 0.0;
        double paperPnlUsd = telemetry != null ? telemetry.paperPnlUsdTotal() : 0.0;
        com.asd.v12_2.core.strategy.StrategyFsm fsm = ctx != null ? ctx.getStrategyFsm() : null;
        long cooldownRemainingMs = fsm != null ? fsm.cooldownRemainingMs(nowNs) : 0L;
        String cooldownReason = fsm != null ? fsm.getCooldownReason() : "";
        long replayAdjacentCompose = telemetry != null ? telemetry.replayAdjacentSweepCompose() : 0L;
        long replayAdjacentComposeClusters = telemetry != null ? telemetry.replayAdjacentSweepComposeClusters() : 0L;
        long replayAdjacentComposeGapSavedMs = telemetry != null ? telemetry.replayAdjacentSweepComposeGapNs() / 1_000_000L : 0L;
        long replayAdjacentComposeLevelsAdded = telemetry != null ? telemetry.replayAdjacentSweepComposeLevelsAdded() : 0L;
        long staleFiringRepair = telemetry != null ? telemetry.staleFiringRepair() : 0L;
        String lastFiredAdmissionPath = telemetry != null ? telemetry.lastFiredAdmissionPath().label() : "none";
        String lastSentAdmissionPath = telemetry != null ? telemetry.lastSentAdmissionPath().label() : "none";
        String activePaperAdmissionPath = telemetry != null ? telemetry.activePaperAdmissionPath().label() : "none";
        String lastPaperAdmissionPath = telemetry != null ? telemetry.lastPaperTradeAdmissionPath().label() : "none";
        String lastReplayNearThresholdAdmissionPath = telemetry != null
                ? telemetry.lastReplayNearThresholdContinuationPath().label() : "none";
        String replayNearThresholdAdmissionPathSummary = telemetry != null
                ? telemetry.replayNearThresholdContinuationAdmissionPathSummary() : "none";
        String blockedNoAbsAdmissionPathSummary = telemetry != null
                ? telemetry.blockedNoAbsorptionAdmissionPathSummary() : "none";
        String noDisplacementAdmissionPathSummary = telemetry != null
                ? telemetry.noDisplacementAdmissionPathSummary() : "none";
        String blockedNoAbsPlaybookSummary = telemetry != null
                ? telemetry.blockedNoAbsorptionPlaybookSummary() : "none";
        String noDisplacementPlaybookSummary = telemetry != null
                ? telemetry.noDisplacementPlaybookSummary() : "none";
        String firedAdmissionPathSummary = telemetry != null ? telemetry.firedAdmissionPathSummary() : "none";
        String paperTargetAdmissionPathSummary = telemetry != null ? telemetry.paperTargetAdmissionPathSummary() : "none";
        String paperStopAdmissionPathSummary = telemetry != null ? telemetry.paperStopAdmissionPathSummary() : "none";
        String paperTimeoutAdmissionPathSummary = telemetry != null ? telemetry.paperTimeoutAdmissionPathSummary() : "none";
        String lastFiredPlaybook = telemetry != null ? telemetry.lastFiredPlaybook().label() : "none";
        String lastSentPlaybook = telemetry != null ? telemetry.lastSentPlaybook().label() : "none";
        String activePaperPlaybook = telemetry != null ? telemetry.activePaperPlaybook().label() : "none";
        String lastPaperPlaybook = telemetry != null ? telemetry.lastPaperTradePlaybook().label() : "none";
        String firedPlaybookSummary = telemetry != null ? telemetry.firedPlaybookSummary() : "none";
        String paperTargetPlaybookSummary = telemetry != null ? telemetry.paperTargetPlaybookSummary() : "none";
        String paperStopPlaybookSummary = telemetry != null ? telemetry.paperStopPlaybookSummary() : "none";
        String paperTimeoutPlaybookSummary = telemetry != null ? telemetry.paperTimeoutPlaybookSummary() : "none";
        String lastEntryFillMode = telemetry != null ? telemetry.lastPaperEntryFillMode().label() : "none";
        String activeEntryFillMode = telemetry != null ? telemetry.activePaperFillMode().label() : "none";
        String lastTradeFillMode = telemetry != null ? telemetry.lastPaperTradeFillMode().label() : "none";
        String paperEntryFillModeSummary = telemetry != null ? telemetry.paperEntryFillModeSummary() : "none";
        String paperTargetFillModeSummary = telemetry != null ? telemetry.paperTargetFillModeSummary() : "none";
        String paperStopFillModeSummary = telemetry != null ? telemetry.paperStopFillModeSummary() : "none";
        String paperTimeoutFillModeSummary = telemetry != null ? telemetry.paperTimeoutFillModeSummary() : "none";
        String strictPathSummary = telemetry != null ? telemetry.strictPathSummary() : "none";
        velox.api.layer1.common.Log.info(String.format(
                "%s alive=1 ingressIntervals=%d engineIntervals=%d processed=%d lastIntervalAgoMs=%d "
                        + "consumerTid=%d ringSizeBytes=%d bookSize=%d bestBid=%d bestAsk=%d integrityState=%s "
                        + "enabled=%s engineState=%s positionState=%s fsm=%s tradingEnabled=%s integrityHoldoffActive=%s integrityHoldoffMs=%d forceReplay=%s debugForce=%s replayValidationMode=%s bypassSelectionMl=%s "
                        + "replayRebuildPhase=%s replayRebuildEvents=%d replayRebuildRetries=%d replayRebuildLastValidation=%s replayRebuildOrphans=%d replayRebuildMismatches=%d "
                        + "replayRecoveryStableOkWindows=%d replayRecoveryFailures=%d replayRecoveryBudgetUsed=%d replayRecoveryBudgetRemaining=%d replayRecoveryBudgetExhausted=%s lastRecoveryFailureReason=%s replayRecentBurstMemoryApplied=%d replayPostRebuildQuietSuppressions=%d "
                        + "replayHardFaultObserved=%d replayHardFaultSuppressedQuietWindow=%d replayHardFaultSuppressedBurstMemory=%d replayHardFaultRecoveryFailures=%d replayHardFaultBudgetUsed=%d replayHardFaultBudgetRemaining=%d replayHardFaultBudgetExhausted=%s replayStableOkWindowsAfterHardFault=%d lastHardFaultRecoveryFailureReason=%s replayHardFaultTruth=%s "
                        + "mboAddSeen=%d mboReplaceSeen=%d mboCancelSeen=%d "
                        + "mboDroppedDueToResync=%d captureDropped=%d execMode=%s paperTrades=%d paperEntryFills=%d paperExitFills=%d paperEntryTimeouts=%d paperPnlTicks=%.2f paperPnlUsd=%.2f "
                        + "cooldownRemainingMs=%d cooldownReason=%s "
                        + "exec=[sent=%d acks=%d rejects=%d cancels=%d fills=%d activeEntry=%s working=%s activeOco=%d lastOrderActionNs=%d] "
                        + "telemetry=[replaceSeen=%d replaceFound=%d "
                        + "replaceSamePrice=%d replaceSizeIncrease=%d replaceSizeDecrease=%d "
                        + "replacePriceChange=%d replaceNotFound=%d reloadDetected=%d "
                        + "reloadReplace=%d reloadCancelAdd=%d absAttempted=%d "
                        + "absPromoted=%d abs=%d sweep=%d replaySparseBridge=%d replaySparseBridgeClusters=%d replaySparseGapSavedMs=%d replayAdjacentCompose=%d replayAdjacentComposeClusters=%d replayAdjacentComposeGapSavedMs=%d replayAdjacentComposeLevelsAdded=%d sweepSingleLevel=%d sweepInto=%d armed=%d validated=%d fired=%d "
                        + "sent=%d rejected=%d rejectMinVol=%d rejectSweepWindow=%d rejectSweepWindowReplayLate=%d rejectSweepWindowStrict=%d replaySweepWindowSoftContinuation=%d replayLongVacuumSweepWindowSoftContinuation=%d replaySweepWindowGraceApplied=%d replaySparseDistributionReferenceWindows=%d rejectMinLevels=%d "
                        + "rejectZSweep=%d rejectDistConfidence=%d rejectGuardrail=%d rejectPDir=%d rejectPFill=%d rejectRisk=%d rejectArtifactFade=%d rejectComposedFade=%d rejectStrictFade=%d rejectShortVacuum=%d riskPositionLimit=%d riskConsecLoss=%d riskMaxTrades=%d riskMaxRejects=%d riskMaxDailyLoss=%d lastRiskReason=%s riskInventory=%d riskConsecLosses=%d riskTradesWindow=%d riskRejectsWindow=%d riskSessionPnl=%.2f "
                        + "ignoredCancelEvicted=%d ignoredReplaceEvicted=%d ignoredCancelRetired=%d ignoredReplaceRetired=%d ignoredCancelReplayClear=%d ignoredReplaceReplayClear=%d "
                        + "ignoredCancelSeenBeforeEvictInReplay=%d ignoredReplaceSeenBeforeEvictInReplay=%d ignoredReplaceNeverSeenInReplay=%d "
                        + "orphanCancelMiss=%d orphanCancelMissKeyAbsent=%d orphanCancelMissSeenBefore=%d orphanCancelMissNeverSeen=%d "
                        + "orphanCancelSeenBeforeCancel=%d orphanCancelSeenBeforeTrade=%d orphanCancelSeenBeforeEvict=%d orphanCancelSeenBeforeReplayClear=%d orphanCancelSeenBeforeUnknown=%d "
                        + "orphanCancelMissFpMismatchLive=%d orphanCancelMissFpMismatchTombstone=%d orphanCancelMissDuringReplayRecovery=%d ignoredCancelNeverSeenInReplay=%d "
                        + "orphanReplaceMiss=%d orphanReplaceUpsert=%d "
                        + "tradeAggressorFlippedByBook=%d tradeMismatchNoLevel=%d tradeMismatchNoLevelOppositeTouch=%d tradeMismatchNoLevelInsideSpread=%d tradeMismatchNoLevelInsideSpreadDisplacedTouch=%d tradeMismatchNoLevelInsideSpreadMidGap=%d tradeMismatchNoLevelOffBook=%d "
                        + "tradeMismatchEmptyLevel=%d tradeMismatchInsufficientQty=%d tradeMismatchInsufficientQtyAtTouch=%d tradeMismatchInsufficientQtyAwayFromTouch=%d tradeMismatchDuringReplayRecovery=%d ignoredTradeMismatchNoLevelInsideSpreadDisplacedTouch=%d ignoredTradeMismatchNoLevelInsideSpreadMidGap=%d ignoredTradeMismatchNoLevelOffBook=%d ignoredTradeMismatchNoLevelOffBookEmptyBook=%d ignoredTradeMismatchNoLevelOffBookOneSided=%d ignoredTradeMismatchInsufficientQtyAtTouch=%d tradesOutsideWindow=%d "
                        + "blockNoAbs=%d replayNearThresholdAbsorptionContinuation=%d replayLongVacuumAbsorptionContinuation=%d blockSweepNotIntoAbs=%d suppressedScoreBelowRearm=%d suppressedWrongSideRearm=%d suppressedStaleRearm=%d suppressedNoDisplacementRearm=%d suppressedPDirRearm=%d suppressedPFillRearm=%d frozenLocalEndTouchTruthUsed=%d extendedNoDisplacementObservation=%d strongNoDisplacementZoneParked=%d parkedZoneHits=%d parkedZoneReleasedByExpiry=%d parkedZoneReleasedByDelta=%d parkedZoneReleasedByAnchorShift=%d parkedZoneReleasedByMajorAnchorShift=%d parkedZoneMinorAnchorDriftIgnored=%d parkedZoneExtendedOnHit=%d parkedZoneStrongDurationApplied=%d staleFiringRepair=%d blockIntegrity=%d integrityBlocksDueToActiveState=%d integrityBlocksDueToHoldoff=%d integrityBlocksDueToRecoveryCooldown=%d integrityBlocksDueToStaleCarry=%d integrityBlocksCleared=%d integrityLatestBlockCause=%s blockCooldown=%d blockRisk=%d blockWarmup=%d replayTinyOrphanIntervalsIgnored=%d replayTinyMismatchIntervalsIgnored=%d replayMediumOrphanIntervalsIgnored=%d replayMediumMismatchIntervalsIgnored=%d replayBurstOrphanIntervalsIgnored=%d replayBurstMismatchIntervalsIgnored=%d replayRecentOrphanBurstMemoryApplied=%d replayRecentMismatchBurstMemoryApplied=%d replayPostRecoveryCooldownApplied=%d replayRecentRecoveryFamilyMemoryApplied=%d replayPostRecoveryCooldownIntervalsRemaining=%d replaySoftPostRecoveryCooldownApplied=%d replaySoftFamilyMemoryApplied=%d replaySoftCooldownIntervalsRemaining=%d replayResyncRecoveryDeferredIntervals=%d replayResyncObservedOrphanIntervals=%d replayResyncObservedMismatchIntervals=%d replayResyncObservedMixedSoftIntervals=%d replayResyncObservedCrossedBookIntervals=%d integritySuspectTransitionsOrphanUpdate=%d integritySuspectTransitionsLiquidityMismatch=%d replaySoftFastRecoverableSuspects=%d replaySoftFastRecoveries=%d integrityLastIntervalOrphanActivityCount=%d integrityLastIntervalLiquidityMismatchCount=%d integrityLastIntervalMismatchMaxRemaining=%d "
                        + "absFailNoLevel=%d absFailScoreBelow=%d absFailWrongSide=%d absFailNotInRange=%d absFailStale=%d noDisplacement=%d "
                        + "impactProximityTicks=%d last=%s]",
                logPrefix("ALIVE"),
                ingressIntervals,
                count,
                processed,
                agoMs,
                consumerTid,
                localEngine.ringSizeBytes(),
                localEngine.bookSize(),
                localEngine.bestBid(),
                localEngine.bestAsk(),
                integrityState,
                engineEnabled,
                engineState,
                positionState,
                fsmState,
                tradingEnabled,
                integrityHoldoff,
                integrityHoldoffMs,
                forceReplay,
                debugForce,
                replayValidationModeAlive,
                bypassSelectionMlAlive,
                replayRebuildPhase,
                replayRebuildEvents,
                replayRebuildRetries,
                replayRebuildLastValidation,
                replayRebuildOrphans,
                replayRebuildMismatches,
                replayRecoveryStableOkWindows,
                replayRecoveryFailures,
                replayRecoveryBudgetUsed,
                replayRecoveryBudgetRemaining,
                replayRecoveryBudgetExhaustedLocal,
                lastRecoveryFailureReason != null ? lastRecoveryFailureReason : com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE,
                replayRecentBurstMemoryApplied,
                replayPostRebuildQuietSuppressions,
                replayHardFaultObserved,
                replayHardFaultSuppressedQuietWindow,
                replayHardFaultSuppressedBurstMemory,
                replayHardFaultRecoveryFailures,
                replayHardFaultBudgetUsed,
                replayHardFaultBudgetRemaining,
                replayHardFaultBudgetExhaustedLocal,
                replayStableOkWindowsAfterHardFault,
                lastHardFaultRecoveryFailureReason != null
                        ? lastHardFaultRecoveryFailureReason
                        : com.asd.v12_2.core.integrity.DataIntegrityFsm.Reason.NONE,
                replayHardFaultTruth,
                mboAddSeen,
                mboReplaceSeen,
                mboCancelSeen,
                mboDroppedResync,
                localEngine.captureDroppedRecords(),
                execMode,
                paperTrades,
                paperEntryFills,
                paperExitFills,
                paperEntryTimeouts,
                paperPnlTicks,
                paperPnlUsd,
                cooldownRemainingMs,
                cooldownReason != null ? cooldownReason : "",
                sent,
                orderAcks,
                rejected,
                orderCancels,
                orderFills,
                activeEntry,
                workingOrder,
                activeOcoPairs,
                lastOrderActionNs,
                replaceSeen,
                replaceFound,
                replaceSamePrice,
                replaceSizeIncrease,
                replaceSizeDecrease,
                replacePriceChange,
                replaceNotFound,
                reloadDetected,
                reloadDetectedReplace,
                reloadDetectedCancelAdd,
                absAttempted,
                absPromoted,
                absorption,
                sweep,
                replaySparseSweepBridge,
                replaySparseSweepBridgeClusters,
                replaySparseSweepGapSavedMs,
                replayAdjacentCompose,
                replayAdjacentComposeClusters,
                replayAdjacentComposeGapSavedMs,
                replayAdjacentComposeLevelsAdded,
                singleLevelSweepClusters,
                sweepInto,
                armed,
                validated,
                fired,
                sent,
                rejected,
                rejectMinVol,
                rejectSweepWindow,
                rejectSweepWindowReplayLate,
                rejectSweepWindowStrict,
                replaySweepWindowSoftContinuation,
                replayLongVacuumSweepWindowSoftContinuation,
                replaySweepWindowGraceApplied,
                replaySparseDistributionReferenceWindows,
                rejectMinLevels,
                rejectZSweep,
                rejectDistConfidence,
                rejectGuardrail,
                rejectPDir,
                rejectPFill,
                rejectRisk,
                rejectArtifactFade,
                rejectComposedFade,
                rejectStrictFade,
                rejectShortVacuum,
                riskPositionLimit,
                riskConsecutiveLoss,
                riskMaxTrades,
                riskMaxRejects,
                riskMaxDailyLoss,
                lastRiskReasonAlive != null ? lastRiskReasonAlive : RiskManager.RiskReason.NONE,
                riskStatus != null ? riskStatus.currentInventory() : 0,
                riskStatus != null ? riskStatus.consecutiveLosses() : 0,
                riskStatus != null ? riskStatus.windowTrades() : 0,
                riskStatus != null ? riskStatus.windowRejections() : 0,
                riskStatus != null ? riskStatus.cumulativeSessionPnl() : 0.0,
                ignoredCancelEvicted,
                ignoredReplaceEvicted,
                ignoredCancelRetired,
                ignoredReplaceRetired,
                ignoredCancelReplayClear,
                ignoredReplaceReplayClear,
                ignoredCancelSeenBeforeEvictInReplay,
                ignoredReplaceSeenBeforeEvictInReplay,
                ignoredReplaceNeverSeenInReplay,
                orphanCancelMiss,
                orphanCancelMissKeyAbsent,
                orphanCancelMissSeenBefore,
                orphanCancelMissNeverSeen,
                orphanCancelMissSeenBeforeCancel,
                orphanCancelMissSeenBeforeTrade,
                orphanCancelMissSeenBeforeEvict,
                orphanCancelMissSeenBeforeReplayClear,
                orphanCancelMissSeenBeforeUnknown,
                orphanCancelMissFpMismatchLive,
                orphanCancelMissFpMismatchTombstone,
                orphanCancelMissDuringReplayRecovery,
                ignoredCancelNeverSeenInReplay,
                orphanReplaceMiss,
                orphanReplaceUpsert,
                tradeAggressorFlippedByBook,
                tradeMismatchNoLevel,
                tradeMismatchNoLevelOppositeTouch,
                tradeMismatchNoLevelInsideSpread,
                tradeMismatchNoLevelInsideSpreadDisplacedTouch,
                tradeMismatchNoLevelInsideSpreadMidGap,
                tradeMismatchNoLevelOffBook,
                tradeMismatchEmptyLevel,
                tradeMismatchInsufficientQty,
                tradeMismatchInsufficientQtyAtTouch,
                tradeMismatchInsufficientQtyAwayFromTouch,
                tradeMismatchDuringReplayRecovery,
                ignoredTradeMismatchNoLevelInsideSpreadDisplacedTouch,
                ignoredTradeMismatchNoLevelInsideSpreadMidGap,
                ignoredTradeMismatchNoLevelOffBook,
                ignoredTradeMismatchNoLevelOffBookEmptyBook,
                ignoredTradeMismatchNoLevelOffBookOneSided,
                ignoredTradeMismatchInsufficientQtyAtTouch,
                tradesOutsideWindow,
                blockedNoAbs,
                replayNearThresholdAbsorptionContinuation,
                replayLongVacuumAbsorptionContinuation,
                blockedSweepNotIntoAbs,
                suppressedScoreBelowRearm,
                suppressedWrongSideRearm,
                suppressedStaleRearm,
                suppressedNoDisplacementRearm,
                suppressedPDirRearm,
                suppressedPFillRearm,
                frozenLocalEndTouchTruthUsed,
                extendedNoDisplacementObservation,
                strongNoDisplacementZoneParked,
                parkedZoneHits,
                parkedZoneReleasedByExpiry,
                parkedZoneReleasedByDelta,
                parkedZoneReleasedByAnchorShift,
                parkedZoneReleasedByMajorAnchorShift,
                parkedZoneMinorAnchorDriftIgnored,
                parkedZoneExtendedOnHit,
                parkedZoneStrongDurationApplied,
                staleFiringRepair,
                blockedIntegrity,
                integrityBlocksDueToState,
                integrityBlocksDueToHoldoff,
                integrityBlocksDueToRecoveryCooldown,
                integrityBlocksDueToStaleCarry,
                integrityBlocksCleared,
                latestIntegrityBlockCause,
                blockedCooldown,
                blockedRisk,
                blockedWarmup,
                replayTinyOrphanIntervalsIgnored,
                replayTinyMismatchIntervalsIgnored,
                replayMediumOrphanIntervalsIgnored,
                replayMediumMismatchIntervalsIgnored,
                replayBurstOrphanIntervalsIgnored,
                replayBurstMismatchIntervalsIgnored,
                replayRecentOrphanBurstMemoryApplied,
                replayRecentMismatchBurstMemoryApplied,
                replayPostRecoveryCooldownApplied,
                replayRecentRecoveryFamilyMemoryApplied,
                replayPostRecoveryCooldownIntervalsRemaining,
                replaySoftPostRecoveryCooldownApplied,
                replaySoftFamilyMemoryApplied,
                replaySoftCooldownIntervalsRemaining,
                replayResyncRecoveryDeferredIntervals,
                replayResyncObservedOrphanIntervals,
                replayResyncObservedMismatchIntervals,
                replayResyncObservedMixedSoftIntervals,
                replayResyncObservedCrossedBookIntervals,
                integritySuspectTransitionsOrphanUpdate,
                integritySuspectTransitionsLiquidityMismatch,
                replaySoftFastRecoverableSuspects,
                replaySoftFastRecoveries,
                integrityLastIntervalOrphanActivityCount,
                integrityLastIntervalLiquidityMismatchCount,
                integrityLastIntervalMismatchMaxRemaining,
                telemetry != null ? telemetry.absFailNoLevel() : 0,
                telemetry != null ? telemetry.absFailScoreBelow() : 0,
                telemetry != null ? telemetry.absFailWrongSide() : 0,
                telemetry != null ? telemetry.absFailNotInRange() : 0,
                telemetry != null ? telemetry.absFailStale() : 0,
                telemetry != null ? telemetry.noDisplacement() : 0,
                ctx != null ? ctx.getImpactProximityTicks() : 0,
                lastReason));
        velox.api.layer1.common.Log.info(String.format(
                "%s lastFired=%s lastSent=%s activePaper=%s lastPaper=%s lastReplayNearThreshold=%s replayNearThresholdByPath=%s blockNoAbsByPath=%s noDispByPath=%s blockNoAbsByPlaybook=%s noDispByPlaybook=%s firedByPath=%s targetByPath=%s stopByPath=%s timeoutByPath=%s firedByPlaybook=%s targetByPlaybook=%s stopByPlaybook=%s timeoutByPlaybook=%s lastFillMode=%s activeFillMode=%s lastTradeFillMode=%s fillsByMode=%s targetByFillMode=%s stopByFillMode=%s timeoutByFillMode=%s lastFiredPlaybook=%s lastSentPlaybook=%s activePaperPlaybook=%s lastPaperPlaybook=%s strictPathSummary=%s",
                logPrefix("ADMISSION"),
                lastFiredAdmissionPath,
                lastSentAdmissionPath,
                activePaperAdmissionPath,
                lastPaperAdmissionPath,
                lastReplayNearThresholdAdmissionPath,
                replayNearThresholdAdmissionPathSummary,
                blockedNoAbsAdmissionPathSummary,
                noDisplacementAdmissionPathSummary,
                blockedNoAbsPlaybookSummary,
                noDisplacementPlaybookSummary,
                firedAdmissionPathSummary,
                paperTargetAdmissionPathSummary,
                paperStopAdmissionPathSummary,
                paperTimeoutAdmissionPathSummary,
                firedPlaybookSummary,
                paperTargetPlaybookSummary,
                paperStopPlaybookSummary,
                paperTimeoutPlaybookSummary,
                lastEntryFillMode,
                activeEntryFillMode,
                lastTradeFillMode,
                paperEntryFillModeSummary,
                paperTargetFillModeSummary,
                paperStopFillModeSummary,
                paperTimeoutFillModeSummary,
                lastFiredPlaybook,
                lastSentPlaybook,
                activePaperPlaybook,
                lastPaperPlaybook,
                strictPathSummary));
    }

    private void logReplayRebuildIfNeeded(Engine localEngine) {
        long eventVersion = localEngine.replayRebuildEventVersion();
        if (eventVersion <= 0L || eventVersion == lastReplayRebuildEventVersion) {
            return;
        }
        lastReplayRebuildEventVersion = eventVersion;
        String line = localEngine.replayRebuildLatestEventLogLine();
        if (line == null || line.isBlank()) {
            return;
        }
        if (line.contains(" failed ")) {
            velox.api.layer1.common.Log.warn(line);
        } else {
            velox.api.layer1.common.Log.info(line);
        }
    }

    private static String shortInstanceId() {
        String raw = UUID.randomUUID().toString().replace("-", "");
        return raw.length() > 8 ? raw.substring(0, 8) : raw;
    }

    private static AddonArtifactInfo resolveAddonArtifactInfo() {
        AddonArtifactInfo artifactInfo = cachedArtifactInfo;
        if (artifactInfo != null) {
            return artifactInfo;
        }
        artifactInfo = AddonArtifactInfo.resolve(AsdAddon.class, AsdAddon.class.getName());
        cachedArtifactInfo = artifactInfo;
        return artifactInfo;
    }

    static boolean hasStaleReplaySettings(boolean replayMode, Integer settingsSchema) {
        return replayMode && (settingsSchema == null || settingsSchema < CURRENT_SETTINGS_SCHEMA);
    }

    private static String resolveTradingSupported(Api api) {
        if (api == null) {
            return "unknown";
        }
        try {
            Layer1ApiProvider provider = api.getProvider();
            if (provider == null) {
                return "unknown";
            }
            Layer1ApiProviderSupportedFeatures features = provider.getSupportedFeatures();
            if (features == null) {
                return "unknown";
            }
            return String.valueOf(features.trading);
        } catch (Throwable ignored) {
            return "unknown";
        }
    }

    private void checkConsumerStall(Engine localEngine) {
        long engineIntervals = localEngine.intervalCount();
        if (engineIntervals == lastEngineIntervalCount) {
            stallIntervalCount++;
            if (stallIntervalCount >= STALL_INTERVAL_THRESHOLD) {
                velox.api.layer1.common.Log.error(String.format(
                        "%s ERROR: engine consumer stall suspected ringSizeBytes=%d processedEvents=%d "
                                + "lastMsgType=%d lastDispatchNs=%d integrityState=%s",
                        logPrefix("INTEGRITY"),
                        localEngine.ringSizeBytes(),
                        localEngine.processedEvents(),
                        localEngine.lastMsgType(),
                        localEngine.lastDispatchNs(),
                        localEngine.integrityState()));
                stallIntervalCount = 0L;
            }
            return;
        }
        stallIntervalCount = 0L;
        lastEngineIntervalCount = engineIntervals;
    }

    private static int parseJavaMajor(String rawVersion) {
        if (rawVersion == null || rawVersion.trim().isEmpty()) {
            return -1;
        }
        String trimmed = rawVersion.trim();
        try {
            if (trimmed.startsWith("1.")) {
                String[] parts = trimmed.split("\\.");
                return parts.length > 1 ? Integer.parseInt(parts[1]) : -1;
            }
            int dot = trimmed.indexOf('.');
            String major = dot > 0 ? trimmed.substring(0, dot) : trimmed;
            return Integer.parseInt(major);
        } catch (NumberFormatException ignored) {
            return -1;
        }
    }

    private static long resolveHeartbeatEveryIntervals() {
        String raw = firstNonEmpty(System.getProperty(PROP_HEARTBEAT_EVERY_INTERVALS),
                System.getenv(ENV_HEARTBEAT_EVERY_INTERVALS));
        if (raw == null || raw.isEmpty()) {
            return 10L;
        }
        try {
            long value = Long.parseLong(raw.trim());
            return value > 0 ? value : 10L;
        } catch (NumberFormatException ignored) {
            return 10L;
        }
    }

    private static String detectBookmapApiVersion(Api api) {
        if (api == null) {
            return "unknown";
        }
        String[] methodNames = { "getVersion", "getApiVersion", "getBookmapVersion" };
        for (String methodName : methodNames) {
            try {
                java.lang.reflect.Method method = api.getClass().getMethod(methodName);
                Object value = method.invoke(api);
                if (value != null) {
                    return value.toString();
                }
            } catch (Exception ignored) {
            }
        }
        return "unknown";
    }

    private void handleCallbackFailure(Throwable t) {
        velox.api.layer1.common.Log.error(logPrefixBase() + " Callback failure", t);
        ingress.halt();
        StrategyContext localState = stateMachine;
        if (localState != null) {
            try {
                localState.onHalt();
            } catch (Exception ignored) {
            }
        }
    }
}
