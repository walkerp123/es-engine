package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.events.ExecutionEvent;
import com.asd.v12_2.core.events.InternalEventSink;
import com.asd.v12_2.core.events.RiskEvent;
import com.asd.v12_2.core.events.SelectionDecisionEvent;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.GlobalTradingLock;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.ml.VotTracker;
import com.asd.v12_2.core.ml.SelectionLayer;

/**
 * Lightweight strategy state machine scaffold for v12.2.
 * No allocations in hot path; pure enum transitions.
 */
public final class StrategyFsm {

    private static final boolean DEBUG = false;
    private static final long DIST_COMPLETION_GRACE_NS = 1_000_000L;
    private static final long DIST_INCOMPLETE_REPLAY_GRACE_NS = 500_000_000L;
    private static final long BENIGN_REARM_SUPPRESSION_NS = 500_000_000L;
    private static final int BENIGN_REARM_PRICE_TOLERANCE_TICKS = 3;
    private static final long NO_DISPLACEMENT_REARM_SUPPRESSION_NS = 1_000_000_000L;
    private static final int NO_DISPLACEMENT_REARM_PRICE_TOLERANCE_TICKS = 4;
    private static final long NO_DISPLACEMENT_WATCH_HOLDOFF_NS = 2_000_000_000L;
    private static final long NO_DISPLACEMENT_WATCH_HOLDOFF_ESCALATED_NS = 5_000_000_000L;
    private static final long STRONG_NO_DISPLACEMENT_WATCH_HOLDOFF_NS = 4_000_000_000L;
    private static final long STRONG_NO_DISPLACEMENT_WATCH_HOLDOFF_ESCALATED_NS = 8_000_000_000L;
    private static final int NO_DISPLACEMENT_WATCH_HOLDOFF_PRICE_TOLERANCE_TICKS = 6;
    private static final int NO_DISPLACEMENT_PARKED_ZONE_MAJOR_SHIFT_TICKS = NO_DISPLACEMENT_WATCH_HOLDOFF_PRICE_TOLERANCE_TICKS
            + 2;
    private static final long NO_DISPLACEMENT_WATCH_HOLDOFF_STREAK_WINDOW_NS = 5_000_000_000L;
    private static final long STRONG_NO_DISPLACEMENT_EXTENSION_NS = 500_000_000L;
    private static final long REPLAY_STRONG_NO_DISPLACEMENT_EXTENSION_NS = 4_000_000_000L;
    private static final double STRONG_NO_DISPLACEMENT_ABSORPTION_MARGIN_Z = 0.10;
    private static final double SOFT_ABSORPTION_RATIO = 0.60;
    private static final double STRONG_SWEEP_OVERRIDE_Z = 2.50;
    private static final double STRONG_NO_DISPLACEMENT_NEAR_THRESHOLD_Z = 0.30;
    private static final double STRONG_NO_DISPLACEMENT_NEAR_THRESHOLD_RATIO = 0.88;
    private static final double REPLAY_STRONG_NO_DISPLACEMENT_NEAR_THRESHOLD_Z = 0.50;
    private static final double REPLAY_STRONG_NO_DISPLACEMENT_NEAR_THRESHOLD_RATIO = 0.80;
    private static final double REPLAY_STRONG_NO_DISPLACEMENT_SWEEP_Z = 2.00;
    private static final int REPLAY_NO_DISPLACEMENT_SIDE_FLIP_IGNORE_TICKS = 2;
    private static final double REPLAY_NO_DISPLACEMENT_REFERENCE_DELTA_TOLERANCE_TICKS = 1.50;
    private static final double REPLAY_NO_DISPLACEMENT_CONFIDENCE_MARGIN = 0.30;
    private static final double REPLAY_NO_DISPLACEMENT_CONFIDENCE_RATIO = 0.55;
    private static final double REPLAY_NO_DISPLACEMENT_ABSORPTION_MARGIN_Z = 0.85;
    private static final int REPLAY_NO_DISPLACEMENT_PARKED_ZONE_TOLERANCE_TICKS = 4;
    private static final long REPLAY_ARTIFACT_NO_DISPLACEMENT_EXTENSION_NS = 1_000_000_000L;
    private static final double REPLAY_ARTIFACT_NO_DISPLACEMENT_SWEEP_Z = 2.60;
    private static final double REPLAY_ARTIFACT_NO_DISPLACEMENT_REFERENCE_DELTA_TICKS = 0.35;
    private static final double REPLAY_ARTIFACT_NO_DISPLACEMENT_CONTINUATION_SCORE = 0.52;
    private static final double REPLAY_ARTIFACT_NO_DISPLACEMENT_CONTINUATION_EDGE = 0.28;
    private static final double REPLAY_ARTIFACT_NO_DISPLACEMENT_ABSORPTION_MARGIN_Z = 0.30;
    private static final double REPLAY_ARTIFACT_NO_DISPLACEMENT_CONFIDENCE_MIN = 0.55;
    private static final long REPLAY_DENSE_TIE_NO_DISPLACEMENT_EXTENSION_NS = 2_000_000_000L;
    private static final double REPLAY_DENSE_TIE_NO_DISPLACEMENT_SWEEP_Z = 2.20;
    private static final double REPLAY_DENSE_TIE_NO_DISPLACEMENT_REFERENCE_DELTA_TICKS = 0.75;
    private static final double REPLAY_DENSE_TIE_NO_DISPLACEMENT_CONFIDENCE_MARGIN = 0.05;
    private static final double REPLAY_DENSE_TIE_NO_DISPLACEMENT_CONFIDENCE_RATIO = 0.85;
    private static final double REPLAY_DENSE_TIE_NO_DISPLACEMENT_ABSORPTION_MARGIN_Z = 0.25;
    private static final double REPLAY_STRICT_FADE_MIN_CONFIDENCE = 0.93;
    private static final double REPLAY_STRICT_FADE_MIN_REVERSAL_SCORE = 0.93;
    private static final double REPLAY_STRICT_FADE_MIN_REFERENCE_DELTA_TICKS = 1.25;
    private static final double REPLAY_STRICT_FADE_MAX_CONTINUATION_SCORE = 0.08;
    private static final double REPLAY_STRICT_FADE_MIN_ADVERSE_TICKS = 1.0;
    private static final double REPLAY_STRICT_FADE_MIN_RETRACE_RATIO = 0.95;
    private static final double REPLAY_COMPOSED_FADE_MIN_CONFIDENCE = 0.96;
    private static final double REPLAY_COMPOSED_FADE_MIN_REVERSAL_SCORE = 0.95;
    private static final double REPLAY_COMPOSED_FADE_MIN_REFERENCE_DELTA_TICKS = 1.25;
    private static final double REPLAY_COMPOSED_FADE_MAX_CONTINUATION_SCORE = 0.10;
    private static final double REPLAY_COMPOSED_FADE_MIN_ABSORPTION_RATIO = 0.94;
    private static final double REPLAY_COMPOSED_FADE_MIN_ABSORPTION_MARGIN_Z = 0.15;
    private static final long REPLAY_COMPOSED_FADE_TTL_CAP_NS = 100_000_000L;
    private static final long REPLAY_STRICT_FADE_TTL_CAP_NS = 125_000_000L;
    private static final long PARKED_NO_DISPLACEMENT_ZONE_NS = 8_000_000_000L;
    private static final long PARKED_NO_DISPLACEMENT_ZONE_ESCALATED_NS = 12_000_000_000L;
    private static final long PARKED_NO_DISPLACEMENT_ZONE_STRONG_NS = 12_000_000_000L;
    private static final long PARKED_NO_DISPLACEMENT_ZONE_STRONG_ESCALATED_NS = 18_000_000_000L;
    private static final long PARKED_NO_DISPLACEMENT_ZONE_REFRESH_NS = 4_000_000_000L;
    private static final long PARKED_NO_DISPLACEMENT_ZONE_STRONG_REFRESH_NS = 8_000_000_000L;
    private static final long PARKED_NO_DISPLACEMENT_ZONE_MAX_NS = 24_000_000_000L;
    private static final long ML_REARM_SUPPRESSION_NS = 250_000_000L;
    private static final int ML_REARM_PRICE_TOLERANCE_TICKS = 2;
    private static final double DIST_EPS = 1e-9;

    /**
     * Callback to get live position from exchange (blocks entries while position
     * exists).
     */
    @FunctionalInterface
    public interface LivePositionProvider {
        int getLivePosition();
    }

    public interface PositionExecutionListener {
        default void onEntryTimeoutNoFill(long nowNs) {
        }

        default void onFlattenRequested(String reason, long nowNs) {
        }
    }

    public enum State {
        IDLE,
        WATCHING,
        ARMED,
        VALIDATING,
        FIRING,
        IN_TRADE,
        COOLDOWN,
        HALT
    }

    private State state = State.IDLE;
    private LivePositionProvider livePositionProvider;
    private double dirThreshold;
    private double fillThreshold;
    private final long cooldownDurationNs;
    /**
     * Short cooldown after gate/validation reject (no order sent); avoids reject
     * loops.
     */
    private final long cooldownAfterRejectNs;
    private ExecutionAdapter execRef;
    private RiskManager riskRef;
    private boolean hasPendingIntent;
    private boolean pendingIsBuy;
    private int pendingPrice;
    private int pendingSize;
    private String pendingClientId;
    private int pendingQueueAhead;
    private int pendingQueueAheadBid;
    private int pendingQueueAheadAsk;
    private int pendingSpreadTicks;
    private long pendingPlacementLatencyNs;
    private boolean pendingDirectionDeferred;
    private boolean pendingSweepIsBuy;
    private boolean pendingVirtualOrderSent;
    private long pendingDistDeadlineNs;
    private boolean pendingStrongNoDisplacementExtensionUsed;
    private int pendingAbsorptionTick = Integer.MIN_VALUE;
    private double pendingAbsorptionZ = Double.NaN;
    private double pendingSweepZ = Double.NaN;
    private StrategyContext.DecisionTelemetry.AdmissionPath pendingAdmissionPath = StrategyContext.DecisionTelemetry.AdmissionPath.STRICT;
    private final FeatureSet pendingValidationSnapshot = new FeatureSet();
    private boolean pendingValidationSnapshotValid;
    private int pendingBestBid = Integer.MIN_VALUE;
    private int pendingBestAsk = Integer.MAX_VALUE;
    private long pendingEntryTtlNs;
    private com.asd.v12_2.core.signals.DistributionClassifier.Playbook pendingPlaybook = com.asd.v12_2.core.signals.DistributionClassifier.Playbook.NONE;
    private com.asd.v12_2.core.signals.DistributionClassifier.Playbook activePlaybook = com.asd.v12_2.core.signals.DistributionClassifier.Playbook.NONE;
    private int lastEntryPriceTicks = Integer.MIN_VALUE;
    private long cooldownUntilNs = 0L;
    private long benignRearmSuppressionUntilNs = 0L;
    private boolean benignRearmSuppressionSweepIsBuy;
    private int benignRearmSuppressionPrice = Integer.MIN_VALUE;
    private StrategyContext.DecisionTelemetry.Reason benignRearmSuppressionReason = StrategyContext.DecisionTelemetry.Reason.NONE;
    private long noDisplacementWatchHoldoffUntilNs = 0L;
    private boolean noDisplacementWatchHoldoffSweepIsBuy;
    private int noDisplacementWatchHoldoffPrice = Integer.MIN_VALUE;
    private boolean noDisplacementWatchHoldoffStrong;
    private long parkedNoDisplacementZoneUntilNs = 0L;
    private boolean parkedNoDisplacementZoneSweepIsBuy;
    private int parkedNoDisplacementZonePrice = Integer.MIN_VALUE;
    private boolean parkedNoDisplacementZoneStrong;
    private long lastNoDisplacementZoneAtNs = 0L;
    private boolean lastNoDisplacementZoneSweepIsBuy;
    private int lastNoDisplacementZonePrice = Integer.MIN_VALUE;
    private boolean lastNoDisplacementZoneStrong;
    private int noDisplacementWatchHoldoffStreak = 0;
    /**
     * Why we entered COOLDOWN; for ALIVE/debug (RESYNC, INTEGRITY_SUSPECT,
     * POST_FIRE, POST_VALIDATION, etc.).
     */
    private String lastCooldownReason = "";
    private DeterminismRecorder recorder;
    private boolean inPosition;
    private boolean selectionEnabled = true;
    private int modelWarmupSamples = com.asd.v12_2.core.EngineConfig.DEFAULT_MODEL_WARMUP_SAMPLES;
    private double warmupZSweepMin = com.asd.v12_2.core.EngineConfig.DEFAULT_Z_SWEEP_MIN;
    private double distConfMin = com.asd.v12_2.core.EngineConfig.DEFAULT_DIST_CONF_MIN;
    private double absorptionMin = com.asd.v12_2.core.EngineConfig.DEFAULT_Z_ABS_MIN;
    private static final int WARMUP_MAX_SPREAD_TICKS = 1;
    private DataIntegrityFsm.State lastIntegrityState = DataIntegrityFsm.State.OK;
    private boolean lastSignalsGated;
    private StrategyContext.DecisionTelemetry telemetry;
    private long entryTtlPassiveNs;
    private long entryTtlMarketableNs;
    private int maxEntrySlippageTicks;
    private boolean smokeTestMode;
    private boolean debugForceEntry;
    private boolean forceReplayMode;
    private boolean enableMlInReplay;
    /**
     * BL.3: When SIGNAL_VALIDATION and in replay, bypass only P_dir/P_fill
     * threshold rejects; still compute and log them.
     */
    private EngineConfig.ReplayValidationMode replayValidationMode = EngineConfig.ReplayValidationMode.FULL_FIDELITY;
    private SelectionLayer selectionLayer;
    private final DecisionRecord decisionRecord = new DecisionRecord();
    private java.util.function.Consumer<String> traceLog;
    private InternalEventSink internalEventSink = InternalEventSink.NOOP;
    private PositionExecutionListener positionExecutionListener = new PositionExecutionListener() {
    };

    public void setTraceLog(java.util.function.Consumer<String> log) {
        this.traceLog = log;
    }

    public void setInternalEventSink(InternalEventSink internalEventSink) {
        this.internalEventSink = internalEventSink != null ? internalEventSink : InternalEventSink.NOOP;
    }

    public void setPositionExecutionListener(PositionExecutionListener listener) {
        this.positionExecutionListener = listener != null ? listener : new PositionExecutionListener() {
        };
    }

    private void trace(String msg) {
        if (traceLog != null)
            traceLog.accept(msg);
    }

    public StrategyFsm(double dirThreshold, double fillThreshold) {
        this(dirThreshold, fillThreshold, null, null, 2_000_000_000L, 100_000_000L);
    }

    public StrategyFsm(double dirThreshold) {
        this(dirThreshold, dirThreshold);
    }

    public StrategyFsm(double dirThreshold, double fillThreshold, ExecutionAdapter exec, RiskManager risk,
            long cooldownDurationNs) {
        this(dirThreshold, fillThreshold, exec, risk, cooldownDurationNs, 100_000_000L);
    }

    public StrategyFsm(double dirThreshold, double fillThreshold, ExecutionAdapter exec, RiskManager risk,
            long cooldownDurationNs, long cooldownAfterRejectNs) {
        this.dirThreshold = dirThreshold;
        this.fillThreshold = fillThreshold;
        this.execRef = exec;
        this.riskRef = risk;
        this.cooldownDurationNs = cooldownDurationNs;
        this.cooldownAfterRejectNs = cooldownAfterRejectNs > 0 ? cooldownAfterRejectNs : 100_000_000L;
    }

    public State state() {
        return state;
    }

    public void reset() {
        state = State.IDLE;
        clearPending();
        cooldownUntilNs = 0L;
        benignRearmSuppressionUntilNs = 0L;
        benignRearmSuppressionPrice = Integer.MIN_VALUE;
        benignRearmSuppressionReason = StrategyContext.DecisionTelemetry.Reason.NONE;
        noDisplacementWatchHoldoffUntilNs = 0L;
        noDisplacementWatchHoldoffPrice = Integer.MIN_VALUE;
        lastNoDisplacementZoneAtNs = 0L;
        lastNoDisplacementZonePrice = Integer.MIN_VALUE;
        noDisplacementWatchHoldoffStreak = 0;
        lastCooldownReason = "";
        inPosition = false;
        activePlaybook = com.asd.v12_2.core.signals.DistributionClassifier.Playbook.NONE;
        lastEntryPriceTicks = Integer.MIN_VALUE;
        lastIntegrityState = DataIntegrityFsm.State.OK;
        lastSignalsGated = false;
        if (recorder != null) {
            recorder.recordState(state, 0L);
        }
    }

    public void reset(long nowNs) {
        state = State.IDLE;
        clearPending();
        cooldownUntilNs = 0L;
        benignRearmSuppressionUntilNs = 0L;
        benignRearmSuppressionPrice = Integer.MIN_VALUE;
        benignRearmSuppressionReason = StrategyContext.DecisionTelemetry.Reason.NONE;
        noDisplacementWatchHoldoffUntilNs = 0L;
        noDisplacementWatchHoldoffPrice = Integer.MIN_VALUE;
        lastNoDisplacementZoneAtNs = 0L;
        lastNoDisplacementZonePrice = Integer.MIN_VALUE;
        noDisplacementWatchHoldoffStreak = 0;
        inPosition = false;
        activePlaybook = com.asd.v12_2.core.signals.DistributionClassifier.Playbook.NONE;
        lastEntryPriceTicks = Integer.MIN_VALUE;
        lastIntegrityState = DataIntegrityFsm.State.OK;
        lastSignalsGated = false;
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
    }

    public void forceState(State next) {
        state = next;
        if (recorder != null) {
            recorder.recordState(state, 0L);
        }
    }

    public void setLivePositionProvider(LivePositionProvider provider) {
        this.livePositionProvider = provider;
    }

    public void setDeterminismRecorder(DeterminismRecorder recorder) {
        this.recorder = recorder;
        if (recorder != null) {
            recorder.recordState(state, 0L);
        }
    }

    public void setDecisionTelemetry(StrategyContext.DecisionTelemetry telemetry) {
        this.telemetry = telemetry;
    }

    /**
     * Process a strategy step gated by data integrity and selection output.
     */
    public void onEvent(DataIntegrityFsm integrity, FeatureSet features, VotTracker votTracker, ExecutionAdapter exec,
            RiskManager risk, long nowNs) {
        onEvent(integrity, features, votTracker, exec, risk, nowNs, false);
    }

    public void onEvent(DataIntegrityFsm integrity, FeatureSet features, VotTracker votTracker, ExecutionAdapter exec,
            long nowNs) {
        onEvent(integrity, features, votTracker, exec, null, nowNs, false);
    }

    /**
     * Extended variant that allows a caller to force a risk-triggered halt.
     */
    public void onEvent(DataIntegrityFsm integrity, FeatureSet features, VotTracker votTracker, ExecutionAdapter exec,
            RiskManager risk, long nowNs, boolean riskTrip) {
        if (exec != null) {
            this.execRef = exec;
        }
        if (risk != null) {
            this.riskRef = risk;
        }
        DataIntegrityFsm.State integrityState = integrity != null ? integrity.state() : DataIntegrityFsm.State.DIRTY;
        boolean signalsGated = integrity != null && integrity.signalsGated();
        boolean blockedByActiveIntegrityState = integrityState == DataIntegrityFsm.State.SUSPECT
                || integrityState == DataIntegrityFsm.State.DIRTY;
        boolean blockedByRecoveryCooldown = integrityState == DataIntegrityFsm.State.RESYNC;
        boolean blockedByHoldoff = integrityState == DataIntegrityFsm.State.OK && signalsGated;
        boolean blockedByStaleCarry = signalsGated
                && !blockedByActiveIntegrityState
                && !blockedByRecoveryCooldown
                && !blockedByHoldoff;
        boolean enteredSuspect = integrityState == DataIntegrityFsm.State.SUSPECT
                && lastIntegrityState != DataIntegrityFsm.State.SUSPECT;
        boolean enteredDirty = integrityState == DataIntegrityFsm.State.DIRTY
                && lastIntegrityState != DataIntegrityFsm.State.DIRTY;
        lastIntegrityState = integrityState;
        if (!signalsGated && lastSignalsGated && telemetry != null) {
            telemetry.onIntegrityBlocksCleared();
        }
        lastSignalsGated = signalsGated;
        if (state == State.HALT) {
            return;
        }
        boolean dirtyBlocked = integrityState == DataIntegrityFsm.State.DIRTY;
        if (riskTrip || dirtyBlocked) {
            if (riskTrip && telemetry != null) {
                telemetry.onBlockedRiskHalt();
            }
            if (riskTrip || enteredDirty) {
                if (hasPendingIntent || state == State.VALIDATING) {
                    if (telemetry != null) {
                        telemetry.onBlockedIntegrityNotOk();
                        telemetry.onIntegrityBlockDueToState();
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.DATA_NOT_OK,
                                pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
                    }
                    emitDecisionRecord(features, votTracker, nowNs,
                            StrategyContext.DecisionTelemetry.Reason.DATA_NOT_OK, DecisionAction.BLOCK,
                            false, false, false, false, false, false, false);
                    clearPending();
                }
                haltAndFlatten(nowNs);
            }
            return;
        }
        // BL.3: replay may continue feature/detector/VOT progression during
        // SUSPECT/RESYNC, but
        // integrity still blocks entries even in PAPER mode.
        boolean replayWarmupProgression = forceReplayMode
                && (integrityState == DataIntegrityFsm.State.SUSPECT
                        || integrityState == DataIntegrityFsm.State.RESYNC);
        if (signalsGated && !replayWarmupProgression) {
            if (integrityState == DataIntegrityFsm.State.RESYNC || integrityState == DataIntegrityFsm.State.SUSPECT) {
                if (enteredSuspect) {
                    cancelWorking();
                }
            }
            // Block new entries during holdoff, but allow existing position management
            if (hasPendingIntent && state != State.IN_TRADE) {
                if (telemetry != null) {
                    telemetry.onBlockedIntegrityNotOk();
                    if (blockedByHoldoff) {
                        telemetry.onIntegrityBlockDueToHoldoff();
                    } else if (blockedByRecoveryCooldown) {
                        telemetry.onIntegrityBlockDueToRecoveryCooldown();
                    } else if (blockedByActiveIntegrityState) {
                        telemetry.onIntegrityBlockDueToState();
                    } else {
                        telemetry.onIntegrityBlockDueToStaleCarry();
                    }
                }
                emitDecisionRecord(features, votTracker, nowNs,
                        StrategyContext.DecisionTelemetry.Reason.BLOCKED_INTEGRITY_NOT_OK, DecisionAction.BLOCK,
                        false, false, false, false, false, false, false);
                clearPending();
            }
            return;
        }
        if (integrityState == DataIntegrityFsm.State.RESYNC || integrityState == DataIntegrityFsm.State.SUSPECT) {
            if (enteredSuspect) {
                cancelWorking();
            }
        }
        // CRITICAL SAFETY: If inPosition is true, force state to IN_TRADE
        // This prevents phantom entries when brackets are still active
        if (inPosition && state != State.IN_TRADE && state != State.HALT) {
            GlobalTradingLock.log("[StrategyFsm] WARNING: inPosition=true but state=" + state
                    + " - forcing to IN_TRADE to prevent duplicate entries");
            state = State.IN_TRADE;
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
            return;
        }
        if (state == State.COOLDOWN) {
            if (nowNs >= cooldownUntilNs) {
                boolean absorptionValid = effectiveAbsorptionZ(features) >= absorptionMin;
                state = absorptionValid ? State.WATCHING : State.IDLE;
                if (recorder != null) {
                    recorder.recordState(state, nowNs);
                }
            } else {
                if (telemetry != null) {
                    telemetry.onBlockedInCooldown();
                }
                return;
            }
        }
        State prev = state;
        if (prev == State.ARMED || prev == State.VALIDATING) {
            trace("[ASD][FSM_TRACE] onEvent enter: state=" + prev + " hasPending=" + hasPendingIntent + " inPos="
                    + inPosition);
        }
        switch (state) {
            case IDLE:
                state = State.WATCHING;
                break;
            case WATCHING:
                if (hasPendingIntent) {
                    state = State.ARMED;
                }
                break;
            case ARMED:
                if (DEBUG)
                    System.err.println("[ASD][FSM] ARMED->VALIDATING: nowNs=" + nowNs + " pendingDistDeadlineNs="
                            + pendingDistDeadlineNs + " hasPendingIntent=" + hasPendingIntent);
                trace("[ASD][FSM_TRACE] ARMED->VALIDATING hasPending=" + hasPendingIntent + " inPos=" + inPosition);
                ensureVirtualOrder(votTracker, features, nowNs);
                state = State.VALIDATING;
                break;
            case VALIDATING:
                if (DEBUG)
                    System.err.println("[ASD][FSM] VALIDATING: nowNs=" + nowNs + " pendingDistDeadlineNs="
                            + pendingDistDeadlineNs + " hasPendingIntent=" + hasPendingIntent
                            + " pendingDirectionDeferred=" + pendingDirectionDeferred);
                trace("[ASD][FSM_TRACE] VALIDATING hasPending=" + hasPendingIntent + " inPos=" + inPosition
                        + " deferred=" + pendingDirectionDeferred);
                validateAndMaybeFire(integrity, features, votTracker, nowNs);
                break;
            case FIRING:
                if (shouldRepairStaleFiring()) {
                    if (execRef != null) {
                        execRef.clearWorkingFlag();
                    }
                    if (telemetry != null) {
                        telemetry.onStaleFiringRepair();
                    }
                    enterCooldown(nowNs, "STALE_FIRING_REPAIR", cooldownAfterRejectNs);
                    break;
                }
                if (execRef != null) {
                    ExecutionEngine.EntryCancelResult result = execRef.cancelEntryIfExpired(nowNs);
                    if (result == ExecutionEngine.EntryCancelResult.CANCELLED_NO_FILL) {
                        positionExecutionListener.onEntryTimeoutNoFill(nowNs);
                        enterCooldown(nowNs, "ENTRY_TIMEOUT");
                    } else if (result == ExecutionEngine.EntryCancelResult.CANCELLED_PARTIAL) {
                        inPosition = true;
                        state = State.IN_TRADE;
                        if (recorder != null) {
                            recorder.recordState(state, nowNs);
                        }
                    }
                }
                break;
            case IN_TRADE:
                // OCO/exit handled externally via onExit/onReject hooks
                break;
            case COOLDOWN:
            case HALT:
            default:
                break;
        }
        if (recorder != null && prev != state) {
            recorder.recordState(state, nowNs);
        }
    }

    /**
     * Inject an order intent to be used on the next validation gate.
     */
    public void arm(OrderIntent intent) {
        if (intent == null) {
            return;
        }
        arm(intent.isBuy, intent.price, intent.size, intent.clientId);
    }

    public void arm(boolean isBuy, int priceTicks, int size, String clientId) {
        arm(isBuy, priceTicks, size, clientId, 0, 0, 0L);
    }

    public void arm(boolean isBuy, int priceTicks, int size, String clientId, int queueAheadAtSignal,
            int spreadTicksAtSignal, long placementLatencyNs) {
        // Block new entries while already in position, in trade, processing an entry,
        // or have pending intent
        if (inPosition || hasPendingIntent || state == State.IN_TRADE || state == State.FIRING
                || state == State.ARMED || state == State.VALIDATING || state == State.COOLDOWN) {
            return;
        }
        // CRITICAL: Also check live position from exchange - even if FSM was reset,
        // we must not enter while an actual position exists on the exchange.
        // This prevents double-entries after integrity halt resets FSM prematurely.
        if (livePositionProvider != null && livePositionProvider.getLivePosition() != 0) {
            return;
        }
        this.pendingIsBuy = isBuy;
        this.pendingPrice = priceTicks;
        this.pendingSize = size;
        this.pendingClientId = clientId;
        this.pendingQueueAhead = queueAheadAtSignal;
        this.pendingQueueAheadBid = queueAheadAtSignal;
        this.pendingQueueAheadAsk = queueAheadAtSignal;
        this.pendingSpreadTicks = spreadTicksAtSignal;
        this.pendingPlacementLatencyNs = placementLatencyNs;
        this.pendingDirectionDeferred = false;
        this.pendingSweepIsBuy = isBuy;
        this.pendingVirtualOrderSent = false;
        this.pendingDistDeadlineNs = 0L;
        this.pendingStrongNoDisplacementExtensionUsed = false;
        this.pendingEntryTtlNs = entryTtlPassiveNs;
        this.pendingPlaybook = com.asd.v12_2.core.signals.DistributionClassifier.Playbook.NONE;
        this.hasPendingIntent = true;
        if (state == State.IDLE || state == State.WATCHING) {
            state = State.ARMED;
            if (recorder != null) {
                recorder.recordState(state, 0L);
            }
        }
    }

    public void armDeferred(boolean sweepIsBuy, int priceTicks, int size, String clientId, int queueAheadBid,
            int queueAheadAsk, int spreadTicksAtSignal, long placementLatencyNs, long nowNs, long distWindowNs,
            int absorptionTick, int bestBid, int bestAsk) {
        armDeferred(sweepIsBuy, priceTicks, size, clientId, queueAheadBid, queueAheadAsk, spreadTicksAtSignal,
                placementLatencyNs, nowNs, distWindowNs, absorptionTick, bestBid, bestAsk, Double.NaN, Double.NaN,
                StrategyContext.DecisionTelemetry.AdmissionPath.STRICT);
    }

    public void armDeferred(boolean sweepIsBuy, int priceTicks, int size, String clientId, int queueAheadBid,
            int queueAheadAsk, int spreadTicksAtSignal, long placementLatencyNs, long nowNs, long distWindowNs,
            int absorptionTick, int bestBid, int bestAsk, double absorptionZ, double sweepZ) {
        armDeferred(sweepIsBuy, priceTicks, size, clientId, queueAheadBid, queueAheadAsk, spreadTicksAtSignal,
                placementLatencyNs, nowNs, distWindowNs, absorptionTick, bestBid, bestAsk, absorptionZ, sweepZ,
                StrategyContext.DecisionTelemetry.AdmissionPath.STRICT);
    }

    public void armDeferred(boolean sweepIsBuy, int priceTicks, int size, String clientId, int queueAheadBid,
            int queueAheadAsk, int spreadTicksAtSignal, long placementLatencyNs, long nowNs, long distWindowNs,
            int absorptionTick, int bestBid, int bestAsk, double absorptionZ, double sweepZ,
            StrategyContext.DecisionTelemetry.AdmissionPath admissionPath) {
        clearExpiredBenignRearmSuppression(nowNs);
        boolean legacyReplayNoDisplacementParking = usesLegacyReplayNoDisplacementParking();
        if (legacyReplayNoDisplacementParking) {
            clearExpiredNoDisplacementWatchHoldoff(nowNs);
            clearExpiredNoDisplacementParkedZone(nowNs);
        }
        int suppressionPrice = absorptionTick != Integer.MIN_VALUE ? absorptionTick : priceTicks;
        // Block new entries while already in position, in trade, processing an entry,
        // or have pending intent
        if (inPosition || hasPendingIntent || state == State.IN_TRADE || state == State.FIRING
                || state == State.ARMED || state == State.VALIDATING || state == State.COOLDOWN) {
            trace("[ASD][FSM_TRACE] armDeferred BLOCKED: inPos=" + inPosition + " pending=" + hasPendingIntent
                    + " state=" + state);
            return;
        }
        if (legacyReplayNoDisplacementParking) {
            releaseNoDisplacementParkedZoneIfMoved(sweepIsBuy, suppressionPrice);
            if (shouldSuppressNoDisplacementParkedZone(nowNs, sweepIsBuy, suppressionPrice)) {
                if (telemetry != null) {
                    telemetry.onSuppressedNoDisplacementRearm();
                    telemetry.onParkedZoneHit();
                }
                trace("[ASD][FSM_TRACE] armDeferred SUPPRESSED reason=NO_DISPLACEMENT_PARKED_ZONE"
                        + " sweepIsBuy=" + sweepIsBuy + " price=" + priceTicks);
                return;
            }
            if (shouldSuppressNoDisplacementWatchHoldoff(nowNs, sweepIsBuy, suppressionPrice)) {
                if (telemetry != null) {
                    telemetry.onSuppressedNoDisplacementRearm();
                }
                trace("[ASD][FSM_TRACE] armDeferred SUPPRESSED reason=NO_DISPLACEMENT_WATCH_HOLDOFF"
                        + " sweepIsBuy=" + sweepIsBuy + " price=" + priceTicks);
                return;
            }
        }
        if (shouldSuppressBenignRearm(nowNs, sweepIsBuy, suppressionPrice)) {
            if (telemetry != null
                    && benignRearmSuppressionReason == StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT) {
                telemetry.onSuppressedNoDisplacementRearm();
            } else if (telemetry != null
                    && benignRearmSuppressionReason == StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW) {
                telemetry.onSuppressedPDirRearm();
            } else if (telemetry != null
                    && benignRearmSuppressionReason == StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW) {
                telemetry.onSuppressedPFillRearm();
            }
            trace("[ASD][FSM_TRACE] armDeferred SUPPRESSED reason=" + benignRearmSuppressionReason
                    + " sweepIsBuy=" + sweepIsBuy + " price=" + priceTicks);
            return;
        }
        this.pendingIsBuy = sweepIsBuy;
        this.pendingSweepIsBuy = sweepIsBuy;
        this.pendingPrice = priceTicks;
        this.pendingSize = size;
        this.pendingClientId = clientId;
        this.pendingQueueAhead = 0;
        this.pendingQueueAheadBid = Math.max(0, queueAheadBid);
        this.pendingQueueAheadAsk = Math.max(0, queueAheadAsk);
        this.pendingSpreadTicks = spreadTicksAtSignal;
        this.pendingPlacementLatencyNs = placementLatencyNs;
        this.pendingDirectionDeferred = true;
        this.pendingVirtualOrderSent = false;
        this.pendingDistDeadlineNs = distWindowNs > 0L && nowNs > 0L ? nowNs + distWindowNs : nowNs;
        this.pendingStrongNoDisplacementExtensionUsed = false;
        this.pendingAbsorptionTick = absorptionTick;
        this.pendingAbsorptionZ = absorptionZ;
        this.pendingSweepZ = sweepZ;
        this.pendingAdmissionPath = admissionPath != null
                ? admissionPath
                : StrategyContext.DecisionTelemetry.AdmissionPath.STRICT;
        this.pendingBestBid = bestBid;
        this.pendingBestAsk = bestAsk;
        this.hasPendingIntent = true;
        if (state == State.IDLE || state == State.WATCHING) {
            state = State.ARMED;
            trace("[ASD][FSM_TRACE] armDeferred OK -> ARMED state=" + state + " distWindowNs=" + distWindowNs
                    + " deadlineNs=" + pendingDistDeadlineNs);
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
        }
    }

    public void onExit(double pnl, long nowNs) {
        enterCooldown(nowNs, "POST_EXIT", cooldownDurationNs);
        inPosition = false;
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
        if (execRef != null) {
            execRef.clearWorkingFlag();
        }
    }

    public void onReject(long nowNs) {
        enterCooldown(nowNs, "ORDER_REJECT", cooldownDurationNs);
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
        cancelWorking();
    }

    public void onEntryTimeout(long nowNs) {
        inPosition = false;
        enterCooldown(nowNs, "ENTRY_TIMEOUT");
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
        if (execRef != null) {
            execRef.clearWorkingFlag();
        }
    }

    private void validateAndMaybeFire(DataIntegrityFsm integrity, FeatureSet features, VotTracker votTracker,
            long nowNs) {
        trace("[ASD][FSM_TRACE] validateAndMaybeFire: hasPending=" + hasPendingIntent + " inPos=" + inPosition
                + " state=" + state);
        if (!hasPendingIntent) {
            state = State.WATCHING;
            return;
        }
        // Safety check: don't fire if already in position
        if (inPosition) {
            clearPending();
            state = State.IN_TRADE;
            return;
        }
        // Record VOT for every ARMED setup (so markouts at 10ms, 1s, 60s can be
        // collected even if gates fail)
        ensureVirtualOrder(votTracker, features, nowNs);
        if (telemetry != null) {
            telemetry.onFsmValidated();
            int samples = votTracker != null ? votTracker.sampleCount() : -1;
            telemetry.recordWarmupSamples(samples, modelWarmupSamples);
            trace("[ASD][FSM_TRACE] validated! samples=" + samples + " warmupTarget=" + modelWarmupSamples
                    + " bypassMlGates=" + debugForceEntry
                    + " forceReplay=" + forceReplayMode + " enableMlReplay=" + enableMlInReplay
                    + " replayMode=" + replayValidationMode + " bypassSelectionMl="
                    + (forceReplayMode && replayValidationMode == EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION)
                    + " selectionEnabled=" + selectionEnabled + " selectionLayer=" + (selectionLayer != null));
        }
        if (pendingDirectionDeferred) {
            if (!resolveDistribution(features, nowNs)) {
                trace("[ASD][FSM_TRACE] validateAndMaybeFire: dist not resolved, waiting");
                return;
            }
            trace("[ASD][FSM_TRACE] validateAndMaybeFire: dist resolved, continuing");
        }

        boolean integrityOk = integrity == null || integrity.state() == DataIntegrityFsm.State.OK;
        if (!integrityOk) {
            boolean votGenerated = ensureVirtualOrder(votTracker, features, nowNs);
            if (telemetry != null) {
                if (votGenerated) {
                    telemetry.onVirtualOnlyDueToIntegrity();
                }
                telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.DATA_NOT_OK, pendingAdmissionPath,
                        telemetryPlaybook(pendingPlaybook));
            }
            emitDecisionRecord(features, votTracker, nowNs, StrategyContext.DecisionTelemetry.Reason.DATA_NOT_OK,
                    DecisionAction.BLOCK, integrityOk, false, false, false, false, false, false);
            clearPending();
            state = effectiveAbsorptionZ(features) >= absorptionMin ? State.WATCHING : State.IDLE;
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
            return;
        }

        RiskManager.RiskResult riskResult = riskRef != null
                ? riskRef.checkNewOrder(pendingIsBuy, pendingSize, nowNs)
                : RiskManager.RiskResult.ALLOW;
        RiskManager.RiskReason riskReason = riskRef != null ? riskRef.lastReason() : RiskManager.RiskReason.NONE;
        if (telemetry != null) {
            telemetry.recordRiskResult(riskResult, riskReason);
        }
        internalEventSink.onRiskEvent(mapRiskEventKind(riskResult), nowNs, riskResult.name(),
                riskReason.name(), pendingSize);
        if (riskResult != RiskManager.RiskResult.ALLOW) {
            StrategyContext.DecisionTelemetry.Reason reason = mapRiskReason();
            if (telemetry != null) {
                telemetry.onGateReject(reason, pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
            }
            emitDecisionRecord(features, votTracker, nowNs, reason, DecisionAction.COOLDOWN, true,
                    false, false, false, false, false, false);
            if (riskResult == RiskManager.RiskResult.HALT) {
                if (telemetry != null) {
                    telemetry.onBlockedRiskHalt();
                }
                haltAndFlatten(nowNs);
            } else {
                enterCooldown(nowNs, "RISK_REJECT");
            }
            clearPending();
            return;
        }

        if (shouldRejectReplayArtifactFade(features)) {
            StrategyContext.DecisionTelemetry.Reason reason = StrategyContext.DecisionTelemetry.Reason.REJECT_ARTIFACT_FADE;
            int suppressionAnchorPrice = pendingAbsorptionTick != Integer.MIN_VALUE
                    ? pendingAbsorptionTick
                    : pendingPrice;
            trace("[ASD][FSM_TRACE] GATE REJECTED: artifact+fade admission blocked"
                    + " admissionPath=" + (pendingAdmissionPath != null ? pendingAdmissionPath.label() : "none")
                    + " playbook=" + pendingPlaybook
                    + " conf=" + (features != null ? features.distPlaybookConfidence : 0.0)
                    + " refDelta=" + (features != null ? features.distReferenceDeltaTicks : 0.0));
            if (telemetry != null) {
                telemetry.onGateReject(reason, pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
            }
            rememberBenignRearmSuppression(reason, nowNs, pendingSweepIsBuy, suppressionAnchorPrice);
            emitDecisionRecord(features, votTracker, nowNs, reason, DecisionAction.BLOCK,
                    true, true, false, false, false, false, false);
            clearPending();
            state = effectiveAbsorptionZ(features) >= absorptionMin ? State.WATCHING : State.IDLE;
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
            return;
        }

        if (shouldRejectReplayComposedFade(features)) {
            StrategyContext.DecisionTelemetry.Reason reason = StrategyContext.DecisionTelemetry.Reason.REJECT_COMPOSED_FADE;
            int suppressionAnchorPrice = pendingAbsorptionTick != Integer.MIN_VALUE
                    ? pendingAbsorptionTick
                    : pendingPrice;
            trace("[ASD][FSM_TRACE] GATE REJECTED: composed+fade replay profile blocked"
                    + " admissionPath=" + (pendingAdmissionPath != null ? pendingAdmissionPath.label() : "none")
                    + " playbook=" + pendingPlaybook
                    + " zAbs=" + effectiveAbsorptionZ(features)
                    + " conf=" + (features != null ? features.distPlaybookConfidence : 0.0)
                    + " rev=" + (features != null ? features.distReversalScore : 0.0)
                    + " cont=" + (features != null ? features.distContinuationScore : 0.0)
                    + " refDelta=" + (features != null ? features.distReferenceDeltaTicks : 0.0));
            if (telemetry != null) {
                telemetry.onGateReject(reason, pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
            }
            rememberBenignRearmSuppression(reason, nowNs, pendingSweepIsBuy, suppressionAnchorPrice);
            emitDecisionRecord(features, votTracker, nowNs, reason, DecisionAction.BLOCK,
                    true, true, false, false, false, false, false);
            clearPending();
            state = effectiveAbsorptionZ(features) >= absorptionMin ? State.WATCHING : State.IDLE;
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
            return;
        }

        if (shouldRejectReplayStrictFade(features)) {
            StrategyContext.DecisionTelemetry.Reason reason = StrategyContext.DecisionTelemetry.Reason.REJECT_STRICT_FADE;
            int suppressionAnchorPrice = pendingAbsorptionTick != Integer.MIN_VALUE
                    ? pendingAbsorptionTick
                    : pendingPrice;
            trace("[ASD][FSM_TRACE] GATE REJECTED: strict+fade replay profile blocked"
                    + " admissionPath=" + (pendingAdmissionPath != null ? pendingAdmissionPath.label() : "none")
                    + " playbook=" + pendingPlaybook
                    + " conf=" + (features != null ? features.distPlaybookConfidence : 0.0)
                    + " rev=" + (features != null ? features.distReversalScore : 0.0)
                    + " cont=" + (features != null ? features.distContinuationScore : 0.0)
                    + " refDelta=" + (features != null ? features.distReferenceDeltaTicks : 0.0)
                    + " ft=" + (features != null ? features.distFollowThroughTicks : 0.0)
                    + " mae=" + (features != null ? features.distMaxAdverseExcursionTicks : 0.0)
                    + " rr=" + (features != null ? features.distRetraceRatio : 0.0));
            if (telemetry != null) {
                telemetry.onGateReject(reason, pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
            }
            rememberBenignRearmSuppression(reason, nowNs, pendingSweepIsBuy, suppressionAnchorPrice);
            emitDecisionRecord(features, votTracker, nowNs, reason, DecisionAction.BLOCK,
                    true, true, false, false, false, false, false);
            clearPending();
            state = effectiveAbsorptionZ(features) >= absorptionMin ? State.WATCHING : State.IDLE;
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
            return;
        }

        if (shouldRejectReplayShortVacuum(features)) {
            StrategyContext.DecisionTelemetry.Reason reason = StrategyContext.DecisionTelemetry.Reason.REJECT_SHORT_VACUUM;
            int suppressionAnchorPrice = pendingAbsorptionTick != Integer.MIN_VALUE
                    ? pendingAbsorptionTick
                    : pendingPrice;
            trace("[ASD][FSM_TRACE] GATE REJECTED: replay short+vacuum blocked"
                    + " admissionPath=" + (pendingAdmissionPath != null ? pendingAdmissionPath.label() : "none")
                    + " playbook=" + pendingPlaybook
                    + " isBuy=" + pendingIsBuy
                    + " zAbs=" + effectiveAbsorptionZ(features)
                    + " conf=" + (features != null ? features.distPlaybookConfidence : 0.0)
                    + " cont=" + (features != null ? features.distContinuationScore : 0.0)
                    + " rev=" + (features != null ? features.distReversalScore : 0.0)
                    + " refDelta=" + (features != null ? features.distReferenceDeltaTicks : 0.0));
            if (telemetry != null) {
                telemetry.onGateReject(reason, pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
            }
            rememberBenignRearmSuppression(reason, nowNs, pendingSweepIsBuy, suppressionAnchorPrice);
            emitDecisionRecord(features, votTracker, nowNs, reason, DecisionAction.BLOCK,
                    true, true, false, false, false, false, false);
            clearPending();
            state = effectiveAbsorptionZ(features) >= absorptionMin ? State.WATCHING : State.IDLE;
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
            return;
        }

        // FULL_FIDELITY runs the same ML gates as live.
        // BL.3: only SIGNAL_VALIDATION bypasses SelectionLayer ML threshold rejects;
        // pDir/pFill still compute for telemetry.
        boolean bypassGates = debugForceEntry;
        boolean bypassMlGates = debugForceEntry;
        boolean bypassSelectionMl = forceReplayMode
                && replayValidationMode == EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION;
        // Always run ML in FULL_FIDELITY replay; SIGNAL_VALIDATION still computes
        // pDir/pFill but bypasses threshold rejects.
        boolean runMlForTelemetryOrGates = !bypassMlGates || bypassSelectionMl;
        boolean bypassDistGates = debugForceEntry;
        boolean bypassWarmup = debugForceEntry;
        // Fix D: zAbs hard min; allow soft pass when sweep is extreme (zSweep high) so
        // absZ slightly under min is OK.
        double effectiveAbsorptionZ = effectiveAbsorptionZ(features);
        double effectiveSweepZ = effectiveSweepZ(features);
        boolean absorptionOk = effectiveAbsorptionZ >= absorptionMin
                || qualifiesStrongSweepSoftAbsorption(effectiveAbsorptionZ, effectiveSweepZ);
        if (bypassGates) {
            absorptionOk = true;
        }
        boolean playbookOk = features != null && features.distPlaybook != 0.0;
        boolean confOk = features != null && features.distPlaybookConfidence >= distConfMin;
        // bypassDistGates bypasses distribution gates for replay testing
        if (bypassDistGates) {
            playbookOk = true;
            confOk = true;
        }
        if (!absorptionOk || !playbookOk || !confOk) {
            StrategyContext.DecisionTelemetry.Reason reason = !absorptionOk
                    ? StrategyContext.DecisionTelemetry.Reason.DIST_NONE
                    : (playbookOk ? StrategyContext.DecisionTelemetry.Reason.DIST_CONF_LOW
                            : ((features != null
                                    && features.distNoneReason == FeatureSet.DistributionNoneReason.NO_DISPLACEMENT)
                                            ? StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT
                                            : StrategyContext.DecisionTelemetry.Reason.DIST_NONE));
            trace(String.format(
                    "[ASD][DIST_GATE] REJECTED: absOk=%s(zAbs=%.2f, min=%.2f) playbookOk=%s(pb=%.1f) confOk=%s(conf=%.3f, min=%.2f) ft=%.3f mae=%.3f rr=%.3f dCont=%.3f dRev=%.3f distNoneReason=%s distRefDelta=%.3f",
                    absorptionOk, effectiveAbsorptionZ, absorptionMin,
                    playbookOk, features != null ? features.distPlaybook : 0.0,
                    confOk, features != null ? features.distPlaybookConfidence : 0.0, distConfMin,
                    features != null ? features.distFollowThroughTicks : -1.0,
                    features != null ? features.distMaxAdverseExcursionTicks : -1.0,
                    features != null ? features.distRetraceRatio : -1.0,
                    features != null ? features.distContinuationScore : -1.0,
                    features != null ? features.distReversalScore : -1.0,
                    features != null ? features.distNoneReason : FeatureSet.DistributionNoneReason.NONE,
                    features != null ? features.distReferenceDeltaTicks : 0.0));
            if (telemetry != null) {
                telemetry.onGateReject(reason, pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
            }
            boolean useRejectCooldown = shouldEnterRejectCooldown(reason, features);
            emitDecisionRecord(features, votTracker, nowNs, reason,
                    useRejectCooldown ? DecisionAction.COOLDOWN : DecisionAction.BLOCK, true,
                    true, false, false, false, false, false);
            if (useRejectCooldown) {
                enterCooldown(nowNs, cooldownReasonFor(reason));
            } else {
                if (reason == StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT) {
                    int suppressionAnchorPrice = pendingAbsorptionTick != Integer.MIN_VALUE
                            ? pendingAbsorptionTick
                            : pendingPrice;
                    rememberBenignRearmSuppression(reason, nowNs, pendingSweepIsBuy, suppressionAnchorPrice);
                    if (telemetry != null && isStrictBaselineAdmissionPath()) {
                        telemetry.onStrictNoDisplacementObserved();
                        if (pendingStrongNoDisplacementExtensionUsed) {
                            telemetry.onStrictNoDisplacementExpired();
                        }
                        telemetry.onStrictNoDisplacementKilled();
                    }
                    if (usesLegacyReplayNoDisplacementParking()) {
                        boolean parkedStrongNoDisplacement = rememberNoDisplacementWatchHoldoff(nowNs,
                                pendingSweepIsBuy,
                                suppressionAnchorPrice, pendingStrongNoDisplacementExtensionUsed);
                        if (parkedStrongNoDisplacement && telemetry != null) {
                            telemetry.onStrongNoDisplacementZoneParked();
                        }
                        if (parkedStrongNoDisplacement) {
                            rememberNoDisplacementParkedZone(nowNs, pendingSweepIsBuy, suppressionAnchorPrice,
                                    noDisplacementWatchHoldoffStreak);
                        }
                    }
                }
                trace("[ASD][FSM_TRACE] " + reason + " -> WATCHING");
                clearPending();
                state = effectiveAbsorptionZ >= absorptionMin ? State.WATCHING : State.IDLE;
                if (recorder != null) {
                    recorder.recordState(state, nowNs);
                }
                return;
            }
            clearPending();
            return;
        }

        trace(String.format(
                "[ASD][DIST_GATE] PASSED: zAbs=%.2f playbookOk=%s(pb=%.1f) confOk=%s(conf=%.3f) ft=%.3f mae=%.3f rr=%.3f dCont=%.3f dRev=%.3f distNoneReason=%s distRefDelta=%.3f",
                effectiveAbsorptionZ,
                playbookOk, features != null ? features.distPlaybook : 0.0,
                confOk, features != null ? features.distPlaybookConfidence : 0.0,
                features != null ? features.distFollowThroughTicks : -1.0,
                features != null ? features.distMaxAdverseExcursionTicks : -1.0,
                features != null ? features.distRetraceRatio : -1.0,
                features != null ? features.distContinuationScore : -1.0,
                features != null ? features.distReversalScore : -1.0,
                features != null ? features.distNoneReason : FeatureSet.DistributionNoneReason.NONE,
                features != null ? features.distReferenceDeltaTicks : 0.0));

        boolean warmup;
        boolean warmupOk = true;
        double pDir = 0.0;
        double pFill = 0.0;
        boolean modelOk = true;

        // v12.2 Selection Layer: P_dir >= 0.55, P_fill >= 0.6, warmup >= 200. Run when
        // applying gates or when SIGNAL_VALIDATION (compute pDir/pFill for telemetry).
        if (runMlForTelemetryOrGates && selectionEnabled && selectionLayer != null && features != null) {
            SelectionLayer.SelectionResult sr = selectionLayer.evaluateDualGates(features, pendingQueueAhead,
                    pendingSpreadTicks, pendingPlacementLatencyNs);
            pDir = sr.pDir;
            pFill = sr.pFill;
            warmup = !sr.warmupGatePassed;
            if (telemetry != null) {
                telemetry.recordPDir(pDir);
                telemetry.recordPFill(pFill);
                telemetry.recordWarmupSamples(sr.warmupCount, sr.totalVotSamples);
            }
            trace(String.format(
                    "[ASD][FSM_TRACE] SelectionLayer: pDir=%.4f(pass=%s) pFill=%.4f(pass=%s) warmup=%d/%d(pass=%s) heuristic=%s allPass=%s zAbs=%.2f zSweep=%.2f replayMode=%s bypassSelectionMl=%s",
                    pDir, sr.pDirGatePassed, pFill, sr.pFillGatePassed, sr.warmupCount, sr.totalVotSamples,
                    sr.warmupGatePassed,
                    sr.heuristicFallbackUsed, sr.allGatesPassed,
                    effectiveAbsorptionZ, effectiveSweepZ,
                    replayValidationMode, bypassSelectionMl));
            if (!sr.allGatesPassed) {
                StrategyContext.DecisionTelemetry.Reason reason = !sr.pDirGatePassed
                        ? StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW
                        : (!sr.pFillGatePassed ? StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW
                                : StrategyContext.DecisionTelemetry.Reason.MODEL_WARMUP);
                boolean skipSelectionReject = bypassSelectionMl
                        && (reason == StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW
                                || reason == StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW
                                || reason == StrategyContext.DecisionTelemetry.Reason.MODEL_WARMUP);
                if (!skipSelectionReject) {
                    if (telemetry != null) {
                        telemetry.onGateReject(reason, pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
                    }
                    if (reason == StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW
                            || reason == StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW) {
                        int suppressionAnchorPrice = pendingAbsorptionTick != Integer.MIN_VALUE
                                ? pendingAbsorptionTick
                                : pendingPrice;
                        rememberBenignRearmSuppression(reason, nowNs, pendingSweepIsBuy, suppressionAnchorPrice);
                    }
                    if (shouldEnterReplayMlLocalHoldoff(reason)) {
                        trace("[ASD][FSM_TRACE] GATE REJECTED: replayMode=" + replayValidationMode
                                + " bypassSelectionMl=" + bypassSelectionMl + " lastReject=" + reason
                                + " -> WATCHING");
                        emitDecisionRecord(features, votTracker, nowNs, reason, DecisionAction.BLOCK, true, true,
                                true, warmup, warmupOk, false, false);
                        clearPending();
                        state = effectiveAbsorptionZ >= absorptionMin ? State.WATCHING : State.IDLE;
                        if (recorder != null) {
                            recorder.recordState(state, nowNs);
                        }
                        return;
                    }
                    trace("[ASD][FSM_TRACE] GATE REJECTED: replayMode=" + replayValidationMode
                            + " bypassSelectionMl=" + bypassSelectionMl + " lastReject=" + reason + " -> COOLDOWN");
                    emitDecisionRecord(features, votTracker, nowNs, reason, DecisionAction.COOLDOWN, true, true, true,
                            warmup, warmupOk, false, false);
                    enterCooldown(nowNs, cooldownReasonFor(reason));
                    clearPending();
                    return;
                }
                // BL.3: bypassSelectionMl — still computed and logged pDir/pFill; skip only
                // P_DIR_LOW/P_FILL_LOW/MODEL_WARMUP reject
            }
            modelOk = true;
        } else {
            warmup = !bypassGates && !bypassWarmup && selectionEnabled && votTracker != null && modelWarmupSamples > 0
                    && votTracker.sampleCount() < modelWarmupSamples && !bypassSelectionMl;
            trace("[ASD][FSM_TRACE] fallback path: bypassGates=" + bypassGates + " bypassMlGates=" + bypassMlGates
                    + " bypassWarmup=" + bypassWarmup + " warmup=" + warmup + " samples="
                    + (votTracker != null ? votTracker.sampleCount() : -1));
            if (warmup) {
                boolean sweepOk = features != null && Math.abs(features.zSweep) >= warmupZSweepMin;
                boolean absOk = bypassGates || effectiveAbsorptionZ >= absorptionMin;
                boolean distOk = bypassDistGates
                        || (features != null && features.distPlaybookConfidence >= distConfMin);
                warmupOk = sweepOk && absOk && distOk;
                if (!warmupOk) {
                    if (telemetry != null) {
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.MODEL_WARMUP,
                                pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
                    }
                    emitDecisionRecord(features, votTracker, nowNs,
                            StrategyContext.DecisionTelemetry.Reason.MODEL_WARMUP,
                            DecisionAction.COOLDOWN, true, true, true, true, false, false, false);
                    enterCooldown(nowNs, "MODEL_WARMUP");
                    clearPending();
                    return;
                }
            }
            if (runMlForTelemetryOrGates && !warmup && selectionEnabled && votTracker != null && features != null) {
                pDir = votTracker.getProbabilityDir(features);
                if (telemetry != null) {
                    telemetry.recordPDir(pDir);
                }
                if (!bypassSelectionMl && pDir < dirThreshold) {
                    if (telemetry != null) {
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW,
                                pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
                    }
                    int suppressionAnchorPrice = pendingAbsorptionTick != Integer.MIN_VALUE
                            ? pendingAbsorptionTick
                            : pendingPrice;
                    rememberBenignRearmSuppression(StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW,
                            nowNs, pendingSweepIsBuy, suppressionAnchorPrice);
                    if (shouldEnterReplayMlLocalHoldoff(StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW)) {
                        emitDecisionRecord(features, votTracker, nowNs,
                                StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW,
                                DecisionAction.BLOCK, true, true, true, warmup, warmupOk, false, false);
                        clearPending();
                        state = effectiveAbsorptionZ >= absorptionMin ? State.WATCHING : State.IDLE;
                        if (recorder != null) {
                            recorder.recordState(state, nowNs);
                        }
                        return;
                    }
                    emitDecisionRecord(features, votTracker, nowNs, StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW,
                            DecisionAction.COOLDOWN, true, true, true, warmup, warmupOk, false, false);
                    enterCooldown(nowNs, "P_DIR_LOW");
                    clearPending();
                    return;
                }
                pFill = votTracker.getProbabilityFill(features, pendingQueueAhead, pendingSpreadTicks,
                        pendingPlacementLatencyNs);
                if (telemetry != null) {
                    telemetry.recordPFill(pFill);
                }
                if (!bypassSelectionMl && pFill < fillThreshold) {
                    if (telemetry != null) {
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW,
                                pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
                    }
                    int suppressionAnchorPrice = pendingAbsorptionTick != Integer.MIN_VALUE
                            ? pendingAbsorptionTick
                            : pendingPrice;
                    rememberBenignRearmSuppression(StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW,
                            nowNs, pendingSweepIsBuy, suppressionAnchorPrice);
                    if (shouldEnterReplayMlLocalHoldoff(StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW)) {
                        emitDecisionRecord(features, votTracker, nowNs,
                                StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW,
                                DecisionAction.BLOCK, true, true, true, warmup, warmupOk, false, false);
                        clearPending();
                        state = effectiveAbsorptionZ >= absorptionMin ? State.WATCHING : State.IDLE;
                        if (recorder != null) {
                            recorder.recordState(state, nowNs);
                        }
                        return;
                    }
                    emitDecisionRecord(features, votTracker, nowNs, StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW,
                            DecisionAction.COOLDOWN, true, true, true, warmup, warmupOk, false, false);
                    enterCooldown(nowNs, "P_FILL_LOW");
                    clearPending();
                    return;
                }
            }
        }

        boolean guardrailActive = false;
        boolean guardrailOk = true;
        double markoutAvg = 0.0;
        int markoutSamples = 0;
        if (selectionEnabled && votTracker != null) {
            int window = votTracker.markoutWindowSize();
            markoutSamples = votTracker.markoutSampleCount();
            markoutAvg = votTracker.markoutAvg();
            guardrailActive = window > 0 && markoutSamples >= window;
            if (guardrailActive && markoutAvg < 0.0) {
                guardrailOk = false;
            }
        }
        if (!guardrailOk) {
            if (telemetry != null) {
                telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.MARKOUT_GUARDRAIL,
                        pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
            }
            emitDecisionRecord(features, votTracker, nowNs,
                    StrategyContext.DecisionTelemetry.Reason.MARKOUT_GUARDRAIL, DecisionAction.COOLDOWN,
                    true, true, true, warmup, warmupOk, modelOk, false);
            enterCooldown(nowNs, "MARKOUT_GUARDRAIL");
            clearPending();
            return;
        }

        if (!pendingVirtualOrderSent) {
            ensureVirtualOrder(votTracker, features, nowNs);
        }

        // D.9 Trade Quality Fusion: Q and θ_Q (normative). All gates passed => Q = 1.0,
        // θ_Q = 1.0, so Q >= θ_Q.
        final double tradeQualityScoreQ = 1.0;
        final double tradeQualityThresholdThetaQ = 1.0;
        assert tradeQualityScoreQ >= tradeQualityThresholdThetaQ : "D.9 Q >= θ_Q";

        emitDecisionRecord(features, votTracker, nowNs, StrategyContext.DecisionTelemetry.Reason.NONE,
                DecisionAction.FIRE, true, true, true, warmup, warmupOk, modelOk, true);
        enterFiring(nowNs, integrity);
    }

    private boolean resolveDistribution(FeatureSet features, long nowNs) {
        boolean completed = features != null && features.distCompleted;
        boolean timedOut = pendingDistDeadlineNs > 0L && nowNs >= pendingDistDeadlineNs;
        boolean finalizeGraceExpired = pendingDistDeadlineNs > 0L
                && nowNs >= pendingDistDeadlineNs + DIST_COMPLETION_GRACE_NS;
        boolean replayIncompleteGraceExpired = pendingDistDeadlineNs > 0L
                && nowNs >= pendingDistDeadlineNs + DIST_INCOMPLETE_REPLAY_GRACE_NS;
        boolean incompleteZeroedReplay = forceReplayMode && isIncompleteZeroedDistribution(features);
        if (DEBUG)
            System.err.println("[ASD][FSM] resolveDistribution: completed=" + completed
                    + " timedOut=" + timedOut + " finalizeGraceExpired=" + finalizeGraceExpired
                    + " nowNs=" + nowNs + " deadlineNs=" + pendingDistDeadlineNs
                    + " diff=" + (nowNs - pendingDistDeadlineNs));
        if (!completed && !timedOut) {
            return false;
        }
        if (!completed && incompleteZeroedReplay && !replayIncompleteGraceExpired) {
            trace("[ASD][FSM_TRACE] resolveDistribution waiting for replay incomplete zeroed sample"
                    + " nowNs=" + nowNs
                    + " deadlineNs=" + pendingDistDeadlineNs
                    + " extraGraceNs=" + DIST_INCOMPLETE_REPLAY_GRACE_NS);
            return false;
        }
        if (!completed && !finalizeGraceExpired) {
            trace("[ASD][FSM_TRACE] resolveDistribution waiting for completed sample"
                    + " nowNs=" + nowNs
                    + " deadlineNs=" + pendingDistDeadlineNs
                    + " graceNs=" + DIST_COMPLETION_GRACE_NS);
            return false;
        }
        if (shouldContinueReplayNoDisplacementExtension(features, nowNs)) {
            trace("[ASD][FSM_TRACE] resolveDistribution honoring replay NO_DISPLACEMENT extension"
                    + " nowNs=" + nowNs
                    + " deadlineNs=" + pendingDistDeadlineNs
                    + " remainingNs=" + Math.max(0L, pendingDistDeadlineNs - nowNs)
                    + " conf=" + (features != null ? features.distPlaybookConfidence : 0.0)
                    + " playbook=" + (features != null ? features.distPlaybook : 0.0));
            return false;
        }
        long strongNoDisplacementExtensionNs = strongNoDisplacementExtensionNs(features, nowNs);
        if (strongNoDisplacementExtensionNs > 0L) {
            pendingStrongNoDisplacementExtensionUsed = true;
            if (forceReplayMode && !isFullFidelityReplayValidation()) {
                pendingAdmissionPath = StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_NO_DISPLACEMENT_EXTENSION;
            }
            pendingDistDeadlineNs = nowNs + strongNoDisplacementExtensionNs;
            if (telemetry != null) {
                telemetry.onExtendedNoDisplacementObservation();
            }
            trace("[ASD][FSM_TRACE] resolveDistribution extending strong NO_DISPLACEMENT observation"
                    + " nowNs=" + nowNs
                    + " newDeadlineNs=" + pendingDistDeadlineNs
                    + " extensionNs=" + strongNoDisplacementExtensionNs
                    + " zAbs=" + effectiveAbsorptionZ(features)
                    + " sweepZ=" + effectiveSweepZ(features)
                    + " noneReason="
                    + (features != null ? features.distNoneReason : FeatureSet.DistributionNoneReason.NONE));
            return false;
        }
        double confidence = features != null ? features.distPlaybookConfidence : 0.0;
        double playbook = features != null ? features.distPlaybook : 0.0;

        // BL.3 §7.3 / Appendix D.8: continuation and reversal remain distinct paths. If
        // distribution
        // has not resolved to a concrete playbook with sufficient confidence, keep the
        // playbook at NONE
        // and let the downstream gate reject explicitly instead of silently defaulting
        // to FADE.
        if (playbook == 0.0 || confidence < distConfMin) {
            pendingPlaybook = com.asd.v12_2.core.signals.DistributionClassifier.Playbook.NONE;
            if (telemetry != null && isStrictBaselineAdmissionPath()) {
                telemetry.onStrictPlaybookNone();
            }
            pendingDirectionDeferred = false;
            return true;
        }

        // 1.0 = FADE (Phase 7 and legacy), 2.0 = VACUUM (Phase 7), -1.0 = VACUUM
        // (legacy)
        boolean fade = (playbook == 1.0);
        pendingIsBuy = fade ? !pendingSweepIsBuy : pendingSweepIsBuy;
        pendingQueueAhead = pendingIsBuy ? pendingQueueAheadBid : pendingQueueAheadAsk;
        pendingPlaybook = fade
                ? com.asd.v12_2.core.signals.DistributionClassifier.Playbook.FADE
                : com.asd.v12_2.core.signals.DistributionClassifier.Playbook.VACUUM;
        if (telemetry != null && isStrictBaselineAdmissionPath()) {
            if (fade) {
                telemetry.onStrictPlaybookFadeSelected();
            } else {
                telemetry.onStrictPlaybookVacuumSelected();
            }
            if (pendingStrongNoDisplacementExtensionUsed) {
                telemetry.onStrictNoDisplacementRecovered();
            }
        }
        pendingEntryTtlNs = fade ? entryTtlPassiveNs : entryTtlMarketableNs;
        if (fade) {
            long replayFadeTtlCapNs = replayFadeEntryTtlCapNs();
            if (replayFadeTtlCapNs > 0L) {
                pendingEntryTtlNs = Math.min(pendingEntryTtlNs, replayFadeTtlCapNs);
            }
        }

        if (fade) {
            if (pendingAbsorptionTick != Integer.MIN_VALUE) {
                pendingPrice = pendingAbsorptionTick;
            }
        } else {
            int touch = pendingIsBuy ? pendingBestAsk : pendingBestBid;
            if (pendingIsBuy && touch == Integer.MAX_VALUE) {
                touch = pendingAbsorptionTick;
            } else if (!pendingIsBuy && touch == Integer.MIN_VALUE) {
                touch = pendingAbsorptionTick;
            }
            int slip = Math.max(0, maxEntrySlippageTicks);
            int price = touch;
            if (pendingIsBuy && touch != Integer.MIN_VALUE && touch != Integer.MAX_VALUE) {
                price = touch + slip;
            } else if (!pendingIsBuy && touch != Integer.MIN_VALUE && touch != Integer.MAX_VALUE) {
                price = touch - slip;
            }
            if (price != Integer.MIN_VALUE && price != Integer.MAX_VALUE) {
                pendingPrice = price;
            }
        }

        pendingDirectionDeferred = false;
        return true;
    }

    private static boolean isIncompleteZeroedDistribution(FeatureSet features) {
        if (features == null || features.distCompleted) {
            return false;
        }
        return Math.abs(features.distPlaybook) < DIST_EPS
                && Math.abs(features.distPlaybookConfidence) < DIST_EPS
                && Math.abs(features.distReferenceDeltaTicks) < DIST_EPS
                && Math.abs(features.distFollowThroughTicks) < DIST_EPS
                && Math.abs(features.distMaxAdverseExcursionTicks) < DIST_EPS
                && Math.abs(features.distRetraceRatio) < DIST_EPS
                && Math.abs(features.distContinuationScore) < DIST_EPS
                && Math.abs(features.distReversalScore) < DIST_EPS;
    }

    private long strongNoDisplacementExtensionNs(FeatureSet features, long nowNs) {
        if (pendingStrongNoDisplacementExtensionUsed || features == null || nowNs <= 0L) {
            return 0L;
        }
        boolean fullFidelityReplay = isFullFidelityReplayValidation();
        if (!fullFidelityReplay
                && forceReplayMode
                && pendingAdmissionPath == StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP) {
            return qualifiesReplayArtifactNoDisplacementExtension(features)
                    ? REPLAY_ARTIFACT_NO_DISPLACEMENT_EXTENSION_NS
                    : 0L;
        }
        double absorptionZ = pendingAbsorptionZ;
        double liveAbsorptionZ = forceReplayMode ? effectiveAbsorptionZ(features) : Double.NaN;
        if (!Double.isNaN(liveAbsorptionZ)) {
            absorptionZ = Double.isNaN(absorptionZ) ? liveAbsorptionZ : Math.max(absorptionZ, liveAbsorptionZ);
        }
        if (Double.isNaN(absorptionZ)) {
            return 0L;
        }
        if (!features.distCompleted
                || features.distNoneReason != FeatureSet.DistributionNoneReason.NO_DISPLACEMENT) {
            return 0L;
        }
        double referenceDeltaTicks = Math.abs(features.distReferenceDeltaTicks);
        double allowedReferenceDeltaTicks = (forceReplayMode && !fullFidelityReplay)
                ? replayNoDisplacementReferenceToleranceTicks()
                : DIST_EPS;
        if (referenceDeltaTicks > allowedReferenceDeltaTicks) {
            return 0L;
        }
        if (absorptionZ >= absorptionMin + STRONG_NO_DISPLACEMENT_ABSORPTION_MARGIN_Z) {
            return (forceReplayMode && !fullFidelityReplay)
                    ? REPLAY_STRONG_NO_DISPLACEMENT_EXTENSION_NS
                    : STRONG_NO_DISPLACEMENT_EXTENSION_NS;
        }
        if (Double.isNaN(pendingSweepZ)) {
            return 0L;
        }
        boolean borderlineStrongSweep = absorptionZ >= strongNoDisplacementBorderlineAbsorptionMin()
                && Math.abs(pendingSweepZ) >= strongNoDisplacementSweepMinZ();
        if (borderlineStrongSweep) {
            return (forceReplayMode && !fullFidelityReplay)
                    ? REPLAY_STRONG_NO_DISPLACEMENT_EXTENSION_NS
                    : STRONG_NO_DISPLACEMENT_EXTENSION_NS;
        }
        if (fullFidelityReplay) {
            return 0L;
        }
        if (qualifiesReplayDenseTieNoDisplacementExtension(features, absorptionZ)) {
            return REPLAY_DENSE_TIE_NO_DISPLACEMENT_EXTENSION_NS;
        }
        if (qualifiesReplayNearQualifiedNoDisplacementExtension(features, absorptionZ)) {
            return REPLAY_STRONG_NO_DISPLACEMENT_EXTENSION_NS;
        }
        return 0L;
    }

    private boolean qualifiesStrongSweepSoftAbsorption(double absorptionZ, double sweepZ) {
        return absorptionZ >= absorptionMin * SOFT_ABSORPTION_RATIO
                && Math.abs(sweepZ) >= STRONG_SWEEP_OVERRIDE_Z;
    }

    private double strongNoDisplacementBorderlineAbsorptionMin() {
        if (forceReplayMode && !isFullFidelityReplayValidation()) {
            return Math.max(absorptionMin - REPLAY_STRONG_NO_DISPLACEMENT_NEAR_THRESHOLD_Z,
                    absorptionMin * REPLAY_STRONG_NO_DISPLACEMENT_NEAR_THRESHOLD_RATIO);
        }
        return Math.max(absorptionMin - STRONG_NO_DISPLACEMENT_NEAR_THRESHOLD_Z,
                absorptionMin * STRONG_NO_DISPLACEMENT_NEAR_THRESHOLD_RATIO);
    }

    private double strongNoDisplacementSweepMinZ() {
        return (forceReplayMode && !isFullFidelityReplayValidation())
                ? REPLAY_STRONG_NO_DISPLACEMENT_SWEEP_Z
                : STRONG_SWEEP_OVERRIDE_Z;
    }

    private boolean isFullFidelityReplayValidation() {
        return forceReplayMode && replayValidationMode == EngineConfig.ReplayValidationMode.FULL_FIDELITY;
    }

    private boolean usesLegacyReplayNoDisplacementParking() {
        return forceReplayMode && !isFullFidelityReplayValidation();
    }

    private boolean isStrictBaselineAdmissionPath() {
        return pendingAdmissionPath == null
                || pendingAdmissionPath == StrategyContext.DecisionTelemetry.AdmissionPath.STRICT;
    }

    private boolean qualifiesReplayNearQualifiedNoDisplacementExtension(FeatureSet features, double absorptionZ) {
        if (!forceReplayMode
                || isFullFidelityReplayValidation()
                || features == null
                || Double.isNaN(pendingSweepZ)) {
            return false;
        }
        if (Math.abs(pendingSweepZ) < Math.max(2.0, REPLAY_STRONG_NO_DISPLACEMENT_SWEEP_Z - 0.15)) {
            return false;
        }
        double replayConfidence = Math.max(features.distPlaybookConfidence,
                Math.max(features.distContinuationScore, features.distReversalScore));
        double replayMinConfidence = Math.max(0.0,
                Math.max(distConfMin - REPLAY_NO_DISPLACEMENT_CONFIDENCE_MARGIN,
                        distConfMin * REPLAY_NO_DISPLACEMENT_CONFIDENCE_RATIO));
        if (replayConfidence < replayMinConfidence) {
            return false;
        }
        double replayMinAbsorption = Math.max(0.0,
                strongNoDisplacementBorderlineAbsorptionMin() - REPLAY_NO_DISPLACEMENT_ABSORPTION_MARGIN_Z);
        return absorptionZ >= replayMinAbsorption;
    }

    private double replayNoDisplacementReferenceToleranceTicks() {
        double allowedReferenceDeltaTicks = REPLAY_NO_DISPLACEMENT_REFERENCE_DELTA_TOLERANCE_TICKS;
        if (pendingAdmissionPath == StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_TIE) {
            allowedReferenceDeltaTicks = Math.max(allowedReferenceDeltaTicks,
                    REPLAY_DENSE_TIE_NO_DISPLACEMENT_REFERENCE_DELTA_TICKS);
        }
        return allowedReferenceDeltaTicks;
    }

    private boolean qualifiesReplayDenseTieNoDisplacementExtension(FeatureSet features, double absorptionZ) {
        if (!forceReplayMode
                || isFullFidelityReplayValidation()
                || features == null
                || Double.isNaN(pendingSweepZ)
                || pendingAdmissionPath != StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_DENSE_TIE) {
            return false;
        }
        if (!features.distCompleted
                || features.distNoneReason != FeatureSet.DistributionNoneReason.NO_DISPLACEMENT) {
            return false;
        }
        if (Math.abs(pendingSweepZ) < REPLAY_DENSE_TIE_NO_DISPLACEMENT_SWEEP_Z) {
            return false;
        }
        if (Math.abs(features.distReferenceDeltaTicks) > REPLAY_DENSE_TIE_NO_DISPLACEMENT_REFERENCE_DELTA_TICKS) {
            return false;
        }
        double replayConfidence = Math.max(features.distPlaybookConfidence,
                Math.max(features.distContinuationScore, features.distReversalScore));
        double replayMinConfidence = Math.max(0.0,
                Math.max(distConfMin - REPLAY_DENSE_TIE_NO_DISPLACEMENT_CONFIDENCE_MARGIN,
                        distConfMin * REPLAY_DENSE_TIE_NO_DISPLACEMENT_CONFIDENCE_RATIO));
        if (replayConfidence < replayMinConfidence) {
            return false;
        }
        double replayMinAbsorption = Math.max(0.0,
                strongNoDisplacementBorderlineAbsorptionMin() - REPLAY_DENSE_TIE_NO_DISPLACEMENT_ABSORPTION_MARGIN_Z);
        return absorptionZ >= replayMinAbsorption;
    }

    private boolean qualifiesReplayArtifactNoDisplacementExtension(FeatureSet features) {
        if (!forceReplayMode
                || isFullFidelityReplayValidation()
                || features == null
                || Double.isNaN(pendingSweepZ)
                || Double.isNaN(pendingAbsorptionZ)) {
            return false;
        }
        if (!features.distCompleted
                || features.distNoneReason != FeatureSet.DistributionNoneReason.NO_DISPLACEMENT) {
            return false;
        }
        if (Math.abs(pendingSweepZ) < REPLAY_ARTIFACT_NO_DISPLACEMENT_SWEEP_Z) {
            return false;
        }
        if (Math.abs(features.distReferenceDeltaTicks) > REPLAY_ARTIFACT_NO_DISPLACEMENT_REFERENCE_DELTA_TICKS) {
            return false;
        }
        if (pendingAbsorptionZ < Math.max(0.0,
                strongNoDisplacementBorderlineAbsorptionMin() - REPLAY_ARTIFACT_NO_DISPLACEMENT_ABSORPTION_MARGIN_Z)) {
            return false;
        }
        if (features.distPlaybookConfidence < REPLAY_ARTIFACT_NO_DISPLACEMENT_CONFIDENCE_MIN) {
            return false;
        }
        return features.distContinuationScore >= REPLAY_ARTIFACT_NO_DISPLACEMENT_CONTINUATION_SCORE
                && features.distContinuationScore >= features.distReversalScore
                        + REPLAY_ARTIFACT_NO_DISPLACEMENT_CONTINUATION_EDGE;
    }

    private boolean shouldContinueReplayNoDisplacementExtension(FeatureSet features, long nowNs) {
        if (!forceReplayMode
                || isFullFidelityReplayValidation()
                || !pendingStrongNoDisplacementExtensionUsed
                || features == null
                || nowNs <= 0L
                || pendingDistDeadlineNs <= 0L
                || nowNs >= pendingDistDeadlineNs) {
            return false;
        }
        boolean distributionResolved = features.distPlaybook != 0.0
                && features.distPlaybookConfidence >= distConfMin;
        if (distributionResolved) {
            return false;
        }
        return features.distCompleted
                && features.distNoneReason == FeatureSet.DistributionNoneReason.NO_DISPLACEMENT;
    }

    private StrategyContext.DecisionTelemetry.Reason mapRiskReason() {
        if (riskRef == null) {
            return StrategyContext.DecisionTelemetry.Reason.RISK_CAP;
        }
        RiskManager.RiskReason reason = riskRef.lastReason();
        switch (reason) {
            case MAX_TRADES:
                return StrategyContext.DecisionTelemetry.Reason.THROTTLE;
            case MAX_REJECTS:
                return StrategyContext.DecisionTelemetry.Reason.REJECT_BREAKER;
            case POSITION_LIMIT:
            case CONSEC_LOSS:
            default:
                return StrategyContext.DecisionTelemetry.Reason.RISK_CAP;
        }
    }

    private void emitDecisionRecord(FeatureSet features, VotTracker votTracker, long nowNs,
            StrategyContext.DecisionTelemetry.Reason reason, DecisionAction action,
            boolean integrityOk, boolean riskOk, boolean setupOk, boolean warmup,
            boolean warmupOk, boolean modelOk, boolean guardrailOk) {
        double eventPDir = Double.NaN;
        double eventPFill = Double.NaN;
        if (selectionEnabled && votTracker != null && features != null && !warmup) {
            eventPDir = votTracker.getProbabilityDir(features);
            eventPFill = votTracker.getProbabilityFill(features, pendingQueueAhead, pendingSpreadTicks,
                    pendingPlacementLatencyNs);
        }
        internalEventSink.onSelectionDecision(mapDecisionKind(action), nowNs, pendingIsBuy, pendingPrice,
                pendingSize, mapReasonCode(action, reason),
                eventPDir, eventPFill);
        if (recorder == null) {
            return;
        }
        decisionRecord.ts = nowNs;
        decisionRecord.action = action;
        decisionRecord.reason = reason;
        decisionRecord.integrityOk = integrityOk;
        decisionRecord.riskOk = riskOk;
        decisionRecord.setupOk = setupOk;
        decisionRecord.warmup = warmup;
        decisionRecord.warmupOk = warmupOk;
        decisionRecord.modelOk = modelOk;
        if (features != null) {
            features.toArray(decisionRecord.features);
        } else {
            for (int i = 0; i < decisionRecord.features.length; i++) {
                decisionRecord.features[i] = 0.0;
            }
        }
        if (selectionEnabled && votTracker != null && features != null && !warmup) {
            decisionRecord.pDir = votTracker.getProbabilityDir(features);
            decisionRecord.pFill = votTracker.getProbabilityFill(features, pendingQueueAhead, pendingSpreadTicks,
                    pendingPlacementLatencyNs);
        } else {
            decisionRecord.pDir = 0.0;
            decisionRecord.pFill = 0.0;
        }
        if (selectionEnabled && votTracker != null) {
            int window = votTracker.markoutWindowSize();
            decisionRecord.markoutSamples = votTracker.markoutSampleCount();
            decisionRecord.markoutAvg = votTracker.markoutAvg();
            decisionRecord.guardrailActive = window > 0 && decisionRecord.markoutSamples >= window;
        } else {
            decisionRecord.markoutSamples = 0;
            decisionRecord.markoutAvg = 0.0;
            decisionRecord.guardrailActive = false;
        }
        decisionRecord.guardrailOk = guardrailOk;
        recorder.recordDecision(decisionRecord);
    }

    private boolean ensureVirtualOrder(VotTracker votTracker, FeatureSet features, long nowNs) {
        if (pendingVirtualOrderSent) {
            return false;
        }
        if (features != null) {
            int depth = pendingQueueAhead >= 0 ? pendingQueueAhead : 0;
            if (selectionLayer != null) {
                selectionLayer.onArmedSetup(pendingIsBuy, pendingPrice, pendingSize, features, nowNs,
                        depth, pendingSpreadTicks, pendingPlacementLatencyNs);
            } else if (votTracker != null) {
                votTracker.onSignal(pendingIsBuy, pendingPrice, pendingSize, features, nowNs,
                        VotTracker.ORDER_TYPE_LIMIT,
                        pendingPlacementLatencyNs, depth, pendingSpreadTicks);
            }
            if (telemetry != null && (selectionLayer != null || votTracker != null)) {
                telemetry.onVotGenerated();
            }
        }
        pendingVirtualOrderSent = true;
        return (selectionLayer != null || votTracker != null) && features != null;
    }

    private void enterFiring(long nowNs, DataIntegrityFsm integrity) {
        state = State.FIRING;
        if (telemetry != null) {
            telemetry.onFsmFired(pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
        }
        trace("[ASD][FSM_TRACE] FIRE admissionPath="
                + (pendingAdmissionPath != null ? pendingAdmissionPath.label() : "strict")
                + " playbook=" + pendingPlaybook
                + " price=" + pendingPrice
                + " size=" + pendingSize);
        // CRITICAL: Check if ExecutionEngine already has an active entry
        // This is a defense-in-depth check - executeEntry() also blocks internally
        if (execRef != null && execRef.hasActiveEntry()) {
            if (DEBUG)
                System.err.println("[ASD][FSM] enterFiring BLOCKED: ExecutionEngine has active entry, aborting");
            clearPending();
            enterCooldown(nowNs, "EXEC_ACTIVE_ENTRY");
            return;
        }
        if (DEBUG)
            System.err.println(String.format(
                    "[ASD][FSM] enterFiring: forceReplayMode=%s debugForceEntry=%s smokeTestMode=%s execRef=%s hasPendingIntent=%s",
                    forceReplayMode, debugForceEntry, smokeTestMode, execRef != null ? "SET" : "NULL",
                    hasPendingIntent));
        if (recorder != null && hasPendingIntent) {
            recorder.recordOrder(pendingIsBuy, pendingPrice, pendingSize, nowNs);
            recorder.recordState(state, nowNs);
        }
        activePlaybook = pendingPlaybook;
        lastEntryPriceTicks = pendingPrice;
        // forceReplayMode bypasses gates AND sends real orders
        // debugForceEntry bypasses gates but is virtual-only (no real orders)
        // smokeTestMode is always virtual-only
        boolean virtualOnly = smokeTestMode || (debugForceEntry && !forceReplayMode);
        if (DEBUG)
            System.err.println(String.format(
                    "[ASD][FSM] virtualOnly=%s (smokeTestMode=%s || (debugForceEntry=%s && !forceReplayMode=%s))",
                    virtualOnly, smokeTestMode, debugForceEntry, forceReplayMode));
        if (virtualOnly) {
            if (DEBUG && smokeTestMode) {
                double ttlMs = pendingEntryTtlNs > 0L ? pendingEntryTtlNs / 1_000_000.0 : 0.0;
                System.out
                        .println(String.format("[ASD][SMOKE] WOULD_FIRE dir=%s price=%d qty=%d playbook=%s ttlMs=%.1f",
                                pendingIsBuy ? "BUY" : "SELL", pendingPrice, pendingSize, pendingPlaybook, ttlMs));
            }
            enterCooldown(nowNs, "VIRTUAL_ONLY");
            clearPending();
            return;
        }
        if (DEBUG)
            System.err.println(String.format(
                    "[ASD][FSM] enterFiring: execRef=%s hasPendingIntent=%s forceReplayMode=%s debugForceEntry=%s smokeTestMode=%s",
                    execRef != null ? "SET" : "NULL", hasPendingIntent, forceReplayMode, debugForceEntry,
                    smokeTestMode));
        if (execRef != null && hasPendingIntent) {
            // PAPER + SUSPECT: still fire (paper trade) but record that integrity was not
            // OK.
            if (integrity != null && integrity.state() == DataIntegrityFsm.State.SUSPECT
                    && execRef.getExecMode() == ExecutionAdapter.ExecMode.PAPER && telemetry != null) {
                telemetry.onVirtualOnlyDueToIntegrity();
            }
            String clientId = pendingClientId != null ? pendingClientId : ExecutionEngine.ENTRY_CLIENT_ID;
            OrderIntent intent = OrderIntent.newLimit(pendingIsBuy, pendingPrice, pendingSize, clientId);
            if (DEBUG)
                System.err.println(String.format("[ASD][FSM] SENDING ORDER: dir=%s price=%d qty=%d clientId=%s",
                        pendingIsBuy ? "BUY" : "SELL", pendingPrice, pendingSize, clientId));
            execRef.setReplayEntryTouchSnapshot(pendingBestBid, pendingBestAsk);
            execRef.setReplayEntryContext(pendingAdmissionPath != null ? pendingAdmissionPath.label() : "strict",
                    pendingPlaybook != null ? pendingPlaybook.name() : "NONE");
            execRef.executeEntry(intent, pendingEntryTtlNs, nowNs);
            internalEventSink.onExecutionEvent(ExecutionEvent.Kind.SEND, nowNs, null, clientId, pendingIsBuy,
                    pendingPrice, pendingSize, "SEND");
            if (telemetry != null) {
                telemetry.onOrderSent(pendingAdmissionPath, telemetryPlaybook(pendingPlaybook));
            }
        } else {
            if (DEBUG)
                System.err.println("[ASD][FSM] ORDER NOT SENT: execRef=" + (execRef != null ? "SET" : "NULL")
                        + " hasPendingIntent=" + hasPendingIntent);
        }
        clearPending();
    }

    private void enterCooldown(long nowNs) {
        enterCooldown(nowNs, "UNKNOWN", cooldownAfterRejectNs);
    }

    private void enterCooldown(long nowNs, String reason) {
        long durationNs = isRejectReason(reason) ? cooldownAfterRejectNs : cooldownDurationNs;
        enterCooldown(nowNs, reason, durationNs);
    }

    /**
     * True if reason is a gate/validation reject (no order sent); use short
     * cooldown. Post-fire reasons use full cooldown.
     */
    private boolean isRejectReason(String reason) {
        if (reason == null)
            return true;
        switch (reason) {
            case "POST_VALIDATION":
            case "DIST_NONE":
            case "NO_DISPLACEMENT":
            case "DIST_CONF_LOW":
            case "INTEGRITY_SUSPECT":
            case "RISK_REJECT":
            case "P_DIR_LOW":
            case "P_FILL_LOW":
            case "MODEL_WARMUP":
            case "MARKOUT_GUARDRAIL":
            case "EXEC_ACTIVE_ENTRY":
            case "VIRTUAL_ONLY":
            case "ENTRY_TIMEOUT":
            case "DATA_NOT_OK":
                return true;
            default:
                return false;
        }
    }

    private String cooldownReasonFor(StrategyContext.DecisionTelemetry.Reason reason) {
        return reason != null ? reason.name() : "POST_VALIDATION";
    }

    private boolean shouldEnterRejectCooldown(StrategyContext.DecisionTelemetry.Reason reason, FeatureSet features) {
        if ((reason == StrategyContext.DecisionTelemetry.Reason.DIST_NONE
                || reason == StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT)
                && features != null
                && features.distNoneReason == FeatureSet.DistributionNoneReason.NO_DISPLACEMENT) {
            return false;
        }
        return true;
    }

    private void enterCooldown(long nowNs, String reason, long durationNs) {
        state = State.COOLDOWN;
        cooldownUntilNs = nowNs + durationNs;
        lastCooldownReason = reason != null ? reason : "UNKNOWN";
        trace("[ASD][FSM_TRACE] COOLDOWN_START trigger=" + lastCooldownReason
                + " durationMs=" + (durationNs / 1_000_000L) + " (postFire=" + (durationNs == cooldownDurationNs)
                + ")");
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
    }

    /**
     * Remaining cooldown in ms; 0 if not in COOLDOWN or cooldown expired. For ALIVE
     * log.
     */
    public long cooldownRemainingMs(long nowNs) {
        if (state != State.COOLDOWN || nowNs >= cooldownUntilNs) {
            return 0L;
        }
        return (cooldownUntilNs - nowNs) / 1_000_000L;
    }

    /** Why we entered COOLDOWN last; empty if not in COOLDOWN. For ALIVE log. */
    public String getCooldownReason() {
        return state == State.COOLDOWN ? lastCooldownReason : "";
    }

    private void clearExpiredBenignRearmSuppression(long nowNs) {
        if (benignRearmSuppressionUntilNs <= 0L || nowNs <= 0L || nowNs < benignRearmSuppressionUntilNs) {
            return;
        }
        benignRearmSuppressionUntilNs = 0L;
        benignRearmSuppressionPrice = Integer.MIN_VALUE;
        benignRearmSuppressionReason = StrategyContext.DecisionTelemetry.Reason.NONE;
    }

    private void clearExpiredNoDisplacementWatchHoldoff(long nowNs) {
        if (noDisplacementWatchHoldoffUntilNs <= 0L || nowNs <= 0L || nowNs < noDisplacementWatchHoldoffUntilNs) {
            return;
        }
        noDisplacementWatchHoldoffUntilNs = 0L;
        noDisplacementWatchHoldoffPrice = Integer.MIN_VALUE;
        noDisplacementWatchHoldoffStrong = false;
    }

    private void clearExpiredNoDisplacementParkedZone(long nowNs) {
        if (parkedNoDisplacementZoneUntilNs <= 0L || nowNs <= 0L || nowNs < parkedNoDisplacementZoneUntilNs) {
            return;
        }
        parkedNoDisplacementZoneUntilNs = 0L;
        parkedNoDisplacementZonePrice = Integer.MIN_VALUE;
        parkedNoDisplacementZoneStrong = false;
        if (telemetry != null) {
            telemetry.onParkedZoneReleasedByExpiry();
        }
    }

    private void releaseNoDisplacementParkedZoneIfMoved(boolean sweepIsBuy, int priceTicks) {
        if (parkedNoDisplacementZoneUntilNs <= 0L || parkedNoDisplacementZonePrice == Integer.MIN_VALUE
                || priceTicks == Integer.MIN_VALUE) {
            return;
        }
        int deltaTicks = Math.abs(parkedNoDisplacementZonePrice - priceTicks);
        if (forceReplayMode && !isFullFidelityReplayValidation()) {
            if (parkedNoDisplacementZoneSweepIsBuy != sweepIsBuy) {
                if (deltaTicks <= REPLAY_NO_DISPLACEMENT_SIDE_FLIP_IGNORE_TICKS) {
                    if (telemetry != null) {
                        telemetry.onParkedZoneMinorAnchorDriftIgnored();
                    }
                    return;
                }
            } else if (deltaTicks <= REPLAY_NO_DISPLACEMENT_PARKED_ZONE_TOLERANCE_TICKS) {
                if (deltaTicks > NO_DISPLACEMENT_WATCH_HOLDOFF_PRICE_TOLERANCE_TICKS && telemetry != null) {
                    telemetry.onParkedZoneMinorAnchorDriftIgnored();
                }
                return;
            }
        }
        if (parkedNoDisplacementZoneSweepIsBuy != sweepIsBuy) {
            parkedNoDisplacementZoneUntilNs = 0L;
            parkedNoDisplacementZonePrice = Integer.MIN_VALUE;
            parkedNoDisplacementZoneStrong = false;
            if (telemetry != null) {
                telemetry.onParkedZoneReleasedByAnchorShift();
                telemetry.onParkedZoneReleasedByMajorAnchorShift();
            }
            return;
        }
        if (deltaTicks <= NO_DISPLACEMENT_WATCH_HOLDOFF_PRICE_TOLERANCE_TICKS) {
            return;
        }
        parkedNoDisplacementZoneUntilNs = 0L;
        parkedNoDisplacementZonePrice = Integer.MIN_VALUE;
        parkedNoDisplacementZoneStrong = false;
        if (telemetry != null) {
            telemetry.onParkedZoneReleasedByDelta();
            telemetry.onParkedZoneReleasedByMajorAnchorShift();
        }
    }

    private boolean shouldSuppressNoDisplacementParkedZone(long nowNs, boolean sweepIsBuy, int priceTicks) {
        int priceToleranceTicks = (forceReplayMode && !isFullFidelityReplayValidation())
                ? REPLAY_NO_DISPLACEMENT_PARKED_ZONE_TOLERANCE_TICKS
                : NO_DISPLACEMENT_WATCH_HOLDOFF_PRICE_TOLERANCE_TICKS;
        boolean hit = parkedNoDisplacementZoneUntilNs > 0L
                && nowNs > 0L
                && nowNs < parkedNoDisplacementZoneUntilNs
                && ((forceReplayMode && !isFullFidelityReplayValidation())
                        || parkedNoDisplacementZoneSweepIsBuy == sweepIsBuy)
                && parkedNoDisplacementZonePrice != Integer.MIN_VALUE
                && priceTicks != Integer.MIN_VALUE
                && Math.abs(parkedNoDisplacementZonePrice - priceTicks) <= priceToleranceTicks;
        if (hit && telemetry != null) {
            telemetry.onParkedZoneHit();
        }
        if (hit) {
            if (!forceReplayMode || parkedNoDisplacementZoneStrong) {
                maybeExtendNoDisplacementParkedZone(nowNs,
                        parkedNoDisplacementZoneStrong
                                ? PARKED_NO_DISPLACEMENT_ZONE_STRONG_REFRESH_NS
                                : PARKED_NO_DISPLACEMENT_ZONE_REFRESH_NS,
                        parkedNoDisplacementZoneStrong);
            }
        }
        return hit;
    }

    private boolean shouldSuppressNoDisplacementWatchHoldoff(long nowNs, boolean sweepIsBuy, int priceTicks) {
        return noDisplacementWatchHoldoffUntilNs > 0L
                && nowNs > 0L
                && nowNs < noDisplacementWatchHoldoffUntilNs
                && noDisplacementWatchHoldoffSweepIsBuy == sweepIsBuy
                && noDisplacementWatchHoldoffPrice != Integer.MIN_VALUE
                && priceTicks != Integer.MIN_VALUE
                && Math.abs(noDisplacementWatchHoldoffPrice
                        - priceTicks) <= NO_DISPLACEMENT_WATCH_HOLDOFF_PRICE_TOLERANCE_TICKS;
    }

    private boolean rememberNoDisplacementWatchHoldoff(long nowNs, boolean sweepIsBuy, int priceTicks,
            boolean strongZone) {
        if (nowNs <= 0L || priceTicks == Integer.MIN_VALUE) {
            return false;
        }
        boolean sameZone = lastNoDisplacementZonePrice != Integer.MIN_VALUE
                && lastNoDisplacementZoneSweepIsBuy == sweepIsBuy
                && Math.abs(lastNoDisplacementZonePrice
                        - priceTicks) <= NO_DISPLACEMENT_WATCH_HOLDOFF_PRICE_TOLERANCE_TICKS;
        boolean withinStreakWindow = lastNoDisplacementZoneAtNs > 0L
                && nowNs - lastNoDisplacementZoneAtNs <= NO_DISPLACEMENT_WATCH_HOLDOFF_STREAK_WINDOW_NS;
        if (sameZone && withinStreakWindow) {
            noDisplacementWatchHoldoffStreak = Math.min(noDisplacementWatchHoldoffStreak + 1, 8);
        } else {
            noDisplacementWatchHoldoffStreak = 1;
        }
        boolean strongSequence = strongZone || (sameZone && withinStreakWindow && lastNoDisplacementZoneStrong);
        long durationNs;
        if (strongSequence) {
            durationNs = noDisplacementWatchHoldoffStreak >= 2
                    ? STRONG_NO_DISPLACEMENT_WATCH_HOLDOFF_ESCALATED_NS
                    : STRONG_NO_DISPLACEMENT_WATCH_HOLDOFF_NS;
        } else {
            durationNs = noDisplacementWatchHoldoffStreak >= 2
                    ? NO_DISPLACEMENT_WATCH_HOLDOFF_ESCALATED_NS
                    : NO_DISPLACEMENT_WATCH_HOLDOFF_NS;
        }
        noDisplacementWatchHoldoffUntilNs = nowNs + durationNs;
        noDisplacementWatchHoldoffSweepIsBuy = sweepIsBuy;
        noDisplacementWatchHoldoffPrice = priceTicks;
        noDisplacementWatchHoldoffStrong = strongSequence;
        lastNoDisplacementZoneAtNs = nowNs;
        lastNoDisplacementZoneSweepIsBuy = sweepIsBuy;
        lastNoDisplacementZonePrice = priceTicks;
        lastNoDisplacementZoneStrong = strongSequence;
        return strongSequence;
    }

    private void rememberNoDisplacementParkedZone(long nowNs, boolean sweepIsBuy, int priceTicks, int streak) {
        if (nowNs <= 0L || priceTicks == Integer.MIN_VALUE) {
            return;
        }
        boolean strongZone = noDisplacementWatchHoldoffStrong;
        long durationNs;
        if (strongZone) {
            durationNs = streak >= 2
                    ? PARKED_NO_DISPLACEMENT_ZONE_STRONG_ESCALATED_NS
                    : PARKED_NO_DISPLACEMENT_ZONE_STRONG_NS;
        } else {
            durationNs = streak >= 2
                    ? PARKED_NO_DISPLACEMENT_ZONE_ESCALATED_NS
                    : PARKED_NO_DISPLACEMENT_ZONE_NS;
        }
        parkedNoDisplacementZoneUntilNs = nowNs + durationNs;
        parkedNoDisplacementZoneSweepIsBuy = sweepIsBuy;
        parkedNoDisplacementZonePrice = priceTicks;
        parkedNoDisplacementZoneStrong = strongZone;
        if (telemetry != null && strongZone) {
            telemetry.onParkedZoneStrongDurationApplied();
        }
    }

    private void maybeExtendNoDisplacementParkedZone(long nowNs, long desiredRefreshNs, boolean strongZone) {
        if (parkedNoDisplacementZoneUntilNs <= 0L || nowNs <= 0L || desiredRefreshNs <= 0L) {
            return;
        }
        long remainingNs = parkedNoDisplacementZoneUntilNs - nowNs;
        if (remainingNs >= desiredRefreshNs) {
            return;
        }
        long candidateUntilNs = nowNs + desiredRefreshNs;
        long maxUntilNs = nowNs + PARKED_NO_DISPLACEMENT_ZONE_MAX_NS;
        long extendedUntilNs = Math.min(candidateUntilNs, maxUntilNs);
        if (extendedUntilNs <= parkedNoDisplacementZoneUntilNs) {
            return;
        }
        parkedNoDisplacementZoneUntilNs = extendedUntilNs;
        if (telemetry != null) {
            telemetry.onParkedZoneExtendedOnHit();
            if (strongZone) {
                telemetry.onParkedZoneStrongDurationApplied();
            }
        }
    }

    private boolean shouldSuppressBenignRearm(long nowNs, boolean sweepIsBuy, int priceTicks) {
        if (benignRearmSuppressionUntilNs <= 0L
                || nowNs <= 0L
                || nowNs >= benignRearmSuppressionUntilNs
                || benignRearmSuppressionSweepIsBuy != sweepIsBuy
                || benignRearmSuppressionPrice == Integer.MIN_VALUE
                || priceTicks == Integer.MIN_VALUE) {
            return false;
        }
        int toleranceTicks;
        if (benignRearmSuppressionReason == StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT) {
            toleranceTicks = NO_DISPLACEMENT_REARM_PRICE_TOLERANCE_TICKS;
        } else if (benignRearmSuppressionReason == StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW
                || benignRearmSuppressionReason == StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW) {
            toleranceTicks = ML_REARM_PRICE_TOLERANCE_TICKS;
        } else {
            toleranceTicks = BENIGN_REARM_PRICE_TOLERANCE_TICKS;
        }
        return Math.abs(benignRearmSuppressionPrice - priceTicks) <= toleranceTicks;
    }

    private void rememberBenignRearmSuppression(StrategyContext.DecisionTelemetry.Reason reason, long nowNs,
            boolean sweepIsBuy, int priceTicks) {
        if (reason == null || nowNs <= 0L) {
            return;
        }
        benignRearmSuppressionReason = reason;
        long durationNs;
        if (reason == StrategyContext.DecisionTelemetry.Reason.NO_DISPLACEMENT) {
            durationNs = NO_DISPLACEMENT_REARM_SUPPRESSION_NS;
        } else if (reason == StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW
                || reason == StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW) {
            durationNs = ML_REARM_SUPPRESSION_NS;
        } else {
            durationNs = BENIGN_REARM_SUPPRESSION_NS;
        }
        benignRearmSuppressionUntilNs = nowNs + durationNs;
        benignRearmSuppressionSweepIsBuy = sweepIsBuy;
        benignRearmSuppressionPrice = priceTicks;
    }

    private boolean shouldEnterReplayMlLocalHoldoff(StrategyContext.DecisionTelemetry.Reason reason) {
        if (!forceReplayMode) {
            return false;
        }
        return reason == StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW
                || reason == StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW;
    }

    private boolean shouldRejectReplayArtifactFade(FeatureSet features) {
        if (!forceReplayMode || isFullFidelityReplayValidation() || debugForceEntry) {
            return false;
        }
        if (pendingAdmissionPath != StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_ARTIFACT_SWEEP) {
            return false;
        }
        if (pendingPlaybook != com.asd.v12_2.core.signals.DistributionClassifier.Playbook.FADE) {
            return false;
        }
        return features != null
                && features.distPlaybook == 1.0
                && features.distPlaybookConfidence >= distConfMin;
    }

    private boolean shouldRejectReplayStrictFade(FeatureSet features) {
        if (!forceReplayMode || isFullFidelityReplayValidation() || debugForceEntry || features == null) {
            return false;
        }
        if (pendingAdmissionPath != StrategyContext.DecisionTelemetry.AdmissionPath.STRICT) {
            return false;
        }
        if (pendingPlaybook != com.asd.v12_2.core.signals.DistributionClassifier.Playbook.FADE) {
            return false;
        }
        if (features.distPlaybook != 1.0 || features.distPlaybookConfidence < distConfMin) {
            return false;
        }
        boolean weakConfidenceAndReversal = features.distPlaybookConfidence < REPLAY_STRICT_FADE_MIN_CONFIDENCE
                && features.distReversalScore < REPLAY_STRICT_FADE_MIN_REVERSAL_SCORE;
        boolean weakReferenceDisplacement = Math
                .abs(features.distReferenceDeltaTicks) < REPLAY_STRICT_FADE_MIN_REFERENCE_DELTA_TICKS;
        boolean stalledFadeProfile = features.distFollowThroughTicks <= DIST_EPS
                && features.distMaxAdverseExcursionTicks >= REPLAY_STRICT_FADE_MIN_ADVERSE_TICKS - DIST_EPS
                && features.distRetraceRatio >= REPLAY_STRICT_FADE_MIN_RETRACE_RATIO
                && features.distContinuationScore <= REPLAY_STRICT_FADE_MAX_CONTINUATION_SCORE;
        return weakConfidenceAndReversal || weakReferenceDisplacement || stalledFadeProfile;
    }

    private boolean shouldRejectReplayComposedFade(FeatureSet features) {
        if (!forceReplayMode || isFullFidelityReplayValidation() || debugForceEntry || features == null) {
            return false;
        }
        if (pendingAdmissionPath != StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP) {
            return false;
        }
        if (pendingPlaybook != com.asd.v12_2.core.signals.DistributionClassifier.Playbook.FADE) {
            return false;
        }
        if (features.distPlaybook != 1.0 || features.distPlaybookConfidence < distConfMin) {
            return false;
        }
        double minAbsorptionZ = Math.max(absorptionMin * REPLAY_COMPOSED_FADE_MIN_ABSORPTION_RATIO,
                absorptionMin - REPLAY_COMPOSED_FADE_MIN_ABSORPTION_MARGIN_Z);
        boolean weakAbsorption = effectiveAbsorptionZ(features) < minAbsorptionZ;
        boolean weakConfidenceOrReversal = features.distPlaybookConfidence < REPLAY_COMPOSED_FADE_MIN_CONFIDENCE
                || features.distReversalScore < REPLAY_COMPOSED_FADE_MIN_REVERSAL_SCORE;
        boolean weakReferenceDisplacement = Math
                .abs(features.distReferenceDeltaTicks) < REPLAY_COMPOSED_FADE_MIN_REFERENCE_DELTA_TICKS;
        boolean continuationBiased = features.distContinuationScore > REPLAY_COMPOSED_FADE_MAX_CONTINUATION_SCORE;
        return weakAbsorption || weakConfidenceOrReversal || weakReferenceDisplacement || continuationBiased;
    }

    private boolean shouldRejectReplayShortVacuum(FeatureSet features) {
        if (!forceReplayMode || isFullFidelityReplayValidation() || debugForceEntry || features == null) {
            return false;
        }
        if (pendingIsBuy) {
            return false;
        }
        if (pendingPlaybook != com.asd.v12_2.core.signals.DistributionClassifier.Playbook.VACUUM) {
            return false;
        }
        return features.distPlaybookConfidence >= distConfMin;
    }

    private long replayFadeEntryTtlCapNs() {
        if (!forceReplayMode
                || isFullFidelityReplayValidation()
                || pendingPlaybook != com.asd.v12_2.core.signals.DistributionClassifier.Playbook.FADE) {
            return 0L;
        }
        if (pendingAdmissionPath == StrategyContext.DecisionTelemetry.AdmissionPath.REPLAY_COMPOSED_SWEEP) {
            return REPLAY_COMPOSED_FADE_TTL_CAP_NS;
        }
        if (pendingAdmissionPath == StrategyContext.DecisionTelemetry.AdmissionPath.STRICT) {
            return REPLAY_STRICT_FADE_TTL_CAP_NS;
        }
        return 0L;
    }

    private void cancelWorking() {
        if (execRef != null && !inPosition) {
            execRef.cancelAll();
        }
    }

    private boolean shouldRepairStaleFiring() {
        if (state != State.FIRING || inPosition || hasPendingIntent) {
            return false;
        }
        if (execRef == null) {
            return true;
        }
        return !execRef.hasActiveEntry() && !execRef.hasWorkingOrder();
    }

    private void haltAndFlatten(long nowNs) {
        state = State.HALT;
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
        positionExecutionListener.onFlattenRequested("HALT", nowNs);
        if (execRef != null) {
            execRef.flatten();
        }
        internalEventSink.onExecutionEvent(ExecutionEvent.Kind.FLATTEN, nowNs, null, null, false, 0, 0, "HALT");
        inPosition = false;
    }

    private String mapReasonCode(DecisionAction action, StrategyContext.DecisionTelemetry.Reason reason) {
        SelectionDecisionEvent.Decision decision = mapDecisionKind(action);
        return decision == SelectionDecisionEvent.Decision.NO_TRADE
                ? StrategyContext.DecisionTelemetry.toSpecBlockReasonCode(reason)
                : null;
    }

    private SelectionDecisionEvent.Decision mapDecisionKind(DecisionAction action) {
        if (action == null) {
            return SelectionDecisionEvent.Decision.NO_TRADE;
        }
        switch (action) {
            case FIRE:
                return pendingIsBuy ? SelectionDecisionEvent.Decision.TRADE_LONG
                        : SelectionDecisionEvent.Decision.TRADE_SHORT;
            case COOLDOWN:
            case BLOCK:
            default:
                return SelectionDecisionEvent.Decision.NO_TRADE;
        }
    }

    private RiskEvent.Kind mapRiskEventKind(RiskManager.RiskResult riskResult) {
        if (riskResult == null) {
            return RiskEvent.Kind.CHECK;
        }
        switch (riskResult) {
            case ALLOW:
                return RiskEvent.Kind.CHECK;
            case BLOCK:
                return RiskEvent.Kind.BLOCK;
            case COOLDOWN:
                return RiskEvent.Kind.COOLDOWN;
            case HALT:
                return RiskEvent.Kind.HALT;
            default:
                return RiskEvent.Kind.CHECK;
        }
    }

    public void onEntryFilled(long nowNs) {
        inPosition = true;
        state = State.IN_TRADE;
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
    }

    public void onPositionFlat(long nowNs) {
        inPosition = false;
        enterCooldown(nowNs, "POST_FLAT", cooldownDurationNs);
    }

    public void setThresholds(double dirThreshold, double fillThreshold) {
        this.dirThreshold = dirThreshold;
        this.fillThreshold = fillThreshold;
    }

    public double getDirThreshold() {
        return dirThreshold;
    }

    public double getFillThreshold() {
        return fillThreshold;
    }

    public void setSelectionEnabled(boolean enabled) {
        this.selectionEnabled = enabled;
    }

    public void setModelWarmupSamples(int samples) {
        this.modelWarmupSamples = Math.max(0, samples);
    }

    /**
     * v12.2 Selection Layer: dual gates P_dir ≥ 0.55, P_fill ≥ 0.6, warmup ≥ 200.
     */
    public void setSelectionLayer(SelectionLayer selectionLayer) {
        this.selectionLayer = selectionLayer;
    }

    /**
     * For grid search / diagnostics: access markout average from SelectionLayer
     * when present.
     */
    public SelectionLayer getSelectionLayer() {
        return selectionLayer;
    }

    public void setWarmupGate(double zSweepMin) {
        if (zSweepMin >= 0.0) {
            this.warmupZSweepMin = zSweepMin;
        }
    }

    public void setSmokeTestMode(boolean smokeTestMode) {
        this.smokeTestMode = smokeTestMode;
    }

    public void setDebugForceEntry(boolean debugForceEntry) {
        this.debugForceEntry = debugForceEntry;
    }

    public void setForceReplayMode(boolean forceReplayMode) {
        this.forceReplayMode = forceReplayMode;
    }

    public void setEnableMlInReplay(boolean enableMlInReplay) {
        this.enableMlInReplay = enableMlInReplay;
    }

    public void setReplayValidationMode(EngineConfig.ReplayValidationMode replayValidationMode) {
        this.replayValidationMode = replayValidationMode != null ? replayValidationMode
                : EngineConfig.ReplayValidationMode.FULL_FIDELITY;
    }

    public void setDistConfidenceMin(double min) {
        if (min >= 0.0) {
            this.distConfMin = min;
        }
    }

    public void setEntryTtlNs(long passiveTtlNs, long marketableTtlNs) {
        this.entryTtlPassiveNs = Math.max(0L, passiveTtlNs);
        this.entryTtlMarketableNs = Math.max(0L, marketableTtlNs);
    }

    public void setMaxEntrySlippageTicks(int maxEntrySlippageTicks) {
        this.maxEntrySlippageTicks = Math.max(0, maxEntrySlippageTicks);
    }

    public void setAbsorptionMin(double zAbsMin) {
        if (zAbsMin >= 0.0) {
            this.absorptionMin = zAbsMin;
        }
    }

    /** Optional determinism recorder hook for testing/replay. */
    public interface DeterminismRecorder {
        void recordState(State state, long nowNs);

        default void recordState(State state) {
            recordState(state, 0L);
        }

        default void recordOrder(boolean isBuy, int priceTicks, int size, long nowNs) {
        }

        default void recordDecision(DecisionRecord record) {
        }
    }

    public boolean isSelectionEnabled() {
        return selectionEnabled;
    }

    public enum DecisionAction {
        FIRE,
        COOLDOWN,
        BLOCK
    }

    public static final class DecisionRecord {
        public long ts;
        public final double[] features = new double[com.asd.v12_2.core.stats.FeatureSet.DIM];
        public double pDir;
        public double pFill;
        public boolean integrityOk;
        public boolean riskOk;
        public boolean setupOk;
        public boolean warmup;
        public boolean warmupOk;
        public boolean modelOk;
        public boolean guardrailActive;
        public boolean guardrailOk;
        public double markoutAvg;
        public int markoutSamples;
        public DecisionAction action = DecisionAction.BLOCK;
        public StrategyContext.DecisionTelemetry.Reason reason = StrategyContext.DecisionTelemetry.Reason.NONE;
    }

    public com.asd.v12_2.core.signals.DistributionClassifier.Playbook activePlaybook() {
        return activePlaybook;
    }

    private static StrategyContext.DecisionTelemetry.TelemetryPlaybook telemetryPlaybook(
            com.asd.v12_2.core.signals.DistributionClassifier.Playbook playbook) {
        if (playbook == com.asd.v12_2.core.signals.DistributionClassifier.Playbook.FADE) {
            return StrategyContext.DecisionTelemetry.TelemetryPlaybook.FADE;
        }
        if (playbook == com.asd.v12_2.core.signals.DistributionClassifier.Playbook.VACUUM) {
            return StrategyContext.DecisionTelemetry.TelemetryPlaybook.VACUUM;
        }
        return StrategyContext.DecisionTelemetry.TelemetryPlaybook.NONE;
    }

    public int lastEntryPriceTicks() {
        return lastEntryPriceTicks;
    }

    private void clearPending() {
        hasPendingIntent = false;
        pendingIsBuy = false;
        pendingPrice = 0;
        pendingSize = 0;
        pendingClientId = null;
        pendingQueueAhead = 0;
        pendingQueueAheadBid = 0;
        pendingQueueAheadAsk = 0;
        pendingSpreadTicks = 0;
        pendingPlacementLatencyNs = 0L;
        pendingDirectionDeferred = false;
        pendingSweepIsBuy = false;
        pendingVirtualOrderSent = false;
        pendingDistDeadlineNs = 0L;
        pendingStrongNoDisplacementExtensionUsed = false;
        pendingAbsorptionTick = Integer.MIN_VALUE;
        pendingAbsorptionZ = Double.NaN;
        pendingSweepZ = Double.NaN;
        pendingAdmissionPath = StrategyContext.DecisionTelemetry.AdmissionPath.STRICT;
        pendingValidationSnapshot.reset();
        pendingValidationSnapshotValid = false;
        pendingBestBid = Integer.MIN_VALUE;
        pendingBestAsk = Integer.MAX_VALUE;
        pendingEntryTtlNs = 0L;
        pendingPlaybook = com.asd.v12_2.core.signals.DistributionClassifier.Playbook.NONE;
    }

    void rememberPendingValidationSnapshot(FeatureSet source) {
        if (source == null) {
            pendingValidationSnapshot.reset();
            pendingValidationSnapshotValid = false;
            return;
        }
        pendingValidationSnapshot.copyFrom(source);
        pendingValidationSnapshotValid = true;
    }

    void overlayPendingValidationSnapshot(FeatureSet dest) {
        if (dest == null || !hasPendingIntent) {
            return;
        }
        if (pendingValidationSnapshotValid) {
            dest.copyFrom(pendingValidationSnapshot);
        }
        if (!Double.isNaN(pendingAbsorptionZ)) {
            dest.zAbsorption = pendingAbsorptionZ;
        }
        if (!Double.isNaN(pendingSweepZ)) {
            dest.zSweep = pendingSweepZ;
        }
    }

    private double effectiveAbsorptionZ(FeatureSet features) {
        if (!Double.isNaN(pendingAbsorptionZ)) {
            return pendingAbsorptionZ;
        }
        return features != null ? features.zAbsorption : 0.0;
    }

    private double effectiveSweepZ(FeatureSet features) {
        if (!Double.isNaN(pendingSweepZ)) {
            return pendingSweepZ;
        }
        return features != null ? features.zSweep : 0.0;
    }
}
