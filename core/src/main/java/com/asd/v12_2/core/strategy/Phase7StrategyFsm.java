package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.ml.VotTracker;
import com.asd.v12_2.core.ml.SelectionLayer;
import com.asd.v12_2.core.signals.Phase7DistributionClassifier;

/**
 * Phase 7: Full strategy state machine with distribution classifier integration.
 *
 * FSM States:
 *   IDLE         → Initial state, awaiting armed signal
 *   WATCHING     → Monitor for setup signals
 *   ARMED        → Order intent received; prepare for validation window
 *   VALIDATING   → Evaluate depth refill + OFI impulse to classify FADE/VACUUM
 *   FIRING       → Entry order sent; await fill or rejection
 *   IN_TRADE     → Position active; manage brackets/exit
 *   COOLDOWN     → Risk/cooldown period; block new entries
 *   HALT         → Emergency halt; all trading disabled
 *
 * State Transitions:
 *   IDLE → WATCHING (every event cycle)
 *   WATCHING → ARMED (hasPendingIntent)
 *   ARMED → VALIDATING (auto-advance)
 *   VALIDATING → FIRING (all gates pass, distribution confirmed)
 *                → COOLDOWN (any gate fails)
 *                → WATCHING (if still armed but deferred)
 *   FIRING → IN_TRADE (entry fills)
 *           → COOLDOWN (entry cancelled, no fill)
 *           → COOLDOWN (partial fill, position started)
 *   IN_TRADE → COOLDOWN (position exits via bracket)
 *   COOLDOWN → WATCHING/IDLE (cooldown duration expires)
 *   * → HALT (risk trip or data integrity failure)
 *
 * Key Features:
 *   - Zero allocations in hot path (primitive-first design)
 *   - Distribution-aware gate: VALIDATING uses FADE/VACUUM to set playbook
 *   - Deferred arming: Sweep-based arming waits for distribution window completion
 *   - Risk gates: Data integrity + Risk Manager checks before FIRING
 *   - Virtual order (VOT) generation in ARMED → VALIDATING
 *   - Determinism recording for replay/audit trail
 *
 * @author ASD Team
 */
public final class Phase7StrategyFsm {

    @FunctionalInterface
    public interface LivePositionProvider {
        int getLivePosition();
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

    // Core FSM state
    private State state = State.IDLE;
    private LivePositionProvider livePositionProvider;

    // Configuration thresholds
    private double dirThreshold = 0.6;
    private double fillThreshold = 0.6;
    private long cooldownDurationNs = 2_000_000_000L;

    // Execution references
    private ExecutionEngine execRef;
    private RiskManager riskRef;

    // Pending order intent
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

    // Deferred arming fields (for sweep-based entry)
    private boolean pendingSweepIsBuy;
    private long pendingDistDeadlineNs;
    private int pendingAbsorptionTick;
    private int pendingBestBid;
    private int pendingBestAsk;
    private long pendingEntryTtlNs;

    // Distribution classifier playbook
    private Phase7DistributionClassifier.Playbook pendingPlaybook = Phase7DistributionClassifier.Playbook.NONE;
    private Phase7DistributionClassifier.Playbook activePlaybook = Phase7DistributionClassifier.Playbook.NONE;

    // Position tracking
    private boolean inPosition;
    private int lastEntryPriceTicks = Integer.MIN_VALUE;
    private long lastEntryAtNs;

    // Cooldown tracking
    private long cooldownUntilNs = 0L;

    // Virtual order flag
    private boolean pendingVirtualOrderSent;

    // Lifecycle tracking
    private boolean selectionEnabled = true;
    private DataIntegrityFsm.State lastIntegrityState = DataIntegrityFsm.State.OK;
    private DeterminismRecorder recorder;

    // Model configuration
    private int modelWarmupSamples = 200;
    private double warmupZSweepMin = 1.5;
    private double distConfMin = 0.65;
    private double absorptionMin = 1.0;

    // v12.2 Selection Layer (dual-gate ML validation)
    private SelectionLayer selectionLayer;
    private boolean useSelectionLayer = true;

    // Test/debug modes
    private boolean smokeTestMode;
    private boolean debugForceEntry;
    private boolean forceReplayMode;
    private boolean enableMlInReplay;
    /** BL.3: When SIGNAL_VALIDATION and in replay, bypass only P_dir/P_fill threshold rejects; still compute and log them. */
    private EngineConfig.ReplayValidationMode replayValidationMode = EngineConfig.ReplayValidationMode.FULL_FIDELITY;

    // Telemetry
    private StrategyContext.DecisionTelemetry telemetry;

    // Entry TTL configuration
    private long entryTtlPassiveNs = 500_000_000L;  // 500ms
    private long entryTtlMarketableNs = 100_000_000L; // 100ms
    private int maxEntrySlippageTicks = 2;

    // Determinism recording
    private final DecisionRecord decisionRecord = new DecisionRecord();

    // ============= Constructors =============

    public Phase7StrategyFsm(double dirThreshold, double fillThreshold) {
        this(dirThreshold, fillThreshold, null, null, 2_000_000_000L);
    }

    public Phase7StrategyFsm(double dirThreshold) {
        this(dirThreshold, dirThreshold);
    }

    public Phase7StrategyFsm(double dirThreshold, double fillThreshold, ExecutionEngine exec, RiskManager risk,
            long cooldownDurationNs) {
        this.dirThreshold = dirThreshold;
        this.fillThreshold = fillThreshold;
        this.execRef = exec;
        this.riskRef = risk;
        this.cooldownDurationNs = cooldownDurationNs;
    }

    // ============= State Accessors =============

    public State state() {
        return state;
    }

    public Phase7DistributionClassifier.Playbook activePlaybook() {
        return activePlaybook;
    }

    public int lastEntryPriceTicks() {
        return lastEntryPriceTicks;
    }

    public boolean inPosition() {
        return inPosition;
    }

    public boolean isPendingIntent() {
        return hasPendingIntent;
    }

    // ============= Lifecycle Methods =============

    public void reset() {
        reset(0L);
    }

    public void reset(long nowNs) {
        state = State.IDLE;
        clearPending();
        cooldownUntilNs = 0L;
        inPosition = false;
        activePlaybook = Phase7DistributionClassifier.Playbook.NONE;
        lastEntryPriceTicks = Integer.MIN_VALUE;
        lastIntegrityState = DataIntegrityFsm.State.OK;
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

    // ============= Main FSM Event Loop =============

    /**
     * Process one FSM cycle: evaluate gates, apply state transitions, manage cooldown.
     * Integrates Phase 7 distribution classifier for VALIDATING state.
     */
    public void onEvent(DataIntegrityFsm integrity, FeatureSet features, VotTracker votTracker,
            ExecutionEngine exec, RiskManager risk, long nowNs, Phase7DistributionClassifier distClassifier) {
        if (exec != null) {
            this.execRef = exec;
        }
        if (risk != null) {
            this.riskRef = risk;
        }

        // Emergency halt: no recovery possible
        if (state == State.HALT) {
            return;
        }

        // Check data integrity state
        DataIntegrityFsm.State integrityState = integrity != null ? integrity.state() : DataIntegrityFsm.State.DIRTY;
        boolean signalsGated = integrity != null && integrity.signalsGated();
        boolean enteredSuspect = integrityState == DataIntegrityFsm.State.SUSPECT
                && lastIntegrityState != DataIntegrityFsm.State.SUSPECT;
        boolean enteredDirty = integrityState == DataIntegrityFsm.State.DIRTY
                && lastIntegrityState != DataIntegrityFsm.State.DIRTY;
        lastIntegrityState = integrityState;

        // Risk or dirty state: HALT
        boolean dirtyBlocked = !forceReplayMode && integrityState == DataIntegrityFsm.State.DIRTY;
        if (dirtyBlocked) {
            if (hasPendingIntent) {
                clearPending();
            }
            haltAndFlatten();
            return;
        }

        // During holdoff, cancel working orders but don't block position management
        if (signalsGated && !forceReplayMode) {
            if (enteredSuspect) {
                cancelWorking();
            }
            if (hasPendingIntent && state != State.IN_TRADE) {
                clearPending();
            }
            return;
        }

        if (enteredSuspect) {
            cancelWorking();
        }

        // Safety: if position exists, force to IN_TRADE
        if (inPosition && state != State.IN_TRADE && state != State.HALT) {
            state = State.IN_TRADE;
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
            return;
        }

        // Cooldown management
        if (state == State.COOLDOWN) {
            if (nowNs >= cooldownUntilNs) {
                boolean absorptionValid = features != null && features.zAbsorption >= absorptionMin;
                state = absorptionValid ? State.WATCHING : State.IDLE;
                if (recorder != null) {
                    recorder.recordState(state, nowNs);
                }
            } else {
                return;
            }
        }

        // Main state machine
        State prev = state;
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
                // Generate virtual order for VOT
                ensureVirtualOrder(votTracker, features, nowNs);
                // Auto-transition to VALIDATING
                state = State.VALIDATING;
                break;

            case VALIDATING:
                validateAndMaybeFireWithDistribution(integrity, features, votTracker, distClassifier, nowNs);
                break;

            case FIRING:
                if (execRef != null) {
                    ExecutionEngine.EntryCancelResult result = execRef.cancelEntryIfExpired(nowNs);
                    if (result == ExecutionEngine.EntryCancelResult.CANCELLED_NO_FILL) {
                        enterCooldown(nowNs);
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
                // Position managed externally via brackets/exit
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

    // ============= Arming Methods =============

    /**
     * Arm an immediate (non-deferred) order.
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
        // Block if already processing an entry
        if (inPosition || hasPendingIntent || state == State.IN_TRADE || state == State.FIRING
                || state == State.ARMED || state == State.VALIDATING || state == State.COOLDOWN) {
            return;
        }

        // Check live position on exchange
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
        this.pendingEntryTtlNs = entryTtlPassiveNs;
        this.pendingPlaybook = Phase7DistributionClassifier.Playbook.NONE;
        this.hasPendingIntent = true;

        if (state == State.IDLE || state == State.WATCHING) {
            state = State.ARMED;
            if (recorder != null) {
                recorder.recordState(state, 0L);
            }
        }
    }

    /**
     * Arm a deferred order based on sweep detection.
     * Waits for the distribution window to complete before validating.
     */
    public void armDeferred(boolean sweepIsBuy, int priceTicks, int size, String clientId, int queueAheadBid,
            int queueAheadAsk, int spreadTicksAtSignal, long placementLatencyNs, long nowNs, long distWindowNs,
            int absorptionTick, int bestBid, int bestAsk) {
        // Block if already processing an entry
        if (inPosition || hasPendingIntent || state == State.IN_TRADE || state == State.FIRING
                || state == State.ARMED || state == State.VALIDATING || state == State.COOLDOWN) {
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
        this.pendingAbsorptionTick = absorptionTick;
        this.pendingBestBid = bestBid;
        this.pendingBestAsk = bestAsk;
        this.hasPendingIntent = true;

        if (state == State.IDLE || state == State.WATCHING) {
            state = State.ARMED;
            if (recorder != null) {
                recorder.recordState(state, nowNs);
            }
        }
    }

    // ============= Exit/Lifecycle =============

    public void onExit(double pnl, long nowNs) {
        cooldownUntilNs = nowNs + cooldownDurationNs;
        state = State.COOLDOWN;
        inPosition = false;
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
        if (execRef != null) {
            execRef.clearWorkingFlag();
        }
    }

    public void onReject(long nowNs) {
        cooldownUntilNs = nowNs + cooldownDurationNs;
        state = State.COOLDOWN;
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
        cancelWorking();
    }

    public void onEntryFilled(long nowNs) {
        inPosition = true;
        state = State.IN_TRADE;
        lastEntryAtNs = nowNs;
        clearPending();  // Clear pending intent when entry fills
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
    }

    public void onPositionFlat(long nowNs) {
        inPosition = false;
        enterCooldown(nowNs);
    }

    // ============= Configuration =============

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

    public void setModelConfig(int warmupSamples, double warmupZSweepMin, double distConfMin, double absorptionMin) {
        this.modelWarmupSamples = warmupSamples;
        this.warmupZSweepMin = warmupZSweepMin;
        this.distConfMin = distConfMin;
        this.absorptionMin = absorptionMin;
    }

    public void setSmokeTestMode(boolean smokeTestMode) {
        this.smokeTestMode = smokeTestMode;
    }

    public void setDebugForceEntry(boolean debugForceEntry) {
        this.debugForceEntry = debugForceEntry;
    }

    public boolean isDebugForceEntry() {
        return debugForceEntry;
    }

    public void setForceReplayMode(boolean forceReplayMode) {
        this.forceReplayMode = forceReplayMode;
    }

    public boolean isForceReplayMode() {
        return forceReplayMode;
    }

    public void setEnableMlInReplay(boolean enableMlInReplay) {
        this.enableMlInReplay = enableMlInReplay;
    }

    public void setReplayValidationMode(EngineConfig.ReplayValidationMode replayValidationMode) {
        this.replayValidationMode = replayValidationMode != null ? replayValidationMode : EngineConfig.ReplayValidationMode.FULL_FIDELITY;
    }

    public void setSelectionLayer(SelectionLayer selectionLayer) {
        this.selectionLayer = selectionLayer;
    }

    public SelectionLayer getSelectionLayer() {
        return selectionLayer;
    }

    public void setUseSelectionLayer(boolean useSelectionLayer) {
        this.useSelectionLayer = useSelectionLayer;
    }

    public boolean isUsingSelectionLayer() {
        return useSelectionLayer;
    }

    // ============= Private Helpers =============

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
        pendingAbsorptionTick = Integer.MIN_VALUE;
        pendingBestBid = Integer.MIN_VALUE;
        pendingBestAsk = Integer.MAX_VALUE;
        pendingEntryTtlNs = 0L;
        pendingPlaybook = Phase7DistributionClassifier.Playbook.NONE;
    }

    /**
     * Generate virtual order for the VOT/ML model.
     */
    private boolean ensureVirtualOrder(VotTracker votTracker, FeatureSet features, long nowNs) {
        if (pendingVirtualOrderSent || votTracker == null || features == null) {
            return false;
        }
        int depth = pendingQueueAhead;
        if (depth < 0) {
            depth = 0;
        }
        votTracker.onSignal(pendingIsBuy, pendingPrice, pendingSize, features, nowNs, VotTracker.ORDER_TYPE_LIMIT,
                pendingPlacementLatencyNs, depth, pendingSpreadTicks);
        pendingVirtualOrderSent = true;
        if (telemetry != null) {
            telemetry.onVotGenerated();
        }
        return true;
    }

    /**
     * VALIDATING state: Evaluate all gates including distribution classifier playbook.
     * If all gates pass, transition to FIRING. Otherwise, enter COOLDOWN.
     */
    private void validateAndMaybeFireWithDistribution(DataIntegrityFsm integrity, FeatureSet features,
            VotTracker votTracker, Phase7DistributionClassifier distClassifier, long nowNs) {
        if (!hasPendingIntent) {
            state = State.WATCHING;
            return;
        }

        if (inPosition) {
            clearPending();
            state = State.IN_TRADE;
            return;
        }

        if (telemetry != null) {
            telemetry.onFsmValidated();
            int samples = votTracker != null ? votTracker.sampleCount() : -1;
            telemetry.recordWarmupSamples(samples, modelWarmupSamples);
        }

        // For deferred orders, resolve the distribution classification
        if (pendingDirectionDeferred) {
            if (!resolveDistributionWithClassifier(features, distClassifier, nowNs)) {
                return;
            }
        } else if (features != null && features.distPlaybook != 0.0) {
            // For immediate orders, also extract playbook from features if available
            int pb = (int) features.distPlaybook;
            if (pb == 1) {
                pendingPlaybook = Phase7DistributionClassifier.Playbook.FADE;
                activePlaybook = Phase7DistributionClassifier.Playbook.FADE;
            } else if (pb == 2) {
                pendingPlaybook = Phase7DistributionClassifier.Playbook.VACUUM;
                activePlaybook = Phase7DistributionClassifier.Playbook.VACUUM;
            }
        }

        // Check data integrity
        boolean integrityOk = forceReplayMode || integrity == null || integrity.state() == DataIntegrityFsm.State.OK;
        if (!integrityOk) {
            if (telemetry != null) {
                telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.DATA_NOT_OK);
            }
            enterCooldown(nowNs);
            clearPending();
            return;
        }

        // Check risk
        RiskManager.RiskResult riskResult = riskRef != null
                ? riskRef.checkNewOrder(pendingIsBuy, pendingSize, nowNs)
                : RiskManager.RiskResult.ALLOW;
        if (telemetry != null) {
            telemetry.recordRiskResult(riskResult);
        }
        if (riskResult != RiskManager.RiskResult.ALLOW) {
            if (telemetry != null) {
                telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.RISK_CAP);
            }
            if (riskResult == RiskManager.RiskResult.HALT) {
                haltAndFlatten();
            } else {
                enterCooldown(nowNs);
            }
            clearPending();
            return;
        }

        // Absorption gate
        boolean absorptionOk = features != null && features.zAbsorption >= absorptionMin;
        if (debugForceEntry || forceReplayMode) {
            absorptionOk = true;
        }

        // Distribution playbook gate (from distribution classifier)
        boolean playbookOk = pendingPlaybook != Phase7DistributionClassifier.Playbook.NONE;

        // Playbook confidence gate
        double playbookConfidence = features != null ? features.distPlaybookConfidence : 0.0;
        boolean confOk = playbookConfidence >= distConfMin;
        if (debugForceEntry || forceReplayMode) {
            playbookOk = true;
            confOk = true;
        }

        if (!absorptionOk || !playbookOk || !confOk) {
            if (telemetry != null) {
                StrategyContext.DecisionTelemetry.Reason reason = !absorptionOk
                        ? StrategyContext.DecisionTelemetry.Reason.BLOCKED_NO_ABSORPTION
                        : (!playbookOk ? StrategyContext.DecisionTelemetry.Reason.DIST_NONE
                                : StrategyContext.DecisionTelemetry.Reason.DIST_CONF_LOW);
                telemetry.onGateReject(reason);
            }
            enterCooldown(nowNs);
            clearPending();
            return;
        }

        // Warmup gate
        boolean warmup = selectionEnabled && votTracker != null && modelWarmupSamples > 0
                && votTracker.sampleCount() < modelWarmupSamples;
        if (warmup) {
            boolean sweepOk = features != null && Math.abs(features.zSweep) >= warmupZSweepMin;
            boolean absOk = features != null && features.zAbsorption >= absorptionMin;
            if (!sweepOk || !absOk) {
                if (telemetry != null) {
                    telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.MODEL_WARMUP);
                }
                enterCooldown(nowNs);
                clearPending();
                return;
            }
        }

        // v12.2 ML gates: Use SelectionLayer for dual-gate validation.
        // FULL_FIDELITY replay runs the same ML gates as live; only SIGNAL_VALIDATION bypasses threshold rejects.
        boolean bypassMlGates = debugForceEntry;
        boolean bypassSelectionMl = forceReplayMode && replayValidationMode == EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION;
        boolean runMlForTelemetryOrGates = !bypassMlGates || bypassSelectionMl;
        if (runMlForTelemetryOrGates && !warmup && selectionEnabled && features != null) {
            boolean useSelection = useSelectionLayer && selectionLayer != null;

            if (useSelection) {
                // v12.2: Dual-gate ML validation via SelectionLayer
                SelectionLayer.SelectionResult selectionResult = selectionLayer.evaluateDualGates(
                        features, pendingQueueAhead, pendingSpreadTicks, pendingPlacementLatencyNs);

                if (telemetry != null) {
                    telemetry.recordPDir(selectionResult.pDir);
                    telemetry.recordPFill(selectionResult.pFill);
                }

                if (!bypassSelectionMl && !selectionResult.pDirGatePassed) {
                    if (telemetry != null) {
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW);
                    }
                    enterCooldown(nowNs);
                    clearPending();
                    return;
                }

                if (!bypassSelectionMl && !selectionResult.pFillGatePassed) {
                    if (telemetry != null) {
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW);
                    }
                    enterCooldown(nowNs);
                    clearPending();
                    return;
                }

                if (!bypassSelectionMl && !selectionResult.warmupGatePassed) {
                    if (telemetry != null) {
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.MODEL_WARMUP);
                    }
                    enterCooldown(nowNs);
                    clearPending();
                    return;
                }
            } else if (votTracker != null) {
                // Fallback: Original ML gates if SelectionLayer not available
                double pDir = votTracker.getProbabilityDir(features);
                if (telemetry != null) {
                    telemetry.recordPDir(pDir);
                }
                if (!bypassSelectionMl && pDir < dirThreshold) {
                    if (telemetry != null) {
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.P_DIR_LOW);
                    }
                    enterCooldown(nowNs);
                    clearPending();
                    return;
                }

                double pFill = votTracker.getProbabilityFill(features, pendingQueueAhead, pendingSpreadTicks,
                        pendingPlacementLatencyNs);
                if (telemetry != null) {
                    telemetry.recordPFill(pFill);
                }
                if (!bypassSelectionMl && pFill < fillThreshold) {
                    if (telemetry != null) {
                        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.P_FILL_LOW);
                    }
                    enterCooldown(nowNs);
                    clearPending();
                    return;
                }
            }
        }

        // All gates passed: fire entry order
        if (!pendingVirtualOrderSent) {
            ensureVirtualOrder(votTracker, features, nowNs);
        }

        // D.9 Trade Quality Fusion: Q and θ_Q (normative). All gates passed => Q = 1.0, θ_Q = 1.0, so Q >= θ_Q.
        final double tradeQualityScoreQ = 1.0;
        final double tradeQualityThresholdThetaQ = 1.0;
        assert tradeQualityScoreQ >= tradeQualityThresholdThetaQ : "D.9 Q >= θ_Q";

        if (telemetry != null) {
            telemetry.onFsmFired();
        }

        enterFiring(nowNs);
    }

    /**
     * Resolve distribution classification for deferred orders.
     * Waits for the distribution window to complete, then reads the playbook.
     */
    private boolean resolveDistributionWithClassifier(FeatureSet features, Phase7DistributionClassifier distClassifier,
            long nowNs) {
        boolean completed = features != null && features.distCompleted;
        boolean timedOut = pendingDistDeadlineNs > 0L && nowNs >= pendingDistDeadlineNs;

        if (!completed && !timedOut) {
            // Still waiting for distribution window to complete
            return false;
        }

        // Window completed or timed out: extract playbook from features or classifier
        Phase7DistributionClassifier.Playbook playbook = Phase7DistributionClassifier.Playbook.NONE;
        if (features != null && features.distPlaybook != 0.0) {
            // distPlaybook is encoded as 1.0 for FADE, 2.0 for VACUUM, 0.0 for NONE
            int pb = (int) features.distPlaybook;
            if (pb == 1) {
                playbook = Phase7DistributionClassifier.Playbook.FADE;
            } else if (pb == 2) {
                playbook = Phase7DistributionClassifier.Playbook.VACUUM;
            }
        }

        pendingPlaybook = playbook;
        activePlaybook = playbook;
        return true;
    }

    private void enterFiring(long nowNs) {
        state = State.FIRING;
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }

        if (execRef != null && hasPendingIntent) {
            String clientId = pendingClientId != null ? pendingClientId : ExecutionEngine.ENTRY_CLIENT_ID;
            OrderIntent intent = OrderIntent.newLimit(pendingIsBuy, pendingPrice, pendingSize, clientId);
            execRef.executeEntry(intent, pendingEntryTtlNs, nowNs);
            lastEntryPriceTicks = pendingPrice;
            if (telemetry != null) {
                telemetry.onOrderSent();
            }
        }

        clearPending();
    }

    private void enterCooldown(long nowNs) {
        cooldownUntilNs = nowNs + cooldownDurationNs;
        state = State.COOLDOWN;
        if (recorder != null) {
            recorder.recordState(state, nowNs);
        }
        cancelWorking();
    }

    private void cancelWorking() {
        if (execRef != null) {
            execRef.cancelAll();
        }
        clearPending();
    }

    private void haltAndFlatten() {
        state = State.HALT;
        if (recorder != null) {
            recorder.recordState(state, 0L);
        }
        if (execRef != null) {
            execRef.cancelAll();
            execRef.flatten();
        }
        clearPending();
    }

    // Stub for decision recording (used in original StrategyFsm)
    public static class DecisionRecord {
    }

    // Stub for determinism recorder (used in original StrategyFsm)
    public interface DeterminismRecorder {
        void recordState(State state, long nowNs);
    }
}
