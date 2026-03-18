package com.asd.v12_2.core.integrity;

import com.asd.v12_2.core.EngineConfig;

import java.util.function.LongSupplier;

/**
 * Data integrity finite state machine, <b>strictly separated from the trading strategy FSM</b>.
 * This FSM governs data quality and backpressure only; the strategy FSM (StrategyFsm / Phase7StrategyFsm)
 * reads integrity state but does not drive it.
 * <p>
 * <b>States:</b> OK → SUSPECT → DIRTY → RESYNC → OK
 * <ul>
 *   <li><b>OK</b>: Normal operation; new entries allowed (after holdoff if just recovered).</li>
 *   <li><b>SUSPECT</b>: Soft anomaly; new entries <b>blocked</b>, <b>book maintenance continues</b> (MBO apply still runs).</li>
 *   <li><b>DIRTY</b>: Hard anomaly; new entries blocked; emergency backpressure (cancel/flatten → RESYNC).</li>
 *   <li><b>RESYNC</b>: Recovering consistent state; new entries blocked until snapshot/resync complete.</li>
 * </ul>
 * <b>Anomaly mapping:</b>
 * <ul>
 *   <li><b>Soft</b> (e.g. orphan cancels): transition to SUSPECT; budget consumed; DIRTY only when budget exhausted.</li>
 *   <li><b>Hard</b> (persistent crossed book, ring overflow): immediate transition to DIRTY.</li>
 * </ul>
 * <b>Backpressure rule:</b> If the buffer is full (ring overflow), transition to DIRTY, cancel/flatten all orders,
 * then enter RESYNC. Recovery only after clean intervals or snapshot complete.
 */
public final class DataIntegrityFsm {

    private static final int CLEAN_INTERVALS_TO_RECOVER = 3;
    private static final long CLEAN_NS_TO_RECOVER = 2_000_000_000L; // 2s of clean heartbeats
    private static final int RESYNC_CLEAN_INTERVALS_TO_RECOVER = 10; // More conservative for RESYNC
    
    /**
     * Hold-off duration in nanoseconds after transitioning to OK before signals are allowed.
     * This prevents premature trading on potentially stale data.
     */
    private static final long HOLDOFF_NS = 200_000_000L; // 200ms

    public enum State {
        OK,
        SUSPECT,
        DIRTY,
        RESYNC
    }

    private volatile State state = State.OK;
    private final Invariants invariants = new Invariants();
    private final ErrorBudget errorBudget = new ErrorBudget(2);
    private final ErrorBudget orphanBudget;
    private final ErrorBudget liqMismatchBudget;
    private final ResyncController resyncController = new ResyncController();
    private volatile Reason lastReason = Reason.NONE;
    private int orphanCount;
    private int orphanUpsertCount;
    private int timestampJitterCount;
    private int seqGapCount;
    private int overflowCount;
    private int negativeSizeCount;
    private int liquidityMismatchCount;
    private int crossedTotalCount;
    private volatile int cleanIntervals = 0;
    private volatile long suspectEnteredNs = -1L;
    
    /** Timestamp when we entered OK state after recovery (for holdoff timer) */
    private volatile long okEnteredNs = -1L;
    /** True if we're in OK state but still within the holdoff period */
    private volatile boolean inHoldoff = false;
    /** Replay-only: while true, ORPHAN_UPDATE and LIQUIDITY_MISMATCH do not escalate to DIRTY (v12.2-BL). */
    private volatile boolean replayRebuildInProgress = false;
    /** Number of liquidity mismatches required before OK transitions to SUSPECT. */
    private int liqMismatchSuspectThreshold = 1;
    /**
     * Replay-only: require liquidity mismatches to persist across consecutive interval ticks
     * before OK transitions to SUSPECT. This keeps dense replay mismatch bursts from flapping
     * integrity on single short-lived windows while leaving live behavior strict.
     */
    private boolean replayLiquidityMismatchRequiresConsecutiveIntervals = false;
    /** Replay-only: require orphan updates to persist across consecutive intervals before OK -> SUSPECT. */
    private boolean replayOrphanRequiresConsecutiveIntervals = false;
    /** Replay-only: tiny residual soft chatter requires extra confirming intervals. */
    private static final int REPLAY_SOFT_EXTRA_CONFIRMING_INTERVALS = 3;
    /** Replay-only: medium residual soft chatter gets two extra confirming intervals. */
    private static final int REPLAY_SOFT_MEDIUM_EXTRA_CONFIRMING_INTERVALS = 2;
    /** Replay-only: bursty soft chatter across adjacent intervals gets two extra confirming intervals. */
    private static final int REPLAY_SOFT_BURST_EXTRA_CONFIRMING_INTERVALS = 2;
    /** Replay-only: fast recover replay-soft SUSPECT after one quiet interval. */
    private static final int REPLAY_SOFT_FAST_RECOVER_CLEAN_INTERVALS = 1;
    /** Replay-only: fast recover replay-soft SUSPECT after a short quiet dwell. */
    private static final long REPLAY_SOFT_FAST_RECOVER_NS = 500_000_000L; // 500ms
    /** Replay-only: bounded post-rebuild quiet window before soft anomalies can fail recovery. */
    private static final int DEFAULT_REPLAY_RECOVERY_QUIET_INTERVALS =
            EngineConfig.DEFAULT_REPLAY_RECOVERY_QUIET_INTERVALS;
    /** Replay-only: consecutive quiet OK intervals required to declare a rebuild converged. */
    private static final int DEFAULT_REPLAY_RECOVERY_STABLE_OK_INTERVALS =
            EngineConfig.DEFAULT_REPLAY_RECOVERY_STABLE_OK_INTERVALS;
    /** Replay-only: repeated same-family anomaly intervals required before recovery fails. */
    private static final int DEFAULT_REPLAY_RECOVERY_FAILURE_CONFIRM_INTERVALS =
            EngineConfig.DEFAULT_REPLAY_RECOVERY_FAILURE_CONFIRM_INTERVALS;
    /** Replay-only: maximum OK intervals allowed after rebuild without achieving stable OK. */
    private static final int DEFAULT_REPLAY_RECOVERY_MAX_UNSTABLE_INTERVALS =
            EngineConfig.DEFAULT_REPLAY_RECOVERY_MAX_UNSTABLE_INTERVALS;
    /** Replay-only: quiet OK intervals required before recent recovery loses extra redowngrade hysteresis. */
    private static final int DEFAULT_REPLAY_POST_RECOVERY_COOLDOWN_INTERVALS =
            EngineConfig.DEFAULT_REPLAY_POST_RECOVERY_COOLDOWN_INTERVALS;
    /** Replay-only: bounded cooldown after soft SUSPECT recovery before the same soft family can own the FSM again. */
    private static final int DEFAULT_REPLAY_SOFT_POST_RECOVERY_COOLDOWN_INTERVALS =
            EngineConfig.DEFAULT_REPLAY_SOFT_POST_RECOVERY_COOLDOWN_INTERVALS;
    /** Replay-only: recent replay recovery adds extra confirmation before soft chatter can redowngrade again. */
    private static final int REPLAY_POST_RECOVERY_SOFT_EXTRA_CONFIRM_INTERVALS = 2;
    /** Replay-only: recent replay recovery adds one extra confirm before crossed-book redowngrades again. */
    private static final int REPLAY_POST_RECOVERY_HARD_FAULT_EXTRA_CONFIRM_INTERVALS = 1;
    /** Replay-only: same-family chatter after recent recovery needs stronger persistence before redowngrade. */
    private static final int REPLAY_RECOVERY_SAME_FAMILY_EXTRA_CONFIRM_INTERVALS = 3;
    /** Replay-only: mixed or materially escalated bursts may still redowngrade sooner than residual same-family chatter. */
    private static final int REPLAY_RECOVERY_ESCALATED_BURST_EXTRA_CONFIRM_INTERVALS = 1;
    /** Replay-only: crossed-book chatter must persist across bounded intervals before OK downgrades. */
    private static final int REPLAY_HARD_FAULT_CONFIRM_INTERVALS = 2;
    /** Replay-only: a dense single-interval crossed-book burst may still downgrade immediately. */
    private static final int REPLAY_HARD_FAULT_INTERVAL_BURST_COUNT = 3;
    /** Replay-only: after an orphan-driven SUSPECT recovery, nearby orphan chatter gets stronger hysteresis. */
    private static final int REPLAY_SOFT_ORPHAN_RECENT_SUSPECT_MEMORY_INTERVALS = 8;
    /** Replay-only: each remembered orphan-driven SUSPECT adds extra confirming intervals for nearby chatter. */
    private static final int REPLAY_SOFT_ORPHAN_RECENT_SUSPECT_EXTRA_CONFIRMING_INTERVALS = 2;
    /** Replay-only: after a mismatch-driven SUSPECT recovery, nearby mismatch chatter gets stronger hysteresis. */
    private static final int REPLAY_SOFT_MISMATCH_RECENT_SUSPECT_MEMORY_INTERVALS = 8;
    /** Replay-only: each remembered mismatch-driven SUSPECT adds extra confirming intervals for nearby chatter. */
    private static final int REPLAY_SOFT_MISMATCH_RECENT_SUSPECT_EXTRA_CONFIRMING_INTERVALS = 2;
    private static final int REPLAY_SOFT_ORPHAN_TINY_MAX = 1;
    private static final int REPLAY_SOFT_ORPHAN_MEDIUM_MAX = 4;
    private static final int REPLAY_SOFT_ORPHAN_BURST_MAX = 8;
    private static final int REPLAY_SOFT_ORPHAN_DENSE_MAX = 24;
    private static final int REPLAY_SOFT_ORPHAN_DENSE_EXTRA_CONFIRMING_INTERVALS = 3;
    private static final int REPLAY_SOFT_ORPHAN_STORM_EXTRA_CONFIRMING_INTERVALS = 5;
    private static final int REPLAY_SOFT_MISMATCH_TINY_COUNT_MAX = 1;
    private static final int REPLAY_SOFT_MISMATCH_TINY_REMAINING_MAX = 1;
    private static final int REPLAY_SOFT_MISMATCH_MEDIUM_COUNT_MAX = 4;
    private static final int REPLAY_SOFT_MISMATCH_MEDIUM_REMAINING_MAX = 4;
    private static final int REPLAY_SOFT_MISMATCH_BURST_COUNT_MAX = 8;
    private static final int REPLAY_SOFT_MISMATCH_BURST_REMAINING_MAX = 8;
    /**
     * Number of consecutive OK intervals whose dominant liquidity mismatch stayed at the same
     * price. This is the replay-only persistence gate before OK -> SUSPECT.
     */
    private int mismatchDirtyIntervals = 0;
    /** Number of consecutive OK intervals with orphan activity. */
    private int orphanDirtyIntervals = 0;
    /** Largest liquidity mismatch seen in the current OK interval. */
    private int intervalMismatchMaxRemaining = 0;
    /** Number of liquidity mismatch events seen in the current OK interval. */
    private int intervalLiquidityMismatchCount = 0;
    /** Price associated with the largest liquidity mismatch seen in the current OK interval. */
    private int intervalMismatchPriceTick = Integer.MIN_VALUE;
    /** Whether an orphan update occurred in the current OK interval. */
    private boolean intervalHadOrphanUpdate = false;
    /** Number of orphan events seen in the current OK interval. */
    private int intervalOrphanActivityCount = 0;
    /** Number of orphan events seen in the most recently completed OK interval. */
    private int lastIntervalOrphanActivityCount = 0;
    /** Number of liquidity mismatch events seen in the most recently completed OK interval. */
    private int lastIntervalLiquidityMismatchCount = 0;
    /** Largest liquidity mismatch seen in the most recently completed OK interval. */
    private int lastIntervalMismatchMaxRemaining = 0;
    /** Price for the largest liquidity mismatch seen in the most recently completed OK interval. */
    private int lastIntervalMismatchPriceTick = Integer.MIN_VALUE;
    /** Number of orphan events seen in the interval before the most recently completed OK interval. */
    private int priorIntervalOrphanActivityCount = 0;
    /** Number of liquidity mismatch events seen in the interval before the most recently completed OK interval. */
    private int priorIntervalLiquidityMismatchCount = 0;
    /** Largest liquidity mismatch seen in the interval before the most recently completed OK interval. */
    private int priorIntervalMismatchMaxRemaining = 0;
    /** Price for the largest liquidity mismatch seen in the interval before the most recently completed OK interval. */
    private int priorIntervalMismatchPriceTick = Integer.MIN_VALUE;
    /** Price associated with the prior dirty replay interval. */
    private int lastDirtyMismatchPriceTick = Integer.MIN_VALUE;
    /** Number of replay-soft orphan intervals intentionally ignored as tiny chatter. */
    private long replayTinyOrphanIntervalsIgnored = 0L;
    /** Number of replay-soft mismatch intervals intentionally ignored as tiny chatter. */
    private long replayTinyMismatchIntervalsIgnored = 0L;
    /** Number of replay-soft orphan intervals intentionally ignored as medium chatter. */
    private long replayMediumOrphanIntervalsIgnored = 0L;
    /** Number of replay-soft mismatch intervals intentionally ignored as medium chatter. */
    private long replayMediumMismatchIntervalsIgnored = 0L;
    /** Number of replay-soft orphan intervals intentionally ignored as burst chatter. */
    private long replayBurstOrphanIntervalsIgnored = 0L;
    /** Number of replay-soft mismatch intervals intentionally ignored as burst chatter. */
    private long replayBurstMismatchIntervalsIgnored = 0L;
    /** Number of replay orphan intervals that used recent orphan-burst memory for extra hysteresis. */
    private long replayRecentOrphanBurstMemoryApplied = 0L;
    /** Number of replay mismatch intervals that used recent mismatch-burst memory for extra hysteresis. */
    private long replayRecentMismatchBurstMemoryApplied = 0L;
    /** Number of OK -> SUSPECT transitions attributed to ORPHAN_UPDATE. */
    private long suspectTransitionsOrphanUpdate = 0L;
    /** Number of OK -> SUSPECT transitions attributed to LIQUIDITY_MISMATCH. */
    private long suspectTransitionsLiquidityMismatch = 0L;
    /** Number of replay-soft SUSPECT entries that qualified for fast recovery. */
    private long replaySoftFastRecoverableSuspects = 0L;
    /** Number of replay-soft SUSPECT entries that recovered via the fast path. */
    private long replaySoftFastRecoveries = 0L;
    /** Replay-only: remembered count of nearby orphan-driven SUSPECT recoveries. */
    private int replayRecentOrphanSuspectBursts = 0;
    /** Replay-only: remaining OK intervals before recent orphan-burst memory expires. */
    private int replayRecentOrphanSuspectMemoryIntervalsRemaining = 0;
    /** Replay-only: remembered count of nearby mismatch-driven SUSPECT recoveries. */
    private int replayRecentMismatchSuspectBursts = 0;
    /** Replay-only: remaining OK intervals before recent mismatch-burst memory expires. */
    private int replayRecentMismatchSuspectMemoryIntervalsRemaining = 0;
    /** Replay-only: current SUSPECT came from replay-soft chatter and can recover faster once quiet. */
    private boolean replaySoftSuspectFastRecoverable = false;
    /** True when the current SUSPECT interval still had replay-soft chatter. */
    private boolean suspectIntervalHadSoftActivity = false;
    /** Replay-only: convergence policy active; soft anomalies become rebuild-eligible only after explicit failure. */
    private boolean replayRecoveryConvergenceEnabled = false;
    /** Replay-only: true while the latest replay rebuild is still being judged for stable OK recovery. */
    private boolean replayRecoveryAwaitingStableOk = false;
    /** Replay-only: remaining intervals in the post-rebuild quiet window. */
    private int replayRecoveryQuietIntervalsRemaining = 0;
    /** Replay-only: current quiet OK streak since the latest rebuild completion. */
    private int replayRecoveryStableOkIntervalStreak = 0;
    /** Replay-only: total OK intervals observed since the latest rebuild completion. */
    private int replayRecoveryIntervalsSinceRebuild = 0;
    /** Replay-only: consecutive orphan-chatter intervals after quiet window expiry. */
    private int replayRecoveryPersistentOrphanIntervals = 0;
    /** Replay-only: consecutive mismatch-chatter intervals after quiet window expiry. */
    private int replayRecoveryPersistentMismatchIntervals = 0;
    /** Replay-only: configured quiet window length after rebuild completion. */
    private int replayRecoveryQuietIntervals = DEFAULT_REPLAY_RECOVERY_QUIET_INTERVALS;
    /** Replay-only: configured stable OK window length after rebuild completion. */
    private int replayRecoveryStableOkIntervals = DEFAULT_REPLAY_RECOVERY_STABLE_OK_INTERVALS;
    /** Replay-only: configured repeated anomaly intervals required before recovery fails. */
    private int replayRecoveryFailureConfirmIntervals = DEFAULT_REPLAY_RECOVERY_FAILURE_CONFIRM_INTERVALS;
    /** Replay-only: configured maximum OK intervals allowed without reaching stable OK. */
    private int replayRecoveryMaxUnstableIntervals = DEFAULT_REPLAY_RECOVERY_MAX_UNSTABLE_INTERVALS;
    /** Replay-only: quiet OK intervals that must pass before recent recovery loses extra redowngrade hysteresis. */
    private int replayPostRecoveryCooldownIntervals = DEFAULT_REPLAY_POST_RECOVERY_COOLDOWN_INTERVALS;
    /** Replay-only: remaining quiet OK intervals before recent recovery loses extra redowngrade hysteresis. */
    private int replayPostRecoveryCooldownIntervalsRemaining = 0;
    /** Replay-only: remaining quiet OK intervals before recovered soft chatter loses its replay-only shield. */
    private int replaySoftPostRecoveryCooldownIntervals = DEFAULT_REPLAY_SOFT_POST_RECOVERY_COOLDOWN_INTERVALS;
    /** Replay-only: remaining quiet OK intervals before recovered soft chatter loses its replay-only shield. */
    private int replaySoftCooldownIntervalsRemaining = 0;
    /** Replay-only: number of rebuilds that achieved a stable OK window. */
    private long replayRecoveryStableOkWindows = 0L;
    /** Replay-only: number of explicit replay recovery failures. */
    private long replayRecoveryFailures = 0L;
    /** Replay-only: number of times recent burst memory suppressed rebuild eligibility after a rebuild. */
    private long replayRecoveryRecentBurstMemoryApplied = 0L;
    /** Replay-only: number of anomaly intervals suppressed during the post-rebuild quiet window. */
    private long replayPostRebuildQuietSuppressions = 0L;
    /** Replay-only: anomaly intervals that were still under recent-recovery hysteresis. */
    private long replayPostRecoveryCooldownApplied = 0L;
    /** Replay-only: same-family recovery-memory hysteresis applied to soften immediate post-recovery redowngrades. */
    private long replayRecentRecoveryFamilyMemoryApplied = 0L;
    /** Replay-only: protected OK intervals that remained under the recovered soft cooldown shield. */
    private long replaySoftPostRecoveryCooldownApplied = 0L;
    /** Replay-only: same-family soft recovery memory applied after SUSPECT recovered to OK. */
    private long replaySoftFamilyMemoryApplied = 0L;
    /** Replay-only: recent soft recovery remembered orphan chatter from the recovered SUSPECT burst. */
    private boolean replaySoftRecentRecoverySawOrphanBurst = false;
    /** Replay-only: recent soft recovery remembered mismatch chatter from the recovered SUSPECT burst. */
    private boolean replaySoftRecentRecoverySawMismatchBurst = false;
    /** Replay-only: current soft SUSPECT was seeded by orphan chatter. */
    private boolean replayCurrentSoftSuspectSawOrphanBurst = false;
    /** Replay-only: current soft SUSPECT was seeded by mismatch chatter. */
    private boolean replayCurrentSoftSuspectSawMismatchBurst = false;
    /** Replay-only: latest explicit replay recovery failure reason. */
    private volatile Reason lastRecoveryFailureReason = Reason.NONE;
    /** Replay-only: true while replay hard-fault recovery is still waiting for a stable OK window. */
    private boolean replayHardFaultAwaitingStableOk = false;
    /** Replay-only: remaining quiet intervals for hard-fault observation after a replay rebuild. */
    private int replayHardFaultQuietIntervalsRemaining = 0;
    /** Replay-only: current stable OK streak for hard-fault recovery. */
    private int replayHardFaultStableOkIntervalStreak = 0;
    /** Replay-only: total OK intervals observed since the latest hard-fault replay rebuild window started. */
    private int replayHardFaultIntervalsSinceRebuild = 0;
    /** Replay-only: consecutive crossed-book intervals after the hard-fault quiet window expires. */
    private int replayHardFaultPersistentCrossedBookIntervals = 0;
    /** Replay-only: brief memory window that keeps same-family crossed-book chatter tied to the same burst. */
    private int replayHardFaultBurstMemoryIntervalsRemaining = 0;
    /** Replay-only: number of crossed-book observations seen in the current OK interval. */
    private int intervalCrossedBookCount = 0;
    /** Replay-only: consecutive OK intervals whose crossed-book chatter survived observation-only handling. */
    private int replayHardFaultDirtyIntervals = 0;
    /** Replay-only: total crossed-book observations seen while replay hard-fault recovery discipline is active. */
    private long replayHardFaultObserved = 0L;
    /** Replay-only: crossed-book intervals counted as watch-only and intentionally kept non-downgrading. */
    private long replayHardFaultWatchIntervals = 0L;
    /** Replay-only: crossed-book observations suppressed during the post-rebuild quiet window. */
    private long replayHardFaultSuppressedQuietWindow = 0L;
    /** Replay-only: crossed-book observations suppressed because the same burst family is still remembered. */
    private long replayHardFaultSuppressedBurstMemory = 0L;
    /** Replay-only: explicit hard-fault replay recovery failures. */
    private long replayHardFaultRecoveryFailures = 0L;
    /** Replay-only: OK -> SUSPECT downgrades caused by confirmed crossed-book persistence. */
    private long replayHardFaultStateDowngrades = 0L;
    /** Replay-only: rebuild windows that achieved stable OK after a replay hard-fault episode. */
    private long replayStableOkWindowsAfterHardFault = 0L;
    /** Replay-only: latest explicit hard-fault replay recovery failure reason. */
    private volatile Reason lastHardFaultRecoveryFailureReason = Reason.NONE;
    /** Replay-only: RESYNC intervals whose recovery was deferred because anomaly chatter was still present. */
    private long replayResyncRecoveryDeferredIntervals = 0L;
    /** Replay-only: RESYNC intervals that observed orphan-only chatter. */
    private long replayResyncObservedOrphanIntervals = 0L;
    /** Replay-only: RESYNC intervals that observed mismatch-only chatter. */
    private long replayResyncObservedMismatchIntervals = 0L;
    /** Replay-only: RESYNC intervals that observed mixed orphan + mismatch chatter. */
    private long replayResyncObservedMixedSoftIntervals = 0L;
    /** Replay-only: RESYNC intervals that observed crossed-book chatter. */
    private long replayResyncObservedCrossedBookIntervals = 0L;
    /** Replay-only: recent recovery still remembers same-family orphan chatter until stability outcome resolves. */
    private boolean replayRecentRecoverySawOrphanBurst = false;
    /** Replay-only: recent recovery still remembers same-family mismatch chatter until stability outcome resolves. */
    private boolean replayRecentRecoverySawMismatchBurst = false;
    /** Replay-only: recent recovery still remembers recent hard-fault chatter until stability outcome resolves. */
    private boolean replayRecentRecoverySawHardFaultBurst = false;
    /** Replay-only: current RESYNC window observed orphan chatter. */
    private int replayCurrentResyncObservedOrphanIntervals = 0;
    /** Replay-only: current RESYNC window observed mismatch chatter. */
    private int replayCurrentResyncObservedMismatchIntervals = 0;
    /** Replay-only: current RESYNC window observed mixed soft chatter. */
    private int replayCurrentResyncObservedMixedSoftIntervals = 0;
    /** Replay-only: current RESYNC window observed crossed-book chatter. */
    private int replayCurrentResyncObservedCrossedBookIntervals = 0;
    /** Authoritative rebuild-eligibility reason. Raw ORPHAN/MISMATCH chatter does not set this directly. */
    private volatile Reason autoRebuildEligibilityReason = Reason.NONE;
    /** Optional callback to record orphan/mismatch during rebuild (telemetry). */
    private ReplayRebuildCallback replayRebuildCallback = null;
    /** The state we transitioned from when entering OK (for logging) */
    private volatile State recoveredFromState = null;
    /** Total integrity state transitions during the current runtime. */
    private long stateTransitionCount = 0L;
    /** Number of OK -> SUSPECT transitions. */
    private long okToSuspectTransitions = 0L;
    /** Number of SUSPECT -> DIRTY transitions. */
    private long suspectToDirtyTransitions = 0L;
    /** Number of DIRTY -> RESYNC transitions. */
    private long dirtyToResyncTransitions = 0L;
    /** Number of RESYNC -> OK transitions. */
    private long resyncToOkTransitions = 0L;
    /** Number of SUSPECT -> OK transitions. */
    private long suspectToOkTransitions = 0L;
    private LongSupplier clockNs = () -> 0L;

    public enum Reason {
        /** No anomaly detected */
        NONE,
        
        /** SOFT ANOMALY: Order ID not found in book during cancel/replace (recoverable) */
        ORPHAN_UPDATE,
        
        /** HARD ANOMALY: Order size became negative (critical data corruption) */
        NEGATIVE_SIZE,
        
        /** SOFT/HARD ANOMALY: Bid >= Ask after threshold exceeded (transitions SUSPECT→DIRTY) */
        CROSSED_BOOK,
        
        /** HARD ANOMALY: Ring buffer full, cannot claim space (immediate backpressure response) */
        OVERFLOW,
        
        /** SOFT ANOMALY: Liquidity mismatch between expected and observed (budget-limited) */
        LIQUIDITY_MISMATCH,
        
        /** HARD ANOMALY: Message sequence gap detected (possible data loss) */
        SEQUENCE_GAP,
        
        /** SOFT ANOMALY: Timestamp moved backwards or jumped significantly */
        TIMESTAMP_JITTER,

        /** Replay-only: post-rebuild orphan chatter persisted beyond the allowed convergence window. */
        RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST,

        /** Replay-only: post-rebuild mismatch chatter persisted beyond the allowed convergence window. */
        RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST,

        /** Replay-only: post-rebuild crossed-book chatter persisted beyond the allowed hard-fault convergence window. */
        RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK,

        /** Replay-only: rebuild never achieved a bounded stable OK window. */
        RECOVERY_FAILED_NO_STABLE_OK_WINDOW,

        /** Replay-only: rebuild never achieved a bounded stable OK window after hard-fault chatter resumed. */
        RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT,

        /** Replay-only: repeated replay hard-fault chatter returned after a rebuild before stable OK was achieved. */
        RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD;

        /**
         * Returns the anomaly severity for this reason per v12.2 spec.
         * 
         * HARD anomalies: Cause immediate DIRTY transition; no budget consumption.
         *   - OVERFLOW: Ring buffer full (backpressure trigger)
         *   - NEGATIVE_SIZE: Data corruption
         *   - SEQUENCE_GAP: Possible message loss
         * 
         * SOFT anomalies: Consume budget tokens; transition to DIRTY only when budget exhausted.
         *   - ORPHAN_UPDATE: Expected order not found
         *   - CROSSED_BOOK: Book crossed (but may recover)
         *   - LIQUIDITY_MISMATCH: Expected quantity not present
         *   - TIMESTAMP_JITTER: Clock anomaly
         */
        public ErrorBudget.AnomalyType severity() {
            switch (this) {
                case OVERFLOW:
                case NEGATIVE_SIZE:
                case SEQUENCE_GAP:
                case RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST:
                case RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST:
                case RECOVERY_FAILED_NO_STABLE_OK_WINDOW:
                case RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK:
                case RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT:
                case RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD:
                    return ErrorBudget.AnomalyType.HARD;
                default:
                    return ErrorBudget.AnomalyType.SOFT;
            }
        }

        public RebuildDedupClass rebuildDedupClass() {
            return switch (this) {
                case ORPHAN_UPDATE -> RebuildDedupClass.ORPHAN_BURST;
                case LIQUIDITY_MISMATCH -> RebuildDedupClass.LIQUIDITY_BURST;
                case RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST -> RebuildDedupClass.ORPHAN_BURST;
                case RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST -> RebuildDedupClass.LIQUIDITY_BURST;
                case RECOVERY_FAILED_NO_STABLE_OK_WINDOW -> RebuildDedupClass.RECOVERY_FAILURE;
                case CROSSED_BOOK, RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK,
                        RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT,
                        RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD -> RebuildDedupClass.HARD_FAULT;
                case TIMESTAMP_JITTER -> RebuildDedupClass.TIMESTAMP_BURST;
                case NEGATIVE_SIZE, OVERFLOW, SEQUENCE_GAP -> RebuildDedupClass.HARD_FAULT;
                case NONE -> RebuildDedupClass.NONE;
            };
        }

        public boolean isValidAutoRebuildReason() {
            return switch (this) {
                case NONE, ORPHAN_UPDATE, LIQUIDITY_MISMATCH -> false;
                default -> true;
            };
        }

        public int rebuildSeverityRank() {
            return switch (this) {
                case NONE -> 0;
                case ORPHAN_UPDATE -> 1;
                case TIMESTAMP_JITTER, LIQUIDITY_MISMATCH -> 2;
                case RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST -> 3;
                case RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST -> 4;
                case CROSSED_BOOK, RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK,
                        RECOVERY_FAILED_NO_STABLE_OK_WINDOW,
                        RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT -> 5;
                case RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD -> 6;
                case NEGATIVE_SIZE, OVERFLOW, SEQUENCE_GAP -> 6;
            };
        }

        public boolean isMaterialRebuildEscalationOver(Reason prior) {
            if (prior == null || prior == NONE) {
                return isValidAutoRebuildReason();
            }
            if (rebuildDedupClass() != prior.rebuildDedupClass()) {
                return true;
            }
            return rebuildSeverityRank() > prior.rebuildSeverityRank();
        }
    }

    public enum RebuildDedupClass {
        NONE,
        ORPHAN_BURST,
        LIQUIDITY_BURST,
        TIMESTAMP_BURST,
        RECOVERY_FAILURE,
        HARD_FAULT
    }

    public DataIntegrityFsm() {
        this(EngineConfig.DEFAULT_ORPHAN_BUDGET_TOKENS, EngineConfig.DEFAULT_LIQ_MISMATCH_BUDGET_TOKENS);
    }

    public DataIntegrityFsm(int orphanBudgetTokens, int liqMismatchBudgetTokens) {
        this.orphanBudget = new ErrorBudget(Math.max(0, orphanBudgetTokens));
        this.liqMismatchBudget = new ErrorBudget(Math.max(0, liqMismatchBudgetTokens));
    }

    public void setClock(LongSupplier clockNs) {
        this.clockNs = clockNs != null ? clockNs : () -> 0L;
    }

    public void setReplayRecoveryConvergencePolicy(int quietIntervals,
                                                   int stableOkIntervals,
                                                   int failureConfirmIntervals,
                                                   int maxUnstableIntervals) {
        replayRecoveryConvergenceEnabled = quietIntervals > 0
                && stableOkIntervals > 0
                && failureConfirmIntervals > 0
                && maxUnstableIntervals > 0;
        replayRecoveryQuietIntervals = Math.max(1, quietIntervals);
        replayRecoveryStableOkIntervals = Math.max(1, stableOkIntervals);
        replayRecoveryFailureConfirmIntervals = Math.max(1, failureConfirmIntervals);
        replayRecoveryMaxUnstableIntervals = Math.max(replayRecoveryStableOkIntervals, maxUnstableIntervals);
        replayPostRecoveryCooldownIntervals = Math.max(
                DEFAULT_REPLAY_POST_RECOVERY_COOLDOWN_INTERVALS,
                Math.max(replayRecoveryFailureConfirmIntervals + 1,
                        replayRecoveryStableOkIntervals));
        replaySoftPostRecoveryCooldownIntervals = Math.max(
                DEFAULT_REPLAY_SOFT_POST_RECOVERY_COOLDOWN_INTERVALS,
                Math.max(replayRecoveryFailureConfirmIntervals + 1, replayRecoveryStableOkIntervals));
        resetReplayRecoveryWindow();
    }

    public State state() {
        return state;
    }

    public boolean isOk() {
        return state == State.OK;
    }

    /**
     * Check if new entries (new orders) are allowed.
     * In SUSPECT, DIRTY, and RESYNC, new entries are <b>blocked</b>; only OK (and past holdoff) allows entries.
     * Use this before attempting to send trading orders. Strategy FSM must respect this.
     */
    public boolean allowsNewEntries() {
        return state == State.OK && !isInHoldoff();
    }

    /**
     * Check if book maintenance (MBO apply) should proceed.
     * <b>In SUSPECT: block new entries but continue book maintenance.</b>
     * Book maintenance is allowed in all states so the order book image stays consistent.
     */
    public boolean allowsBookMaintenance() {
        return true;
    }

    /**
     * Classify whether a specific anomaly should trigger SUSPECT or DIRTY state.
     * Maps soft anomalies (orphans) to SUSPECT and hard anomalies (overflow, crossed) to DIRTY.
     * 
     * @param reason The anomaly reason
     * @return true if anomaly is "soft" (SUSPECT state), false if "hard" (DIRTY state)
     */
    public static boolean isSoftAnomaly(Reason reason) {
        return reason.severity() == ErrorBudget.AnomalyType.SOFT;
    }

    public void onGap(long lastSeq, long nextSeq) {
        lastReason = Reason.SEQUENCE_GAP;
        seqGapCount++;
        if (state == State.OK) {
            transition(State.SUSPECT);
        } else if (state == State.SUSPECT) {
            transition(State.DIRTY);
        }
    }

    public void onTimestampJitter(long lastTs, long nextTs) {
        timestampJitterCount++;
        lastReason = Reason.TIMESTAMP_JITTER;
        if (state == State.OK) {
            transition(State.SUSPECT);
        } else if (state == State.SUSPECT) {
            transition(State.DIRTY);
        }
    }

    /**
     * Ring buffer full (backpressure). Hard anomaly: transition to DIRTY immediately.
     * Caller must then cancel/flatten all orders and call {@link #beginResync()} to enter RESYNC.
     */
    public void onOverflow() {
        lastReason = Reason.OVERFLOW;
        overflowCount++;
        errorBudget.recordHardAnomaly();
        transition(State.DIRTY);
    }

    /**
     * Crossed book (bid >= ask). First occurrence → SUSPECT; persistent (threshold exceeded) → DIRTY.
     */
    public void onCrossedBook() {
        lastReason = Reason.CROSSED_BOOK;
        crossedTotalCount++;
        if (replayRecoveryConvergenceEnabled) {
            replayHardFaultObserved++;
        }
        if (replayRebuildInProgress) {
            intervalCrossedBookCount++;
            return;
        }
        if (shouldTrackReplayResyncObservation(Reason.CROSSED_BOOK)) {
            intervalCrossedBookCount++;
            return;
        }
        if (shouldObserveReplayHardFaultOnly(Reason.CROSSED_BOOK)) {
            intervalCrossedBookCount++;
            return;
        }
        if (shouldAggregateReplayHardFaultDowngradeOnly(Reason.CROSSED_BOOK)) {
            intervalCrossedBookCount++;
            return;
        }
        invariants.recordCrossed();
        if (state == State.OK) {
            transition(State.SUSPECT);
        }
        if (invariants.crossedExceeded()) {
            transition(State.DIRTY);
        }
        if (state == State.RESYNC) {
            cleanIntervals = 0; // Reset clean interval counter on error
        }
    }

    /** Soft anomaly: orphan cancel/replace (order not in book). Maps to SUSPECT; DIRTY when budget exhausted. */
    public void onOrphanUpdate() {
        orphanCount++;
        lastReason = Reason.ORPHAN_UPDATE;
        if (replayRebuildInProgress) {
            if (replayRebuildCallback != null) {
                replayRebuildCallback.onOrphanDuringRebuild();
            }
            return;
        }
        if (shouldTrackReplayResyncObservation(Reason.ORPHAN_UPDATE)) {
            intervalHadOrphanUpdate = true;
            intervalOrphanActivityCount++;
            return;
        }
        if (shouldObserveReplayRecoveryOnly(Reason.ORPHAN_UPDATE)) {
            intervalHadOrphanUpdate = true;
            intervalOrphanActivityCount++;
            return;
        }
        if (state == State.OK) {
            if (replayOrphanRequiresConsecutiveIntervals) {
                intervalHadOrphanUpdate = true;
                intervalOrphanActivityCount++;
                return;
            }
            transition(State.SUSPECT);
            return;
        }
        if (state == State.SUSPECT) {
            suspectIntervalHadSoftActivity = true;
            if (!orphanBudget.consume()) {
                transition(State.DIRTY);
            }
        }
        if (state == State.RESYNC) {
            // Do not reset cleanIntervals on orphan in RESYNC: replay often has many orphans
            // (no full snapshot). Allowing cleanIntervals to accumulate lets us recover via
            // 10 clean intervals or timeout instead of staying stuck until replay SNAPSHOT_END.
            // cleanIntervals = 0;
        }
    }

    public void onOrphanUpsert() {
        orphanUpsertCount++;
        lastReason = Reason.ORPHAN_UPDATE;
        if (replayRebuildInProgress) {
            if (replayRebuildCallback != null) {
                replayRebuildCallback.onOrphanDuringRebuild();
            }
            return;
        }
        if (shouldTrackReplayResyncObservation(Reason.ORPHAN_UPDATE)) {
            intervalHadOrphanUpdate = true;
            intervalOrphanActivityCount++;
            return;
        }
        if (shouldObserveReplayRecoveryOnly(Reason.ORPHAN_UPDATE)) {
            intervalHadOrphanUpdate = true;
            intervalOrphanActivityCount++;
            return;
        }
        if (state == State.OK) {
            if (replayOrphanRequiresConsecutiveIntervals) {
                intervalHadOrphanUpdate = true;
                intervalOrphanActivityCount++;
                return;
            }
            transition(State.SUSPECT);
            return;
        }
        if (state == State.SUSPECT) {
            suspectIntervalHadSoftActivity = true;
        }
    }

    public void onNegativeSize() {
        lastReason = Reason.NEGATIVE_SIZE;
        negativeSizeCount++;
        errorBudget.recordHardAnomaly(); // Track as hard anomaly
        transition(State.DIRTY);
    }

    public void onInterval(long nowNs) {
        if (state == State.OK) {
            priorIntervalOrphanActivityCount = lastIntervalOrphanActivityCount;
            priorIntervalLiquidityMismatchCount = lastIntervalLiquidityMismatchCount;
            priorIntervalMismatchMaxRemaining = lastIntervalMismatchMaxRemaining;
            priorIntervalMismatchPriceTick = lastIntervalMismatchPriceTick;
            lastIntervalOrphanActivityCount = intervalOrphanActivityCount;
            lastIntervalLiquidityMismatchCount = intervalLiquidityMismatchCount;
            lastIntervalMismatchMaxRemaining = intervalMismatchMaxRemaining;
            lastIntervalMismatchPriceTick = intervalMismatchPriceTick;
            boolean orphanObserved = intervalOrphanActivityCount > 0;
            boolean mismatchObserved = intervalLiquidityMismatchCount > 0;
            boolean hardFaultObserved = intervalCrossedBookCount > 0;
            boolean anomalyObserved = orphanObserved || mismatchObserved || hardFaultObserved;
            boolean replayHardFaultHandled = evaluateReplayHardFaultRecoveryInterval();
            boolean replayRecoveryHandled = evaluateReplayRecoveryOkInterval();
            boolean replayHardFaultDowngraded = false;
            if (!replayHardFaultHandled && !replayRecoveryHandled) {
                replayHardFaultDowngraded = evaluateReplayHardFaultDowngradeInterval();
            }
            if (state == State.OK && !replayHardFaultHandled && !replayRecoveryHandled && !replayHardFaultDowngraded) {
                if (replayOrphanRequiresConsecutiveIntervals) {
                    if (intervalHadOrphanUpdate) {
                        orphanDirtyIntervals++;
                        int suspectThreshold = replayOrphanSuspectThreshold();
                        if (replayOrphanRecentSuspectExtraIntervals() > 0) {
                            replayRecentOrphanBurstMemoryApplied++;
                        }
                        if (orphanDirtyIntervals >= suspectThreshold) {
                            transition(State.SUSPECT);
                        } else if (isTinyReplayOrphanInterval()) {
                            replayTinyOrphanIntervalsIgnored++;
                        } else if (isMediumReplayOrphanInterval()) {
                            replayMediumOrphanIntervalsIgnored++;
                        } else if (isBurstReplayOrphanInterval()) {
                            replayBurstOrphanIntervalsIgnored++;
                        }
                    } else {
                        orphanDirtyIntervals = 0;
                    }
                    if (replayRecentOrphanSuspectMemoryIntervalsRemaining > 0) {
                        replayRecentOrphanSuspectMemoryIntervalsRemaining--;
                        if (replayRecentOrphanSuspectMemoryIntervalsRemaining == 0) {
                            replayRecentOrphanSuspectBursts = 0;
                        }
                    }
                }
                if (replayLiquidityMismatchRequiresConsecutiveIntervals) {
                    if (invariants.mismatchCount() > 0) {
                        if (intervalMismatchPriceTick != Integer.MIN_VALUE
                                && intervalMismatchPriceTick == lastDirtyMismatchPriceTick) {
                            mismatchDirtyIntervals++;
                        } else {
                            mismatchDirtyIntervals = 1;
                        }
                        lastDirtyMismatchPriceTick = intervalMismatchPriceTick;
                        int suspectThreshold = replayLiquidityMismatchSuspectThreshold();
                        if (mismatchDirtyIntervals >= suspectThreshold) {
                            transition(State.SUSPECT);
                        } else if (isTinyReplayMismatchInterval()) {
                            replayTinyMismatchIntervalsIgnored++;
                        } else if (isMediumReplayMismatchInterval()) {
                            replayMediumMismatchIntervalsIgnored++;
                        } else if (isBurstReplayMismatchInterval()) {
                            replayBurstMismatchIntervalsIgnored++;
                        }
                    } else {
                        mismatchDirtyIntervals = 0;
                        lastDirtyMismatchPriceTick = Integer.MIN_VALUE;
                    }
                    if (replayRecentMismatchSuspectMemoryIntervalsRemaining > 0) {
                        replayRecentMismatchSuspectMemoryIntervalsRemaining--;
                        if (replayRecentMismatchSuspectMemoryIntervalsRemaining == 0) {
                            replayRecentMismatchSuspectBursts = 0;
                        }
                    }
                }
            }
            if (state == State.OK) {
                noteReplayPostRecoveryCooldownInterval(anomalyObserved);
                noteReplaySoftPostRecoveryCooldownInterval(orphanObserved || mismatchObserved || hardFaultObserved);
            }
            if (invariants.mismatchCount() > 0) {
                invariants.resetMismatch();
            }
            clearReplayIntervalObservations();
        }
        // Check if holdoff period has elapsed
        if (inHoldoff && state == State.OK && okEnteredNs > 0L) {
            long holdoffElapsed = nowNs - okEnteredNs;
            if (holdoffElapsed >= HOLDOFF_NS) {
                inHoldoff = false;
            }
        }
        
        if (state == State.SUSPECT) {
            boolean quietSuspectInterval = !suspectIntervalHadSoftActivity;
            if (quietSuspectInterval) {
                cleanIntervals++;
            } else {
                cleanIntervals = 0;
            }
            if (suspectEnteredNs < 0L) {
                suspectEnteredNs = nowNs;
            }
            long elapsed = nowNs - suspectEnteredNs;
            int cleanThreshold = replaySoftSuspectFastRecoverable
                    ? REPLAY_SOFT_FAST_RECOVER_CLEAN_INTERVALS
                    : CLEAN_INTERVALS_TO_RECOVER;
            long elapsedThreshold = replaySoftSuspectFastRecoverable
                    ? REPLAY_SOFT_FAST_RECOVER_NS
                    : CLEAN_NS_TO_RECOVER;
            if (quietSuspectInterval && (cleanIntervals >= cleanThreshold || elapsed >= elapsedThreshold)) {
                transitionToOkWithHoldoff(nowNs);
            }
            suspectIntervalHadSoftActivity = false;
        } else if (state == State.RESYNC) {
            evaluateReplayHardFaultRecoveryInterval();
            if (state == State.RESYNC) {
                if (shouldDeferReplayResyncRecovery()) {
                    cleanIntervals = 0;
                } else {
                    cleanIntervals++;
                }
                clearReplayIntervalObservations();
            }
        }
        intervalCrossedBookCount = 0;
    }
    
    /**
     * Returns true if signals should be gated (not in OK or in holdoff period).
     * Use this instead of !isOk() for signal gating decisions.
     */
    public boolean signalsGated() {
        return state != State.OK || isInHoldoff();
    }
    
    /**
     * Returns true if currently in OK state but within the 200ms holdoff period.
     */
    public boolean isInHoldoff() {
        return holdoffRemainingNs(0L) > 0L;
    }
    
    /**
     * Get the remaining holdoff time in milliseconds (for logging).
     */
    public long holdoffRemainingMs(long nowNs) {
        long remainingNs = holdoffRemainingNs(nowNs);
        if (remainingNs <= 0L) {
            return 0L;
        }
        return Math.max(1L, (remainingNs + 999_999L) / 1_000_000L);
    }
    
    /**
     * Transition to OK state with holdoff timer active.
     */
    private void transitionToOkWithHoldoff(long nowNs) {
        State previousState = state;
        boolean recoveredSoftOrphan = previousState == State.SUSPECT && replayCurrentSoftSuspectSawOrphanBurst;
        boolean recoveredSoftMismatch = previousState == State.SUSPECT && replayCurrentSoftSuspectSawMismatchBurst;
        boolean recoveredReplaySoftSuspect = previousState == State.SUSPECT
                && replaySoftSuspectFastRecoverable
                && (recoveredSoftOrphan || recoveredSoftMismatch);
        transition(State.OK);
        if (state == State.OK && previousState != State.OK) {
            okEnteredNs = nowNs;
            inHoldoff = true;
            recoveredFromState = previousState;
            if (previousState == State.RESYNC) {
                resetRecoveredIntegrityCarry();
                promoteReplayResyncBurstMemoryToRecentRecovery();
                startReplayRecoveryWindow();
                startReplayPostRecoveryCooldown();
            } else if (recoveredReplaySoftSuspect) {
                replaySoftFastRecoveries++;
                resetRecoveredIntegrityCarry();
                promoteReplaySoftSuspectMemoryToRecentRecovery(recoveredSoftOrphan, recoveredSoftMismatch);
                startReplaySoftPostRecoveryCooldown();
            }
            clearReplayCurrentSoftSuspectMemory();
        }
    }

    /**
     * Check if RESYNC can recover based on clean intervals.
     * Returns true if enough clean intervals have passed without new errors.
     */
    public boolean canRecoverFromResync(int minCleanIntervals) {
        return state == State.RESYNC && cleanIntervals >= minCleanIntervals;
    }

    /**
     * Force complete RESYNC and transition to OK with holdoff.
     * Used when snapshot mechanism is unavailable or timed out.
     */
    public void forceResyncComplete(long nowNs) {
        if (state == State.RESYNC) {
            resyncController.complete();
            transitionToOkWithHoldoff(nowNs);
        }
    }
    
    /** @deprecated Use forceResyncComplete(long) for proper holdoff timing */
    @Deprecated
    public void forceResyncComplete() {
        forceResyncComplete(resolveNowNs());
    }

    /**
     * Reset clean interval counter (called when a new error occurs in RESYNC).
     */
    public void resetCleanIntervals() {
        cleanIntervals = 0;
    }

    public void onLiquidityMismatch(int priceTick, int remaining) {
        lastReason = Reason.LIQUIDITY_MISMATCH;
        liquidityMismatchCount++;
        if (replayRebuildInProgress) {
            if (replayRebuildCallback != null) {
                replayRebuildCallback.onMismatchDuringRebuild();
            }
            return;
        }
        if (shouldTrackReplayResyncObservation(Reason.LIQUIDITY_MISMATCH)) {
            intervalLiquidityMismatchCount++;
            if (remaining >= intervalMismatchMaxRemaining) {
                intervalMismatchMaxRemaining = remaining;
                intervalMismatchPriceTick = priceTick;
            }
            return;
        }
        if (shouldObserveReplayRecoveryOnly(Reason.LIQUIDITY_MISMATCH)) {
            intervalLiquidityMismatchCount++;
            if (remaining >= intervalMismatchMaxRemaining) {
                intervalMismatchMaxRemaining = remaining;
                intervalMismatchPriceTick = priceTick;
            }
            return;
        }
        if (state == State.OK) {
            int mismatchBurst = invariants.incrementMismatch();
            if (replayLiquidityMismatchRequiresConsecutiveIntervals
                    ) {
                intervalLiquidityMismatchCount++;
                if (remaining >= intervalMismatchMaxRemaining) {
                    intervalMismatchMaxRemaining = remaining;
                    intervalMismatchPriceTick = priceTick;
                }
            }
            if (!replayLiquidityMismatchRequiresConsecutiveIntervals
                    && mismatchBurst >= liqMismatchSuspectThreshold) {
                transition(State.SUSPECT);
            }
            return;
        }
        if (state == State.SUSPECT) {
            suspectIntervalHadSoftActivity = true;
            invariants.incrementMismatchAndExceeded(2);
            if (!liqMismatchBudget.consume()) {
                transition(State.DIRTY);
            }
        }
        if (state == State.RESYNC) {
            if (!replayRecoveryAwaitingStableOk) {
                cleanIntervals = 0; // Reset clean interval counter on error
            }
        }
    }

    private boolean shouldObserveReplayRecoveryOnly(Reason reason) {
        if (!replayRecoveryConvergenceEnabled || replayRebuildInProgress || !replayRecoveryAwaitingStableOk) {
            return false;
        }
        if (reason != Reason.ORPHAN_UPDATE && reason != Reason.LIQUIDITY_MISMATCH) {
            return false;
        }
        return state == State.OK || state == State.RESYNC;
    }

    private boolean shouldTrackReplayResyncObservation(Reason reason) {
        if (!replayRecoveryConvergenceEnabled || replayRebuildInProgress || state != State.RESYNC) {
            return false;
        }
        return reason == Reason.ORPHAN_UPDATE
                || reason == Reason.LIQUIDITY_MISMATCH
                || reason == Reason.CROSSED_BOOK;
    }

    private boolean shouldObserveReplayHardFaultOnly(Reason reason) {
        if (!replayRecoveryConvergenceEnabled || !replayHardFaultAwaitingStableOk) {
            return false;
        }
        if (reason != Reason.CROSSED_BOOK) {
            return false;
        }
        return state == State.OK || state == State.RESYNC;
    }

    private boolean shouldAggregateReplayHardFaultDowngradeOnly(Reason reason) {
        if (!replayRecoveryConvergenceEnabled || replayRebuildInProgress || replayHardFaultAwaitingStableOk) {
            return false;
        }
        if (reason != Reason.CROSSED_BOOK) {
            return false;
        }
        return state == State.OK;
    }

    private boolean evaluateReplayHardFaultRecoveryInterval() {
        if (!replayRecoveryConvergenceEnabled
                || !replayHardFaultAwaitingStableOk
                || (state != State.OK && state != State.RESYNC)) {
            return false;
        }
        replayHardFaultIntervalsSinceRebuild++;
        boolean hardFaultObserved = intervalCrossedBookCount > 0;
        boolean stableOkCandidate = state == State.OK && !hardFaultObserved;
        if (replayHardFaultQuietIntervalsRemaining > 0) {
            replayHardFaultQuietIntervalsRemaining--;
            if (hardFaultObserved) {
                replayRecentRecoverySawHardFaultBurst = true;
                replayHardFaultSuppressedQuietWindow++;
                replayHardFaultBurstMemoryIntervalsRemaining = replayRecoveryFailureConfirmIntervals;
                replayHardFaultPersistentCrossedBookIntervals = 0;
                replayHardFaultStableOkIntervalStreak = 0;
            } else if (state == State.OK) {
                if (replayHardFaultBurstMemoryIntervalsRemaining > 0) {
                    replayHardFaultBurstMemoryIntervalsRemaining--;
                }
                replayHardFaultStableOkIntervalStreak++;
                maybeMarkReplayHardFaultStable();
            } else {
                replayHardFaultStableOkIntervalStreak = 0;
            }
            return hardFaultObserved;
        }
        if (stableOkCandidate) {
            if (replayHardFaultBurstMemoryIntervalsRemaining > 0) {
                replayHardFaultBurstMemoryIntervalsRemaining--;
            } else {
                replayHardFaultPersistentCrossedBookIntervals = 0;
            }
            replayHardFaultStableOkIntervalStreak++;
            maybeMarkReplayHardFaultStable();
            return false;
        }
        replayHardFaultStableOkIntervalStreak = 0;
        if (hardFaultObserved) {
            replayRecentRecoverySawHardFaultBurst = true;
            if (replayHardFaultBurstMemoryIntervalsRemaining > 0) {
                replayHardFaultSuppressedBurstMemory++;
                replayHardFaultPersistentCrossedBookIntervals++;
            } else {
                replayHardFaultPersistentCrossedBookIntervals = 1;
            }
            replayHardFaultBurstMemoryIntervalsRemaining = replayRecoveryFailureConfirmIntervals;
            if (replayHardFaultPersistentCrossedBookIntervals >= replayRecoveryFailureConfirmIntervals) {
                triggerReplayHardFaultRecoveryFailure(state == State.OK
                        ? Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK
                        : Reason.RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD);
                return true;
            }
        } else {
            if (replayHardFaultBurstMemoryIntervalsRemaining > 0) {
                replayHardFaultBurstMemoryIntervalsRemaining--;
            }
        }
        if (replayHardFaultIntervalsSinceRebuild >= replayRecoveryMaxUnstableIntervals) {
            triggerReplayHardFaultRecoveryFailure(Reason.RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT);
            return true;
        }
        return hardFaultObserved || state == State.RESYNC;
    }

    private boolean evaluateReplayHardFaultDowngradeInterval() {
        if (!replayRecoveryConvergenceEnabled || state != State.OK || replayHardFaultAwaitingStableOk) {
            return false;
        }
        int confirmIntervals = REPLAY_HARD_FAULT_CONFIRM_INTERVALS
                + replayPostRecoveryHardFaultExtraConfirmIntervals()
                + replayRecentRecoveryHardFaultExtraConfirmIntervals();
        if (intervalCrossedBookCount <= 0) {
            replayHardFaultDirtyIntervals = 0;
            return false;
        }
        if (intervalCrossedBookCount >= REPLAY_HARD_FAULT_INTERVAL_BURST_COUNT) {
            replayHardFaultDirtyIntervals = confirmIntervals;
        } else {
            replayHardFaultDirtyIntervals++;
        }
        if (replayHardFaultDirtyIntervals < confirmIntervals) {
            replayHardFaultWatchIntervals++;
            return false;
        }
        invariants.recordCrossed();
        replayHardFaultStateDowngrades++;
        transition(State.SUSPECT);
        return state == State.SUSPECT;
    }

    private boolean evaluateReplayRecoveryOkInterval() {
        if (!replayRecoveryConvergenceEnabled || !replayRecoveryAwaitingStableOk || state != State.OK) {
            return false;
        }
        replayRecoveryIntervalsSinceRebuild++;
        boolean orphanObserved = intervalOrphanActivityCount > 0;
        boolean mismatchObserved = intervalLiquidityMismatchCount > 0;
        boolean anomalyObserved = orphanObserved || mismatchObserved;
        if (replayRecoveryQuietIntervalsRemaining > 0) {
            replayRecoveryQuietIntervalsRemaining--;
            if (anomalyObserved) {
                retainReplayRecentRecoverySoftBurstMemory(orphanObserved, mismatchObserved);
                replayPostRebuildQuietSuppressions++;
                replayRecoveryRecentBurstMemoryApplied++;
                replayRecoveryStableOkIntervalStreak = 0;
            } else {
                replayRecoveryPersistentOrphanIntervals = 0;
                replayRecoveryPersistentMismatchIntervals = 0;
                replayRecoveryStableOkIntervalStreak++;
                maybeMarkReplayRecoveryStable();
            }
            return true;
        }
        if (!anomalyObserved) {
            replayRecoveryPersistentOrphanIntervals = 0;
            replayRecoveryPersistentMismatchIntervals = 0;
            replayRecoveryStableOkIntervalStreak++;
            maybeMarkReplayRecoveryStable();
            return true;
        }
        replayRecoveryStableOkIntervalStreak = 0;
        if (orphanObserved) {
            replayRecentRecoverySawOrphanBurst = true;
            replayRecoveryPersistentOrphanIntervals++;
            replayRecoveryRecentBurstMemoryApplied++;
        } else {
            replayRecoveryPersistentOrphanIntervals = 0;
        }
        if (mismatchObserved) {
            replayRecentRecoverySawMismatchBurst = true;
            replayRecoveryPersistentMismatchIntervals++;
            replayRecoveryRecentBurstMemoryApplied++;
        } else {
            replayRecoveryPersistentMismatchIntervals = 0;
        }
        if (orphanObserved && mismatchObserved) {
            replayRecoveryRecentBurstMemoryApplied++;
        }
        if (replayRecoveryPersistentOrphanIntervals >= replayRecoveryFailureConfirmIntervals) {
            triggerReplayRecoveryFailure(Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST);
            return true;
        }
        if (replayRecoveryPersistentMismatchIntervals >= replayRecoveryFailureConfirmIntervals) {
            triggerReplayRecoveryFailure(Reason.RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST);
            return true;
        }
        if (replayRecoveryIntervalsSinceRebuild >= replayRecoveryMaxUnstableIntervals) {
            triggerReplayRecoveryFailure(Reason.RECOVERY_FAILED_NO_STABLE_OK_WINDOW);
            return true;
        }
        return true;
    }

    private void maybeMarkReplayRecoveryStable() {
        if (replayRecoveryStableOkIntervalStreak < replayRecoveryStableOkIntervals) {
            return;
        }
        replayRecoveryStableOkWindows++;
        replayRecoveryAwaitingStableOk = false;
        replayRecoveryQuietIntervalsRemaining = 0;
        replayRecoveryIntervalsSinceRebuild = 0;
        replayRecoveryPersistentOrphanIntervals = 0;
        replayRecoveryPersistentMismatchIntervals = 0;
        replayRecoveryStableOkIntervalStreak = 0;
    }

    private void maybeMarkReplayHardFaultStable() {
        if (replayHardFaultStableOkIntervalStreak < replayRecoveryStableOkIntervals) {
            return;
        }
        replayStableOkWindowsAfterHardFault++;
        replayHardFaultAwaitingStableOk = false;
        replayHardFaultQuietIntervalsRemaining = 0;
        replayHardFaultIntervalsSinceRebuild = 0;
        replayHardFaultPersistentCrossedBookIntervals = 0;
        replayHardFaultStableOkIntervalStreak = 0;
        replayHardFaultBurstMemoryIntervalsRemaining = 0;
        replayHardFaultDirtyIntervals = 0;
        intervalCrossedBookCount = 0;
    }

    private void startReplayRecoveryWindow() {
        if (!replayRecoveryConvergenceEnabled) {
            autoRebuildEligibilityReason = Reason.NONE;
            return;
        }
        replayRecoveryAwaitingStableOk = true;
        replayRecoveryQuietIntervalsRemaining = replayRecoveryQuietIntervals;
        replayRecoveryStableOkIntervalStreak = 0;
        replayRecoveryIntervalsSinceRebuild = 0;
        replayRecoveryPersistentOrphanIntervals = 0;
        replayRecoveryPersistentMismatchIntervals = 0;
        replayHardFaultAwaitingStableOk = true;
        replayHardFaultQuietIntervalsRemaining = replayRecoveryQuietIntervals;
        replayHardFaultStableOkIntervalStreak = 0;
        replayHardFaultIntervalsSinceRebuild = 0;
        replayHardFaultPersistentCrossedBookIntervals = 0;
        replayHardFaultBurstMemoryIntervalsRemaining = 0;
        replayHardFaultDirtyIntervals = 0;
        intervalCrossedBookCount = 0;
        autoRebuildEligibilityReason = Reason.NONE;
        lastRecoveryFailureReason = Reason.NONE;
        lastHardFaultRecoveryFailureReason = Reason.NONE;
    }

    private void resetReplayRecoveryWindow() {
        replayRecoveryAwaitingStableOk = false;
        replayRecoveryQuietIntervalsRemaining = 0;
        replayRecoveryStableOkIntervalStreak = 0;
        replayRecoveryIntervalsSinceRebuild = 0;
        replayRecoveryPersistentOrphanIntervals = 0;
        replayRecoveryPersistentMismatchIntervals = 0;
        replayHardFaultAwaitingStableOk = false;
        replayHardFaultQuietIntervalsRemaining = 0;
        replayHardFaultStableOkIntervalStreak = 0;
        replayHardFaultIntervalsSinceRebuild = 0;
        replayHardFaultPersistentCrossedBookIntervals = 0;
        replayHardFaultBurstMemoryIntervalsRemaining = 0;
        replayHardFaultDirtyIntervals = 0;
        replayPostRecoveryCooldownIntervalsRemaining = 0;
        replaySoftCooldownIntervalsRemaining = 0;
        intervalCrossedBookCount = 0;
        clearReplayRecentRecoveryBurstMemory();
        clearReplaySoftRecentRecoveryBurstMemory();
        clearReplayCurrentSoftSuspectMemory();
        clearReplayCurrentResyncObservationMemory();
        autoRebuildEligibilityReason = Reason.NONE;
    }

    private void triggerReplayRecoveryFailure(Reason reason) {
        if (reason == null || !reason.isValidAutoRebuildReason()) {
            return;
        }
        replayRecoveryFailures++;
        lastRecoveryFailureReason = reason;
        lastReason = reason;
        autoRebuildEligibilityReason = reason;
        replayRecoveryAwaitingStableOk = false;
        transition(State.DIRTY);
    }

    private void triggerReplayHardFaultRecoveryFailure(Reason reason) {
        if (reason == null || !reason.isValidAutoRebuildReason()) {
            return;
        }
        replayRecoveryFailures++;
        replayHardFaultRecoveryFailures++;
        lastRecoveryFailureReason = reason;
        lastHardFaultRecoveryFailureReason = reason;
        lastReason = reason;
        autoRebuildEligibilityReason = reason;
        replayHardFaultAwaitingStableOk = false;
        transition(State.DIRTY);
    }

    private int replayOrphanSuspectThreshold() {
        int threshold = 2;
        if (isTinyReplayOrphanInterval()) {
            threshold += REPLAY_SOFT_EXTRA_CONFIRMING_INTERVALS;
        } else if (isMediumReplayOrphanInterval()) {
            threshold += REPLAY_SOFT_MEDIUM_EXTRA_CONFIRMING_INTERVALS;
        } else if (isBurstReplayOrphanInterval()) {
            threshold += REPLAY_SOFT_BURST_EXTRA_CONFIRMING_INTERVALS;
        } else if (isDenseReplayOrphanInterval()) {
            threshold += REPLAY_SOFT_ORPHAN_DENSE_EXTRA_CONFIRMING_INTERVALS;
        } else if (isStormReplayOrphanInterval()) {
            threshold += REPLAY_SOFT_ORPHAN_STORM_EXTRA_CONFIRMING_INTERVALS;
        }
        threshold += replayOrphanRecentSuspectExtraIntervals();
        threshold += replaySoftPostRecoveryExtraConfirmIntervals();
        threshold += replaySoftFamilyMemoryExtraConfirmIntervals(true);
        threshold += replayPostRecoverySoftExtraConfirmIntervals();
        threshold += replayRecentRecoverySoftExtraConfirmIntervals(true);
        return threshold;
    }

    private int replayOrphanRecentSuspectExtraIntervals() {
        if (hasReplaySoftHardFaultPressure()
                || intervalOrphanActivityCount <= 0
                || replayRecentOrphanSuspectMemoryIntervalsRemaining <= 0
                || replayRecentOrphanSuspectBursts <= 0) {
            return 0;
        }
        return REPLAY_SOFT_ORPHAN_RECENT_SUSPECT_EXTRA_CONFIRMING_INTERVALS
                * Math.min(2, replayRecentOrphanSuspectBursts);
    }

    private int replayLiquidityMismatchSuspectThreshold() {
        int threshold = liqMismatchSuspectThreshold;
        if (isTinyReplayMismatchInterval()) {
            threshold += REPLAY_SOFT_EXTRA_CONFIRMING_INTERVALS;
        } else if (isMediumReplayMismatchInterval()) {
            threshold += REPLAY_SOFT_MEDIUM_EXTRA_CONFIRMING_INTERVALS;
        } else if (isBurstReplayMismatchInterval()) {
            threshold += REPLAY_SOFT_BURST_EXTRA_CONFIRMING_INTERVALS;
        }
        int recentExtra = replayMismatchRecentSuspectExtraIntervals();
        if (recentExtra > 0) {
            replayRecentMismatchBurstMemoryApplied++;
            threshold += recentExtra;
        }
        threshold += replaySoftPostRecoveryExtraConfirmIntervals();
        threshold += replaySoftFamilyMemoryExtraConfirmIntervals(false);
        threshold += replayPostRecoverySoftExtraConfirmIntervals();
        threshold += replayRecentRecoverySoftExtraConfirmIntervals(false);
        return threshold;
    }

    private int replayMismatchRecentSuspectExtraIntervals() {
        if (hasReplaySoftHardFaultPressure()
                || intervalLiquidityMismatchCount <= 0
                || intervalLiquidityMismatchCount > REPLAY_SOFT_MISMATCH_BURST_COUNT_MAX
                || intervalMismatchMaxRemaining > REPLAY_SOFT_MISMATCH_BURST_REMAINING_MAX
                || replayRecentMismatchSuspectMemoryIntervalsRemaining <= 0
                || replayRecentMismatchSuspectBursts <= 0) {
            return 0;
        }
        return REPLAY_SOFT_MISMATCH_RECENT_SUSPECT_EXTRA_CONFIRMING_INTERVALS
                * Math.min(2, replayRecentMismatchSuspectBursts);
    }

    private void startReplayPostRecoveryCooldown() {
        if (!replayRecoveryConvergenceEnabled) {
            replayPostRecoveryCooldownIntervalsRemaining = 0;
            return;
        }
        replayPostRecoveryCooldownIntervalsRemaining = Math.max(
                replayPostRecoveryCooldownIntervalsRemaining,
                replayPostRecoveryCooldownIntervals);
    }

    private void startReplaySoftPostRecoveryCooldown() {
        int effectiveCooldownIntervals = effectiveReplaySoftPostRecoveryCooldownIntervals();
        if ((!replayOrphanRequiresConsecutiveIntervals && !replayLiquidityMismatchRequiresConsecutiveIntervals)
                || effectiveCooldownIntervals <= 0) {
            replaySoftCooldownIntervalsRemaining = 0;
            return;
        }
        replaySoftCooldownIntervalsRemaining = Math.max(
                replaySoftCooldownIntervalsRemaining,
                effectiveCooldownIntervals);
    }

    private void noteReplayPostRecoveryCooldownInterval(boolean anomalyObserved) {
        if (!replayRecoveryConvergenceEnabled || replayPostRecoveryCooldownIntervalsRemaining <= 0) {
            return;
        }
        if (anomalyObserved) {
            replayPostRecoveryCooldownApplied++;
            return;
        }
        replayPostRecoveryCooldownIntervalsRemaining--;
        if (replayPostRecoveryCooldownIntervalsRemaining == 0
                && !replayRecoveryAwaitingStableOk
                && !replayHardFaultAwaitingStableOk) {
            clearReplayRecentRecoveryBurstMemory();
        }
    }

    private void noteReplaySoftPostRecoveryCooldownInterval(boolean anomalyObserved) {
        if (replaySoftCooldownIntervalsRemaining <= 0) {
            return;
        }
        replaySoftPostRecoveryCooldownApplied++;
        if (anomalyObserved) {
            return;
        }
        replaySoftCooldownIntervalsRemaining--;
        if (replaySoftCooldownIntervalsRemaining == 0) {
            clearReplaySoftRecentRecoveryBurstMemory();
        }
    }

    private int replaySoftPostRecoveryExtraConfirmIntervals() {
        if (replaySoftCooldownIntervalsRemaining <= 0
                || (intervalOrphanActivityCount <= 0 && intervalLiquidityMismatchCount <= 0)) {
            return 0;
        }
        return REPLAY_POST_RECOVERY_SOFT_EXTRA_CONFIRM_INTERVALS;
    }

    private int effectiveReplaySoftPostRecoveryCooldownIntervals() {
        if (!replayRecoveryConvergenceEnabled) {
            return replaySoftPostRecoveryCooldownIntervals;
        }
        return Math.max(replaySoftPostRecoveryCooldownIntervals, replayRecoveryStableOkIntervals);
    }

    private boolean hasReplaySoftHardFaultPressure() {
        return intervalCrossedBookCount > 0
                || replayHardFaultAwaitingStableOk
                || replayHardFaultQuietIntervalsRemaining > 0
                || replayHardFaultBurstMemoryIntervalsRemaining > 0
                || replayRecentRecoverySawHardFaultBurst;
    }

    private int replaySoftFamilyMemoryExtraConfirmIntervals(boolean orphanFamily) {
        if (replaySoftCooldownIntervalsRemaining <= 0) {
            return 0;
        }
        boolean sameFamily = orphanFamily
                ? replaySoftRecentRecoverySawOrphanBurst
                : replaySoftRecentRecoverySawMismatchBurst;
        if (!sameFamily) {
            return 0;
        }
        replaySoftFamilyMemoryApplied++;
        if (isMixedReplaySoftInterval()
                || (orphanFamily && isEscalatedReplayOrphanInterval())
                || (!orphanFamily && isEscalatedReplayMismatchInterval())) {
            return REPLAY_RECOVERY_ESCALATED_BURST_EXTRA_CONFIRM_INTERVALS;
        }
        return REPLAY_RECOVERY_SAME_FAMILY_EXTRA_CONFIRM_INTERVALS;
    }

    private int replayPostRecoverySoftExtraConfirmIntervals() {
        return replayPostRecoveryCooldownIntervalsRemaining > 0
                ? REPLAY_POST_RECOVERY_SOFT_EXTRA_CONFIRM_INTERVALS
                : 0;
    }

    private int replayPostRecoveryHardFaultExtraConfirmIntervals() {
        return replayPostRecoveryCooldownIntervalsRemaining > 0
                ? REPLAY_POST_RECOVERY_HARD_FAULT_EXTRA_CONFIRM_INTERVALS
                : 0;
    }

    private int replayRecentRecoverySoftExtraConfirmIntervals(boolean orphanFamily) {
        if (!replayRecoveryConvergenceEnabled
                || (!replayRecoveryAwaitingStableOk && replayPostRecoveryCooldownIntervalsRemaining <= 0)) {
            return 0;
        }
        boolean sameFamily = orphanFamily
                ? replayRecentRecoverySawOrphanBurst
                : replayRecentRecoverySawMismatchBurst;
        if (!sameFamily) {
            return 0;
        }
        replayRecentRecoveryFamilyMemoryApplied++;
        replayRecoveryRecentBurstMemoryApplied++;
        if (isMixedReplaySoftInterval()
                || (orphanFamily && isEscalatedReplayOrphanInterval())
                || (!orphanFamily && isEscalatedReplayMismatchInterval())) {
            return REPLAY_RECOVERY_ESCALATED_BURST_EXTRA_CONFIRM_INTERVALS;
        }
        return REPLAY_RECOVERY_SAME_FAMILY_EXTRA_CONFIRM_INTERVALS;
    }

    private int replayRecentRecoveryHardFaultExtraConfirmIntervals() {
        if (!replayRecoveryConvergenceEnabled
                || (!replayHardFaultAwaitingStableOk && replayPostRecoveryCooldownIntervalsRemaining <= 0)
                || !replayRecentRecoverySawHardFaultBurst) {
            return 0;
        }
        replayRecentRecoveryFamilyMemoryApplied++;
        replayRecoveryRecentBurstMemoryApplied++;
        return intervalCrossedBookCount >= REPLAY_HARD_FAULT_INTERVAL_BURST_COUNT
                ? 0
                : REPLAY_POST_RECOVERY_HARD_FAULT_EXTRA_CONFIRM_INTERVALS;
    }

    private void retainReplayRecentRecoverySoftBurstMemory(boolean orphanObserved, boolean mismatchObserved) {
        if (orphanObserved) {
            replayRecentRecoverySawOrphanBurst = true;
        }
        if (mismatchObserved) {
            replayRecentRecoverySawMismatchBurst = true;
        }
    }

    private void promoteReplayResyncBurstMemoryToRecentRecovery() {
        replayRecentRecoverySawOrphanBurst = replayCurrentResyncObservedOrphanIntervals > 0
                || replayCurrentResyncObservedMixedSoftIntervals > 0;
        replayRecentRecoverySawMismatchBurst = replayCurrentResyncObservedMismatchIntervals > 0
                || replayCurrentResyncObservedMixedSoftIntervals > 0;
        replayRecentRecoverySawHardFaultBurst = replayCurrentResyncObservedCrossedBookIntervals > 0;
        clearReplayCurrentResyncObservationMemory();
    }

    private void promoteReplaySoftSuspectMemoryToRecentRecovery(boolean orphanBurst, boolean mismatchBurst) {
        replaySoftRecentRecoverySawOrphanBurst = orphanBurst;
        replaySoftRecentRecoverySawMismatchBurst = mismatchBurst;
    }

    private void clearReplayRecentRecoveryBurstMemory() {
        replayRecentRecoverySawOrphanBurst = false;
        replayRecentRecoverySawMismatchBurst = false;
        replayRecentRecoverySawHardFaultBurst = false;
    }

    private void clearReplaySoftRecentRecoveryBurstMemory() {
        replaySoftRecentRecoverySawOrphanBurst = false;
        replaySoftRecentRecoverySawMismatchBurst = false;
    }

    private void clearReplayCurrentSoftSuspectMemory() {
        replayCurrentSoftSuspectSawOrphanBurst = false;
        replayCurrentSoftSuspectSawMismatchBurst = false;
    }

    private void clearReplayCurrentResyncObservationMemory() {
        replayCurrentResyncObservedOrphanIntervals = 0;
        replayCurrentResyncObservedMismatchIntervals = 0;
        replayCurrentResyncObservedMixedSoftIntervals = 0;
        replayCurrentResyncObservedCrossedBookIntervals = 0;
    }

    private void resetRecoveredIntegrityCarry() {
        errorBudget.reset();
        orphanBudget.reset();
        liqMismatchBudget.reset();
        lastIntervalOrphanActivityCount = 0;
        lastIntervalLiquidityMismatchCount = 0;
        lastIntervalMismatchMaxRemaining = 0;
        lastIntervalMismatchPriceTick = Integer.MIN_VALUE;
        priorIntervalOrphanActivityCount = 0;
        priorIntervalLiquidityMismatchCount = 0;
        priorIntervalMismatchMaxRemaining = 0;
        priorIntervalMismatchPriceTick = Integer.MIN_VALUE;
        intervalHadOrphanUpdate = false;
        intervalOrphanActivityCount = 0;
        intervalLiquidityMismatchCount = 0;
        intervalMismatchMaxRemaining = 0;
        intervalMismatchPriceTick = Integer.MIN_VALUE;
        intervalCrossedBookCount = 0;
    }

    private boolean isTinyReplayOrphanInterval() {
        return !hasReplaySoftHardFaultPressure()
                && intervalOrphanActivityCount <= REPLAY_SOFT_ORPHAN_TINY_MAX;
    }

    private boolean isMediumReplayOrphanInterval() {
        return !hasReplaySoftHardFaultPressure()
                && intervalOrphanActivityCount <= REPLAY_SOFT_ORPHAN_MEDIUM_MAX;
    }

    private boolean isBurstReplayOrphanInterval() {
        return !hasReplaySoftHardFaultPressure()
                && intervalOrphanActivityCount > REPLAY_SOFT_ORPHAN_MEDIUM_MAX
                && intervalOrphanActivityCount <= REPLAY_SOFT_ORPHAN_BURST_MAX
                && priorIntervalOrphanActivityCount > 0
                && priorIntervalOrphanActivityCount <= REPLAY_SOFT_ORPHAN_BURST_MAX;
    }

    private boolean isDenseReplayOrphanInterval() {
        return !hasReplaySoftHardFaultPressure()
                && intervalOrphanActivityCount > REPLAY_SOFT_ORPHAN_BURST_MAX
                && intervalOrphanActivityCount <= REPLAY_SOFT_ORPHAN_DENSE_MAX;
    }

    private boolean isStormReplayOrphanInterval() {
        return !hasReplaySoftHardFaultPressure()
                && intervalOrphanActivityCount > REPLAY_SOFT_ORPHAN_DENSE_MAX;
    }

    private boolean isEscalatedReplayOrphanInterval() {
        return isDenseReplayOrphanInterval() || isStormReplayOrphanInterval();
    }

    private boolean isTinyReplayMismatchInterval() {
        return !hasReplaySoftHardFaultPressure()
                && intervalLiquidityMismatchCount <= REPLAY_SOFT_MISMATCH_TINY_COUNT_MAX
                && intervalMismatchMaxRemaining <= REPLAY_SOFT_MISMATCH_TINY_REMAINING_MAX;
    }

    private boolean isMediumReplayMismatchInterval() {
        return !hasReplaySoftHardFaultPressure()
                && intervalLiquidityMismatchCount <= REPLAY_SOFT_MISMATCH_MEDIUM_COUNT_MAX
                && intervalMismatchMaxRemaining <= REPLAY_SOFT_MISMATCH_MEDIUM_REMAINING_MAX;
    }

    private boolean isBurstReplayMismatchInterval() {
        return !hasReplaySoftHardFaultPressure()
                && intervalLiquidityMismatchCount > REPLAY_SOFT_MISMATCH_MEDIUM_COUNT_MAX
                && intervalLiquidityMismatchCount <= REPLAY_SOFT_MISMATCH_BURST_COUNT_MAX
                && intervalMismatchMaxRemaining <= REPLAY_SOFT_MISMATCH_BURST_REMAINING_MAX
                && priorIntervalLiquidityMismatchCount > 0
                && priorIntervalLiquidityMismatchCount <= REPLAY_SOFT_MISMATCH_BURST_COUNT_MAX
                && priorIntervalMismatchMaxRemaining <= REPLAY_SOFT_MISMATCH_BURST_REMAINING_MAX
                && intervalMismatchPriceTick != Integer.MIN_VALUE
                && intervalMismatchPriceTick == priorIntervalMismatchPriceTick;
    }

    private boolean isEscalatedReplayMismatchInterval() {
        return !hasReplaySoftHardFaultPressure()
                && (intervalLiquidityMismatchCount > REPLAY_SOFT_MISMATCH_BURST_COUNT_MAX
                || intervalMismatchMaxRemaining > REPLAY_SOFT_MISMATCH_BURST_REMAINING_MAX);
    }

    private boolean isMixedReplaySoftInterval() {
        return intervalOrphanActivityCount > 0 && intervalLiquidityMismatchCount > 0;
    }

    public void beginResync() {
        autoRebuildEligibilityReason = Reason.NONE;
        replayRecoveryAwaitingStableOk = false;
        resyncController.begin();
        transition(State.RESYNC);
    }

    public void resyncComplete(boolean ok, long nowNs) {
        resyncController.complete();
        if (ok) {
            transitionToOkWithHoldoff(nowNs);
        } else {
            transition(State.DIRTY);
        }
    }
    
    /** @deprecated Use resyncComplete(boolean, long) for proper holdoff timing */
    @Deprecated
    public void resyncComplete(boolean ok) {
        resyncComplete(ok, resolveNowNs());
    }

    public boolean isResyncActive() {
        return resyncController.isActive();
    }

    public boolean isSnapshotRequested() {
        return resyncController.isSnapshotRequested();
    }

    public void markSnapshotRequested() {
        resyncController.markSnapshotRequested();
    }

    public void onSnapshotStart() {
        resyncController.onSnapshotStart();
    }

    /**
     * Called when CONTROL_RESYNC(SNAPSHOT_END) is received (live or replay).
     * In replay/recovery mode Bookmap may not provide a full snapshot payload; this method
     * forces RESYNC → OK so the FSM unblocks and allows new entries after holdoff.
     */
    public void onSnapshotEnd(long nowNs) {
        resyncController.onSnapshotEnd();
        if (state == State.RESYNC) {
            System.out.println("[DataIntegrityFSM] SNAPSHOT_END received. Forcing state RESYNC -> OK (Replay/Recovery Mode).");
            resyncController.complete();
            transitionToOkWithHoldoff(nowNs);
        }
    }

    /** @deprecated Use {@link #onSnapshotEnd(long)} for proper holdoff timing and force RESYNC→OK in replay. */
    @Deprecated
    public void onSnapshotEnd() {
        onSnapshotEnd(resolveNowNs());
    }

    private boolean shouldDeferReplayResyncRecovery() {
        if (!replayRecoveryConvergenceEnabled) {
            return false;
        }
        boolean orphanObserved = intervalOrphanActivityCount > 0;
        boolean mismatchObserved = intervalLiquidityMismatchCount > 0;
        boolean crossedObserved = intervalCrossedBookCount > 0;
        if (!orphanObserved && !mismatchObserved && !crossedObserved) {
            return false;
        }
        replayResyncRecoveryDeferredIntervals++;
        if (orphanObserved && mismatchObserved) {
            replayResyncObservedMixedSoftIntervals++;
            replayCurrentResyncObservedMixedSoftIntervals++;
        } else if (orphanObserved) {
            replayResyncObservedOrphanIntervals++;
            replayCurrentResyncObservedOrphanIntervals++;
        } else if (mismatchObserved) {
            replayResyncObservedMismatchIntervals++;
            replayCurrentResyncObservedMismatchIntervals++;
        }
        if (crossedObserved) {
            replayResyncObservedCrossedBookIntervals++;
            replayCurrentResyncObservedCrossedBookIntervals++;
        }
        return true;
    }

    private void clearReplayIntervalObservations() {
        intervalMismatchMaxRemaining = 0;
        intervalLiquidityMismatchCount = 0;
        intervalMismatchPriceTick = Integer.MIN_VALUE;
        intervalHadOrphanUpdate = false;
        intervalOrphanActivityCount = 0;
        intervalCrossedBookCount = 0;
    }

    private long resolveNowNs() {
        return clockNs != null ? clockNs.getAsLong() : 0L;
    }

    private long holdoffRemainingNs(long nowNs) {
        if (!inHoldoff || okEnteredNs <= 0L) {
            return 0L;
        }
        long effectiveNowNs = nowNs > 0L ? nowNs : resolveNowNs();
        if (effectiveNowNs <= 0L) {
            return 1L;
        }
        long remainingNs = HOLDOFF_NS - (effectiveNowNs - okEnteredNs);
        return Math.max(0L, remainingNs);
    }

    public boolean isSnapshotInProgress() {
        return resyncController.isSnapshotInProgress();
    }

    /**
     * Replay-only (v12.2-BL): when true, ORPHAN_UPDATE and LIQUIDITY_MISMATCH do not
     * cause state transitions (counters still increment). Set by Engine during replay rebuild.
     */
    public void setReplayRebuildInProgress(boolean inProgress) {
        this.replayRebuildInProgress = inProgress;
    }

    public void setLiquidityMismatchSuspectThreshold(int threshold) {
        this.liqMismatchSuspectThreshold = Math.max(1, threshold);
    }

    public void setReplayLiquidityMismatchRequiresConsecutiveIntervals(boolean enabled) {
        this.replayLiquidityMismatchRequiresConsecutiveIntervals = enabled;
        if (!enabled) {
            mismatchDirtyIntervals = 0;
            intervalLiquidityMismatchCount = 0;
            priorIntervalLiquidityMismatchCount = 0;
            priorIntervalMismatchMaxRemaining = 0;
            priorIntervalMismatchPriceTick = Integer.MIN_VALUE;
            replayRecentMismatchSuspectBursts = 0;
            replayRecentMismatchSuspectMemoryIntervalsRemaining = 0;
        }
    }

    public void setReplayOrphanRequiresConsecutiveIntervals(boolean enabled) {
        this.replayOrphanRequiresConsecutiveIntervals = enabled;
        if (!enabled) {
            orphanDirtyIntervals = 0;
            intervalHadOrphanUpdate = false;
            intervalOrphanActivityCount = 0;
            priorIntervalOrphanActivityCount = 0;
            replayRecentOrphanSuspectBursts = 0;
            replayRecentOrphanSuspectMemoryIntervalsRemaining = 0;
            replayRecentMismatchSuspectBursts = 0;
            replayRecentMismatchSuspectMemoryIntervalsRemaining = 0;
        }
    }

    public boolean isReplayRebuildInProgress() {
        return replayRebuildInProgress;
    }

    /** Optional: called when orphan/mismatch occurs during replay rebuild (telemetry only). */
    public void setReplayRebuildCallback(ReplayRebuildCallback callback) {
        this.replayRebuildCallback = callback;
    }

    public Reason lastReason() {
        return lastReason;
    }

    public int mismatchCount() {
        return invariants.mismatchCount();
    }

    public int orphanCount() {
        return orphanCount;
    }

    public int orphanUpsertCount() {
        return orphanUpsertCount;
    }

    public int timestampJitterCount() {
        return timestampJitterCount;
    }

    public int seqGapCount() {
        return seqGapCount;
    }

    public int overflowCount() {
        return overflowCount;
    }

    public int negativeSizeCount() {
        return negativeSizeCount;
    }

    public int liquidityMismatchCount() {
        return liquidityMismatchCount;
    }

    public long replayTinyOrphanIntervalsIgnored() {
        return replayTinyOrphanIntervalsIgnored;
    }

    public long replayTinyMismatchIntervalsIgnored() {
        return replayTinyMismatchIntervalsIgnored;
    }

    public long replayMediumOrphanIntervalsIgnored() {
        return replayMediumOrphanIntervalsIgnored;
    }

    public long replayMediumMismatchIntervalsIgnored() {
        return replayMediumMismatchIntervalsIgnored;
    }

    public long replayBurstOrphanIntervalsIgnored() {
        return replayBurstOrphanIntervalsIgnored;
    }

    public long replayBurstMismatchIntervalsIgnored() {
        return replayBurstMismatchIntervalsIgnored;
    }

    public long replayRecentOrphanBurstMemoryApplied() {
        return replayRecentOrphanBurstMemoryApplied;
    }

    public long replayRecentMismatchBurstMemoryApplied() {
        return replayRecentMismatchBurstMemoryApplied;
    }

    public long suspectTransitionsOrphanUpdate() {
        return suspectTransitionsOrphanUpdate;
    }

    public long suspectTransitionsLiquidityMismatch() {
        return suspectTransitionsLiquidityMismatch;
    }

    public long replaySoftFastRecoverableSuspects() {
        return replaySoftFastRecoverableSuspects;
    }

    public long replaySoftFastRecoveries() {
        return replaySoftFastRecoveries;
    }

    public long replayRecoveryStableOkWindows() {
        return replayRecoveryStableOkWindows;
    }

    public long replayRecoveryFailures() {
        return replayRecoveryFailures;
    }

    public long replayRecoveryRecentBurstMemoryApplied() {
        return replayRecoveryRecentBurstMemoryApplied;
    }

    public long replayPostRebuildQuietSuppressions() {
        return replayPostRebuildQuietSuppressions;
    }

    public long replayPostRecoveryCooldownApplied() {
        return replayPostRecoveryCooldownApplied;
    }

    public long replayRecentRecoveryFamilyMemoryApplied() {
        return replayRecentRecoveryFamilyMemoryApplied;
    }

    public long replaySoftPostRecoveryCooldownApplied() {
        return replaySoftPostRecoveryCooldownApplied;
    }

    public long replaySoftFamilyMemoryApplied() {
        return replaySoftFamilyMemoryApplied;
    }

    public long replayHardFaultObserved() {
        return replayHardFaultObserved;
    }

    public long replayHardFaultSuppressedQuietWindow() {
        return replayHardFaultSuppressedQuietWindow;
    }

    public long replayHardFaultSuppressedBurstMemory() {
        return replayHardFaultSuppressedBurstMemory;
    }

    public long replayHardFaultRecoveryFailures() {
        return replayHardFaultRecoveryFailures;
    }

    public long replayHardFaultWatchIntervals() {
        return replayHardFaultWatchIntervals;
    }

    public long replayHardFaultStateDowngrades() {
        return replayHardFaultStateDowngrades;
    }

    public long replayStableOkWindowsAfterHardFault() {
        return replayStableOkWindowsAfterHardFault;
    }

    public Reason lastRecoveryFailureReason() {
        return lastRecoveryFailureReason;
    }

    public Reason lastHardFaultRecoveryFailureReason() {
        return lastHardFaultRecoveryFailureReason;
    }

    public Reason autoRebuildEligibilityReason() {
        return autoRebuildEligibilityReason;
    }

    public long replayResyncRecoveryDeferredIntervals() {
        return replayResyncRecoveryDeferredIntervals;
    }

    public long replayResyncObservedOrphanIntervals() {
        return replayResyncObservedOrphanIntervals;
    }

    public long replayResyncObservedMismatchIntervals() {
        return replayResyncObservedMismatchIntervals;
    }

    public long replayResyncObservedMixedSoftIntervals() {
        return replayResyncObservedMixedSoftIntervals;
    }

    public long replayResyncObservedCrossedBookIntervals() {
        return replayResyncObservedCrossedBookIntervals;
    }

    public int replayPostRecoveryCooldownIntervalsRemaining() {
        return replayPostRecoveryCooldownIntervalsRemaining;
    }

    public int replaySoftCooldownIntervalsRemaining() {
        return replaySoftCooldownIntervalsRemaining;
    }

    public long stateTransitionCount() {
        return stateTransitionCount;
    }

    public long okToSuspectTransitions() {
        return okToSuspectTransitions;
    }

    public long suspectToDirtyTransitions() {
        return suspectToDirtyTransitions;
    }

    public long dirtyToResyncTransitions() {
        return dirtyToResyncTransitions;
    }

    public long resyncToOkTransitions() {
        return resyncToOkTransitions;
    }

    public long suspectToOkTransitions() {
        return suspectToOkTransitions;
    }

    public int lastIntervalOrphanActivityCount() {
        return lastIntervalOrphanActivityCount;
    }

    public int lastIntervalLiquidityMismatchCount() {
        return lastIntervalLiquidityMismatchCount;
    }

    public int lastIntervalMismatchMaxRemaining() {
        return lastIntervalMismatchMaxRemaining;
    }

    public int lastIntervalMismatchPriceTick() {
        return lastIntervalMismatchPriceTick;
    }

    public int crossedCount() {
        return invariants.crossedCount();
    }

    public int crossedTotalCount() {
        return crossedTotalCount;
    }

    /**
     * Returns total count of soft anomalies (budget-consuming, non-critical).
     */
    public long softAnomalyCount() {
        return errorBudget.softAnomalyCount() 
            + orphanBudget.softAnomalyCount() 
            + liqMismatchBudget.softAnomalyCount();
    }

    /**
     * Returns total count of hard anomalies (immediate DIRTY triggers).
     */
    public long hardAnomalyCount() {
        return errorBudget.hardAnomalyCount();
    }

    /**
     * Returns remaining tokens in the main error budget.
     */
    public int errorBudgetRemaining() {
        return errorBudget.remaining();
    }

    /**
     * Returns remaining tokens in the orphan budget.
     */
    public int orphanBudgetRemaining() {
        return orphanBudget.remaining();
    }

    /**
     * Returns remaining tokens in the liquidity mismatch budget.
     */
    public int liqMismatchBudgetRemaining() {
        return liqMismatchBudget.remaining();
    }

    public String debugState() {
        StringBuilder sb = new StringBuilder(200);
        sb.append("state=").append(state)
                .append(" lastReason=").append(lastReason)
                .append(" inHoldoff=").append(inHoldoff)
                .append(" softAnomalies=").append(softAnomalyCount())
                .append(" hardAnomalies=").append(hardAnomalyCount())
                .append(" mismatchCount=").append(invariants.mismatchCount())
                .append(" mismatchDirtyIntervals=").append(mismatchDirtyIntervals)
                .append(" orphanDirtyIntervals=").append(orphanDirtyIntervals)
                .append(" intervalLiquidityMismatchCount=").append(intervalLiquidityMismatchCount)
                .append(" intervalMismatchPriceTick=").append(intervalMismatchPriceTick)
                .append(" intervalMismatchMaxRemaining=").append(intervalMismatchMaxRemaining)
                .append(" lastDirtyMismatchPriceTick=").append(lastDirtyMismatchPriceTick)
                .append(" intervalHadOrphanUpdate=").append(intervalHadOrphanUpdate)
                .append(" intervalOrphanActivityCount=").append(intervalOrphanActivityCount)
                .append(" lastIntervalOrphanActivityCount=").append(lastIntervalOrphanActivityCount)
                .append(" lastIntervalLiquidityMismatchCount=").append(lastIntervalLiquidityMismatchCount)
                .append(" lastIntervalMismatchMaxRemaining=").append(lastIntervalMismatchMaxRemaining)
                .append(" lastIntervalMismatchPriceTick=").append(lastIntervalMismatchPriceTick)
                .append(" replayTinyOrphanIntervalsIgnored=").append(replayTinyOrphanIntervalsIgnored)
                .append(" replayTinyMismatchIntervalsIgnored=").append(replayTinyMismatchIntervalsIgnored)
                .append(" replayMediumOrphanIntervalsIgnored=").append(replayMediumOrphanIntervalsIgnored)
                .append(" replayMediumMismatchIntervalsIgnored=").append(replayMediumMismatchIntervalsIgnored)
                .append(" replayBurstOrphanIntervalsIgnored=").append(replayBurstOrphanIntervalsIgnored)
                .append(" replayBurstMismatchIntervalsIgnored=").append(replayBurstMismatchIntervalsIgnored)
                .append(" replayRecentOrphanBurstMemoryApplied=").append(replayRecentOrphanBurstMemoryApplied)
                .append(" replayRecentMismatchBurstMemoryApplied=").append(replayRecentMismatchBurstMemoryApplied)
                .append(" suspectTransitionsOrphanUpdate=").append(suspectTransitionsOrphanUpdate)
                .append(" suspectTransitionsLiquidityMismatch=").append(suspectTransitionsLiquidityMismatch)
                .append(" replaySoftFastRecoverableSuspects=").append(replaySoftFastRecoverableSuspects)
                .append(" replaySoftFastRecoveries=").append(replaySoftFastRecoveries)
                .append(" replayRecoveryStableOkWindows=").append(replayRecoveryStableOkWindows)
                .append(" replayRecoveryFailures=").append(replayRecoveryFailures)
                .append(" replayRecoveryRecentBurstMemoryApplied=").append(replayRecoveryRecentBurstMemoryApplied)
                .append(" replayPostRebuildQuietSuppressions=").append(replayPostRebuildQuietSuppressions)
                .append(" replayPostRecoveryCooldownApplied=").append(replayPostRecoveryCooldownApplied)
                .append(" replayRecentRecoveryFamilyMemoryApplied=").append(replayRecentRecoveryFamilyMemoryApplied)
                .append(" replayPostRecoveryCooldownIntervalsRemaining=").append(replayPostRecoveryCooldownIntervalsRemaining)
                .append(" replaySoftPostRecoveryCooldownApplied=").append(replaySoftPostRecoveryCooldownApplied)
                .append(" replaySoftFamilyMemoryApplied=").append(replaySoftFamilyMemoryApplied)
                .append(" replaySoftCooldownIntervalsRemaining=").append(replaySoftCooldownIntervalsRemaining)
                .append(" replayHardFaultObserved=").append(replayHardFaultObserved)
                .append(" replayHardFaultWatchIntervals=").append(replayHardFaultWatchIntervals)
                .append(" replayHardFaultSuppressedQuietWindow=").append(replayHardFaultSuppressedQuietWindow)
                .append(" replayHardFaultSuppressedBurstMemory=").append(replayHardFaultSuppressedBurstMemory)
                .append(" replayHardFaultRecoveryFailures=").append(replayHardFaultRecoveryFailures)
                .append(" replayHardFaultStateDowngrades=").append(replayHardFaultStateDowngrades)
                .append(" replayStableOkWindowsAfterHardFault=").append(replayStableOkWindowsAfterHardFault)
                .append(" replayResyncRecoveryDeferredIntervals=").append(replayResyncRecoveryDeferredIntervals)
                .append(" replayResyncObservedOrphanIntervals=").append(replayResyncObservedOrphanIntervals)
                .append(" replayResyncObservedMismatchIntervals=").append(replayResyncObservedMismatchIntervals)
                .append(" replayResyncObservedMixedSoftIntervals=").append(replayResyncObservedMixedSoftIntervals)
                .append(" replayResyncObservedCrossedBookIntervals=").append(replayResyncObservedCrossedBookIntervals)
                .append(" replayRecentRecoverySawOrphanBurst=").append(replayRecentRecoverySawOrphanBurst)
                .append(" replayRecentRecoverySawMismatchBurst=").append(replayRecentRecoverySawMismatchBurst)
                .append(" replayRecentRecoverySawHardFaultBurst=").append(replayRecentRecoverySawHardFaultBurst)
                .append(" replayRecoveryAwaitingStableOk=").append(replayRecoveryAwaitingStableOk)
                .append(" replayRecoveryQuietIntervalsRemaining=").append(replayRecoveryQuietIntervalsRemaining)
                .append(" replayRecoveryStableOkIntervalStreak=").append(replayRecoveryStableOkIntervalStreak)
                .append(" replayRecoveryIntervalsSinceRebuild=").append(replayRecoveryIntervalsSinceRebuild)
                .append(" lastRecoveryFailureReason=").append(lastRecoveryFailureReason)
                .append(" lastHardFaultRecoveryFailureReason=").append(lastHardFaultRecoveryFailureReason)
                .append(" autoRebuildEligibilityReason=").append(autoRebuildEligibilityReason)
                .append(" replaySoftSuspectFastRecoverable=").append(replaySoftSuspectFastRecoverable)
                .append(" suspectIntervalHadSoftActivity=").append(suspectIntervalHadSoftActivity)
                .append(" orphanCount=").append(orphanCount)
                .append(" orphanUpsertCount=").append(orphanUpsertCount)
                .append(" crossedCount=").append(invariants.crossedCount())
                .append(" timestampJitterCount=").append(timestampJitterCount)
                .append(" stateTransitionCount=").append(stateTransitionCount)
                .append(" okToSuspectTransitions=").append(okToSuspectTransitions)
                .append(" suspectToDirtyTransitions=").append(suspectToDirtyTransitions)
                .append(" dirtyToResyncTransitions=").append(dirtyToResyncTransitions)
                .append(" resyncToOkTransitions=").append(resyncToOkTransitions)
                .append(" suspectToOkTransitions=").append(suspectToOkTransitions)
                .append(" snapshotRequested=").append(resyncController.isSnapshotRequested())
                .append(" snapshotInProgress=").append(resyncController.isSnapshotInProgress());
        return sb.toString();
    }
    
    /**
     * Returns the state we recovered from when entering OK (for logging).
     */
    public State recoveredFromState() {
        return recoveredFromState;
    }

    private void transition(State next) {
        if (next == state) {
            return;
        }
        State priorState = state;
        stateTransitionCount++;
        if (priorState == State.OK && next == State.SUSPECT) {
            okToSuspectTransitions++;
        } else if (priorState == State.SUSPECT && next == State.DIRTY) {
            suspectToDirtyTransitions++;
        } else if (priorState == State.DIRTY && next == State.RESYNC) {
            dirtyToResyncTransitions++;
        } else if (priorState == State.RESYNC && next == State.OK) {
            resyncToOkTransitions++;
        } else if (priorState == State.SUSPECT && next == State.OK) {
            suspectToOkTransitions++;
        }
        if (next == State.DIRTY) {
            if (replayRecoveryConvergenceEnabled) {
                if (lastReason == Reason.ORPHAN_UPDATE) {
                    lastReason = Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST;
                    lastRecoveryFailureReason = lastReason;
                    autoRebuildEligibilityReason = lastReason;
                    replayRecoveryFailures++;
                } else if (lastReason == Reason.LIQUIDITY_MISMATCH) {
                    lastReason = Reason.RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST;
                    lastRecoveryFailureReason = lastReason;
                    autoRebuildEligibilityReason = lastReason;
                    replayRecoveryFailures++;
                } else if (lastReason == Reason.CROSSED_BOOK && replayHardFaultAwaitingStableOk) {
                    lastReason = Reason.RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD;
                    lastRecoveryFailureReason = lastReason;
                    lastHardFaultRecoveryFailureReason = lastReason;
                    autoRebuildEligibilityReason = lastReason;
                    replayRecoveryFailures++;
                    replayHardFaultRecoveryFailures++;
                } else if (lastReason.isValidAutoRebuildReason()) {
                    autoRebuildEligibilityReason = lastReason;
                }
            } else if (lastReason.isValidAutoRebuildReason()) {
                autoRebuildEligibilityReason = lastReason;
            }
        }
        // Clear holdoff when leaving OK state
        if (state == State.OK && next != State.OK) {
            inHoldoff = false;
            okEnteredNs = -1L;
            recoveredFromState = null;
        }
        if (state == State.SUSPECT && next == State.OK) {
            invariants.resetCrossed();
            invariants.resetMismatch();
            mismatchDirtyIntervals = 0;
            intervalMismatchMaxRemaining = 0;
            intervalLiquidityMismatchCount = 0;
            intervalMismatchPriceTick = Integer.MIN_VALUE;
            lastDirtyMismatchPriceTick = Integer.MIN_VALUE;
            priorIntervalLiquidityMismatchCount = 0;
            priorIntervalMismatchMaxRemaining = 0;
            priorIntervalMismatchPriceTick = Integer.MIN_VALUE;
            orphanDirtyIntervals = 0;
            intervalHadOrphanUpdate = false;
            intervalOrphanActivityCount = 0;
            priorIntervalOrphanActivityCount = 0;
            errorBudget.reset();
            orphanBudget.reset();
            liqMismatchBudget.reset();
            cleanIntervals = 0;
            suspectEnteredNs = 0L;
        }
        if (next == State.SUSPECT) {
            if (state == State.OK) {
                replayCurrentSoftSuspectSawOrphanBurst = intervalHadOrphanUpdate;
                replayCurrentSoftSuspectSawMismatchBurst =
                        intervalLiquidityMismatchCount > 0 || invariants.mismatchCount() > 0;
                if (lastReason == Reason.ORPHAN_UPDATE) {
                    suspectTransitionsOrphanUpdate++;
                    if (replayOrphanRequiresConsecutiveIntervals) {
                        replayRecentOrphanSuspectBursts = Math.min(2, replayRecentOrphanSuspectBursts + 1);
                        replayRecentOrphanSuspectMemoryIntervalsRemaining =
                                REPLAY_SOFT_ORPHAN_RECENT_SUSPECT_MEMORY_INTERVALS;
                    }
                } else if (lastReason == Reason.LIQUIDITY_MISMATCH) {
                    suspectTransitionsLiquidityMismatch++;
                    if (replayLiquidityMismatchRequiresConsecutiveIntervals) {
                        replayRecentMismatchSuspectBursts = Math.min(2, replayRecentMismatchSuspectBursts + 1);
                        replayRecentMismatchSuspectMemoryIntervalsRemaining =
                                REPLAY_SOFT_MISMATCH_RECENT_SUSPECT_MEMORY_INTERVALS;
                    }
                }
                replaySoftSuspectFastRecoverable = isReplaySoftRecoverableSuspect();
                if (replaySoftSuspectFastRecoverable) {
                    replaySoftFastRecoverableSuspects++;
                    suspectIntervalHadSoftActivity = true;
                } else {
                    suspectIntervalHadSoftActivity = false;
                }
            }
            if (!errorBudget.consume()) {
                state = State.DIRTY;
                cleanIntervals = 0;
                suspectEnteredNs = -1L;
                replaySoftSuspectFastRecoverable = false;
                suspectIntervalHadSoftActivity = false;
                return;
            }
            suspectEnteredNs = -1L;
            cleanIntervals = 0;
        }
        state = next;
        cleanIntervals = 0;
        if (next != State.SUSPECT) {
            invariants.resetCrossed();
            invariants.resetMismatch();
            mismatchDirtyIntervals = 0;
            intervalMismatchMaxRemaining = 0;
            intervalLiquidityMismatchCount = 0;
            intervalMismatchPriceTick = Integer.MIN_VALUE;
            lastDirtyMismatchPriceTick = Integer.MIN_VALUE;
            priorIntervalLiquidityMismatchCount = 0;
            priorIntervalMismatchMaxRemaining = 0;
            priorIntervalMismatchPriceTick = Integer.MIN_VALUE;
            orphanDirtyIntervals = 0;
            intervalHadOrphanUpdate = false;
            intervalOrphanActivityCount = 0;
            priorIntervalOrphanActivityCount = 0;
            suspectEnteredNs = -1L;
            replaySoftSuspectFastRecoverable = false;
            suspectIntervalHadSoftActivity = false;
        }
        if (next == State.DIRTY || next == State.RESYNC) {
            replayRecentOrphanSuspectBursts = 0;
            replayRecentOrphanSuspectMemoryIntervalsRemaining = 0;
            replayRecentMismatchSuspectBursts = 0;
            replayRecentMismatchSuspectMemoryIntervalsRemaining = 0;
            replayRecoveryAwaitingStableOk = false;
            replayRecoveryQuietIntervalsRemaining = 0;
            replayRecoveryStableOkIntervalStreak = 0;
            replayRecoveryIntervalsSinceRebuild = 0;
            replayRecoveryPersistentOrphanIntervals = 0;
            replayRecoveryPersistentMismatchIntervals = 0;
            replayHardFaultAwaitingStableOk = false;
            replayHardFaultQuietIntervalsRemaining = 0;
            replayHardFaultStableOkIntervalStreak = 0;
            replayHardFaultIntervalsSinceRebuild = 0;
            replayHardFaultPersistentCrossedBookIntervals = 0;
            replayHardFaultBurstMemoryIntervalsRemaining = 0;
            replayHardFaultDirtyIntervals = 0;
            intervalCrossedBookCount = 0;
            clearReplayRecentRecoveryBurstMemory();
            clearReplaySoftRecentRecoveryBurstMemory();
            clearReplayCurrentSoftSuspectMemory();
            replaySoftCooldownIntervalsRemaining = 0;
            clearReplayCurrentResyncObservationMemory();
        }
    }

    private boolean isReplaySoftRecoverableSuspect() {
        if (!replayRecoveryConvergenceEnabled || hasReplaySoftHardFaultPressure()) {
            return false;
        }
        boolean orphanFamily = lastReason == Reason.ORPHAN_UPDATE || replayCurrentSoftSuspectSawOrphanBurst;
        boolean mismatchFamily = lastReason == Reason.LIQUIDITY_MISMATCH || replayCurrentSoftSuspectSawMismatchBurst;
        if (orphanFamily && mismatchFamily) {
            return replayOrphanRequiresConsecutiveIntervals
                    && replayLiquidityMismatchRequiresConsecutiveIntervals
                    && intervalOrphanActivityCount > 0
                    && intervalOrphanActivityCount <= REPLAY_SOFT_ORPHAN_BURST_MAX
                    && intervalLiquidityMismatchCount > 0
                    && intervalLiquidityMismatchCount <= REPLAY_SOFT_MISMATCH_BURST_COUNT_MAX
                    && intervalMismatchMaxRemaining <= REPLAY_SOFT_MISMATCH_BURST_REMAINING_MAX;
        }
        if (orphanFamily) {
            return replayOrphanRequiresConsecutiveIntervals
                    && intervalOrphanActivityCount > 0
                    && intervalOrphanActivityCount <= REPLAY_SOFT_ORPHAN_BURST_MAX;
        }
        if (mismatchFamily) {
            return replayLiquidityMismatchRequiresConsecutiveIntervals
                    && intervalLiquidityMismatchCount > 0
                    && intervalLiquidityMismatchCount <= REPLAY_SOFT_MISMATCH_BURST_COUNT_MAX
                    && intervalMismatchMaxRemaining <= REPLAY_SOFT_MISMATCH_BURST_REMAINING_MAX;
        }
        return false;
    }

}
