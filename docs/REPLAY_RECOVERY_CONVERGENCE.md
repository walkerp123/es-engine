# ASD v12.2-BL.3 Replay Recovery Convergence

## Purpose
This document defines how replay integrity recovery is allowed to converge after a rebuild without falling back into unbounded rebuild loops.

It complements:
- [REPLAY_REBUILD_GOVERNOR.md](/Users/harshith/Bookmap/es-engine/docs/REPLAY_REBUILD_GOVERNOR.md)
- [CONTROL_PLANE_STARTUP_STATE_MACHINE.md](/Users/harshith/Bookmap/es-engine/docs/CONTROL_PLANE_STARTUP_STATE_MACHINE.md)

## Core Rule
Replay anomalies are information first and rebuild triggers second.

That means replay orphan/mismatch chatter is split into two layers:
- anomaly observation/counting
- rebuild eligibility

Raw `ORPHAN_UPDATE` or `LIQUIDITY_MISMATCH` activity may still be counted, logged, and surfaced in telemetry.
It does not automatically become a new effective rebuild request after a recent rebuild.

The same rule now applies to replay crossed-book chatter outside the hard-fault recovery window:
- raw `CROSSED_BOOK` is still counted
- a single transient touch is watch-only
- replay only downgrades `OK -> SUSPECT` after bounded persistence or a dense same-interval burst

## Post-Rebuild Recovery Window
After replay recovery reaches `RESYNC -> OK`, the integrity FSM opens a bounded recovery window:
- a short post-rebuild quiet window
- a bounded stable-OK requirement
- explicit persistent-failure confirmation

During the quiet window:
- orphan/mismatch anomalies are counted
- recent burst memory is incremented
- new rebuild eligibility stays suppressed

The rebuild is considered converged only after a stable OK streak is achieved.
That stable outcome does not immediately erase same-family replay burst memory; the memory remains through the bounded post-recovery cooldown so residual chatter cannot redowngrade immediately.

## Explicit Recovery Failure Reasons
After a recent rebuild, new effective replay rebuilds may only be triggered by explicit recovery failure reasons:
- `RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST`
- `RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST`
- `RECOVERY_FAILED_NO_STABLE_OK_WINDOW`
- `RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK`
- `RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT`
- `RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD`

These are different from raw anomaly observation reasons:
- `ORPHAN_UPDATE`
- `LIQUIDITY_MISMATCH`

The intent is:
- raw anomalies explain what was seen
- explicit recovery failures explain why the last rebuild is now judged to have failed

## Stability Gate
Recovery success is not judged by touching `OK` once.

Recovery is judged by whether the FSM remains in a bounded stable `OK` window after rebuild:
- if the quiet/stable window succeeds:
  - `replayRecoveryStableOkWindows` increments
  - rebuild eligibility resets to `NONE`
  - the recent burst family is treated as converged
- if the window fails:
  - `replayRecoveryFailures` increments
  - `lastRecoveryFailureReason` is set
  - the explicit failure reason becomes the only rebuild-eligibility reason

## Counted Vs Blocking Replay Anomalies

Replay recovery now separates four things:
- anomaly observed
- watch-only replay chatter
- state-downgrading replay persistence
- rebuild-eligible explicit recovery failure

Counted but non-downgrading:
- single replay orphan chatter intervals below the bounded confirmation threshold
- single replay liquidity-mismatch chatter intervals below the bounded confirmation threshold
- single replay crossed-book intervals below the bounded confirmation threshold
- mixed orphan + mismatch intervals that have not yet met their bounded persistence rule
- post-rebuild quiet-window chatter that is explicitly suppressed

State-downgrading:
- orphan chatter that persists through the replay confirmation rule
- liquidity mismatch chatter that persists through the replay confirmation rule
- replay crossed-book chatter that persists across bounded intervals, or arrives as a dense same-interval burst

Rebuild-eligible:
- only the explicit `RECOVERY_FAILED_*` reasons

## Burst Memory
Recent burst memory survives transient replay noise so the system can recognize:
- this is still the same burst family
- the rebuild has not actually converged yet

The governor should not treat brief `OK` flickers as proof that the replay session is clean again.

The FSM now keeps two distinct memories:
- recovery-window memory used for explicit `RECOVERY_FAILED_*` judgment
- post-recovery same-family memory used to require stronger persistence before `OK -> SUSPECT` redowngrades

Replay-soft fast recovery is disabled while that recent-recovery memory is still active.

## Rebuild Budget
Replay auto rebuilds also have a bounded per-session budget.

Telemetry tracks:
- `replayRecoveryBudgetUsed`
- `replayRecoveryBudgetRemaining`
- `replayRecoveryBudgetExhausted`
- `lastRecoveryFailureReason`
- `integrityBlocksDueToState`
- `integrityBlocksDueToHoldoff`
- `integrityBlocksDueToRecoveryCooldown`
- `integrityBlocksDueToStaleCarry`
- `integrityBlocksCleared`

Once the budget is exhausted:
- anomalies keep getting counted/logged
- integrity can remain truthfully blocked
- automatic rebuild escalation stops

This is intentional. If replay cannot converge, the engine must fail truthfully instead of thrashing forever.

## Telemetry To Read On The Next Run
The next replay should be judged with:
- `replayRecoveryStableOkWindows`
- `replayRecoveryFailures`
- `replayRecoveryBudgetUsed`
- `replayRecoveryBudgetRemaining`
- `replayRecoveryBudgetExhausted`
- `lastRecoveryFailureReason`
- `replayRecentBurstMemoryApplied`
- `replayPostRebuildQuietSuppressions`
- `replayRecentRecoveryFamilyMemoryApplied`
- `replayResyncRecoveryDeferredIntervals`
- `replayResyncObservedOrphanIntervals`
- `replayResyncObservedMismatchIntervals`
- `replayResyncObservedMixedSoftIntervals`
- `replayResyncObservedCrossedBookIntervals`
- `replayHardFaultObserved`
- `replayHardFaultSuppressedQuietWindow`
- `replayHardFaultSuppressedBurstMemory`
- `replayHardFaultRecoveryFailures`
- `replayHardFaultBudgetUsed`
- `replayHardFaultBudgetRemaining`
- `replayHardFaultBudgetExhausted`
- `replayStableOkWindowsAfterHardFault`
- `lastHardFaultRecoveryFailureReason`
- `replayHardFaultTruth`
- `integrityBlocksDueToState`
- `integrityBlocksDueToHoldoff`
- `integrityBlocksDueToRecoveryCooldown`
- `integrityBlocksDueToStaleCarry`
- `integrityBlocksCleared`

## Replay Hard-Fault Discipline
Replay hard-faults are now treated with the same convergence contract as replay anomaly bursts:
- raw `CROSSED_BOOK` is observation first
- raw `CROSSED_BOOK` is not, by itself, replay rebuild eligibility after a recent rebuild
- a new replay rebuild requires explicit hard-fault recovery failure

The replay hard-fault path therefore separates:
- `replayHardFaultObserved`
- `replayHardFaultSuppressedQuietWindow`
- `replayHardFaultSuppressedBurstMemory`
- explicit hard-fault recovery failures

This keeps live hard-fault protection unchanged while preventing replay `CROSSED_BOOK` chatter from burning rebuild budget as if every observation were a new causal failure.

## Acceptance Read
Replay recovery is behaving correctly when one of these happens:

1. Recovery converges
- anomalies may still appear
- `stableOkWindows` grows
- rebuild count stays bounded
- session becomes strategy-informative

2. Recovery fails truthfully
- `recoveryFailures` grows
- budget is eventually exhausted
- integrity remains blocked
- rebuild thrash stops

What is no longer acceptable:
- raw orphan chatter repeatedly reopening rebuild eligibility
- unbounded rebuild loops from the same burst family
- hidden rebuild requests without explicit recovery failure
