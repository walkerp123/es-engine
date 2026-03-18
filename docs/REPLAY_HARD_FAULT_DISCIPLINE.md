# ASD v12.2-BL.3 Replay Hard-Fault Discipline

## Purpose
This document defines how replay hard-fault recovery is governed for `CROSSED_BOOK` without weakening live-mode hard-fault protection.

It complements:
- [REPLAY_RECOVERY_CONVERGENCE.md](/Users/harshith/Bookmap/es-engine/docs/REPLAY_RECOVERY_CONVERGENCE.md)
- [REPLAY_REBUILD_GOVERNOR.md](/Users/harshith/Bookmap/es-engine/docs/REPLAY_REBUILD_GOVERNOR.md)

## Core Rule
In replay, `CROSSED_BOOK` is observation first and rebuild eligibility second.

That means:
- a single replay `CROSSED_BOOK` event is still counted and logged
- a single replay `CROSSED_BOOK` interval is watch-only unless it persists or arrives as a dense burst
- it does not automatically become an effective auto rebuild after a recent rebuild
- only explicit replay hard-fault recovery failure may reopen rebuild eligibility

Live-mode hard-fault behavior is unchanged.

## Replay Hard-Fault Recovery Window
After replay rebuild completes and integrity returns to `OK`, the FSM opens a replay hard-fault recovery window with:
- a post-rebuild quiet window
- a stable-OK requirement
- same-family burst memory
- explicit failure confirmation

During the quiet window:
- `CROSSED_BOOK` is counted
- `replayHardFaultSuppressedQuietWindow` increments
- rebuild eligibility stays suppressed

After the quiet window:
- same-family `CROSSED_BOOK` chatter is tracked with burst memory
- outside the recovery window, replay uses a bounded watch-before-downgrade rule for `OK -> SUSPECT`
- a transient `OK` flip does not erase that memory immediately
- stable `OK` still carries a bounded post-recovery cooldown before same-family hard-fault chatter can redowngrade cheaply again
- only persistent or repeated hard-fault recurrence can produce a new rebuild-eligible reason

## Explicit Replay Hard-Fault Recovery Failure Reasons
The replay hard-fault path uses explicit failure reasons:
- `RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK`
- `RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT`
- `RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD`

These reasons explain why replay recovery failed.
Raw `CROSSED_BOOK` only explains what was observed.

## Budget Discipline
Replay hard-fault rebuilds are bounded separately from the broader replay recovery budget.

Telemetry fields:
- `replayHardFaultBudgetUsed`
- `replayHardFaultBudgetRemaining`
- `replayHardFaultBudgetExhausted`
- `lastHardFaultRecoveryFailureReason`
- `replayHardFaultTruth`
- `replayRecentRecoveryFamilyMemoryApplied`
- `replayResyncObservedCrossedBookIntervals`

Once the replay hard-fault budget is exhausted:
- hard-faults continue to log truthfully
- integrity may remain blocked
- automatic rebuild escalation for repeated replay `CROSSED_BOOK` stops

This is intentional. If replay hard-fault recovery cannot converge, the session must fail truthfully instead of thrashing forever.

## Telemetry To Read
The next replay should be judged with:
- `replayHardFaultObserved`
- `replayHardFaultSuppressedQuietWindow`
- `replayHardFaultSuppressedBurstMemory`
- `replayHardFaultRecoveryFailures`
- `replayStableOkWindowsAfterHardFault`
- `replayRecentRecoveryFamilyMemoryApplied`
- `replayHardFaultBudgetUsed`
- `replayHardFaultBudgetRemaining`
- `replayHardFaultBudgetExhausted`
- `lastHardFaultRecoveryFailureReason`
- `replayHardFaultTruth`

`replayHardFaultTruth` is the authoritative session-level explanation when budget/suppression state would otherwise look inconsistent with the currently visible runtime counters.

## Acceptance Read
Replay hard-fault governance is behaving correctly when:

1. Hard-fault recovery converges
- raw `CROSSED_BOOK` may still appear
- `replayStableOkWindowsAfterHardFault` grows
- rebuild count stays bounded

2. Hard-fault recovery fails truthfully
- explicit hard-fault recovery failures appear
- the hard-fault budget is exhausted
- automatic replay rebuilds stop
- integrity remains blocked instead of thrashing
