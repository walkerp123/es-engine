# Integrity Convergence Truth

## Purpose

This note defines what the replay integrity telemetry is allowed to mean after the convergence-truth batch.

The goal is not prettier logging. The goal is that a long replay can be read causally:
- what anomaly was observed
- whether it was only watched
- whether it actually downgraded integrity state
- whether trading was blocked by active bad state or only by post-recovery holdoff
- whether an auto-rebuild budget was consumed because of an explicit failure or only inferred from session-level truth

## Replay Anomaly Contract

Replay integrity now uses three layers:
- `observed`
  - raw anomaly count only
- `watch`
  - replay-only bounded observation that does not downgrade state yet
- `downgrade`
  - integrity state actually leaves `OK`

### Soft Replay Chatter

`ORPHAN_UPDATE` and `LIQUIDITY_MISMATCH` are:
- counted every time
- replay-only downgraded only after bounded interval persistence
- still eligible for explicit rebuild only through `RECOVERY_FAILED_*`

### Replay Crossed Book

`CROSSED_BOOK` is now split the same way:
- every replay touch increments `replayHardFaultObserved`
- a single transient interval is watch-only
- replay only downgrades `OK -> SUSPECT` after bounded persistence, or a dense same-interval burst
- post-rebuild quiet-window and burst-memory suppressions remain counted separately
- rebuild eligibility still requires explicit hard-fault recovery failure

Live-mode crossed-book behavior is unchanged.

## Trading-Block Contract

`blockIntegrity` is no longer a single opaque bucket.

The authoritative surfaces are:
- `integrityBlocksDueToActiveState`
  - integrity was `SUSPECT`, `DIRTY`, or `RESYNC`
- `integrityBlocksDueToHoldoff`
  - integrity was already `OK`, but the 200ms post-recovery holdoff was still active
- `integrityBlocksDueToStaleCarry`
  - impossible-state detector; this should remain zero unless a stale carry bug reappears
- `integrityBlocksCleared`
  - the integrity gate really reopened

Interpretation:
- if `blockIntegrity` is high and `integrityBlocksDueToHoldoff` is low, replay was truly blocked by active integrity state
- if `integrityBlocksDueToHoldoff` dominates, replay was recovering and the engine was honoring the post-recovery pause
- if `integrityBlocksDueToStaleCarry` is non-zero, the run is not clean and must be treated as a bug

## Session-Level Hard-Fault Truth

The addon now keeps an authoritative session-level hard-fault summary so rebuild budgets cannot contradict the visible counters after reload or rebuild churn.

The authoritative late-session read is:
- `replayHardFaultObserved`
- `replayHardFaultSuppressedQuietWindow`
- `replayHardFaultSuppressedBurstMemory`
- `replayHardFaultRecoveryFailures`
- `replayHardFaultBudgetUsed`
- `replayHardFaultBudgetRemaining`
- `replayHardFaultBudgetExhausted`
- `lastHardFaultRecoveryFailureReason`
- `replayHardFaultTruth`

`replayHardFaultTruth` means:
- `explicit_recovery_failure`
  - a real hard-fault recovery failure reason exists
- `budget_consumed_without_explicit_failure`
  - hard-fault budget was spent but there is no explicit failure reason at end of session
- `budget_consumed_without_runtime_counter`
  - budget usage survived the session, but the current runtime counters had to be reconstructed from session truth
- `suppressed_or_watched_without_explicit_failure`
  - hard-fault chatter was counted/suppressed, but never escalated to an explicit failure
- `observed_without_budget`
  - replay saw hard-fault chatter, but it never spent hard-fault budget

## Acceptance Read

The replay is convergence-truth aligned when:
- single replay noise touches do not cause useless `OK -> SUSPECT -> OK` churn
- the late-session summary never shows hard-fault budget use with a fake “nothing happened” read
- `blockIntegrity` can be explained by active state vs holdoff
- stale carry remains zero after recovery
