# ASD v12.2-BL.3 Integrity Convergence Pack

## Purpose
This batch makes long replay sessions interpretable without weakening live-mode integrity protection.

The replay objective is not to hide anomalies. It is to separate:
- anomaly observation
- temporary watch/suspect conditions
- state-downgrading persistence
- explicit replay recovery failure

## Replay Anomaly Classes

### Soft replay chatter
- `ORPHAN_UPDATE`
- `LIQUIDITY_MISMATCH`
- mixed orphan + mismatch bursts

These remain counted and logged even when they are not state-downgrading.

### Replay hard-fault chatter
- `CROSSED_BOOK`

Replay hard-fault observation is counted immediately, but replay only downgrades after bounded persistence or a dense same-interval burst.

### Live-only strictness
Live behavior is unchanged:
- hard anomalies still downgrade immediately
- replay-only hysteresis does not loosen live protection

## Replay Downgrade Rules

### `ORPHAN_UPDATE`
- In replay `OK`, orphan chatter is interval-aggregated instead of downgrading on a single touch.
- Downgrade requires bounded persistence across consecutive intervals.
- Tiny or medium single-interval orphan chatter is counted but non-downgrading.
- Same-family orphan chatter immediately after recovery requires stronger persistence before `OK -> SUSPECT`.

### `LIQUIDITY_MISMATCH`
- In replay `OK`, mismatches are interval-aggregated and price-persistence aware.
- Downgrade requires bounded persistence across consecutive intervals.
- Small replay mismatch intervals remain counted but non-downgrading.
- Same-family mismatch chatter immediately after recovery requires stronger persistence before `OK -> SUSPECT`.

### `CROSSED_BOOK`
- In replay `OK`, a single crossed-book interval is watch-only.
- Replay downgrades only after bounded persistence or a dense same-interval burst.
- Recent hard-fault recovery adds one more confirmation step unless the new burst is materially escalated.

### Mixed anomaly bursts
- Mixed orphan + mismatch intervals are counted explicitly.
- Mixed bursts still require bounded confirmation, but they are treated as more material than residual one-family chatter.
- A mixed burst may redowngrade sooner than stale same-family residue.

## Stability Window Rules

After replay `RESYNC -> OK`, the FSM opens a bounded recent-recovery window:
- post-rebuild quiet window
- stable-OK window
- post-recovery cooldown

During this period:
- anomalies continue counting
- replay recovery failure still uses explicit `RECOVERY_FAILED_*` reasons
- same-family burst memory survives transient `OK`
- replay-soft fast recovery is now classified on the actual `OK -> SUSPECT -> OK` path instead of being effectively limited to the rebuild path
- `RESYNC -> OK` clears residual interval carry so the first healthy replay interval does not inherit stale orphan/mismatch persistence
- replay-soft `SUSPECT -> OK` also clears residual interval carry and opens a soft cooldown that lasts through the stable-OK window
- earlier hard-fault history does not permanently disable replay-soft recovery; only active hard-fault pressure can suppress the soft recovery shield

The recent-recovery family memory is cleared only after the replay cooldown finishes cleanly or a new dirty/resync cycle begins.

## Stale-Carry Clearing Rules

Strategy blocking now distinguishes:
- `integrityBlocksDueToState`
- `integrityBlocksDueToHoldoff`
- `integrityBlocksDueToRecoveryCooldown`
- `integrityBlocksDueToStaleCarry`
- `integrityBlocksCleared`

Policy:
- `SUSPECT` and `DIRTY` count as state-driven integrity blocks
- `RESYNC` counts as recovery cooldown, not generic stale carry
- `OK + holdoff` counts as holdoff
- once signals are no longer gated, `integrityBlocksCleared` increments deterministically
- stale carry is the residual bucket and should remain near zero in healthy replay recovery
- late-session blockage truth should prefer the current active cause (`activeIntegrityState`, `holdoff`, `recoveryCooldown`, `staleCarry`) over cumulative block history

## Hard-Fault And Anomaly Telemetry Truth

The authoritative replay integrity story is the combination of:
- anomaly counters
- integrity transition counters
- rebuild governor counts
- replay recovery budget state
- replay hard-fault budget state
- `lastRecoveryFailureReason`
- `lastHardFaultRecoveryFailureReason`
- `replayHardFaultTruth`
- `replaySoftFastRecoverableSuspects`
- `replaySoftFastRecoveries`
- late-session `INTEGRITY_SUMMARY`

`INTEGRITY_SUMMARY` must explain:
- what anomaly families were observed
- how often integrity really transitioned
- how many rebuilds were requested vs effective vs suppressed
- whether replay converged, partially converged, or failed truthfully
- whether the session ever reached a stable tradable integrity window
- whether the final integrity blockage was active state, recovery cooldown, holdoff, stale carry, or mixed carry

## Acceptance Criteria

Replay convergence is acceptable when one of these happens in bounded conditions:

1. Stable tradable window
- replay reaches `OK`
- holdoff clears
- integrity stays stable long enough that strategy telemetry becomes interpretable

2. Truthful failure
- replay emits an explicit `RECOVERY_FAILED_*` reason
- rebuild budget or hard-fault budget is consumed truthfully
- integrity remains blocked without endless churn

What is not acceptable:
- repeated `OK <-> RESYNC/SUSPECT` flapping from one-family replay chatter
- stale integrity carry after recovery criteria are met
- end-of-run counters that contradict runtime suppression or budget usage

## Replay Vs Live

Replay differs from live in three ways:
- replay aggregates soft anomaly chatter by interval before downgrading
- replay remembers recent burst families across transient recovery
- replay hard-fault observation uses watch-before-downgrade discipline

Live does not inherit those relaxations. Live-mode safety remains immediate and strict.
