# ASD v12.2-BL.3 Post-Recovery Integrity Flapping

## Purpose
This cleanup targets the remaining replay-integrity failure mode: replay reaches `OK`, but soft anomaly chatter and stale blocked-state carry make the session fall back into `SUSPECT` or remain effectively blocked often enough that the run is not strategy-informative.

## Replay Post-Recovery Hysteresis

After replay `RESYNC -> OK` or replay-soft `SUSPECT -> OK`, the FSM now treats recovery as a real boundary:
- replay budgets are reset
- residual interval anomaly memory is reset
- same-family burst memory observed during `RESYNC` or the recovered soft SUSPECT burst is promoted into a bounded recent-recovery memory window
- a post-recovery cooldown opens immediately on the path that actually recovered and now lasts through the replay stable-OK window

For the replay-soft path, this protection is now keyed to the real `SUSPECT -> OK` recovery transition. It is no longer implicitly disabled just because the session saw earlier hard faults. Soft recovery is blocked only by active hard-fault pressure, not by lifetime hard-fault history.

During that window:
- anomaly counters continue incrementing
- logs still report the anomaly families
- `ORPHAN_UPDATE`, `LIQUIDITY_MISMATCH`, mixed soft bursts, and `CROSSED_BOOK` need stronger persistence before they can downgrade again

## Stable-OK Window Semantics

The replay stable-OK window is operational, not cosmetic:
- rebuild convergence still requires a bounded quiet/stable interval streak
- the post-recovery cooldown is at least as long as the stable-OK window
- transient `OK` does not erase recent same-family burst memory
- a genuinely new or materially escalated burst can still downgrade promptly

## Burst-Family Memory After Recovery

Replay keeps family memory for:
- orphan-dominant soft bursts
- liquidity-mismatch soft bursts
- crossed-book hard-fault bursts
- mixed orphan+mismatch bursts

That memory is cleared only after a clean cooldown or a new dirty/resync cycle. It is not preserved forever, but it also is not dropped on the first clean touch. Soft-path engagement is surfaced explicitly through:
- `replaySoftFastRecoverableSuspects`
- `replaySoftFastRecoveries`
- `replaySoftPostRecoveryCooldownApplied`
- `replaySoftFamilyMemoryApplied`
- `replaySoftCooldownIntervalsRemaining`

`replaySoftFastRecoverableSuspects` now counts replay-soft `OK -> SUSPECT` bursts that were explicitly marked as bounded and recoverable.
`replaySoftFastRecoveries` now increments on the actual `SUSPECT -> OK` recovery transition, not on a speculative pre-recovery branch.
`replaySoftPostRecoveryCooldownApplied` now counts protected OK intervals while the replay-soft shield is actually active. It is no longer a log-only proxy that stays at zero unless the same interval also happened to carry a new anomaly touch.

## Blocked-State Carry Clearing

Integrity blocking is now separated into:
- `integrityBlocksDueToActiveState`
- `integrityBlocksDueToHoldoff`
- `integrityBlocksDueToRecoveryCooldown`
- `integrityBlocksDueToStaleCarry`
- `integrityBlocksCleared`

Clearing rules:
- `RESYNC -> OK` clears residual replay interval carry before the next persistence check
- `SUSPECT -> OK` also clears residual replay interval carry before opening the bounded replay-only soft cooldown for the same recent soft family
- `OK + holdoff` remains blocked only for the explicit holdoff window
- `RESYNC` counts as recovery cooldown, not generic stale carry
- once integrity allows entries again, `integrityBlocksCleared` advances deterministically

## Truly Tradable Integrity Window

A replay session has reached a truly tradable integrity window only when:
- replay has already produced a stable recovery window
- integrity is back to `OK`
- holdoff has cleared

The addon now latches whether such a window was reached at any point in the session, so the shutdown summary can distinguish “never became usable” from “became usable, then later degraded again”.

The shutdown integrity summary now also constrains the final blockage reason to:
- `activeIntegrityState`
- `holdoff`
- `recoveryCooldown`
- `staleCarry`
- `mixed`

## Replay Vs Live

Replay and live remain intentionally different here:
- replay aggregates noisy anomaly chatter before redowngrading
- replay carries bounded same-family memory across recovery
- live still downgrades with the original strict safety semantics

No live-mode safety behavior is loosened by this batch.
