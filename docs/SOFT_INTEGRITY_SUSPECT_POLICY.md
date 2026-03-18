# ASD v12.2-BL.3 Soft Integrity SUSPECT Policy

## Purpose
This document covers the replay-soft integrity path that still dominates long-run churn:
- `OK -> SUSPECT`
- `SUSPECT -> OK`
- immediate soft redowngrade attempts after recovery

The objective is to keep replay soft anomalies visible without letting `ORPHAN_UPDATE` and other soft chatter immediately re-own the FSM after a healthy return to `OK`.

## Soft Replay Anomaly Classes

The soft replay classes handled here are:
- `ORPHAN_UPDATE`
- `LIQUIDITY_MISMATCH`
- mixed orphan+mismatch intervals

These remain counted and logged even when they do not immediately downgrade state.

## Soft SUSPECT Entry

Replay soft SUSPECT entry remains interval-based:
- orphan chatter must persist across bounded replay intervals before `OK -> SUSPECT`
- liquidity mismatch must persist across bounded replay intervals before `OK -> SUSPECT`
- mixed soft intervals are treated as more material than one-family residue

Live behavior is unchanged.

## Soft Recovery To OK

When replay-soft `SUSPECT -> OK` succeeds:
- residual replay interval carry is cleared before the next OK interval is judged
- the recovered soft family is remembered
- a bounded replay-only soft cooldown starts and is kept at least as long as the replay stable-OK window
- the next same-family soft interval requires stronger persistence before it can redowngrade again

This policy is intended to protect the actual noisy runtime path, not only the rebuild path.

## Soft Post-Recovery Counters

The soft post-recovery shield is surfaced through:
- `replaySoftPostRecoveryCooldownApplied`
- `replaySoftFamilyMemoryApplied`
- `replaySoftCooldownIntervalsRemaining`

Interpretation:
- `replaySoftPostRecoveryCooldownApplied` means an OK interval actually remained under the recovered soft cooldown shield
- `replaySoftFamilyMemoryApplied` means the same recent soft family was explicitly recognized and protected
- `replaySoftCooldownIntervalsRemaining` shows whether that shield is still active

## Stale Carry Rules

Soft recovery is only useful if stale blocked carry clears with it. The runtime now distinguishes:
- active integrity state
- holdoff
- recovery cooldown
- stale carry

Healthy replay intervals must not stay blocked just because an earlier soft burst happened.

## Replay Vs Live

Replay gets bounded soft hysteresis because replay data can produce clustered orphan and mismatch chatter even when the broader run is still usable.

Live does not inherit that relaxation. Live-mode safety remains immediate and strict.
