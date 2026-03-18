# Replay Fidelity Audit

## Purpose

This audit separates replay behavior into:

- harness survival behavior
- baseline-compatible behavior
- baseline drift that changes strategy admission in `FULL_FIDELITY`
- spec-locked exceptions

The goal is to stop treating replay hardening and strategy tuning as the same task.

## Contract

For BL.3:

- `FULL_FIDELITY` should preserve live selection, integrity, and risk semantics as closely as possible.
- `SIGNAL_VALIDATION` may bypass only SelectionLayer ML threshold rejects (`P_DIR_LOW`, `P_FILL_LOW`, `MODEL_WARMUP`), while still computing and logging them.
- Replay rebuild, paper transport, and integrity stabilization may differ where they are clearly harness-level and do not change whether a trade is admitted.

Existing guardrail:

- [StrategyFsmReplayValidationModeTest.java](/Users/harshith/Bookmap/es-engine/core/src/test/java/com/asd/v12_2/core/strategy/StrategyFsmReplayValidationModeTest.java)

## Current Runtime Read

Recent replay runs show:

- paper execution can fire, fill naturally, and close trades coherently
- ML and risk are often not the active blockers
- the main upstream wall is still `score_below` / `blockNoAbs`
- replay-specific admission paths like `artifact`, `dense_tie`, and `composed` materially shape what gets through

That means the current distortion is mostly in replay admission semantics, not paper fill fakery.

## Branch Classification

### Spec-Locked

These are explicitly allowed by BL.3 and should remain guarded by tests:

| Branch family | Location | Replay behavior | Classification | Recommendation |
| --- | --- | --- | --- | --- |
| `SIGNAL_VALIDATION` ML bypass | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L843) | bypasses only ML threshold rejects while still computing telemetry | Spec-locked | Keep and test |

### Harness-Only / Defensible

These are replay accommodations that mainly keep replay diagnosable without directly altering strategy admission:

| Branch family | Location | Replay behavior | Classification | Recommendation |
| --- | --- | --- | --- | --- |
| Replay orphan / mismatch hysteresis | [DataIntegrityFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/integrity/DataIntegrityFsm.java#L68) | requires persistence and adds fast recovery for replay chatter | Harness-only | Keep, but do not expand |
| Replay rebuild suppression | [DataIntegrityFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/integrity/DataIntegrityFsm.java#L807) | blocks rebuild churn from escalating integrity state | Harness-only | Keep |
| Replay integrity budgets | [EngineConfig.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/EngineConfig.java#L113) | widens orphan / mismatch budgets in replay | Harness-only | Keep, document clearly |
| Paper transport in replay | [StrategyContext.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyContext.java#L407) | routes replay to paper execution | Harness-only | Keep |

### Baseline Drift: Admission Shaping

These replay-only branches change whether a setup qualifies in `FULL_FIDELITY`, so they are the highest-risk drift family:

| Branch family | Location | Replay behavior | Classification | Recommendation |
| --- | --- | --- | --- | --- |
| Replay base admission path shaping (`strict` / `artifact` / `composed`) | [StrategyContext.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyContext.java#L2314) | changes base admission path from sweep construction artifacts | Baseline drift | Audit branch-by-branch |
| Replay sweep-window grace / soft continuation | [StrategyContext.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyContext.java#L2327) | extends qualified sweep age for replay artifacts | Baseline drift | Keep only where tied to harness artifacts |
| Replay near-threshold absorption continuation | [StrategyContext.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyContext.java#L2479) | admits `dense_tie`, `dense_local_support`, `dense_composite`, `artifact`, `artifact_vacuum`, `composed`, `replay_late` paths below live-style floors | Baseline drift | Primary audit target |
| Replay long-vacuum support | [StrategyContext.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyContext.java#L2402) | softer continuation floor for replay long vacuum | Baseline drift | Keep only if proven against canonical tapes |
| Replay artifact vacuum support | [StrategyContext.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyContext.java#L2563) | separate softer artifact vacuum continuation path | Baseline drift | Diagnostic for now, not baseline truth |

### Baseline Drift: Distribution / Validation Shaping

These replay-only branches alter unresolved distribution handling:

| Branch family | Location | Replay behavior | Classification | Recommendation |
| --- | --- | --- | --- | --- |
| Replay incomplete-zeroed grace | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1135) | waits longer for completed distribution samples | Mixed: harness + drift | Treat as harness only if bounded and tape-independent |
| Replay no-displacement extension | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1159) | extends `NO_DISPLACEMENT` observation and can change `pendingAdmissionPath` | Baseline drift | Audit before further tuning |
| Replay dense-tie / artifact no-displacement qualifiers | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1255) | path-specific tolerances for `NO_DISPLACEMENT` extension | Baseline drift | Primary audit target |
| Replay ML local holdoff | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1891) | local suppression for replay ML rejects | Baseline-compatible if scoped to `FULL_FIDELITY` reject locality | Keep, but do not broaden |

### Baseline Drift: Replay Playbook Gating

These are replay-specific pre-send cuts by admission path / playbook:

| Branch family | Location | Replay behavior | Classification | Recommendation |
| --- | --- | --- | --- | --- |
| Replay artifact fade reject | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1899) | blocks `artifact + FADE` | Baseline drift, but likely justified as anti-artifact guard | Keep provisionally; validate on fixed tapes |
| Replay strict fade reject | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1914) | blocks weak `strict + FADE` profiles | Baseline drift | Audit against strict baseline intent |
| Replay composed fade reject | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1939) | blocks weak `composed + FADE` profiles | Baseline drift | Audit |
| Replay short vacuum reject | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1965) | blocks replay short vacuum branch | Baseline drift | Keep only if tape evidence supports it |
| Replay fade TTL caps | [StrategyFsm.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java#L1978) | shortens fade entry TTLs by path | Baseline drift | Audit jointly with paper execution behavior |

### Mixed Harness / Strategy Risk

These are replay-only execution accommodations that can become strategy-facing if overused:

| Branch family | Location | Replay behavior | Classification | Recommendation |
| --- | --- | --- | --- | --- |
| Replay soft marketable / passive fill rescue | [PaperExecutionAdapter.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/exec/PaperExecutionAdapter.java#L98) | allows replay-only entry rescue by mode, path, and playbook | Mixed | Keep only as bounded harness aid; do not use as evidence of signal quality |
| Admission-path-based soft rescue restrictions | [PaperExecutionAdapter.java](/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/exec/PaperExecutionAdapter.java#L197) | disables rescue for `strict`, `artifact`, short vacuum, etc. | Mixed | Keep if needed, but treat as harness constraints, not strategy truth |

## Current Decision

Do not do another generic tuning cycle yet.

Next work should be:

1. Treat `FULL_FIDELITY` replay admission shaping as the primary audit surface.
2. Use canonical tapes and fixed checkpoints.
3. Validate whether any remaining replay-only admission branch is:
   - necessary harness compensation, or
   - silent baseline drift
4. Tune only after that classification is explicit.

## Keep / Remove / Move Plan

This is now the executable contract for the remaining replay families.

| Branch family | Decision | Allowed in | Why | Acceptance evidence |
| --- | --- | --- | --- | --- |
| `replay_dense_dominant_support` | REMOVE | `SIGNAL_VALIDATION` only | it is replay-only admission shaping, not harness survival, and was still carrying meaningful FULL_FIDELITY activity after the `dense_tie` purge | canonical FULL_FIDELITY tapes show `dense_dom` near-zero while SIGNAL_VALIDATION can still exercise it explicitly |
| `replay_dense_composite` | REMOVE | `SIGNAL_VALIDATION` only | even the strongest remaining replay composite path is still below baseline truth for FULL_FIDELITY | FULL_FIDELITY no longer emits `dense_composite`; SIGNAL_VALIDATION tests preserve the diagnostic path |
| `replay_artifact_sweep` | REMOVE | `SIGNAL_VALIDATION` only | artifact sweep is strategy-facing replay admission shaping, not a harness necessity | FULL_FIDELITY no longer emits `artifact`; any remaining artifact behavior must come from strict baseline stalls, not replay continuation |
| `replay_artifact_vacuum` | MOVE | diagnostic / `SIGNAL_VALIDATION` only | it is useful for attribution, but not acceptable as FULL_FIDELITY baseline behavior | FULL_FIDELITY emits zero `artifact_vacuum`; SIGNAL_VALIDATION tests prove the diagnostic branch still exists |
| `replay_composed_sweep` base admission shaping | REMOVE | `SIGNAL_VALIDATION` only | composed replay admission may still be diagnostically useful, but it is not baseline truth in FULL_FIDELITY | FULL_FIDELITY base admission is strict-only; composed continuation can still be evaluated outside FULL_FIDELITY |
| replay late sweep continuation | REMOVE | `SIGNAL_VALIDATION` only | extending sweep age is replay admission shaping, not baseline truth | FULL_FIDELITY no longer soft-continues replay-late sweeps |
| replay sweep-window grace | REMOVE | `SIGNAL_VALIDATION` only | grace widens sweep qualification in replay and changes admission, so it cannot remain in FULL_FIDELITY | canonical FULL_FIDELITY runs reject by baseline window or pass baseline window directly |
| replay near-qualified no-displacement extension | REMOVE | nowhere in FULL_FIDELITY; diagnostic-only if preserved elsewhere | this is the broadest replay linger path and the least defensible as baseline truth | `no_disp_ext` drops to zero in FULL_FIDELITY |
| replay dense-tie no-displacement extension | REMOVE | nowhere in FULL_FIDELITY; optional `SIGNAL_VALIDATION` only | once `dense_tie` replay admission is gone, its replay linger path is dead or misleading in FULL_FIDELITY | strong dense-tie FULL_FIDELITY tests reject instead of extending |
| replay artifact no-displacement extension | REMOVE | nowhere in FULL_FIDELITY; optional `SIGNAL_VALIDATION` only | artifact replay linger is not harness-only and should not keep setups alive in FULL_FIDELITY | strong artifact FULL_FIDELITY tests reject instead of extending |
| replay parked-zone extension on hit | KEEP baseline-only | all modes, but only through baseline strong parked-zone logic | strong parked-zone refresh is baseline behavior; replay-specific refresh semantics must not differ in FULL_FIDELITY | weak replay hits do not extend parked zones; strong baseline parked-zone behavior remains unchanged |
| replay artifact/composed/strict fade rejects | MOVE | `SIGNAL_VALIDATION` only where the replay path still exists | once replay admission shaping is removed from FULL_FIDELITY, these rejects should not masquerade as FULL_FIDELITY logic | FULL_FIDELITY no longer depends on replay fade reject counters |
| replay short vacuum reject | MOVE | `SIGNAL_VALIDATION` only where replay short-vacuum path is exercised | same rationale as replay fade rejects | FULL_FIDELITY does not rely on replay short-vacuum rejection to stay clean |
| replay fade TTL caps | MOVE | `SIGNAL_VALIDATION` only | TTL shortening by replay path is not baseline truth | FULL_FIDELITY entry TTL matches baseline behavior |
| replay soft fill rescue | KEEP | harness-only execution layer | this remains a bounded transport aid, not signal evidence | validation trades must not require rescue to justify strategy quality |

### Priority Order

1. remove remaining replay admission shaping from `FULL_FIDELITY`
2. remove remaining replay no-displacement extension from `FULL_FIDELITY`
3. validate strict-vs-replay telemetry split on canonical tapes

That order matches current runtime evidence: the replay funnel is already narrower, and the remaining question is whether `FULL_FIDELITY` is now close enough to strict baseline truth to judge the strategy itself.

## Freeze Criteria

Replay baseline can be considered freezeable only when:

1. Canonical tapes show productive strict or explicitly approved replay branches.
2. Bad replay branches are either removed or documented as harness-only.
3. `SIGNAL_VALIDATION` remains the only mode that bypasses ML thresholds.
4. Replay execution rescue is not the reason trades exist on validation tapes.
5. The dominant remaining misses are attributable to baseline selection quality rather than replay branch construction.
