# BL.3 Strict Path Decision Table

This table covers the strict baseline path only.

Replay-only admission shaping and replay-only no-displacement parking are intentionally excluded
from this model. `FULL_FIDELITY` strict behavior is the reference path.

## Stage Table

| Stage | BL.3 intent | Current code location | Actual current behavior | Telemetry emitted | Alignment read | Patch decision |
| --- | --- | --- | --- | --- | --- | --- |
| 1. Sweep qualification | Require a real sweep with correct direction, positive `Z_sweep`, and the configured minimum cleared levels. | `StrategyContext.handleSweepCluster(...)` | Strict baseline rejects flat/negative sweep signals first, then requires `SWEEP_MIN_LEVELS` and `SWEEP_ZMIN`. Replay soft continuation stays outside `FULL_FIDELITY`. | `strictSweepQualified`, `rejectSweepMinLevels`, `rejectSweepZ`, `rejectSweepWindowStrict` | `aligned` | `keep` |
| 2. Sweep-into-abs requirement | Require the sweep to terminate into the expected-side absorption zone before strict arming continues. | `StrategyContext.handleSweepCluster(...)`, `AsdSignalEngine.isSweepInto(...)` | Structural failures stay structural: wrong side, not in range, or stale. They do not leak into the strict no-absorption bucket. | `strictSweepIntoAbsPassed`, `strictSweepIntoAbsFailed`, `blockedSweepNotIntoAbs`, `lastAbsorptionFailReason` | `aligned` | `simplify` |
| 3. Absorption quality / persistence / expiry / decay | Require locally valid absorption quality, bounded freshness, and persistence before strict arming survives. | `StrategyContext.classifyAbsorptionFailReason(...)`, `DecisionTelemetry.recordStrictAbsorptionFailure(...)` | Strict quality failures are bucketed explicitly as no observed, below floor, expired, or insufficient persistence. This remains separate from stage 2 structural failures. | `strictAbsNoObserved`, `strictAbsBelowFloor`, `strictAbsExpired`, `strictAbsInsufficientPersistence`, `blockedNoAbsorption`, `absFailNoLevel`, `absFailScoreBelow`, `absFailStale` | `aligned` | `keep` |
| 4. Distribution resolution | Wait for distribution to resolve, then produce `FADE`, `VACUUM`, or explicit `NONE`. | `StrategyFsm.resolveDistribution(...)` | Distribution waits for completion or bounded grace, then maps unresolved or low-confidence states to explicit `NONE` instead of silently defaulting. | `strictPlaybookNone`, `distNone`, `distConfLow`, `rejectDistConfidence` | `aligned` | `remove contradiction` |
| 5. No-displacement handling | Permit one bounded strict observation window for strong setups, then recover or kill permanently. | `StrategyFsm.resolveDistribution(...)`, `StrategyFsm.strongNoDisplacementExtensionNs(...)` | Strict path gets at most one bounded extension. Replay-era parked-zone / long holdoff behavior remains excluded from `FULL_FIDELITY`. | `strictNoDisplacementObserved`, `strictNoDisplacementExpired`, `strictNoDisplacementKilled`, `strictNoDisplacementRecovered`, `extendedNoDisplacementObservation`, `noDisplacementAdmissionPathSummary()` | `aligned` | `remove contradiction` |
| 6. Playbook selection | Select `FADE`, `VACUUM`, or `NONE` deterministically from the resolved strict distribution state. | `StrategyFsm.resolveDistribution(...)` | Strict selection is explicit: fade flips direction, vacuum keeps continuation direction, unresolved/low-confidence stays `NONE`. | `strictPlaybookFadeSelected`, `strictPlaybookVacuumSelected`, `strictPlaybookNone` | `aligned` | `keep` |
| 7. Fire eligibility | Only structurally valid strict candidates should reach late validation and order send. | `StrategyFsm.validateAndMaybeFire(...)` | Structural rejects now stay early. `DIST_CONF_LOW` is explicit, and no-displacement kills do not fall through to ML veto counters. | `rejectDistConfidence`, `rejectPDir`, `rejectPFill`, `rejectGuardrail`, `firedByAdmissionPath`, `sentByAdmissionPath` | `aligned` | `remove contradiction` |
| 8. Entry TTL / hold / cooldown | Apply playbook-specific TTL, bounded hold, and consistent reject vs post-fire cooldown behavior. | `StrategyFsm.resolveDistribution(...)`, `StrategyFsm.onEntryTimeout(...)`, `StrategyContext.onInterval(...)` | `FADE` keeps passive TTL, `VACUUM` keeps marketable TTL, `MAX_HOLD_MS` remains position-management only, and reject cooldown semantics stay unchanged. | existing timeout, fill-mode, cooldown, and paper-trade telemetry | `aligned` | `keep` |
| 9. Risk vetoes | Keep risk as a final safety veto after structure has already qualified. | `StrategyFsm.validateAndMaybeFire(...)`, `StrategyContext.riskStatusSnapshot()` | No semantic change. Risk still blocks only after structural strict stages are complete. | existing risk counters and last-risk telemetry | `aligned` | `defer decision` |
| 10. ML vetoes as currently specified | Keep ML as the final BL.3 veto layer without changing thresholds or replay semantics. | `StrategyFsm.validateAndMaybeFire(...)`, `core/ml/SelectionLayer.java` | No semantic change. `FULL_FIDELITY` remains live-equivalent; `SIGNAL_VALIDATION` still bypasses only threshold rejects while computing telemetry. | existing `P_DIR_LOW`, `P_FILL_LOW`, `MODEL_WARMUP`, markout guardrail telemetry | `aligned` | `defer decision` |

## Ordering Contract

The strict baseline path is now intentionally read in this order:

1. qualify sweep
2. verify sweep-into-abs structure
3. verify absorption quality / persistence / expiry
4. resolve distribution
5. apply one bounded strict no-displacement observation if eligible
6. select playbook explicitly
7. apply late confidence, risk, and ML vetoes
8. fire or reject explicitly

## Explicit Telemetry Surfaces

The strict decision stages are now surfaced in four places:

- `DecisionTelemetry.strictPathSummary()`
- `DecisionTelemetry.signalQualitySummary()`
- addon `NO_TRADES_DIAG` line via `strictPathSummary=...`
- addon `ADMISSION` line via `strictPathSummary=...`

The late distribution-confidence veto is also surfaced explicitly in:

- addon `ALIVE` line via `rejectDistConfidence=...`

## Notes

- `FULL_FIDELITY` strict path still excludes replay-only admission or parking behavior.
- `strictPlaybookNone` means strict path did not retain a fireable playbook after confidence gating.
- `strictNoDisplacementRecovered` is meaningful only when the bounded strict extension later resolves
  into a valid playbook.
