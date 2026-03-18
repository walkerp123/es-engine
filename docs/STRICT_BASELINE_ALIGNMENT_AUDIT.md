# Strict Baseline Alignment Audit

## Purpose

This document records the Stage B alignment work that was actually delivered after the replay
integrity convergence pass.

This batch did not tune thresholds, loosen gates, or add replay exceptions back into
`FULL_FIDELITY`. The goal was narrower:

- make the strict baseline path traceable to BL.3
- make strict-path telemetry explicit enough to read long replays honestly
- remove dead or contradictory strict-path surfaces
- prove or document wiring for the major strict knobs

## Delivered Changes

### 1. Strict sweep qualification stayed structural and single-source

Classification:

- `spec alignment`

What is now true:

- strict baseline still requires a positive sweep signal
- strict baseline still requires `SWEEP_MIN_LEVELS` and `SWEEP_ZMIN`
- replay-only continuation remains excluded from `FULL_FIDELITY`

Evidence:

- `StrategyContext.handleSweepCluster(...)`
- `StrategyFsmStrictPathContractTest.strictSweepDecisionMatchesSpec()`

### 2. Strict sweep-into-abs and strict absorption failure buckets are separated

Classification:

- `spec alignment`
- `telemetry truth`

What is now true:

- structural failures stay in the sweep-into-abs bucket:
  - wrong side
  - not in range
  - stale
- absorption-quality failures stay in the no-absorption bucket:
  - `strictAbsNoObserved`
  - `strictAbsBelowFloor`
  - `strictAbsExpired`
  - `strictAbsInsufficientPersistence`

Evidence:

- `StrategyContext.classifyAbsorptionFailReason(...)`
- `DecisionTelemetry.recordStrictAbsorptionFailure(...)`
- `StrategyFsmStrictPathContractTest.strictSweepIntoAbsDecisionMatchesSpec()`
- `SweepIntoAbsorptionTest.strictAbsorptionExpiryAndPersistenceMatchSpec()`

### 3. Strict no-displacement remains one bounded contract

Classification:

- `spec alignment`
- `contradiction/dead-path cleanup`

What is now true:

- strict baseline gets at most one bounded no-displacement extension
- replay-era parked-zone / holdoff recycling remains excluded from `FULL_FIDELITY`
- strict recovery vs strict kill is now explicit in counters

Evidence:

- `StrategyFsm.resolveDistribution(...)`
- `StrategyFsm.strongNoDisplacementExtensionNs(...)`
- `NoDisplacementContractTest.strictNoDisplacementContractIsSingleAndBounded()`
- `StrategyFsmStrictPathContractTest.noReplayExceptionPathCanLeakIntoFullFidelityStrictPath()`

### 4. Strict playbook selection is explicit and deterministic

Classification:

- `spec alignment`

What is now true:

- strict path resolves to `FADE`, `VACUUM`, or explicit `NONE`
- low-confidence distribution resolves to explicit `NONE` instead of a hidden fallback
- TTL selection remains playbook-specific and unchanged semantically

Evidence:

- `StrategyFsm.resolveDistribution(...)`
- `PlaybookSelectionContractTest.strictPlaybookSelectionIsDeterministic()`
- `PlaybookSelectionContractTest.strictPathParametersActuallyDriveBehavior()`

### 5. Late strict `DIST_CONF_LOW` vetoes now surface truthfully

Classification:

- `telemetry truth`
- `contradiction/dead-path cleanup`

Problem removed:

- `DIST_CONF_LOW` was being counted in `distConfLow`
- the explicit `rejectDistConfidence` surface was left dead

What changed:

- `DecisionTelemetry.onGateReject(DIST_CONF_LOW, ...)` now increments `rejectDistConfidence`

Evidence:

- `StrategyContext.DecisionTelemetry.onGateReject(...)`
- `PlaybookSelectionContractTest.strictLateFireVetoesAreNonRedundant()`

## Explicit Strict Telemetry Surfaces

The missing strict surfaces are now explicit in runtime-readable summaries instead of existing only
as buried counters.

### DecisionTelemetry surfaces

- `DecisionTelemetry.strictPathSummary()`
- `DecisionTelemetry.signalQualitySummary()`

These include the requested strict counters:

- `strictSweepQualified`
- `strictSweepIntoAbsPassed`
- `strictSweepIntoAbsFailed`
- `strictAbsNoObserved`
- `strictAbsBelowFloor`
- `strictAbsExpired`
- `strictAbsInsufficientPersistence`
- `strictNoDisplacementObserved`
- `strictNoDisplacementExpired`
- `strictNoDisplacementKilled`
- `strictNoDisplacementRecovered`
- `strictPlaybookFadeSelected`
- `strictPlaybookVacuumSelected`
- `strictPlaybookNone`

### Addon log surfaces

Strict-path summary is now emitted in:

- `NO_TRADES_DIAG` via `strictPathSummary=...`
- `ADMISSION` via `strictPathSummary=...`

The late confidence veto is also explicit in:

- `ALIVE` via `rejectDistConfidence=...`

## Parameter Wiring Audit

The audited strict-path knobs are either behavior-tested or directly wired in the bind/constructor
path without ambiguity.

| Knob family | Current wiring status | Evidence |
| --- | --- | --- |
| `ACTIVE_WINDOW_TICKS` | wired into signal-engine active window | `StrategyContext.bind(...)` |
| `SWEEP_MIN_LEVELS`, `SWEEP_ZMIN` | drive strict sweep qualification | `StrategyContext.handleSweepCluster(...)`, `StrategyFsmStrictPathContractTest.strictSweepDecisionMatchesSpec()` |
| `SWEEP_MAX_GAP_MS` | wired into sweep clustering gap | `StrategyContext.bind(...)` |
| `DIST_*` fields | drive distribution resolution and confidence gating | `StrategyContext.bind(...)`, `StrategyFsm.resolveDistribution(...)`, `PlaybookSelectionContractTest.strictPathParametersActuallyDriveBehavior()` |
| `ABS_ZABS_MIN` | drives strict absorption quality gate | `StrategyContext.bind(...)`, `StrategyFsm.validateAndMaybeFire(...)` |
| `ABS_MIN_PERSIST_MS`, `ABS_DECAY_HALF_LIFE_MS`, `ABS_DEPTH_TRADE_WINDOW_MS` | wired into absorption tracker / mode selection | `StrategyContext.bind(...)` |
| `ENTRY_TTL_*` | routed by playbook in FSM | `StrategyFsm.resolveDistribution(...)`, `PlaybookSelectionContractTest.strictPlaybookSelectionIsDeterministic()` |
| `MAX_HOLD_MS` | wired into position timeout handling | `StrategyContextOcoTest.maxHoldFlattensAndCancelsExits()` |
| `COOLDOWN_MS` | remains post-fire / reject cooldown input | `StrategyFsm`, existing lifecycle/entry-timeout tests |
| `STOP/TARGET` ticks for `FADE` / `VACUUM` | routed by selected playbook | `StrategyContextOcoTest.placesFadeBracketPrices()`, `StrategyContextOcoTest.placesVacuumBracketPrices()` |

Notes:

- this batch did not retune any strict knob
- the audit goal was wiring truth, not productivity tuning
- if a later batch finds a knob economically unhelpful, that is a separate decision from wiring truth

## Deferred On Purpose

Still deferred:

- threshold tuning for `SWEEP_ZMIN`, `ABS_ZABS_MIN`, `DIST_CONF_MIN`
- any change to ML gating semantics
- any change to replay validation semantics
- any profitability tuning for `FADE` or `VACUUM`
- any change to stop/target distances

## Acceptance Evidence

Focused strict-path tests now covering the delivered contract:

- `StrategyFsmStrictPathContractTest.strictSweepDecisionMatchesSpec()`
- `StrategyFsmStrictPathContractTest.strictSweepIntoAbsDecisionMatchesSpec()`
- `StrategyFsmStrictPathContractTest.noReplayExceptionPathCanLeakIntoFullFidelityStrictPath()`
- `NoDisplacementContractTest.strictNoDisplacementContractIsSingleAndBounded()`
- `PlaybookSelectionContractTest.strictPlaybookSelectionIsDeterministic()`
- `PlaybookSelectionContractTest.strictLateFireVetoesAreNonRedundant()`
- `PlaybookSelectionContractTest.strictPathParametersActuallyDriveBehavior()`
- `SweepIntoAbsorptionTest.strictAbsorptionExpiryAndPersistenceMatchSpec()`
- `DecisionTelemetryTest.strictPathSummaryIncludesExplicitAlignmentCounters()`
- `SignalQualityTelemetryTest.signalQualitySummaryFormatsCorrectly()`

## Current Read

After this batch:

- strict-path decision stages are documented end-to-end
- the previously missing strict telemetry surfaces are present
- the dead `rejectDistConfidence` surface is fixed
- `FULL_FIDELITY` strict path still does not inherit replay-only admission shaping
