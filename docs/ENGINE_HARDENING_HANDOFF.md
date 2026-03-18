# Engine Hardening Handoff

## Goal

Bring the engine to a state where:

- replay `FULL_FIDELITY` behavior is truthful and usable for diagnosis
- PAPER execution/accounting is coherent
- blocker counts reflect real engine behavior, not replay/book/plumbing artifacts
- BL.3/spec alignment can be judged from runtime evidence, not only local tests

Related audit:

- `/Users/harshith/Bookmap/es-engine/docs/REPLAY_FIDELITY_AUDIT.md`

## Current Status

We are no longer primarily fixing replay plumbing. Most of the large replay/runtime lies have been removed. The remaining work is mostly core engine behavior, with some residual replay-soft integrity chatter depending on tape.

Current built artifact:

- `/Users/harshith/Bookmap/es-engine/bookmap-addon/build/libs/asd-v12.2.2-addon.jar`

Important caution:

- Do not use every session equally for blocker diagnosis.
- Bad sessions include:
  - startup-only sessions
  - EOF / empty-book tails
  - sessions already in `IN_TRADE` / `EXIT_PENDING`
- Best validation session:
  - same tape
  - `warmupSamples > 200`
  - mostly flat / not already in a live position
  - one clean post-warmup `ALIVE` line is enough

## What Has Been Fixed

### 1. Replay / Runtime Truthfulness

These were the major replay lies that were fixed or materially reduced:

- replay rebuild lifecycle and status coherence
- replay-clear orphan churn
- displaced-touch inside-spread trade mismatch noise
- replay-benign cancel / replace / trade mismatch suppression
- false integrity/trading mismatch reporting
- mutable live state leaking into deferred validation

Subsystems touched:

- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/replay/`
- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/book/`
- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/integrity/`
- `/Users/harshith/Bookmap/es-engine/bookmap-addon/src/main/java/com/asd/v12_2/bookmap/AsdAddon.java`

### 2. Sweep / Absorption / Distribution Snapshot Truth

Deferred validation now relies on frozen per-sweep state instead of drifting live state:

- frozen local absorption snapshot
- frozen distribution snapshot
- frozen armed ML feature snapshot

This closed a long series of false outcomes caused by live drift between arming and validation.

Main files:

- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/signals/AsdSignalEngine.java`
- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyContext.java`
- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyFsm.java`
- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/stats/FeatureSet.java`

### 3. PAPER Execution / Accounting

PAPER accounting is coherent on exercised tapes now.

We previously had inconsistent states like:

- `paperTrades=1`
- but `paperEntryFills=0`
- and `exec fills=0`

That path was fixed. Current good execution-proof sessions show coherent states such as:

- one send
- one entry fill
- no closed trade yet

Main files:

- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/exec/PaperExecutionAdapter.java`
- `/Users/harshith/Bookmap/es-engine/core/src/main/java/com/asd/v12_2/core/strategy/StrategyContext.java`
- `/Users/harshith/Bookmap/es-engine/bookmap-addon/src/main/java/com/asd/v12_2/bookmap/AsdAddon.java`

### 4. Local Churn Suppression / Parked Zones

We added local-zone replay suppression and later real parked-zone latches for repeated truthful no-trade outcomes:

- `wrong_side`
- `score_below`
- `stale`
- `NO_DISPLACEMENT`
- `P_DIR_LOW`
- `P_FILL_LOW`

This reduced the engine repeatedly re-arming the same local bad zones.

Important counters already in telemetry:

- `suppressedNoDisplacementRearm`
- `suppressedWrongSideRearm`
- `suppressedScoreBelowRearm`
- `suppressedStaleRearm`
- `suppressedPDirRearm`
- `suppressedPFillRearm`
- `parkedZoneHits`
- `parkedZoneMinorAnchorDriftIgnored`
- `parkedZoneReleasedByExpiry`
- `parkedZoneReleasedByDelta`
- `parkedZoneReleasedByAnchorShift`
- `parkedZoneReleasedByMajorAnchorShift`
- `parkedZoneExtendedOnHit`
- `parkedZoneStrongDurationApplied`
- `frozenLocalEndTouchTruthUsed`

## What Has Been Proven vs Not Proven

### Proven

- The replay-soft integrity relaxation mechanisms exist and fire in runtime.
- Frozen per-sweep state is being used in runtime.
- PAPER execution can send and fill on some tapes.
- Replay-benign book/trade anomalies have been cut down materially.
- Local churn controls are active and measurable.

### Not Yet Proven

- A clean, consistent reduction of `blockIntegrity` across all tape types
- A clean, consistent reduction of `blockSweepNotIntoAbs` across all tape types
- That the remaining no-trade outcome is predominantly ML rather than selection behavior
- Full BL.3 sign-off from runtime evidence

## Best Stable Blocker Baselines So Far

These are the most useful post-warmup flat-ish baselines to steer from.

### Baseline A

Log:

- `/Users/harshith/Library/Application Support/Bookmap/Logs/log_20260309_122101_046-common-01.txt`

Post-warmup read:

- `blockIntegrity=1432`
- `blockSweepNotIntoAbs=829`
- `noDisplacement=158`
- `blockNoAbs=70`
- `blockCooldown=144`

Integrity split:

- `integritySuspectTransitionsOrphanUpdate=50`
- `integritySuspectTransitionsLiquidityMismatch=74`

### Baseline B

Log:

- `/Users/harshith/Library/Application Support/Bookmap/Logs/log_20260309_090545_188-common-02.txt`

Post-warmup read:

- `blockIntegrity=27200`
- `blockSweepNotIntoAbs=1519`
- `blockNoAbs=214`
- `noDisplacement=255`

This one was strongly orphan-heavy and is useful mainly as a “bad case” reference.

### Baseline C

Log:

- `/Users/harshith/Library/Application Support/Bookmap/Logs/log_20260308_211323_417-common-01.txt`

Post-warmup read:

- `blockIntegrity=1069`
- `blockSweepNotIntoAbs=603`
- `noDisplacement=355`
- `blockNoAbs=106`

### Most Recent Clean Selection-Focused Baseline

Log:

- `/Users/harshith/Library/Application Support/Bookmap/Logs/log_20260308_200216_156-common-01.txt`

Post-warmup read:

- `blockSweepNotIntoAbs=911`
- `blockNoAbs=470`
- `noDisplacement=445`
- `blockIntegrity=341`
- `blockCooldown=16`

This is useful because it shows the system after a lot of replay-plumbing fixes, when selection behavior became dominant.

## Sessions To Avoid For Blocker Steering

Do not use these as primary blocker baselines:

- EOF / empty-book tail sessions
  - example:
    - `/Users/harshith/Library/Application Support/Bookmap/Logs/log_20260309_140047_171-common-03.txt`
- sessions already in `IN_TRADE` / `EXIT_PENDING`
  - example:
    - `/Users/harshith/Library/Application Support/Bookmap/Logs/log_20260309_224911_600-common-01.txt`
- startup-only sessions where highest verified `warmupSamples` is still far below `200`

## Current Remaining Problems

These are the real remaining engine problems.

### 1. Residual Replay-Soft Integrity

Still varies by tape. Sometimes it is orphan-dominant, sometimes mixed orphan + mismatch.

Recent additions:

- tiny / medium / burst replay chatter tiers
- recent orphan burst memory
- recent mismatch burst memory
- replay-soft fast recovery
- per-interval severity counters

But blocker reduction is tape-dependent and not yet uniformly good enough.

### 2. Sweep Gating

Still one of the main blockers on most clean tapes:

- `wrong_side`
- `score_below`
- `stale`
- smaller `not_in_range`

At this point, many of these are believed to be truthful rather than detector lies.

### 3. `NO_ABSORPTION` / `score_below`

Still material on some tapes even after local-anchor fixes and parked-zone handling.

### 4. `NO_DISPLACEMENT`

Now believed mostly truthful, not mutable-state noise.
We already:

- return it truthfully to `WATCHING`
- added strong observation extension
- added local parking / suppression

It is no longer the first place to spend cycles unless a tape clearly shows it dominating.

### 5. ML

`P_DIR_LOW` is now visible as a real downstream gate on some tapes, but it is still not the first target in most sessions.

## Recommended Validation Workflow Going Forward

To save time:

1. Make one bundled code pass.
2. Run one replay only.
3. Stop after one clean post-warmup `ALIVE`.
4. Do not run full RTH unless:
   - validating end-to-end trade lifecycle
   - or verifying a tape-specific behavior that only appears late

Use tapes that:

- reach `warmupSamples > 200` reasonably quickly
- stay mostly flat for blocker diagnosis
- do not immediately enter `IN_TRADE`

## Recommended Next Work

If continuing from this handoff, the next highest-value work is:

1. Integrity-first, but only if the chosen tape is integrity-dominant
   - mixed orphan + mismatch replay-soft handling
   - per-interval severity, not cumulative total driven

2. Otherwise selection-first
   - one more bundled sweep / no-absorption pass
   - no tolerance widening
   - no ML tuning first

3. Keep ML untouched until:
   - integrity is clearly secondary
   - sweep / no-absorption are clearly secondary
   - real resolved passes are the main blocker

## Practical Prompt For Next Session

If starting fresh, use this:

> Continue engine hardening from `docs/ENGINE_HARDENING_HANDOFF.md`. Treat replay plumbing as mostly fixed. Use only clean post-warmup flat-ish sessions for blocker diagnosis. Avoid EOF/empty-book tails and sessions already in-trade. Prioritize bundled changes over narrow one-fix loops. Current artifact is `bookmap-addon/build/libs/asd-v12.2.2-addon.jar`.
