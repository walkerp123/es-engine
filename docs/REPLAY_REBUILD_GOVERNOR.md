# ASD v12.2-BL.3 Replay Rebuild Governor

## Purpose
This governor bounds replay-triggered rebuild churn without changing integrity semantics.

It exists to answer one question cleanly:
- when replay integrity/orphan chatter arrives in bursts, which rebuild request is real and which ones are duplicates?

Replay recovery convergence details live in [REPLAY_RECOVERY_CONVERGENCE.md](/Users/harshith/Bookmap/es-engine/docs/REPLAY_RECOVERY_CONVERGENCE.md).

## Governor Key
Each replay auto-rebuild burst family is keyed by:
- alias / symbol
- request mode
- integrity reason class
- integrity reason subtype
- replay session generation

The log-visible `burstKey` is:
- `burstFamily + rebuildEpoch`

## Valid Reasons
- `NONE/NONE` is not a valid auto-rebuild cause.
- Invalid requests are rejected as `REBUILD_REQUEST_REJECTED_INVALID_REASON`.
- A normal `AUTO_REBUILD_REQUESTED` line must always carry a real reason class and reason subtype.
- Raw replay anomaly reasons like `ORPHAN_UPDATE` and `LIQUIDITY_MISMATCH` are observation reasons, not rebuild-eligibility reasons.
- Post-rebuild replay auto rebuild is allowed only from explicit recovery-failure reasons such as:
  - `RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST`
  - `RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST`
  - `RECOVERY_FAILED_NO_STABLE_OK_WINDOW`
  - `RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK`
  - `RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT`
  - `RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD`

## Lifecycle
The intended causal flow is:
1. `AUTO_REBUILD_REQUESTED`
2. `RELOAD_STARTED`
3. `RELOAD_COMPLETED`
4. `CONFIG_FINALIZED`

Suppression branches are:
- `AUTO_REBUILD_SUPPRESSED_DUPLICATE`
- `AUTO_REBUILD_SUPPRESSED_IN_PROGRESS`
- `RELOAD_SKIPPED_ALREADY_IN_PROGRESS`

Allowance branches after a previous completion are:
- `AUTO_REBUILD_ALLOWED_AFTER_COOLDOWN`
- `AUTO_REBUILD_ALLOWED_REASON_ESCALATION`

## Suppression Policy
- Same burst family inside the short duplicate window:
  - suppress as duplicate
- Same burst family while rebuild is already active:
  - suppress as in-progress
- Same burst family immediately after rebuild completion:
  - suppress during the post-completion cooldown
- Same burst family after a recent rebuild but before explicit recovery failure:
  - count/log anomalies only
  - do not issue a new effective rebuild

This prevents one orphan/liquidity burst from creating many effective rebuilds.

## Cooldown + Escalation
- After an auto rebuild completes, the same burst family enters a short cooldown.
- During cooldown, the same family is suppressed.
- Cooldown may be bypassed only when:
  - the reason class materially changes, or
  - the reason severity materially escalates

Current severity shape:
- `ORPHAN_UPDATE`, `TIMESTAMP_JITTER`: lowest
- `LIQUIDITY_MISMATCH`: medium
- `RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST`: medium-high
- `RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST`: high
- `CROSSED_BOOK`, `RECOVERY_FAILED_NO_STABLE_OK_WINDOW`, `RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK`: higher
- `RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT`, `RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD`: highest replay hard-fault failures
- `NEGATIVE_SIZE`, `OVERFLOW`, `SEQUENCE_GAP`: highest

## Recovery Budget
- Replay auto rebuilds are also bounded by a per-alias/session budget.
- Replay hard-fault rebuilds are bounded separately so repeated replay `CROSSED_BOOK` does not consume the full session budget as if every raw hard-fault observation were a new causal rebuild trigger.
- When the budget is exhausted:
  - anomalies continue to be counted and logged
  - integrity can remain blocked truthfully
  - automatic rebuild escalation stops
- ALIVE/diagnostic telemetry exposes:
  - `replayRecoveryBudgetUsed`
  - `replayRecoveryBudgetRemaining`
  - `replayRecoveryBudgetExhausted`
  - `lastRecoveryFailureReason`
  - `replayHardFaultBudgetUsed`
  - `replayHardFaultBudgetRemaining`
  - `replayHardFaultBudgetExhausted`
  - `lastHardFaultRecoveryFailureReason`

## Rebuild Epoch
- `rebuildEpoch` increments per effective rebuild start.
- It is included in log lines so request/start/complete/finalize can be tied together.
- Duplicate suppressed requests must not advance the epoch.

## Session Warning Dedupe
- The previous-session trading-strategy warning is deduped per alias and effective session generation.
- Rewinds and rebuild churn must not re-emit the same warning endlessly.
- The warning can reappear only after the disabled state meaningfully resets.

## Operator Interpretation
For replay control-plane debugging:
- trust `AUTO_REBUILD_REQUESTED` as the effective request line
- treat `AUTO_REBUILD_SUPPRESSED_*` as noise bounded by governor policy, not as real work
- use `rebuildEpoch` to track whether a request actually caused a new rebuild
- reject any run as control-plane-clean if `NONE/NONE` rebuild requests appear
