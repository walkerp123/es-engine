# ASD v12.2-BL.3 Operator UI Contract

## Purpose
The operator UI is intentionally smaller than the full internal config surface. A visible control is only allowed to remain in the main UI if:
- it is part of BL.3 baseline operation
- it has an explicit mutability class
- requested and effective values can be reported honestly
- Apply/Reload behavior is deterministic

The detailed field-by-field inventory lives in [CONFIG_PARAMETER_CATALOG.md](/Users/harshith/Bookmap/es-engine/docs/CONFIG_PARAMETER_CATALOG.md).
The startup/reload phase model lives in [CONTROL_PLANE_STARTUP_STATE_MACHINE.md](/Users/harshith/Bookmap/es-engine/docs/CONTROL_PLANE_STARTUP_STATE_MACHINE.md).
Replay rebuild suppression policy lives in [REPLAY_REBUILD_GOVERNOR.md](/Users/harshith/Bookmap/es-engine/docs/REPLAY_REBUILD_GOVERNOR.md).

## Mutability Classes
- `STARTUP_ONLY`: read during startup or rebuild only. Changing it while running does not hot-apply. It contributes to `pending reload`.
- `RUNTIME_MUTABLE`: hot-applies without rebuild. The addon logs when it activates.
- `LATCHED_UNTIL_FLAT`: the request can be staged while non-flat or while a working entry exists. It becomes effective only once flat/idle, and that activation is logged.
- `DEBUG_ONLY`: hidden from the main operator UI. These controls are compatibility/debug controls, not normal operator knobs.

## Main UI Controls
### Runtime / operator controls
- `ENABLED`: runtime mutable. Turns the engine lifecycle on or off.
- `SMOKE_TEST_MODE`: runtime mutable. Keeps the engine alive but prevents order sending.
- `DIAGNOSTICS_ENABLED`: runtime mutable. Enables recurring diagnostics logs.
- `NO_TRADES_TRIAGE_SEC`: runtime mutable. Controls no-trades triage cadence.
- `APPLY_AND_RELOAD`: runtime action control. Edge-triggered. If there are no pending startup-only deltas, it is a no-op and logs honestly.
- `AUTO_REENABLE_AFTER_RELOAD`: runtime mutable. Controls whether the addon re-enables itself after a successful reload/rebuild cycle.
- `INFO`: system-owned status text. It is visible for operators, but the addon owns its content and overwrites stale/manual edits.

### Startup strategy controls
These remain in the main UI but are `STARTUP_ONLY`:
- `ACTIVE_WINDOW_TICKS`
- `STOP_MIN_LEVELS`
- `SWEEP_MAX_GAP_MS`
- `DISTRIBUTION_WINDOW_MS`
- `DIST_REFILL_HIGH`
- `DIST_REFILL_LOW`
- `DIST_CONF_MIN`
- `SWEEP_ZMIN`
- `ABS_ZABS_MIN`
- `ABS_MIN_PERSIST_MS`
- `ABS_DECAY_HALF_LIFE_MS`
- `ABS_MODE`
- `ABS_DEPTH_TRADE_WINDOW_MS`
- `ICEBERG_RELOAD_MODE`
- `IMPACT_PROX_TICKS`
- `ORDER_QTY`
- `STOP_TICKS_FADE`
- `TARGET_TICKS_FADE`
- `STOP_TICKS_VACUUM`
- `TARGET_TICKS_VACUUM`
- `COOLDOWN_MS`
- `MAX_CONSEC_STOPS`
- `MAX_REJECTS_PER_MIN`
- `MAX_TRADES_PER_5MIN`
- `MAX_INVENTORY`
- `VOT_DIR_MARKOUT_THRESHOLD_TICKS`
- `VOT_FILL_HORIZON_MS`
- `VOT_TOXICITY_HORIZON_MS`
- `VOT_TOXICITY_MAE_THRESHOLD_TICKS`
- `MARKOUT_HORIZON_MS`
- `MARKOUT_GUARDRAIL_WINDOW`
- `GAMMA_DIR`
- `GAMMA_FILL`
- `MODEL_WARMUP_SAMPLES`
- `ENTRY_TTL_MS_PASSIVE`
- `ENTRY_TTL_MS_MARKETABLE`
- `MAX_ENTRY_SLIPPAGE_TICKS`
- `MAX_HOLD_MS`
- `REPLAY_VALIDATION_MODE`

## Hidden / debug-only controls
The following controls are no longer in the normal operator surface:
- replay forcing and replay ML debug controls
- deprecated legacy threshold fields
- session/lunch legacy gating controls
- capture/proof/debug instrumentation controls
- schema/reset/test-order controls
- absorption/selection bypass controls

These remain documented and classified in the parameter catalog, but they are hidden from the main operator UI so they do not contaminate normal tuning.

## Apply / Reload
`Apply & Reload` is honest and deterministic:
- If there are no pending `STARTUP_ONLY` deltas, pressing it is a no-op and logs that nothing changed.
- If there are pending `STARTUP_ONLY` deltas and `api.reload()` is available, the addon requests a reload.
- If a full reload is unavailable or degraded, the addon falls back to the deterministic replay rebuild path and logs that explicitly.
- When the addon rebuilds, it logs `APPLY_REQUESTED`, `AUTO_REBUILD_REQUESTED`, `AUTO_REBUILD_SUPPRESSED_DUPLICATE`, `AUTO_REBUILD_SUPPRESSED_IN_PROGRESS`, `AUTO_REBUILD_ALLOWED_AFTER_COOLDOWN`, `AUTO_REBUILD_ALLOWED_REASON_ESCALATION`, `REBUILD_REQUEST_REJECTED_INVALID_REASON`, `RELOAD_STARTED`, `RELOAD_SKIPPED_ALREADY_IN_PROGRESS`, `RELOAD_COMPLETED`, `CONFIG_EFFECTIVE_PROVISIONAL`, `CONFIG_EFFECTIVE_FINAL`, and `CONFIG_FINALIZED` as applicable.
- Startup-only changes are only cleared when the control plane can honestly mark them applied.

## Staged
`Staged` means:
- the requested value has been accepted by the control plane
- the value is not yet effective
- the addon is waiting for `flat + no working entry`
- when the condition clears, the addon logs `latched-active`

In this batch, `ABS_GATE_ENABLED` is the hidden `LATCHED_UNTIL_FLAT` control used to keep control-plane staging honest without pretending a non-flat change applied immediately.

## Effective Config
`Effective config` is the runtime value actually in force after:
- mode resolution
- startup profile selection
- hidden legacy detach/ignore rules
- startup-only reload boundaries
- staged-latched activation
- explicit startup profile overrides

`Requested config` is the current UI/settings value. The addon logs both, and explicitly reports:
- `controlPlanePhase`
- `activeProfile`
- `runtimeConfigDiffers`
- `pendingReloadCount`
- `stagedCount`
- override reasons

The first startup snapshot can be `PROVISIONAL` while replay/live mode is unresolved. The control plane emits a `FINAL` snapshot only after mode resolution is settled for that phase.
After finalization, the displayed runtime mode fields come from one authoritative runtime-truth snapshot. `CONFIG_EFFECTIVE_FINAL`, `CONFIG_FINALIZED`, `STATUS`, `ALIVE`, and `DIAG` should all agree on `replayDetected`, `forceReplay`, `replayValidationMode`, `execMode`, and `allowReplayTimestampRewind`.

## Replay vs Live
- `FULL_FIDELITY` and `SIGNAL_VALIDATION` semantics are unchanged by this batch.
- Replay can still force `PAPER` execution when replay/live support requires it.
- Once replay is resolved and finalization completes, operator-visible `execMode` must reflect that effective runtime mode and must not continue to advertise `LIVE` from stale pre-rebuild state.
- Replay detection can still make requested replay flags differ from effective runtime flags, but those differences are now logged explicitly and only the final control-plane snapshot should be treated as authoritative.

## Auto Rebuilds
- Integrity-triggered replay rebuilds are deduped by alias + request mode + reason class + reason subtype + replay-session generation.
- Raw replay anomalies such as `ORPHAN_UPDATE` and `LIQUIDITY_MISMATCH` are counted/logged first; they do not directly create new effective rebuilds after a recent rebuild.
- The first accepted request is logged as `AUTO_REBUILD_REQUESTED`.
- Duplicate requests in the same burst are either suppressed silently or logged as `AUTO_REBUILD_SUPPRESSED_DUPLICATE`.
- If a rebuild is already in progress, the control plane suppresses the duplicate as `AUTO_REBUILD_SUPPRESSED_IN_PROGRESS`.
- After rebuild completion, the same burst family must wait through a short cooldown unless a materially stronger or different reason class emerges.
- After a recent rebuild, a new effective replay rebuild requires explicit recovery failure such as:
  - `RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST`
  - `RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST`
  - `RECOVERY_FAILED_NO_STABLE_OK_WINDOW`
  - `RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK`
  - `RECOVERY_FAILED_NO_STABLE_OK_AFTER_HARD_FAULT`
  - `RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD`
- Every accepted or suppressed auto-rebuild line includes the burst key and rebuild epoch so the causal flow is readable.
- `NONE/NONE` is not a valid rebuild cause. It is rejected as `REBUILD_REQUEST_REJECTED_INVALID_REASON`.
- Replay recovery also has a bounded rebuild budget. Once exhausted, anomalies continue to log truthfully but automatic rebuild escalation stops.
- Replay hard-fault rebuilds have their own bounded budget and telemetry, so repeated replay `CROSSED_BOOK` observation is visible without necessarily consuming the full replay recovery budget.
- This does not relax integrity policy; it only bounds control-plane churn and logging noise.

## Debug-only controls
Debug-only controls remain in code only when they are still needed for:
- compatibility with older workspaces
- proof/debug capture
- one-off diagnostic runs
- baseline-contract verification

They are hidden because they are not normal operator controls and should not appear as live tuning knobs.

Legacy hidden fields such as `VALIDATION_MODE`, `CONFLUENCE_THRESHOLD`, `KEY_LEVEL_TOLERANCE_TICKS`, `MAX_REJECTIONS`, `SESSION_GATING`, and `BLOCK_LUNCH` are no longer part of the baseline config path. If they are present in an older workspace, the control plane logs that they were ignored or quarantined.

The previous-session safety warning is also deduped now. The addon still disables itself safely when old session settings are loaded, but it should only emit that warning once per resolved alias and effective session generation until the disabled state meaningfully resets, instead of spamming every replay rewind or reload churn cycle.
