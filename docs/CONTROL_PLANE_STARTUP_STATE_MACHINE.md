# ASD v12.2-BL.3 Control Plane Startup State Machine

## Purpose
This document defines when the control plane is allowed to call a config snapshot authoritative.

Detailed replay rebuild suppression policy lives in [REPLAY_REBUILD_GOVERNOR.md](/Users/harshith/Bookmap/es-engine/docs/REPLAY_REBUILD_GOVERNOR.md).

The goal is simple:
- no early "final" config line before replay/live mode is settled
- no hidden legacy-reset side effects pretending to be operator changes
- one bounded finalization path for startup and reload
- one authoritative runtime-truth source after finalization
- bounded replay auto-rebuild requests during integrity bursts
- replay recovery convergence judged by explicit failure, not raw anomaly chatter

## Phases
- `INITIALIZING`
  - addon banner and raw startup context only
  - no effective config should be treated as final yet

- `MODE_UNRESOLVED`
  - replay/live mode is not settled yet
  - startup may emit `CONFIG_EFFECTIVE_PROVISIONAL`
  - operator status must not imply the config is final

- `MODE_RESOLVED`
  - replay/live mode is known for the current phase
  - replay detection, timestamp-rewind eligibility, and runtime exec mode can now be evaluated truthfully

- `CONFIG_PROVISIONAL`
  - effective config snapshot emitted before mode resolution or before a reload/apply cycle completes
  - useful for diagnosis, not authoritative

- `CONFIG_FINAL`
  - authoritative requested/effective snapshot for the current startup/reload phase
  - this is the first line later tuning should trust
  - `execMode`, `replayDetected`, `forceReplay`, `replayValidationMode`, and `allowReplayTimestampRewind` must all come from the same finalized runtime-truth snapshot

- `RELOAD_PENDING`
  - startup-only changes or replay finalization require a reload/rebuild path
  - logs must show whether this is auto rebuild, api reload, or degraded apply

- `RELOAD_APPLIED`
  - a reload/rebuild completion path ran
  - startup-only changes are only cleared if they were truly applied

## Startup Flow
1. Initialize addon and classify mode as either:
   - immediately resolved
   - unresolved pending first runtime evidence
2. Build config and emit:
   - `CONFIG_EFFECTIVE_FINAL` if mode already resolved
   - `CONFIG_EFFECTIVE_PROVISIONAL` if mode is unresolved
3. On first runtime confirmation:
   - replay detected late: re-finalize once
   - live confirmed: finalize once
4. Emit `CONFIG_FINALIZED` once for that startup phase.

## Authoritative Runtime Truth
- Before finalization, status may be provisional.
- After finalization, runtime truth comes from one finalized snapshot, not ad hoc recomputation.
- These surfaces must agree after finalization:
  - `CONFIG_EFFECTIVE_FINAL`
  - `CONFIG_FINALIZED`
  - `[STATUS]`
  - `[ALIVE]`
  - `[DIAG]`
- Final truth rules:
  - if `replayDetected=true` or `forceReplay=true`, final `execMode` must not report `LIVE`
  - if rebuild is still in progress, status stays provisional/reloading rather than mixing old and new values

## Replay Detection
- Early replay detection:
  - startup can finalize immediately

- Late replay detection:
  - previous provisional snapshot is not authoritative
  - hidden replay maintenance settings may be absorbed
  - control plane re-finalizes once
  - repeated replay detections do not re-trigger the same finalization
  - the authoritative post-replay snapshot is emitted only after that single re-finalization path completes

## Stale Replay Settings
- Stale replay settings are absorbed only once per startup phase.
- The reset path is restricted to hidden/debug compatibility fields.
- Visible startup strategy fields are not rewritten by this reset path.

## Startup Profiles
The active profile is explicit in status/effective-config logs:
- `BASELINE_PROFILE`
- `RTH_PROFILE`
- `DEBUG_PROFILE`

Profile overrides are applied centrally and logged as requested vs effective differences.

## Apply / Reload
- `APPLY_REQUESTED`
  - operator pressed Apply & Reload

- `APPLY_DEFERRED`
  - nothing changed, or startup-only changes cannot actually be applied through the current path

- `RELOAD_STARTED`
  - control plane chose a concrete plan:
    - `API_RELOAD`
    - `DETERMINISTIC_REBUILD`

- `AUTO_REBUILD_REQUESTED`
  - integrity-triggered rebuild request accepted for the current alias/reason burst

- `AUTO_REBUILD_SUPPRESSED_DUPLICATE`
  - duplicate integrity-triggered rebuild request was suppressed inside the bounded dedupe or cooldown window

- `AUTO_REBUILD_SUPPRESSED_IN_PROGRESS`
  - duplicate integrity-triggered rebuild request was suppressed because a rebuild was already active

- `AUTO_REBUILD_ALLOWED_AFTER_COOLDOWN`
  - the same burst family became eligible again only after the post-completion cooldown expired

- `AUTO_REBUILD_ALLOWED_REASON_ESCALATION`
  - a materially stronger or different rebuild reason was allowed even though the prior rebuild family was still inside cooldown

- `REBUILD_REQUEST_REJECTED_INVALID_REASON`
  - the request was rejected because it did not carry a real typed integrity reason

- `RELOAD_SKIPPED_ALREADY_IN_PROGRESS`
  - duplicate rebuild request arrived while reload/rebuild was already active

- `RELOAD_COMPLETED`
  - completion path ran
  - startup-only changes are only cleared if the reload path truly applied them

- `CONFIG_FINALIZED`
  - authoritative final snapshot emitted after reload/apply or late mode resolution

## Replay Auto-Rebuild Dedupe
- Auto rebuild requests are deduped by:
  - alias
  - request mode
  - integrity reason class
  - integrity reason subtype
  - replay session generation
- Each accepted request also carries a `rebuildEpoch`, and the logs include:
  - `burstKey`
  - `rebuildEpoch`
  - `inFlight`
  - `suppressionDecision`
- The first request in a burst is logged as `AUTO_REBUILD_REQUESTED`.
- Later requests in the same burst are suppressed until:
  - rebuild starts, or
  - the dedupe window expires, or
  - the post-completion cooldown expires, or
  - the reason class/reason severity materially escalates
- Current reason classes are:
  - `ORPHAN_BURST`
  - `LIQUIDITY_BURST`
  - `TIMESTAMP_BURST`
  - `HARD_FAULT`
- `NONE/NONE` is not a valid auto-rebuild cause and must be rejected, not queued.
- This bounds replay rebuild churn without changing integrity semantics themselves.

## Replay Recovery Convergence
- Replay integrity recovery now separates:
  - anomaly observation/counting
  - rebuild eligibility
- Immediately after replay rebuild:
  - orphan/mismatch chatter is counted and logged
  - it does not automatically create another effective rebuild
- A new replay auto rebuild is allowed only after explicit recovery failure such as:
  - persistent orphan burst
  - persistent mismatch burst
  - failure to achieve a bounded stable OK window
- Replay auto rebuilds are further bounded by a per-session rebuild budget.
- Replay hard-fault rebuilds are also bounded separately, so repeated replay `CROSSED_BOOK` does not consume the whole session as if every observation were a fresh causal rebuild trigger.
- If the budget is exhausted, control-plane truth remains final and integrity stays blocked truthfully instead of thrashing through endless rebuilds.

## Replay Hard-Fault Finalization Discipline
- Final runtime truth remains authoritative during replay hard-fault recovery.
- Raw replay `CROSSED_BOOK` is logged as observed/suppressed first, not as an immediate effective rebuild cause after a recent rebuild.
- After recent replay rebuild:
  - `CROSSED_BOOK` inside the hard-fault quiet window is counted and suppressed
  - same-family hard-fault chatter is suppressed by burst memory
  - only explicit hard-fault recovery failure reasons may reopen effective auto rebuild
- If the hard-fault budget is exhausted, status stays final and integrity remains blocked truthfully instead of re-entering endless rebuild churn.

## Session Warning Dedupe
- The "settings from previous session loaded, disabling..." warning is deduped per alias and effective session generation.
- Warning delivery waits for a resolved alias so provisional `unknown` context does not create duplicate warning keys.
- The safety behavior is unchanged.
- The warning should only reappear when the alias or effective session meaningfully changes.

## Pending vs Staged vs Final
- `pending reload`
  - startup-only requested values differ from the last applied requested baseline

- `staged`
  - latched-until-flat values are accepted but not active yet

- `final`
  - requested/effective state for the current mode/reload phase is authoritative

## Operator Rule
For tuning and validation:
- ignore provisional startup lines
- trust only `CONFIG_EFFECTIVE_FINAL` + `CONFIG_FINALIZED`
- trust `ALIVE` / `DIAG` mode fields only after finalization, because they are then sourced from the same finalized runtime-truth snapshot
- if pending reload is non-zero after a degraded apply path, the startup-only change is not active yet
