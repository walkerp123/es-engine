# ASD v12.2-BL.3 Config Parameter Catalog

## Legend
- Mutability: `STARTUP_ONLY`, `RUNTIME_MUTABLE`, `LATCHED_UNTIL_FLAT`, `DEBUG_ONLY`
- Surface: `visible`, `hidden`, `removed`
- Decision: `keep`, `hide`, `remove`, `merge`

## Main UI Parameters
| Field | UI label | Default | Code path | Effective behavior | Mutability | Surface | Decision | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `ENABLED` | Enable engine | `true` | `AsdAddon.logEnabledStatus -> StrategyContext.setEnabled` | operator enable/disable lifecycle flag | `RUNTIME_MUTABLE` | `visible` | `keep` | live+replay |
| `ACTIVE_WINDOW_TICKS` | Active window ticks | `32` | `AsdAddon.buildParams -> EngineConfig.activeWindowTicks` | startup detector window size | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `STOP_MIN_LEVELS` | Min levels cleared | `3` | `AsdAddon.buildParams -> EngineConfig.minLevelsCleared` | startup sweep qualification floor | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `SWEEP_MAX_GAP_MS` | Sweep max inter-trade gap (ms) | `2` | `AsdAddon.buildParams -> EngineConfig.sweepMaxGapMs` | startup sweep clustering gap | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `DISTRIBUTION_WINDOW_MS` | Distribution window (ms) | `5` | `AsdAddon.buildParams -> EngineConfig.distWindowMs` | startup distribution window | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `DIST_REFILL_HIGH` | Distribution refill high | `0.7` | `AsdAddon.buildParams -> EngineConfig.distRefillHigh` | startup refill threshold | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `DIST_REFILL_LOW` | Distribution refill low | `0.3` | `AsdAddon.buildParams -> EngineConfig.distRefillLow` | startup refill threshold | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `DIST_CONF_MIN` | Distribution confidence min | `0.50` | `AsdAddon.buildParams -> EngineConfig.distConfMin` | startup distribution gate | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `SWEEP_ZMIN` | Sweep z-min | `2.0` | `AsdAddon.buildParams -> EngineConfig.zSweepMin` | startup sweep z gate | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `ABS_ZABS_MIN` | Absorption zAbs min | `2.5` | `AsdAddon.buildParams -> EngineConfig.zAbsMin` | startup absorption z gate | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `ABS_MIN_PERSIST_MS` | Absorption min persist (ms) | `0` | `AsdAddon.buildParams -> EngineConfig.absMinPersistMs` | startup persistence gate | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `ABS_DECAY_HALF_LIFE_MS` | Absorption decay half-life (ms) | `250` | `AsdAddon.buildParams -> EngineConfig.absDecayHalfLifeMs` | startup absorption decay | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `ABS_MODE` | Absorption mode | `AUTO` | `AsdAddon.buildParams -> EngineConfig.absorptionMode` | startup absorption mode | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `ABS_DEPTH_TRADE_WINDOW_MS` | Absorption depth-trade window (ms) | `300` | `AsdAddon.buildParams -> EngineConfig.absDepthTradeWindowMs` | startup depth-trade window | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `ICEBERG_RELOAD_MODE` | Iceberg reload mode | `AUTO` | `AsdAddon.buildParams -> EngineConfig.icebergReloadMode` | startup iceberg mode | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `IMPACT_PROX_TICKS` | Impact proximity ticks | `2` | `AsdAddon.buildParams -> EngineConfig.impactProximityTicks` | startup impact proximity | `STARTUP_ONLY` | `visible` | `keep` | legacy key-level tolerance can merge into this, logged |
| `ORDER_QTY` | Default quantity | `1` | `AsdAddon.buildParams -> EngineConfig.defaultQty` | startup order size | `STARTUP_ONLY` | `visible` | `keep` | baseline execution config |
| `STOP_TICKS_FADE` | Stop ticks fade | `2` | `AsdAddon.buildParams -> EngineConfig.stopTicksFade` | startup FADE stop | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `TARGET_TICKS_FADE` | Target ticks fade | `2` | `AsdAddon.buildParams -> EngineConfig.targetTicksFade` | startup FADE target | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `STOP_TICKS_VACUUM` | Stop ticks vacuum | `5` | `AsdAddon.buildParams -> EngineConfig.stopTicksVacuum` | startup VACUUM stop | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `TARGET_TICKS_VACUUM` | Target ticks vacuum | `8` | `AsdAddon.buildParams -> EngineConfig.targetTicksVacuum` | startup VACUUM target | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `COOLDOWN_MS` | Cooldown (ms) | `500` | `AsdAddon.buildParams -> EngineConfig.cooldownMs` | startup cooldown | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `MAX_CONSEC_STOPS` | Max consecutive losses | `3` | `AsdAddon.buildParams -> EngineConfig.maxConsecutiveLosses` | startup risk cap | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `MAX_REJECTS_PER_MIN` | Max rejects per minute | `5` | `AsdAddon.buildParams -> EngineConfig.maxRejectsPerMin -> RiskManager` | startup reject risk limit | `STARTUP_ONLY` | `visible` | `keep` | wiring tested |
| `MAX_TRADES_PER_5MIN` | Max trades per 5 min | `10` | `AsdAddon.buildParams -> EngineConfig.maxTradesPer5Min -> RiskManager` | startup trade-count risk limit | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `MAX_INVENTORY` | Max position | `1` | `AsdAddon.buildParams -> EngineConfig.maxPosition -> RiskManager` | startup inventory limit | `STARTUP_ONLY` | `visible` | `keep` | wiring tested |
| `VOT_DIR_MARKOUT_THRESHOLD_TICKS` | Direction label ticks | `0.5` | `AsdAddon.buildParams -> EngineConfig.dirLabelTicks` | startup VOT label config | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `VOT_FILL_HORIZON_MS` | Fill window (ms) | `2000` | `AsdAddon.buildParams -> EngineConfig.fillWindowMs` | startup VOT fill horizon | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `VOT_TOXICITY_HORIZON_MS` | Tox window (ms) | `500` | `AsdAddon.buildParams -> EngineConfig.toxWindowMs` | startup VOT toxicity horizon | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `VOT_TOXICITY_MAE_THRESHOLD_TICKS` | Tox MAE ticks | `2` | `AsdAddon.buildParams -> EngineConfig.toxMaeTicks` | startup VOT toxicity threshold | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `MARKOUT_HORIZON_MS` | Markout horizon (ms) | `1000` | `AsdAddon.buildParams -> EngineConfig.markoutHorizonMs` | startup VOT markout horizon | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `MARKOUT_GUARDRAIL_WINDOW` | Markout guardrail window | `200` | `AsdAddon.buildParams -> EngineConfig.markoutGuardrailWindow` | startup markout guardrail | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `GAMMA_DIR` | Gamma dir | `0.55` | `AsdAddon.buildParams -> EngineConfig.gammaDir` | startup P_dir threshold | `STARTUP_ONLY` | `visible` | `keep` | can differ from requested via legacy overrides, logged |
| `GAMMA_FILL` | Gamma fill | `0.60` | `AsdAddon.buildParams -> EngineConfig.gammaFill` | startup P_fill threshold | `STARTUP_ONLY` | `visible` | `keep` | can differ from requested via legacy overrides, logged |
| `MODEL_WARMUP_SAMPLES` | Model warmup samples | `200` | `AsdAddon.buildParams -> EngineConfig.modelWarmupSamples` | startup warmup requirement | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `ENTRY_TTL_MS_PASSIVE` | Entry TTL passive (ms) | `250` | `AsdAddon.buildParams -> EngineConfig.entryTtlMsPassive` | startup passive entry TTL | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `ENTRY_TTL_MS_MARKETABLE` | Entry TTL marketable (ms) | `50` | `AsdAddon.buildParams -> EngineConfig.entryTtlMsMarketable` | startup marketable entry TTL | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `MAX_ENTRY_SLIPPAGE_TICKS` | Max entry slippage (ticks) | `0` | `AsdAddon.buildParams -> EngineConfig.maxEntrySlippageTicks` | startup slippage cap | `STARTUP_ONLY` | `visible` | `keep` | BL.3 baseline |
| `MAX_HOLD_MS` | Max hold (ms) | `1500` | `AsdAddon.buildParams -> EngineConfig.maxHoldMs` | startup max hold | `STARTUP_ONLY` | `visible` | `keep` | may differ under active startup profile, logged |
| `REPLAY_VALIDATION_MODE` | Replay validation mode | `0/FULL_FIDELITY` | `AsdAddon.buildParams -> EngineConfig.replayValidationMode` | startup replay validation contract | `STARTUP_ONLY` | `visible` | `keep` | replay-only meaning, live unaffected |
| `SMOKE_TEST_MODE` | Smoke test mode (no orders) | `false` | `AsdAddon.updateSmokeTestMode -> StrategyContext.setSmokeTestMode` | hot smoke/no-order mode | `RUNTIME_MUTABLE` | `visible` | `keep` | live+replay |
| `DIAGNOSTICS_ENABLED` | Diagnostics enabled | `false` | `AsdAddon.logDiagnosticsIfNeeded` | hot diagnostics logging toggle | `RUNTIME_MUTABLE` | `visible` | `keep` | live+replay |
| `NO_TRADES_TRIAGE_SEC` | No trades triage sec | `60` | `AsdAddon.maybeLogNoTradesTriage` | hot triage interval | `RUNTIME_MUTABLE` | `visible` | `keep` | live+replay |
| `APPLY_AND_RELOAD` | Apply & Reload | `false` | `AsdAddon.pollApplyAndReloadButton` | edge-triggered action, not a persisted strategy value | `RUNTIME_MUTABLE` | `visible` | `keep` | no-op if no startup deltas |
| `AUTO_REENABLE_AFTER_RELOAD` | Auto re-enable after reload | `false` | `AsdAddon.pollApplyAndReloadButton / maybeRestoreEnabledAfterReload` | hot reload policy flag | `RUNTIME_MUTABLE` | `visible` | `keep` | live+replay |
| `INFO` | Info | `defaultInfo()` | `AsdAddon.refreshOperatorInfo` | system-owned status text | `RUNTIME_MUTABLE` | `visible` | `keep` | operator edits are overwritten |

## Hidden / Debug-only Parameters
| Field | UI label | Default | Code path | Effective behavior | Mutability | Surface | Decision | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `ICEBERG_CANCEL_ADD_HEURISTIC` | Iceberg cancel+add heuristic | `false` | `AsdAddon.buildParams -> EngineConfig.icebergReloadMode` | hidden compatibility input | `DEBUG_ONLY` | `hidden` | `hide` | debug/compat |
| `CONFLUENCE_THRESHOLD` | Confluence threshold | `0` | `AsdAddon.buildParams` | debug-only quarantined legacy field, ignored by baseline config path | `DEBUG_ONLY` | `hidden` | `hide` | logged if set |
| `VALIDATION_MODE` | Validation mode (lower thresholds) | `false` | `AsdAddon.buildParams` | debug-only quarantined legacy field, ignored by baseline config path | `DEBUG_ONLY` | `hidden` | `hide` | logged if set |
| `MAX_DAILY_LOSS` | Max daily loss | `0.0` | `AsdAddon.buildParams -> EngineConfig.maxDailyLoss -> RiskManager.setMaxDailyLoss` | hidden advanced risk cap | `RUNTIME_MUTABLE` | `hidden` | `hide` | wiring tested |
| `SESSION_GATING` | Session gating | `false` | `AsdAddon.buildParams` | debug-only quarantined legacy session gate, ignored by baseline config path | `DEBUG_ONLY` | `hidden` | `hide` | legacy/live only |
| `BLOCK_LUNCH` | Block lunch window | `false` | `AsdAddon.buildParams` | debug-only quarantined legacy session gate, ignored by baseline config path | `DEBUG_ONLY` | `hidden` | `hide` | legacy/live only |
| `SELECTION_ENABLED` | Selection enabled | `true` | `AsdAddon.initialize -> StrategyContext.setSelectionEnabled` | hidden debug bypass control | `DEBUG_ONLY` | `hidden` | `hide` | baseline verification only |
| `CAPTURE_ENABLED` | Capture enabled | `false` | `AsdAddon.buildParams -> EngineConfig.captureEnabled` | hidden capture pipeline toggle | `DEBUG_ONLY` | `hidden` | `hide` | debug/proof |
| `CAPTURE_PATH` | Capture path | `""` | `AsdAddon.buildParams -> EngineConfig.capturePath` | hidden capture path | `DEBUG_ONLY` | `hidden` | `hide` | debug/proof |
| `CAPTURE_ASYNC` | Capture async | `true` | `AsdAddon.buildParams -> EngineConfig.captureAsync` | hidden capture async flag | `DEBUG_ONLY` | `hidden` | `hide` | debug/proof |
| `CAPTURE_BUFFER_MB` | Capture buffer (MB) | `0` | `AsdAddon.buildParams -> EngineConfig.captureBufferBytes` | hidden capture sizing | `DEBUG_ONLY` | `hidden` | `hide` | debug/proof |
| `CAPTURE_POOL_SIZE` | Capture pool size | `0` | `AsdAddon.buildParams -> EngineConfig.captureQueueDepth` | hidden capture sizing | `DEBUG_ONLY` | `hidden` | `hide` | debug/proof |
| `PROOF_CAPTURE` | Proof capture mode | `false` | `AsdAddon.buildParams` | hidden proof capture toggle | `DEBUG_ONLY` | `hidden` | `hide` | debug/proof |
| `RESET_TO_SPEC_DEFAULTS` | Reset to spec defaults | `false` | `AsdAddon.resetToSpecDefaults` | hidden compatibility reset action for replay/debug fields only | `DEBUG_ONLY` | `hidden` | `hide` | no visible startup strategy fields are rewritten |
| `DEBUG_DECISIONS_N` | Debug decisions (first N) | `0` | `AsdAddon.buildParams -> EngineConfig.debugDecisionSamples` | hidden telemetry sampling | `DEBUG_ONLY` | `hidden` | `hide` | debug only |
| `DEBUG_DECISION_SAMPLE_RATE` | Debug decision sample rate | `1` | `AsdAddon.buildParams -> EngineConfig.debugDecisionSampleRate` | hidden telemetry sampling | `DEBUG_ONLY` | `hidden` | `hide` | debug only |
| `FORCE_REPLAY_MODE` | Force replay mode | `false` | `AsdAddon.buildParams -> EngineConfig.forceReplayMode` | hidden replay debug control | `DEBUG_ONLY` | `hidden` | `hide` | effective value can differ due to replay detection |
| `ENABLE_ML_IN_REPLAY` | Enable ML gates in replay | `false` | `AsdAddon.buildParams -> EngineConfig.enableMlInReplay` | hidden replay debug control | `DEBUG_ONLY` | `hidden` | `hide` | replay-only |
| `ALLOW_REPLAY_TIMESTAMP_REWIND` | Replay: allow timestamp rewind | `true` | `AsdAddon.buildParams -> EngineConfig.allowReplayTimestampRewind` | hidden replay debug control | `DEBUG_ONLY` | `hidden` | `hide` | only effective when replay is active |
| `SETTINGS_SCHEMA` | Settings schema | `0` | `AsdAddon.hasStaleReplaySettings / resetToSpecDefaults` | hidden workspace compatibility field | `DEBUG_ONLY` | `hidden` | `hide` | replay-only maintenance |
| `DEBUG_FORCE_ENTRY` | Debug force entry | `false` | `AsdAddon.updateDebugForceEntry -> StrategyContext.setDebugForceEntry` | hidden debug bypass control | `DEBUG_ONLY` | `hidden` | `hide` | debug only |
| `SEND_TEST_ORDER_ON_STARTUP` | Send test order on startup | `false` | `AsdAddon.maybeHandleStartupTestOrder` | hidden startup test control | `DEBUG_ONLY` | `hidden` | `hide` | debug only |
| `TEST_ORDER_OFFSET_TICKS` | Test order offset ticks | `5` | `AsdAddon.maybeHandleStartupTestOrder` | hidden startup test control | `DEBUG_ONLY` | `hidden` | `hide` | debug only |
| `AUTO_ENABLE_IN_REPLAY` | Auto-enable in replay | `true` | `AsdAddon.isEffectivelyEnabled` | hidden replay convenience control | `DEBUG_ONLY` | `hidden` | `hide` | replay only |
| `ABS_GATE_ENABLED` | Absorption gate enabled | `true` | `AsdAddon.syncControlPlaneSettings -> StrategyContext.setAbsorptionGateEnabled` | hidden absorption bypass control | `LATCHED_UNTIL_FLAT` | `hidden` | `hide` | staged until flat |

## Removed / Merged Legacy Parameters
| Field | UI label | Default | Code path | Effective behavior | Mutability | Surface | Decision | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `ABS_TRIGGER_VOLUME` | Absorption trigger volume | `0` | `AsdAddon.buildParams` | ignored | `DEBUG_ONLY` | `removed` | `remove` | logged if stale workspace sets it |
| `RELOAD_CLUSTER_WINDOW_MS` | Reload cluster window (ms) | `0` | `AsdAddon.buildParams` | ignored | `DEBUG_ONLY` | `removed` | `remove` | logged if stale workspace sets it |
| `STOP_MIN_VOL` | Sweep min volume | `0` | `AsdAddon.buildParams` | ignored | `DEBUG_ONLY` | `removed` | `remove` | logged if stale workspace sets it |
| `STOP_WINDOW_MS` | Sweep window (ms) | `0` | `AsdAddon.buildParams -> EngineConfig.sweepWindowNs` | legacy supported internally only | `DEBUG_ONLY` | `removed` | `remove` | no longer operator-facing |
| `SWEEP_MAX_VOL` | Sweep max volume | `0` | `AsdAddon.buildParams` | ignored | `DEBUG_ONLY` | `removed` | `remove` | logged if stale workspace sets it |
| `SWEEP_ICEBERG_MAX_DIST_TICKS` | Sweep iceberg max distance | `0` | `AsdAddon.buildParams -> EngineConfig.sweepIcebergMaxDistTicks` | hidden legacy support only | `DEBUG_ONLY` | `removed` | `remove` | not operator-facing |
| `ENABLE_FADE` | Enable fade playbook | `false` | legacy field only | no baseline meaning | `DEBUG_ONLY` | `removed` | `remove` | superseded by BL.3 playbook logic |
| `TARGET_TICKS` | Target ticks | `0` | legacy field only | no baseline meaning | `DEBUG_ONLY` | `removed` | `remove` | superseded by playbook-specific targets |
| `STOP_TICKS` | Stop ticks | `0` | legacy field only | no baseline meaning | `DEBUG_ONLY` | `removed` | `remove` | superseded by playbook-specific stops |
| `KEY_LEVEL_TOLERANCE_TICKS` | Key level tolerance | `0` | `AsdAddon.buildParams` | removed from baseline behavior; ignored if set | `DEBUG_ONLY` | `removed` | `remove` | logged if stale workspace sets it |
| `VWAP_LEVEL` | VWAP level | `0.0` | legacy field only | ignored | `DEBUG_ONLY` | `removed` | `remove` | obsolete key-level control |
| `ONH_LEVEL` | Overnight high | `0.0` | legacy field only | ignored | `DEBUG_ONLY` | `removed` | `remove` | obsolete key-level control |
| `ONL_LEVEL` | Overnight low | `0.0` | legacy field only | ignored | `DEBUG_ONLY` | `removed` | `remove` | obsolete key-level control |
| `WATCH_TIMEOUT_SECONDS` | Watch timeout (s) | `120` | legacy field only | ignored | `DEBUG_ONLY` | `removed` | `remove` | superseded by BL.3 lifecycle |
| `ARMED_TIMEOUT_SECONDS` | Armed timeout (s) | `60` | legacy field only | ignored | `DEBUG_ONLY` | `removed` | `remove` | superseded by BL.3 lifecycle |
| `COOLDOWN_SECONDS` | Cooldown (s) | `0` | `AsdAddon.buildParams` | removed from baseline behavior; ignored if set | `DEBUG_ONLY` | `removed` | `remove` | no normal operator use |
| `MAX_REJECTIONS` | Max consecutive rejections | `0` | `AsdAddon.buildParams` | removed from baseline behavior; ignored if set | `DEBUG_ONLY` | `removed` | `remove` | hidden compatibility only |
| `RESTART_REQUIRED` | Restart required for changes | `true` | no live code path | no effective behavior | `DEBUG_ONLY` | `removed` | `remove` | fake knob removed from UI |

## Control-plane notes
- Requested versus effective config is emitted as `PROVISIONAL` or `FINAL` depending on control-plane phase.
- The active startup profile (`BASELINE_PROFILE`, `RTH_PROFILE`, or `DEBUG_PROFILE`) is explicit in status and effective-config logs.
- Hidden legacy fields are either ignored, quarantined as debug-only, or removed from the baseline config path; they are no longer silent runtime levers.
- No parameter remains in the main operator UI without a catalog entry and mutability class.
