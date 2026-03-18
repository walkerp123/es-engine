package com.asd.v12_2.bookmap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.LinkedHashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

import velox.api.layer1.simplified.Parameter;

class AsdAddonSettingsSchemaTest {

    @Test
    void staleReplaySettingsRequireResetOnlyInReplay() {
        assertTrue(AsdAddon.hasStaleReplaySettings(true, null));
        assertTrue(AsdAddon.hasStaleReplaySettings(true, 0));
        assertTrue(AsdAddon.hasStaleReplaySettings(true, 2));
        assertFalse(AsdAddon.hasStaleReplaySettings(true, 3));
        assertFalse(AsdAddon.hasStaleReplaySettings(false, null));
        assertFalse(AsdAddon.hasStaleReplaySettings(false, 0));
    }

    @Test
    void everyOperatorFieldIsClassified() {
        Set<String> publicSettingFields = new LinkedHashSet<>();
        for (Field field : AsdAddon.class.getDeclaredFields()) {
            if (!java.lang.reflect.Modifier.isPublic(field.getModifiers())
                    || java.lang.reflect.Modifier.isStatic(field.getModifiers())) {
                continue;
            }
            publicSettingFields.add(field.getName());
        }
        assertEquals(publicSettingFields, AsdAddon.parameterContracts().keySet());
    }

    @Test
    void mainUiSurfaceMatchesOperatorSubset() {
        Set<String> annotatedFields = new LinkedHashSet<>();
        for (Field field : AsdAddon.class.getDeclaredFields()) {
            if (field.getAnnotation(Parameter.class) != null) {
                annotatedFields.add(field.getName());
            }
        }
        assertEquals(Set.of(
                        "ENABLED",
                        "ACTIVE_WINDOW_TICKS",
                        "STOP_MIN_LEVELS",
                        "SWEEP_MAX_GAP_MS",
                        "DISTRIBUTION_WINDOW_MS",
                        "DIST_REFILL_HIGH",
                        "DIST_REFILL_LOW",
                        "DIST_CONF_MIN",
                        "SWEEP_ZMIN",
                        "ABS_ZABS_MIN",
                        "ABS_MIN_PERSIST_MS",
                        "ABS_DECAY_HALF_LIFE_MS",
                        "ABS_MODE",
                        "ABS_DEPTH_TRADE_WINDOW_MS",
                        "ICEBERG_RELOAD_MODE",
                        "IMPACT_PROX_TICKS",
                        "ORDER_QTY",
                        "STOP_TICKS_FADE",
                        "TARGET_TICKS_FADE",
                        "STOP_TICKS_VACUUM",
                        "TARGET_TICKS_VACUUM",
                        "COOLDOWN_MS",
                        "MAX_CONSEC_STOPS",
                        "MAX_REJECTS_PER_MIN",
                        "MAX_TRADES_PER_5MIN",
                        "MAX_INVENTORY",
                        "VOT_DIR_MARKOUT_THRESHOLD_TICKS",
                        "VOT_FILL_HORIZON_MS",
                        "VOT_TOXICITY_HORIZON_MS",
                        "VOT_TOXICITY_MAE_THRESHOLD_TICKS",
                        "MARKOUT_HORIZON_MS",
                        "MARKOUT_GUARDRAIL_WINDOW",
                        "GAMMA_DIR",
                        "GAMMA_FILL",
                        "MODEL_WARMUP_SAMPLES",
                        "ENTRY_TTL_MS_PASSIVE",
                        "ENTRY_TTL_MS_MARKETABLE",
                        "MAX_ENTRY_SLIPPAGE_TICKS",
                        "MAX_HOLD_MS",
                        "INFO",
                        "DIAGNOSTICS_ENABLED",
                        "NO_TRADES_TRIAGE_SEC",
                        "REPLAY_VALIDATION_MODE",
                        "SMOKE_TEST_MODE",
                        "APPLY_AND_RELOAD",
                        "AUTO_REENABLE_AFTER_RELOAD"),
                annotatedFields);
        assertEquals(annotatedFields, AsdAddon.mainUiParameterFields());
        assertFalse(annotatedFields.contains("FORCE_REPLAY_MODE"));
        assertFalse(annotatedFields.contains("ENABLE_ML_IN_REPLAY"));
        assertFalse(annotatedFields.contains("ABS_GATE_ENABLED"));
        assertFalse(annotatedFields.contains("SELECTION_ENABLED"));
        assertFalse(annotatedFields.contains("SETTINGS_SCHEMA"));
    }

    @Test
    void hiddenLegacyControlsRemainOutOfMainUiAndClassified() {
        assertEquals(AsdAddon.ParameterDecision.REMOVE,
                AsdAddon.parameterContracts().get("ENABLE_FADE").decision());
        assertEquals(AsdAddon.ParameterDecision.REMOVE,
                AsdAddon.parameterContracts().get("MAX_REJECTIONS").decision());
        assertEquals(AsdAddon.ParameterDecision.HIDE,
                AsdAddon.parameterContracts().get("SESSION_GATING").decision());
        assertEquals(AsdAddon.ParameterDecision.HIDE,
                AsdAddon.parameterContracts().get("BLOCK_LUNCH").decision());
        assertEquals(AsdAddon.ParameterDecision.REMOVE,
                AsdAddon.parameterContracts().get("KEY_LEVEL_TOLERANCE_TICKS").decision());
        assertFalse(AsdAddon.mainUiParameterFields().contains("ENABLE_FADE"));
        assertFalse(AsdAddon.mainUiParameterFields().contains("SESSION_GATING"));
    }
}
