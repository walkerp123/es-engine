package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AsdAddonConfigLogTest {

    @Test
    void deprecatedGateValuesAreLogged() {
        EngineConfig config = EngineConfig.defaults();
        String line = AsdAddon.formatDeprecatedGates("[TEST]", config, 1, 2, 3, 4, 5, 6, 7);
        assertTrue(line.contains("sweepMinVolume="));
        assertTrue(line.contains("sweepMaxVolume="));
        assertTrue(line.contains("absorptionTriggerVolume="));
        assertTrue(line.contains("reloadClusterWindowMs="));
        assertTrue(line.contains("sweepWindowMs="));
        assertTrue(line.contains("saved{STOP_MIN_VOL=1 STOP_MAX_VOL=2 ABS_TRIGGER_VOLUME=3"));
    }

    @Test
    void startupStatusReflectsActualRuntimeFlags() {
        String line = AsdAddon.formatStartupStatus(
                "[STATUS]",
                "ES",
                false,
                true,
                true,
                false,
                true,
                true,
                "PAPER",
                "false",
                "1.2.3",
                "2026-03-07T00:00:00Z",
                true,
                EngineConfig.ReplayValidationMode.SIGNAL_VALIDATION,
                AsdAddon.ControlPlanePhase.CONFIG_FINAL,
                AsdAddon.StartupProfile.RTH_PROFILE,
                true,
                1,
                2);

        assertTrue(line.contains("symbol=ES"));
        assertTrue(line.contains("enabled=false"));
        assertTrue(line.contains("smokeTestMode=true"));
        assertTrue(line.contains("selectionEnabled=true"));
        assertTrue(line.contains("absorptionGateEnabled=false"));
        assertTrue(line.contains("replayMode=true"));
        assertTrue(line.contains("forceReplay=true"));
        assertTrue(line.contains("execMode=PAPER"));
        assertTrue(line.contains("tradingSupported=false"));
        assertTrue(line.contains("allowReplayTimestampRewind=true"));
        assertTrue(line.contains("replayValidationMode=SIGNAL_VALIDATION"));
        assertTrue(line.contains("controlPlanePhase=CONFIG_FINAL"));
        assertTrue(line.contains("activeProfile=RTH_PROFILE"));
        assertTrue(line.contains("runtimeConfigDiffers=true"));
        assertTrue(line.contains("stagedCount=1"));
        assertTrue(line.contains("pendingReloadCount=2"));
    }

    @Test
    void requestedAndEffectiveConfigSummariesAreTruthful() {
        LinkedHashMap<String, String> requested = new LinkedHashMap<>();
        requested.put("enabled", "true");
        requested.put("smokeTestMode", "false");
        requested.put("selectionEnabled", "true");
        requested.put("absorptionGateEnabled", "true");
        requested.put("replayDetected", "true");
        requested.put("forceReplay", "true");
        requested.put("replayValidationMode", "FULL_FIDELITY");
        requested.put("execMode", "PAPER");
        requested.put("allowReplayTimestampRewind", "false");
        requested.put("activeWindowTicks", "32");
        requested.put("distConfMin", "0.5000");
        requested.put("gammaDir", "0.5500");
        requested.put("gammaFill", "0.6000");
        requested.put("modelWarmupSamples", "200");
        requested.put("maxPosition", "1");
        requested.put("maxTradesPer5Min", "10");
        requested.put("maxRejectsPerMin", "5");
        requested.put("maxDailyLoss", "0.0000");

        LinkedHashMap<String, String> effective = new LinkedHashMap<>(requested);
        effective.put("allowReplayTimestampRewind", "true");
        effective.put("activeProfile", "RTH_PROFILE");

        requested.put("activeProfile", "RTH_PROFILE");

        String requestedLine = AsdAddon.formatRequestedConfigSummary(
                "[REQ]",
                "startup",
                AsdAddon.ControlPlanePhase.CONFIG_PROVISIONAL,
                requested,
                2,
                1);
        String effectiveLine = AsdAddon.formatEffectiveConfigSummary(
                "[EFF]",
                "startup",
                AsdAddon.ControlPlanePhase.CONFIG_FINAL,
                effective,
                true,
                List.of("ALLOW_REPLAY_TIMESTAMP_REWIND requested=false effective=true reason=replay-detected"));

        assertTrue(requestedLine.contains("phase=startup"));
        assertTrue(requestedLine.contains("controlPlanePhase=CONFIG_PROVISIONAL"));
        assertTrue(requestedLine.contains("pendingReload=2"));
        assertTrue(requestedLine.contains("staged=1"));
        assertTrue(requestedLine.contains("replayValidationMode=FULL_FIDELITY"));
        assertTrue(requestedLine.contains("forceReplay=true"));
        assertTrue(effectiveLine.contains("controlPlanePhase=CONFIG_FINAL"));
        assertTrue(effectiveLine.contains("differsFromRequested=true"));
        assertTrue(effectiveLine.contains("activeProfile=RTH_PROFILE"));
        assertTrue(effectiveLine.contains("allowReplayTimestampRewind=true"));
        assertTrue(effectiveLine.contains("reason=replay-detected"));
    }

    @Test
    void controlPlaneTransitionLineIncludesReasonAndCounts() {
        String line = AsdAddon.formatControlPlaneTransition(
                "[CONTROL]",
                AsdAddon.ControlPlanePhase.RELOAD_PENDING,
                "late-replay-detected",
                3,
                1);

        assertTrue(line.contains("phase=RELOAD_PENDING"));
        assertTrue(line.contains("reason=late-replay-detected"));
        assertTrue(line.contains("pendingReload=3"));
        assertTrue(line.contains("staged=1"));
    }

    @Test
    void reloadPlanIsDeterministicAndHonest() {
        assertSame(AsdAddon.ReloadExecutionPlan.NO_OP,
                AsdAddon.determineReloadExecutionPlan(
                        AsdAddon.ReloadRequestMode.APPLY_AND_RELOAD, 0, true));
        assertSame(AsdAddon.ReloadExecutionPlan.API_RELOAD,
                AsdAddon.determineReloadExecutionPlan(
                        AsdAddon.ReloadRequestMode.APPLY_AND_RELOAD, 3, true));
        assertSame(AsdAddon.ReloadExecutionPlan.DETERMINISTIC_REBUILD,
                AsdAddon.determineReloadExecutionPlan(
                        AsdAddon.ReloadRequestMode.APPLY_AND_RELOAD, 3, false));
        assertSame(AsdAddon.ReloadExecutionPlan.DETERMINISTIC_REBUILD,
                AsdAddon.determineReloadExecutionPlan(
                        AsdAddon.ReloadRequestMode.AUTO_REBUILD, 3, true));
    }

    @Test
    void relativeCapturePathResolvesIntoWritableMacBookmapDir() {
        Path resolved = AsdAddon.resolveCapturePath(
                "captures/ESZ5.CME_RITHMIC-20260306.bin",
                "Mac OS X",
                "/Users/tester",
                null,
                null);

        assertEquals(
                Path.of("/Users/tester/Library/Application Support/Bookmap/captures/ESZ5.CME_RITHMIC-20260306.bin"),
                resolved);
    }

    @Test
    void absoluteCapturePathIsPreserved() {
        Path resolved = AsdAddon.resolveCapturePath(
                "/tmp/asd/captures/session.bin",
                "Mac OS X",
                "/Users/tester",
                null,
                null);

        assertEquals(Path.of("/tmp/asd/captures/session.bin"), resolved);
    }

    @Test
    void tradeGateReasonPrefersHoldoffOverDataNotOk() {
        assertEquals("integrityHoldoff",
                AsdAddon.determineTradeGateReason(
                        true, false, false, true, "ACTIVE", true, false, true));
        assertEquals("dataNotOk",
                AsdAddon.determineTradeGateReason(
                        true, false, false, true, "ACTIVE", false, false, true));
    }

    @Test
    void integrityMismatchWarningIsSuppressedDuringHoldoff() {
        assertTrue(!AsdAddon.shouldWarnIntegrityMismatch(
                "ACTIVE", DataIntegrityFsm.State.OK, false, true));
        assertTrue(AsdAddon.shouldWarnIntegrityMismatch(
                "ACTIVE", DataIntegrityFsm.State.OK, false, false));
    }
}
