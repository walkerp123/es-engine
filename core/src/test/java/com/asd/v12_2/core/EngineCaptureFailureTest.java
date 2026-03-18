package com.asd.v12_2.core;

import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.strategy.StrategyContext;
import com.asd.v12_2.core.telemetry.CaptureStats;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EngineCaptureFailureTest {

    @Test
    void captureOpenFailureLogsAndDisablesCapture() throws Exception {
        Path dir = Files.createTempDirectory("capture-dir");
        EngineConfig base = EngineConfig.defaults();
        EngineConfig config = new EngineConfig(base.ringCapacityBytes,
                base.bookWindowTicks,
                base.dirThreshold,
                base.fillThreshold,
                base.cooldownNs,
                base.maxInventory,
                base.maxConsecStops,
                base.maxTradesPerWindow,
                base.rejectionRateLimit,
                base.maxRejections,
                base.tradeWindowNs,
                base.sessionGating,
                base.blockLunch,
                base.sessionStartNs,
                base.sessionEndNs,
                base.lunchStartNs,
                base.lunchEndNs,
                true,
                dir.toString(),
                base.captureBufferBytes,
                base.captureQueueDepth,
                base.captureAsync,
                base.idleStrategy,
                base.idleParkNs,
                base.allowReplayTimestampRewind,
                base.orderQty,
                base.targetTicks,
                base.stopTicks,
                base.keyLevelToleranceTicks,
                base.sweepMinVolume,
                base.sweepWindowNs,
                base.sweepMinLevels,
                base.sweepMaxVolume,
                base.sweepIcebergMaxDistTicks,
                base.sweepGapNs,
                base.distributionWindowNs,
                base.absorptionTriggerVolume,
                base.reloadClusterWindowNs,
                base.zAbsMin,
                base.absMinPersistNs,
                base.absDecayHalfLifeNs,
                base.zSweepMin,
                base.modelWarmupSamples);

        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), System::nanoTime, config, null);

        PrintStream originalErr = System.err;
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        Engine engine = null;
        try {
            System.setErr(new PrintStream(err, true, StandardCharsets.UTF_8));
            engine = Engine.start(ctx, config);
            CaptureStats stats = engine.captureStats();
            assertEquals(0L, stats.mboAddCount);
            assertEquals(0L, stats.mboReplaceCount);
            assertEquals(0L, stats.mboCancelCount);
            assertEquals(0L, stats.mboDepthCount);
            assertEquals(0L, stats.tradeCount);
            assertEquals(0L, stats.intervalCount);
            assertEquals(0L, stats.controlCount);
            assertEquals(0L, stats.bytesWritten);
        } finally {
            System.setErr(originalErr);
            if (engine != null) {
                engine.close();
            }
        }
        String output = err.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("[ASD] Capture init failed"));
        assertTrue(output.contains(dir.toString()));
    }

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size,
                                  String clientId) {
        }

        @Override
        public void cancel(String orderId) {
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }
    }
}
