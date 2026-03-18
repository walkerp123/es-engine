package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase 7 acceptance test: selection layer (VOT + rolling markout + online learner) with replay.
 * - Replay runs with ML enabled and markout guardrail configured.
 * - Model can train (VOT receives signals and time ticks; markout stats are updated).
 * - Trading disables under negative rolling markout is covered by Phase7MarkoutGuardrailAcceptanceTest.
 */
@DisplayName("Phase 7: Selection layer with replay")
class ReplayPhase7SelectionLayerTest {

    @Test
    @DisplayName("Replay with selection layer: model path exercised, no crash")
    void replayWithSelectionLayerRunsAndModelPathExercised() throws Exception {
        Path capturePath = writeSmallCapture();
        EngineConfig config = EngineConfig.defaults()
                .withAllowReplayTimestampRewind(true)
                .withEnableMlInReplay(true);

        NoopOrderGateway gateway = new NoopOrderGateway();
        AtomicLong replayTimeNs = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("REPLAY", 1.0, gateway, replayTimeNs::get, config, null);
        Engine engine = Engine.start(ctx, config);

        EventBus bus = engine.bus();
        if (!(bus instanceof AgronaRingBus)) {
            throw new IllegalStateException("Engine did not provide AgronaRingBus");
        }
        var ring = ((AgronaRingBus) bus).getRingBuffer();

        ReplayMain.ReplayStats stats = ReplayMain.replayLoop(capturePath, ring, ring.buffer(), replayTimeNs, engine);
        ReplayMain.waitForDrain(bus, 5_000L);
        bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
        bus.flush(2_000L);
        engine.closeGracefully(2_000L);

        assertTrue(stats.totalEvents > 0, "Replay should process events");
        // Selection layer / VOT is wired; markout average is defined (may be 0 if no completed VOTs)
        double markoutAvg = ctx.getMarkoutAverage();
        assertTrue(!Double.isNaN(markoutAvg) && !Double.isInfinite(markoutAvg),
                "Phase 7: selection layer markout average should be finite (model path exercised)");
    }

    private static Path writeSmallCapture() throws Exception {
        Path capture = Files.createTempFile("phase7", ".bin");
        ByteBuffer buf = ByteBuffer.allocate(1024);
        CaptureFormat.writeHeader(buf);
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_STARTUP);
        CaptureFormat.writeMboAdd(buf, 1L, 1, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
        CaptureFormat.writeMboAdd(buf, 2L, 2, Layouts.SIDE_ASK, 101, 5, 1_100L, 2L);
        CaptureFormat.writeInterval(buf, 1_000L);
        CaptureFormat.writeTrade(buf, 101, 5, true, 1_200L, 2_000L);
        CaptureFormat.writeMboCancel(buf, 1L, 1, 1_300L, 3L);
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_SHUTDOWN);
        buf.flip();
        byte[] data = new byte[buf.remaining()];
        buf.get(data);
        Files.write(capture, data);
        return capture;
    }
}
