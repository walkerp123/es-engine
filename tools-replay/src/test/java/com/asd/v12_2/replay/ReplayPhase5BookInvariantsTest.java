package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.book.OrderTable;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase 5 acceptance test: active-window MBO book + deterministic queue sim.
 * - No negative sizes (integrityNegativeSizeCount == 0).
 * - No crossed book invariants (integrityCrossedTotalCount == 0).
 * - Aggregated depth at BBO matches reference within tolerance.
 */
class ReplayPhase5BookInvariantsTest {

    private static final int MAX_BBO_DEPTH_DRIFT_TOLERANCE = 5;

    @Test
    void replayMaintainsBookInvariantsNoNegativeSizesNoCrossedBookDepthAtBboWithinTolerance() throws Exception {
        Path capturePath = writeSmallCapture();
        OrderTable.enableProbeMetrics(true);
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

        assertEquals(0, engine.integrityNegativeSizeCount(),
                "Phase 5 acceptance: no negative sizes");
        assertEquals(0, engine.integrityCrossedTotalCount(),
                "Phase 5 acceptance: no crossed book invariants");
        assertTrue(stats.maxBboDepthDrift <= MAX_BBO_DEPTH_DRIFT_TOLERANCE,
                "Phase 5 acceptance: aggregated depth at BBO within tolerance (maxBboDepthDrift="
                        + stats.maxBboDepthDrift + ", tolerance=" + MAX_BBO_DEPTH_DRIFT_TOLERANCE + ")");
    }

    private static Path writeSmallCapture() throws Exception {
        Path capture = Files.createTempFile("phase5", ".bin");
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
