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

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Phase 8 liveness: Replay with zero INTERVAL count (truncated or no-interval capture)
 * exercises the warning path. ReplayMain prints:
 * "WARN: Replay INTERVAL count is zero — likely truncated capture or interval wiring failure"
 */
@DisplayName("Phase 8: Liveness instrumentation")
class ReplayPhase8LivenessTest {

    @Test
    @DisplayName("Replay capture with no INTERVAL records yields intervalCount 0")
    void replayWithNoIntervalsYieldsZeroIntervalCount() throws Exception {
        Path capturePath = writeCaptureWithNoIntervals();
        EngineConfig config = EngineConfig.defaults()
                .withAllowReplayTimestampRewind(true)
                .withEnableMlInReplay(true);

        NoopOrderGateway gateway = new NoopOrderGateway();
        AtomicLong replayTimeNs = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("REPLAY", 1.0, gateway, replayTimeNs::get, config, null);
        Engine engine = Engine.start(ctx, config);

        EventBus bus = engine.bus();
        var ring = ((AgronaRingBus) bus).getRingBuffer();

        ReplayMain.ReplayStats stats = ReplayMain.replayLoop(capturePath, ring, ring.buffer(), replayTimeNs, engine);
        ReplayMain.waitForDrain(bus, 5_000L);
        bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
        bus.flush(2_000L);
        engine.closeGracefully(2_000L);

        assertEquals(0L, stats.intervalCount,
                "Phase 8: capture with no INTERVAL records must yield intervalCount 0 (ReplayMain warns in main())");
    }

    private static Path writeCaptureWithNoIntervals() throws Exception {
        Path capture = Files.createTempFile("phase8_no_interval", ".bin");
        ByteBuffer buf = ByteBuffer.allocate(512);
        CaptureFormat.writeHeader(buf);
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_STARTUP);
        CaptureFormat.writeMboAdd(buf, 1L, 1, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
        CaptureFormat.writeMboAdd(buf, 2L, 2, Layouts.SIDE_ASK, 101, 5, 1_100L, 2L);
        CaptureFormat.writeTrade(buf, 101, 5, true, 1_200L, 2_000L);
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_SHUTDOWN);
        buf.flip();
        byte[] data = new byte[buf.remaining()];
        buf.get(data);
        Files.write(capture, data);
        return capture;
    }
}
