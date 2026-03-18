package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReplayDeterminismTest {

    @Test
    void replayHashIsStable() throws Exception {
        Path capture = Files.createTempFile("determinism", ".bin");
        ByteBuffer buf = ByteBuffer.allocate(512);
        CaptureFormat.writeHeader(buf);
        CaptureFormat.writeMboAdd(buf, 1L, 1, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
        CaptureFormat.writeInterval(buf, 1_000L);
        CaptureFormat.writeMboAdd(buf, 2L, 2, Layouts.SIDE_ASK, 101, 5, 1_100L, 2L);
        CaptureFormat.writeTrade(buf, 101, 5, true, 1_200L, 2_000L);
        CaptureFormat.writeMboCancel(buf, 1L, 1, 1_300L, 3L);
        buf.flip();
        byte[] data = new byte[buf.remaining()];
        buf.get(data);
        Files.write(capture, data);

        String first = ReplayMain.computeDeterminismHash(capture);
        String second = ReplayMain.computeDeterminismHash(capture);
        assertEquals(first, second);
    }

    /**
     * §14 Determinism acceptance: replaying the same event stream twice must yield the same
     * decision sequence (armed, validated, fired, sent). Two separate Engine+StrategyContext
     * runs over the same capture are compared.
     */
    @Test
    void replaySameCaptureTwiceYieldsSameDecisionSequence() throws Exception {
        Path capture = createMinimalCapture();
        EngineConfig config = EngineConfig.defaults()
                .withAllowReplayTimestampRewind(true)
                .withEnableMlInReplay(true);

        // Run 1
        NoopOrderGateway gateway1 = new NoopOrderGateway();
        AtomicLong clock1 = new AtomicLong(0L);
        StrategyContext ctx1 = new StrategyContext("REPLAY", 1.0, gateway1, clock1::get, config, null);
        Engine engine1 = Engine.start(ctx1, config);
        EventBus bus1 = engine1.bus();
        var ring1 = ((AgronaRingBus) bus1).getRingBuffer();
        ReplayMain.replayLoop(capture, ring1, ring1.buffer(), clock1, engine1);
        ReplayMain.waitForDrain(bus1, 10_000L);
        long armed1 = ctx1.decisionTelemetry().fsmArmed();
        long validated1 = ctx1.decisionTelemetry().fsmValidated();
        long fired1 = ctx1.decisionTelemetry().fsmFired();
        long sent1 = ctx1.decisionTelemetry().orderSent();
        bus1.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
        bus1.flush(2_000L);
        engine1.closeGracefully(2_000L);

        // Run 2: same capture, fresh engine and context
        NoopOrderGateway gateway2 = new NoopOrderGateway();
        AtomicLong clock2 = new AtomicLong(0L);
        StrategyContext ctx2 = new StrategyContext("REPLAY", 1.0, gateway2, clock2::get, config, null);
        Engine engine2 = Engine.start(ctx2, config);
        EventBus bus2 = engine2.bus();
        var ring2 = ((AgronaRingBus) bus2).getRingBuffer();
        ReplayMain.replayLoop(capture, ring2, ring2.buffer(), clock2, engine2);
        ReplayMain.waitForDrain(bus2, 10_000L);
        long armed2 = ctx2.decisionTelemetry().fsmArmed();
        long validated2 = ctx2.decisionTelemetry().fsmValidated();
        long fired2 = ctx2.decisionTelemetry().fsmFired();
        long sent2 = ctx2.decisionTelemetry().orderSent();
        bus2.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
        bus2.flush(2_000L);
        engine2.closeGracefully(2_000L);

        assertEquals(armed1, armed2, "armed");
        assertEquals(validated1, validated2, "validated");
        assertEquals(fired1, fired2, "fired");
        assertEquals(sent1, sent2, "sent");
    }

    private static Path createMinimalCapture() throws Exception {
        Path capture = Files.createTempFile("determinism_seq", ".bin");
        ByteBuffer buf = ByteBuffer.allocate(1024);
        CaptureFormat.writeHeader(buf);
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_STARTUP);
        CaptureFormat.writeMboAdd(buf, 1L, 1, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
        CaptureFormat.writeInterval(buf, 1_000L);
        CaptureFormat.writeMboAdd(buf, 2L, 2, Layouts.SIDE_ASK, 101, 5, 1_100L, 2L);
        CaptureFormat.writeTrade(buf, 101, 5, true, 1_200L, 2_000L);
        CaptureFormat.writeInterval(buf, 2_000L);
        CaptureFormat.writeMboCancel(buf, 1L, 1, 1_300L, 3L);
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_SHUTDOWN);
        buf.flip();
        byte[] data = new byte[buf.remaining()];
        buf.get(data);
        Files.write(capture, data);
        return capture;
    }
}
