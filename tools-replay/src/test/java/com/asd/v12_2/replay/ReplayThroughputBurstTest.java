package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.MsgTypes;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.strategy.StrategyContext;
import com.asd.v12_2.core.telemetry.Metrics;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase 2 acceptance test: replay under burst conditions does not stall;
 * throughput is positive and p99 latency is stable (consumer keeps up).
 */
class ReplayThroughputBurstTest {

    private static final int BURST_INTERVALS = 1_500;
    private static final int BURST_MBO_ADD = 400;
    private static final int BURST_TRADES = 100;
    private static final int BURST_CANCELS = 100;
    private static final long MIN_THROUGHPUT_EVENTS_PER_SEC = 1_000;
    private static final long MAX_P99_MICROS = 500_000L; // 0.5s — consumer not stalled
    private static final long DRAIN_TIMEOUT_MS = 30_000L;
    private static final long SHUTDOWN_TIMEOUT_MS = 5_000L;

    @Test
    void replayBurstCompletesWithoutStallThroughputAndP99Stable() throws Exception {
        Path capturePath = writeBurstCapture();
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

        long startNs = System.nanoTime();
        ReplayMain.ReplayStats stats = ReplayMain.replayLoop(capturePath, ring, ring.buffer(), replayTimeNs, engine);
        waitForDrain(bus, DRAIN_TIMEOUT_MS);
        bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
        bus.flush(SHUTDOWN_TIMEOUT_MS);
        engine.closeGracefully(SHUTDOWN_TIMEOUT_MS);
        long elapsedNs = System.nanoTime() - startNs;

        double elapsedSec = elapsedNs / 1_000_000_000.0;
        double throughput = elapsedSec > 0 ? stats.totalEvents / elapsedSec : 0;
        Metrics metrics = engine.snapshotMetrics();

        // No stall: ring drained without dropping events
        assertEquals(0, stats.droppedEvents,
                "Phase 2 acceptance: replay must not drop events under burst (no stall)");
        assertEquals(0, stats.backpressureCount,
                "Phase 2 acceptance: replay must not hit backpressure under burst (consumer keeps up)");

        // Throughput: replay processes events at sustained rate
        assertTrue(throughput >= MIN_THROUGHPUT_EVENTS_PER_SEC,
                "Phase 2 acceptance: throughput should be >= " + MIN_THROUGHPUT_EVENTS_PER_SEC
                        + " events/sec; got " + String.format("%.1f", throughput));

        // p99 stable: consumer step latency not stalled
        assertTrue(metrics.consumerP99Micros < MAX_P99_MICROS,
                "Phase 2 acceptance: consumer p99 latency should be < " + MAX_P99_MICROS + " us (stable); got "
                        + metrics.consumerP99Micros + " us");
    }

    private static Path writeBurstCapture() throws Exception {
        Path capture = Files.createTempFile("burst", ".bin");
        int estimated = 8 + BURST_INTERVALS * (1 + 8) + BURST_MBO_ADD * CaptureFormat.LEN_MBO_ADD
                + BURST_TRADES * CaptureFormat.LEN_TRADE + BURST_CANCELS * CaptureFormat.LEN_MBO_CANCEL;
        ByteBuffer buf = ByteBuffer.allocate(Math.max(estimated, 64 * 1024));

        CaptureFormat.writeHeader(buf);
        long baseTs = 1_000_000L;
        long seq = 1L;
        int price = 100;

        for (int i = 0; i < BURST_MBO_ADD; i++) {
            long key = 1000L + i;
            int fp = 10 + i;
            CaptureFormat.writeMboAdd(buf, key, fp, (i % 2 == 0) ? Layouts.SIDE_BID : Layouts.SIDE_ASK,
                    price + (i % 10), 1 + (i % 5), baseTs + i * 100L, seq++);
            if ((i + 1) % 50 == 0) {
                for (int j = 0; j < 10; j++) {
                    CaptureFormat.writeInterval(buf, baseTs + i * 100L + j * 10L);
                }
            }
        }
        for (int i = 0; i < BURST_INTERVALS; i++) {
            CaptureFormat.writeInterval(buf, baseTs + 50_000L + i * 100_000L);
        }
        for (int i = 0; i < BURST_TRADES; i++) {
            CaptureFormat.writeTrade(buf, price + (i % 5), 1, (i % 2 == 0), baseTs + 60_000L + i * 200L,
                    baseTs + 61_000L + i * 200L);
        }
        for (int i = 0; i < Math.min(BURST_CANCELS, BURST_MBO_ADD); i++) {
            long key = 1000L + i;
            int fp = 10 + i;
            CaptureFormat.writeMboCancel(buf, key, fp, baseTs + 70_000L + i * 100L, seq++);
        }
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_STARTUP);
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_SHUTDOWN);

        buf.flip();
        byte[] data = new byte[buf.remaining()];
        buf.get(data);
        Files.write(capture, data);
        return capture;
    }

    private static void waitForDrain(EventBus bus, long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (bus instanceof AgronaRingBus) {
            var r = ((AgronaRingBus) bus).getRingBuffer();
            if (r.size() == 0) {
                break;
            }
            if (System.nanoTime() >= deadline) {
                break;
            }
            Thread.yield();
        }
    }
}
