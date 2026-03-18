package com.asd.v12_2.core.telemetry;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CaptureWriterIntegrationTest {

    @Test
    void capturesAndReplaysEvents() throws Exception {
        Path capturePath = Files.createTempFile("capture", ".bin");
        EngineConfig config = new EngineConfig(EngineConfig.DEFAULT_RING_CAPACITY_BYTES,
                EngineConfig.DEFAULT_BOOK_WINDOW_TICKS,
                EngineConfig.DEFAULT_DIR_THRESHOLD,
                EngineConfig.DEFAULT_FILL_THRESHOLD,
                EngineConfig.DEFAULT_COOLDOWN_NS,
                EngineConfig.DEFAULT_MAX_INVENTORY,
                EngineConfig.DEFAULT_MAX_CONSEC_STOPS,
                EngineConfig.DEFAULT_MAX_TRADES_PER_WINDOW,
                EngineConfig.DEFAULT_REJECTION_RATE,
                EngineConfig.DEFAULT_MAX_REJECTIONS,
                EngineConfig.DEFAULT_TRADE_WINDOW_NS,
                false,
                false,
                EngineConfig.DEFAULT_SESSION_START_NS,
                EngineConfig.DEFAULT_SESSION_END_NS,
                EngineConfig.DEFAULT_LUNCH_START_NS,
                EngineConfig.DEFAULT_LUNCH_END_NS,
                true,
                capturePath.toString(),
                EngineConfig.DEFAULT_CAPTURE_BUFFER_BYTES,
                EngineConfig.DEFAULT_CAPTURE_QUEUE_DEPTH,
                EngineConfig.DEFAULT_CAPTURE_ASYNC,
                EngineConfig.DEFAULT_IDLE_STRATEGY,
                EngineConfig.DEFAULT_IDLE_PARK_NS,
                EngineConfig.DEFAULT_ALLOW_REPLAY_TIMESTAMP_REWIND,
                EngineConfig.DEFAULT_ORDER_QTY,
                EngineConfig.DEFAULT_TARGET_TICKS,
                EngineConfig.DEFAULT_STOP_TICKS,
                EngineConfig.DEFAULT_KEY_LEVEL_TOLERANCE_TICKS,
                EngineConfig.DEFAULT_SWEEP_MIN_VOLUME,
                EngineConfig.DEFAULT_SWEEP_WINDOW_NS,
                EngineConfig.DEFAULT_SWEEP_MIN_LEVELS,
                EngineConfig.DEFAULT_SWEEP_MAX_VOLUME,
                EngineConfig.DEFAULT_SWEEP_ICEBERG_MAX_DIST_TICKS,
                EngineConfig.DEFAULT_SWEEP_GAP_NS,
                EngineConfig.DEFAULT_DISTRIBUTION_WINDOW_NS,
                EngineConfig.DEFAULT_ABSORPTION_TRIGGER_VOLUME,
                EngineConfig.DEFAULT_RELOAD_CLUSTER_WINDOW_NS,
                EngineConfig.DEFAULT_Z_ABS_MIN,
                EngineConfig.DEFAULT_ABS_MIN_PERSIST_NS,
                EngineConfig.DEFAULT_ABS_DECAY_HALF_LIFE_NS,
                EngineConfig.DEFAULT_Z_SWEEP_MIN,
                EngineConfig.DEFAULT_MODEL_WARMUP_SAMPLES);
        StrategyContext context = new StrategyContext("CAPTURE", 1.0, new NoopGateway(), (java.util.function.LongSupplier) System::nanoTime,
                config, null);
        try (Engine engine = Engine.start(context, config)) {
            EventBus bus = engine.bus();
            bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_START);
            bus.mboAdd(1001L, 42, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
            bus.mboReplace(1001L, 42, Layouts.SIDE_BID, 101, 8, 2_000L, 2L);
            bus.mboCancel(1001L, 42, 3_000L, 3L);
            bus.trade(105, 2, true, 4_000L, 5_000L);
            bus.interval(6_000L);
            bus.controlResync(Layouts.CONTROL_REASON_SNAPSHOT_END);
            bus.flush(500L);
        }

        StrategyContext replayContext = new StrategyContext("REPLAY", 1.0, new NoopGateway(),
                (java.util.function.LongSupplier) System::nanoTime, EngineConfig.defaults(), null);
        try (Engine replayEngine = Engine.start(replayContext, EngineConfig.defaults())) {
            EventBus replayBus = replayEngine.bus();
            replayCapture(capturePath, replayBus);
            replayBus.flush(500L);
            assertEquals(0, replayEngine.bookSize());
            assertTrue(replayEngine.integrityOk());
        }
    }

    private static void replayCapture(Path capturePath, EventBus bus) throws Exception {
        try (FileChannel channel = FileChannel.open(capturePath, StandardOpenOption.READ)) {
            MappedByteBuffer buf = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size());
            int version = CaptureFormat.readHeader(buf);
            assertEquals(CaptureFormat.HEADER_VERSION, version);
            CaptureFormat.MboAddRecord add = new CaptureFormat.MboAddRecord();
            CaptureFormat.MboReplaceRecord rep = new CaptureFormat.MboReplaceRecord();
            CaptureFormat.MboCancelRecord can = new CaptureFormat.MboCancelRecord();
            CaptureFormat.MboDepthRecord depth = new CaptureFormat.MboDepthRecord();
            CaptureFormat.TradeRecord trade = new CaptureFormat.TradeRecord();
            CaptureFormat.IntervalRecord interval = new CaptureFormat.IntervalRecord();
            CaptureFormat.ControlRecord control = new CaptureFormat.ControlRecord();
            while (buf.hasRemaining()) {
                int type = CaptureFormat.readType(buf);
                if (type < 0) {
                    break;
                }
                switch (type) {
                    case CaptureFormat.REC_MBO_ADD:
                        assertEquals(CaptureFormat.LEN_MBO_ADD, CaptureFormat.readMboAdd(buf, add));
                        bus.mboAdd(add.key, add.fp, add.side, add.price, add.size, add.exchTs, add.seq);
                        break;
                    case CaptureFormat.REC_MBO_REPLACE:
                        assertEquals(CaptureFormat.LEN_MBO_REPLACE, CaptureFormat.readMboReplace(buf, rep));
                        bus.mboReplace(rep.key, rep.fp, rep.side, rep.price, rep.size, rep.exchTs, rep.seq);
                        break;
                    case CaptureFormat.REC_MBO_CANCEL:
                        assertEquals(CaptureFormat.LEN_MBO_CANCEL, CaptureFormat.readMboCancel(buf, can));
                        bus.mboCancel(can.key, can.fp, can.exchTs, can.seq);
                        break;
                    case CaptureFormat.REC_MBO_DEPTH:
                        assertEquals(CaptureFormat.LEN_MBO_DEPTH, CaptureFormat.readMboDepth(buf, depth));
                        bus.mboDepth(depth.side, depth.price, depth.size, depth.exchTs, depth.seq);
                        break;
                    case CaptureFormat.REC_TRADE:
                        assertEquals(CaptureFormat.LEN_TRADE, CaptureFormat.readTrade(buf, trade));
                        bus.trade(trade.price, trade.size, trade.isBidAggressor, trade.exchTs, trade.localTs);
                        break;
                    case CaptureFormat.REC_INTERVAL:
                        assertEquals(CaptureFormat.LEN_INTERVAL, CaptureFormat.readInterval(buf, interval));
                        bus.interval(interval.localTs);
                        break;
                    case CaptureFormat.REC_CONTROL_RESYNC:
                        assertEquals(CaptureFormat.LEN_CONTROL_RESYNC, CaptureFormat.readControlResync(buf, control));
                        bus.controlResync(control.reason);
                        break;
                    default:
                        throw new IllegalStateException("Unknown record type: " + type);
                }
            }
        }
    }

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size, String clientId) {
        }

        @Override
        public void cancel(String orderId) {
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }
    }
}
