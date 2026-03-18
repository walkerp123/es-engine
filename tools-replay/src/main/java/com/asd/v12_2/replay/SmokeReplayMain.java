package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.strategy.StrategyContext;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class SmokeReplayMain {

    private SmokeReplayMain() {
    }

    public static void main(String[] args) throws Exception {
        Path capturePath = writeSyntheticCapture();
        String firstHash = ReplayMain.computeDeterminismHash(capturePath);
        String secondHash = ReplayMain.computeDeterminismHash(capturePath);
        if (firstHash == null || firstHash.isEmpty() || !firstHash.equals(secondHash)) {
            throw new IllegalStateException("Determinism hash is empty or unstable.");
        }
        ReplayResult result = replayAndMeasure(capturePath);
        if (result.integrityState != DataIntegrityFsm.State.OK) {
            throw new IllegalStateException("Integrity state is " + result.integrityState + " (expected OK).");
        }
        if (result.maxBidDriftTicks != 0L || result.maxAskDriftTicks != 0L) {
            throw new IllegalStateException("BBO drift non-zero: bid=" + result.maxBidDriftTicks
                    + " ask=" + result.maxAskDriftTicks);
        }
        System.out.println("SPEC_SMOKE PASS");
    }

    private static Path writeSyntheticCapture() throws IOException {
        Path capture = Files.createTempFile("spec-smoke", ".bin");
        ByteBuffer buf = ByteBuffer.allocate(256);
        CaptureFormat.writeHeader(buf);
        CaptureFormat.writeMboAdd(buf, 1L, 1, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
        CaptureFormat.writeMboAdd(buf, 2L, 2, Layouts.SIDE_ASK, 101, 5, 1_100L, 2L);
        CaptureFormat.writeInterval(buf, 1_000L);
        CaptureFormat.writeTrade(buf, 101, 5, true, 1_200L, 2_000L);
        CaptureFormat.writeMboCancel(buf, 1L, 1, 1_300L, 3L);
        buf.flip();
        byte[] data = new byte[buf.remaining()];
        buf.get(data);
        Files.write(capture, data);
        return capture;
    }

    private static ReplayResult replayAndMeasure(Path capturePath) throws IOException {
        EngineConfig config = EngineConfig.defaults().withAllowReplayTimestampRewind(true);
        ExecutionEngine.Gateway gateway = new NoopGateway();
        Engine[] engineRef = new Engine[1];
        StrategyContext ctx = new StrategyContext("REPLAY", 1.0, gateway,
                () -> engineRef[0] != null ? engineRef[0].now() : System.nanoTime(),
                config, null);
        Engine engine = Engine.start(ctx, config);
        engineRef[0] = engine;
        ReplayResult result = new ReplayResult();
        EventBus bus = engine.bus();
        try {
            replayFile(capturePath, engine, bus, result);
            bus.flush(500L);
            result.integrityState = ctx.getIntegrityFsm().state();
        } finally {
            engine.close();
        }
        return result;
    }

    private static void replayFile(Path path, Engine engine, EventBus bus, ReplayResult result) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            ByteBuffer buf = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size());
            int version = CaptureFormat.readHeader(buf);
            if (version < 0) {
                throw new IOException("Invalid capture header");
            }
            if (version != CaptureFormat.HEADER_VERSION) {
                throw new IOException("Unsupported capture version " + version + " (expected "
                        + CaptureFormat.HEADER_VERSION + ").");
            }
            ReferenceBook refBook = new ReferenceBook();
            DriftMetrics drift = new DriftMetrics();
            CaptureFormat.MboAddRecord add = new CaptureFormat.MboAddRecord();
            CaptureFormat.MboReplaceRecord rep = new CaptureFormat.MboReplaceRecord();
            CaptureFormat.MboCancelRecord can = new CaptureFormat.MboCancelRecord();
            CaptureFormat.MboDepthRecord depth = new CaptureFormat.MboDepthRecord();
            CaptureFormat.TradeRecord trade = new CaptureFormat.TradeRecord();
            CaptureFormat.IntervalRecord interval = new CaptureFormat.IntervalRecord();
            CaptureFormat.ControlRecord control = new CaptureFormat.ControlRecord();
            long currentLocalTs = 0L;
            while (buf.hasRemaining()) {
                int type = CaptureFormat.readType(buf);
                if (type < 0) {
                    break;
                }
                switch (type) {
                    case CaptureFormat.REC_MBO_ADD:
                        if (CaptureFormat.readMboAdd(buf, add) < 0) {
                            throw new IOException("Truncated MBO_ADD record");
                        }
                        bus.mboAdd(add.key, add.fp, add.side, add.price, add.size, add.exchTs, add.seq);
                        refBook.onMboAdd(add.key, add.fp, add.side, add.price, add.size);
                        break;
                    case CaptureFormat.REC_MBO_REPLACE:
                        if (CaptureFormat.readMboReplace(buf, rep) < 0) {
                            throw new IOException("Truncated MBO_REPLACE record");
                        }
                        bus.mboReplace(rep.key, rep.fp, rep.side, rep.price, rep.size, rep.exchTs, rep.seq);
                        refBook.onMboReplace(rep.key, rep.fp, rep.side, rep.price, rep.size);
                        break;
                    case CaptureFormat.REC_MBO_CANCEL:
                        if (CaptureFormat.readMboCancel(buf, can) < 0) {
                            throw new IOException("Truncated MBO_CANCEL record");
                        }
                        bus.mboCancel(can.key, can.fp, can.exchTs, can.seq);
                        refBook.onMboCancel(can.key, can.fp);
                        break;
                    case CaptureFormat.REC_MBO_DEPTH:
                        if (CaptureFormat.readMboDepth(buf, depth) < 0) {
                            throw new IOException("Truncated MBO_DEPTH record");
                        }
                        bus.mboDepth(depth.side, depth.price, depth.size, depth.exchTs, depth.seq);
                        break;
                    case CaptureFormat.REC_TRADE:
                        if (CaptureFormat.readTrade(buf, trade) < 0) {
                            throw new IOException("Truncated TRADE record");
                        }
                        bus.trade(trade.price, trade.size, trade.isBidAggressor, trade.exchTs, trade.localTs);
                        refBook.onTrade(trade.price, trade.size, trade.isBidAggressor);
                        currentLocalTs = trade.localTs;
                        break;
                    case CaptureFormat.REC_INTERVAL:
                        if (CaptureFormat.readInterval(buf, interval) < 0) {
                            throw new IOException("Truncated INTERVAL record");
                        }
                        bus.interval(interval.localTs);
                        currentLocalTs = interval.localTs;
                        break;
                    case CaptureFormat.REC_CONTROL_RESYNC:
                        if (CaptureFormat.readControlResync(buf, control) < 0) {
                            throw new IOException("Truncated CONTROL_RESYNC record");
                        }
                        bus.controlResync(control.reason);
                        break;
                    default:
                        throw new IOException("Unknown record type: " + type);
                }
                drift.update(currentLocalTs, engine.bestBid(), engine.bestAsk(), refBook.bestBid(),
                        refBook.bestAsk());
            }
            result.maxBidDriftTicks = drift.maxBidDriftTicks;
            result.maxAskDriftTicks = drift.maxAskDriftTicks;
        }
    }

    private static final class DriftMetrics {
        long maxBidDriftTicks;
        long maxAskDriftTicks;
        long lastLocalTs;
        boolean drifting;
        long totalDriftDurationNs;
        long numberOfDriftSegments;

        void update(long localTs, int engineBid, int engineAsk, int refBid, int refAsk) {
            long bidDrift = driftTicks(engineBid, refBid, Integer.MIN_VALUE);
            long askDrift = driftTicks(engineAsk, refAsk, Integer.MAX_VALUE);
            if (bidDrift > maxBidDriftTicks) {
                maxBidDriftTicks = bidDrift;
            }
            if (askDrift > maxAskDriftTicks) {
                maxAskDriftTicks = askDrift;
            }
            boolean mismatch = engineBid != refBid || engineAsk != refAsk;
            if (mismatch && !drifting) {
                drifting = true;
                numberOfDriftSegments++;
            } else if (!mismatch && drifting) {
                drifting = false;
            }
            if (localTs > lastLocalTs) {
                long delta = localTs - lastLocalTs;
                if (drifting) {
                    totalDriftDurationNs += delta;
                }
                lastLocalTs = localTs;
            }
        }

        private long driftTicks(int enginePx, int refPx, int emptyValue) {
            if (enginePx == emptyValue && refPx == emptyValue) {
                return 0L;
            }
            if (enginePx == emptyValue || refPx == emptyValue) {
                return 0L;
            }
            return Math.abs(enginePx - refPx);
        }
    }

    private static final class ReplayResult {
        long maxBidDriftTicks;
        long maxAskDriftTicks;
        DataIntegrityFsm.State integrityState;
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
