package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.MsgTypes;
import com.asd.v12_2.core.book.OrderTable;
import com.asd.v12_2.core.bus.codecs.HotPathEventEncoder;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.bus.codecs.MsgEncoder;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.strategy.StrategyContext;
import com.asd.v12_2.core.strategy.StrategyFsm;
import com.asd.v12_2.core.telemetry.Metrics;

import java.io.ByteArrayOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.concurrent.atomic.AtomicLong;

import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;

/**
 * v12.2.2 deterministic replay harness: reads binary capture and feeds events directly
 * into the engine via AgronaRingBus (HotPathEventEncoder). Bypasses Bookmap API.
 * <p>
 * Init: StrategyContext + Engine as AsdAddon; NoopOrderGateway injected. Time simulation
 * via mutable clock driven by capture event timestamps. Shutdown: drain → CONTROL_RESYNC(SHUTDOWN)
 * → closeGracefully. Zero dependencies on velox.api or Bookmap JARs.
 */
public final class ReplayMain {

    private ReplayMain() {
    }

    public static void main(String[] args) throws Exception {
        Args parsed = Args.parse(args);
        if (parsed.capturePath == null) {
            System.err.println("Usage: ReplayMain <capture.bin> [--csv out.csv] [--hash] [--smoke-dist]");
            System.exit(1);
        }
        Path capturePath = parsed.capturePath;

        EngineConfig config;
        if (parsed.smokeDist) {
            System.out.println("[SMOKE-DIST] Using looser detector thresholds for distribution gate diagnosis");
            config = buildSmokeDistConfig();
        } else {
            config = EngineConfig.defaults()
                    .withAllowReplayTimestampRewind(true)
                    .withEnableMlInReplay(true);
        }

        NoopOrderGateway gateway = new NoopOrderGateway();
        final AtomicLong replayTimeNs = new AtomicLong(0L);
        java.util.function.LongSupplier clock = replayTimeNs::get;

        // Phase 4 acceptance: enable probe metrics so we can log depths and guard mismatches (must be zero)
        OrderTable.enableProbeMetrics(true);
        StrategyContext ctx = new StrategyContext("REPLAY", 1.0, gateway, clock, config, null);
        ctx.setFsmTraceLog(System.out::println);
        DeterminismResult determinism = createDeterminism(ctx, parsed);
        Engine engine = Engine.start(ctx, config);

        EventBus bus = engine.bus();
        if (!(bus instanceof AgronaRingBus)) {
            throw new IllegalStateException("Engine did not provide AgronaRingBus");
        }
        ManyToOneRingBuffer ring = ((AgronaRingBus) bus).getRingBuffer();
        org.agrona.concurrent.AtomicBuffer ringBuf = ring.buffer();

        long startWallNs = System.nanoTime();
        ReplayStats stats = replayLoop(capturePath, ring, ringBuf, replayTimeNs, engine);
        long elapsedWallNs = System.nanoTime() - startWallNs;

        waitForDrain(bus, 30_000L);
        bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
        bus.flush(5_000L);
        engine.closeGracefully(5_000L);

        long totalEvents = stats.totalEvents;
        double elapsedSec = elapsedWallNs / 1_000_000_000.0;
        double eventsPerSec = elapsedSec > 0 ? totalEvents / elapsedSec : 0;

        printTelemetry(stats, ctx, gateway, engine, totalEvents, eventsPerSec, elapsedSec);
        // Phase 8 liveness: warn if INTERVAL count is zero (truncated capture or interval wiring failure)
        if (stats.intervalCount == 0) {
            System.err.println("WARN: Replay INTERVAL count is zero — likely truncated capture or interval wiring failure");
        }
        // Phase 4 acceptance: guard mismatches must be zero (no key64 collision observed)
        long guardMismatches = engine.orderTableGuardMismatchCount();
        if (guardMismatches != 0) {
            System.err.println("Phase 4 acceptance FAILED: orderTableGuardMismatchCount=" + guardMismatches + " (must be zero)");
            System.exit(1);
        }
        // Phase 5 acceptance: no negative sizes, no crossed book, depth at BBO within tolerance
        if (engine.integrityNegativeSizeCount() != 0) {
            System.err.println("Phase 5 acceptance FAILED: integrityNegativeSizeCount=" + engine.integrityNegativeSizeCount() + " (must be zero)");
            System.exit(1);
        }
        if (engine.integrityCrossedTotalCount() != 0) {
            System.err.println("Phase 5 acceptance FAILED: integrityCrossedTotalCount=" + engine.integrityCrossedTotalCount() + " (no crossed book)");
            System.exit(1);
        }
        final int maxBboDepthDriftTolerance = 5;
        if (stats.maxBboDepthDrift > maxBboDepthDriftTolerance) {
            System.err.println("Phase 5 acceptance FAILED: maxBboDepthDrift=" + stats.maxBboDepthDrift + " (tolerance=" + maxBboDepthDriftTolerance + ")");
            System.exit(1);
        }
        if (determinism != null) {
            determinism.close();
            if (determinism.hash != null) {
                System.out.println("determinism_sha256=" + determinism.hash);
            }
        }
    }

    static void waitForDrain(EventBus bus, long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (bus instanceof AgronaRingBus) {
            ManyToOneRingBuffer r = ((AgronaRingBus) bus).getRingBuffer();
            if (r.size() == 0) {
                break;
            }
            if (System.nanoTime() >= deadline) {
                break;
            }
            Thread.yield();
        }
    }

    static ReplayStats replayLoop(Path path, ManyToOneRingBuffer ring,
                                          org.agrona.concurrent.AtomicBuffer ringBuf,
                                          AtomicLong replayTimeNs, Engine engine) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            MappedByteBuffer buf = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size());
            return replayLoopFromBuffer(buf, ring, ringBuf, replayTimeNs, engine);
        }
    }

    /**
     * Replay from a pre-mapped ByteBuffer (e.g. duplicate of a shared mapping for parallel grid search).
     * Caller must ensure buffer position is at start of file (header will be read here).
     */
    public static ReplayStats replayLoopFromBuffer(ByteBuffer buf, ManyToOneRingBuffer ring,
                                                   org.agrona.concurrent.AtomicBuffer ringBuf,
                                                   AtomicLong replayTimeNs, Engine engine) throws IOException {
        ReplayStats stats = new ReplayStats();
        ReferenceBook refBook = new ReferenceBook();
        DriftMetrics drift = new DriftMetrics();
        CaptureFormat.MboAddRecord add = new CaptureFormat.MboAddRecord();
        CaptureFormat.MboReplaceRecord rep = new CaptureFormat.MboReplaceRecord();
        CaptureFormat.MboCancelRecord can = new CaptureFormat.MboCancelRecord();
        CaptureFormat.MboDepthRecord depth = new CaptureFormat.MboDepthRecord();
        CaptureFormat.TradeRecord trade = new CaptureFormat.TradeRecord();
        CaptureFormat.IntervalRecord interval = new CaptureFormat.IntervalRecord();
        CaptureFormat.ControlRecord control = new CaptureFormat.ControlRecord();

        int version = CaptureFormat.readHeader(buf);
        if (version < 0) {
            throw new IOException("Invalid capture header");
        }
        if (version != CaptureFormat.HEADER_VERSION) {
            throw new IOException("Unsupported capture version " + version);
        }

        while (buf.hasRemaining()) {
                int type = CaptureFormat.readType(buf);
                if (type < 0) {
                    break;
                }
                stats.totalEvents++;

                long claim;
                int index;
                switch (type) {
                    case CaptureFormat.REC_MBO_ADD:
                        if (CaptureFormat.readMboAdd(buf, add) < 0) {
                            throw new IOException("Truncated MBO_ADD");
                        }
                        stats.mboAddCount++;
                        claim = ring.tryClaim(MsgTypes.MSG_MBO_ADD, Layouts.MBO_ADD_LENGTH);
                        if (claim < 0) {
                            stats.droppedEvents++;
                            stats.backpressureCount++;
                            break;
                        }
                        index = (int) claim;
                        HotPathEventEncoder.encodeMboAdd(ringBuf, index, add.key, add.fp, add.side, add.price,
                                add.size, add.exchTs, add.seq);
                        ring.commit(index);
                        replayTimeNs.set(Math.max(replayTimeNs.get(), add.exchTs));
                        refBook.onMboAdd(add.key, add.fp, add.side, add.price, add.size);
                        break;

                    case CaptureFormat.REC_MBO_REPLACE:
                        if (CaptureFormat.readMboReplace(buf, rep) < 0) {
                            throw new IOException("Truncated MBO_REPLACE");
                        }
                        stats.mboReplaceCount++;
                        claim = ring.tryClaim(MsgTypes.MSG_MBO_REPLACE, Layouts.MBO_REPLACE_LENGTH);
                        if (claim < 0) {
                            stats.droppedEvents++;
                            stats.backpressureCount++;
                            break;
                        }
                        index = (int) claim;
                        HotPathEventEncoder.encodeMboReplace(ringBuf, index, rep.key, rep.fp, rep.side, rep.price,
                                rep.size, rep.exchTs, rep.seq);
                        ring.commit(index);
                        replayTimeNs.set(Math.max(replayTimeNs.get(), rep.exchTs));
                        refBook.onMboReplace(rep.key, rep.fp, rep.side, rep.price, rep.size);
                        break;

                    case CaptureFormat.REC_MBO_CANCEL:
                        if (CaptureFormat.readMboCancel(buf, can) < 0) {
                            throw new IOException("Truncated MBO_CANCEL");
                        }
                        stats.mboCancelCount++;
                        claim = ring.tryClaim(MsgTypes.MSG_MBO_CANCEL, Layouts.MBO_CANCEL_LENGTH);
                        if (claim < 0) {
                            stats.droppedEvents++;
                            stats.backpressureCount++;
                            break;
                        }
                        index = (int) claim;
                        HotPathEventEncoder.encodeMboCancel(ringBuf, index, can.key, can.fp, can.exchTs, can.seq);
                        ring.commit(index);
                        replayTimeNs.set(Math.max(replayTimeNs.get(), can.exchTs));
                        refBook.onMboCancel(can.key, can.fp);
                        break;

                    case CaptureFormat.REC_MBO_DEPTH:
                        if (CaptureFormat.readMboDepth(buf, depth) < 0) {
                            throw new IOException("Truncated MBO_DEPTH");
                        }
                        stats.mboDepthCount++;
                        claim = ring.tryClaim(MsgTypes.MSG_MBO_DEPTH, Layouts.MBO_DEPTH_LENGTH);
                        if (claim < 0) {
                            stats.droppedEvents++;
                            stats.backpressureCount++;
                            break;
                        }
                        index = (int) claim;
                        MsgEncoder.encodeMboDepth(ringBuf, index, depth.side, depth.price, depth.size,
                                depth.exchTs, depth.seq);
                        ring.commit(index);
                        replayTimeNs.set(Math.max(replayTimeNs.get(), depth.exchTs));
                        break;

                    case CaptureFormat.REC_TRADE:
                        if (CaptureFormat.readTrade(buf, trade) < 0) {
                            throw new IOException("Truncated TRADE");
                        }
                        stats.tradeCount++;
                        claim = ring.tryClaim(MsgTypes.MSG_TRADE, Layouts.TRADE_LENGTH);
                        if (claim < 0) {
                            stats.droppedEvents++;
                            stats.backpressureCount++;
                            break;
                        }
                        index = (int) claim;
                        HotPathEventEncoder.encodeTrade(ringBuf, index, trade.price, trade.size,
                                trade.isBidAggressor, trade.exchTs, trade.localTs);
                        ring.commit(index);
                        replayTimeNs.set(Math.max(replayTimeNs.get(), trade.localTs));
                        refBook.onTrade(trade.price, trade.size, trade.isBidAggressor);
                        drift.update(trade.localTs, engine.bestBid(), engine.bestAsk(),
                                refBook.bestBid(), refBook.bestAsk());
                        updateDepthDriftAtBbo(engine, refBook, stats);
                        break;

                    case CaptureFormat.REC_INTERVAL:
                        if (CaptureFormat.readInterval(buf, interval) < 0) {
                            throw new IOException("Truncated INTERVAL");
                        }
                        stats.intervalCount++;
                        claim = ring.tryClaim(MsgTypes.MSG_INTERVAL, Layouts.INTERVAL_LENGTH);
                        if (claim < 0) {
                            stats.droppedEvents++;
                            stats.backpressureCount++;
                            break;
                        }
                        index = (int) claim;
                        HotPathEventEncoder.encodeInterval(ringBuf, index, interval.localTs);
                        ring.commit(index);
                        replayTimeNs.set(interval.localTs);
                        drift.update(interval.localTs, engine.bestBid(), engine.bestAsk(),
                                refBook.bestBid(), refBook.bestAsk());
                        updateDepthDriftAtBbo(engine, refBook, stats);
                        break;

                    case CaptureFormat.REC_CONTROL_RESYNC:
                        if (CaptureFormat.readControlResync(buf, control) < 0) {
                            throw new IOException("Truncated CONTROL_RESYNC");
                        }
                        stats.controlResyncCount++;
                        if (control.reason == Layouts.CONTROL_REASON_STARTUP) {
                            stats.sawStartup = true;
                        } else if (control.reason == Layouts.CONTROL_REASON_SHUTDOWN) {
                            stats.sawShutdown = true;
                        }
                        claim = ring.tryClaim(MsgTypes.MSG_CONTROL_RESYNC, Layouts.CONTROL_RESYNC_LENGTH);
                        if (claim < 0) {
                            stats.droppedEvents++;
                            stats.backpressureCount++;
                            break;
                        }
                        index = (int) claim;
                        HotPathEventEncoder.encodeControlResync(ringBuf, index, control.reason);
                        ring.commit(index);
                        break;

                    default:
                        throw new IOException("Unknown record type: " + type);
                }
            }

        stats.maxBidDriftTicks = drift.maxBidDriftTicks;
        stats.maxAskDriftTicks = drift.maxAskDriftTicks;
        stats.totalDriftDurationNs = drift.totalDriftDurationNs;
        stats.numberOfDriftSegments = drift.numberOfDriftSegments;
        return stats;
    }

    private static void printTelemetry(ReplayStats stats, StrategyContext ctx, NoopOrderGateway gateway,
                                       Engine engine, long totalEvents, double eventsPerSec, double elapsedSec) {
        System.out.println("--- Replay telemetry (v12.2.2) ---");
        System.out.println("total_events_processed=" + totalEvents);
        System.out.println("total_armed_setups=" + ctx.decisionTelemetry().fsmArmed());
        System.out.println("total_noop_gateway_executions=" + gateway.totalExecutions());
        System.out.println("throughput_events_per_sec=" + String.format("%.2f", eventsPerSec));
        System.out.println("elapsed_wall_sec=" + String.format("%.2f", elapsedSec));
        System.out.println("dropped_events=" + stats.droppedEvents + " backpressure=" + stats.backpressureCount);
        System.out.println("mboAdd=" + stats.mboAddCount + " mboReplace=" + stats.mboReplaceCount
                + " mboCancel=" + stats.mboCancelCount + " mboDepth=" + stats.mboDepthCount
                + " trade=" + stats.tradeCount + " interval=" + stats.intervalCount
                + " controlResync=" + stats.controlResyncCount);
        System.out.println("gateway: sendLimit=" + gateway.sendLimitCount() + " sendStopLimit=" + gateway.sendStopLimitCount()
                + " cancel=" + gateway.cancelCount() + " replace=" + gateway.replaceCount()
                + " cancelAll=" + gateway.cancelAllCount() + " flatten=" + gateway.flattenCount());
        System.out.println("drift: maxBidTicks=" + stats.maxBidDriftTicks + " maxAskTicks=" + stats.maxAskDriftTicks
                + " totalDriftNs=" + stats.totalDriftDurationNs + " segments=" + stats.numberOfDriftSegments);
        System.out.println("markers: sawStartup=" + stats.sawStartup + " sawShutdown=" + stats.sawShutdown);
        Metrics m = engine.snapshotMetrics();
        System.out.println("integrity=" + ctx.getIntegrityFsm().state());
        System.out.println("suspect=" + m.suspectCount + " dirty=" + m.dirtyCount + " resync=" + m.resyncCount
                + " overflow=" + m.overflowCount);
        System.out.println("latency_us p50=" + m.consumerP50Micros + " p99=" + m.consumerP99Micros
                + " p999=" + m.consumerP999Micros);
        // Phase 4 acceptance: probe depths and guard mismatches (guard mismatches must be zero)
        System.out.println("phase4_order_table maxInsertProbeDepth=" + engine.orderTableMaxInsertProbeDepth()
                + " maxFindProbeDepth=" + engine.orderTableMaxFindProbeDepth()
                + " guardMismatchCount=" + engine.orderTableGuardMismatchCount());
        // Phase 5 acceptance: no negative sizes, no crossed book, depth at BBO within tolerance
        System.out.println("phase5_book integrityNegativeSizeCount=" + engine.integrityNegativeSizeCount()
                + " integrityCrossedTotalCount=" + engine.integrityCrossedTotalCount()
                + " maxBboDepthDrift=" + stats.maxBboDepthDrift);
    }

    private static void updateDepthDriftAtBbo(Engine engine, ReferenceBook refBook, ReplayStats stats) {
        int engineBid = engine.bestBid();
        int engineAsk = engine.bestAsk();
        int refBid = refBook.bestBid();
        int refAsk = refBook.bestAsk();
        if (engineBid != refBid || engineAsk != refAsk) {
            return;
        }
        if (engineBid == Integer.MIN_VALUE || engineAsk == Integer.MAX_VALUE) {
            return;
        }
        int driftBid = Math.abs(engine.depthAt(true, engineBid) - refBook.depthAt(true, refBid));
        int driftAsk = Math.abs(engine.depthAt(false, engineAsk) - refBook.depthAt(false, refAsk));
        if (driftBid > stats.maxBboDepthDrift) {
            stats.maxBboDepthDrift = driftBid;
        }
        if (driftAsk > stats.maxBboDepthDrift) {
            stats.maxBboDepthDrift = driftAsk;
        }
    }

    static final class ReplayStats {
        long totalEvents;
        long droppedEvents;
        long backpressureCount;
        long maxBidDriftTicks;
        long maxAskDriftTicks;
        long totalDriftDurationNs;
        long numberOfDriftSegments;
        int maxBboDepthDrift;  // Phase 5: max |engine depth - ref depth| at BBO when BBO matches
        long mboAddCount;
        long mboReplaceCount;
        long mboCancelCount;
        long mboDepthCount;
        long tradeCount;
        long intervalCount;
        long controlResyncCount;
        boolean sawStartup;
        boolean sawShutdown;
    }

    private static final class DriftMetrics {
        long maxBidDriftTicks;
        long maxAskDriftTicks;
        long totalDriftDurationNs;
        long numberOfDriftSegments;
        long lastLocalTs;
        boolean drifting;

        void update(long localTs, int engineBid, int engineAsk, int refBid, int refAsk) {
            long bidDrift = driftTicks(engineBid, refBid, Integer.MIN_VALUE);
            long askDrift = driftTicks(engineAsk, refAsk, Integer.MAX_VALUE);
            if (bidDrift > maxBidDriftTicks) maxBidDriftTicks = bidDrift;
            if (askDrift > maxAskDriftTicks) maxAskDriftTicks = askDrift;
            boolean mismatch = engineBid != refBid || engineAsk != refAsk;
            if (mismatch && !drifting) {
                drifting = true;
                numberOfDriftSegments++;
            } else if (!mismatch && drifting) {
                drifting = false;
            }
            if (localTs > lastLocalTs) {
                if (drifting) totalDriftDurationNs += (localTs - lastLocalTs);
                lastLocalTs = localTs;
            }
        }

        long driftTicks(int enginePx, int refPx, int emptyValue) {
            if (enginePx == emptyValue && refPx == emptyValue) return 0L;
            if (enginePx == emptyValue || refPx == emptyValue) return 0L;
            return Math.abs(enginePx - refPx);
        }
    }

    static String computeDeterminismHash(Path capturePath) throws Exception {
        Args args = new Args();
        args.capturePath = capturePath;
        args.hash = true;
        EngineConfig config = EngineConfig.defaults()
                .withAllowReplayTimestampRewind(true)
                .withEnableMlInReplay(true);
        NoopOrderGateway gateway = new NoopOrderGateway();
        final AtomicLong replayTimeNs = new AtomicLong(0L);
        StrategyContext ctx = new StrategyContext("REPLAY", 1.0, gateway, replayTimeNs::get, config, null);
        DeterminismResult determinism = createDeterminism(ctx, args);
        Engine engine = Engine.start(ctx, config);
        try {
            EventBus bus = engine.bus();
            if (bus instanceof AgronaRingBus) {
                ManyToOneRingBuffer ring = ((AgronaRingBus) bus).getRingBuffer();
                replayLoop(capturePath, ring, ring.buffer(), replayTimeNs, engine);
                waitForDrain(bus, 5_000L);
                bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
                bus.flush(2_000L);
            }
            engine.closeGracefully(2_000L);
        } finally {
            if (determinism != null) {
                determinism.close();
            }
        }
        return determinism == null ? null : determinism.hash;
    }

    private static DeterminismResult createDeterminism(StrategyContext ctx, Args args) throws IOException,
            NoSuchAlgorithmException {
        if (!args.hash && args.csvPath == null) {
            return null;
        }
        MessageDigest digest = args.hash ? MessageDigest.getInstance("SHA-256") : null;
        CsvExporter exporter;
        if (args.csvPath != null) {
            exporter = new CsvExporter(new FileOutputStream(args.csvPath.toFile(), false), digest);
        } else {
            exporter = new CsvExporter(new ByteArrayOutputStream(), digest);
        }
        StrategyFsm.DeterminismRecorder recorder = new ReplayDeterminismRecorder(exporter);
        ctx.setDeterminismRecorder(recorder);
        return new DeterminismResult(exporter, digest);
    }

    private static final class DeterminismResult implements AutoCloseable {
        private final CsvExporter exporter;
        private final MessageDigest digest;
        private String hash;
        private boolean closed;

        DeterminismResult(CsvExporter exporter, MessageDigest digest) {
            this.exporter = exporter;
            this.digest = digest;
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            exporter.close();
            if (digest != null) {
                hash = toHex(digest.digest());
            }
        }
    }

    private static final class ReplayDeterminismRecorder implements StrategyFsm.DeterminismRecorder {
        private final CsvExporter exporter;
        private final StringBuilder sb = new StringBuilder(512);

        ReplayDeterminismRecorder(CsvExporter exporter) {
            this.exporter = exporter;
        }

        @Override
        public void recordState(StrategyFsm.State state, long nowNs) {
            try {
                exporter.recordState(nowNs, state.name());
            } catch (IOException ignored) {
            }
        }

        @Override
        public void recordOrder(boolean isBuy, int priceTicks, int size, long nowNs) {
            try {
                exporter.recordOrder(nowNs, isBuy, priceTicks, size);
            } catch (IOException ignored) {
            }
        }

        @Override
        public void recordDecision(StrategyFsm.DecisionRecord record) {
            if (record == null) return;
            try {
                String features = formatFeatures(record.features);
                String scores = formatScores(record);
                String gates = formatGates(record);
                exporter.recordDecisionRecord(record.ts, features, scores, gates);
            } catch (IOException ignored) {
            }
        }

        private String formatFeatures(double[] features) {
            sb.setLength(0);
            sb.append("f=");
            if (features != null) {
                for (int i = 0; i < features.length; i++) {
                    if (i > 0) sb.append('|');
                    sb.append(String.format(java.util.Locale.US, "%.4f", features[i]));
                }
            }
            return sb.toString();
        }

        private String formatScores(StrategyFsm.DecisionRecord record) {
            sb.setLength(0);
            sb.append("pDir=").append(String.format(java.util.Locale.US, "%.4f", record.pDir));
            sb.append(";pFill=").append(String.format(java.util.Locale.US, "%.4f", record.pFill));
            sb.append(";markoutAvg=").append(String.format(java.util.Locale.US, "%.4f", record.markoutAvg));
            sb.append(";markoutSamples=").append(record.markoutSamples);
            sb.append(";guardrailActive=").append(record.guardrailActive);
            return sb.toString();
        }

        private String formatGates(StrategyFsm.DecisionRecord record) {
            sb.setLength(0);
            sb.append("integrityOk=").append(record.integrityOk);
            sb.append(";riskOk=").append(record.riskOk);
            sb.append(";setupOk=").append(record.setupOk);
            sb.append(";warmup=").append(record.warmup);
            sb.append(";warmupOk=").append(record.warmupOk);
            sb.append(";modelOk=").append(record.modelOk);
            sb.append(";guardrailOk=").append(record.guardrailOk);
            sb.append(";action=").append(record.action);
            sb.append(";reason=").append(record.reason);
            return sb.toString();
        }
    }

    private static final class Args {
        Path capturePath;
        Path csvPath;
        boolean hash;
        boolean smokeDist;

        static Args parse(String[] args) {
            Args parsed = new Args();
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                if ("--csv".equals(arg) && i + 1 < args.length) {
                    parsed.csvPath = Path.of(args[++i]);
                } else if ("--hash".equals(arg)) {
                    parsed.hash = true;
                } else if ("--smoke-dist".equals(arg)) {
                    parsed.smokeDist = true;
                } else if (!arg.startsWith("--") && parsed.capturePath == null) {
                    parsed.capturePath = Path.of(arg);
                }
            }
            return parsed;
        }
    }

    /**
     * Smoke-test config: looser detector thresholds to diagnose the distribution
     * classifier without it being gated out before we can observe it.
     * All gates remain active; only arming thresholds are relaxed.
     */
    private static EngineConfig buildSmokeDistConfig() {
        EngineConfig base = EngineConfig.defaults()
                .withAllowReplayTimestampRewind(true)
                .withEnableMlInReplay(true);
        EngineConfig.A3Params a3 = base.toA3Params();
        a3.zAbsMin = 2.0;
        a3.zSweepMin = 1.5;
        a3.minLevelsCleared = 2;
        return base.rebuildWith(a3);
    }

    private static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >>> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
