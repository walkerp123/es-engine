package com.asd.v12_2.replay;

import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.strategy.StrategyContext;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;

/**
 * Systematic parameter sweep over EWMA baselines, Z-score thresholds, and ML gate parameters
 * across a single binary capture. Runs multiple Engine replays in parallel (shared mapped file,
 * one buffer duplicate per run), scores each run, and reports the top 5 parameter sets.
 * <p>
 * Objective: (Total Fills * Win Rate) - Drawdown Penalty, using NoopOrderGateway telemetry
 * and MarkoutTracker (via StrategyContext.getMarkoutAverage()).
 */
public final class ParameterGridSearch {

    private static final int DRAIN_TIMEOUT_MS = 30_000;
    private static final int SHUTDOWN_TIMEOUT_MS = 5_000;
    private static final int DEFAULT_PARALLELISM = 16;

    private ParameterGridSearch() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: ParameterGridSearch <capture.bin> [parallelism]");
            System.exit(1);
        }
        Path capturePath = Path.of(args[0]);
        int parallelism = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_PARALLELISM;

        List<ParamSet> grid = buildGrid();
        System.out.println("Grid size: " + grid.size() + " parameter combinations, parallelism=" + parallelism);

        MappedByteBuffer sharedBuf;
        try (FileChannel channel = FileChannel.open(capturePath, StandardOpenOption.READ)) {
            sharedBuf = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size());
        }

        ConcurrentLinkedQueue<ScoredParams> allResults = new ConcurrentLinkedQueue<>();
        ExecutorService executor = Executors.newFixedThreadPool(parallelism);
        try {
            for (ParamSet params : grid) {
                ByteBuffer duplicate = sharedBuf.duplicate();
                duplicate.rewind();
                executor.submit(new ReplayTask(duplicate, params, allResults));
            }
            executor.shutdown();
            if (!executor.awaitTermination(2, TimeUnit.HOURS)) {
                executor.shutdownNow();
                System.err.println("Timeout waiting for replays");
            }
        } finally {
            executor.shutdownNow();
        }

        List<ScoredParams> sorted = new ArrayList<>(allResults);
        sorted.sort((a, b) -> Double.compare(b.score, a.score));
        int top = Math.min(5, sorted.size());
        System.out.println();
        printTopParameterMatrix(sorted, top);
    }

    private static List<ParamSet> buildGrid() {
        List<ParamSet> out = new ArrayList<>();
        // absDecayHalfLifeMs: 100 to 500 ms, step 100
        long[] halfLifeMs = { 100L, 200L, 300L, 400L, 500L };
        // zAbsMin: 2.0 to 3.5, step 0.5
        double[] zAbsMin = { 2.0, 2.5, 3.0, 3.5 };
        // zSweepMin: 1.5 to 3.0, step 0.5
        double[] zSweepMin = { 1.5, 2.0, 2.5, 3.0 };
        // gammaDir: 0.50 to 0.65, step 0.05
        double[] gammaDir = { 0.50, 0.55, 0.60, 0.65 };
        // gammaFill: 0.50 to 0.70, step 0.05
        double[] gammaFill = { 0.50, 0.55, 0.60, 0.65, 0.70 };

        for (long hl : halfLifeMs) {
            for (double za : zAbsMin) {
                for (double zs : zSweepMin) {
                    for (double gd : gammaDir) {
                        for (double gf : gammaFill) {
                            out.add(new ParamSet(hl, za, zs, gd, gf));
                        }
                    }
                }
            }
        }
        return out;
    }

    private static void printTopParameterMatrix(List<ScoredParams> sorted, int top) {
        System.out.println("=== Top " + top + " parameter sets (by composite score) ===");
        String header = String.format("%-18s %-10s %-10s %-10s %-10s %-12s %-8s %-10s %-12s",
                "absDecayHalfLifeMs", "zAbsMin", "zSweepMin", "gammaDir", "gammaFill",
                "score", "fills", "winRate", "drawdownPen");
        System.out.println(header);
        System.out.println(new String(new char[header.length()]).replace('\0', '-'));

        for (int i = 0; i < top; i++) {
            ScoredParams s = sorted.get(i);
            System.out.printf("%-18d %-10.2f %-10.2f %-10.2f %-10.2f %-12.4f %-8d %-10.4f %-12.4f%n",
                    s.params.absDecayHalfLifeMs,
                    s.params.zAbsMin,
                    s.params.zSweepMin,
                    s.params.gammaDir,
                    s.params.gammaFill,
                    s.score,
                    s.totalFills,
                    s.winRate,
                    s.drawdownPenalty);
        }
    }

    private static final class ParamSet {
        final long absDecayHalfLifeMs;
        final double zAbsMin;
        final double zSweepMin;
        final double gammaDir;
        final double gammaFill;

        ParamSet(long absDecayHalfLifeMs, double zAbsMin, double zSweepMin, double gammaDir, double gammaFill) {
            this.absDecayHalfLifeMs = absDecayHalfLifeMs;
            this.zAbsMin = zAbsMin;
            this.zSweepMin = zSweepMin;
            this.gammaDir = gammaDir;
            this.gammaFill = gammaFill;
        }
    }

    private static final class ScoredParams {
        final ParamSet params;
        final double score;
        final int totalFills;
        final double winRate;
        final double drawdownPenalty;

        ScoredParams(ParamSet params, double score, int totalFills, double winRate, double drawdownPenalty) {
            this.params = params;
            this.score = score;
            this.totalFills = totalFills;
            this.winRate = winRate;
            this.drawdownPenalty = drawdownPenalty;
        }
    }

    private static final class ReplayTask implements Callable<Void> {
        private final ByteBuffer buffer;
        private final ParamSet params;
        private final ConcurrentLinkedQueue<ScoredParams> results;

        ReplayTask(ByteBuffer buffer, ParamSet params, ConcurrentLinkedQueue<ScoredParams> results) {
            this.buffer = buffer;
            this.params = params;
            this.results = results;
        }

        @Override
        public Void call() {
            try {
                EngineConfig config = EngineConfig.defaults()
                        .withAllowReplayTimestampRewind(true)
                        .withEnableMlInReplay(true)
                        .withGridSearchParams(
                                params.absDecayHalfLifeMs,
                                params.zAbsMin,
                                params.zSweepMin,
                                params.gammaDir,
                                params.gammaFill);

                NoopOrderGateway gateway = new NoopOrderGateway();
                AtomicLong replayTimeNs = new AtomicLong(0L);
                StrategyContext ctx = new StrategyContext("GRID", 1.0, gateway, replayTimeNs::get, config, null);
                Engine engine = Engine.start(ctx, config);

                EventBus bus = engine.bus();
                if (!(bus instanceof AgronaRingBus)) {
                    results.add(new ScoredParams(params, Double.NEGATIVE_INFINITY, 0, 0.0, 0.0));
                    return null;
                }
                ManyToOneRingBuffer ring = ((AgronaRingBus) bus).getRingBuffer();
                ReplayMain.replayLoopFromBuffer(buffer, ring, ring.buffer(), replayTimeNs, engine);

                waitForDrain(bus, DRAIN_TIMEOUT_MS);
                bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
                bus.flush(SHUTDOWN_TIMEOUT_MS);
                engine.closeGracefully(SHUTDOWN_TIMEOUT_MS);

                int totalFills = (int) (gateway.sendLimitCount() + gateway.sendStopLimitCount());
                long orderSent = ctx.decisionTelemetry().orderSent();
                long fsmArmed = ctx.decisionTelemetry().fsmArmed();
                long fsmFired = ctx.decisionTelemetry().fsmFired();
                double markoutAvg = ctx.getMarkoutAverage();

                double winRate = orderSent > 0
                        ? Math.max(0.0, Math.min(1.0, 0.5 + markoutAvg))
                        : 0.0;
                double drawdownPenalty = markoutAvg < 0 ? -markoutAvg * 2.0 : 0.0;
                double score = (totalFills * winRate) - drawdownPenalty;

                results.add(new ScoredParams(params, score, totalFills, winRate, drawdownPenalty));
            } catch (IOException e) {
                results.add(new ScoredParams(params, Double.NEGATIVE_INFINITY, 0, 0.0, 0.0));
            } catch (Throwable t) {
                t.printStackTrace();
                results.add(new ScoredParams(params, Double.NEGATIVE_INFINITY, 0, 0.0, 0.0));
            }
            return null;
        }

        private static void waitForDrain(EventBus bus, long timeoutMs) {
            long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
            while (bus instanceof AgronaRingBus) {
                ManyToOneRingBuffer r = ((AgronaRingBus) bus).getRingBuffer();
                if (r.size() == 0) break;
                if (System.nanoTime() >= deadline) break;
                Thread.yield();
            }
        }
    }
}
