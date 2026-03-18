package com.asd.v12_2.replay;

import com.asd.v12_2.core.Engine;
import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.strategy.StrategyContext;
import com.asd.v12_2.core.telemetry.Metrics;

import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs a single replay scenario against a captured session and prints final counters in one place.
 * This is intended for small, explicit comparisons against the same tape rather than broad grid search.
 */
public final class FocusedReplayMain {

    private static final String PRESET_BOOKMAP_REPLAY = "bookmap-replay";
    private static final String BOOKMAP_ALIAS = "ESZ5.CME@RITHMIC";
    private static final double BOOKMAP_TICK_SIZE = 0.25;

    private FocusedReplayMain() {
    }

    public static void main(String[] args) throws Exception {
        Args parsed = Args.parse(args);
        if (parsed.capturePath == null) {
            System.err.println("Usage: FocusedReplayMain <capture.bin> [--label name] [--preset bookmap-replay]"
                    + " [--quiet|--verbose] [--replayValidationMode FULL_FIDELITY|SIGNAL_VALIDATION]"
                    + " [--zAbsMin x] [--zSweepMin x] [--minLevels n] [--impactProximityTicks n]"
                    + " [--distConfMin x] [--gammaDir x] [--gammaFill x] [--modelWarmupSamples n]"
                    + " [--orphanBudget n] [--liqMismatchBudget n]");
            System.exit(1);
        }

        PrintStream originalOut = System.out;
        PrintStream originalErr = System.err;
        PrintStream quiet = null;
        try {
            if (parsed.quiet) {
                quiet = new PrintStream(OutputStream.nullOutputStream(), false, StandardCharsets.UTF_8);
                System.setOut(quiet);
                System.setErr(quiet);
            }
            RunResult result = run(parsed);
            if (parsed.quiet) {
                System.setOut(originalOut);
                System.setErr(originalErr);
            }
            result.print(originalOut);
        } catch (Throwable t) {
            if (parsed.quiet) {
                System.setOut(originalOut);
                System.setErr(originalErr);
            }
            t.printStackTrace(originalErr);
            System.exit(1);
        } finally {
            if (quiet != null) {
                quiet.close();
            }
        }
    }

    private static RunResult run(Args args) throws IOException {
        EngineConfig config = buildConfig(args);
        NoopOrderGateway gateway = new NoopOrderGateway();
        AtomicLong replayTimeNs = new AtomicLong(0L);

        StrategyContext ctx = null;
        Engine engine = null;
        ReplayMain.ReplayStats replayStats;
        long startedNs = System.nanoTime();
        try {
            ctx = new StrategyContext(BOOKMAP_ALIAS, BOOKMAP_TICK_SIZE, gateway, replayTimeNs::get, config, null);
            ctx.setFsmTraceLog(msg -> { });
            ctx.setAllowReplayTimestampRewind(config.allowReplayTimestampRewind);
            ctx.setSignalTimebase(StrategyContext.SignalTimebase.LOCAL);
            ctx.setSelectionEnabled(true);
            ctx.setAbsorptionGateEnabled(true);
            engine = Engine.start(ctx, config);

            EventBus bus = engine.bus();
            if (!(bus instanceof AgronaRingBus)) {
                throw new IllegalStateException("Engine did not provide AgronaRingBus");
            }
            ManyToOneRingBuffer ring = ((AgronaRingBus) bus).getRingBuffer();
            replayStats = ReplayMain.replayLoop(args.capturePath, ring, ring.buffer(), replayTimeNs, engine);
            ReplayMain.waitForDrain(bus, 30_000L);
            bus.controlResync(Layouts.CONTROL_REASON_SHUTDOWN);
            bus.flush(5_000L);
        } finally {
            if (engine != null) {
                engine.closeGracefully(5_000L);
            }
        }
        long elapsedNs = System.nanoTime() - startedNs;
        return RunResult.capture(args, config, replayStats, gateway, ctx, engine, elapsedNs);
    }

    static EngineConfig buildConfig(Args args) {
        EngineConfig config;
        if (PRESET_BOOKMAP_REPLAY.equalsIgnoreCase(args.preset)) {
            config = buildBookmapReplayBaseline();
        } else {
            throw new IllegalArgumentException("Unsupported preset: " + args.preset);
        }

        EngineConfig.A3Params a3 = config.toA3Params();
        if (args.zAbsMin != null) {
            a3.zAbsMin = args.zAbsMin;
        }
        if (args.zSweepMin != null) {
            a3.zSweepMin = args.zSweepMin;
        }
        if (args.minLevels != null) {
            a3.minLevelsCleared = args.minLevels;
        }
        if (args.impactProximityTicks != null) {
            a3.impactProximityTicks = args.impactProximityTicks;
        }
        if (args.distConfMin != null) {
            a3.distConfMin = args.distConfMin;
        }
        if (args.gammaDir != null) {
            a3.gammaDir = args.gammaDir;
        }
        if (args.gammaFill != null) {
            a3.gammaFill = args.gammaFill;
        }
        if (args.modelWarmupSamples != null) {
            a3.modelWarmupSamples = args.modelWarmupSamples;
        }
        if (args.replayValidationMode != null) {
            a3.replayValidationMode = args.replayValidationMode;
        }
        if (args.orphanBudgetTokens != null) {
            a3.orphanBudgetTokens = args.orphanBudgetTokens;
        }
        if (args.liqMismatchBudgetTokens != null) {
            a3.liqMismatchBudgetTokens = args.liqMismatchBudgetTokens;
        }
        return config.rebuildWith(a3);
    }

    static EngineConfig buildBookmapReplayBaseline() {
        EngineConfig.A3Params a3 = new EngineConfig.A3Params();
        a3.activeWindowTicks = 32;
        a3.absDecayHalfLifeMs = 250L;
        a3.zAbsMin = 0.60;
        a3.absMinPersistMs = 0L;
        a3.absorptionMode = EngineConfig.AbsorptionMode.AUTO;
        a3.absDepthTradeWindowMs = 300L;
        a3.icebergReloadMode = EngineConfig.IcebergReloadMode.AUTO;
        a3.icebergCancelAddHeuristic = false;
        a3.icebergCancelAddRecoveryMs = EngineConfig.DEFAULT_ICEBERG_CANCEL_ADD_RECOVERY_MS;
        a3.sweepMaxGapMs = 2L;
        a3.minLevelsCleared = 1;
        a3.zSweepMin = 0.60;
        a3.distWindowMs = 5L;
        a3.distRefillHigh = 0.80;
        a3.distRefillLow = 0.30;
        a3.distConfMin = 0.50;
        a3.impactProximityTicks = 2;
        a3.markoutHorizonMs = 1000L;
        a3.dirLabelTicks = 0.50;
        a3.fillWindowMs = 2000L;
        a3.toxMaeTicks = 2;
        a3.toxWindowMs = 500L;
        a3.gammaDir = 0.60;
        a3.gammaFill = 0.60;
        a3.modelWarmupSamples = 200;
        a3.markoutGuardrailWindow = 200;
        a3.defaultQty = 1;
        a3.entryTtlMsPassive = 250L;
        a3.entryTtlMsMarketable = 50L;
        a3.maxEntrySlippageTicks = 0;
        a3.stopTicksFade = 2;
        a3.targetTicksFade = 2;
        a3.stopTicksVacuum = 5;
        a3.targetTicksVacuum = 8;
        a3.maxHoldMs = 1500L;
        a3.cooldownMs = 500L;
        a3.maxPosition = 1;
        a3.maxConsecutiveLosses = 3;
        a3.maxTradesPer5Min = 10;
        a3.maxRejectsPerMin = 5;
        a3.forceReplayMode = true;
        a3.enableMlInReplay = true;
        a3.replayValidationMode = EngineConfig.ReplayValidationMode.FULL_FIDELITY;
        a3.realTrading = false;
        a3.isReplay = true;

        return new EngineConfig(
                EngineConfig.DEFAULT_RING_CAPACITY_BYTES,
                32,
                0.60,
                0.60,
                500L * 1_000_000L,
                1,
                3,
                10,
                EngineConfig.DEFAULT_REJECTION_RATE,
                5,
                EngineConfig.DEFAULT_TRADE_WINDOW_NS,
                false,
                false,
                EngineConfig.DEFAULT_SESSION_START_NS,
                EngineConfig.DEFAULT_SESSION_END_NS,
                EngineConfig.DEFAULT_LUNCH_START_NS,
                EngineConfig.DEFAULT_LUNCH_END_NS,
                false,
                null,
                EngineConfig.DEFAULT_CAPTURE_BUFFER_BYTES,
                EngineConfig.DEFAULT_CAPTURE_QUEUE_DEPTH,
                EngineConfig.DEFAULT_CAPTURE_ASYNC,
                EngineConfig.DEFAULT_IDLE_STRATEGY,
                EngineConfig.DEFAULT_IDLE_PARK_NS,
                true,
                1,
                8,
                5,
                2,
                0,
                EngineConfig.DEFAULT_SWEEP_WINDOW_NS,
                1,
                0,
                0,
                2L * 1_000_000L,
                5L * 1_000_000L,
                0,
                0L,
                0.60,
                0L,
                250L * 1_000_000L,
                0.60,
                200,
                a3);
    }

    static final class Args {
        Path capturePath;
        String preset = PRESET_BOOKMAP_REPLAY;
        String label = "scenario";
        boolean quiet = true;
        Double zAbsMin;
        Double zSweepMin;
        Integer minLevels;
        Integer impactProximityTicks;
        Double distConfMin;
        Double gammaDir;
        Double gammaFill;
        Integer modelWarmupSamples;
        EngineConfig.ReplayValidationMode replayValidationMode;
        Integer orphanBudgetTokens;
        Integer liqMismatchBudgetTokens;

        static Args parse(String[] args) {
            Args parsed = new Args();
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                switch (arg) {
                    case "--preset":
                        parsed.preset = requireValue(args, ++i, arg);
                        break;
                    case "--label":
                        parsed.label = requireValue(args, ++i, arg);
                        break;
                    case "--quiet":
                        parsed.quiet = true;
                        break;
                    case "--verbose":
                        parsed.quiet = false;
                        break;
                    case "--zAbsMin":
                        parsed.zAbsMin = Double.parseDouble(requireValue(args, ++i, arg));
                        break;
                    case "--zSweepMin":
                        parsed.zSweepMin = Double.parseDouble(requireValue(args, ++i, arg));
                        break;
                    case "--minLevels":
                        parsed.minLevels = Integer.parseInt(requireValue(args, ++i, arg));
                        break;
                    case "--impactProximityTicks":
                        parsed.impactProximityTicks = Integer.parseInt(requireValue(args, ++i, arg));
                        break;
                    case "--distConfMin":
                        parsed.distConfMin = Double.parseDouble(requireValue(args, ++i, arg));
                        break;
                    case "--gammaDir":
                        parsed.gammaDir = Double.parseDouble(requireValue(args, ++i, arg));
                        break;
                    case "--gammaFill":
                        parsed.gammaFill = Double.parseDouble(requireValue(args, ++i, arg));
                        break;
                    case "--modelWarmupSamples":
                        parsed.modelWarmupSamples = Integer.parseInt(requireValue(args, ++i, arg));
                        break;
                    case "--replayValidationMode":
                        parsed.replayValidationMode = EngineConfig.ReplayValidationMode.valueOf(
                                requireValue(args, ++i, arg).toUpperCase(Locale.ROOT));
                        break;
                    case "--orphanBudget":
                        parsed.orphanBudgetTokens = Integer.parseInt(requireValue(args, ++i, arg));
                        break;
                    case "--liqMismatchBudget":
                        parsed.liqMismatchBudgetTokens = Integer.parseInt(requireValue(args, ++i, arg));
                        break;
                    default:
                        if (arg.startsWith("--")) {
                            throw new IllegalArgumentException("Unknown argument: " + arg);
                        }
                        if (parsed.capturePath == null) {
                            parsed.capturePath = Path.of(arg);
                        } else {
                            throw new IllegalArgumentException("Unexpected argument: " + arg);
                        }
                        break;
                }
            }
            return parsed;
        }

        private static String requireValue(String[] args, int index, String flag) {
            if (index >= args.length) {
                throw new IllegalArgumentException("Missing value for " + flag);
            }
            return args[index];
        }
    }

    static final class RunResult {
        final String label;
        final String preset;
        final EngineConfig.ReplayValidationMode replayValidationMode;
        final double zAbsMin;
        final double zSweepMin;
        final int minLevels;
        final int impactProximityTicks;
        final double distConfMin;
        final double gammaDir;
        final double gammaFill;
        final int modelWarmupSamples;
        final int orphanBudgetTokens;
        final int liqMismatchBudgetTokens;
        final long totalEvents;
        final double elapsedSec;
        final double eventsPerSec;
        final String finalIntegrityState;
        final long suspectCount;
        final long dirtyCount;
        final long resyncCount;
        final long gatewayLimitSends;
        final long gatewayStopLimitSends;
        final long gatewayCancels;
        final long gatewayReplaces;
        final long gatewayCancelAll;
        final long gatewayFlatten;
        final long sweep;
        final long sweepIntoAbs;
        final long armed;
        final long validated;
        final long fired;
        final long orderSent;
        final long paperTrades;
        final long paperEntryFills;
        final long paperExitFills;
        final double paperPnlTicks;
        final double paperPnlUsd;
        final long rejectPDir;
        final long rejectPFill;
        final long rejectGuardrail;
        final long blockIntegrity;
        final long blockSweepNotIntoAbs;
        final long blockNoAbsorption;
        final long blockWarmup;
        final long blockCooldown;
        final double lastPDir;
        final double lastPFill;
        final double pDirMean;
        final double pFillMean;
        final int warmupSamples;
        final int warmupTarget;
        final String lastReason;
        final String lastAbsorptionFailReason;
        final String lastIntegrityTransition;

        private RunResult(String label,
                          String preset,
                          EngineConfig.ReplayValidationMode replayValidationMode,
                          double zAbsMin,
                          double zSweepMin,
                          int minLevels,
                          int impactProximityTicks,
                          double distConfMin,
                          double gammaDir,
                          double gammaFill,
                          int modelWarmupSamples,
                          int orphanBudgetTokens,
                          int liqMismatchBudgetTokens,
                          long totalEvents,
                          double elapsedSec,
                          double eventsPerSec,
                          String finalIntegrityState,
                          long suspectCount,
                          long dirtyCount,
                          long resyncCount,
                          long gatewayLimitSends,
                          long gatewayStopLimitSends,
                          long gatewayCancels,
                          long gatewayReplaces,
                          long gatewayCancelAll,
                          long gatewayFlatten,
                          long sweep,
                          long sweepIntoAbs,
                          long armed,
                          long validated,
                          long fired,
                          long orderSent,
                          long paperTrades,
                          long paperEntryFills,
                          long paperExitFills,
                          double paperPnlTicks,
                          double paperPnlUsd,
                          long rejectPDir,
                          long rejectPFill,
                          long rejectGuardrail,
                          long blockIntegrity,
                          long blockSweepNotIntoAbs,
                          long blockNoAbsorption,
                          long blockWarmup,
                          long blockCooldown,
                          double lastPDir,
                          double lastPFill,
                          double pDirMean,
                          double pFillMean,
                          int warmupSamples,
                          int warmupTarget,
                          String lastReason,
                          String lastAbsorptionFailReason,
                          String lastIntegrityTransition) {
            this.label = label;
            this.preset = preset;
            this.replayValidationMode = replayValidationMode;
            this.zAbsMin = zAbsMin;
            this.zSweepMin = zSweepMin;
            this.minLevels = minLevels;
            this.impactProximityTicks = impactProximityTicks;
            this.distConfMin = distConfMin;
            this.gammaDir = gammaDir;
            this.gammaFill = gammaFill;
            this.modelWarmupSamples = modelWarmupSamples;
            this.orphanBudgetTokens = orphanBudgetTokens;
            this.liqMismatchBudgetTokens = liqMismatchBudgetTokens;
            this.totalEvents = totalEvents;
            this.elapsedSec = elapsedSec;
            this.eventsPerSec = eventsPerSec;
            this.finalIntegrityState = finalIntegrityState;
            this.suspectCount = suspectCount;
            this.dirtyCount = dirtyCount;
            this.resyncCount = resyncCount;
            this.gatewayLimitSends = gatewayLimitSends;
            this.gatewayStopLimitSends = gatewayStopLimitSends;
            this.gatewayCancels = gatewayCancels;
            this.gatewayReplaces = gatewayReplaces;
            this.gatewayCancelAll = gatewayCancelAll;
            this.gatewayFlatten = gatewayFlatten;
            this.sweep = sweep;
            this.sweepIntoAbs = sweepIntoAbs;
            this.armed = armed;
            this.validated = validated;
            this.fired = fired;
            this.orderSent = orderSent;
            this.paperTrades = paperTrades;
            this.paperEntryFills = paperEntryFills;
            this.paperExitFills = paperExitFills;
            this.paperPnlTicks = paperPnlTicks;
            this.paperPnlUsd = paperPnlUsd;
            this.rejectPDir = rejectPDir;
            this.rejectPFill = rejectPFill;
            this.rejectGuardrail = rejectGuardrail;
            this.blockIntegrity = blockIntegrity;
            this.blockSweepNotIntoAbs = blockSweepNotIntoAbs;
            this.blockNoAbsorption = blockNoAbsorption;
            this.blockWarmup = blockWarmup;
            this.blockCooldown = blockCooldown;
            this.lastPDir = lastPDir;
            this.lastPFill = lastPFill;
            this.pDirMean = pDirMean;
            this.pFillMean = pFillMean;
            this.warmupSamples = warmupSamples;
            this.warmupTarget = warmupTarget;
            this.lastReason = lastReason;
            this.lastAbsorptionFailReason = lastAbsorptionFailReason;
            this.lastIntegrityTransition = lastIntegrityTransition;
        }

        static RunResult capture(Args args,
                                 EngineConfig config,
                                 ReplayMain.ReplayStats replayStats,
                                 NoopOrderGateway gateway,
                                 StrategyContext ctx,
                                 Engine engine,
                                 long elapsedNs) {
            StrategyContext.DecisionTelemetry dt = ctx.decisionTelemetry();
            Metrics metrics = engine.snapshotMetrics();
            double elapsedSec = elapsedNs / 1_000_000_000.0;
            double eventsPerSec = elapsedSec > 0 ? replayStats.totalEvents / elapsedSec : 0.0;
            return new RunResult(
                    args.label,
                    args.preset,
                    config.replayValidationMode,
                    config.zAbsMin,
                    config.zSweepMin,
                    config.minLevelsCleared,
                    config.impactProximityTicks,
                    config.distConfMin,
                    config.gammaDir,
                    config.gammaFill,
                    config.modelWarmupSamples,
                    config.orphanBudgetTokens,
                    config.liqMismatchBudgetTokens,
                    replayStats.totalEvents,
                    elapsedSec,
                    eventsPerSec,
                    ctx.getIntegrityFsm().state().name(),
                    metrics.suspectCount,
                    metrics.dirtyCount,
                    metrics.resyncCount,
                    gateway.sendLimitCount(),
                    gateway.sendStopLimitCount(),
                    gateway.cancelCount(),
                    gateway.replaceCount(),
                    gateway.cancelAllCount(),
                    gateway.flattenCount(),
                    dt.sweepClusterEmitted(),
                    dt.sweepIntoAbsorption(),
                    dt.fsmArmed(),
                    dt.fsmValidated(),
                    dt.fsmFired(),
                    dt.orderSent(),
                    dt.paperTrades(),
                    dt.paperEntryFills(),
                    dt.paperExitFills(),
                    dt.paperPnlTicksTotal(),
                    dt.paperPnlUsdTotal(),
                    dt.rejectPDir(),
                    dt.rejectPFill(),
                    dt.rejectGuardrail(),
                    dt.blockedIntegrityNotOk(),
                    dt.blockedSweepNotIntoAbs(),
                    dt.blockedNoAbsorption(),
                    dt.blockedStartupWarmup(),
                    dt.blockedInCooldown(),
                    dt.lastPDir(),
                    dt.lastPFill(),
                    dt.pDirMean(),
                    dt.pFillMean(),
                    dt.lastWarmupSamples(),
                    dt.lastWarmupTotal(),
                    dt.lastReason().name(),
                    dt.lastAbsorptionFailReason(),
                    dt.lastIntegrityTransition());
        }

        void print(PrintStream out) {
            out.println(String.format(Locale.ROOT,
                    "scenario label=%s preset=%s replayMode=%s zAbsMin=%.2f zSweepMin=%.2f minLevels=%d impactProximityTicks=%d distConfMin=%.2f gammaDir=%.2f gammaFill=%.2f modelWarmupSamples=%d orphanBudget=%d liqMismatchBudget=%d",
                    label, preset, replayValidationMode, zAbsMin, zSweepMin, minLevels, impactProximityTicks,
                    distConfMin, gammaDir, gammaFill, modelWarmupSamples, orphanBudgetTokens,
                    liqMismatchBudgetTokens));
            out.println(String.format(Locale.ROOT,
                    "result totalEvents=%d elapsedSec=%.2f eventsPerSec=%.0f integrity=%s suspect=%d dirty=%d resync=%d gatewayLimit=%d gatewayStopLimit=%d gatewayCancel=%d gatewayReplace=%d gatewayCancelAll=%d gatewayFlatten=%d sweep=%d sweepIntoAbs=%d armed=%d validated=%d fired=%d sent=%d paperTrades=%d paperEntryFills=%d paperExitFills=%d paperPnlTicks=%s paperPnlUsd=%s rejectPDir=%d rejectPFill=%d rejectGuardrail=%d blockIntegrity=%d blockSweepNotIntoAbs=%d blockNoAbs=%d blockWarmup=%d blockCooldown=%d lastPDir=%s lastPFill=%s pDirMean=%s pFillMean=%s warmup=%d/%d lastReason=%s lastAbsFail=%s lastIntegrityTransition=%s",
                    totalEvents,
                    elapsedSec,
                    eventsPerSec,
                    finalIntegrityState,
                    suspectCount,
                    dirtyCount,
                    resyncCount,
                    gatewayLimitSends,
                    gatewayStopLimitSends,
                    gatewayCancels,
                    gatewayReplaces,
                    gatewayCancelAll,
                    gatewayFlatten,
                    sweep,
                    sweepIntoAbs,
                    armed,
                    validated,
                    fired,
                    orderSent,
                    paperTrades,
                    paperEntryFills,
                    paperExitFills,
                    fmt(paperPnlTicks),
                    fmt(paperPnlUsd),
                    rejectPDir,
                    rejectPFill,
                    rejectGuardrail,
                    blockIntegrity,
                    blockSweepNotIntoAbs,
                    blockNoAbsorption,
                    blockWarmup,
                    blockCooldown,
                    fmt(lastPDir),
                    fmt(lastPFill),
                    fmt(pDirMean),
                    fmt(pFillMean),
                    warmupSamples,
                    warmupTarget,
                    lastReason,
                    lastAbsorptionFailReason == null ? "null" : lastAbsorptionFailReason,
                    lastIntegrityTransition == null ? "null" : sanitize(lastIntegrityTransition)));
        }

        private static String fmt(double value) {
            if (Double.isNaN(value)) {
                return "NaN";
            }
            if (Double.isInfinite(value)) {
                return value > 0 ? "Infinity" : "-Infinity";
            }
            return String.format(Locale.ROOT, "%.4f", value);
        }

        private static String sanitize(String value) {
            return value.replace(' ', '_');
        }
    }
}
