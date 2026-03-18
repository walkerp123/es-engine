package com.asd.v12_2.core.exec;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.signals.SweepClusterer;
import com.asd.v12_2.core.strategy.StrategyContext;
import com.asd.v12_2.core.exec.ExecutionEngine.ExecutionListener;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for paper execution: touch fill, OCO, entry timeout, and replay fire producing paper trade.
 */
final class PaperExecutionAdapterTest {

    private final AtomicLong clockNs = new AtomicLong(1_000_000_000L);
    private final AtomicInteger entryFills = new AtomicInteger(0);
    private final AtomicInteger bracketExits = new AtomicInteger(0);
    private final AtomicReference<String> lastExitTargetHit = new AtomicReference<>(null);
    private long lastEntryFillPrice = -1;
    private int lastEntryFillQty = 0;
    private PaperTelemetrySink telemetrySink;
    private long telemetryEntryNs;
    private long telemetryExitNs;
    private int telemetryEntryPrice;
    private int telemetryExitPrice;
    private String telemetryExitReason;
    private double telemetryPnlTicks;
    private double telemetryPnlUsd;

    @BeforeEach
    void setUp() {
        GlobalTradingLock.resetForTesting();
        clockNs.set(1_000_000_000L);
        entryFills.set(0);
        bracketExits.set(0);
        lastExitTargetHit.set(null);
        lastEntryFillPrice = -1;
        lastEntryFillQty = 0;
        telemetryEntryNs = 0L;
        telemetryExitNs = 0L;
        telemetryEntryPrice = 0;
        telemetryExitPrice = 0;
        telemetryExitReason = null;
        telemetryPnlTicks = 0.0;
        telemetryPnlUsd = 0.0;
        telemetrySink = (entryNs, exitNs, entryPriceTicks, exitPriceTicks, exitReason, pnlTicks, pnlUsd) -> {
            telemetryEntryNs = entryNs;
            telemetryExitNs = exitNs;
            telemetryEntryPrice = entryPriceTicks;
            telemetryExitPrice = exitPriceTicks;
            telemetryExitReason = exitReason;
            telemetryPnlTicks = pnlTicks;
            telemetryPnlUsd = pnlUsd;
        };
    }

    @Test
    void paperEntryFillsOnTouch() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-touch", 0.25);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
                lastEntryFillPrice = fillPriceTicks;
                lastEntryFillQty = filledQty;
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {
                bracketExits.incrementAndGet();
                lastExitTargetHit.set(targetHit ? "TARGET" : "STOP");
            }
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 10_000_000_000L, clockNs.get());
        assertEquals(0, entryFills.get());
        paper.onTrade(99, true, 10, clockNs.addAndGet(1_000_000L));
        assertEquals(1, entryFills.get());
        assertEquals(100, lastEntryFillPrice);
        assertEquals(1, lastEntryFillQty);
        paper.placeBracket(false, 102, 98, 1);
        paper.onTrade(102, false, 5, clockNs.addAndGet(1_000_000L));
        assertEquals(1, bracketExits.get());
        assertEquals("TARGET", lastExitTargetHit.get());
        assertEquals(PaperExecutionAdapter.EXIT_TARGET_HIT, telemetryExitReason);
        assertEquals(2.0, telemetryPnlTicks);
    }

    @Test
    void paperOcoCancelsOtherLeg() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-oco", 0.25);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {
                bracketExits.incrementAndGet();
                lastExitTargetHit.set(targetHit ? "TARGET" : "STOP");
            }
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 10_000_000_000L, clockNs.get());
        paper.onTrade(100, true, 1, clockNs.addAndGet(1_000_000L));
        assertEquals(1, entryFills.get(), "entry should fill on touch");
        paper.placeBracket(false, 102, 98, 1);
        paper.onTrade(98, false, 1, clockNs.addAndGet(1_000_000L));
        assertTrue(bracketExits.get() >= 1 || PaperExecutionAdapter.EXIT_STOP_HIT.equals(telemetryExitReason),
            "OCO stop should trigger bracket exit or telemetry");
        assertEquals(0, paper.getActiveOcoPairs(), "OCO should be closed after stop hit");
        assertEquals(PaperExecutionAdapter.EXIT_STOP_HIT, telemetryExitReason);
        assertEquals(-2.0, telemetryPnlTicks);
    }

    @Test
    void paperEntryTimeout() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-timeout", 0.25);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });
        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 500_000_000L, t0);
        assertEquals(1, paper.getOrderAcks());
        paper.onMarketTick(t0 + 400_000_000L, 101, 102);
        assertEquals(0, entryFills.get());
        ExecutionEngine.EntryCancelResult r = paper.cancelEntryIfExpired(t0 + 600_000_000L);
        assertEquals(ExecutionEngine.EntryCancelResult.CANCELLED_NO_FILL, r);
        assertEquals(PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT, telemetryExitReason);
        assertEquals(0.0, telemetryPnlTicks);
    }

    @Test
    void paperEntryTimeoutDoesNotCountAsCompletedPaperTrade() {
        StrategyContext ctx = new StrategyContext("REPLAY", 0.25, new NoopGateway(), clockNs::get,
                EngineConfig.thinMarketDefaults(), null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        PaperExecutionAdapter paper = (PaperExecutionAdapter) ctx.getExecutionAdapter();

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 500_000_000L, t0);
        ExecutionEngine.EntryCancelResult r = paper.cancelEntryIfExpired(t0 + 600_000_000L);

        assertEquals(ExecutionEngine.EntryCancelResult.CANCELLED_NO_FILL, r);
        assertEquals(0, ctx.decisionTelemetry().paperTrades(),
                "Entry timeout with no fill must not count as a completed paper trade");
        assertEquals(0, ctx.decisionTelemetry().paperEntryFills(),
                "Entry timeout with no fill must not count as an entry fill");
        assertEquals(0, ctx.decisionTelemetry().paperExitFills(),
                "Entry timeout with no fill must not count as an exit fill");
        assertEquals(1, ctx.decisionTelemetry().paperEntryTimeouts(),
                "Entry timeout with no fill must be tracked separately");
        assertEquals(PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT, ctx.decisionTelemetry().lastPaperExitReason(),
                "Timeout reason must still be visible in telemetry");
    }

    @Test
    void replaySoftMarketableEntryFillsOnNearTouchDuringGraceWindow() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-soft", 0.25);
        paper.configureReplaySoftMarketableEntries(true, 50_000_000L, 100_000_000L, 1);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
                lastEntryFillPrice = fillPriceTicks;
                lastEntryFillQty = filledQty;
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 50_000_000L, t0);
        paper.onMarketTick(t0 + 60_000_000L, 99, 101);

        assertEquals(1, entryFills.get(), "Replay soft grace should fill a short marketable entry one tick beyond touch");
        assertEquals(100, lastEntryFillPrice);
        assertEquals(1, lastEntryFillQty);
        assertEquals(0, paper.getOrderCancels(), "Soft replay grace fill must avoid an entry timeout cancel");
    }

    @Test
    void strictFadeReplayContextDisablesSoftMarketableGrace() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-soft-strict", 0.25);
        paper.configureReplaySoftMarketableEntries(true, 50_000_000L, 100_000_000L, 1);
        paper.setReplayEntryContext("strict", "FADE");
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 50_000_000L, t0);
        paper.onMarketTick(t0 + 60_000_000L, 99, 101);

        assertEquals(0, entryFills.get(), "Strict replay context must not rescue short marketable entries after TTL");
        assertEquals(1, paper.getOrderCancels(), "Strict replay context should let the entry expire on the first post-TTL market event");
        assertEquals(PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT, telemetryExitReason);
    }

    @Test
    void strictVacuumReplayContextAllowsSoftMarketableGrace() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-soft-strict-vacuum", 0.25);
        paper.configureReplaySoftMarketableEntries(true, 50_000_000L, 100_000_000L, 1);
        paper.setReplayEntryContext("strict", "VACUUM");
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
                lastEntryFillPrice = fillPriceTicks;
                lastEntryFillQty = filledQty;
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 50_000_000L, t0);
        paper.onMarketTick(t0 + 60_000_000L, 99, 101);

        assertEquals(1, entryFills.get(), "Strict VACUUM replay context should still allow marketable rescue near touch");
        assertEquals(100, lastEntryFillPrice);
        assertEquals(1, lastEntryFillQty);
        assertEquals(0, paper.getOrderCancels());
    }

    @Test
    void shortVacuumReplayContextDisablesSoftMarketableGrace() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-soft-short-vacuum", 0.25);
        paper.configureReplaySoftMarketableEntries(true, 50_000_000L, 100_000_000L, 1);
        paper.setReplayEntryContext("strict", "VACUUM");
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(false, 100, 1, "client"), 50_000_000L, t0);
        paper.onMarketTick(t0 + 60_000_000L, 99, 101);

        assertEquals(0, entryFills.get(), "Replay short VACUUM context must not rescue near-touch entries after TTL");
        assertEquals(1, paper.getOrderCancels(), "Replay short VACUUM context should let the entry expire on the first post-TTL market event");
        assertEquals(PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT, telemetryExitReason);
    }

    @Test
    void artifactReplayContextDisablesSoftMarketableGrace() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-soft-artifact", 0.25);
        paper.configureReplaySoftMarketableEntries(true, 50_000_000L, 100_000_000L, 1);
        paper.setReplayEntryContext("artifact", "FADE");
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 50_000_000L, t0);
        paper.onMarketTick(t0 + 60_000_000L, 99, 101);

        assertEquals(0, entryFills.get(), "Artifact replay context must not rescue short marketable entries after TTL");
        assertEquals(1, paper.getOrderCancels(), "Artifact replay context should let the entry expire on the first post-TTL market event");
        assertEquals(PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT, telemetryExitReason);
    }

    @Test
    void replaySoftGraceDoesNotApplyToPassivePaperEntries() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-passive", 0.25);
        paper.configureReplaySoftMarketableEntries(true, 50_000_000L, 100_000_000L, 1);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 250_000_000L, t0);
        paper.onMarketTick(t0 + 240_000_000L, 99, 101);

        assertEquals(0, entryFills.get(), "Replay soft grace must not convert passive entries into near-touch fills");
        assertEquals(ExecutionEngine.EntryCancelResult.CANCELLED_NO_FILL,
                paper.cancelEntryIfExpired(t0 + 260_000_000L));
    }

    @Test
    void replayPassiveTouchGraceFillsRestingTouchOrderOnNarrowSpread() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-passive-touch", 0.25);
        paper.configureReplaySoftPassiveEntries(true, 250_000_000L, 100_000_000L, 0);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
                lastEntryFillPrice = fillPriceTicks;
                lastEntryFillQty = filledQty;
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(false, 101, 1, "client"), 250_000_000L, t0);
        paper.onMarketTick(t0 + 260_000_000L, 100, 101);

        assertEquals(1, entryFills.get(), "Replay passive touch grace should fill an order resting at the ask on a 1-tick spread");
        assertEquals(101, lastEntryFillPrice);
        assertEquals(1, lastEntryFillQty);
        assertEquals(0, paper.getOrderCancels(), "Replay passive touch fill must avoid an entry timeout cancel");
    }

    @Test
    void replayTouchSnapshotFillsMarketableEntryImmediatelyAtSend() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-touch-snapshot", 0.25);
        paper.setReplayEntryContext("strict", "VACUUM");
        paper.setReplayEntryTouchSnapshot(100, 101);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
                lastEntryFillPrice = fillPriceTicks;
                lastEntryFillQty = filledQty;
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(false, 100, 1, "client"), 50_000_000L, t0);

        assertEquals(1, entryFills.get(), "Marketable replay entry should fill immediately against the send-time touch snapshot");
        assertEquals(100, lastEntryFillPrice);
        assertEquals(1, lastEntryFillQty);
        assertEquals(0, paper.getOrderCancels());
    }

    @Test
    void strictReplayContextDisablesPassiveTouchGrace() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-passive-touch-strict", 0.25);
        paper.configureReplaySoftPassiveEntries(true, 250_000_000L, 100_000_000L, 0);
        paper.setReplayEntryContext("strict", "FADE");
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(false, 101, 1, "client"), 250_000_000L, t0);
        paper.onMarketTick(t0 + 260_000_000L, 100, 101);

        assertEquals(0, entryFills.get(), "Strict replay context must not rescue passive touch entries after TTL");
        assertEquals(PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT, telemetryExitReason);
    }

    @Test
    void artifactReplayContextDisablesPassiveTouchGrace() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-replay-passive-touch-artifact", 0.25);
        paper.configureReplaySoftPassiveEntries(true, 250_000_000L, 100_000_000L, 0);
        paper.setReplayEntryContext("artifact", "FADE");
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(false, 101, 1, "client"), 250_000_000L, t0);
        paper.onMarketTick(t0 + 260_000_000L, 100, 101);

        assertEquals(0, entryFills.get(), "Artifact replay context must not rescue passive touch entries after TTL");
        assertEquals(PaperExecutionAdapter.EXIT_ENTRY_TIMEOUT, telemetryExitReason);
    }

    @Test
    void touchOnExpiryFillsBeforeTimeoutWhenMarketEventArrivesAtPrice() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-expiry-touch", 0.25);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
                lastEntryFillPrice = fillPriceTicks;
                lastEntryFillQty = filledQty;
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {}
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        long t0 = clockNs.get();
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 50_000_000L, t0);
        paper.onMarketTick(t0 + 60_000_000L, 99, 100);

        assertEquals(1, entryFills.get(), "A touch event at expiry should fill before paper timeout processing");
        assertEquals(100, lastEntryFillPrice);
        assertEquals(0, paper.getOrderCancels(), "Touch-at-expiry fill must not be converted into a timeout cancel");
    }

    @Test
    void replayFireAutoBracketProducesPaperTrade() {
        EngineConfig replayConfig = EngineConfig.thinMarketDefaults();
        assertNotNull(replayConfig);
        StrategyContext ctx = new StrategyContext("REPLAY", 0.25, new NoopGateway(), clockNs::get, replayConfig, null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);
        assertEquals(ExecutionAdapter.ExecMode.PAPER, ctx.getExecutionAdapter().getExecMode(),
            "With forceReplayMode=true, execution adapter must be PAPER so replay fire produces paper trades");
        PaperExecutionAdapter paper = (PaperExecutionAdapter) ctx.getExecutionAdapter();
        // Simulate FSM fire: send entry then feed a trade that fills (touch fill). Adapter's listener is ctx.
        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 10_000_000_000L, clockNs.get());
        paper.onTrade(99, true, 10, clockNs.addAndGet(1_000_000L));
        assertEquals(1, paper.getActiveOcoPairs(),
            "Paper replay entry fill must auto-place a virtual OCO when auto-brackets are configured");
        // Thin-market replay defaults use targetTicks=3 / stopTicks=2, so a print at 103 hits target.
        paper.onTrade(103, false, 5, clockNs.addAndGet(1_000_000L));
        assertEquals(1, ctx.decisionTelemetry().paperTrades(),
            "One paper trade (entry fill + OCO exit) must be recorded in telemetry");
        assertEquals(1, ctx.decisionTelemetry().paperEntryFills(),
            "Paper entry fills counter must increment on the virtual entry fill");
        assertEquals(1, ctx.decisionTelemetry().paperExitFills(),
            "Paper exit fills counter must increment on the virtual exit fill");
        assertEquals(PaperExecutionAdapter.EXIT_TARGET_HIT, ctx.decisionTelemetry().lastPaperExitReason(),
            "Exit reason must be TARGET_HIT");
        assertEquals(3.0, ctx.decisionTelemetry().lastPaperPnlTicks(), 0.0, "PnL ticks for target at 103, entry 100");
        assertEquals(3.0, ctx.decisionTelemetry().paperPnlTicksTotal(), 0.0,
            "Session paper PnL ticks aggregate must include the completed paper trade");
        assertEquals(0.75, ctx.decisionTelemetry().paperPnlUsdTotal(), 0.0,
            "Session paper PnL USD aggregate must include the completed paper trade");
    }

    @Test
    void paperExitResetsRiskInventoryAndCountsLossOnlyAfterTradeCompletes() {
        RiskManager risk = new RiskManager(1, 3, 10, 5, 300_000_000_000L, 60_000_000_000L);
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-risk", 0.25);
        paper.setRiskManager(risk);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {
                bracketExits.incrementAndGet();
            }
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 10_000_000_000L, clockNs.get());
        paper.onTrade(100, true, 1, clockNs.addAndGet(1_000_000L));

        assertEquals(1, risk.currentInventory(), "Entry fill must reserve risk inventory while the trade is open");
        assertEquals(0, risk.windowTrades(), "Open entries must not count as completed trades in risk windows");
        assertEquals(RiskManager.RiskResult.BLOCK, risk.checkNewOrder(true, 1, clockNs.get()),
                "While the paper position is open, same-side entries must still be blocked by inventory");

        paper.placeBracket(false, 102, 98, 1);
        paper.onTrade(98, false, 1, clockNs.addAndGet(1_000_000L));

        assertEquals(1, bracketExits.get());
        assertEquals(0, risk.currentInventory(), "Risk inventory must flatten after the paper exit completes");
        assertEquals(1, risk.windowTrades(), "Completed paper exits must count as one completed trade");
        assertEquals(1, risk.consecutiveLosses(), "A losing paper exit must advance consecutive-loss accounting");
        assertEquals(RiskManager.RiskResult.ALLOW, risk.checkNewOrder(true, 1, clockNs.addAndGet(1_000_000L)),
                "One losing paper trade must not trip the max-consecutive-loss guard");
    }

    @Test
    void paperOcoDoesNotFillFromBboAlone() {
        PaperExecutionAdapter paper = new PaperExecutionAdapter(clockNs::get, telemetrySink);
        paper.setInstrument("paper-bbo-only", 0.25);
        paper.setListener(new ExecutionListener() {
            @Override
            public void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks) {
                entryFills.incrementAndGet();
            }
            @Override
            public void onBracketExited(int filledQty, boolean targetHit) {
                bracketExits.incrementAndGet();
            }
            @Override
            public void onBracketPlacementFailed(String reason) {}
        });

        paper.executeEntry(OrderIntent.newLimit(true, 100, 1, "client"), 10_000_000_000L, clockNs.get());
        paper.onTrade(100, true, 1, clockNs.addAndGet(1_000_000L));
        paper.placeBracket(false, 102, 98, 1);
        paper.onMarketTick(clockNs.addAndGet(1_000_000L), 102, 103);

        assertEquals(0, bracketExits.get(), "BBO touch alone must not fill a paper exit");
        assertEquals(1, paper.getActiveOcoPairs(), "OCO must remain active until a qualifying trade print arrives");
        assertFalse(PaperExecutionAdapter.EXIT_TARGET_HIT.equals(telemetryExitReason),
            "No paper exit telemetry should be emitted from BBO movement alone");
    }

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {}
        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size, String clientId) {}
        @Override
        public void cancel(String orderId) {}
        @Override
        public void replace(String orderId, int newPriceTicks) {}
    }
}
