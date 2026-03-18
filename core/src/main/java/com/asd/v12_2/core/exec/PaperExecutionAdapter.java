package com.asd.v12_2.core.exec;

import com.asd.v12_2.core.exec.ExecutionEngine.IExecutionUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.IOrderUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.ExecutionListener;
import com.asd.v12_2.core.exec.GlobalTradingLock;

import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Paper execution: simulates fills deterministically from market events (touch fill model).
 * No real orders; uses event timestamps only (no System.nanoTime()).
 */
public final class PaperExecutionAdapter implements ExecutionAdapter {

    /** Exit reason for telemetry. */
    public static final String EXIT_TARGET_HIT = "TARGET_HIT";
    public static final String EXIT_STOP_HIT = "STOP_HIT";
    public static final String EXIT_ENTRY_TIMEOUT = "ENTRY_TIMEOUT";

    private final LongSupplier clockNs;
    private final PaperTelemetrySink telemetrySink;

    /** When non-null, paper diagnostics (FIRE, ENTRY_FILL, OCO_EXIT) are logged here. Set by addon for replay visibility. */
    private volatile Consumer<String> paperDiagnosticsLogSink;

    private String alias = "";
    private double tickSize = 1.0;
    private ExecutionListener listener;
    private RiskManager riskManager;
    private int targetTicksOffset;
    private int stopTicksOffset;
    private int stopLimitTicksOffset;
    private boolean autoBracketUseOffsets = true;
    private boolean autoBracketEnabled = true;

    private long orderAcks;
    private long orderCancels;
    private long orderFills;
    private long lastOrderActionTimestampNs;
    private boolean workingOrder;
    private String instanceId = "paper";
    private boolean replaySoftMarketableEntriesEnabled;
    private long replaySoftMarketableTtlNs;
    private long replaySoftEntryGraceNs;
    private int replaySoftEntryTouchSlackTicks;
    private boolean replaySoftPassiveEntriesEnabled;
    private long replaySoftPassiveTtlNs;
    private long replaySoftPassiveEntryGraceNs;
    private int replaySoftPassiveEntryTouchSlackTicks;

    private static final byte REPLAY_SOFT_NONE = 0;
    private static final byte REPLAY_SOFT_MARKETABLE = 1;
    private static final byte REPLAY_SOFT_PASSIVE_TOUCH = 2;
    private static final String ADMISSION_STRICT = "strict";
    private static final String ADMISSION_ARTIFACT = "artifact";
    private static final String PLAYBOOK_VACUUM = "VACUUM";

    // Virtual entry (limit order)
    private boolean entryActive;
    private boolean entryIsBuy;
    private int entryPriceTicks;
    private int entrySize;
    private long entrySentNs;
    private long entryExpireNs;
    private boolean entryFillNotified;
    private int entryFilledQty;
    private long lastExchangeTimeNs;
    private byte entryReplaySoftMode;
    private long entryReplaySoftExpireNs;
    private int entryReplaySoftTouchSlackTicks;
    private String pendingReplayAdmissionPath = "none";
    private String pendingReplayPlaybook = "NONE";
    private int pendingReplayBestBid = Integer.MIN_VALUE;
    private int pendingReplayBestAsk = Integer.MAX_VALUE;

    // Virtual OCO (after entry fill)
    private boolean ocoActive;
    private boolean ocoExitIsBuy;
    private int ocoTargetTicks;
    private int ocoStopTicks;
    private int ocoSize;
    private int ocoEntryPriceTicks;
    private long ocoEntryNs;

    public PaperExecutionAdapter(LongSupplier clockNs, PaperTelemetrySink telemetrySink) {
        this.clockNs = clockNs != null ? clockNs : () -> 0L;
        this.telemetrySink = telemetrySink;
        GlobalTradingLock.setClock(this.clockNs);
    }

    /** Enable paper diagnostics: log FIRE, [PAPER] ENTRY_FILL, [PAPER] OCO_EXIT, [PAPER] ENTRY_TIMEOUT to this sink when set. */
    public void setPaperDiagnosticsLogSink(Consumer<String> sink) {
        this.paperDiagnosticsLogSink = sink;
    }

    /** Replay-only soft fill model for short marketable entries; live execution semantics stay unchanged. */
    public void configureReplaySoftMarketableEntries(boolean enabled, long marketableTtlNs,
                                                     long extraGraceNs, int touchSlackTicks) {
        this.replaySoftMarketableEntriesEnabled = enabled;
        this.replaySoftMarketableTtlNs = Math.max(0L, marketableTtlNs);
        this.replaySoftEntryGraceNs = Math.max(0L, extraGraceNs);
        this.replaySoftEntryTouchSlackTicks = Math.max(0, touchSlackTicks);
    }

    /** Replay-only soft fill model for passive entries resting at touch on narrow spreads. */
    public void configureReplaySoftPassiveEntries(boolean enabled, long passiveTtlNs,
                                                  long extraGraceNs, int touchSlackTicks) {
        this.replaySoftPassiveEntriesEnabled = enabled;
        this.replaySoftPassiveTtlNs = Math.max(0L, passiveTtlNs);
        this.replaySoftPassiveEntryGraceNs = Math.max(0L, extraGraceNs);
        this.replaySoftPassiveEntryTouchSlackTicks = Math.max(0, touchSlackTicks);
    }

    @Override
    public void setReplayEntryContext(String admissionPath, String playbook) {
        this.pendingReplayAdmissionPath = admissionPath != null ? admissionPath : "none";
        this.pendingReplayPlaybook = playbook != null ? playbook : "NONE";
    }

    @Override
    public void setReplayEntryTouchSnapshot(int bestBid, int bestAsk) {
        this.pendingReplayBestBid = bestBid;
        this.pendingReplayBestAsk = bestAsk;
    }

    private void logPaper(String msg) {
        Consumer<String> sink = paperDiagnosticsLogSink;
        if (sink != null) {
            sink.accept(msg);
        }
    }

    @Override
    public ExecMode getExecMode() {
        return ExecMode.PAPER;
    }

    @Override
    public void setListener(ExecutionListener listener) {
        this.listener = listener;
    }

    @Override
    public void setInstrument(String alias, double tickSize) {
        this.alias = alias != null ? alias : "";
        this.tickSize = tickSize > 0.0 ? tickSize : 1.0;
    }

    @Override
    public void setRiskManager(RiskManager riskManager) {
        this.riskManager = riskManager;
    }

    @Override
    public void configureAutoBracketWithOffsets(int targetTicksOffset, int stopTicksOffset, int stopLimitTicksOffset) {
        this.targetTicksOffset = targetTicksOffset;
        this.stopTicksOffset = stopTicksOffset;
        this.stopLimitTicksOffset = stopLimitTicksOffset;
        this.autoBracketUseOffsets = true;
        this.autoBracketEnabled = true;
    }

    @Override
    public void executeEntry(OrderIntent intent, long ttlNs, long nowNs) {
        if (intent == null || intent.type != OrderIntent.Type.NEW) {
            return;
        }
        if (entryActive) {
            return;
        }
        if (ocoActive) {
            return;
        }
        if (riskManager != null) {
            RiskManager.RiskResult r = riskManager.checkNewOrder(intent.isBuy, intent.size, nowNs);
            if (r != RiskManager.RiskResult.ALLOW) {
                return;
            }
        }
        long now = nowNs > 0L ? nowNs : clockNs.getAsLong();
        if (!GlobalTradingLock.acquire(alias, instanceId, "paperEntry", now)) {
            return;
        }
        entryActive = true;
        entryFillNotified = false;
        entryIsBuy = intent.isBuy;
        entryPriceTicks = intent.price;
        entrySize = Math.max(0, intent.size);
        entryFilledQty = 0;
        entrySentNs = now;
        entryExpireNs = ttlNs > 0L ? now + ttlNs : 0L;
        entryReplaySoftMode = REPLAY_SOFT_NONE;
        entryReplaySoftTouchSlackTicks = 0;
        long replaySoftGraceNs = 0L;
        boolean replaySoftMarketableRestricted = disablesReplaySoftMarketableRescue(
                pendingReplayAdmissionPath, pendingReplayPlaybook, entryIsBuy);
        boolean replaySoftPassiveRestricted = disablesReplaySoftPassiveRescue(
                pendingReplayAdmissionPath, pendingReplayPlaybook, entryIsBuy);
        if (!replaySoftMarketableRestricted
                && replaySoftMarketableEntriesEnabled
                && ttlNs > 0L
                && replaySoftMarketableTtlNs > 0L
                && ttlNs <= replaySoftMarketableTtlNs) {
            entryReplaySoftMode = REPLAY_SOFT_MARKETABLE;
            replaySoftGraceNs = replaySoftEntryGraceNs;
            entryReplaySoftTouchSlackTicks = replaySoftEntryTouchSlackTicks;
        } else if (!replaySoftPassiveRestricted
                && replaySoftPassiveEntriesEnabled
                && ttlNs > 0L
                && replaySoftPassiveTtlNs > 0L
                && ttlNs <= replaySoftPassiveTtlNs) {
            entryReplaySoftMode = REPLAY_SOFT_PASSIVE_TOUCH;
            replaySoftGraceNs = replaySoftPassiveEntryGraceNs;
            entryReplaySoftTouchSlackTicks = replaySoftPassiveEntryTouchSlackTicks;
        }
        entryReplaySoftExpireNs = entryReplaySoftMode != REPLAY_SOFT_NONE
                ? entryExpireNs + replaySoftGraceNs
                : 0L;
        lastExchangeTimeNs = now;
        lastOrderActionTimestampNs = now;
        if (listener != null) {
            listener.onEntrySubmitted(entryIsBuy, entryPriceTicks, entrySize, now);
        }
        orderAcks++;
        workingOrder = true;
        if (entryReplaySoftMode != REPLAY_SOFT_NONE && telemetrySink != null) {
            telemetrySink.onPaperReplaySoftEntryWindow(now, entryPriceTicks, entrySize,
                    replaySoftGraceNs, entryReplaySoftTouchSlackTicks);
        }
        logPaper("FIRE -> adapterMode=PAPER price=" + entryPriceTicks
                + " ttl=" + ttlNs
                + " isBuy=" + entryIsBuy
                + " size=" + entrySize
                + " admissionPath=" + pendingReplayAdmissionPath
                + " playbook=" + pendingReplayPlaybook
                + " touchBid=" + pendingReplayBestBid
                + " touchAsk=" + pendingReplayBestAsk
                + " replaySoftEligible=" + (entryReplaySoftMode != REPLAY_SOFT_NONE)
                + " replaySoftMode=" + replaySoftModeName(entryReplaySoftMode)
                + " replaySoftGraceNs=" + replaySoftGraceNs
                + " replaySoftTouchSlackTicks=" + entryReplaySoftTouchSlackTicks);
        if (GlobalTradingLock.DEBUG) {
            GlobalTradingLock.log("[PaperExecution] ENTRY_SENT isBuy=" + entryIsBuy + " price=" + entryPriceTicks
                + " size=" + entrySize + " sentNs=" + entrySentNs + " expireNs=" + entryExpireNs);
        }
        // Immediate tick: use the send-time touch snapshot when available so true marketable replay entries fill immediately.
        onMarketTick(now, pendingReplayBestBid, pendingReplayBestAsk);
        pendingReplayBestBid = Integer.MIN_VALUE;
        pendingReplayBestAsk = Integer.MAX_VALUE;
    }

    private void tryEntryFill(int bestBid, int bestAsk, int tradePriceTicks, boolean tradeIsBuy, long nowNs) {
        if (!entryActive || entryFillNotified) {
            return;
        }
        boolean filled = false;
        boolean replaySoftFill = false;
        if (entryIsBuy) {
            if (bestAsk != Integer.MAX_VALUE && bestAsk <= entryPriceTicks) {
                filled = true;
            }
            if (tradePriceTicks != Integer.MIN_VALUE && tradePriceTicks <= entryPriceTicks) {
                filled = true;
            }
        } else {
            if (bestBid != Integer.MIN_VALUE && bestBid >= entryPriceTicks) {
                filled = true;
            }
            if (tradePriceTicks != Integer.MIN_VALUE && tradePriceTicks >= entryPriceTicks) {
                filled = true;
            }
        }
        if (!filled && qualifiesReplaySoftNearTouchFill(bestBid, bestAsk, tradePriceTicks, nowNs)) {
            filled = true;
            replaySoftFill = true;
        }
        if (filled) {
            entryFilledQty = entrySize;
            entryFillNotified = true;
            entryActive = false;
            workingOrder = false;
            orderFills++;
            lastOrderActionTimestampNs = nowNs;
            if (telemetrySink != null) {
                telemetrySink.onPaperEntryFill(nowNs, entryPriceTicks, entrySize,
                        replaySoftFill, replaySoftModeName(entryReplaySoftMode));
                if (replaySoftFill) {
                    telemetrySink.onPaperReplaySoftEntryFill(nowNs, entryPriceTicks, entrySize);
                }
            }
            if (autoBracketEnabled && autoBracketUseOffsets
                    && targetTicksOffset > 0 && stopTicksOffset > 0 && !ocoActive) {
                int sign = entryIsBuy ? 1 : -1;
                int targetPriceTicks = entryPriceTicks + sign * targetTicksOffset;
                int stopPriceTicks = entryPriceTicks - sign * stopTicksOffset;
                if (targetPriceTicks > 0 && stopPriceTicks > 0) {
                    placeBracket(!entryIsBuy, targetPriceTicks, stopPriceTicks, entrySize);
                }
            }
            if (listener != null) {
                if (riskManager != null) {
                    riskManager.recordEntryFill(entryIsBuy, entrySize);
                }
                listener.onEntryFilled(entrySize, entryIsBuy, entryPriceTicks);
            }
            logPaper((replaySoftFill ? "[PAPER] ENTRY_FILL_SOFT " : "[PAPER] ENTRY_FILL ")
                    + "isBuy=" + entryIsBuy
                    + " price=" + entryPriceTicks
                    + " size=" + entrySize
                    + " atNs=" + nowNs);
            clearEntryReplaySoftState();
            if (GlobalTradingLock.DEBUG) {
                GlobalTradingLock.log("[PaperExecution] ENTRY_FILL isBuy=" + entryIsBuy + " price=" + entryPriceTicks
                    + " size=" + entrySize + " atNs=" + nowNs);
            }
        }
    }

    private void tryEntryTimeout(long nowNs) {
        long effectiveExpireNs = entryEffectiveExpireNs();
        if (!entryActive || effectiveExpireNs <= 0L || nowNs < effectiveExpireNs) {
            return;
        }
        boolean replaySoftTimeout = entryReplaySoftMode != REPLAY_SOFT_NONE
                && entryReplaySoftExpireNs > entryExpireNs;
        entryActive = false;
        workingOrder = false;
        orderCancels++;
        lastOrderActionTimestampNs = nowNs;
        GlobalTradingLock.release(alias, instanceId, lastExchangeTimeNs);
        if (listener != null) {
            listener.onEntryExpiredNoFill(nowNs);
        }
        if (telemetrySink != null) {
            telemetrySink.onPaperTrade(entrySentNs, nowNs, entryPriceTicks, entryPriceTicks,
                EXIT_ENTRY_TIMEOUT, 0.0, 0.0);
        }
        logPaper((replaySoftTimeout ? "[PAPER] ENTRY_TIMEOUT_SOFT " : "[PAPER] ENTRY_TIMEOUT ")
                + "price=" + entryPriceTicks + " atNs=" + nowNs);
        clearEntryReplaySoftState();
        if (GlobalTradingLock.DEBUG) {
            GlobalTradingLock.log("[PaperExecution] ENTRY_TIMEOUT price=" + entryPriceTicks + " atNs=" + nowNs);
        }
    }

    @Override
    public void placeBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int size) {
        if (ocoActive) {
            return;
        }
        ocoActive = true;
        ocoExitIsBuy = exitIsBuy;
        ocoTargetTicks = targetPriceTicks;
        ocoStopTicks = stopPriceTicks;
        ocoSize = Math.max(0, size);
        ocoEntryPriceTicks = entryPriceTicks;
        ocoEntryNs = lastOrderActionTimestampNs;
        if (GlobalTradingLock.DEBUG) {
            GlobalTradingLock.log("[PaperExecution] OCO_PLACED exitIsBuy=" + exitIsBuy
                + " target=" + targetPriceTicks + " stop=" + stopPriceTicks + " size=" + ocoSize);
        }
    }

    private void tryOcoFill(int tradePriceTicks, long nowNs) {
        if (!ocoActive || tradePriceTicks == Integer.MIN_VALUE) {
            return;
        }
        boolean targetHit = false;
        boolean stopHit = false;
        if (ocoExitIsBuy) {
            targetHit = tradePriceTicks <= ocoTargetTicks;
            stopHit = tradePriceTicks >= ocoStopTicks;
        } else {
            targetHit = tradePriceTicks >= ocoTargetTicks;
            stopHit = tradePriceTicks <= ocoStopTicks;
        }
        if (targetHit || stopHit) {
            int exitPrice = tradePriceTicks;
            double pnlTicks = ocoExitIsBuy
                ? (ocoEntryPriceTicks - exitPrice)
                : (exitPrice - ocoEntryPriceTicks);
            double pnlUsd = pnlTicks * tickSize;
            String reason = targetHit ? EXIT_TARGET_HIT : EXIT_STOP_HIT;
            if (telemetrySink != null) {
                telemetrySink.onPaperTrade(ocoEntryNs, nowNs, ocoEntryPriceTicks, exitPrice, reason, pnlTicks, pnlUsd);
            }
            orderFills++;
            lastOrderActionTimestampNs = nowNs;
            ocoActive = false;
            workingOrder = false;
            GlobalTradingLock.release(alias, instanceId, lastExchangeTimeNs);
            if (riskManager != null) {
                riskManager.onPositionUpdate(0);
                riskManager.onExecutionComplete(pnlUsd, nowNs);
            }
            if (listener != null) {
                listener.onBracketExited(ocoSize, targetHit);
            }
            logPaper("[PAPER] OCO_EXIT " + reason + " exitPrice=" + exitPrice + " pnlTicks=" + pnlTicks + " atNs=" + nowNs);
            if (GlobalTradingLock.DEBUG) {
                GlobalTradingLock.log("[PaperExecution] OCO_EXIT " + reason + " exitPrice=" + exitPrice
                    + " pnlTicks=" + pnlTicks + " pnlUsd=" + pnlUsd + " atNs=" + nowNs);
            }
        }
    }

    @Override
    public void onMarketTick(long nowNs, int bestBid, int bestAsk) {
        tryEntryFill(bestBid, bestAsk, Integer.MIN_VALUE, false, nowNs);
        tryEntryTimeout(nowNs);
    }

    @Override
    public void onTrade(int priceTicks, boolean isBuy, int size, long nowNs) {
        tryEntryFill(Integer.MIN_VALUE, Integer.MAX_VALUE, priceTicks, isBuy, nowNs);
        tryEntryTimeout(nowNs);
        if (ocoActive) {
            tryOcoFill(priceTicks, nowNs);
        }
    }

    @Override
    public void cancelBracketOrders() {
        if (ocoActive) {
            ocoActive = false;
            workingOrder = false;
            GlobalTradingLock.release(alias, instanceId, lastExchangeTimeNs);
        }
    }

    @Override
    public void cancelAll() {
        if (entryActive) {
            entryActive = false;
            workingOrder = false;
            clearEntryReplaySoftState();
            GlobalTradingLock.release(alias, instanceId, lastExchangeTimeNs);
        }
        cancelBracketOrders();
    }

    @Override
    public void flatten() {
        cancelBracketOrders();
        cancelAll();
    }

    @Override
    public ExecutionEngine.EntryCancelResult cancelEntryIfExpired(long nowNs) {
        if (!entryActive) {
            return ExecutionEngine.EntryCancelResult.NOT_EXPIRED;
        }
        long effectiveExpireNs = entryEffectiveExpireNs();
        if (effectiveExpireNs <= 0L || nowNs < effectiveExpireNs) {
            return ExecutionEngine.EntryCancelResult.NOT_EXPIRED;
        }
        boolean partial = entryFilledQty > 0;
        boolean replaySoftTimeout = entryReplaySoftMode != REPLAY_SOFT_NONE
                && entryReplaySoftExpireNs > entryExpireNs;
        entryActive = false;
        workingOrder = false;
        orderCancels++;
        lastOrderActionTimestampNs = nowNs;
        if (telemetrySink != null && !partial) {
            telemetrySink.onPaperTrade(entrySentNs, nowNs, entryPriceTicks, entryPriceTicks,
                EXIT_ENTRY_TIMEOUT, 0.0, 0.0);
        }
        if (!partial) {
            logPaper((replaySoftTimeout ? "[PAPER] ENTRY_TIMEOUT_SOFT " : "[PAPER] ENTRY_TIMEOUT ")
                    + "price=" + entryPriceTicks + " atNs=" + nowNs);
        }
        clearEntryReplaySoftState();
        GlobalTradingLock.release(alias, instanceId, lastExchangeTimeNs);
        return partial ? ExecutionEngine.EntryCancelResult.CANCELLED_PARTIAL : ExecutionEngine.EntryCancelResult.CANCELLED_NO_FILL;
    }

    @Override
    public boolean checkReconciliation(long nowNs) {
        return false;
    }

    @Override
    public void updateExchangeTime(long exchangeTimeNs) {
        if (exchangeTimeNs > 0) {
            this.lastExchangeTimeNs = exchangeTimeNs;
        }
    }

    @Override
    public void updatePosition(int position, int lastPriceTicks) {
        // No-op for paper; position is virtual
    }

    @Override
    public boolean hasActiveEntry() {
        return entryActive;
    }

    @Override
    public boolean hasWorkingOrder() {
        return workingOrder;
    }

    @Override
    public void clearWorkingFlag() {
        workingOrder = false;
    }

    @Override
    public boolean isAutoBracketEnabled() {
        return autoBracketEnabled;
    }

    @Override
    public void disableAutoBracket() {
        autoBracketEnabled = false;
    }

    @Override
    public void onOrderUpdate(IOrderUpdate update) {
        // No-op: paper has no real orders
    }

    @Override
    public void onExecution(IExecutionUpdate update) {
        // No-op
    }

    @Override
    public long getOrderAcks() { return orderAcks; }
    @Override
    public long getOrderCancels() { return orderCancels; }
    @Override
    public long getOrderFills() { return orderFills; }
    @Override
    public int getActiveOcoPairs() { return ocoActive ? 1 : 0; }
    @Override
    public long getLastOrderActionTimestampNs() { return lastOrderActionTimestampNs; }

    private long entryEffectiveExpireNs() {
        if (entryReplaySoftMode != REPLAY_SOFT_NONE && entryReplaySoftExpireNs > 0L) {
            return entryReplaySoftExpireNs;
        }
        return entryExpireNs;
    }

    private boolean qualifiesReplaySoftNearTouchFill(int bestBid, int bestAsk, int tradePriceTicks, long nowNs) {
        if (entryReplaySoftMode == REPLAY_SOFT_NONE
                || entryExpireNs <= 0L
                || nowNs < entryExpireNs
                || entryReplaySoftExpireNs <= entryExpireNs
                || nowNs > entryReplaySoftExpireNs) {
            return false;
        }
        if (entryReplaySoftMode == REPLAY_SOFT_MARKETABLE) {
            if (entryReplaySoftTouchSlackTicks <= 0) {
                return false;
            }
            if (entryIsBuy) {
                return (bestAsk != Integer.MAX_VALUE
                        && bestAsk <= entryPriceTicks + entryReplaySoftTouchSlackTicks)
                        || (tradePriceTicks != Integer.MIN_VALUE
                        && tradePriceTicks <= entryPriceTicks + entryReplaySoftTouchSlackTicks);
            }
            return (bestBid != Integer.MIN_VALUE
                    && bestBid >= entryPriceTicks - entryReplaySoftTouchSlackTicks)
                    || (tradePriceTicks != Integer.MIN_VALUE
                    && tradePriceTicks >= entryPriceTicks - entryReplaySoftTouchSlackTicks);
        }
        int allowedOppositeTouchTicks = Math.max(0, entryReplaySoftTouchSlackTicks);
        if (entryIsBuy) {
            return bestBid == entryPriceTicks
                    && bestAsk != Integer.MAX_VALUE
                    && bestAsk <= entryPriceTicks + 1 + allowedOppositeTouchTicks;
        }
        return bestAsk == entryPriceTicks
                && bestBid != Integer.MIN_VALUE
                && bestBid >= entryPriceTicks - 1 - allowedOppositeTouchTicks;
    }

    private void clearEntryReplaySoftState() {
        entryReplaySoftMode = REPLAY_SOFT_NONE;
        entryReplaySoftExpireNs = 0L;
        entryReplaySoftTouchSlackTicks = 0;
    }

    private static boolean disablesReplaySoftMarketableRescue(String admissionPath, String playbook, boolean entryIsBuy) {
        if (PLAYBOOK_VACUUM.equalsIgnoreCase(playbook) && !entryIsBuy) {
            return true;
        }
        if (ADMISSION_ARTIFACT.equalsIgnoreCase(admissionPath)) {
            return true;
        }
        return ADMISSION_STRICT.equalsIgnoreCase(admissionPath)
                && !PLAYBOOK_VACUUM.equalsIgnoreCase(playbook);
    }

    private static boolean disablesReplaySoftPassiveRescue(String admissionPath, String playbook, boolean entryIsBuy) {
        return (PLAYBOOK_VACUUM.equalsIgnoreCase(playbook) && !entryIsBuy)
                || ADMISSION_ARTIFACT.equalsIgnoreCase(admissionPath)
                || ADMISSION_STRICT.equalsIgnoreCase(admissionPath);
    }

    private static String replaySoftModeName(byte mode) {
        switch (mode) {
            case REPLAY_SOFT_MARKETABLE:
                return "MARKETABLE";
            case REPLAY_SOFT_PASSIVE_TOUCH:
                return "PASSIVE_TOUCH";
            default:
                return "NONE";
        }
    }
}
