package com.asd.v12_2.core.exec;

import java.util.function.LongSupplier;

public final class RiskManager {

    public enum RiskResult {
        ALLOW,
        BLOCK,
        COOLDOWN,
        HALT
    }

    public enum RiskReason {
        NONE,
        POSITION_LIMIT,
        CONSEC_LOSS,
        MAX_TRADES,
        MAX_REJECTS,
        MAX_DAILY_LOSS
    }

    private static final int DEFAULT_MAX_CONSECUTIVE_LOSS = 3;
    private static final int DEFAULT_MAX_TRADES_5MIN = 50;
    private static final int DEFAULT_MAX_REJECTS_5MIN = 5;
    private static final long DEFAULT_TRADE_WINDOW_NS = 5L * 60L * 1_000_000_000L;
    private static final long DEFAULT_REJECT_WINDOW_NS = 60L * 1_000_000_000L;

    private final int maxInventory;
    private final int maxConsecutiveLosses;
    private final int maxTradesPerWindow;
    private final int maxRejectsPerWindow;
    private final long tradeWindowNs;
    private final long rejectWindowNs;

    private volatile int currentInventory;
    private volatile int consecutiveLosses;
    private volatile int windowTrades;
    private volatile int windowRejections;
    private final long[] tradeTimestamps; // simple ring for rolling window
    private final long[] rejectTimestamps;
    private int tradeHead;
    private int tradeTail;
    private int rejectHead;
    private int rejectTail;
    private volatile long windowStartNs = 0L;
    private volatile RiskReason lastReason = RiskReason.NONE;
    /** §9.2: Max daily loss (PnL cap). <= 0 means disabled. */
    private double maxDailyLoss = 0.0;
    private volatile double cumulativeSessionPnl = 0.0;
    private LongSupplier clockNs = () -> 0L;

    public RiskManager(int maxInventory) {
        this(maxInventory, DEFAULT_MAX_CONSECUTIVE_LOSS);
    }

    public RiskManager(int maxInventory, int maxConsecutiveLosses) {
        this(maxInventory, maxConsecutiveLosses, DEFAULT_MAX_TRADES_5MIN, DEFAULT_MAX_REJECTS_5MIN,
                DEFAULT_TRADE_WINDOW_NS, DEFAULT_REJECT_WINDOW_NS);
    }

    public RiskManager(int maxInventory, int maxConsecutiveLosses, int maxTradesPerWindow,
            double rejectionRateLimit) {
        this(maxInventory, maxConsecutiveLosses, maxTradesPerWindow, DEFAULT_MAX_REJECTS_5MIN,
                DEFAULT_TRADE_WINDOW_NS, DEFAULT_REJECT_WINDOW_NS);
    }

    public RiskManager(int maxInventory, int maxConsecutiveLosses, int maxTradesPerWindow,
            double rejectionRateLimit, long tradeWindowNs) {
        this(maxInventory, maxConsecutiveLosses, maxTradesPerWindow, DEFAULT_MAX_REJECTS_5MIN, tradeWindowNs,
                DEFAULT_REJECT_WINDOW_NS);
    }

    public RiskManager(int maxInventory, int maxConsecutiveLosses, int maxTradesPerWindow,
            int maxRejectsPerWindow, long tradeWindowNs) {
        this(maxInventory, maxConsecutiveLosses, maxTradesPerWindow, maxRejectsPerWindow, tradeWindowNs,
                DEFAULT_REJECT_WINDOW_NS);
    }

    public RiskManager(int maxInventory, int maxConsecutiveLosses, int maxTradesPerWindow,
            int maxRejectsPerWindow, long tradeWindowNs, long rejectWindowNs) {
        this.maxInventory = maxInventory;
        this.maxConsecutiveLosses = maxConsecutiveLosses;
        this.maxTradesPerWindow = maxTradesPerWindow > 0 ? maxTradesPerWindow : DEFAULT_MAX_TRADES_5MIN;
        this.maxRejectsPerWindow = maxRejectsPerWindow > 0 ? maxRejectsPerWindow : DEFAULT_MAX_REJECTS_5MIN;
        this.tradeWindowNs = tradeWindowNs > 0 ? tradeWindowNs : DEFAULT_TRADE_WINDOW_NS;
        this.rejectWindowNs = rejectWindowNs > 0 ? rejectWindowNs : DEFAULT_REJECT_WINDOW_NS;
        this.tradeTimestamps = new long[Math.max(1, this.maxTradesPerWindow * 2)];
        this.rejectTimestamps = new long[Math.max(1, this.maxRejectsPerWindow * 2)];
    }

    public void recordFill(boolean isBuy, int qty, double price, double avgCost, long nowNs) {
        recordEntryFill(isBuy, qty);
    }

    /**
     * Record an entry fill so projected inventory checks stay truthful before an exchange status update arrives.
     * Completed-trade accounting is handled separately via {@link #onExecutionComplete(double, long)}.
     */
    public void recordEntryFill(boolean isBuy, int qty) {
        int signed = isBuy ? qty : -qty;
        currentInventory += signed;
    }

    public void onExecutionComplete(double pnl, long nowNs) {
        refreshWindow(nowNs);
        recordTrade(nowNs);
        cumulativeSessionPnl += pnl;
        if (pnl < 0) {
            consecutiveLosses++;
        } else if (pnl > 0) {
            consecutiveLosses = 0;
        }
    }

    public void onOrderRejected(long nowNs) {
        recordReject(nowNs);
    }

    public void onOrderRejected() {
        long nowNs = clockNs != null ? clockNs.getAsLong() : 0L;
        if (nowNs > 0L) {
            onOrderRejected(nowNs);
        }
    }

    public void reset() {
        consecutiveLosses = 0;
        windowTrades = 0;
        windowRejections = 0;
        windowStartNs = 0L;
        tradeHead = 0;
        tradeTail = 0;
        rejectHead = 0;
        rejectTail = 0;
        lastReason = RiskReason.NONE;
    }

    /** §9.2: Set max daily loss (PnL cap). Values <= 0 disable. */
    public void setMaxDailyLoss(double maxDailyLoss) {
        this.maxDailyLoss = maxDailyLoss > 0.0 ? maxDailyLoss : 0.0;
    }

    /** §9.2: Reset session PnL (e.g. at day boundary). */
    public void resetSessionPnl() {
        this.cumulativeSessionPnl = 0.0;
    }

    public void onPositionUpdate(int position) {
        currentInventory = position;
    }

    public RiskResult checkNewOrder(boolean isBuy, int qty, long nowNs) {
        refreshWindow(nowNs);
        refreshRejectWindow(nowNs);
        lastReason = RiskReason.NONE;
        int projected = currentInventory + (isBuy ? qty : -qty);
        if (Math.abs(projected) > maxInventory) {
            lastReason = RiskReason.POSITION_LIMIT;
            return RiskResult.BLOCK;
        }
        if (maxDailyLoss > 0.0 && cumulativeSessionPnl <= -maxDailyLoss) {
            lastReason = RiskReason.MAX_DAILY_LOSS;
            return RiskResult.HALT;
        }
        if (consecutiveLosses >= maxConsecutiveLosses) {
            lastReason = RiskReason.CONSEC_LOSS;
            return RiskResult.COOLDOWN;
        }
        if (windowTrades >= maxTradesPerWindow) {
            lastReason = RiskReason.MAX_TRADES;
            return RiskResult.HALT;
        }
        if (windowRejections >= maxRejectsPerWindow) {
            lastReason = RiskReason.MAX_REJECTS;
            return RiskResult.HALT;
        }
        return RiskResult.ALLOW;
    }

    private void refreshWindow(long nowNs) {
        if (windowStartNs == 0L) {
            windowStartNs = nowNs;
        }
        // Rolling window on trade timestamps
        while (tradeHead != tradeTail) {
            long ts = tradeTimestamps[tradeHead];
            if (nowNs - ts > tradeWindowNs) {
                tradeHead = (tradeHead + 1) % tradeTimestamps.length;
                if (windowTrades > 0) {
                    windowTrades--;
                }
            } else {
                break;
            }
        }
    }

    private void refreshRejectWindow(long nowNs) {
        if (windowStartNs == 0L) {
            windowStartNs = nowNs;
        }
        while (rejectHead != rejectTail) {
            long ts = rejectTimestamps[rejectHead];
            if (nowNs - ts > rejectWindowNs) {
                rejectHead = (rejectHead + 1) % rejectTimestamps.length;
                if (windowRejections > 0) {
                    windowRejections--;
                }
            } else {
                break;
            }
        }
    }

    private void recordTrade(long nowNs) {
        refreshWindow(nowNs);
        windowTrades++;
        tradeTimestamps[tradeTail] = nowNs;
        tradeTail = (tradeTail + 1) % tradeTimestamps.length;
        if (tradeTail == tradeHead) {
            // buffer full; drop oldest timestamp to keep windowTrades consistent
            tradeHead = (tradeHead + 1) % tradeTimestamps.length;
            windowTrades--;
        }
    }

    private void recordReject(long nowNs) {
        refreshRejectWindow(nowNs);
        windowRejections++;
        rejectTimestamps[rejectTail] = nowNs;
        rejectTail = (rejectTail + 1) % rejectTimestamps.length;
        if (rejectTail == rejectHead) {
            rejectHead = (rejectHead + 1) % rejectTimestamps.length;
            windowRejections--;
        }
    }

    public RiskReason lastReason() {
        return lastReason;
    }

    public int currentInventory() {
        return currentInventory;
    }

    public int consecutiveLosses() {
        return consecutiveLosses;
    }

    public int windowTrades() {
        return windowTrades;
    }

    public int windowRejections() {
        return windowRejections;
    }

    public int maxConsecutiveLosses() {
        return maxConsecutiveLosses;
    }

    public int maxTradesPerWindow() {
        return maxTradesPerWindow;
    }

    public int maxRejectsPerWindow() {
        return maxRejectsPerWindow;
    }

    public double cumulativeSessionPnl() {
        return cumulativeSessionPnl;
    }

    public double maxDailyLoss() {
        return maxDailyLoss;
    }

    public void setClock(LongSupplier clockNs) {
        this.clockNs = clockNs != null ? clockNs : () -> 0L;
    }
}
