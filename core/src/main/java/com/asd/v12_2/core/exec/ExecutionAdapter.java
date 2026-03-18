package com.asd.v12_2.core.exec;

import com.asd.v12_2.core.exec.ExecutionEngine.IOrderUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.IExecutionUpdate;

/**
 * Abstraction over execution: live (real gateway) or paper (simulated fills).
 * Routing: use paper when replay || forceReplayMode || !realTrading.
 * Strategy gates (selection, risk, integrity) are unchanged; only the execution transport differs.
 */
public interface ExecutionAdapter {

    /** Execution mode for telemetry. */
    enum ExecMode { LIVE, PAPER }

    ExecMode getExecMode();

    void setListener(ExecutionEngine.ExecutionListener listener);
    void setInstrument(String alias, double tickSize);
    void setRiskManager(RiskManager riskManager);
    void configureAutoBracketWithOffsets(int targetTicksOffset, int stopTicksOffset, int stopLimitTicksOffset);

    void executeEntry(OrderIntent intent, long ttlNs, long nowNs);
    /** Paper replay-only hint so the adapter can avoid stacking execution softeners on strict entries. */
    default void setReplayEntryContext(String admissionPath, String playbook) {}
    /** Paper replay-only hint: touch snapshot at send time so marketable replay orders can fill immediately. */
    default void setReplayEntryTouchSnapshot(int bestBid, int bestAsk) {}
    void placeBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int size);
    void cancelBracketOrders();
    void cancelAll();
    void flatten();
    ExecutionEngine.EntryCancelResult cancelEntryIfExpired(long nowNs);
    boolean checkReconciliation(long nowNs);

    void updateExchangeTime(long exchangeTimeNs);
    void updatePosition(int position, int lastPriceTicks);

    boolean hasActiveEntry();
    boolean hasWorkingOrder();
    void clearWorkingFlag();
    boolean isAutoBracketEnabled();
    void disableAutoBracket();

    /** Live: forward to engine. Paper: no-op (paper generates fills from market data). */
    void onOrderUpdate(IOrderUpdate update);
    /** Live: forward to engine. Paper: no-op. */
    void onExecution(IExecutionUpdate update);
    /** Paper: evaluate touch fill and OCO fills. Live: no-op. */
    default void onMarketTick(long nowNs, int bestBid, int bestAsk) {}
    /** Paper: evaluate touch fill (trade print) and OCO. Live: no-op. */
    default void onTrade(int priceTicks, boolean isBuy, int size, long nowNs) {}

    /** Optional: underlying live engine for tests (e.g. disable auto-bracket). Null when paper. */
    default ExecutionEngine getExecutionEngine() { return null; }

    // Telemetry (paper fills these; live can delegate to engine)
    long getOrderAcks();
    long getOrderCancels();
    long getOrderFills();
    int getActiveOcoPairs();
    long getLastOrderActionTimestampNs();
}
