package com.asd.v12_2.core.exec;

import com.asd.v12_2.core.exec.ExecutionEngine.IExecutionUpdate;
import com.asd.v12_2.core.exec.ExecutionEngine.IOrderUpdate;

/**
 * Live execution: delegates to ExecutionEngine and real gateway.
 */
public final class LiveExecutionAdapter implements ExecutionAdapter {

    private final ExecutionEngine engine;

    public LiveExecutionAdapter(ExecutionEngine engine) {
        this.engine = engine;
    }

    @Override
    public ExecMode getExecMode() {
        return ExecMode.LIVE;
    }

    @Override
    public void setListener(ExecutionEngine.ExecutionListener listener) {
        engine.setListener(listener);
    }

    @Override
    public void setInstrument(String alias, double tickSize) {
        engine.setInstrument(alias, tickSize);
    }

    @Override
    public void setRiskManager(RiskManager riskManager) {
        engine.setRiskManager(riskManager);
    }

    @Override
    public void configureAutoBracketWithOffsets(int targetTicksOffset, int stopTicksOffset, int stopLimitTicksOffset) {
        engine.configureAutoBracketWithOffsets(targetTicksOffset, stopTicksOffset, stopLimitTicksOffset);
    }

    @Override
    public void executeEntry(OrderIntent intent, long ttlNs, long nowNs) {
        engine.executeEntry(intent, ttlNs, nowNs);
    }

    @Override
    public void placeBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int size) {
        engine.placeBracket(exitIsBuy, targetPriceTicks, stopPriceTicks, size);
    }

    @Override
    public void cancelBracketOrders() {
        engine.cancelBracketOrders();
    }

    @Override
    public void cancelAll() {
        engine.cancelAll();
    }

    @Override
    public void flatten() {
        engine.flatten();
    }

    @Override
    public ExecutionEngine.EntryCancelResult cancelEntryIfExpired(long nowNs) {
        return engine.cancelEntryIfExpired(nowNs);
    }

    @Override
    public boolean checkReconciliation(long nowNs) {
        return engine.checkReconciliation(nowNs);
    }

    @Override
    public void updateExchangeTime(long exchangeTimeNs) {
        engine.updateExchangeTime(exchangeTimeNs);
    }

    @Override
    public void updatePosition(int position, int lastPriceTicks) {
        engine.updatePosition(position, lastPriceTicks);
    }

    @Override
    public boolean hasActiveEntry() {
        return engine.hasActiveEntry();
    }

    @Override
    public boolean hasWorkingOrder() {
        return engine.hasWorkingOrder();
    }

    @Override
    public void clearWorkingFlag() {
        engine.clearWorkingFlag();
    }

    @Override
    public boolean isAutoBracketEnabled() {
        return engine.isAutoBracketEnabled();
    }

    @Override
    public void disableAutoBracket() {
        engine.disableAutoBracket();
    }

    @Override
    public void onOrderUpdate(IOrderUpdate update) {
        engine.onOrderUpdate(update);
    }

    @Override
    public void onExecution(IExecutionUpdate update) {
        engine.onExecution(update);
    }

    @Override
    public ExecutionEngine getExecutionEngine() {
        return engine;
    }

    @Override
    public long getOrderAcks() { return engine.getOrderAcks(); }
    @Override
    public long getOrderCancels() { return engine.getOrderCancels(); }
    @Override
    public long getOrderFills() { return engine.getOrderFills(); }
    @Override
    public int getActiveOcoPairs() { return engine.getActiveOcoPairs(); }
    @Override
    public long getLastOrderActionTimestampNs() { return engine.getLastOrderActionTimestampNs(); }
}
