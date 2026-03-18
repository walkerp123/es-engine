package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.events.ExecutionEvent;
import com.asd.v12_2.core.events.InternalEventJournal;
import com.asd.v12_2.core.events.RiskEvent;
import com.asd.v12_2.core.events.SelectionDecisionEvent;
import com.asd.v12_2.core.exec.ExecutionAdapter;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.exec.OrderIntent;
import com.asd.v12_2.core.exec.RiskManager;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.stats.FeatureSet;
import com.asd.v12_2.core.time.TimeSource;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class InternalEventJournalTest {

    @Test
    void strategyContextPublishesMinimumInternalEventTypes() {
        AtomicLong nowNs = new AtomicLong(5_000_000_000L);
        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(),
                TimeSource.of(nowNs::get, nowNs::get), EngineConfig.defaults(), () -> {});
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        book.onOrder(1L, 1, 100, 10, true);
        ctx.onMboAdd(1L, 1, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
        book.onOrder(2L, 2, 101, 12, false);
        ctx.onMboAdd(2L, 2, Layouts.SIDE_ASK, 101, 12, 2_000L, 2L);
        ctx.onDepth(Layouts.SIDE_BID, 100, 15, 3_000L, 3L);
        seedAbsorption(ctx, 100, Layouts.SIDE_BID, 3.0, nowNs.get());
        book.onTrade(100, 5, false);
        ctx.onTrade(100, 5, false, 4_000L, nowNs.addAndGet(1_000L));
        book.onTrade(101, 5, true);
        ctx.onTrade(101, 5, true, 5_000L, nowNs.addAndGet(1_000L));
        ctx.onInterval(nowNs.addAndGet(100_000_000L));
        ctx.onOrderUpdate(new ExecutionEngine.OrderUpdate(1L, 1, "o1", "c1", true, 0, 1, 100.0,
                ExecutionEngine.OrderStatusCode.WORKING), nowNs.addAndGet(1_000L));
        ctx.onExecution(new ExecutionEngine.ExecutionUpdate(1L, 1, "o1", 1, 100.0), nowNs.addAndGet(1_000L));
        ctx.onOrderUpdate(new ExecutionEngine.OrderUpdate(1L, 1, "o1", "c1", true, 0, 1, 100.0,
                ExecutionEngine.OrderStatusCode.REJECTED), nowNs.addAndGet(1_000L));

        InternalEventJournal journal = ctx.internalEventJournal();
        assertTrue(journal.bboUpdateCount() > 0);
        assertTrue(journal.depthUpdateCount() > 0);
        assertTrue(journal.tradePrintCount() > 0);
        assertTrue(journal.intervalEventCount() > 0);
        assertTrue(journal.detectorSignalCount() > 0);
        assertTrue(journal.executionEventCount() >= 3);
        assertTrue(journal.riskEventCount() > 0);
        assertNotNull(journal.lastBboUpdateEvent());
        assertNotNull(journal.lastDepthUpdateEvent());
        assertNotNull(journal.lastTradePrintEvent());
        assertNotNull(journal.lastIntervalEvent());
        assertNotNull(journal.lastDetectorSignalEvent());
        assertEquals(ExecutionEvent.Kind.REJECT, journal.lastExecutionEvent().kind());
        assertEquals(RiskEvent.Kind.ORDER_REJECTED, journal.lastRiskEvent().kind());
    }

    @Test
    void strategyFsmPublishesSelectionAndRiskEventsOnGateBlock() {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, null, null, 1_000_000L, 100_000L);
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        RiskManager risk = new RiskManager(0);
        FeatureSet features = qualifyingFeatures();
        DataIntegrityFsm integrity = new DataIntegrityFsm();

        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.arm(true, 100, 1, "entry");
        fsm.onEvent(integrity, features, null, exec, risk, 1_000_000L);
        fsm.onEvent(integrity, features, null, exec, risk, 1_001_000L);

        assertEquals(0, exec.executeEntryCalls);
        assertTrue(journal.selectionDecisionCount() > 0);
        assertTrue(journal.riskEventCount() > 0);
        assertEquals(SelectionDecisionEvent.Decision.NO_TRADE, journal.lastSelectionDecisionEvent().decision());
        assertEquals("RISK_LOCK", journal.lastSelectionDecisionEvent().reasonCode());
        assertEquals(RiskEvent.Kind.BLOCK, journal.lastRiskEvent().kind());
    }

    @Test
    void strategyFsmPublishesSelectionAndExecutionSendEventsOnFire() {
        StrategyFsm fsm = new StrategyFsm(0.5, 0.5, null, null, 1_000_000L, 100_000L);
        InternalEventJournal journal = new InternalEventJournal();
        RecordingExecutionAdapter exec = new RecordingExecutionAdapter();
        RiskManager risk = new RiskManager(10);
        FeatureSet features = qualifyingFeatures();
        DataIntegrityFsm integrity = new DataIntegrityFsm();

        fsm.setInternalEventSink(journal);
        fsm.setSelectionEnabled(false);
        fsm.arm(true, 100, 1, "entry");
        fsm.onEvent(integrity, features, null, exec, risk, 2_000_000L);
        fsm.onEvent(integrity, features, null, exec, risk, 2_001_000L);
        fsm.onEvent(integrity, features, null, exec, risk, 2_002_000L);

        assertEquals(1, exec.executeEntryCalls);
        assertTrue(journal.selectionDecisionCount() > 0);
        assertTrue(journal.executionEventCount() > 0);
        assertEquals(SelectionDecisionEvent.Decision.TRADE_LONG, journal.lastSelectionDecisionEvent().decision());
        assertNull(journal.lastSelectionDecisionEvent().reasonCode());
        assertEquals(ExecutionEvent.Kind.SEND, journal.lastExecutionEvent().kind());
    }

    private static FeatureSet qualifyingFeatures() {
        FeatureSet features = new FeatureSet();
        features.zAbsorption = 3.0;
        features.zSweep = 1.0;
        features.distPlaybook = 1.0;
        features.distPlaybookConfidence = 1.0;
        features.distCompleted = true;
        return features;
    }

    private static void seedAbsorption(StrategyContext ctx, int price, byte side, double zAbs, long nowNs) {
        try {
            var signalsField = StrategyContext.class.getDeclaredField("signals");
            signalsField.setAccessible(true);
            Object signals = signalsField.get(ctx);
            var absorptionField = signals.getClass().getDeclaredField("absorption");
            absorptionField.setAccessible(true);
            Object absorption = absorptionField.get(signals);
            var update = absorption.getClass().getDeclaredMethod("update", int.class, byte.class, double.class,
                    long.class, int.class, int.class);
            update.setAccessible(true);
            update.invoke(absorption, price, side, zAbs, nowNs, price, 10);
            update.invoke(absorption, price, side, zAbs, nowNs + 400_000_000L, price, 10);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size,
                                  String clientId) {
        }

        @Override
        public void cancel(String orderId) {
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }
    }

    private static final class RecordingExecutionAdapter implements ExecutionAdapter {
        private int executeEntryCalls;

        @Override
        public ExecMode getExecMode() {
            return ExecMode.LIVE;
        }

        @Override
        public void setListener(ExecutionEngine.ExecutionListener listener) {
        }

        @Override
        public void setInstrument(String alias, double tickSize) {
        }

        @Override
        public void setRiskManager(RiskManager riskManager) {
        }

        @Override
        public void configureAutoBracketWithOffsets(int targetTicksOffset, int stopTicksOffset, int stopLimitTicksOffset) {
        }

        @Override
        public void executeEntry(OrderIntent intent, long ttlNs, long nowNs) {
            executeEntryCalls++;
        }

        @Override
        public void placeBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int size) {
        }

        @Override
        public void cancelBracketOrders() {
        }

        @Override
        public void cancelAll() {
        }

        @Override
        public void flatten() {
        }

        @Override
        public ExecutionEngine.EntryCancelResult cancelEntryIfExpired(long nowNs) {
            return ExecutionEngine.EntryCancelResult.NOT_EXPIRED;
        }

        @Override
        public boolean checkReconciliation(long nowNs) {
            return false;
        }

        @Override
        public void updateExchangeTime(long exchangeTimeNs) {
        }

        @Override
        public void updatePosition(int position, int lastPriceTicks) {
        }

        @Override
        public boolean hasActiveEntry() {
            return false;
        }

        @Override
        public boolean hasWorkingOrder() {
            return false;
        }

        @Override
        public void clearWorkingFlag() {
        }

        @Override
        public boolean isAutoBracketEnabled() {
            return false;
        }

        @Override
        public void disableAutoBracket() {
        }

        @Override
        public void onOrderUpdate(ExecutionEngine.IOrderUpdate update) {
        }

        @Override
        public void onExecution(ExecutionEngine.IExecutionUpdate update) {
        }

        @Override
        public long getOrderAcks() {
            return 0;
        }

        @Override
        public long getOrderCancels() {
            return 0;
        }

        @Override
        public long getOrderFills() {
            return 0;
        }

        @Override
        public int getActiveOcoPairs() {
            return 0;
        }

        @Override
        public long getLastOrderActionTimestampNs() {
            return 0;
        }
    }
}
