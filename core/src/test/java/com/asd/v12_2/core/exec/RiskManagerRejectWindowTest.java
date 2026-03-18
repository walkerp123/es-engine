package com.asd.v12_2.core.exec;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class RiskManagerRejectWindowTest {

    @Test
    void entryFillOnlyUpdatesInventoryUntilTradeCompletes() {
        RiskManager risk = new RiskManager(1, 3, 10, 2, 300_000_000_000L, 60_000_000_000L);

        risk.recordFill(true, 1, 100.0, 0.0, 1_000_000_000L);

        assertEquals(1, risk.currentInventory());
        assertEquals(0, risk.windowTrades());
        assertEquals(0, risk.consecutiveLosses());

        risk.onPositionUpdate(0);
        risk.onExecutionComplete(-1.0, 2_000_000_000L);

        assertEquals(0, risk.currentInventory());
        assertEquals(1, risk.windowTrades());
        assertEquals(1, risk.consecutiveLosses());
    }

    @Test
    void rejectsOutsideWindowDoNotTrip() {
        long tradeWindowNs = 5L * 60L * 1_000_000_000L;
        long rejectWindowNs = 60L * 1_000_000_000L;
        RiskManager risk = new RiskManager(10, 3, 10, 2, tradeWindowNs, rejectWindowNs);

        long t0 = 1_000_000_000L;
        risk.onOrderRejected(t0);
        long t1 = t0 + rejectWindowNs + 1_000_000L;
        risk.onOrderRejected(t1);

        RiskManager.RiskResult result = risk.checkNewOrder(true, 1, t1 + 1_000_000L);
        assertEquals(RiskManager.RiskResult.ALLOW, result);
    }

    @Test
    void rejectsInsideWindowTripBreaker() {
        long tradeWindowNs = 5L * 60L * 1_000_000_000L;
        long rejectWindowNs = 60L * 1_000_000_000L;
        RiskManager risk = new RiskManager(10, 3, 10, 2, tradeWindowNs, rejectWindowNs);

        long t0 = 1_000_000_000L;
        risk.onOrderRejected(t0);
        risk.onOrderRejected(t0 + 10_000_000_000L);

        RiskManager.RiskResult result = risk.checkNewOrder(true, 1, t0 + 20_000_000_000L);
        assertEquals(RiskManager.RiskResult.HALT, result);
    }
}
