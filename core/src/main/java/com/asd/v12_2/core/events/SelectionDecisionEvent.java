package com.asd.v12_2.core.events;

/**
 * §8.1 decision contract: final selection output is always one of NO_TRADE, TRADE_LONG, or TRADE_SHORT.
 */
public record SelectionDecisionEvent(Decision decision, long localTs, boolean isBuy, int priceTick, int size,
                                     String reasonCode, double pDir, double pFill) {

    public enum Decision {
        NO_TRADE,
        TRADE_LONG,
        TRADE_SHORT
    }
}
