package com.asd.v12_2.core.events;

public record RiskEvent(Kind kind, long localTs, String resultCode, String reasonCode, int requestedQty) {

    public enum Kind {
        CHECK,
        BLOCK,
        COOLDOWN,
        HALT,
        ORDER_REJECTED
    }
}
