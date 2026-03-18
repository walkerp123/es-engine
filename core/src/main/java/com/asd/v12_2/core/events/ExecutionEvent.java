package com.asd.v12_2.core.events;

public record ExecutionEvent(Kind kind, long localTs, String orderId, String clientId, boolean isBuy,
                             int priceTicks, int size, String statusCode) {

    public enum Kind {
        SEND,
        ACK,
        FILL,
        REJECT,
        CANCEL,
        REPLACE,
        BRACKET_EXIT,
        FLATTEN
    }
}
