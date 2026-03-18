package com.asd.v12_2.core.events;

public interface InternalEventSink {

    InternalEventSink NOOP = new InternalEventSink() {
    };

    default void onBboUpdate(long localTs, long exchTs, int bestBidTick, int bestAskTick, String source) {
    }

    default void onDepthUpdate(long localTs, long exchTs, byte side, int priceTick, int size, long seq) {
    }

    default void onTradePrint(long localTs, long exchTs, int priceTick, int size, boolean bidAggressor) {
    }

    default void onInterval(long localTs, long intervalCount) {
    }

    default void onDetectorSignal(DetectorSignalEvent.Kind kind, long localTs, byte side, int priceTick,
                                  double primaryScore, double secondaryScore, int quantity, boolean completed) {
    }

    default void onSelectionDecision(SelectionDecisionEvent.Decision decision, long localTs, boolean isBuy, int priceTick,
                                     int size, String reasonCode, double pDir, double pFill) {
    }

    default void onRiskEvent(RiskEvent.Kind kind, long localTs, String resultCode, String reasonCode,
                             int requestedQty) {
    }

    default void onExecutionEvent(ExecutionEvent.Kind kind, long localTs, String orderId, String clientId,
                                  boolean isBuy, int priceTicks, int size, String statusCode) {
    }
}
