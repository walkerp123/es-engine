package com.asd.v12_2.core.events;

public final class InternalEventJournal implements InternalEventSink {

    private volatile long bboUpdateCount;
    private volatile long depthUpdateCount;
    private volatile long tradePrintCount;
    private volatile long intervalEventCount;
    private volatile long detectorSignalCount;
    private volatile long selectionDecisionCount;
    private volatile long riskEventCount;
    private volatile long executionEventCount;

    private volatile long lastBboLocalTs;
    private volatile long lastBboExchTs;
    private volatile int lastBestBidTick = Integer.MIN_VALUE;
    private volatile int lastBestAskTick = Integer.MAX_VALUE;
    private volatile String lastBboSource;

    private volatile long lastDepthLocalTs;
    private volatile long lastDepthExchTs;
    private volatile byte lastDepthSide;
    private volatile int lastDepthPriceTick;
    private volatile int lastDepthSize;
    private volatile long lastDepthSeq;

    private volatile long lastTradeLocalTs;
    private volatile long lastTradeExchTs;
    private volatile int lastTradePriceTick;
    private volatile int lastTradeSize;
    private volatile boolean lastTradeBidAggressor;

    private volatile long lastIntervalLocalTs;
    private volatile long lastIntervalCount;

    private volatile DetectorSignalEvent.Kind lastDetectorKind;
    private volatile long lastDetectorLocalTs;
    private volatile byte lastDetectorSide;
    private volatile int lastDetectorPriceTick;
    private volatile double lastDetectorPrimaryScore;
    private volatile double lastDetectorSecondaryScore;
    private volatile int lastDetectorQuantity;
    private volatile boolean lastDetectorCompleted;

    private volatile SelectionDecisionEvent.Decision lastSelectionDecision;
    private volatile long lastSelectionLocalTs;
    private volatile boolean lastSelectionIsBuy;
    private volatile int lastSelectionPriceTick;
    private volatile int lastSelectionSize;
    private volatile String lastSelectionReasonCode;
    private volatile double lastSelectionPDir = Double.NaN;
    private volatile double lastSelectionPFill = Double.NaN;

    private volatile RiskEvent.Kind lastRiskKind;
    private volatile long lastRiskLocalTs;
    private volatile String lastRiskResultCode;
    private volatile String lastRiskReasonCode;
    private volatile int lastRiskRequestedQty;

    private volatile ExecutionEvent.Kind lastExecutionKind;
    private volatile long lastExecutionLocalTs;
    private volatile String lastExecutionOrderId;
    private volatile String lastExecutionClientId;
    private volatile boolean lastExecutionIsBuy;
    private volatile int lastExecutionPriceTicks;
    private volatile int lastExecutionSize;
    private volatile String lastExecutionStatusCode;

    @Override
    public void onBboUpdate(long localTs, long exchTs, int bestBidTick, int bestAskTick, String source) {
        bboUpdateCount++;
        lastBboLocalTs = localTs;
        lastBboExchTs = exchTs;
        lastBestBidTick = bestBidTick;
        lastBestAskTick = bestAskTick;
        lastBboSource = source;
    }

    @Override
    public void onDepthUpdate(long localTs, long exchTs, byte side, int priceTick, int size, long seq) {
        depthUpdateCount++;
        lastDepthLocalTs = localTs;
        lastDepthExchTs = exchTs;
        lastDepthSide = side;
        lastDepthPriceTick = priceTick;
        lastDepthSize = size;
        lastDepthSeq = seq;
    }

    @Override
    public void onTradePrint(long localTs, long exchTs, int priceTick, int size, boolean bidAggressor) {
        tradePrintCount++;
        lastTradeLocalTs = localTs;
        lastTradeExchTs = exchTs;
        lastTradePriceTick = priceTick;
        lastTradeSize = size;
        lastTradeBidAggressor = bidAggressor;
    }

    @Override
    public void onInterval(long localTs, long intervalCount) {
        intervalEventCount++;
        lastIntervalLocalTs = localTs;
        lastIntervalCount = intervalCount;
    }

    @Override
    public void onDetectorSignal(DetectorSignalEvent.Kind kind, long localTs, byte side, int priceTick,
                                 double primaryScore, double secondaryScore, int quantity, boolean completed) {
        detectorSignalCount++;
        lastDetectorKind = kind;
        lastDetectorLocalTs = localTs;
        lastDetectorSide = side;
        lastDetectorPriceTick = priceTick;
        lastDetectorPrimaryScore = primaryScore;
        lastDetectorSecondaryScore = secondaryScore;
        lastDetectorQuantity = quantity;
        lastDetectorCompleted = completed;
    }

    @Override
    public void onSelectionDecision(SelectionDecisionEvent.Decision decision, long localTs, boolean isBuy, int priceTick,
                                    int size, String reasonCode, double pDir, double pFill) {
        selectionDecisionCount++;
        lastSelectionDecision = decision;
        lastSelectionLocalTs = localTs;
        lastSelectionIsBuy = isBuy;
        lastSelectionPriceTick = priceTick;
        lastSelectionSize = size;
        lastSelectionReasonCode = reasonCode;
        lastSelectionPDir = pDir;
        lastSelectionPFill = pFill;
    }

    @Override
    public void onRiskEvent(RiskEvent.Kind kind, long localTs, String resultCode, String reasonCode,
                            int requestedQty) {
        riskEventCount++;
        lastRiskKind = kind;
        lastRiskLocalTs = localTs;
        lastRiskResultCode = resultCode;
        lastRiskReasonCode = reasonCode;
        lastRiskRequestedQty = requestedQty;
    }

    @Override
    public void onExecutionEvent(ExecutionEvent.Kind kind, long localTs, String orderId, String clientId,
                                 boolean isBuy, int priceTicks, int size, String statusCode) {
        executionEventCount++;
        lastExecutionKind = kind;
        lastExecutionLocalTs = localTs;
        lastExecutionOrderId = orderId;
        lastExecutionClientId = clientId;
        lastExecutionIsBuy = isBuy;
        lastExecutionPriceTicks = priceTicks;
        lastExecutionSize = size;
        lastExecutionStatusCode = statusCode;
    }

    public long bboUpdateCount() { return bboUpdateCount; }
    public long depthUpdateCount() { return depthUpdateCount; }
    public long tradePrintCount() { return tradePrintCount; }
    public long intervalEventCount() { return intervalEventCount; }
    public long detectorSignalCount() { return detectorSignalCount; }
    public long selectionDecisionCount() { return selectionDecisionCount; }
    public long riskEventCount() { return riskEventCount; }
    public long executionEventCount() { return executionEventCount; }

    public BboUpdateEvent lastBboUpdateEvent() {
        return bboUpdateCount == 0L ? null : new BboUpdateEvent(lastBboLocalTs, lastBboExchTs, lastBestBidTick,
                lastBestAskTick, lastBboSource);
    }

    public DepthUpdateEvent lastDepthUpdateEvent() {
        return depthUpdateCount == 0L ? null : new DepthUpdateEvent(lastDepthLocalTs, lastDepthExchTs, lastDepthSide,
                lastDepthPriceTick, lastDepthSize, lastDepthSeq);
    }

    public TradePrintEvent lastTradePrintEvent() {
        return tradePrintCount == 0L ? null : new TradePrintEvent(lastTradeLocalTs, lastTradeExchTs,
                lastTradePriceTick, lastTradeSize, lastTradeBidAggressor);
    }

    public IntervalEvent lastIntervalEvent() {
        return intervalEventCount == 0L ? null : new IntervalEvent(lastIntervalLocalTs, lastIntervalCount);
    }

    public DetectorSignalEvent lastDetectorSignalEvent() {
        return detectorSignalCount == 0L ? null : new DetectorSignalEvent(lastDetectorKind, lastDetectorLocalTs,
                lastDetectorSide, lastDetectorPriceTick, lastDetectorPrimaryScore, lastDetectorSecondaryScore,
                lastDetectorQuantity, lastDetectorCompleted);
    }

    public SelectionDecisionEvent lastSelectionDecisionEvent() {
        return selectionDecisionCount == 0L ? null : new SelectionDecisionEvent(lastSelectionDecision,
                lastSelectionLocalTs, lastSelectionIsBuy, lastSelectionPriceTick, lastSelectionSize,
                lastSelectionReasonCode, lastSelectionPDir, lastSelectionPFill);
    }

    public RiskEvent lastRiskEvent() {
        return riskEventCount == 0L ? null : new RiskEvent(lastRiskKind, lastRiskLocalTs, lastRiskResultCode,
                lastRiskReasonCode, lastRiskRequestedQty);
    }

    public ExecutionEvent lastExecutionEvent() {
        return executionEventCount == 0L ? null : new ExecutionEvent(lastExecutionKind, lastExecutionLocalTs,
                lastExecutionOrderId, lastExecutionClientId, lastExecutionIsBuy, lastExecutionPriceTicks,
                lastExecutionSize, lastExecutionStatusCode);
    }
}
