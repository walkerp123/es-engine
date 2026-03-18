package com.asd.v12_2.core.events;

public record TradePrintEvent(long localTs, long exchTs, int priceTick, int size, boolean bidAggressor) {
}
