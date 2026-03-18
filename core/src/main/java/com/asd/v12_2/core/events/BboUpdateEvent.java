package com.asd.v12_2.core.events;

public record BboUpdateEvent(long localTs, long exchTs, int bestBidTick, int bestAskTick, String source) {
}
