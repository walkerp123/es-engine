package com.asd.v12_2.core.events;

public record DepthUpdateEvent(long localTs, long exchTs, byte side, int priceTick, int size, long seq) {
}
