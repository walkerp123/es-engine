package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.exec.ExecutionEngine;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Order gateway that drops all requests (analyzer-safe).
 */
public final class NoopOrderGateway implements ExecutionEngine.Gateway {

    private final AtomicInteger sendRequests = new AtomicInteger();

    public int sendRequestCount() {
        return sendRequests.get();
    }

    @Override
    public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        sendRequests.incrementAndGet();
    }

    @Override
    public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size, String clientId) {
        sendRequests.incrementAndGet();
    }

    @Override
    public void cancel(String orderId) {
    }

    @Override
    public void replace(String orderId, int newPriceTicks) {
    }

    @Override
    public void cancelAll() {
    }

    @Override
    public void flattenPosition(boolean isBuy, int size, int aggressivePriceTicks) {
    }
}
