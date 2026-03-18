package com.asd.v12_2.replay;

import com.asd.v12_2.core.exec.ExecutionEngine;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Mock gateway for deterministic replay: intercepts and logs outbound trade intents
 * without routing to any broker. Zero dependencies on velox.api or Bookmap.
 */
public final class NoopOrderGateway implements ExecutionEngine.Gateway {

    private static final boolean LOG_INTENTS = Boolean.getBoolean("asd.replay.logGateway");

    private final AtomicLong sendLimitCount = new AtomicLong(0L);
    private final AtomicLong sendStopLimitCount = new AtomicLong(0L);
    private final AtomicLong cancelCount = new AtomicLong(0L);
    private final AtomicLong replaceCount = new AtomicLong(0L);
    private final AtomicLong cancelAllCount = new AtomicLong(0L);
    private final AtomicLong flattenCount = new AtomicLong(0L);

    @Override
    public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        long n = sendLimitCount.incrementAndGet();
        if (LOG_INTENTS) {
            System.out.println("[NoopOrderGateway] sendLimit isBuy=" + isBuy + " priceTicks=" + priceTicks
                    + " size=" + size + " clientId=" + clientId + " (#" + n + ")");
        }
    }

    @Override
    public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size, String clientId) {
        long n = sendStopLimitCount.incrementAndGet();
        if (LOG_INTENTS) {
            System.out.println("[NoopOrderGateway] sendStopLimit isBuy=" + isBuy + " stopTicks=" + stopPriceTicks
                    + " limitTicks=" + limitPriceTicks + " size=" + size + " clientId=" + clientId + " (#" + n + ")");
        }
    }

    @Override
    public void cancel(String orderId) {
        long n = cancelCount.incrementAndGet();
        if (LOG_INTENTS) {
            System.out.println("[NoopOrderGateway] cancel orderId=" + orderId + " (#" + n + ")");
        }
    }

    @Override
    public void replace(String orderId, int newPriceTicks) {
        long n = replaceCount.incrementAndGet();
        if (LOG_INTENTS) {
            System.out.println("[NoopOrderGateway] replace orderId=" + orderId + " newPriceTicks=" + newPriceTicks + " (#" + n + ")");
        }
    }

    @Override
    public void cancelAll() {
        long n = cancelAllCount.incrementAndGet();
        if (LOG_INTENTS) {
            System.out.println("[NoopOrderGateway] cancelAll (#" + n + ")");
        }
    }

    @Override
    public void flattenPosition(boolean isBuy, int size, int aggressivePriceTicks) {
        long n = flattenCount.incrementAndGet();
        if (LOG_INTENTS) {
            System.out.println("[NoopOrderGateway] flattenPosition isBuy=" + isBuy + " size=" + size
                    + " aggressivePriceTicks=" + aggressivePriceTicks + " (#" + n + ")");
        }
    }

    /** Total number of sendLimit + sendStopLimit + cancel + replace + cancelAll + flatten calls. */
    public long totalExecutions() {
        return sendLimitCount.get() + sendStopLimitCount.get() + cancelCount.get()
                + replaceCount.get() + cancelAllCount.get() + flattenCount.get();
    }

    public long sendLimitCount() { return sendLimitCount.get(); }
    public long sendStopLimitCount() { return sendStopLimitCount.get(); }
    public long cancelCount() { return cancelCount.get(); }
    public long replaceCount() { return replaceCount.get(); }
    public long cancelAllCount() { return cancelAllCount.get(); }
    public long flattenCount() { return flattenCount.get(); }
}
