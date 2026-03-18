package com.asd.v12_2.core.bus;

public interface EventBus extends AutoCloseable {
    boolean mboAdd(long orderKey, int fingerprint, byte side, int priceTick, int size, long exchTs, long seq);

    boolean mboReplace(long orderKey, int fingerprint, byte side, int priceTick, int newSize, long exchTs, long seq);

    boolean mboCancel(long orderKey, int fingerprint, long exchTs, long seq);

    boolean mboDepth(byte side, int priceTick, int size, long exchTs, long seq);

    boolean trade(int priceTick, int size, boolean isBidAggressor, long exchTs, long localTs);

    boolean interval(long localTs);

    boolean controlResync(int reasonCode);

    boolean isHalted();

    void flush(long timeoutMs);

    @Override
    void close();
}
