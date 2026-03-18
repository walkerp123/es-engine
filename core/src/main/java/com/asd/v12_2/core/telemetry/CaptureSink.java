package com.asd.v12_2.core.telemetry;

public interface CaptureSink extends AutoCloseable {

    boolean writeMboAdd(long key, int fp, byte side, int price, int size, long exchTs, long seq);

    boolean writeMboReplace(long key, int fp, byte side, int price, int size, long exchTs, long seq);

    boolean writeMboCancel(long key, int fp, long exchTs, long seq);

    boolean writeMboDepth(byte side, int price, int size, long exchTs, long seq);

    boolean writeTrade(int price, int size, boolean isBidAggressor, long exchTs, long localTs);

    boolean writeInterval(long localTs);

    boolean writeControlResync(int reason);

    long droppedRecords();

    CaptureStats captureStats();

    @Override
    void close();
}
