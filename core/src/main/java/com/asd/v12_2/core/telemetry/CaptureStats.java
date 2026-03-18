package com.asd.v12_2.core.telemetry;

/**
 * Snapshot of capture record counters and bytes written.
 */
public final class CaptureStats {
    public static final CaptureStats EMPTY = new CaptureStats(0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L);

    public final long mboAddCount;
    public final long mboReplaceCount;
    public final long mboCancelCount;
    public final long mboDepthCount;
    public final long tradeCount;
    public final long intervalCount;
    public final long controlCount;
    public final long bytesWritten;

    public CaptureStats(long mboAddCount, long mboReplaceCount, long mboCancelCount, long mboDepthCount,
                        long tradeCount, long intervalCount, long controlCount, long bytesWritten) {
        this.mboAddCount = mboAddCount;
        this.mboReplaceCount = mboReplaceCount;
        this.mboCancelCount = mboCancelCount;
        this.mboDepthCount = mboDepthCount;
        this.tradeCount = tradeCount;
        this.intervalCount = intervalCount;
        this.controlCount = controlCount;
        this.bytesWritten = bytesWritten;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder(160);
        sb.append("{adds=").append(mboAddCount)
                .append(" replaces=").append(mboReplaceCount)
                .append(" cancels=").append(mboCancelCount)
                .append(" depth=").append(mboDepthCount)
                .append(" trades=").append(tradeCount)
                .append(" intervals=").append(intervalCount)
                .append(" control=").append(controlCount)
                .append(" bytes=").append(bytesWritten)
                .append('}');
        return sb.toString();
    }
}
