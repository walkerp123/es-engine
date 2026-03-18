package com.asd.v12_2.core.telemetry;

import com.asd.v12_2.capture.CaptureFormat;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Synchronous capture writer: writes directly on the engine thread.
 */
public final class SyncCaptureWriter implements CaptureSink {

    private final FileChannel channel;
    private final ByteBuffer buffer;
    private volatile boolean failed;
    private volatile long mboAddCount;
    private volatile long mboReplaceCount;
    private volatile long mboCancelCount;
    private volatile long mboDepthCount;
    private volatile long tradeCount;
    private volatile long intervalCount;
    private volatile long controlCount;
    private volatile long bytesWritten;

    public SyncCaptureWriter(Path path, int bufferBytes) throws IOException {
        int resolvedBytes = Math.max(bufferBytes, CaptureFormat.LEN_MBO_ADD);
        this.channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING);
        this.buffer = ByteBuffer.allocateDirect(resolvedBytes);
        writeHeader();
    }

    @Override
    public boolean writeMboAdd(long key, int fp, byte side, int price, int size, long exchTs, long seq) {
        if (!ensureSpace(CaptureFormat.LEN_MBO_ADD)) {
            return false;
        }
        boolean ok = CaptureFormat.writeMboAdd(buffer, key, fp, side, price, size, exchTs, seq);
        if (ok) {
            mboAddCount++;
        }
        return ok;
    }

    @Override
    public boolean writeMboReplace(long key, int fp, byte side, int price, int size, long exchTs, long seq) {
        if (!ensureSpace(CaptureFormat.LEN_MBO_REPLACE)) {
            return false;
        }
        boolean ok = CaptureFormat.writeMboReplace(buffer, key, fp, side, price, size, exchTs, seq);
        if (ok) {
            mboReplaceCount++;
        }
        return ok;
    }

    @Override
    public boolean writeMboCancel(long key, int fp, long exchTs, long seq) {
        if (!ensureSpace(CaptureFormat.LEN_MBO_CANCEL)) {
            return false;
        }
        boolean ok = CaptureFormat.writeMboCancel(buffer, key, fp, exchTs, seq);
        if (ok) {
            mboCancelCount++;
        }
        return ok;
    }

    @Override
    public boolean writeMboDepth(byte side, int price, int size, long exchTs, long seq) {
        if (!ensureSpace(CaptureFormat.LEN_MBO_DEPTH)) {
            return false;
        }
        boolean ok = CaptureFormat.writeMboDepth(buffer, side, price, size, exchTs, seq);
        if (ok) {
            mboDepthCount++;
        }
        return ok;
    }

    @Override
    public boolean writeTrade(int price, int size, boolean isBidAggressor, long exchTs, long localTs) {
        if (!ensureSpace(CaptureFormat.LEN_TRADE)) {
            return false;
        }
        boolean ok = CaptureFormat.writeTrade(buffer, price, size, isBidAggressor, exchTs, localTs);
        if (ok) {
            tradeCount++;
        }
        return ok;
    }

    @Override
    public boolean writeInterval(long localTs) {
        if (!ensureSpace(CaptureFormat.LEN_INTERVAL)) {
            return false;
        }
        boolean ok = CaptureFormat.writeInterval(buffer, localTs);
        if (ok) {
            intervalCount++;
        }
        return ok;
    }

    @Override
    public boolean writeControlResync(int reason) {
        if (!ensureSpace(CaptureFormat.LEN_CONTROL_RESYNC)) {
            return false;
        }
        boolean ok = CaptureFormat.writeControlResync(buffer, reason);
        if (ok) {
            controlCount++;
        }
        return ok;
    }

    @Override
    public long droppedRecords() {
        return 0L;
    }

    @Override
    public CaptureStats captureStats() {
        return new CaptureStats(mboAddCount, mboReplaceCount, mboCancelCount, mboDepthCount, tradeCount, intervalCount,
                controlCount, bytesWritten);
    }

    @Override
    public void close() {
        flush();
        try {
            channel.force(false);
            channel.close();
        } catch (IOException ignored) {
        }
    }

    private void writeHeader() throws IOException {
        ByteBuffer header = ByteBuffer.allocate(CaptureFormat.HEADER_LEN);
        CaptureFormat.writeHeader(header);
        header.flip();
        writeFully(header);
    }

    private boolean ensureSpace(int len) {
        if (failed) {
            return false;
        }
        if (buffer.remaining() >= len) {
            return true;
        }
        return flushAndEnsure(len);
    }

    private boolean flushAndEnsure(int len) {
        if (!flush()) {
            return false;
        }
        return buffer.remaining() >= len;
    }

    private boolean flush() {
        if (buffer.position() == 0) {
            return true;
        }
        buffer.flip();
        try {
            writeFully(buffer);
        } catch (IOException ignored) {
            failed = true;
            buffer.clear();
            return false;
        }
        buffer.clear();
        return true;
    }

    private void writeFully(ByteBuffer buf) throws IOException {
        int remaining = buf.remaining();
        while (buf.hasRemaining()) {
            channel.write(buf);
        }
        if (remaining > 0) {
            bytesWritten += remaining;
        }
    }
}
