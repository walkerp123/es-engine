package com.asd.v12_2.core.telemetry;

import com.asd.v12_2.capture.CaptureFormat;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Async capture writer with a bounded buffer pool to avoid blocking the engine hot path.
 */
public final class CaptureWriter implements CaptureSink {

    private final FileChannel channel;
    private final ArrayBlockingQueue<ByteBuffer> emptyBuffers;
    private final ArrayBlockingQueue<ByteBuffer> fullBuffers;
    private final Thread writerThread;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong bytesWritten = new AtomicLong(0L);
    private ByteBuffer current;
    private volatile long droppedRecords;
    private volatile long mboAddCount;
    private volatile long mboReplaceCount;
    private volatile long mboCancelCount;
    private volatile long mboDepthCount;
    private volatile long tradeCount;
    private volatile long intervalCount;
    private volatile long controlCount;

    public CaptureWriter(Path path, int bufferBytes, int queueDepth) throws IOException {
        int resolvedDepth = Math.max(2, queueDepth);
        int resolvedBytes = Math.max(bufferBytes, CaptureFormat.LEN_MBO_ADD);
        this.channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING);
        this.emptyBuffers = new ArrayBlockingQueue<>(resolvedDepth);
        this.fullBuffers = new ArrayBlockingQueue<>(resolvedDepth);
        for (int i = 0; i < resolvedDepth; i++) {
            emptyBuffers.add(ByteBuffer.allocateDirect(resolvedBytes));
        }
        this.current = emptyBuffers.poll();
        if (this.current == null) {
            throw new IOException("Failed to allocate capture buffers");
        }
        writeHeader();
        this.writerThread = new Thread(this::drainLoop, "capture-writer");
        this.writerThread.setDaemon(true);
        this.writerThread.start();
    }

    public boolean writeMboAdd(long key, int fp, byte side, int price, int size, long exchTs, long seq) {
        if (!ensureSpace(CaptureFormat.LEN_MBO_ADD)) {
            droppedRecords++;
            return false;
        }
        boolean ok = CaptureFormat.writeMboAdd(current, key, fp, side, price, size, exchTs, seq);
        if (ok) {
            mboAddCount++;
        }
        return ok;
    }

    public boolean writeMboReplace(long key, int fp, byte side, int price, int size, long exchTs, long seq) {
        if (!ensureSpace(CaptureFormat.LEN_MBO_REPLACE)) {
            droppedRecords++;
            return false;
        }
        boolean ok = CaptureFormat.writeMboReplace(current, key, fp, side, price, size, exchTs, seq);
        if (ok) {
            mboReplaceCount++;
        }
        return ok;
    }

    public boolean writeMboCancel(long key, int fp, long exchTs, long seq) {
        if (!ensureSpace(CaptureFormat.LEN_MBO_CANCEL)) {
            droppedRecords++;
            return false;
        }
        boolean ok = CaptureFormat.writeMboCancel(current, key, fp, exchTs, seq);
        if (ok) {
            mboCancelCount++;
        }
        return ok;
    }

    public boolean writeMboDepth(byte side, int price, int size, long exchTs, long seq) {
        if (!ensureSpace(CaptureFormat.LEN_MBO_DEPTH)) {
            droppedRecords++;
            return false;
        }
        boolean ok = CaptureFormat.writeMboDepth(current, side, price, size, exchTs, seq);
        if (ok) {
            mboDepthCount++;
        }
        return ok;
    }

    public boolean writeTrade(int price, int size, boolean isBidAggressor, long exchTs, long localTs) {
        if (!ensureSpace(CaptureFormat.LEN_TRADE)) {
            droppedRecords++;
            return false;
        }
        boolean ok = CaptureFormat.writeTrade(current, price, size, isBidAggressor, exchTs, localTs);
        if (ok) {
            tradeCount++;
        }
        return ok;
    }

    public boolean writeInterval(long localTs) {
        if (!ensureSpace(CaptureFormat.LEN_INTERVAL)) {
            droppedRecords++;
            return false;
        }
        boolean ok = CaptureFormat.writeInterval(current, localTs);
        if (ok) {
            intervalCount++;
        }
        return ok;
    }

    public boolean writeControlResync(int reason) {
        if (!ensureSpace(CaptureFormat.LEN_CONTROL_RESYNC)) {
            droppedRecords++;
            return false;
        }
        boolean ok = CaptureFormat.writeControlResync(current, reason);
        if (ok) {
            controlCount++;
        }
        return ok;
    }

    public long droppedRecords() {
        return droppedRecords;
    }

    @Override
    public CaptureStats captureStats() {
        return new CaptureStats(mboAddCount, mboReplaceCount, mboCancelCount, mboDepthCount, tradeCount, intervalCount,
                controlCount, bytesWritten.get());
    }

    @Override
    public void close() {
        running.set(false);
        boolean currentEnqueued = enqueueCurrentForClose();
        writerThread.interrupt();
        try {
            writerThread.join();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        drainRemaining();
        if (!currentEnqueued && current != null && current.position() > 0) {
            current.flip();
            try {
                writeFully(channel, current);
            } catch (IOException ignored) {
            }
        }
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
        writeFully(channel, header);
    }

    private boolean ensureSpace(int len) {
        if (current.remaining() >= len) {
            return true;
        }
        return rotateBuffer(len);
    }

    private boolean rotateBuffer(int len) {
        ByteBuffer next = emptyBuffers.poll();
        if (next == null) {
            return false;
        }
        if (fullBuffers.remainingCapacity() == 0) {
            emptyBuffers.offer(next);
            return false;
        }
        if (current.position() > 0) {
            current.flip();
            fullBuffers.offer(current);
        }
        current = next;
        current.clear();
        return current.remaining() >= len;
    }

    private boolean enqueueCurrentForClose() {
        if (current == null || current.position() == 0) {
            return true;
        }
        if (fullBuffers.remainingCapacity() == 0) {
            return false;
        }
        current.flip();
        boolean enqueued = fullBuffers.offer(current);
        if (enqueued) {
            current = null;
        }
        return enqueued;
    }

    private void drainLoop() {
        boolean interrupted = false;
        while (running.get() || !fullBuffers.isEmpty()) {
            ByteBuffer buf = null;
            try {
                buf = fullBuffers.poll(10L, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
            if (buf == null) {
                continue;
            }
            try {
                writeFully(channel, buf);
            } catch (IOException ignored) {
            } finally {
                buf.clear();
                emptyBuffers.offer(buf);
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void drainRemaining() {
        ByteBuffer buf;
        while ((buf = fullBuffers.poll()) != null) {
            try {
                writeFully(channel, buf);
            } catch (IOException ignored) {
            } finally {
                buf.clear();
                emptyBuffers.offer(buf);
            }
        }
    }

    private void writeFully(FileChannel channel, ByteBuffer buf) throws IOException {
        int remaining = buf.remaining();
        while (buf.hasRemaining()) {
            channel.write(buf);
        }
        if (remaining > 0) {
            bytesWritten.addAndGet(remaining);
        }
    }
}
