package com.asd.v12_2.core.telemetry;

import org.agrona.concurrent.OneToOneConcurrentArrayQueue;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Asynchronous telemetry writer: core thread enqueues, writer thread persists.
 * Core never blocks on I/O; drops are counted if the queue is full.
 */
public final class AsyncTelemetryWriter implements TelemetrySink {

    private static final int QUEUE_CAPACITY = 8192;

    private final OneToOneConcurrentArrayQueue<Event> queue;
    private final Thread worker;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong dropCount = new AtomicLong();
    private final FileChannel channel;
    private final ByteBuffer writeBuffer = ByteBuffer.allocateDirect(1024);
    private final Event[] pool;
    private int poolIdx;

    public AsyncTelemetryWriter(File outFile) throws IOException {
        this.queue = new OneToOneConcurrentArrayQueue<>(QUEUE_CAPACITY);
        this.channel = new FileOutputStream(outFile, false).getChannel();
        this.pool = new Event[QUEUE_CAPACITY];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = new Event();
        }
        this.worker = new Thread(this::drainLoop, "asd-telemetry-writer");
        this.worker.setDaemon(true);
        this.worker.start();
    }

    /** Enqueue a telemetry event; drops if the queue is full. */
    @Override
    public void log(long tsNs, String type, String detail) {
        Event ev = borrow();
        if (ev == null) {
            dropCount.incrementAndGet();
            return;
        }
        ev.ts = tsNs;
        ev.type = type;
        ev.detail = detail;
        if (!queue.offer(ev)) {
            dropCount.incrementAndGet();
            recycle(ev);
        }
    }

    private Event borrow() {
        if (poolIdx > 0) {
            return pool[--poolIdx];
        }
        return null;
    }

    private void recycle(Event ev) {
        ev.ts = 0L;
        ev.type = null;
        ev.detail = null;
        if (poolIdx < pool.length) {
            pool[poolIdx++] = ev;
        }
    }

    private void drainLoop() {
        try {
            while (running.get() || !queue.isEmpty()) {
                Event ev = queue.poll();
                if (ev == null) {
                    Thread.onSpinWait();
                    continue;
                }
                writeEvent(ev);
                recycle(ev);
            }
        } catch (IOException ignored) {
            // swallow I/O errors for telemetry
        } finally {
            try {
                channel.force(true);
                channel.close();
            } catch (IOException ignored) {
            }
        }
    }

    private void writeEvent(Event ev) throws IOException {
        if (ev == null) {
            return;
        }
        writeBuffer.clear();
        writeBuffer.putLong(ev.ts);
        int typeLenPos = writeBuffer.position();
        writeBuffer.putShort((short) 0);
        int typeLen = writeAscii(writeBuffer, ev.type, 255);
        writeBuffer.putShort(typeLenPos, (short) typeLen);
        int detailLenPos = writeBuffer.position();
        writeBuffer.putShort((short) 0);
        int maxDetail = Math.max(0, writeBuffer.remaining());
        int detailLen = writeAscii(writeBuffer, ev.detail, maxDetail);
        writeBuffer.putShort(detailLenPos, (short) detailLen);
        writeBuffer.flip();
        channel.write(writeBuffer);
    }

    private int writeAscii(ByteBuffer buffer, String s, int maxLen) {
        if (s == null || maxLen <= 0) {
            return 0;
        }
        int len = 0;
        int limit = Math.min(s.length(), Math.min(maxLen, buffer.remaining()));
        for (int i = 0; i < limit; i++) {
            char c = s.charAt(i);
            byte b = (c <= 0x7F) ? (byte) c : (byte) '?';
            buffer.put(b);
            len++;
        }
        return len;
    }

    public long dropped() {
        return dropCount.get();
    }

    @Override
    public void close() {
        running.set(false);
        worker.interrupt();
        try {
            worker.join(200);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class Event {
        long ts;
        String type;
        String detail;
    }
}
