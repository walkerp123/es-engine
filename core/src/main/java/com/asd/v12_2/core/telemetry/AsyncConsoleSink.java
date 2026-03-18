package com.asd.v12_2.core.telemetry;

import org.agrona.concurrent.OneToOneConcurrentArrayQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Async console telemetry sink: producer enqueues log messages, 
 * background thread prints to stdout. Never blocks the hot path.
 * Per spec section 2.2 / Phase 8: "Telemetry Plane (separate thread(s))"
 */
public final class AsyncConsoleSink implements TelemetrySink {

    private static final int QUEUE_CAPACITY = 1024;

    private final OneToOneConcurrentArrayQueue<LogEntry> queue;
    private final Thread worker;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong dropCount = new AtomicLong();
    private final LogEntry[] pool;
    private int poolIdx;

    public AsyncConsoleSink() {
        this.queue = new OneToOneConcurrentArrayQueue<>(QUEUE_CAPACITY);
        this.pool = new LogEntry[QUEUE_CAPACITY];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = new LogEntry();
        }
        this.poolIdx = pool.length; // All entries available
        this.worker = new Thread(this::drainLoop, "asd-console-sink");
        this.worker.setDaemon(true);
        this.worker.start();
    }

    @Override
    public void log(long timestampNs, String event, String detail) {
        LogEntry entry = borrow();
        if (entry == null) {
            dropCount.incrementAndGet();
            return;
        }
        entry.timestampNs = timestampNs;
        entry.event = event;
        entry.detail = detail;
        if (!queue.offer(entry)) {
            dropCount.incrementAndGet();
            recycle(entry);
        }
    }

    /**
     * Convenience method for simple message logging.
     */
    public void log(String message) {
        log(System.nanoTime(), "LOG", message);
    }

    private LogEntry borrow() {
        if (poolIdx > 0) {
            return pool[--poolIdx];
        }
        return null;
    }

    private void recycle(LogEntry entry) {
        entry.timestampNs = 0L;
        entry.event = null;
        entry.detail = null;
        if (poolIdx < pool.length) {
            pool[poolIdx++] = entry;
        }
    }

    private void drainLoop() {
        while (running.get() || !queue.isEmpty()) {
            LogEntry entry = queue.poll();
            if (entry == null) {
                Thread.onSpinWait();
                continue;
            }
            printEntry(entry);
            recycle(entry);
        }
    }

    private void printEntry(LogEntry entry) {
        if (entry.detail != null && !entry.detail.isEmpty()) {
            System.out.println(entry.detail);
        } else if (entry.event != null) {
            System.out.println(entry.event);
        }
    }

    public long dropped() {
        return dropCount.get();
    }

    @Override
    public void close() {
        running.set(false);
        worker.interrupt();
        try {
            worker.join(500);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        // Drain any remaining
        LogEntry entry;
        while ((entry = queue.poll()) != null) {
            printEntry(entry);
        }
    }

    private static final class LogEntry {
        long timestampNs;
        String event;
        String detail;
    }
}
