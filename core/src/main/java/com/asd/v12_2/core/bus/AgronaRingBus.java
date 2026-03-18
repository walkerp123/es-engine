package com.asd.v12_2.core.bus;

import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.bus.codecs.MsgEncoder;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;

import java.util.function.LongSupplier;

/**
 * Ring-buffer backed bus. Producers are Bookmap callback threads; consumer is a
 * single engine thread.
 */
public class AgronaRingBus implements EventBus {

    protected final ManyToOneRingBuffer ringBuffer;
    private final java.util.concurrent.atomic.AtomicLong nextSeq = new java.util.concurrent.atomic.AtomicLong(1L);
    private volatile long lastExchTimestampNs;
    private volatile long lastLocalTimestampNs;
    private final Runnable hardHaltAction;
    private final LongSupplier clockNs;
    private volatile boolean halted;

    public AgronaRingBus(ManyToOneRingBuffer ringBuffer) {
        this(ringBuffer, null, () -> 0L);
    }

    public AgronaRingBus(ManyToOneRingBuffer ringBuffer, LongSupplier clockNs) {
        this(ringBuffer, null, clockNs);
    }

    public AgronaRingBus(ManyToOneRingBuffer ringBuffer, Runnable hardHaltAction) {
        this(ringBuffer, hardHaltAction, () -> 0L);
    }

    public AgronaRingBus(ManyToOneRingBuffer ringBuffer, Runnable hardHaltAction, LongSupplier clockNs) {
        this.ringBuffer = ringBuffer;
        this.hardHaltAction = hardHaltAction;
        this.clockNs = clockNs != null ? clockNs : () -> 0L;
    }

    /**
     * Creates a ring bus backed by an off-heap direct buffer (Phase 2: zero-copy, no heap in hot path).
     */
    public static AgronaRingBus create(int capacity) {
        java.nio.ByteBuffer buf = java.nio.ByteBuffer.allocateDirect(capacity + RingBufferDescriptor.TRAILER_LENGTH);
        org.agrona.concurrent.UnsafeBuffer buffer = new org.agrona.concurrent.UnsafeBuffer(buf);
        return new AgronaRingBus(new ManyToOneRingBuffer(buffer));
    }

    /**
     * Phase 2: Expose the underlying ManyToOneRingBuffer for direct hot-path access.
     * Callback threads can use this for minimal-allocation claim/commit operations.
     */
    public ManyToOneRingBuffer getRingBuffer() {
        return ringBuffer;
    }

    @Override
    public boolean mboAdd(long orderKey, int fingerprint, byte side, int priceTick, int size, long exchTs, long seq) {
        if (halted) {
            return false;
        }
        long claim = tryClaim(MsgTypes.MSG_MBO_ADD, Layouts.MBO_ADD_LENGTH);
        if (claim < 0) {
            return handleBackpressure();
        }
        int index = (int) claim;
        org.agrona.concurrent.AtomicBuffer buf = ringBuffer.buffer();
        long resolvedExchTs = resolveExchTimestamp(exchTs);
        long resolvedSeq = resolveSeq(seq);
        MsgEncoder.encodeMboAdd(buf, index, orderKey, fingerprint, side, priceTick, size, resolvedExchTs, resolvedSeq);
        ringBuffer.commit(index);
        return true;
    }

    @Override
    public boolean mboReplace(long orderKey, int fingerprint, byte side, int priceTick, int newSize, long exchTs,
                              long seq) {
        if (halted) {
            return false;
        }
        long claim = tryClaim(MsgTypes.MSG_MBO_REPLACE, Layouts.MBO_REPLACE_LENGTH);
        if (claim < 0) {
            return handleBackpressure();
        }
        int index = (int) claim;
        org.agrona.concurrent.AtomicBuffer buf = ringBuffer.buffer();
        long resolvedExchTs = resolveExchTimestamp(exchTs);
        long resolvedSeq = resolveSeq(seq);
        MsgEncoder.encodeMboReplace(buf, index, orderKey, fingerprint, side, priceTick, newSize, resolvedExchTs,
                resolvedSeq);
        ringBuffer.commit(index);
        return true;
    }

    @Override
    public boolean mboCancel(long orderKey, int fingerprint, long exchTs, long seq) {
        if (halted) {
            return false;
        }
        long claim = tryClaim(MsgTypes.MSG_MBO_CANCEL, Layouts.MBO_CANCEL_LENGTH);
        if (claim < 0) {
            return handleBackpressure();
        }
        int index = (int) claim;
        org.agrona.concurrent.AtomicBuffer buf = ringBuffer.buffer();
        long resolvedExchTs = resolveExchTimestamp(exchTs);
        long resolvedSeq = resolveSeq(seq);
        MsgEncoder.encodeMboCancel(buf, index, orderKey, fingerprint, resolvedExchTs, resolvedSeq);
        ringBuffer.commit(index);
        return true;
    }

    @Override
    public boolean mboDepth(byte side, int priceTick, int size, long exchTs, long seq) {
        if (halted) {
            return false;
        }
        long claim = tryClaim(MsgTypes.MSG_MBO_DEPTH, Layouts.MBO_DEPTH_LENGTH);
        if (claim < 0) {
            return handleBackpressure();
        }
        int index = (int) claim;
        org.agrona.concurrent.AtomicBuffer buf = ringBuffer.buffer();
        long resolvedExchTs = resolveExchTimestamp(exchTs);
        long resolvedSeq = resolveSeq(seq);
        MsgEncoder.encodeMboDepth(buf, index, side, priceTick, size, resolvedExchTs, resolvedSeq);
        ringBuffer.commit(index);
        return true;
    }

    @Override
    public boolean trade(int priceTick, int size, boolean isBidAggressor, long exchTs, long localTs) {
        if (halted) {
            return false;
        }
        long claim = tryClaim(MsgTypes.MSG_TRADE, Layouts.TRADE_LENGTH);
        if (claim < 0) {
            return handleBackpressure();
        }
        long tradeExchTs = exchTs != 0L ? exchTs : lastExchTimestampNs;
        if (tradeExchTs != 0L) {
            lastExchTimestampNs = tradeExchTs;
        }
        long tradeLocalTs = resolveLocalTimestamp(localTs, tradeExchTs);
        int index = (int) claim;
        org.agrona.concurrent.AtomicBuffer buf = ringBuffer.buffer();
        MsgEncoder.encodeTrade(buf, index, priceTick, size, isBidAggressor, tradeExchTs, tradeLocalTs);
        ringBuffer.commit(index);
        return true;
    }

    @Override
    public boolean interval(long localTs) {
        if (halted) {
            return false;
        }
        long claim = tryClaim(MsgTypes.MSG_INTERVAL, Layouts.INTERVAL_LENGTH);
        if (claim < 0) {
            return handleBackpressure();
        }
        long ts = resolveLocalTimestamp(localTs, 0L);
        int index = (int) claim;
        MsgEncoder.encodeInterval(ringBuffer.buffer(), index, ts);
        ringBuffer.commit(index);
        return true;
    }

    @Override
    public boolean controlResync(int reasonCode) {
        if (halted) {
            return false;
        }
        long claim = tryClaim(MsgTypes.MSG_CONTROL_RESYNC, Layouts.CONTROL_RESYNC_LENGTH);
        if (claim < 0) {
            return handleBackpressure();
        }
        int index = (int) claim;
        MsgEncoder.encodeControlResync(ringBuffer.buffer(), index, reasonCode);
        ringBuffer.commit(index);
        return true;
    }

    @Override
    public boolean isHalted() {
        return halted;
    }

    @Override
    public void flush(long timeoutMs) {
        long remaining = ringBuffer.size();
        if (remaining == 0) {
            return;
        }
        long deadlineNs = System.nanoTime() + Math.max(0L, timeoutMs) * 1_000_000L;
        int spins = 0;
        while (ringBuffer.size() > 0) {
            if (timeoutMs > 0L && System.nanoTime() >= deadlineNs) {
                break;
            }
            Thread.yield();
            spins++;
            if (spins % 10 == 0) {
                java.util.concurrent.locks.LockSupport.parkNanos(100_000L);
            }
        }
    }

    @Override
    public void close() {
    }

    public void haltForShutdown() {
        halted = true;
    }

    protected long tryClaim(int msgTypeId, int length) {
        return ringBuffer.tryClaim(msgTypeId, length);
    }

    private long resolveSeq(long seq) {
        if (seq > 0) {
            return seq;
        }
        return nextSeq.getAndIncrement();
    }

    private long resolveExchTimestamp(long exchTs) {
        if (exchTs != 0L) {
            lastExchTimestampNs = exchTs;
            return exchTs;
        }
        return lastExchTimestampNs;
    }

    private long resolveLocalTimestamp(long localTs, long preferredFallbackTs) {
        if (localTs > 0L) {
            lastLocalTimestampNs = localTs;
            return localTs;
        }
        long candidate = preferredFallbackTs > 0L ? preferredFallbackTs : 0L;
        if (candidate <= 0L) {
            candidate = clockNs.getAsLong();
        }
        if (candidate <= 0L && lastLocalTimestampNs > 0L) {
            candidate = lastLocalTimestampNs + 1L;
        }
        if (candidate > 0L && lastLocalTimestampNs > 0L && candidate < lastLocalTimestampNs) {
            candidate = lastLocalTimestampNs;
        }
        if (candidate > 0L) {
            lastLocalTimestampNs = candidate;
        }
        return candidate;
    }

    private boolean handleBackpressure() {
        long claim = tryClaim(MsgTypes.MSG_CONTROL_RESYNC, Layouts.CONTROL_RESYNC_LENGTH);
        if (claim >= 0) {
            int index = (int) claim;
            MsgEncoder.encodeControlResync(ringBuffer.buffer(), index, Layouts.CONTROL_REASON_BUS_OVERFLOW);
            ringBuffer.commit(index);
            return false;
        }
        halt();
        return false;
    }

    private void halt() {
        halted = true;
        if (hardHaltAction != null) {
            try {
                hardHaltAction.run();
            } catch (Exception ignored) {
            }
        }
    }
}
