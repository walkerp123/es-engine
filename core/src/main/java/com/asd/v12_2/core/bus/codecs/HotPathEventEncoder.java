package com.asd.v12_2.core.bus.codecs;

import org.agrona.concurrent.AtomicBuffer;

/**
 * Phase 2 hot-path event encoder (A-S-D v12.2): fixed-layout encoding into off-heap DirectBuffer.
 * <p>
 * Writes MBO_ADD, MBO_REPLACE, MBO_CANCEL, TRADE, INTERVAL, and CONTROL_RESYNC into an
 * {@link org.agrona.concurrent.AtomicBuffer} that must be backed by an off-heap
 * {@link java.nio.ByteBuffer#allocateDirect direct} buffer (e.g. the {@link org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer}
 * payload buffer). Minimal branching, primitive writes only; no string formatting or allocation.
 */
public final class HotPathEventEncoder {

    private HotPathEventEncoder() {
    }

    /**
     * Encode MBO_ADD event: key64 + fp32 + side + priceTick + size + exchTs + seq.
     * Hot-path: inline all writes, no branching on data values.
     */
    public static void encodeMboAdd(AtomicBuffer buf, int baseIndex, long orderKey, int fingerprint, byte side,
                                    int priceTick, int size, long exchTs, long seq) {
        buf.putLong(baseIndex + Layouts.OFFSET_MBO_KEY, orderKey);
        buf.putInt(baseIndex + Layouts.OFFSET_MBO_FP, fingerprint);
        buf.putByte(baseIndex + Layouts.OFFSET_MBO_SIDE, side);
        buf.putInt(baseIndex + Layouts.OFFSET_MBO_PRICE, priceTick);
        buf.putInt(baseIndex + Layouts.OFFSET_MBO_SIZE, size);
        buf.putLong(baseIndex + Layouts.OFFSET_MBO_EXCH_TS, exchTs);
        buf.putLong(baseIndex + Layouts.OFFSET_MBO_SEQ, seq);
    }

    /**
     * Encode MBO_REPLACE event: identical layout to MBO_ADD.
     */
    public static void encodeMboReplace(AtomicBuffer buf, int baseIndex, long orderKey, int fingerprint, byte side,
                                        int priceTick, int size, long exchTs, long seq) {
        encodeMboAdd(buf, baseIndex, orderKey, fingerprint, side, priceTick, size, exchTs, seq);
    }

    /**
     * Encode MBO_CANCEL event: key64 + fp32 + exchTs + seq (no price/size).
     */
    public static void encodeMboCancel(AtomicBuffer buf, int baseIndex, long orderKey, int fingerprint, long exchTs,
                                       long seq) {
        buf.putLong(baseIndex + Layouts.OFFSET_CANCEL_KEY, orderKey);
        buf.putInt(baseIndex + Layouts.OFFSET_CANCEL_FP, fingerprint);
        buf.putLong(baseIndex + Layouts.OFFSET_CANCEL_EXCH_TS, exchTs);
        buf.putLong(baseIndex + Layouts.OFFSET_CANCEL_SEQ, seq);
    }

    /**
     * Encode TRADE event: priceTick + size + isBidAggressor flag + exchTs + localTs.
     * Minimal: only convert boolean to byte (0 or 1), no arithmetic.
     */
    public static void encodeTrade(AtomicBuffer buf, int baseIndex, int priceTick, int size, boolean isBidAggressor,
                                   long exchTs, long localTs) {
        buf.putInt(baseIndex + Layouts.OFFSET_TRADE_PRICE, priceTick);
        buf.putInt(baseIndex + Layouts.OFFSET_TRADE_SIZE, size);
        buf.putByte(baseIndex + Layouts.OFFSET_TRADE_FLAGS, (byte) (isBidAggressor ? 1 : 0));
        buf.putLong(baseIndex + Layouts.OFFSET_TRADE_EXCH_TS, exchTs);
        buf.putLong(baseIndex + Layouts.OFFSET_TRADE_LOCAL_TS, localTs);
    }

    /**
     * Encode INTERVAL event: single timestamp (localTs).
     */
    public static void encodeInterval(AtomicBuffer buf, int baseIndex, long localTs) {
        buf.putLong(baseIndex + Layouts.OFFSET_INTERVAL_LOCAL_TS, localTs);
    }

    /**
     * Encode CONTROL_RESYNC event: reason code only.
     */
    public static void encodeControlResync(AtomicBuffer buf, int baseIndex, int reasonCode) {
        buf.putInt(baseIndex + Layouts.OFFSET_CONTROL_REASON, reasonCode);
    }
}
