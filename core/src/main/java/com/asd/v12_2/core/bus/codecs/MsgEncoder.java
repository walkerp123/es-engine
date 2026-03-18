package com.asd.v12_2.core.bus.codecs;

import org.agrona.concurrent.AtomicBuffer;

/**
 * Writes encoded messages into a ring buffer slot.
 * Phase 2: Delegates to HotPathEventEncoder for optimized hot-path performance.
 */
public final class MsgEncoder {

    private MsgEncoder() {
    }

    public static void encodeMboAdd(AtomicBuffer buf, int index, long orderKey, int fingerprint, byte side,
                                    int priceTick, int size, long exchTs, long seq) {
        HotPathEventEncoder.encodeMboAdd(buf, index, orderKey, fingerprint, side, priceTick, size, exchTs, seq);
    }

    public static void encodeMboReplace(AtomicBuffer buf, int index, long orderKey, int fingerprint, byte side,
                                        int priceTick, int newSize, long exchTs, long seq) {
        HotPathEventEncoder.encodeMboReplace(buf, index, orderKey, fingerprint, side, priceTick, newSize, exchTs, seq);
    }

    public static void encodeMboCancel(AtomicBuffer buf, int index, long orderKey, int fingerprint, long exchTs,
                                       long seq) {
        HotPathEventEncoder.encodeMboCancel(buf, index, orderKey, fingerprint, exchTs, seq);
    }

    public static void encodeMboDepth(AtomicBuffer buf, int index, byte side, int priceTick, int size, long exchTs,
                                      long seq) {
        buf.putByte(index + Layouts.OFFSET_DEPTH_SIDE, side);
        buf.putInt(index + Layouts.OFFSET_DEPTH_PRICE, priceTick);
        buf.putInt(index + Layouts.OFFSET_DEPTH_SIZE, size);
        buf.putLong(index + Layouts.OFFSET_DEPTH_EXCH_TS, exchTs);
        buf.putLong(index + Layouts.OFFSET_DEPTH_SEQ, seq);
    }

    public static void encodeTrade(AtomicBuffer buf, int index, int priceTick, int size, boolean isBidAggressor,
                                   long exchTs, long localTs) {
        HotPathEventEncoder.encodeTrade(buf, index, priceTick, size, isBidAggressor, exchTs, localTs);
    }

    public static void encodeInterval(AtomicBuffer buf, int index, long localTs) {
        HotPathEventEncoder.encodeInterval(buf, index, localTs);
    }

    public static void encodeControlResync(AtomicBuffer buf, int index, int reasonCode) {
        HotPathEventEncoder.encodeControlResync(buf, index, reasonCode);
    }
}
