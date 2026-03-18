package com.asd.v12_2.core.bus.codecs;

import org.agrona.MutableDirectBuffer;

/**
 * Lightweight decoder helpers for ring-buffer messages.
 */
public final class MsgDecoder {

    private MsgDecoder() {
    }

    public static long mboKey(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_MBO_KEY);
    }

    public static int mboFp(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_MBO_FP);
    }

    public static byte mboSide(MutableDirectBuffer buffer, int index) {
        return buffer.getByte(index + Layouts.OFFSET_MBO_SIDE);
    }

    public static int mboPrice(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_MBO_PRICE);
    }

    public static int mboSize(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_MBO_SIZE);
    }

    public static long mboExchTs(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_MBO_EXCH_TS);
    }

    public static long mboSeq(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_MBO_SEQ);
    }

    public static long cancelKey(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_CANCEL_KEY);
    }

    public static int cancelFp(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_CANCEL_FP);
    }

    public static long cancelExchTs(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_CANCEL_EXCH_TS);
    }

    public static long cancelSeq(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_CANCEL_SEQ);
    }

    public static byte depthSide(MutableDirectBuffer buffer, int index) {
        return buffer.getByte(index + Layouts.OFFSET_DEPTH_SIDE);
    }

    public static int depthPrice(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_DEPTH_PRICE);
    }

    public static int depthSize(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_DEPTH_SIZE);
    }

    public static long depthExchTs(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_DEPTH_EXCH_TS);
    }

    public static long depthSeq(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_DEPTH_SEQ);
    }

    public static int tradePrice(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_TRADE_PRICE);
    }

    public static int tradeSize(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_TRADE_SIZE);
    }

    public static boolean tradeBidAggressor(MutableDirectBuffer buffer, int index) {
        return buffer.getByte(index + Layouts.OFFSET_TRADE_FLAGS) == 1;
    }

    public static long tradeExchTs(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_TRADE_EXCH_TS);
    }

    public static long tradeLocalTs(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_TRADE_LOCAL_TS);
    }

    public static long intervalLocalTs(MutableDirectBuffer buffer, int index) {
        return buffer.getLong(index + Layouts.OFFSET_INTERVAL_LOCAL_TS);
    }

    public static int controlReason(MutableDirectBuffer buffer, int index) {
        return buffer.getInt(index + Layouts.OFFSET_REASON);
    }
}
