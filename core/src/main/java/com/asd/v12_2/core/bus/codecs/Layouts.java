package com.asd.v12_2.core.bus.codecs;

/**
 * Shared layout constants for ring-buffer encoded market events.
 */
public final class Layouts {

    private Layouts() {
    }

    // Common side encodings
    public static final byte SIDE_BID = 1;
    public static final byte SIDE_ASK = 0;
    public static final byte SIDE_UNKNOWN = -1;

    // MBO_ADD / MBO_REPLACE layout (key64 + fp32 + side + priceTick + size + exchTs + seq)
    public static final int OFFSET_MBO_KEY = 0; // long
    public static final int OFFSET_MBO_FP = OFFSET_MBO_KEY + Long.BYTES; // int
    public static final int OFFSET_MBO_SIDE = OFFSET_MBO_FP + Integer.BYTES; // byte (1=bid,0=ask,-1=unknown)
    private static final int MBO_PADDING = 3; // pad to 4-byte boundary
    public static final int OFFSET_MBO_PRICE = OFFSET_MBO_SIDE + Byte.BYTES + MBO_PADDING; // int
    public static final int OFFSET_MBO_SIZE = OFFSET_MBO_PRICE + Integer.BYTES; // int
    public static final int OFFSET_MBO_EXCH_TS = OFFSET_MBO_SIZE + Integer.BYTES; // long (ns)
    public static final int OFFSET_MBO_SEQ = OFFSET_MBO_EXCH_TS + Long.BYTES; // long
    public static final int MBO_ADD_LENGTH = OFFSET_MBO_SEQ + Long.BYTES;
    public static final int MBO_REPLACE_LENGTH = MBO_ADD_LENGTH;

    // MBO_CANCEL layout (key64 + fp32 + exchTs + seq)
    public static final int OFFSET_CANCEL_KEY = 0; // long
    public static final int OFFSET_CANCEL_FP = OFFSET_CANCEL_KEY + Long.BYTES; // int
    private static final int CANCEL_PADDING = 4;
    public static final int OFFSET_CANCEL_EXCH_TS = OFFSET_CANCEL_FP + Integer.BYTES + CANCEL_PADDING; // long
    public static final int OFFSET_CANCEL_SEQ = OFFSET_CANCEL_EXCH_TS + Long.BYTES; // long
    public static final int MBO_CANCEL_LENGTH = OFFSET_CANCEL_SEQ + Long.BYTES;

    // MBO_DEPTH layout (side + priceTick + size + exchTs + seq)
    public static final int OFFSET_DEPTH_SIDE = 0; // byte
    private static final int DEPTH_PADDING = 3;
    public static final int OFFSET_DEPTH_PRICE = OFFSET_DEPTH_SIDE + Byte.BYTES + DEPTH_PADDING; // int
    public static final int OFFSET_DEPTH_SIZE = OFFSET_DEPTH_PRICE + Integer.BYTES; // int
    public static final int OFFSET_DEPTH_EXCH_TS = OFFSET_DEPTH_SIZE + Integer.BYTES; // long
    public static final int OFFSET_DEPTH_SEQ = OFFSET_DEPTH_EXCH_TS + Long.BYTES; // long
    public static final int MBO_DEPTH_LENGTH = OFFSET_DEPTH_SEQ + Long.BYTES;

    // Trade layout (priceTick, size, isBidAggressor, exchTs, localTs)
    public static final int OFFSET_TRADE_PRICE = 0; // int
    public static final int OFFSET_TRADE_SIZE = OFFSET_TRADE_PRICE + Integer.BYTES; // int
    public static final int OFFSET_TRADE_FLAGS = OFFSET_TRADE_SIZE + Integer.BYTES; // byte (1 = bid aggressor)
    private static final int TRADE_PADDING = 7; // pad to 8-byte boundary before longs
    public static final int OFFSET_TRADE_EXCH_TS = OFFSET_TRADE_FLAGS + Byte.BYTES + TRADE_PADDING; // long
    public static final int OFFSET_TRADE_LOCAL_TS = OFFSET_TRADE_EXCH_TS + Long.BYTES; // long
    public static final int TRADE_LENGTH = OFFSET_TRADE_LOCAL_TS + Long.BYTES;

    // Interval layout
    public static final int OFFSET_INTERVAL_LOCAL_TS = 0; // long
    public static final int INTERVAL_LENGTH = OFFSET_INTERVAL_LOCAL_TS + Long.BYTES;

    // Control resync layout
    public static final int OFFSET_REASON = 0; // int
    public static final int OFFSET_CONTROL_REASON = OFFSET_REASON;
    public static final int CONTROL_RESYNC_LENGTH = OFFSET_CONTROL_REASON + Integer.BYTES;
    public static final int CONTROL_REASON_BUS_OVERFLOW = 1;
    public static final int CONTROL_REASON_SNAPSHOT_REQUEST = 2;
    public static final int CONTROL_REASON_SNAPSHOT_START = 3;
    public static final int CONTROL_REASON_SNAPSHOT_END = 4;
    public static final int CONTROL_REASON_SHUTDOWN = 5;
    public static final int CONTROL_REASON_STARTUP = 6;

    public static String controlReasonName(int reason) {
        switch (reason) {
            case CONTROL_REASON_BUS_OVERFLOW:
                return "BUS_OVERFLOW";
            case CONTROL_REASON_SNAPSHOT_REQUEST:
                return "SNAPSHOT_REQUEST";
            case CONTROL_REASON_SNAPSHOT_START:
                return "SNAPSHOT_START";
            case CONTROL_REASON_SNAPSHOT_END:
                return "SNAPSHOT_END";
            case CONTROL_REASON_SHUTDOWN:
                return "SHUTDOWN";
            case CONTROL_REASON_STARTUP:
                return "STARTUP";
            default:
                return "UNKNOWN(" + reason + ")";
        }
    }
}
