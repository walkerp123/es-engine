package com.asd.v12_2.capture;

import java.nio.ByteBuffer;

/**
 * Binary capture format for engine bus events (deterministic replay).
 * Fixed-size records for determinism.
 */
public final class CaptureFormat {

    private CaptureFormat() {
    }

    public static final int HEADER_MAGIC = 0x43415054; // CAPT
    public static final int HEADER_VERSION = 1;
    public static final int HEADER_LEN = 4 + 4;

    public static final byte REC_MBO_ADD = 1;
    public static final byte REC_MBO_REPLACE = 2;
    public static final byte REC_MBO_CANCEL = 3;
    public static final byte REC_TRADE = 4;
    public static final byte REC_INTERVAL = 5;
    public static final byte REC_CONTROL_RESYNC = 6;
    public static final byte REC_MBO_DEPTH = 7;

    public static final int LEN_MBO_ADD = 1 + 8 + 4 + 1 + 4 + 4 + 8 + 8;
    public static final int LEN_MBO_REPLACE = 1 + 8 + 4 + 1 + 4 + 4 + 8 + 8;
    public static final int LEN_MBO_CANCEL = 1 + 8 + 4 + 8 + 8;
    public static final int LEN_MBO_DEPTH = 1 + 1 + 4 + 4 + 8 + 8;
    public static final int LEN_TRADE = 1 + 4 + 4 + 1 + 8 + 8;
    public static final int LEN_INTERVAL = 1 + 8;
    public static final int LEN_CONTROL_RESYNC = 1 + 4;

    public static boolean writeHeader(ByteBuffer buf) {
        if (buf.remaining() < HEADER_LEN) {
            return false;
        }
        buf.putInt(HEADER_MAGIC);
        buf.putInt(HEADER_VERSION);
        return true;
    }

    public static int readHeader(ByteBuffer buf) {
        if (buf.remaining() < HEADER_LEN) {
            return -1;
        }
        int magic = buf.getInt();
        int version = buf.getInt();
        if (magic != HEADER_MAGIC) {
            return -1;
        }
        return version;
    }

    public static int readType(ByteBuffer buf) {
        if (!buf.hasRemaining()) {
            return -1;
        }
        return buf.get() & 0xFF;
    }

    public static boolean writeMboAdd(ByteBuffer buf, long key, int fp, byte side, int price, int size, long exchTs,
                                      long seq) {
        if (buf.remaining() < LEN_MBO_ADD) {
            return false;
        }
        buf.put(REC_MBO_ADD);
        buf.putLong(key);
        buf.putInt(fp);
        buf.put(side);
        buf.putInt(price);
        buf.putInt(size);
        buf.putLong(exchTs);
        buf.putLong(seq);
        return true;
    }

    public static boolean writeMboReplace(ByteBuffer buf, long key, int fp, byte side, int price, int size,
                                          long exchTs, long seq) {
        if (buf.remaining() < LEN_MBO_REPLACE) {
            return false;
        }
        buf.put(REC_MBO_REPLACE);
        buf.putLong(key);
        buf.putInt(fp);
        buf.put(side);
        buf.putInt(price);
        buf.putInt(size);
        buf.putLong(exchTs);
        buf.putLong(seq);
        return true;
    }

    public static boolean writeMboCancel(ByteBuffer buf, long key, int fp, long exchTs, long seq) {
        if (buf.remaining() < LEN_MBO_CANCEL) {
            return false;
        }
        buf.put(REC_MBO_CANCEL);
        buf.putLong(key);
        buf.putInt(fp);
        buf.putLong(exchTs);
        buf.putLong(seq);
        return true;
    }

    public static boolean writeMboDepth(ByteBuffer buf, byte side, int price, int size, long exchTs, long seq) {
        if (buf.remaining() < LEN_MBO_DEPTH) {
            return false;
        }
        buf.put(REC_MBO_DEPTH);
        buf.put(side);
        buf.putInt(price);
        buf.putInt(size);
        buf.putLong(exchTs);
        buf.putLong(seq);
        return true;
    }

    public static boolean writeTrade(ByteBuffer buf, int price, int size, boolean isBidAggressor, long exchTs,
                                     long localTs) {
        if (buf.remaining() < LEN_TRADE) {
            return false;
        }
        buf.put(REC_TRADE);
        buf.putInt(price);
        buf.putInt(size);
        buf.put((byte) (isBidAggressor ? 1 : 0));
        buf.putLong(exchTs);
        buf.putLong(localTs);
        return true;
    }

    public static boolean writeInterval(ByteBuffer buf, long localTs) {
        if (buf.remaining() < LEN_INTERVAL) {
            return false;
        }
        buf.put(REC_INTERVAL);
        buf.putLong(localTs);
        return true;
    }

    public static boolean writeControlResync(ByteBuffer buf, int reason) {
        if (buf.remaining() < LEN_CONTROL_RESYNC) {
            return false;
        }
        buf.put(REC_CONTROL_RESYNC);
        buf.putInt(reason);
        return true;
    }

    public static int readMboAdd(ByteBuffer buf, MboAddRecord out) {
        if (buf.remaining() < LEN_MBO_ADD - 1) {
            return -1;
        }
        out.key = buf.getLong();
        out.fp = buf.getInt();
        out.side = buf.get();
        out.price = buf.getInt();
        out.size = buf.getInt();
        out.exchTs = buf.getLong();
        out.seq = buf.getLong();
        return LEN_MBO_ADD;
    }

    public static int readMboReplace(ByteBuffer buf, MboReplaceRecord out) {
        if (buf.remaining() < LEN_MBO_REPLACE - 1) {
            return -1;
        }
        out.key = buf.getLong();
        out.fp = buf.getInt();
        out.side = buf.get();
        out.price = buf.getInt();
        out.size = buf.getInt();
        out.exchTs = buf.getLong();
        out.seq = buf.getLong();
        return LEN_MBO_REPLACE;
    }

    public static int readMboCancel(ByteBuffer buf, MboCancelRecord out) {
        if (buf.remaining() < LEN_MBO_CANCEL - 1) {
            return -1;
        }
        out.key = buf.getLong();
        out.fp = buf.getInt();
        out.exchTs = buf.getLong();
        out.seq = buf.getLong();
        return LEN_MBO_CANCEL;
    }

    public static int readMboDepth(ByteBuffer buf, MboDepthRecord out) {
        if (buf.remaining() < LEN_MBO_DEPTH - 1) {
            return -1;
        }
        out.side = buf.get();
        out.price = buf.getInt();
        out.size = buf.getInt();
        out.exchTs = buf.getLong();
        out.seq = buf.getLong();
        return LEN_MBO_DEPTH;
    }

    public static int readTrade(ByteBuffer buf, TradeRecord out) {
        if (buf.remaining() < LEN_TRADE - 1) {
            return -1;
        }
        out.price = buf.getInt();
        out.size = buf.getInt();
        out.isBidAggressor = buf.get() != 0;
        out.exchTs = buf.getLong();
        out.localTs = buf.getLong();
        return LEN_TRADE;
    }

    public static int readInterval(ByteBuffer buf, IntervalRecord out) {
        if (buf.remaining() < LEN_INTERVAL - 1) {
            return -1;
        }
        out.localTs = buf.getLong();
        return LEN_INTERVAL;
    }

    public static int readControlResync(ByteBuffer buf, ControlRecord out) {
        if (buf.remaining() < LEN_CONTROL_RESYNC - 1) {
            return -1;
        }
        out.reason = buf.getInt();
        return LEN_CONTROL_RESYNC;
    }

    public static final class MboAddRecord {
        public long key;
        public int fp;
        public byte side;
        public int price;
        public int size;
        public long exchTs;
        public long seq;
    }

    public static final class MboReplaceRecord {
        public long key;
        public int fp;
        public byte side;
        public int price;
        public int size;
        public long exchTs;
        public long seq;
    }

    public static final class MboCancelRecord {
        public long key;
        public int fp;
        public long exchTs;
        public long seq;
    }

    public static final class MboDepthRecord {
        public byte side;
        public int price;
        public int size;
        public long exchTs;
        public long seq;
    }

    public static final class TradeRecord {
        public int price;
        public int size;
        public boolean isBidAggressor;
        public long exchTs;
        public long localTs;
    }

    public static final class IntervalRecord {
        public long localTs;
    }

    public static final class ControlRecord {
        public int reason;
    }
}
