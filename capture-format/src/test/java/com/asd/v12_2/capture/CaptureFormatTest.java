package com.asd.v12_2.capture;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CaptureFormatTest {

    @Test
    void roundTripAllRecordTypes() {
        ByteBuffer buf = ByteBuffer.allocate(1024);
        assertTrue(CaptureFormat.writeHeader(buf));
        assertTrue(CaptureFormat.writeMboAdd(buf, 11L, 7, (byte) 1, 101, 5, 1_000L, 10L));
        assertTrue(CaptureFormat.writeMboReplace(buf, 11L, 7, (byte) 0, 102, 3, 2_000L, 11L));
        assertTrue(CaptureFormat.writeMboCancel(buf, 11L, 7, 3_000L, 12L));
        assertTrue(CaptureFormat.writeTrade(buf, 105, 2, true, 4_000L, 5_000L));
        assertTrue(CaptureFormat.writeInterval(buf, 6_000L));
        assertTrue(CaptureFormat.writeControlResync(buf, 42));
        buf.flip();

        int version = CaptureFormat.readHeader(buf);
        assertEquals(CaptureFormat.HEADER_VERSION, version);

        CaptureFormat.MboAddRecord add = new CaptureFormat.MboAddRecord();
        CaptureFormat.MboReplaceRecord rep = new CaptureFormat.MboReplaceRecord();
        CaptureFormat.MboCancelRecord can = new CaptureFormat.MboCancelRecord();
        CaptureFormat.TradeRecord trade = new CaptureFormat.TradeRecord();
        CaptureFormat.IntervalRecord interval = new CaptureFormat.IntervalRecord();
        CaptureFormat.ControlRecord control = new CaptureFormat.ControlRecord();

        assertEquals(CaptureFormat.REC_MBO_ADD, CaptureFormat.readType(buf));
        assertEquals(CaptureFormat.LEN_MBO_ADD, CaptureFormat.readMboAdd(buf, add));
        assertEquals(11L, add.key);
        assertEquals(7, add.fp);
        assertEquals(101, add.price);
        assertEquals(5, add.size);
        assertEquals(1_000L, add.exchTs);
        assertEquals(10L, add.seq);

        assertEquals(CaptureFormat.REC_MBO_REPLACE, CaptureFormat.readType(buf));
        assertEquals(CaptureFormat.LEN_MBO_REPLACE, CaptureFormat.readMboReplace(buf, rep));
        assertEquals(11L, rep.key);
        assertEquals(7, rep.fp);
        assertEquals(102, rep.price);
        assertEquals(3, rep.size);
        assertEquals(2_000L, rep.exchTs);
        assertEquals(11L, rep.seq);

        assertEquals(CaptureFormat.REC_MBO_CANCEL, CaptureFormat.readType(buf));
        assertEquals(CaptureFormat.LEN_MBO_CANCEL, CaptureFormat.readMboCancel(buf, can));
        assertEquals(11L, can.key);
        assertEquals(7, can.fp);
        assertEquals(3_000L, can.exchTs);
        assertEquals(12L, can.seq);

        assertEquals(CaptureFormat.REC_TRADE, CaptureFormat.readType(buf));
        assertEquals(CaptureFormat.LEN_TRADE, CaptureFormat.readTrade(buf, trade));
        assertEquals(105, trade.price);
        assertEquals(2, trade.size);
        assertTrue(trade.isBidAggressor);
        assertEquals(4_000L, trade.exchTs);
        assertEquals(5_000L, trade.localTs);

        assertEquals(CaptureFormat.REC_INTERVAL, CaptureFormat.readType(buf));
        assertEquals(CaptureFormat.LEN_INTERVAL, CaptureFormat.readInterval(buf, interval));
        assertEquals(6_000L, interval.localTs);

        assertEquals(CaptureFormat.REC_CONTROL_RESYNC, CaptureFormat.readType(buf));
        assertEquals(CaptureFormat.LEN_CONTROL_RESYNC, CaptureFormat.readControlResync(buf, control));
        assertEquals(42, control.reason);
    }
}
