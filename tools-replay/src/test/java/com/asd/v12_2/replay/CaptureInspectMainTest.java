package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CaptureInspectMainTest {

    @Test
    void captureCountsMatchExpected() {
        ByteBuffer buf = ByteBuffer.allocate(4096);
        CaptureFormat.writeHeader(buf);
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_STARTUP);
        for (int i = 0; i < 10; i++) {
            CaptureFormat.writeMboAdd(buf, 100L + i, 10 + i, Layouts.SIDE_BID, 100 + i, 1 + i, 1_000L + i, 1L + i);
        }
        for (int i = 0; i < 3; i++) {
            CaptureFormat.writeInterval(buf, 2_000L + i);
        }
        CaptureFormat.writeMboDepth(buf, Layouts.SIDE_BID, 101, 7, 2_500L, 20L);
        for (int i = 0; i < 2; i++) {
            CaptureFormat.writeTrade(buf, 101 + i, 2 + i, true, 3_000L + i, 4_000L + i);
        }
        CaptureFormat.writeControlResync(buf, Layouts.CONTROL_REASON_SHUTDOWN);
        buf.flip();

        int version = CaptureFormat.readHeader(buf);
        assertEquals(CaptureFormat.HEADER_VERSION, version);

        long adds = 0L;
        long replaces = 0L;
        long cancels = 0L;
        long trades = 0L;
        long intervals = 0L;
        long controls = 0L;
        long depths = 0L;
        boolean sawStartup = false;
        boolean sawShutdown = false;

        CaptureFormat.MboAddRecord add = new CaptureFormat.MboAddRecord();
        CaptureFormat.MboReplaceRecord rep = new CaptureFormat.MboReplaceRecord();
        CaptureFormat.MboCancelRecord can = new CaptureFormat.MboCancelRecord();
        CaptureFormat.MboDepthRecord depth = new CaptureFormat.MboDepthRecord();
        CaptureFormat.TradeRecord trade = new CaptureFormat.TradeRecord();
        CaptureFormat.IntervalRecord interval = new CaptureFormat.IntervalRecord();
        CaptureFormat.ControlRecord control = new CaptureFormat.ControlRecord();

        while (buf.hasRemaining()) {
            int type = CaptureFormat.readType(buf);
            if (type < 0) {
                break;
            }
            switch (type) {
                case CaptureFormat.REC_MBO_ADD:
                    CaptureFormat.readMboAdd(buf, add);
                    adds++;
                    break;
                case CaptureFormat.REC_MBO_REPLACE:
                    CaptureFormat.readMboReplace(buf, rep);
                    replaces++;
                    break;
                case CaptureFormat.REC_MBO_CANCEL:
                    CaptureFormat.readMboCancel(buf, can);
                    cancels++;
                    break;
                case CaptureFormat.REC_MBO_DEPTH:
                    CaptureFormat.readMboDepth(buf, depth);
                    depths++;
                    break;
                case CaptureFormat.REC_TRADE:
                    CaptureFormat.readTrade(buf, trade);
                    trades++;
                    break;
                case CaptureFormat.REC_INTERVAL:
                    CaptureFormat.readInterval(buf, interval);
                    intervals++;
                    break;
                case CaptureFormat.REC_CONTROL_RESYNC:
                    CaptureFormat.readControlResync(buf, control);
                    controls++;
                    if (control.reason == Layouts.CONTROL_REASON_STARTUP) {
                        sawStartup = true;
                    } else if (control.reason == Layouts.CONTROL_REASON_SHUTDOWN) {
                        sawShutdown = true;
                    }
                    break;
                default:
                    throw new IllegalStateException("Unexpected record type: " + type);
            }
        }

        assertEquals(10L, adds);
        assertEquals(0L, replaces);
        assertEquals(0L, cancels);
        assertEquals(1L, depths);
        assertEquals(2L, trades);
        assertEquals(3L, intervals);
        assertEquals(2L, controls);
        assertTrue(sawStartup);
        assertTrue(sawShutdown);
    }
}
