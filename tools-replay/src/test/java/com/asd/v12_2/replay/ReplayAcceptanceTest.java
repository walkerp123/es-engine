package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReplayAcceptanceTest {

    @Test
    void syntheticReplayHasZeroDrift() {
        ByteBuffer buf = ByteBuffer.allocate(256);
        CaptureFormat.writeHeader(buf);
        CaptureFormat.writeMboAdd(buf, 1L, 1, Layouts.SIDE_BID, 100, 10, 1_000L, 1L);
        CaptureFormat.writeMboAdd(buf, 2L, 2, Layouts.SIDE_ASK, 101, 5, 1_100L, 2L);
        CaptureFormat.writeMboDepth(buf, Layouts.SIDE_BID, 100, 12, 1_150L, 3L);
        CaptureFormat.writeInterval(buf, 1_000L);
        CaptureFormat.writeTrade(buf, 101, 5, true, 1_200L, 2_000L);
        CaptureFormat.writeMboCancel(buf, 1L, 1, 1_300L, 4L);
        buf.flip();

        int version = CaptureFormat.readHeader(buf);
        assertEquals(CaptureFormat.HEADER_VERSION, version);

        ReferenceBook refBook = new ReferenceBook();
        OrderBookMboWindow book = new OrderBookMboWindow();

        CaptureFormat.MboAddRecord add = new CaptureFormat.MboAddRecord();
        CaptureFormat.MboCancelRecord can = new CaptureFormat.MboCancelRecord();
        CaptureFormat.MboDepthRecord depth = new CaptureFormat.MboDepthRecord();
        CaptureFormat.TradeRecord trade = new CaptureFormat.TradeRecord();
        CaptureFormat.IntervalRecord interval = new CaptureFormat.IntervalRecord();

        long maxBidDrift = 0L;
        long maxAskDrift = 0L;

        while (buf.hasRemaining()) {
            int type = CaptureFormat.readType(buf);
            if (type < 0) {
                break;
            }
            switch (type) {
                case CaptureFormat.REC_MBO_ADD:
                    CaptureFormat.readMboAdd(buf, add);
                    book.onOrder(add.key, add.fp, add.price, add.size, add.side == Layouts.SIDE_BID);
                    refBook.onMboAdd(add.key, add.fp, add.side, add.price, add.size);
                    break;
                case CaptureFormat.REC_TRADE:
                    CaptureFormat.readTrade(buf, trade);
                    book.onTrade(trade.price, trade.size, trade.isBidAggressor);
                    refBook.onTrade(trade.price, trade.size, trade.isBidAggressor);
                    break;
                case CaptureFormat.REC_INTERVAL:
                    CaptureFormat.readInterval(buf, interval);
                    book.onIntervalTick();
                    break;
                case CaptureFormat.REC_MBO_CANCEL:
                    CaptureFormat.readMboCancel(buf, can);
                    book.onCancel(can.key, can.fp);
                    refBook.onMboCancel(can.key, can.fp);
                    break;
                case CaptureFormat.REC_MBO_DEPTH:
                    CaptureFormat.readMboDepth(buf, depth);
                    break;
                default:
                    throw new IllegalStateException("Unexpected type: " + type);
            }
            int bookBid = book.bestBid();
            int bookAsk = book.bestAsk();
            int refBid = refBook.bestBid();
            int refAsk = refBook.bestAsk();
            if (bookBid != Integer.MIN_VALUE && refBid != Integer.MIN_VALUE) {
                maxBidDrift = Math.max(maxBidDrift, Math.abs(bookBid - refBid));
            }
            if (bookAsk != Integer.MAX_VALUE && refAsk != Integer.MAX_VALUE) {
                maxAskDrift = Math.max(maxAskDrift, Math.abs(bookAsk - refAsk));
            }
        }

        assertEquals(0L, maxBidDrift);
        assertEquals(0L, maxAskDrift);
    }
}
