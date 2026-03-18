package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.bus.EventBus;
import com.asd.v12_2.core.bus.MsgTypes;
import com.asd.v12_2.core.bus.codecs.HotPathEventEncoder;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.id.IdKeyCodec;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import org.agrona.concurrent.AtomicBuffer;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import velox.api.layer1.data.TradeInfo;
import velox.api.layer1.simplified.DepthDataListener;
import velox.api.layer1.simplified.IntervalListener;
import velox.api.layer1.simplified.Intervals;
import velox.api.layer1.simplified.MarketByOrderDepthDataListener;
import velox.api.layer1.simplified.TradeDataListener;

import java.util.function.LongSupplier;

/**
 * Ingestion plane (v12.2.2): Bookmap API → ManyToOneRingBuffer via HotPathEventEncoder.
 * <p>
 * Listens to Bookmap (MBO send/replace/cancel, depth, trade, interval). On each callback:
 * encode event and push to ring buffer. Completely non-blocking; no retry on full buffer.
 * <p>
 * Constraints: zero synchronized blocks; zero object allocations in callbacks; no logging
 * or string formatting in hot path. Prices are already in price-level units from Bookmap.
 * Order IDs converted immediately via IdKeyCodec to key64/fp32; String not stored or passed on.
 */
public final class BookmapIngress implements MarketByOrderDepthDataListener,
        DepthDataListener,
        TradeDataListener,
        IntervalListener {

    private volatile EventBus bus;
    private volatile ManyToOneRingBuffer ringBuffer;
    private volatile boolean halted;
    private volatile long lastTimestampNs;
    private volatile long nextSeq = 1L;
    private volatile long overrideSeq;
    private volatile LongSupplier clock = System::nanoTime;
    private volatile long droppedEvents;
    private volatile int bestBidTick = Integer.MIN_VALUE;
    private volatile int bestAskTick = Integer.MAX_VALUE;
    private volatile int tradeSanityRemaining = 50;
    private volatile boolean tradeSanityWarned;
    private volatile long sendCallbackCount;
    private volatile long replaceCallbackCount;
    private volatile long cancelCallbackCount;
    private volatile long depthCallbackCount;
    private volatile long tradeCallbackCount;
    private volatile long intervalCallbackCount;
    private volatile long timestampCallbackCount;

    /** Optional: signalled when ring is full and CONTROL_RESYNC cannot be emitted. No alloc. */
    private volatile DataIntegrityFsm integrityFsm;

    public BookmapIngress() {
    }

    public void bind(EventBus bus, double tickSize) {
        this.bus = bus;
        if (bus instanceof com.asd.v12_2.core.bus.AgronaRingBus) {
            this.ringBuffer = ((com.asd.v12_2.core.bus.AgronaRingBus) bus).getRingBuffer();
        } else {
            this.ringBuffer = null;
        }
        reset();
    }

    public void setClock(LongSupplier clock) {
        if (clock != null) {
            this.clock = clock;
        }
    }

    /** Optional: when ring is full and we cannot emit CONTROL_RESYNC, this FSM is signalled (onOverflow). */
    public void setIntegrityFsm(DataIntegrityFsm integrityFsm) {
        this.integrityFsm = integrityFsm;
    }

    @Override
    public void send(String orderId, boolean isBid, int price, int size) {
        if (halted) return;
        sendCallbackCount++;
        ManyToOneRingBuffer targetRing = ringBuffer;
        if (targetRing == null) return;

        long orderKey = IdKeyCodec.hashKey(orderId);
        int fingerprint = IdKeyCodec.hashFingerprint(orderId);
        int priceTick = priceToTick(price);
        byte side = (byte) (isBid ? Layouts.SIDE_BID : Layouts.SIDE_ASK);
        long exchTs = lastTimestampNs;
        long seq = nextSequence();

        long claim = targetRing.tryClaim(MsgTypes.MSG_MBO_ADD, Layouts.MBO_ADD_LENGTH);
        if (claim < 0) {
            handleBackpressure(Layouts.MBO_ADD_LENGTH);
            return;
        }
        int index = (int) claim;
        AtomicBuffer buf = targetRing.buffer();
        HotPathEventEncoder.encodeMboAdd(buf, index, orderKey, fingerprint, side, priceTick, size, exchTs, seq);
        targetRing.commit(index);
    }

    @Override
    public void replace(String orderId, int price, int size) {
        if (halted) return;
        replaceCallbackCount++;
        ManyToOneRingBuffer targetRing = ringBuffer;
        if (targetRing == null) return;

        long orderKey = IdKeyCodec.hashKey(orderId);
        int fingerprint = IdKeyCodec.hashFingerprint(orderId);
        int priceTick = priceToTick(price);

        long claim = targetRing.tryClaim(MsgTypes.MSG_MBO_REPLACE, Layouts.MBO_REPLACE_LENGTH);
        if (claim < 0) {
            handleBackpressure(Layouts.MBO_REPLACE_LENGTH);
            return;
        }
        int index = (int) claim;
        AtomicBuffer buf = targetRing.buffer();
        long exchTs = lastTimestampNs;
        long seq = nextSequence();
        HotPathEventEncoder.encodeMboReplace(buf, index, orderKey, fingerprint, Layouts.SIDE_UNKNOWN, priceTick, size, exchTs, seq);
        targetRing.commit(index);
    }

    @Override
    public void cancel(String orderId) {
        if (halted) return;
        cancelCallbackCount++;
        ManyToOneRingBuffer targetRing = ringBuffer;
        if (targetRing == null) return;

        long orderKey = IdKeyCodec.hashKey(orderId);
        int fingerprint = IdKeyCodec.hashFingerprint(orderId);

        long claim = targetRing.tryClaim(MsgTypes.MSG_MBO_CANCEL, Layouts.MBO_CANCEL_LENGTH);
        if (claim < 0) {
            handleBackpressure(Layouts.MBO_CANCEL_LENGTH);
            return;
        }
        int index = (int) claim;
        AtomicBuffer buf = targetRing.buffer();
        long exchTs = lastTimestampNs;
        long seq = nextSequence();
        HotPathEventEncoder.encodeMboCancel(buf, index, orderKey, fingerprint, exchTs, seq);
        targetRing.commit(index);
    }

    @Override
    public void onDepth(boolean isBid, int price, int size) {
        if (halted) return;
        depthCallbackCount++;
        ManyToOneRingBuffer targetRing = ringBuffer;
        if (targetRing == null) return;

        int priceTick = priceToTick(price);
        byte side = (byte) (isBid ? Layouts.SIDE_BID : Layouts.SIDE_ASK);
        updateBest(side, priceTick, size);

        long claim = targetRing.tryClaim(MsgTypes.MSG_MBO_DEPTH, Layouts.MBO_DEPTH_LENGTH);
        if (claim < 0) {
            handleBackpressure(Layouts.MBO_DEPTH_LENGTH);
            return;
        }
        int index = (int) claim;
        AtomicBuffer buf = targetRing.buffer();
        long exchTs = lastTimestampNs;
        long seq = nextSequence();
        buf.putByte(index + Layouts.OFFSET_DEPTH_SIDE, side);
        buf.putInt(index + Layouts.OFFSET_DEPTH_PRICE, priceTick);
        buf.putInt(index + Layouts.OFFSET_DEPTH_SIZE, size);
        buf.putLong(index + Layouts.OFFSET_DEPTH_EXCH_TS, exchTs);
        buf.putLong(index + Layouts.OFFSET_DEPTH_SEQ, seq);
        targetRing.commit(index);
    }

    @Override
    public void onTrade(double price, int size, TradeInfo tradeInfo) {
        if (halted) return;
        tradeCallbackCount++;
        ManyToOneRingBuffer targetRing = ringBuffer;
        if (targetRing == null) return;

        int priceTick = priceToTick(price);
        boolean isBidAggressor = normalizeTradeAggressor(priceTick, tradeInfo);
        long exchTs = lastTimestampNs;
        long localTs = clock.getAsLong();

        long claim = targetRing.tryClaim(MsgTypes.MSG_TRADE, Layouts.TRADE_LENGTH);
        if (claim < 0) {
            handleBackpressure(Layouts.TRADE_LENGTH);
            return;
        }
        int index = (int) claim;
        AtomicBuffer buf = targetRing.buffer();
        sanityCheckTrade(priceTick);
        HotPathEventEncoder.encodeTrade(buf, index, priceTick, size, isBidAggressor, exchTs, localTs);
        targetRing.commit(index);
    }

    @Override
    public void onInterval() {
        if (halted) return;
        intervalCallbackCount++;
        ManyToOneRingBuffer targetRing = ringBuffer;
        if (targetRing == null) return;

        long claim = targetRing.tryClaim(MsgTypes.MSG_INTERVAL, Layouts.INTERVAL_LENGTH);
        if (claim < 0) {
            handleBackpressure(Layouts.INTERVAL_LENGTH);
            return;
        }
        int index = (int) claim;
        long localTs = clock.getAsLong();
        HotPathEventEncoder.encodeInterval(targetRing.buffer(), index, localTs);
        targetRing.commit(index);
    }

    @Override
    public long getInterval() {
        return Intervals.INTERVAL_100_MILLISECONDS;
    }

    public boolean isHalted() {
        return halted;
    }

    public void halt() {
        halted = true;
    }

    public void reset() {
        halted = false;
        lastTimestampNs = 0L;
        nextSeq = 1L;
        overrideSeq = 0L;
        droppedEvents = 0L;
        sendCallbackCount = 0L;
        replaceCallbackCount = 0L;
        cancelCallbackCount = 0L;
        depthCallbackCount = 0L;
        tradeCallbackCount = 0L;
        intervalCallbackCount = 0L;
        timestampCallbackCount = 0L;
        bestBidTick = Integer.MIN_VALUE;
        bestAskTick = Integer.MAX_VALUE;
        tradeSanityRemaining = 50;
        tradeSanityWarned = false;
    }

    public void onTimestamp(long timestampNs) {
        if (!halted) {
            timestampCallbackCount++;
            lastTimestampNs = timestampNs;
        }
    }

    public void setReplayMetadata(long exchTimestampNs, long seq) {
        lastTimestampNs = exchTimestampNs;
        overrideSeq = seq;
    }

    /**
     * Bookmap trade callbacks supply {@code double price} already expressed as
     * price-levels (actual_price&nbsp;/&nbsp;pips), identical to the {@code int price}
     * in depth callbacks.  No division by tickSize needed.
     */
    private int priceToTick(double price) {
        return (int) Math.round(price);
    }

    /**
     * Bookmap MBO/depth callbacks supply {@code int price} already expressed as
     * price-levels (actual_price&nbsp;/&nbsp;pips), so no further division is needed.
     * Dividing again would inflate the internal representation by 1/pips.
     */
    private int priceToTick(int price) {
        return price;
    }

    private void updateBest(byte side, int priceTick, int size) {
        if (side == Layouts.SIDE_BID) {
            if (size > 0) {
                if (priceTick > bestBidTick) bestBidTick = priceTick;
            } else if (priceTick == bestBidTick) {
                bestBidTick = Integer.MIN_VALUE;
            }
        } else if (side == Layouts.SIDE_ASK) {
            if (size > 0) {
                if (priceTick < bestAskTick) bestAskTick = priceTick;
            } else if (priceTick == bestAskTick) {
                bestAskTick = Integer.MAX_VALUE;
            }
        }
    }

    private void sanityCheckTrade(int tradeTick) {
        if (tradeSanityRemaining <= 0 || tradeSanityWarned) return;
        tradeSanityRemaining--;
        int bid = bestBidTick;
        int ask = bestAskTick;
        if (bid == Integer.MIN_VALUE && ask == Integer.MAX_VALUE) return;
        int mid = (bid != Integer.MIN_VALUE && ask != Integer.MAX_VALUE)
                ? (bid + ask) >>> 1
                : (bid != Integer.MIN_VALUE ? bid : ask);
        int diff = Math.abs(tradeTick - mid);
        int spread = (bid != Integer.MIN_VALUE && ask != Integer.MAX_VALUE) ? Math.max(0, ask - bid) : 0;
        int threshold = Math.max(1000, Math.max(spread * 10, 50));
        if (diff > threshold) {
            tradeSanityWarned = true;
        }
    }

    /**
     * Normalize Bookmap aggressor semantics into the core's internal trade flag:
     * {@code true} means buyer-initiated / ask-resting, {@code false} means seller-initiated / bid-resting.
     *
     * Use price-vs-BBO first when the trade is at or beyond the current inside. That makes replay/runtime
     * behavior physically coherent even when callback flags are missing or inconsistent. Only fall back to
     * Bookmap's TradeInfo when the print is ambiguous relative to the current book.
     */
    private boolean normalizeTradeAggressor(int priceTick, TradeInfo tradeInfo) {
        int bid = bestBidTick;
        int ask = bestAskTick;
        boolean hasBid = bid != Integer.MIN_VALUE;
        boolean hasAsk = ask != Integer.MAX_VALUE;

        if (hasBid && hasAsk && bid < ask) {
            if (priceTick <= bid) {
                return false;
            }
            if (priceTick >= ask) {
                return true;
            }
        } else {
            if (hasBid && priceTick < bid) {
                return false;
            }
            if (hasAsk && priceTick > ask) {
                return true;
            }
        }

        // Bookmap's TradeInfo flag means "bid was the aggressor" (seller-initiated).
        // The core runtime expects the internal trade flag to mean buyer-initiated / ask aggressor.
        if (tradeInfo != null) {
            return !tradeInfo.isBidAggressor;
        }

        if (hasBid && hasAsk) {
            int bidDiff = Math.abs(priceTick - bid);
            int askDiff = Math.abs(priceTick - ask);
            if (bidDiff < askDiff) {
                return false;
            }
            if (askDiff < bidDiff) {
                return true;
            }
        }
        return false;
    }

    private long nextSequence() {
        long ov = overrideSeq;
        if (ov > 0) {
            overrideSeq = 0L;
            return ov;
        }
        long s = nextSeq;
        nextSeq = s + 1;
        return s;
    }

    /**
     * Backpressure: non-blocking, no retry. Emit CONTROL_RESYNC(BUS_OVERFLOW) if a slot is available;
     * otherwise signal DataIntegrityFsm (if set) and halt.
     */
    private void handleBackpressure(int requiredLength) {
        ManyToOneRingBuffer targetRing = ringBuffer;
        if (targetRing == null) {
            halted = true;
            droppedEvents++;
            return;
        }
        long claim = targetRing.tryClaim(MsgTypes.MSG_CONTROL_RESYNC, Layouts.CONTROL_RESYNC_LENGTH);
        if (claim >= 0) {
            int index = (int) claim;
            HotPathEventEncoder.encodeControlResync(targetRing.buffer(), index, Layouts.CONTROL_REASON_BUS_OVERFLOW);
            targetRing.commit(index);
        } else {
            DataIntegrityFsm fsm = integrityFsm;
            if (fsm != null) {
                fsm.onOverflow();
            }
            halted = true;
        }
        droppedEvents++;
    }

    public long droppedEvents() {
        return droppedEvents;
    }

    public long sendCallbackCount() { return sendCallbackCount; }
    public long replaceCallbackCount() { return replaceCallbackCount; }
    public long cancelCallbackCount() { return cancelCallbackCount; }
    public long depthCallbackCount() { return depthCallbackCount; }
    public long tradeCallbackCount() { return tradeCallbackCount; }
    public long intervalCallbackCount() { return intervalCallbackCount; }
    public long timestampCallbackCount() { return timestampCallbackCount; }

    @Deprecated
    public long depthSendCount() {
        return sendCallbackCount + replaceCallbackCount + cancelCallbackCount + depthCallbackCount;
    }
}
