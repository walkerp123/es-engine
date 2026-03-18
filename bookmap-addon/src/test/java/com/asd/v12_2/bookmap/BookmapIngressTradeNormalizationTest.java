package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.MsgTypes;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.bus.codecs.MsgDecoder;
import org.agrona.concurrent.MessageHandler;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import velox.api.layer1.data.TradeInfo;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Trade price normalization: Bookmap's double trade price is already expressed in
 * price-level units, so ingress must not divide by tick size again.
 */
final class BookmapIngressTradeNormalizationTest {

    @Test
    void tradeUsesBookmapPriceLevelsWithoutRescaling() {
        ManyToOneRingBuffer ring = createRing();
        AgronaRingBus bus = new AgronaRingBus(ring);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.25);

        ingress.onDepth(true, 400, 1);
        ingress.onDepth(false, 401, 1);
        ingress.onTrade(401.0, 1, null);

        AtomicInteger priceTick = new AtomicInteger(Integer.MIN_VALUE);
        ring.read(new MessageHandler() {
            @Override
            public void onMessage(int msgTypeId, org.agrona.MutableDirectBuffer buffer, int index, int length) {
                if (msgTypeId == MsgTypes.MSG_TRADE) {
                    priceTick.set(MsgDecoder.tradePrice(buffer, index));
                }
            }
        }, 32);
        assertEquals(401, priceTick.get());
    }

    @Test
    void tradeUsesIntegralBookmapPriceLevelsDirectly() {
        ManyToOneRingBuffer ring = createRing();
        AgronaRingBus bus = new AgronaRingBus(ring);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.25);

        ingress.onDepth(true, 400, 1);
        ingress.onDepth(false, 401, 1);
        ingress.onTrade(400.0, 1, null);

        AtomicInteger priceTick = new AtomicInteger(Integer.MIN_VALUE);
        ring.read(new MessageHandler() {
            @Override
            public void onMessage(int msgTypeId, org.agrona.MutableDirectBuffer buffer, int index, int length) {
                if (msgTypeId == MsgTypes.MSG_TRADE) {
                    priceTick.set(MsgDecoder.tradePrice(buffer, index));
                }
            }
        }, 32);
        assertEquals(400, priceTick.get());
    }

    @Test
    void tradeInfoBidAggressorIsInvertedAtIngressForInternalBuyerInitiatedFlag() {
        ManyToOneRingBuffer ring = createRing();
        AgronaRingBus bus = new AgronaRingBus(ring);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.25);

        ingress.onDepth(true, 400, 1);
        ingress.onDepth(false, 401, 1);
        ingress.onTrade(400.0, 1, new TradeInfo(false, true));

        AtomicReference<Boolean> internalBuyAggressor = new AtomicReference<>();
        ring.read((msgTypeId, buffer, index, length) -> {
            if (msgTypeId == MsgTypes.MSG_TRADE) {
                internalBuyAggressor.set(MsgDecoder.tradeBidAggressor(buffer, index));
            }
        }, 32);

        assertFalse(internalBuyAggressor.get(),
                "Bookmap bid-aggressor trades are seller-initiated and must not enter the core as buyer-initiated");
    }

    @Test
    void tradeInfoAskAggressorMapsToInternalBuyerInitiatedFlag() {
        ManyToOneRingBuffer ring = createRing();
        AgronaRingBus bus = new AgronaRingBus(ring);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.25);

        ingress.onDepth(true, 400, 1);
        ingress.onDepth(false, 401, 1);
        ingress.onTrade(401.0, 1, new TradeInfo(false, false));

        AtomicReference<Boolean> internalBuyAggressor = new AtomicReference<>();
        ring.read((msgTypeId, buffer, index, length) -> {
            if (msgTypeId == MsgTypes.MSG_TRADE) {
                internalBuyAggressor.set(MsgDecoder.tradeBidAggressor(buffer, index));
            }
        }, 32);

        assertTrue(internalBuyAggressor.get(),
                "Bookmap ask-aggressor trades are buyer-initiated and must enter the core as buyer-initiated");
    }

    @Test
    void tradeAtBidUsesBboToOverrideConflictingTradeInfo() {
        ManyToOneRingBuffer ring = createRing();
        AgronaRingBus bus = new AgronaRingBus(ring);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.25);

        ingress.onDepth(true, 400, 10);
        ingress.onDepth(false, 401, 10);
        ingress.onTrade(400.0, 1, new TradeInfo(false, false));

        AtomicReference<Boolean> internalBuyAggressor = new AtomicReference<>();
        ring.read((msgTypeId, buffer, index, length) -> {
            if (msgTypeId == MsgTypes.MSG_TRADE) {
                internalBuyAggressor.set(MsgDecoder.tradeBidAggressor(buffer, index));
            }
        }, 32);

        assertFalse(internalBuyAggressor.get(),
                "A print at the current bid must normalize to seller-initiated even if TradeInfo disagrees");
    }

    @Test
    void tradeAtAskUsesBboToOverrideConflictingTradeInfo() {
        ManyToOneRingBuffer ring = createRing();
        AgronaRingBus bus = new AgronaRingBus(ring);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.25);

        ingress.onDepth(true, 400, 10);
        ingress.onDepth(false, 401, 10);
        ingress.onTrade(401.0, 1, new TradeInfo(false, true));

        AtomicReference<Boolean> internalBuyAggressor = new AtomicReference<>();
        ring.read((msgTypeId, buffer, index, length) -> {
            if (msgTypeId == MsgTypes.MSG_TRADE) {
                internalBuyAggressor.set(MsgDecoder.tradeBidAggressor(buffer, index));
            }
        }, 32);

        assertTrue(internalBuyAggressor.get(),
                "A print at the current ask must normalize to buyer-initiated even if TradeInfo disagrees");
    }

    private static ManyToOneRingBuffer createRing() {
        int capacity = 4096 + RingBufferDescriptor.TRAILER_LENGTH;
        ByteBuffer buf = ByteBuffer.allocateDirect(capacity);
        return new ManyToOneRingBuffer(new UnsafeBuffer(buf));
    }
}
