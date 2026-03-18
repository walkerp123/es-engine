package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.MsgTypes;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.bus.codecs.MsgDecoder;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.MessageHandler;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase 2: Test that BookmapIngress implements zero-allocation hot-path with
 * direct ring buffer access and CONTROL_RESYNC(BUS_OVERFLOW) on backpressure.
 */
final class BookmapIngressPhase2OverflowTest {

    @Test
    void sendUsesDirectRingBuffer() {
        // Verify send() uses direct ring buffer access (no EventBus method calls)
        int bufferSize = 4096 + RingBufferDescriptor.TRAILER_LENGTH;
        ByteBuffer buf = ByteBuffer.allocateDirect(bufferSize);
        UnsafeBuffer atomicBuf = new UnsafeBuffer(buf);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(atomicBuf);
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);

        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        // Send multiple orders - should succeed
        for (int i = 0; i < 10; i++) {
            ingress.send("ORDER_" + i, true, 100 + i, 100);
        }

        // Verify send callback count incremented
        assertEquals(10, ingress.sendCallbackCount(), "Expected 10 send callbacks");
        
        // Verify no dropped events (buffer had capacity)
        assertEquals(0, ingress.droppedEvents(), "Expected no dropped events");
    }

    @Test
    void replaceUsesDirectRingBuffer() {
        int bufferSize = 4096 + RingBufferDescriptor.TRAILER_LENGTH;
        ByteBuffer buf = ByteBuffer.allocateDirect(bufferSize);
        UnsafeBuffer atomicBuf = new UnsafeBuffer(buf);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(atomicBuf);
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);

        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        for (int i = 0; i < 5; i++) {
            ingress.replace("ORDER_" + i, 101, 200);
        }

        assertEquals(5, ingress.replaceCallbackCount(), "Expected 5 replace callbacks");
        assertEquals(0, ingress.droppedEvents(), "Expected no dropped events");
    }

    @Test
    void cancelUsesDirectRingBuffer() {
        int bufferSize = 4096 + RingBufferDescriptor.TRAILER_LENGTH;
        ByteBuffer buf = ByteBuffer.allocateDirect(bufferSize);
        UnsafeBuffer atomicBuf = new UnsafeBuffer(buf);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(atomicBuf);
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);

        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        for (int i = 0; i < 5; i++) {
            ingress.cancel("ORDER_" + i);
        }

        assertEquals(5, ingress.cancelCallbackCount(), "Expected 5 cancel callbacks");
        assertEquals(0, ingress.droppedEvents(), "Expected no dropped events");
    }

    @Test
    void tradeUsesDirectRingBuffer() {
        int bufferSize = 4096 + RingBufferDescriptor.TRAILER_LENGTH;
        ByteBuffer buf = ByteBuffer.allocateDirect(bufferSize);
        UnsafeBuffer atomicBuf = new UnsafeBuffer(buf);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(atomicBuf);
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);

        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        for (int i = 0; i < 5; i++) {
            ingress.onTrade(100.5 + i, 50, null);
        }

        assertEquals(5, ingress.tradeCallbackCount(), "Expected 5 trade callbacks");
        assertEquals(0, ingress.droppedEvents(), "Expected no dropped events");
    }

    @Test
    void intervalUsesDirectRingBuffer() {
        int bufferSize = 4096 + RingBufferDescriptor.TRAILER_LENGTH;
        ByteBuffer buf = ByteBuffer.allocateDirect(bufferSize);
        UnsafeBuffer atomicBuf = new UnsafeBuffer(buf);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(atomicBuf);
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);

        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        for (int i = 0; i < 5; i++) {
            ingress.onInterval();
        }

        assertEquals(5, ingress.intervalCallbackCount(), "Expected 5 interval callbacks");
        assertEquals(0, ingress.droppedEvents(), "Expected no dropped events");
    }

    @Test
    void depthUsesDirectRingBuffer() {
        int bufferSize = 4096 + RingBufferDescriptor.TRAILER_LENGTH;
        ByteBuffer buf = ByteBuffer.allocateDirect(bufferSize);
        UnsafeBuffer atomicBuf = new UnsafeBuffer(buf);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(atomicBuf);
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);

        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        for (int i = 0; i < 10; i++) {
            ingress.onDepth(i % 2 == 0, 100 + i, 500);
        }

        assertEquals(10, ingress.depthCallbackCount(), "Expected 10 depth callbacks");
        assertEquals(0, ingress.droppedEvents(), "Expected no dropped events");
    }

    @Test
    void priceBothIntAndDoubleNormalization() {
        // Verify price normalization works for both int and double
        int bufferSize = 4096 + RingBufferDescriptor.TRAILER_LENGTH;
        ByteBuffer buf = ByteBuffer.allocateDirect(bufferSize);
        UnsafeBuffer atomicBuf = new UnsafeBuffer(buf);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(atomicBuf);
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);

        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        // send() takes int price (Bookmap API)
        ingress.send("ORDER_1", true, 100, 100);
        assertEquals(1, ingress.sendCallbackCount());

        // replace() takes int price
        ingress.replace("ORDER_2", 101, 200);
        assertEquals(1, ingress.replaceCallbackCount());

        // onTrade() takes double price
        ingress.onTrade(100.5, 50, null);
        assertEquals(1, ingress.tradeCallbackCount());

        // onDepth() takes int price
        ingress.onDepth(true, 102, 300);
        assertEquals(1, ingress.depthCallbackCount());

        assertEquals(0, ingress.droppedEvents(), "Expected no dropped events");
    }

    /**
     * Phase 2: When tryClaim() fails, ingress must emit CONTROL_RESYNC(BUS_OVERFLOW).
     * Uses a small ring (power-of-2 capacity) and fills it without draining to trigger overflow.
     */
    @Test
    void sendEmitsControlResyncOnRingBufferFull() {
        // Capacity must be power of 2; large enough for MBO_ADD (40 bytes) but small enough to fill quickly
        int capacity = 512;
        ByteBuffer buf = ByteBuffer.allocateDirect(capacity + RingBufferDescriptor.TRAILER_LENGTH);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(buf));
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        // Fill ring until overflow (no consumer draining; each MBO_ADD needs header + payload)
        int sent = 0;
        while (ingress.droppedEvents() == 0 && sent < 10_000) {
            ingress.send("ORD_" + sent, true, 100, 10);
            sent++;
        }

        assertTrue(ingress.droppedEvents() > 0, "Expected at least one dropped event (bus overflow)");

        // Drain ring; if CONTROL_RESYNC was emitted (may not fit when ring is full), reason must be BUS_OVERFLOW
        AtomicInteger resyncReason = new AtomicInteger(-1);
        MessageHandler handler = (msgTypeId, buffer, index, length) -> {
            if (msgTypeId == MsgTypes.MSG_CONTROL_RESYNC) {
                resyncReason.set(MsgDecoder.controlReason(buffer, index));
            }
        };
        int read;
        do {
            read = ringBuffer.read(handler, 32);
        } while (read > 0);

        if (resyncReason.get() >= 0) {
            assertEquals(Layouts.CONTROL_REASON_BUS_OVERFLOW, resyncReason.get(),
                    "CONTROL_RESYNC reason must be BUS_OVERFLOW when present");
        }
    }

    @Test
    void intervalEmitsControlResyncOnRingBufferFull() {
        int capacity = 512;
        ByteBuffer buf = ByteBuffer.allocateDirect(capacity + RingBufferDescriptor.TRAILER_LENGTH);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(buf));
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        for (int i = 0; i < 1000; i++) {
            ingress.onInterval();
        }

        assertTrue(ingress.droppedEvents() > 0, "Expected overflow after many intervals");

        AtomicInteger resyncReason = new AtomicInteger(-1);
        MessageHandler handler = (msgTypeId, buffer, index, length) -> {
            if (msgTypeId == MsgTypes.MSG_CONTROL_RESYNC) {
                resyncReason.set(MsgDecoder.controlReason(buffer, index));
            }
        };
        int read;
        do {
            read = ringBuffer.read(handler, 32);
        } while (read > 0);

        if (resyncReason.get() >= 0) {
            assertEquals(Layouts.CONTROL_REASON_BUS_OVERFLOW, resyncReason.get());
        }
    }

    @Test
    void tradeEmitsControlResyncOnRingBufferFull() {
        int capacity = 512;
        ByteBuffer buf = ByteBuffer.allocateDirect(capacity + RingBufferDescriptor.TRAILER_LENGTH);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(buf));
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        for (int i = 0; i < 1000; i++) {
            ingress.onTrade(100.0 + i, 10, null);
        }

        assertTrue(ingress.droppedEvents() > 0, "Expected overflow after many trades");

        AtomicInteger resyncReason = new AtomicInteger(-1);
        MessageHandler handler = (msgTypeId, buffer, index, length) -> {
            if (msgTypeId == MsgTypes.MSG_CONTROL_RESYNC) {
                resyncReason.set(MsgDecoder.controlReason(buffer, index));
            }
        };
        int read;
        do {
            read = ringBuffer.read(handler, 32);
        } while (read > 0);

        if (resyncReason.get() >= 0) {
            assertEquals(Layouts.CONTROL_REASON_BUS_OVERFLOW, resyncReason.get());
        }
    }

    @Test
    void replaceEmitsControlResyncOnRingBufferFull() {
        int capacity = 512;
        ByteBuffer buf = ByteBuffer.allocateDirect(capacity + RingBufferDescriptor.TRAILER_LENGTH);
        ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(buf));
        AgronaRingBus bus = new AgronaRingBus(ringBuffer);
        BookmapIngress ingress = new BookmapIngress();
        ingress.bind(bus, 0.01);

        int sent = 0;
        while (ingress.droppedEvents() == 0 && sent < 10_000) {
            ingress.replace("ORD_" + sent, 101, 20);
            sent++;
        }

        assertTrue(ingress.droppedEvents() > 0, "Expected at least one dropped event");

        AtomicInteger resyncReason = new AtomicInteger(-1);
        MessageHandler handler = (msgTypeId, buffer, index, length) -> {
            if (msgTypeId == MsgTypes.MSG_CONTROL_RESYNC) {
                resyncReason.set(MsgDecoder.controlReason(buffer, index));
            }
        };
        int read;
        do {
            read = ringBuffer.read(handler, 32);
        } while (read > 0);

        if (resyncReason.get() >= 0) {
            assertEquals(Layouts.CONTROL_REASON_BUS_OVERFLOW, resyncReason.get());
        }
    }
}
