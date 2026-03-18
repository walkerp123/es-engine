package com.asd.v12_2.benchmarks;

import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.MsgTypes;
import com.asd.v12_2.core.bus.codecs.Layouts;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;
import org.openjdk.jmh.annotations.*;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

@State(Scope.Thread)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class RingBufferBenchmark {

    private AgronaRingBus bus;
    private ManyToOneRingBuffer ringBuffer;

    @Setup
    public void setup() {
        ByteBuffer byteBuffer = ByteBuffer.allocateDirect(1024 * 1024 + RingBufferDescriptor.TRAILER_LENGTH);
        UnsafeBuffer buffer = new UnsafeBuffer(byteBuffer);
        ringBuffer = new ManyToOneRingBuffer(buffer);
        bus = new AgronaRingBus(ringBuffer, () -> {
        });
    }

    @Benchmark
    public void testSend() {
        bus.mboAdd(12345L, 1, Layouts.SIDE_BID, 450000, 10, 0L, 0L);
        // We need to consume it to avoid full buffer
        ringBuffer.read((msgTypeId, buffer, index, length) -> {
        }, 1);
    }
}
