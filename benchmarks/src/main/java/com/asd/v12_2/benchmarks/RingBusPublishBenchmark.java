package com.asd.v12_2.benchmarks;

import com.asd.v12_2.core.bus.AgronaRingBus;
import com.asd.v12_2.core.bus.codecs.Layouts;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.MessageHandler;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.infra.Blackhole;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class RingBusPublishBenchmark {

    @State(Scope.Thread)
    public static class BenchmarkState {
        private static final int CAPACITY = 16 * 1024 * 1024;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final MessageHandler handler = new MessageHandler() {
            @Override
            public void onMessage(int msgTypeId, MutableDirectBuffer buffer, int index, int length) {
            }
        };
        private final DrainingRingBus bus;
        private final Thread consumer;
        private long key = 1L;
        private int fp = 1;

        public BenchmarkState() {
            ByteBuffer buf = ByteBuffer.allocateDirect(CAPACITY + RingBufferDescriptor.TRAILER_LENGTH);
            ManyToOneRingBuffer ring = new ManyToOneRingBuffer(new org.agrona.concurrent.UnsafeBuffer(buf));
            this.bus = new DrainingRingBus(ring);
            this.consumer = new Thread(this::drainLoop, "ring-consumer");
            this.consumer.setDaemon(true);
            this.consumer.start();
        }

        @Setup
        public void setup() {
        }

        @TearDown
        public void tearDown() throws InterruptedException {
            running.set(false);
            consumer.interrupt();
            consumer.join(500);
        }

        boolean publishAdd() {
            long seq = key;
            boolean ok = bus.mboAdd(key, fp, Layouts.SIDE_BID, 100, 10, 1_000L, seq);
            key++;
            fp++;
            return ok;
        }

        boolean publishReplace() {
            long seq = key;
            boolean ok = bus.mboReplace(key, fp, Layouts.SIDE_BID, 101, 9, 2_000L, seq);
            key++;
            fp++;
            return ok;
        }

        private void drainLoop() {
            while (running.get()) {
                bus.drain(handler, 1024);
            }
        }
    }

    @Benchmark
    public void publishMboAdd(BenchmarkState state, Blackhole blackhole) {
        blackhole.consume(state.publishAdd());
    }

    @Benchmark
    public void publishMboReplace(BenchmarkState state, Blackhole blackhole) {
        blackhole.consume(state.publishReplace());
    }

    private static final class DrainingRingBus extends AgronaRingBus {
        private DrainingRingBus(ManyToOneRingBuffer ringBuffer) {
            super(ringBuffer);
        }

        private int drain(MessageHandler handler, int limit) {
            return ringBuffer.read(handler, limit);
        }
    }
}
