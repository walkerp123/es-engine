package com.asd.v12_2.benchmarks;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.MsgTypes;
import com.asd.v12_2.core.bus.codecs.HotPathEventEncoder;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.id.IdKeyCodec;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.ml.OnlineLogReg;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

/**
 * Phase 8 JMH benchmarks: nanosecond latency and allocation profile of zero-GC hot path components.
 * <p>
 * Run all Phase 8 benchmarks (average time, ns):
 *   ./gradlew :benchmarks:jmh -- -bm avgt -tu ns -f 1 -wi 3 -i 5 ".*EngineHotPathBenchmark.*"
 * Run with GC profiler (allocation profile):
 *   ./gradlew :benchmarks:jmh -- -prof gc -f 1 -wi 2 -i 3 ".*EngineHotPathBenchmark.*"
 * Optional: add PrintAssembly (requires -XX:+UnlockDiagnosticVMOptions; very verbose):
 *   ./gradlew :benchmarks:jmh -- -jvmArgs "-XX:+UnlockDiagnosticVMOptions -XX:+PrintAssembly" -f 1 ".*EngineHotPathBenchmark.ringBus.*"
 */
@BenchmarkMode({Mode.AverageTime, Mode.SampleTime})
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(value = 1)
public class EngineHotPathBenchmark {

    private static final int RING_CAPACITY_BYTES = 4 * 1024 * 1024;
    private static final int MBO_ADD_LENGTH = Layouts.MBO_ADD_LENGTH;
    private static final int FEATURE_DIM = 32;
    private static final int ORDER_ID_LEN = 20;
    private static final int TRADE_PRICE_TICK = 50_000;
    private static final int PREPOP_ORDERS = 500;

    // --- Ring bus state (tryClaim + encode MBO_ADD + commit) ---
    private ManyToOneRingBuffer ring;
    private org.agrona.concurrent.AtomicBuffer ringBuf;
    private long mboKey;
    private int mboFp;
    private byte mboSide;
    private int mboPrice;
    private int mboSize;
    private long mboExchTs;
    private long mboSeq;
    private int ringDrainCount;

    // --- MBO book state (apply TRADE to pre-populated level) ---
    private OrderBookMboWindow book;
    private int tradeSize;

    // --- OnlineLogReg state (predict) ---
    private OnlineLogReg logReg;
    private double[] features;

    // --- IdKeyCodec state (hash 20-char orderId to key64 + fp32) ---
    private String orderId20;

    @Setup(Level.Trial)
    public void setupTrial() {
        mboKey = 123456789012345L;
        mboFp = 0x1234_5678;
        mboSide = Layouts.SIDE_BID;
        mboPrice = 450000;
        mboSize = 10;
        mboExchTs = 1_000_000_000L;
        mboSeq = 1L;
        tradeSize = 1;
        ringDrainCount = 0;
    }

    @Setup(Level.Iteration)
    public void setupIteration() {
        ByteBuffer bb = ByteBuffer.allocateDirect(RING_CAPACITY_BYTES + RingBufferDescriptor.TRAILER_LENGTH);
        ring = new ManyToOneRingBuffer(new UnsafeBuffer(bb));
        ringBuf = ring.buffer();

        DataIntegrityFsm integrity = new DataIntegrityFsm(15, 10);
        book = new OrderBookMboWindow(50, integrity, true);
        for (int i = 0; i < PREPOP_ORDERS; i++) {
            long key = 1000L + i;
            int fp = 100 + i;
            book.onOrder(key, fp, TRADE_PRICE_TICK, 10, true);
        }

        logReg = new OnlineLogReg(FEATURE_DIM, 0.01, 0.0, 0.0);
        features = new double[FEATURE_DIM];
        for (int i = 0; i < FEATURE_DIM; i++) {
            features[i] = (i + 1) * 0.01;
        }

        StringBuilder sb = new StringBuilder(ORDER_ID_LEN);
        for (int i = 0; i < ORDER_ID_LEN; i++) {
            sb.append((char) ('A' + (i % 26)));
        }
        orderId20 = sb.toString();
    }

    @TearDown(Level.Iteration)
    public void tearDownIteration() {
        ring = null;
        ringBuf = null;
        book = null;
        logReg = null;
        features = null;
        orderId20 = null;
    }

    /**
     * Agrona ring bus: tryClaim(MBO_ADD) + encode primitives + commit.
     * Drains one message every 1024 iterations to avoid full buffer.
     */
    @Benchmark
    public void ringBusMboAddClaimEncodeCommit(Blackhole bh) {
        long claim = ring.tryClaim(MsgTypes.MSG_MBO_ADD, MBO_ADD_LENGTH);
        if (claim >= 0) {
            int index = (int) claim;
            HotPathEventEncoder.encodeMboAdd(ringBuf, index, mboKey, mboFp, mboSide, mboPrice, mboSize, mboExchTs, mboSeq);
            ring.commit(index);
            bh.consume(index);
            if (++ringDrainCount >= 1024) {
                ringDrainCount = 0;
                ring.read((msgTypeId, buffer, idx, length) -> {}, 256);
            }
        } else {
            bh.consume(claim);
        }
    }

    /**
     * MBO book: apply a TRADE event (FIFO decrement at pre-populated bid level).
     */
    @Benchmark
    public void mboBookApplyTrade(Blackhole bh) {
        int remaining = book.onTrade(TRADE_PRICE_TICK, tradeSize, false);
        bh.consume(remaining);
    }

    /**
     * OnlineLogReg: predict(double[] features).
     */
    @Benchmark
    public void onlineLogRegPredict(Blackhole bh) {
        double p = logReg.predict(features);
        bh.consume(p);
    }

    /**
     * IdKeyCodec: hash 20-character orderId to key64 + fp32 (96-bit).
     */
    @Benchmark
    public void idKeyCodecHash20Char(Blackhole bh) {
        long key64 = IdKeyCodec.hashKey(orderId20);
        int fp32 = IdKeyCodec.hashFingerprint(orderId20);
        bh.consume(key64);
        bh.consume(fp32);
    }
}
