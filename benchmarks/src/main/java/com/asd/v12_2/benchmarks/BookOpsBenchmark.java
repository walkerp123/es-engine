package com.asd.v12_2.benchmarks;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.infra.Blackhole;

import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class BookOpsBenchmark {

    @State(Scope.Thread)
    public static class BenchmarkState {
        private static final int ORDER_COUNT = 1024;
        private final long[] keys = new long[ORDER_COUNT];
        private final int[] fps = new int[ORDER_COUNT];
        private final int[] prices = new int[ORDER_COUNT];
        private final boolean[] bids = new boolean[ORDER_COUNT];
        private OrderBookMboWindow book;
        private int idx;
        private long nextKey = 10_000L;

        @Setup(Level.Iteration)
        public void setup() {
            book = new OrderBookMboWindow();
            for (int i = 0; i < ORDER_COUNT; i++) {
                long key = i + 1;
                int fp = i + 10;
                boolean isBid = (i & 1) == 0;
                int price = isBid ? 100 + (i % 10) : 101 + (i % 10);
                keys[i] = key;
                fps[i] = fp;
                prices[i] = price;
                bids[i] = isBid;
                book.onOrder(key, fp, price, 10, isBid);
            }
            idx = 0;
        }

        int nextIndex() {
            int value = idx;
            idx = (idx + 1) % ORDER_COUNT;
            return value;
        }

        long nextSyntheticKey() {
            return nextKey++;
        }
    }

    @Benchmark
    public void onOrder(BenchmarkState state, Blackhole blackhole) {
        int i = state.nextIndex();
        long key = state.keys[i];
        int fp = state.fps[i];
        int price = state.prices[i] + (i % 2);
        boolean isBid = state.bids[i];
        blackhole.consume(state.book.onOrder(key, fp, price, 10, isBid));
    }

    @Benchmark
    public void replace(BenchmarkState state, Blackhole blackhole) {
        int i = state.nextIndex();
        long key = state.keys[i];
        int fp = state.fps[i];
        int price = state.prices[i];
        byte side = state.bids[i] ? Layouts.SIDE_BID : Layouts.SIDE_ASK;
        blackhole.consume(state.book.replace(key, fp, price, 9, side));
    }

    @Benchmark
    public void cancel(BenchmarkState state, Blackhole blackhole) {
        int i = state.nextIndex();
        long key = state.keys[i];
        int fp = state.fps[i];
        boolean cancelled = state.book.onCancel(key, fp);
        if (cancelled) {
            state.book.onOrder(key, fp, state.prices[i], 10, state.bids[i]);
        }
        blackhole.consume(cancelled);
    }

    @Benchmark
    public void trade(BenchmarkState state, Blackhole blackhole) {
        int price = 101;
        int remaining = state.book.onTrade(price, 1, true);
        blackhole.consume(remaining);
        if (remaining > 0) {
            long key = state.nextSyntheticKey();
            state.book.onOrder(key, 999, price, remaining, false);
        }
    }
}
