package com.asd.v12_2.benchmarks;

import com.asd.v12_2.core.id.IdKeyCodec;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.infra.Blackhole;

import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class IdKeyCodecHashBenchmark {

    @State(Scope.Thread)
    public static class BenchmarkState {
        private final String[] samples = {
                "1234567890",
                "ABC-001-XYZ",
                "Z9Y8X7W6V5",
                "ORD-2024-12-31-0001",
                "998877665544332211",
                "A1B2C3D4E5F6",
                "BM-TEST-ORDER-42",
                "4294967295"
        };
        private int idx;
        private final IdKeyCodec.OrderKey scratch = new IdKeyCodec.OrderKey();

        String nextId() {
            String value = samples[idx];
            idx = (idx + 1) % samples.length;
            return value;
        }
    }

    @Benchmark
    public void hashOrderId(BenchmarkState state, Blackhole blackhole) {
        IdKeyCodec.hash(state.nextId(), state.scratch);
        blackhole.consume(state.scratch.key);
        blackhole.consume(state.scratch.fingerprint);
    }
}
