package com.asd.v12_2.benchmarks;

import com.asd.v12_2.core.id.IdKeyCodec;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;

@State(Scope.Thread)
public class IdKeyCodecBenchmark {

    private static final String NUMERIC = "1234567890123";
    private static final String ALPHA = "ABC123x";
    private final IdKeyCodec.OrderKey scratch = new IdKeyCodec.OrderKey();

    @Benchmark
    public IdKeyCodec.OrderKey hashNumeric() {
        IdKeyCodec.hash(NUMERIC, scratch);
        return scratch;
    }

    @Benchmark
    public IdKeyCodec.OrderKey hashAlpha() {
        IdKeyCodec.hash(ALPHA, scratch);
        return scratch;
    }
}
