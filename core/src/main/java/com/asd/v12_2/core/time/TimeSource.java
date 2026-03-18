package com.asd.v12_2.core.time;

import java.util.function.LongSupplier;

public interface TimeSource {

    long nowLocalNs();

    long nowSessionNs();

    static TimeSource of(LongSupplier local, LongSupplier session) {
        LongSupplier resolvedLocal = local != null ? local : System::nanoTime;
        LongSupplier resolvedSession = session != null ? session : resolvedLocal;
        return new TimeSource() {
            @Override
            public long nowLocalNs() {
                return resolvedLocal.getAsLong();
            }

            @Override
            public long nowSessionNs() {
                return resolvedSession.getAsLong();
            }
        };
    }
}
