package com.asd.v12_2.bookmap;

import java.util.function.LongSupplier;

/** System nano time clock. */
public final class BookmapClock implements LongSupplier {
    @Override
    public long getAsLong() {
        return System.nanoTime();
    }
}
