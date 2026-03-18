package com.asd.v12_2.core.telemetry;

public interface TelemetrySink extends AutoCloseable {
    void log(long timestampNs, String event, String detail);

    @Override
    void close();
}
