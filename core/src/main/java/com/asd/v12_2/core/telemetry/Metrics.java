package com.asd.v12_2.core.telemetry;

/**
 * Snapshot of engine-level integrity/backpressure/latency metrics captured during replay.
 */
public final class Metrics {
    public final long suspectCount;
    public final long dirtyCount;
    public final long resyncCount;
    public final long haltCount;
    public final long overflowCount;
    public final long controlResyncCount;
    public final long maxTimestampDriftNs;
    public final long consumerP50Micros;
    public final long consumerP99Micros;
    public final long consumerP999Micros;

    public Metrics(long suspectCount, long dirtyCount, long resyncCount, long haltCount, long overflowCount,
                   long controlResyncCount, long maxTimestampDriftNs, long consumerP50Micros, long consumerP99Micros,
                   long consumerP999Micros) {
        this.suspectCount = suspectCount;
        this.dirtyCount = dirtyCount;
        this.resyncCount = resyncCount;
        this.haltCount = haltCount;
        this.overflowCount = overflowCount;
        this.controlResyncCount = controlResyncCount;
        this.maxTimestampDriftNs = maxTimestampDriftNs;
        this.consumerP50Micros = consumerP50Micros;
        this.consumerP99Micros = consumerP99Micros;
        this.consumerP999Micros = consumerP999Micros;
    }
}
