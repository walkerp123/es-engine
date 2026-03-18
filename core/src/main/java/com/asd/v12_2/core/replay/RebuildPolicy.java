package com.asd.v12_2.core.replay;

/**
 * Configuration for replay snapshot/bootstrap rebuild (v12.2-BL Option A).
 * Used when no true snapshot callback exists; engine rebuilds book from depth deltas.
 */
public final class RebuildPolicy {

    /** Bootstrap window in milliseconds (collect depth for this long). */
    public final long bootstrapMs;
    /** Minimum depth events to collect before validating (0 = use time only). */
    public final int bootstrapMinEvents;
    /** Holdoff in ms after rebuild before transitioning RESYNC → OK. */
    public final long resyncHoldoffMs;
    /** Max retries if validation fails (extend bootstrap and retry). */
    public final int maxBootstrapRetries;

    /** Default bootstrap: 500 ms. */
    public static final long DEFAULT_BOOTSTRAP_MS = 500L;
    /** Default min events: 0 (time-based only). */
    public static final int DEFAULT_BOOTSTRAP_MIN_EVENTS = 0;
    /** Default holdoff: 200 ms (align with DataIntegrityFsm HOLDOFF). */
    public static final long DEFAULT_RESYNC_HOLDOFF_MS = 200L;
    public static final int DEFAULT_MAX_BOOTSTRAP_RETRIES = 2;

    public RebuildPolicy(long bootstrapMs, int bootstrapMinEvents, long resyncHoldoffMs, int maxBootstrapRetries) {
        this.bootstrapMs = Math.max(1L, bootstrapMs);
        this.bootstrapMinEvents = Math.max(0, bootstrapMinEvents);
        this.resyncHoldoffMs = Math.max(0L, resyncHoldoffMs);
        this.maxBootstrapRetries = Math.max(0, maxBootstrapRetries);
    }

    public static RebuildPolicy defaults() {
        return new RebuildPolicy(
                DEFAULT_BOOTSTRAP_MS,
                DEFAULT_BOOTSTRAP_MIN_EVENTS,
                DEFAULT_RESYNC_HOLDOFF_MS,
                DEFAULT_MAX_BOOTSTRAP_RETRIES);
    }

    public long bootstrapNs() {
        return bootstrapMs * 1_000_000L;
    }

    public long resyncHoldoffNs() {
        return resyncHoldoffMs * 1_000_000L;
    }
}
