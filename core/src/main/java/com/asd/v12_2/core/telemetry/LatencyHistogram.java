package com.asd.v12_2.core.telemetry;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * A zero-allocation, lock-free (mostly) histogram for tracking latency
 * distribution.
 * Uses fixed buckets for powers of 10 nanoseconds.
 */
public final class LatencyHistogram {

    // Buckets:
    // 0: < 100ns
    // 1: < 1us
    // 2: < 10us
    // 3: < 100us
    // 4: < 1ms
    // 5: < 10ms
    // 6: < 100ms
    // 7: >= 100ms
    private static final long[] BOUNDS = {
            100L,
            1_000L,
            10_000L,
            100_000L,
            1_000_000L,
            10_000_000L,
            100_000_000L
    };

    private final AtomicLongArray explicitBuckets = new AtomicLongArray(BOUNDS.length + 1);
    private final AtomicLongArray totalCount = new AtomicLongArray(1);
    private final AtomicLongArray maxValue = new AtomicLongArray(1);

    private final String name;

    public LatencyHistogram(String name) {
        this.name = name;
    }

    public void record(long durationNs) {
        int bucketIndex = getBucketIndex(durationNs);
        explicitBuckets.incrementAndGet(bucketIndex);
        totalCount.incrementAndGet(0);

        long currentMax = maxValue.get(0);
        if (durationNs > currentMax) {
            // Loose "max" tracking, eventual consistency is fine
            maxValue.lazySet(0, durationNs);
        }
    }

    private int getBucketIndex(long durationNs) {
        for (int i = 0; i < BOUNDS.length; i++) {
            if (durationNs < BOUNDS[i]) {
                return i;
            }
        }
        return BOUNDS.length;
    }

    public void reset() {
        for (int i = 0; i < explicitBuckets.length(); i++) {
            explicitBuckets.set(i, 0);
        }
        totalCount.set(0, 0);
        maxValue.set(0, 0);
    }

    /**
     * Approximate percentile in nanoseconds using bucket interpolation.
     */
    public long percentile(double pct) {
        long total = totalCount.get(0);
        if (total == 0) {
            return 0L;
        }
        long target = (long) Math.ceil(pct * total);
        long cumulative = 0L;
        for (int i = 0; i < explicitBuckets.length(); i++) {
            cumulative += explicitBuckets.get(i);
            if (cumulative >= target) {
                if (i == 0) {
                    return 100L;
                } else if (i - 1 < BOUNDS.length) {
                    return BOUNDS[i - 1];
                } else {
                    return BOUNDS[BOUNDS.length - 1];
                }
            }
        }
        return maxValue.get(0);
    }

    @Override
    public String toString() {
        long count = totalCount.get(0);
        long max = maxValue.get(0);
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("Hist[%s] count=%d max=%dns\n", name, count, max));

        if (count == 0)
            return sb.toString();

        for (int i = 0; i < explicitBuckets.length(); i++) {
            long val = explicitBuckets.get(i);
            if (val > 0) {
                String label;
                if (i == 0)
                    label = "<100ns";
                else if (i == BOUNDS.length)
                    label = ">=100ms";
                else
                    label = "<" + formatNs(BOUNDS[i]);

                sb.append(String.format("  %10s: %d\n", label, val));
            }
        }
        return sb.toString();
    }

    private String formatNs(long ns) {
        if (ns >= 1_000_000)
            return (ns / 1_000_000) + "ms";
        if (ns >= 1_000)
            return (ns / 1_000) + "us";
        return ns + "ns";
    }
}
