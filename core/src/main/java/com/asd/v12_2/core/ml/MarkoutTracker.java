package com.asd.v12_2.core.ml;

/**
 * Tracks rolling markout performance and exposes a simple degradation guardrail.
 */
public final class MarkoutTracker {

    private double[] ring;
    private int windowSize;
    private int index;
    private int count;
    private double sum;

    public MarkoutTracker() {
        this(0);
    }

    public MarkoutTracker(int windowSize) {
        setWindow(windowSize);
    }

    public void setWindow(int windowSize) {
        int size = Math.max(0, windowSize);
        this.windowSize = size;
        this.ring = size > 0 ? new double[size] : null;
        this.index = 0;
        this.count = 0;
        this.sum = 0.0;
    }

    /** Record a new 1s markout sample (ticks). */
    public void recordMarkout1s(double ticks) {
        if (windowSize <= 0) {
            return;
        }
        if (count < windowSize) {
            ring[index] = ticks;
            sum += ticks;
            count++;
        } else {
            sum -= ring[index];
            ring[index] = ticks;
            sum += ticks;
        }
        index++;
        if (index >= windowSize) {
            index = 0;
        }
    }

    /** Returns the rolling average of the 1s markout. */
    public double avg() {
        return count > 0 ? sum / count : 0.0;
    }

    public int sampleCount() {
        return count;
    }

    public int windowSize() {
        return windowSize;
    }

    /**
     * Returns true when performance is degraded below the provided floor.
     * If not enough samples have been seen, the guardrail is considered healthy.
     */
    public boolean isDegraded(double floor) {
        if (windowSize <= 0 || count < windowSize) {
            return false;
        }
        return avg() < floor;
    }

    /** Snapshot class for state persistence across reloads. */
    public static final class Snapshot {
        public final double[] ring;
        public final int index;
        public final int count;
        public final double sum;

        public Snapshot(double[] ring, int index, int count, double sum) {
            this.ring = ring != null ? ring.clone() : null;
            this.index = index;
            this.count = count;
            this.sum = sum;
        }
    }

    /** Create a snapshot of current state for persistence. */
    public Snapshot snapshot() {
        return new Snapshot(ring, index, count, sum);
    }

    /** Restore state from a saved snapshot. */
    public void restore(Snapshot snap) {
        if (snap == null) {
            return;
        }
        if (snap.ring != null && this.ring != null && snap.ring.length == this.ring.length) {
            System.arraycopy(snap.ring, 0, this.ring, 0, this.ring.length);
            this.index = snap.index;
            this.count = snap.count;
            this.sum = snap.sum;
        }
    }
}
