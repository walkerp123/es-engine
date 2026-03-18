package com.asd.v12_2.core.integrity;

/**
 * Tracks invariant violations (crossed books, mismatches) across events.
 */
final class Invariants {

    private int crossedCount;
    private int mismatchCount;

    void recordCrossed() {
        crossedCount++;
    }

    boolean crossedExceeded() {
        return crossedCount > 2;
    }

    void resetCrossed() {
        crossedCount = 0;
    }

    void startMismatch() {
        mismatchCount = 1;
    }

    int incrementMismatch() {
        mismatchCount++;
        return mismatchCount;
    }

    boolean incrementMismatchAndExceeded(int threshold) {
        mismatchCount++;
        return mismatchCount >= threshold;
    }

    void resetMismatch() {
        mismatchCount = 0;
    }

    int crossedCount() {
        return crossedCount;
    }

    int mismatchCount() {
        return mismatchCount;
    }
}
