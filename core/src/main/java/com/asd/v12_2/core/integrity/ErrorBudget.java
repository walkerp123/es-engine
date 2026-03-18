package com.asd.v12_2.core.integrity;

/**
 * Anomaly budget with soft/hard classification for tracking data integrity issues.
 * Soft anomalies consume budget tokens; hard anomalies trigger immediate state transitions.
 */
public final class ErrorBudget {

    /**
     * Classification of anomaly severity per v12.2 spec.
     * SOFT: Minor issues that consume budget tokens (orphan updates, minor jitter)
     * HARD: Critical issues that trigger immediate DIRTY transition (overflow, negative size)
     */
    public enum AnomalyType {
        SOFT,
        HARD
    }

    private final int initialBudget;
    private int remaining;
    private long softAnomalyCount;
    private long hardAnomalyCount;
    private long totalConsumed;

    ErrorBudget(int initialBudget) {
        this.initialBudget = initialBudget;
        this.remaining = initialBudget;
    }

    /**
     * Consume a unit for a soft anomaly. Returns true if SUSPECT is allowed, false if budget exhausted.
     */
    boolean consume() {
        return consume(AnomalyType.SOFT);
    }

    /**
     * Consume a unit with explicit anomaly type classification.
     * Soft anomalies decrement the budget; hard anomalies always exhaust it.
     * @param type The anomaly severity classification
     * @return true if SUSPECT is allowed, false if budget exhausted (triggers DIRTY)
     */
    boolean consume(AnomalyType type) {
        totalConsumed++;
        if (type == AnomalyType.HARD) {
            hardAnomalyCount++;
            remaining = -1; // Immediately exhaust budget
            return false;
        }
        softAnomalyCount++;
        remaining--;
        return remaining >= 0;
    }

    /**
     * Record a hard anomaly without consuming budget (for counting purposes only).
     * Use when the anomaly triggers immediate state transition outside budget logic.
     */
    void recordHardAnomaly() {
        hardAnomalyCount++;
        totalConsumed++;
    }

    void reset() {
        remaining = initialBudget;
    }

    /**
     * Full reset including counters (for testing or session restart).
     */
    void resetAll() {
        remaining = initialBudget;
        softAnomalyCount = 0;
        hardAnomalyCount = 0;
        totalConsumed = 0;
    }

    // Observability getters
    int remaining() {
        return remaining;
    }

    int initialBudget() {
        return initialBudget;
    }

    long softAnomalyCount() {
        return softAnomalyCount;
    }

    long hardAnomalyCount() {
        return hardAnomalyCount;
    }

    long totalConsumed() {
        return totalConsumed;
    }

    boolean isExhausted() {
        return remaining < 0;
    }
}
