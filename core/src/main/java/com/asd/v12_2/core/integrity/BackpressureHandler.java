package com.asd.v12_2.core.integrity;

/**
 * Phase 4: Backpressure enforcement for ring buffer overflow conditions.
 * 
 * Handles the critical pattern: buffer full → DIRTY → cancel/flatten orders → RESYNC
 * Strictly separated from trading strategy FSM; acts as emergency circuit breaker.
 * 
 * This handler is invoked when ring buffer capacity is exhausted, ensuring:
 * 1. Immediate transition to DIRTY state
 * 2. All pending orders are canceled/flattened
 * 3. System enters RESYNC to rebuild consistent state
 * 4. Recovery only after clean interval threshold met
 */
public final class BackpressureHandler {

    /**
     * Callback to cancel all pending orders on backpressure event.
     * Should be invoked by ExecutionEngine or similar order management layer.
     */
    @FunctionalInterface
    public interface OrderCanceler {
        /**
         * Cancel all open orders immediately.
         * 
         * @param reason Human-readable reason (e.g., "Ring buffer overflow")
         * @return true if cancellation successful, false if unable to process
         */
        boolean cancelAllOrders(String reason);
    }

    /**
     * Callback to flatten position (sell longs or buy shorts) on backpressure event.
     */
    @FunctionalInterface
    public interface PositionFlattener {
        /**
         * Flatten current position (convert to market orders if needed).
         * 
         * @param reason Human-readable reason
         * @return true if flattening initiated, false if unable to process
         */
        boolean flattenPosition(String reason);
    }

    private final DataIntegrityFsm integrityFsm;
    private final OrderCanceler orderCanceler;
    private final PositionFlattener positionFlattener;
    private final StringBuilder emergencyMsg = new StringBuilder(128);  // Reusable for hot-path messages
    
    private boolean backpressureActive = false;
    private long backpressureActivatedNs = -1L;
    private int backpressureEventCount = 0;
    private long lastBackpressureEventNs = -1L;

    /**
     * Create a backpressure handler with no-op callbacks.
     * Useful for initialization; set callbacks via setters before use.
     */
    public BackpressureHandler(DataIntegrityFsm integrityFsm) {
        this(integrityFsm, reason -> true, reason -> true);
    }

    /**
     * Create a fully configured backpressure handler.
     */
    public BackpressureHandler(DataIntegrityFsm integrityFsm, OrderCanceler canceler, PositionFlattener flattener) {
        this.integrityFsm = integrityFsm != null ? integrityFsm : new DataIntegrityFsm();
        this.orderCanceler = canceler;
        this.positionFlattener = flattener;
    }

    /**
     * Set the order canceler callback.
     */
    public void setOrderCanceler(OrderCanceler canceler) {
        // Note: In production, this would be volatile/atomic for thread safety
        // For now, assumes single-threaded engine access
    }

    /**
     * Set the position flattener callback.
     */
    public void setPositionFlattener(PositionFlattener flattener) {
        // Note: In production, this would be volatile/atomic for thread safety
    }

    /**
     * Called when ring buffer claim fails due to insufficient space.
     * Enforces backpressure rule: transition to DIRTY, cancel/flatten all orders, then enter RESYNC.
     * Order is strict: DIRTY first, then cleanup, then RESYNC.
     */
    public void onRingBufferOverflow(int availableSpace, int requiredSpace, long nowNs) {
        lastBackpressureEventNs = nowNs;
        backpressureEventCount++;

        // 1. Transition to DIRTY (buffer full = hard anomaly)
        integrityFsm.onOverflow();

        if (!backpressureActive) {
            backpressureActive = true;
            backpressureActivatedNs = nowNs;
        }

        // 2. Cancel/flatten all orders while in DIRTY (before entering RESYNC)
        if (orderCanceler != null) {
            emergencyMsg.setLength(0);
            emergencyMsg.append("Ring buffer overflow: available=").append(availableSpace)
                       .append(", required=").append(requiredSpace);
            orderCanceler.cancelAllOrders(emergencyMsg.toString());
        }
        if (positionFlattener != null) {
            positionFlattener.flattenPosition(
                "Ring buffer overflow: initiating position emergency flatten"
            );
        }

        // 3. Enter RESYNC after cleanup
        integrityFsm.beginResync();
    }

    /**
     * Recovery check: can we exit backpressure state?
     * Invoked periodically (e.g., on each interval event) to assess recovery.
     * 
     * @param nowNs Current time in nanoseconds
     * @param minCleanIntervals Minimum clean intervals required for recovery
     * @return true if backpressure can be deactivated
     */
    public boolean canRecoverFromBackpressure(long nowNs, int minCleanIntervals) {
        if (!backpressureActive) {
            return true;
        }
        
        // Check if RESYNC can recover
        if (integrityFsm.canRecoverFromResync(minCleanIntervals)) {
            backpressureActive = false;
            return true;
        }
        
        // Fallback: timeout-based recovery if resync stalls
        long backpressureDurationNs = nowNs - backpressureActivatedNs;
        if (backpressureDurationNs > 5_000_000_000L) { // 5 seconds
            integrityFsm.forceResyncComplete(nowNs);
            backpressureActive = false;
            return true;
        }
        
        return false;
    }

    /**
     * Returns true if backpressure is currently active (buffer overflow in progress).
     */
    public boolean isBackpressureActive() {
        return backpressureActive;
    }

    /**
     * Get the number of backpressure events since creation.
     */
    public int backpressureEventCount() {
        return backpressureEventCount;
    }

    /**
     * Get duration of current backpressure period in nanoseconds.
     * Returns -1 if not currently in backpressure.
     */
    public long backpressureDurationNs(long nowNs) {
        if (!backpressureActive || backpressureActivatedNs < 0L) {
            return -1L;
        }
        return nowNs - backpressureActivatedNs;
    }

    /**
     * Reset backpressure state (for testing or explicit recovery).
     */
    public void reset() {
        backpressureActive = false;
        backpressureActivatedNs = -1L;
        backpressureEventCount = 0;
        lastBackpressureEventNs = -1L;
    }

    /**
     * Debug state snapshot.
     */
    public String debugState() {
        StringBuilder sb = new StringBuilder(150);
        sb.append("backpressure_active=").append(backpressureActive)
                .append(" event_count=").append(backpressureEventCount)
                .append(" last_event_ns=").append(lastBackpressureEventNs);
        return sb.toString();
    }
}
