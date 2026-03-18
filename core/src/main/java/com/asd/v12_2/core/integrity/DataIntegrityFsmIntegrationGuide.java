package com.asd.v12_2.core.integrity;

/**
 * Data Integrity FSM Integration Guide - Phase 4
 * 
 * This guide shows how to integrate DataIntegrityFsm and BackpressureHandler
 * into a trading engine, maintaining strict separation from StrategyFsm.
 * 
 * ===== ARCHITECTURE =====
 * 
 * BookmapIngress (Callbacks)
 *    ↓ Events (MBO_ADD, MBO_REPLACE, MBO_CANCEL, TRADE)
 *    ↓
 * ReferenceBook (Order Book Maintenance)
 *    ↓
 * DataIntegrityFsm (Entry Blocking & State Management) ← STRICTLY SEPARATE FROM StrategyFsm
 *    ↓ Signals integrity state
 * StrategyFsm (Trading Decision Logic)
 *    ↓ Uses integrity state for decision gating
 * ExecutionEngine (Order Execution)
 *    ↓
 * BackpressureHandler (Emergency Cleanup)
 *    ↓ Callbacks: cancelAllOrders(), flattenPosition()
 * 
 * ===== KEY INTEGRATION POINTS =====
 * 
 * 1. ANOMALY DETECTION (in ReferenceBook or book processor)
 * 
 *    ```java
 *    // Soft anomaly: orphan cancel
 *    if (orderNotFound) {
 *        integrityFsm.onOrphanUpdate();  // → SUSPECT state (blocks entries)
 *    }
 *    
 *    // Hard anomaly: crossed book threshold exceeded
 *    if (bidPrice >= askPrice && persistentCount > THRESHOLD) {
 *        integrityFsm.onCrossedBook();  // → May transition to DIRTY
 *    }
 *    ```
 * 
 * 2. ENTRY BLOCKING (in trading decision logic)
 * 
 *    ```java
 *    // In StrategyFsm.update() or ExecutionEngine.sendOrder()
 *    if (!integrityFsm.allowsNewEntries()) {
 *        return;  // Block new entries in SUSPECT, DIRTY, RESYNC states
 *    }
 *    
 *    // Book maintenance continues regardless
 *    if (integrityFsm.allowsBookMaintenance()) {
 *        updateBook(event);  // Always proceeds
 *    }
 *    ```
 * 
 * 3. BACKPRESSURE HANDLING (in ring buffer claim failure path)
 * 
 *    ```java
 *    // In AgronaRingBus or similar
 *    try {
 *        int index = ringBuffer.tryClaim(eventSize);
 *    } catch (InsufficientCapacityException e) {
 *        backpressureHandler.onRingBufferOverflow(
 *            ringBuffer.availableSpace(),
 *            eventSize,
 *            System.nanoTime()
 *        );
 *        // → Transitions to DIRTY, initiates order cancellation/flattening, begins RESYNC
 *    }
 *    ```
 * 
 * 4. RECOVERY MONITORING (in interval/heartbeat handler)
 * 
 *    ```java
 *    // On each interval event
 *    integrityFsm.onInterval(nowNs);
 *    
 *    // In BackpressureHandler loop
 *    if (backpressureHandler.canRecoverFromBackpressure(nowNs, 5)) {
 *        backpressureHandler.reset();
 *    }
 *    ```
 * 
 * ===== STATE TRANSITIONS =====
 * 
 * OK → SUSPECT (on soft anomaly like orphan update)
 *      ↓
 *      └─ SUSPECT blocks new entries via allowsNewEntries() == false
 *      └─ Book maintenance continues
 *      └─ After N clean intervals or timeout → OK (with holdoff)
 * 
 * OK/SUSPECT → DIRTY (on hard anomaly: ring overflow, persistent crossed book)
 *      ↓
 *      └─ New entries blocked
 *      └─ Backpressure rule: buffer full → DIRTY, then cancel/flatten all orders, then RESYNC
 *      └─ BackpressureHandler order: 1. onOverflow() → DIRTY  2. cancelAllOrders()  3. flattenPosition()  4. beginResync()
 * 
 * DIRTY → RESYNC (after cancel/flatten, initiated by BackpressureHandler or Engine)
 *      ↓
 *      └─ New entries blocked
 *      └─ Book maintenance continues
 *      └─ System rebuilds consistent state
 *      └─ After N clean intervals → OK (with holdoff)
 * 
 * ===== EXAMPLE IMPLEMENTATIONS =====
 */
public final class DataIntegrityFsmIntegrationGuide {
    private DataIntegrityFsmIntegrationGuide() {}

    /**
     * Example 1: Detecting and reporting soft anomalies
     */
    public static class SoftAnomalyExample {
        private final DataIntegrityFsm integrityFsm = new DataIntegrityFsm();
        
        public void processMboCancel(long orderKey, int fp) {
            // Simulate looking up order in book
            boolean found = false; // Assume not found
            
            if (!found) {
                // SOFT anomaly: orphan cancel
                integrityFsm.onOrphanUpdate();
                
                // After this call, integrityFsm.allowsNewEntries() returns false
                // But book maintenance continues normally
            }
        }
    }

    /**
     * Example 2: Enforcing entry blocking in SUSPECT state
     */
    public static class EntryBlockingExample {
        private final DataIntegrityFsm integrityFsm = new DataIntegrityFsm();
        
        public boolean shouldPlaceOrder() {
            // Critical check: respect integrity state
            if (!integrityFsm.allowsNewEntries()) {
                // State is SUSPECT, DIRTY, RESYNC, or in holdoff
                // Block new entries but continue reading book updates
                return false;
            }
            
            // In OK state, no holdoff: proceed with trading decision
            return true;
        }
        
        public void updateBook(int price, int size) {
            // Book maintenance proceeds regardless of integrity state
            // This ensures consistent order book image even during anomalies
            if (integrityFsm.allowsBookMaintenance()) {
                // Always true: maintain book consistency
            }
        }
    }

    /**
     * Example 3: Handling ring buffer overflow with backpressure
     */
    public static class BackpressureExample {
        private final DataIntegrityFsm integrityFsm = new DataIntegrityFsm();
        private final BackpressureHandler backpressureHandler;
        
        public BackpressureExample() {
            this.backpressureHandler = new BackpressureHandler(
                integrityFsm,
                reason -> {
                    System.out.println("Canceling all orders: " + reason);
                    // Implement actual order cancellation
                    return true;
                },
                reason -> {
                    System.out.println("Flattening position: " + reason);
                    // Implement actual position flattening
                    return true;
                }
            );
        }
        
        public void onRingBufferFull(int availableSpace, int requiredSpace) {
            // Called when ring buffer claim fails
            backpressureHandler.onRingBufferOverflow(
                availableSpace,
                requiredSpace,
                System.nanoTime()
            );
            
            // After this call:
            // 1. integrityFsm is in DIRTY state
            // 2. integrityFsm is in RESYNC state
            // 3. All orders have been canceled
            // 4. Position has been flattened
            // 5. New entries are blocked (allowsNewEntries() == false)
        }
    }

    /**
     * Example 4: Monitoring recovery progress
     */
    public static class RecoveryMonitoringExample {
        private final DataIntegrityFsm integrityFsm = new DataIntegrityFsm();
        private final BackpressureHandler backpressureHandler;
        
        public RecoveryMonitoringExample() {
            this.backpressureHandler = new BackpressureHandler(integrityFsm);
        }
        
        public void onInterval(long nowNs) {
            // Normal state transitions
            integrityFsm.onInterval(nowNs);
            
            // Check backpressure recovery
            int minCleanIntervalsRequired = 5;
            if (backpressureHandler.canRecoverFromBackpressure(nowNs, minCleanIntervalsRequired)) {
                backpressureHandler.reset();
                System.out.println("Backpressure recovered");
            }
            
            // Log state for monitoring
            System.out.println("Integrity FSM state: " + integrityFsm.state());
            System.out.println("Backpressure active: " + backpressureHandler.isBackpressureActive());
            System.out.println("Entries allowed: " + integrityFsm.allowsNewEntries());
        }
    }

    /**
     * Example 5: Classification of anomalies
     */
    public static class AnomalyClassificationExample {
        
        public void demonstrateAnomalyTypes() {
            // SOFT anomalies (budget-limited, transition SUSPECT→DIRTY after budget exhaustion)
            boolean softOrphan = !DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.ORPHAN_UPDATE);
            assert !softOrphan; // Should be true (soft = allows budget)
            
            boolean softCrossed = !DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.CROSSED_BOOK);
            assert !softCrossed; // Should be true
            
            // HARD anomalies (immediate DIRTY, no budget consumption)
            boolean hardOverflow = DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.OVERFLOW);
            assert !hardOverflow; // Should be false (hard = immediate DIRTY)
            
            boolean hardNegative = DataIntegrityFsm.isSoftAnomaly(DataIntegrityFsm.Reason.NEGATIVE_SIZE);
            assert !hardNegative; // Should be false
        }
    }
}
