package com.asd.v12_2.core.integrity;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for ErrorBudget soft/hard anomaly tracking (v12.2 spec compliance).
 */
final class ErrorBudgetTest {

    @Test
    void softAnomaliesConsumeTokens() {
        ErrorBudget budget = new ErrorBudget(3);
        
        assertTrue(budget.consume(ErrorBudget.AnomalyType.SOFT));
        assertEquals(1, budget.softAnomalyCount());
        assertEquals(0, budget.hardAnomalyCount());
        assertEquals(2, budget.remaining());
        
        assertTrue(budget.consume(ErrorBudget.AnomalyType.SOFT));
        assertEquals(2, budget.softAnomalyCount());
        assertEquals(1, budget.remaining());
        
        assertTrue(budget.consume(ErrorBudget.AnomalyType.SOFT));
        assertEquals(3, budget.softAnomalyCount());
        assertEquals(0, budget.remaining());
        
        // Budget exhausted - next consume returns false
        assertFalse(budget.consume(ErrorBudget.AnomalyType.SOFT));
        assertEquals(4, budget.softAnomalyCount());
        assertTrue(budget.isExhausted());
    }

    @Test
    void hardAnomaliesExhaustImmediately() {
        ErrorBudget budget = new ErrorBudget(10);
        
        assertFalse(budget.consume(ErrorBudget.AnomalyType.HARD));
        assertEquals(0, budget.softAnomalyCount());
        assertEquals(1, budget.hardAnomalyCount());
        assertTrue(budget.isExhausted());
        assertEquals(-1, budget.remaining());
    }

    @Test
    void recordHardAnomalyOnlyCountsDoesNotExhaust() {
        ErrorBudget budget = new ErrorBudget(3);
        
        budget.recordHardAnomaly();
        assertEquals(1, budget.hardAnomalyCount());
        assertEquals(1, budget.totalConsumed());
        assertEquals(3, budget.remaining()); // Not exhausted
        assertFalse(budget.isExhausted());
    }

    @Test
    void resetRestoresBudgetButKeepsCounters() {
        ErrorBudget budget = new ErrorBudget(2);
        
        budget.consume(ErrorBudget.AnomalyType.SOFT);
        budget.consume(ErrorBudget.AnomalyType.SOFT);
        assertEquals(0, budget.remaining());
        
        budget.reset();
        assertEquals(2, budget.remaining());
        assertEquals(2, budget.softAnomalyCount()); // Counters preserved
    }

    @Test
    void resetAllClearsCounters() {
        ErrorBudget budget = new ErrorBudget(2);
        
        budget.consume(ErrorBudget.AnomalyType.SOFT);
        budget.recordHardAnomaly();
        
        budget.resetAll();
        assertEquals(2, budget.remaining());
        assertEquals(0, budget.softAnomalyCount());
        assertEquals(0, budget.hardAnomalyCount());
        assertEquals(0, budget.totalConsumed());
    }

    @Test
    void defaultConsumeIsSoft() {
        ErrorBudget budget = new ErrorBudget(2);
        
        assertTrue(budget.consume()); // Default to SOFT
        assertEquals(1, budget.softAnomalyCount());
        assertEquals(0, budget.hardAnomalyCount());
    }
}
