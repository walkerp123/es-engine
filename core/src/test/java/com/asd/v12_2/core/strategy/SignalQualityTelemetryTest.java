package com.asd.v12_2.core.strategy;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for DecisionTelemetry signal quality tracking (P_dir/P_fill histograms).
 */
final class SignalQualityTelemetryTest {

    @Test
    void pDirHistogramTracksBuckets() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        
        // Record some P_dir values in different buckets
        telemetry.recordPDir(0.05);  // bucket 0 (0.0-0.1)
        telemetry.recordPDir(0.15);  // bucket 1 (0.1-0.2)
        telemetry.recordPDir(0.55);  // bucket 5 (0.5-0.6)
        telemetry.recordPDir(0.55);  // bucket 5 again
        telemetry.recordPDir(0.95);  // bucket 9 (0.9-1.0)
        
        assertEquals(5, telemetry.pDirSampleCount());
        
        long[] hist = telemetry.pDirHistogram();
        assertEquals(1, hist[0]); // 0.05
        assertEquals(1, hist[1]); // 0.15
        assertEquals(0, hist[2]);
        assertEquals(0, hist[3]);
        assertEquals(0, hist[4]);
        assertEquals(2, hist[5]); // 0.55 x 2
        assertEquals(0, hist[6]);
        assertEquals(0, hist[7]);
        assertEquals(0, hist[8]);
        assertEquals(1, hist[9]); // 0.95
    }

    @Test
    void pDirMeanAndStdDevComputed() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        
        telemetry.recordPDir(0.5);
        telemetry.recordPDir(0.5);
        telemetry.recordPDir(0.5);
        
        assertEquals(0.5, telemetry.pDirMean(), 0.001);
        assertEquals(0.0, telemetry.pDirStdDev(), 0.001);
        assertEquals(0.5, telemetry.pDirMin(), 0.001);
        assertEquals(0.5, telemetry.pDirMax(), 0.001);
    }

    @Test
    void pFillHistogramTracksBuckets() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        
        telemetry.recordPFill(0.8);
        telemetry.recordPFill(0.85);
        telemetry.recordPFill(0.9);
        
        assertEquals(3, telemetry.pFillSampleCount());
        
        long[] hist = telemetry.pFillHistogram();
        assertEquals(2, hist[8]); // 0.8, 0.85
        assertEquals(1, hist[9]); // 0.9
    }

    @Test
    void edgeCasesHandled() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        
        // NaN should not be recorded
        telemetry.recordPDir(Double.NaN);
        assertEquals(0, telemetry.pDirSampleCount());
        
        // Out of range should not be recorded
        telemetry.recordPDir(-0.1);
        telemetry.recordPDir(1.1);
        assertEquals(0, telemetry.pDirSampleCount());
        
        // Boundary values should work
        telemetry.recordPDir(0.0);
        telemetry.recordPDir(1.0);
        assertEquals(2, telemetry.pDirSampleCount());
        
        long[] hist = telemetry.pDirHistogram();
        assertEquals(1, hist[0]); // 0.0
        assertEquals(1, hist[9]); // 1.0
    }

    @Test
    void signalQualitySummaryFormatsCorrectly() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        
        // Record some events
        telemetry.onSweepClusterEmitted(2, 0);
        telemetry.onSweepIntoAbsorption();
        telemetry.onFsmArmed();
        telemetry.onFsmValidated();
        telemetry.onGateReject(StrategyContext.DecisionTelemetry.Reason.DIST_CONF_LOW);
        telemetry.onStrictSweepQualified();
        telemetry.onStrictPlaybookNone();
        telemetry.recordPDir(0.7);
        telemetry.recordPFill(0.8);

        String summary = telemetry.signalQualitySummary();
        
        assertTrue(summary.contains("SignalQuality["));
        assertTrue(summary.contains("funnel:"));
        assertTrue(summary.contains("sweep=1"));
        assertTrue(summary.contains("armed=1"));
        assertTrue(summary.contains("rejects: distConf=1"));
        assertTrue(summary.contains("strict:"));
        assertTrue(summary.contains("strictSweepQualified=1"));
        assertTrue(summary.contains("strictPlaybookNone=1"));
        assertTrue(summary.contains("P_dir:"));
        assertTrue(summary.contains("P_fill:"));
    }

    @Test
    void histogramStringsFormatted() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        
        telemetry.recordPDir(0.5);
        telemetry.recordPDir(0.5);
        
        String histStr = telemetry.pDirHistogramString();
        assertTrue(histStr.startsWith("P_dir["));
        assertTrue(histStr.endsWith("]"));
        // Should have 10 buckets separated by |
        assertEquals(9, histStr.chars().filter(c -> c == '|').count());
    }

    @Test
    void meanReturnsNaNWhenNoSamples() {
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        
        assertTrue(Double.isNaN(telemetry.pDirMean()));
        assertTrue(Double.isNaN(telemetry.pFillMean()));
        assertTrue(Double.isNaN(telemetry.pDirStdDev()));
        assertTrue(Double.isNaN(telemetry.pFillStdDev()));
    }
}
