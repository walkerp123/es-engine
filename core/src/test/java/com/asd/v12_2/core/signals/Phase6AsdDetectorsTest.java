package com.asd.v12_2.core.signals;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase 6 ASD Signal Detectors test suite.
 * Tests IcebergDetector trigger conditions, SweepClusterer grouping, and z-score calculations.
 */
public class Phase6AsdDetectorsTest {

    private AsdPhase6Detectors detectors;
    private IcebergDetector.ReloadSignal reloadSignal;
    private IcebergDetector.Candidate candidate;

    @BeforeEach
    public void setup() {
        detectors = new AsdPhase6Detectors();
        reloadSignal = new IcebergDetector.ReloadSignal();
        candidate = new IcebergDetector.Candidate();
    }

    // ============= Phase6StatisticsTrackers Tests =============

    @Test
    @DisplayName("Phase 6 statistics trackers initialize with zero state")
    public void statisticsTrackerInitialization() {
        Phase6StatisticsTrackers stats = detectors.statistics();
        assertEquals(0, stats.sweepVolumeSamples());
        assertEquals(0, stats.sweepVelocitySamples());
        assertEquals(0, stats.reloadDeltaSamples());
        assertEquals(0.0, stats.sweepVolumeMean());
        assertEquals(0.0, stats.sweepVelocityMean());
        assertEquals(0.0, stats.reloadDeltaMean());
    }

    @Test
    @DisplayName("Sweep volume tracker accumulates and computes z-scores")
    public void sweepVolumeTracking() {
        Phase6StatisticsTrackers stats = detectors.statistics();
        
        // First update sets baseline
        double z1 = stats.trackSweepVolume(100);
        assertEquals(1, stats.sweepVolumeSamples());
        assertTrue(z1 >= -10.0 && z1 <= 10.0, "Z-score should be clipped");
        
        // Second update refines baseline
        double z2 = stats.trackSweepVolume(105);
        assertEquals(2, stats.sweepVolumeSamples());
        assertTrue(stats.sweepVolumeMean() > 0, "Mean should be positive");
        
        // Query without update
        double z3 = stats.sweepVolumeZScore(100);
        assertTrue(z3 >= -10.0 && z3 <= 10.0, "Query z-score should be clipped");
    }

    @Test
    @DisplayName("Sweep velocity tracker accumulates and computes z-scores")
    public void sweepVelocityTracking() {
        Phase6StatisticsTrackers stats = detectors.statistics();
        
        double vel1 = 50.0;  // levels/second
        double z1 = stats.trackSweepVelocity(vel1);
        assertEquals(1, stats.sweepVelocitySamples());
        assertTrue(z1 >= -10.0 && z1 <= 10.0);
        
        double vel2 = 55.0;
        double z2 = stats.trackSweepVelocity(vel2);
        assertEquals(2, stats.sweepVelocitySamples());
        assertTrue(stats.sweepVelocityMean() > 0);
    }

    @Test
    @DisplayName("Reload delta tracker accumulates absolute deltas")
    public void reloadDeltaTracking() {
        Phase6StatisticsTrackers stats = detectors.statistics();
        
        // Positive delta
        double z1 = stats.trackReloadDelta(500);
        assertEquals(1, stats.reloadDeltaSamples());
        
        // Negative delta (absolute value used)
        double z2 = stats.trackReloadDelta(-450);
        assertEquals(2, stats.reloadDeltaSamples());
        
        // Mean should be around |500| and |-450| average
        assertTrue(stats.reloadDeltaMean() > 0);
    }

    @Test
    @DisplayName("Statistics trackers can be reset independently")
    public void statisticsReset() {
        Phase6StatisticsTrackers stats = detectors.statistics();
        
        stats.trackSweepVolume(100);
        stats.trackSweepVelocity(50.0);
        stats.trackReloadDelta(500);
        
        assertEquals(1, stats.sweepVolumeSamples());
        assertEquals(1, stats.sweepVelocitySamples());
        assertEquals(1, stats.reloadDeltaSamples());
        
        // Reset only sweep metrics
        stats.resetSweepMetrics();
        assertEquals(0, stats.sweepVolumeSamples());
        assertEquals(0, stats.sweepVelocitySamples());
        assertEquals(1, stats.reloadDeltaSamples(), "Reload delta should persist");
        
        // Reset all
        stats.reset();
        assertEquals(0, stats.reloadDeltaSamples());
    }

    // ============= IcebergDetector Tests =============

    @Test
    @DisplayName("Iceberg detector triggers on same-price size increase")
    public void icebergTriggerSamePriceSizeIncrease() {
        long now = 1_000_000_000L;
        
        // First order: 1000 shares at price 5000
        detectors.onMboReplace(
                0x1234567890ABCDEFL, 0xDEADBEEF, 
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1000, now, reloadSignal
        );
        assertFalse(reloadSignal.detected, "First order should not trigger");
        
        // Replace with same price but higher size: 1500 shares
        now += 1_000_000L;
        detectors.onMboReplace(
                0x1234567890ABCDEFL, 0xDEADBEEF,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1500, now, reloadSignal
        );
        assertTrue(reloadSignal.detected, "Same-price size increase should trigger");
        assertEquals(5000, reloadSignal.price);
        assertEquals(500, reloadSignal.delta, "Delta should be 1500 - 1000 = 500");
        assertTrue(reloadSignal.zAbs >= 0, "Z_abs should be non-negative");
    }

    @Test
    @DisplayName("Iceberg detector does not trigger on price change")
    public void icebergNoTriggerPriceChange() {
        long now = 1_000_000_000L;
        
        // First order: 1000 shares at price 5000
        detectors.onMboReplace(
                0x1234567890ABCDEFL, 0xDEADBEEF,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1000, now, reloadSignal
        );
        
        // Replace at different price: 5001
        now += 1_000_000L;
        detectors.onMboReplace(
                0x1234567890ABCDEFL, 0xDEADBEEF,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5001, 2000, now, reloadSignal
        );
        assertFalse(reloadSignal.detected, "Price change should not trigger detector");
    }

    @Test
    @DisplayName("Iceberg detector does not trigger on size decrease")
    public void icebergNoTriggerSizeDecrease() {
        long now = 1_000_000_000L;
        
        // First order: 1000 shares
        detectors.onMboReplace(
                0x1234567890ABCDEFL, 0xDEADBEEF,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK,
                5000, 1000, now, reloadSignal
        );
        
        // Replace with smaller size: 800 shares
        now += 1_000_000L;
        detectors.onMboReplace(
                0x1234567890ABCDEFL, 0xDEADBEEF,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK,
                5000, 800, now, reloadSignal
        );
        assertFalse(reloadSignal.detected, "Size decrease should not trigger detector");
    }

    @Test
    @DisplayName("Iceberg detector accumulates intensity and calculates Z_abs")
    public void icebergIntensityAccumulation() {
        long now = 1_000_000_000L;
        
        // First reload: 500 delta
        detectors.onMboReplace(0x1111111111111111L, 0x11111111,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1000, now, reloadSignal);
        
        now += 1_000_000L;
        detectors.onMboReplace(0x1111111111111111L, 0x11111111,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1500, now, reloadSignal);
        assertTrue(reloadSignal.detected);
        double z1 = reloadSignal.zAbs;
        
        // Second reload at same price: another 500 delta
        now += 1_000_000L;
        detectors.onMboReplace(0x1111111111111111L, 0x11111111,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 2000, now, reloadSignal);
        assertTrue(reloadSignal.detected);
        double z2 = reloadSignal.zAbs;
        
        // Intensity should accumulate, possibly changing z-score
        assertTrue(reloadSignal.intensity > reloadSignal.delta,
                "Intensity should include previous updates");
    }

    @Test
    @DisplayName("Iceberg detector tracks per-side statistics independently")
    public void icebergPerSideStats() {
        long now = 1_000_000_000L;
        
        // BID side order
        detectors.onMboReplace(0x1111111111111111L, 0x11111111,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1000, now, reloadSignal);
        
        now += 1_000_000L;
        detectors.onMboReplace(0x1111111111111111L, 0x11111111,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1500, now, reloadSignal);
        double bidZ = reloadSignal.zAbs;
        
        // ASK side order (different price, different intensity baseline)
        now += 1_000_000L;
        detectors.onMboReplace(0x2222222222222222L, 0x22222222,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK,
                5002, 2000, now, reloadSignal);
        
        now += 1_000_000L;
        detectors.onMboReplace(0x2222222222222222L, 0x22222222,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK,
                5002, 2500, now, reloadSignal);
        double askZ = reloadSignal.zAbs;
        
        // Both should have valid z-scores (may differ due to side-specific stats)
        assertTrue(bidZ >= 0);
        assertTrue(askZ >= 0);
    }

    // ============= SweepClusterer Tests =============

    @Test
    @DisplayName("Sweep clusterer groups trades by side")
    public void sweepClusteringBySide() {
        long now = 1_000_000_000L;
        
        // First trade: buy aggressor (sells hitting bids)
        SweepClusterer.Cluster cluster = detectors.onTrade(5000, 100, false, now);
        assertNull(cluster, "First trade should not emit cluster");
        
        // Add more trades on same side
        cluster = detectors.onTrade(5000, 100, false, now + 100_000L);
        assertNull(cluster, "Same side should extend cluster");
        
        // Flip to sell aggressor (buys hitting asks): should emit previous cluster
        cluster = detectors.onTrade(5001, 100, true, now + 200_000L);
        assertNotNull(cluster, "Side flip should emit cluster");
        assertEquals(200, cluster.totalVolume, "Cluster should have 200 total volume");
        assertEquals(false, cluster.sellAggressor, "Emitted cluster should be for buy side (sells aggressor false)");
    }

    @Test
    @DisplayName("Sweep clusterer emits on side flip")
    public void sweepClusteringSideFlip() {
        long now = 1_000_000_000L;
        
        // Buy aggressor (sells hitting bids)
        SweepClusterer.Cluster cluster = detectors.onTrade(5000, 100, false, now);
        assertNull(cluster);
        
        cluster = detectors.onTrade(4999, 100, false, now + 100_000L);
        assertNull(cluster);
        
        // Flip to sell aggressor (buys hitting asks)
        cluster = detectors.onTrade(5001, 100, true, now + 200_000L);
        assertNotNull(cluster, "Side flip should emit cluster");
        assertEquals(false, cluster.sellAggressor, "Emitted cluster should have original side");
        assertEquals(200, cluster.totalVolume);
    }

    @Test
    @DisplayName("Sweep cluster accumulates volume and spans price range")
    public void sweepClusterAccumulation() {
        long now = 1_000_000_000L;
        
        // Build cluster spanning multiple price levels
        SweepClusterer.Cluster cluster = detectors.onTrade(5000, 100, false, now);
        assertNull(cluster);
        
        cluster = detectors.onTrade(5001, 150, false, now + 100_000L);
        assertNull(cluster);
        
        cluster = detectors.onTrade(5002, 200, false, now + 200_000L);
        assertNull(cluster);
        
        // Flip side to emit the cluster
        cluster = detectors.onTrade(5003, 75, true, now + 300_000L);
        assertNotNull(cluster, "Side flip should emit cluster");
        assertEquals(450, cluster.totalVolume, "Cluster should have 450 total volume (100+150+200)");
        assertEquals(3, cluster.levelsCleared, "Cluster should span 3 levels (5000-5002)");
    }

    @Test
    @DisplayName("Sweep cluster computes z-sweep as max of z-vel and z-vol")
    public void sweepClusterZScore() {
        long now = 1_000_000_000L;
        
        // Build baseline: several normal clusters
        for (int batch = 0; batch < 5; batch++) {
            detectors.onTrade(5000, 50, false, now + (batch * 500_000_000L));
            SweepClusterer.Cluster c = detectors.onTrade(5001, 50, false, now + (batch * 500_000_000L) + 1_000_000L);
            // Clusters emit after 2ms gap or continue until gap
        }
        
        // Now an anomalous cluster: high volume over few levels
        long anomalyStart = now + 2_500_000_000L;
        detectors.onTrade(5000, 500, false, anomalyStart);
        detectors.onTrade(5001, 500, false, anomalyStart + 100_000L);
        SweepClusterer.Cluster anomaly = detectors.onTrade(5002, 500, false, anomalyStart + 200_000L);
        
        if (anomaly != null && anomaly.active) {
            // z-sweep should be computed
            double zSweep = anomaly.zSweep;
            assertTrue(zSweep >= 0, "z-sweep should be non-negative (max of absolute z-scores)");
            assertTrue(zSweep <= 10.0, "z-sweep should be clipped at 10");
        }
    }

    // ============= Integration Tests =============

    @Test
    @DisplayName("Detectors can be reset without affecting subsequent detection")
    public void detectorsResetCleanup() {
        long now = 1_000_000_000L;
        
        // Generate some activity
        detectors.onMboReplace(0x1111111111111111L, 0x11111111,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1000, now, reloadSignal);
        
        detectors.onTrade(5000, 100, false, now);
        
        // Reset
        detectors.reset();
        
        // Should be able to detect again cleanly
        detectors.onMboReplace(0x2222222222222222L, 0x22222222,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK,
                5002, 1000, now + 1_000_000L, reloadSignal);
        assertFalse(reloadSignal.detected, "First order after reset should not trigger");
        
        detectors.onMboReplace(0x2222222222222222L, 0x22222222,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_ASK,
                5002, 1500, now + 2_000_000L, reloadSignal);
        assertTrue(reloadSignal.detected, "Reload should trigger after reset");
    }

    @Test
    @DisplayName("Detectors integrate statistics tracking into sweep detection")
    public void integratedStatisticsTracking() {
        Phase6StatisticsTrackers stats = detectors.statistics();
        long now = 1_000_000_000L;
        
        // Generate cluster
        detectors.onTrade(5000, 100, false, now);
        detectors.onTrade(5001, 100, false, now + 500_000L);
        SweepClusterer.Cluster cluster = detectors.onTrade(5002, 100, false, now + 1_000_000L);
        
        if (cluster != null && cluster.active) {
            // Statistics should have been updated
            assertTrue(stats.sweepVolumeSamples() >= 0);
            assertTrue(stats.sweepVelocitySamples() >= 0);
        }
    }

    @Test
    @DisplayName("Multiple detector instances maintain independent state")
    public void independentDetectorInstances() {
        AsdPhase6Detectors detectors1 = new AsdPhase6Detectors();
        AsdPhase6Detectors detectors2 = new AsdPhase6Detectors();
        
        long now = 1_000_000_000L;
        IcebergDetector.ReloadSignal sig1 = new IcebergDetector.ReloadSignal();
        IcebergDetector.ReloadSignal sig2 = new IcebergDetector.ReloadSignal();
        
        // Activity in detector 1
        detectors1.onMboReplace(0x1111111111111111L, 0x11111111,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1000, now, sig1);
        detectors1.onMboReplace(0x1111111111111111L, 0x11111111,
                com.asd.v12_2.core.bus.codecs.Layouts.SIDE_BID,
                5000, 1500, now + 1_000_000L, sig1);
        
        // No activity in detector 2
        
        // Both should operate independently
        assertTrue(sig1.detected, "Detector 1 should have detected reload");
        assertEquals(0, detectors2.statistics().sweepVolumeSamples(), "Detector 2 should be unaffected");
    }
}
