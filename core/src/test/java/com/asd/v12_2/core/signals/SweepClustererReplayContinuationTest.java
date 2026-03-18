package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

final class SweepClustererReplayContinuationTest {

    @Test
    void bridgesSparseSameSideContinuationAcrossShortReplayGapAndTwoTickAdvance() {
        SweepClusterer clusterer = new SweepClusterer();
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        clusterer.setGapNs(2_000_000L);
        clusterer.configureReplaySparseContinuation(true, 6_000_000L);
        clusterer.setDecisionTelemetry(telemetry);

        long t0 = 1_000_000_000L;
        assertNull(clusterer.onTrade(5000, 100, false, t0));
        assertNull(clusterer.onTrade(5002, 120, false, t0 + 4_000_000L));

        SweepClusterer.Cluster emitted = clusterer.onTrade(5002, 50, true, t0 + 8_000_000L);
        assertNotNull(emitted);
        assertEquals(220, emitted.totalVolume);
        assertEquals(3, emitted.levelsCleared);
        assertEquals(5000, emitted.startPrice);
        assertEquals(5002, emitted.endPrice);
        assertEquals(1, emitted.replaySparseBridgeCount);
        assertEquals(2_000_001L, emitted.effectiveDurationNs);
        assertEquals(2_000_000L, emitted.replaySparseGapSavedNs);
        assertEquals(1, telemetry.replaySparseSweepBridge());
        assertEquals(1, telemetry.replaySparseSweepBridgeClusters());
        assertEquals(2_000_000L, telemetry.replaySparseSweepGapSavedNs());
    }

    @Test
    void doesNotBridgeSparseGapWhenPriceReversesAgainstSweepDirection() {
        SweepClusterer clusterer = new SweepClusterer();
        clusterer.setGapNs(2_000_000L);
        clusterer.configureReplaySparseContinuation(true, 6_000_000L);

        long t0 = 1_000_000_000L;
        assertNull(clusterer.onTrade(5001, 100, false, t0));

        SweepClusterer.Cluster emitted = clusterer.onTrade(5000, 120, false, t0 + 4_000_000L);
        assertNotNull(emitted);
        assertEquals(100, emitted.totalVolume);
        assertEquals(1, emitted.levelsCleared);
        assertEquals(5001, emitted.startPrice);
        assertEquals(5001, emitted.endPrice);
    }

    @Test
    void doesNotBridgeWhenSparseGapExceedsReplayContinuationWindow() {
        SweepClusterer clusterer = new SweepClusterer();
        clusterer.setGapNs(2_000_000L);
        clusterer.configureReplaySparseContinuation(true, 6_000_000L);

        long t0 = 1_000_000_000L;
        assertNull(clusterer.onTrade(5000, 100, false, t0));

        SweepClusterer.Cluster emitted = clusterer.onTrade(5001, 120, false, t0 + 7_000_000L);
        assertNotNull(emitted);
        assertEquals(100, emitted.totalVolume);
        assertEquals(1, emitted.levelsCleared);
        assertEquals(5000, emitted.startPrice);
        assertEquals(5000, emitted.endPrice);
    }

    @Test
    void doesNotBridgeWhenSparseAdvanceSkipsTooFar() {
        SweepClusterer clusterer = new SweepClusterer();
        clusterer.setGapNs(2_000_000L);
        clusterer.configureReplaySparseContinuation(true, 6_000_000L);

        long t0 = 1_000_000_000L;
        assertNull(clusterer.onTrade(5000, 100, false, t0));

        SweepClusterer.Cluster emitted = clusterer.onTrade(5003, 120, false, t0 + 4_000_000L);
        assertNotNull(emitted);
        assertEquals(100, emitted.totalVolume);
        assertEquals(1, emitted.levelsCleared);
        assertEquals(5000, emitted.startPrice);
        assertEquals(5000, emitted.endPrice);
    }
}
