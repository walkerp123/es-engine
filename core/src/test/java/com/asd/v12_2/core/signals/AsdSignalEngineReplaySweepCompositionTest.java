package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.strategy.StrategyContext;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

final class AsdSignalEngineReplaySweepCompositionTest {

    @Test
    void composesThreeReplayFragmentsIntoOneThreeLevelSweep() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        AsdSignalEngine engine = new AsdSignalEngine(book);
        StrategyContext.DecisionTelemetry telemetry = new StrategyContext.DecisionTelemetry();
        engine.setDecisionTelemetry(telemetry);
        engine.configureReplayAdjacentSweepComposition(true, 12_000_000L, 3, 2.0);

        long t0 = 1_000_000_000L;
        assertNull(engine.onTrade(100, 10, true, t0));
        assertNull(engine.onTrade(101, 10, true, t0 + 3_000_000L));
        assertNull(engine.onTrade(102, 10, true, t0 + 6_000_000L));

        SweepClusterer.Cluster composed = engine.onTrade(102, 1, false, t0 + 9_000_000L);
        assertNotNull(composed);
        assertEquals(100, composed.startPrice);
        assertEquals(102, composed.endPrice);
        assertEquals(3, composed.levelsCleared);
        assertEquals(30, composed.totalVolume);
        assertEquals(2, composed.replayAdjacentComposeCount);
        assertEquals(2, composed.replayAdjacentLevelsAdded);
        assertEquals(2_000_000L, composed.replayAdjacentGapNs);
        assertEquals(4_000_003L, composed.effectiveDurationNs);
        assertEquals(2, telemetry.replayAdjacentSweepCompose());
        assertEquals(1, telemetry.replayAdjacentSweepComposeClusters());
        assertEquals(2, telemetry.replayAdjacentSweepComposeLevelsAdded());
        assertEquals(2_000_000L, telemetry.replayAdjacentSweepComposeGapNs());
    }
}
