package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class AbsorptionTrackerTest {

    @Test
    void dominantRequiresPersistenceAndCanBeReplaced() {
        AsdSignalEngine.AbsorptionTracker tracker = new AsdSignalEngine.AbsorptionTracker();
        long persistNs = 300_000_000L;
        tracker.setThresholds(2.5, persistNs, 10_000_000_000L);

        long t0 = 1_000_000_000L;
        int mid = 100;
        int windowTicks = 5;
        tracker.update(100, Layouts.SIDE_BID, 3.0, t0, mid, windowTicks);
        assertFalse(tracker.hasLevel());

        tracker.update(100, Layouts.SIDE_BID, 3.0, t0 + 350_000_000L, mid, windowTicks);
        assertTrue(tracker.hasLevel());
        assertEquals(100, tracker.dominantPrice());
        assertEquals(Layouts.SIDE_BID, tracker.dominantSide());

        tracker.update(101, Layouts.SIDE_ASK, 4.0, t0 + 500_000_000L, mid, windowTicks);
        assertTrue(tracker.hasLevel());
        assertEquals(100, tracker.dominantPrice());
        assertEquals(Layouts.SIDE_BID, tracker.dominantSide());

        tracker.update(101, Layouts.SIDE_ASK, 4.0, t0 + 900_000_000L, mid, windowTicks);
        assertTrue(tracker.hasLevel());
        assertEquals(101, tracker.dominantPrice());
        assertEquals(Layouts.SIDE_ASK, tracker.dominantSide());
    }

    @Test
    void dominantClearsAfterBelowThresholdPersistence() {
        AsdSignalEngine.AbsorptionTracker tracker = new AsdSignalEngine.AbsorptionTracker();
        long persistNs = 300_000_000L;
        tracker.setThresholds(2.5, persistNs, 100_000_000L);

        long t0 = 1_000_000_000L;
        int mid = 100;
        int windowTicks = 10;
        tracker.update(100, Layouts.SIDE_BID, 3.0, t0, mid, windowTicks);
        tracker.update(100, Layouts.SIDE_BID, 3.0, t0 + persistNs + 50_000_000L, mid, windowTicks);
        assertTrue(tracker.hasLevel());

        tracker.update(100, Layouts.SIDE_BID, 2.0, t0 + 600_000_000L, mid, windowTicks);
        assertTrue(tracker.hasLevel());
        tracker.update(100, Layouts.SIDE_BID, 1.0, t0 + 950_000_000L, mid, windowTicks);
        assertFalse(tracker.hasLevel());
    }

    @Test
    void dominantLowCounterClearsDeterministicallyAndResetsOnRecovery() throws Exception {
        AsdSignalEngine.AbsorptionTracker tracker = new AsdSignalEngine.AbsorptionTracker();
        tracker.setThresholds(2.5, 0L, 10_000_000_000L);
        tracker.setClearAfterLowCount(2);
        tracker.setDecayHoldNs(10_000_000_000L);

        long t0 = 1_000_000_000L;
        tracker.update(100, Layouts.SIDE_BID, 3.0, t0, 100, 10);
        assertTrue(tracker.hasLevel());

        Method applyDominantClearRule = AsdSignalEngine.AbsorptionTracker.class
                .getDeclaredMethod("applyDominantClearRule", double.class, long.class);
        applyDominantClearRule.setAccessible(true);

        applyDominantClearRule.invoke(tracker, 1.0, t0 + 1_000_000L);
        assertTrue(tracker.hasLevel());

        applyDominantClearRule.invoke(tracker, 2.0, t0 + 2_000_000L);
        assertTrue(tracker.hasLevel());

        applyDominantClearRule.invoke(tracker, 1.0, t0 + 3_000_000L);
        assertTrue(tracker.hasLevel());

        applyDominantClearRule.invoke(tracker, 1.0, t0 + 4_000_000L);
        assertFalse(tracker.hasLevel());
    }

    @Test
    void oppositeSideCandidateMustBeatPeakWhileIncumbentStillValid() throws Exception {
        AsdSignalEngine.AbsorptionTracker tracker = new AsdSignalEngine.AbsorptionTracker();
        long persistNs = 300_000_000L;
        tracker.setThresholds(2.5, persistNs, 10_000_000_000L);
        tracker.setDecayHoldNs(10_000_000_000L);

        long t0 = 1_000_000_000L;
        int mid = 100;
        int windowTicks = 10;

        tracker.update(100, Layouts.SIDE_BID, 3.0, t0, mid, windowTicks);
        tracker.update(100, Layouts.SIDE_BID, 3.0, t0 + persistNs + 1_000_000L, mid, windowTicks);
        assertTrue(tracker.hasLevel());
        assertEquals(Layouts.SIDE_BID, tracker.dominantSide());

        Method applyDominantClearRule = AsdSignalEngine.AbsorptionTracker.class
                .getDeclaredMethod("applyDominantClearRule", double.class, long.class);
        applyDominantClearRule.setAccessible(true);
        applyDominantClearRule.invoke(tracker, 1.9, t0 + persistNs + 2_000_000L);

        tracker.update(101, Layouts.SIDE_ASK, 2.2, t0 + persistNs + 3_000_000L, mid, windowTicks);
        tracker.update(101, Layouts.SIDE_ASK, 2.2, t0 + persistNs + 400_000_000L, mid, windowTicks);

        assertTrue(tracker.hasLevel());
        assertEquals(100, tracker.dominantPrice());
        assertEquals(Layouts.SIDE_BID, tracker.dominantSide());
    }
}
