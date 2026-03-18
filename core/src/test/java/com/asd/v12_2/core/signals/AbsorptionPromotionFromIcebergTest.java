package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class AbsorptionPromotionFromIcebergTest {

    @Test
    void promotesAfterPersistenceFromIcebergIntensity() {
        IcebergDetector iceberg = new IcebergDetector();
        AsdSignalEngine.AbsorptionTracker tracker = new AsdSignalEngine.AbsorptionTracker();
        long persistNs = 300_000_000L;
        tracker.setThresholds(1.0, persistNs, 250_000_000L);
        tracker.setDecayHoldNs(1_000_000_000L);

        long t0 = 1_000_000_000L;
        IcebergDetector.MutableReloadSignal reloadOut = new IcebergDetector.MutableReloadSignal();
        iceberg.onAdd(1L, 1, Layouts.SIDE_BID, 100, 10);
        iceberg.onReplace(1L, 1, Layouts.SIDE_BID, 100, 20, t0, reloadOut);
        iceberg.onReplace(1L, 1, Layouts.SIDE_BID, 100, 35, t0 + 10_000_000L, reloadOut);
        iceberg.onReplace(1L, 1, Layouts.SIDE_BID, 100, 60, t0 + 20_000_000L, reloadOut);
        iceberg.onReplace(1L, 1, Layouts.SIDE_BID, 100, 90, t0 + 300_000_000L, reloadOut);

        tracker.updateFromIceberg(iceberg, t0 + 30_000_000L, 100, 10);
        assertFalse(tracker.hasLevel());

        tracker.updateFromIceberg(iceberg, t0 + persistNs + 50_000_000L, 100, 10);
        assertTrue(tracker.hasLevel());
        assertEquals(100, tracker.dominantPrice());
        assertEquals(Layouts.SIDE_BID, tracker.dominantSide());
    }
}
