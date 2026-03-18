package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.EngineConfig;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class IcebergDetectorCancelAddHeuristicTest {

    @Test
    void replaceReloadDetected() {
        IcebergDetector detector = new IcebergDetector();
        detector.onAdd(1L, 7, Layouts.SIDE_ASK, 101, 10);
        IcebergDetector.ReloadSignal out = new IcebergDetector.ReloadSignal();

        detector.onReplace(1L, 7, Layouts.SIDE_ASK, 101, 22, 1_000L, out);

        assertTrue(out.detected);
        assertEquals(12, out.delta);
        assertEquals(Layouts.SIDE_ASK, out.side);
    }

    @Test
    void cancelAddReloadDetectedWhenDepthStaysFlat() {
        IcebergDetector detector = new IcebergDetector();
        detector.setReloadMode(EngineConfig.IcebergReloadMode.CANCEL_ADD_ONLY);
        detector.setCancelAddRecoveryNs(10_000_000L);

        IcebergDetector.ReloadSignal out = new IcebergDetector.ReloadSignal();
        long t0 = 1_000_000L;

        detector.onAggressiveTrade(100, Layouts.SIDE_BID, 5, 45, t0, out);
        detector.onAggressiveTrade(100, Layouts.SIDE_BID, 5, 45, t0 + 1_000_000L, out);

        assertTrue(out.detected);
        assertEquals(100, out.price);
        assertEquals(Layouts.SIDE_BID, out.side);

        IcebergDetector.MutableIntensity intensity = new IcebergDetector.MutableIntensity();
        detector.icebergIntensity(100, Layouts.SIDE_BID, t0 + 2_000_000L, intensity);
        assertTrue(intensity.intensity > 0.0);
    }

    @Test
    void autoModeEnablesCancelAddWhenNoReplaceReloads() {
        IcebergDetector detector = new IcebergDetector();
        detector.setReloadMode(EngineConfig.IcebergReloadMode.AUTO);
        detector.setCancelAddRecoveryNs(10_000_000_000L);

        IcebergDetector.ReloadSignal out = new IcebergDetector.ReloadSignal();
        long t0 = 1_000_000L;
        detector.onInterval(t0);
        detector.onInterval(t0 + 5_000_000_000L);

        detector.onAggressiveTrade(100, Layouts.SIDE_BID, 5, 45, t0 + 6_000_000_000L, out);
        detector.onAggressiveTrade(100, Layouts.SIDE_BID, 5, 45, t0 + 6_100_000_000L, out);

        assertTrue(out.detected);
    }
}
