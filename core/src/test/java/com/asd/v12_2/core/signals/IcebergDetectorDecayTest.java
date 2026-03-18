package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class IcebergDetectorDecayTest {

    @Test
    void intensityDecaysByHalfLife() {
        IcebergDetector detector = new IcebergDetector();
        long halfLifeNs = 1_000_000_000L;
        detector.setAbsDecayHalfLifeNs(halfLifeNs);

        long t0 = 1_000_000_000L;
        detector.onAdd(1L, 7, Layouts.SIDE_BID, 100, 10);
        IcebergDetector.ReloadSignal out = new IcebergDetector.ReloadSignal();
        detector.onReplace(1L, 7, Layouts.SIDE_BID, 100, 20, t0, out);
        assertTrue(out.detected);

        IcebergDetector.MutableIntensity intensity = new IcebergDetector.MutableIntensity();
        detector.icebergIntensity(100, Layouts.SIDE_BID, t0 + halfLifeNs, intensity);
        assertEquals(5.0, intensity.intensity, 1e-6);
    }
}
