package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

final class IcebergDetectorSideStatsTest {

    @Test
    void bidAndAskUseSeparateStats() {
        IcebergDetector detector = new IcebergDetector();
        IcebergDetector.ReloadSignal out = new IcebergDetector.ReloadSignal();

        long now = 1_000L;
        // Prime bid distribution with larger intensities.
        detector.onReplace(1L, 1, Layouts.SIDE_BID, 100, 10, now, out);
        detector.onReplace(1L, 1, Layouts.SIDE_BID, 100, 30, now + 1, out);
        detector.onReplace(2L, 2, Layouts.SIDE_BID, 101, 10, now + 2, out);
        detector.onReplace(2L, 2, Layouts.SIDE_BID, 101, 25, now + 3, out);

        // Prime ask distribution with smaller intensities.
        detector.onReplace(3L, 3, Layouts.SIDE_ASK, 200, 5, now + 4, out);
        detector.onReplace(3L, 3, Layouts.SIDE_ASK, 200, 8, now + 5, out);
        detector.onReplace(4L, 4, Layouts.SIDE_ASK, 201, 5, now + 6, out);
        detector.onReplace(4L, 4, Layouts.SIDE_ASK, 201, 9, now + 7, out);

        IcebergDetector.MutableIntensity bid = new IcebergDetector.MutableIntensity();
        IcebergDetector.MutableIntensity ask = new IcebergDetector.MutableIntensity();
        detector.icebergIntensity(100, Layouts.SIDE_BID, now + 8, bid);
        detector.icebergIntensity(200, Layouts.SIDE_ASK, now + 8, ask);

        assertTrue(Math.abs(bid.zScore - ask.zScore) > 1e-6);
    }
}
