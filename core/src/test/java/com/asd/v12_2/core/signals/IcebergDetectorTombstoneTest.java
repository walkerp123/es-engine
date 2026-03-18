package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IcebergDetectorTombstoneTest {

    private static final int TABLE_SIZE = 1 << 12;
    private static final int MASK = TABLE_SIZE - 1;

    @Test
    void tombstonePreservesProbeChainForReloadDetection() {
        CollisionPair pair = findCollisionPair();
        IcebergDetector detector = new IcebergDetector();

        detector.onAdd(pair.key1, pair.fp1, Layouts.SIDE_BID, 100, 10);
        detector.onAdd(pair.key2, pair.fp2, Layouts.SIDE_BID, 100, 10);
        detector.onCancel(pair.key1, pair.fp1);

        IcebergDetector.ReloadSignal out = new IcebergDetector.ReloadSignal();
        detector.onReplace(pair.key2, pair.fp2, Layouts.SIDE_BID, 100, 20, 1_000_000_000L, out);

        assertTrue(out.detected);
        assertEquals(10, out.delta);
    }

    @Test
    void noDetectionWhenPriceChangesOrSizeDecreases() {
        CollisionPair pair = findCollisionPair();

        IcebergDetector priceChange = new IcebergDetector();
        priceChange.onAdd(pair.key1, pair.fp1, Layouts.SIDE_BID, 100, 10);
        priceChange.onAdd(pair.key2, pair.fp2, Layouts.SIDE_BID, 100, 10);
        priceChange.onCancel(pair.key1, pair.fp1);
        IcebergDetector.ReloadSignal out = new IcebergDetector.ReloadSignal();
        priceChange.onReplace(pair.key2, pair.fp2, Layouts.SIDE_BID, 101, 20, 1_000_000_000L, out);
        assertFalse(out.detected);

        IcebergDetector sizeDecrease = new IcebergDetector();
        sizeDecrease.onAdd(pair.key1, pair.fp1, Layouts.SIDE_BID, 100, 20);
        sizeDecrease.onAdd(pair.key2, pair.fp2, Layouts.SIDE_BID, 100, 20);
        sizeDecrease.onCancel(pair.key1, pair.fp1);
        sizeDecrease.onReplace(pair.key2, pair.fp2, Layouts.SIDE_BID, 100, 10, 1_000_000_000L, out);
        assertFalse(out.detected);
    }

    private static CollisionPair findCollisionPair() {
        boolean[] seen = new boolean[TABLE_SIZE];
        long[] keys = new long[TABLE_SIZE];
        int[] fps = new int[TABLE_SIZE];
        Arrays.fill(keys, Long.MIN_VALUE);
        for (long key = 1L; key < 10_000L; key++) {
            for (int fp = 1; fp < 512; fp++) {
                int idx = initialIndex(key, fp);
                if (seen[idx]) {
                    return new CollisionPair(keys[idx], fps[idx], key, fp);
                }
                seen[idx] = true;
                keys[idx] = key;
                fps[idx] = fp;
            }
        }
        throw new AssertionError("No collision found");
    }

    private static int initialIndex(long orderKey, int fingerprint) {
        return mixOrder(orderKey, fingerprint) & MASK;
    }

    private static int mixOrder(long orderKey, int fingerprint) {
        long k = orderKey ^ (orderKey >>> 33) ^ (fingerprint * 0x9E3779B97F4A7C15L);
        k ^= (k << 21);
        k ^= (k >>> 13);
        k ^= (k << 7);
        return (int) k;
    }

    private static final class CollisionPair {
        private final long key1;
        private final int fp1;
        private final long key2;
        private final int fp2;

        private CollisionPair(long key1, int fp1, long key2, int fp2) {
            this.key1 = key1;
            this.fp1 = fp1;
            this.key2 = key2;
            this.fp2 = fp2;
        }
    }
}
