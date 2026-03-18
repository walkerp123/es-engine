package com.asd.v12_2.core.book;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PriceLevelIndexTombstoneTest {

    @Test
    void tombstonePreservesProbeChainForBids() {
        PriceLevelIndex index = new PriceLevelIndex(8);
        int[] pair = findCollisionPair(8);
        int a = Math.min(pair[0], pair[1]);
        int b = Math.max(pair[0], pair[1]);
        int idxA = index.ensureLevel(true, a);
        int idxB = index.ensureLevel(true, b);

        index.removeLevel(true, idxA);

        assertEquals(idxB, index.findLevel(true, b));
        assertEquals(b, index.bestBid());
    }

    @Test
    void tombstonePreservesProbeChainForAsks() {
        PriceLevelIndex index = new PriceLevelIndex(8);
        int[] pair = findCollisionPair(8);
        int a = Math.max(pair[0], pair[1]);
        int b = Math.min(pair[0], pair[1]);
        int idxA = index.ensureLevel(false, a);
        int idxB = index.ensureLevel(false, b);

        index.removeLevel(false, idxA);

        assertEquals(idxB, index.findLevel(false, b));
        assertEquals(b, index.bestAsk());
    }

    private static int[] findCollisionPair(int capacity) {
        int mask = capacity - 1;
        int[] seen = new int[capacity];
        Arrays.fill(seen, Integer.MIN_VALUE);
        for (int price = 1; price < 10_000; price++) {
            int idx = initialIndex(price, mask);
            int existing = seen[idx];
            if (existing != Integer.MIN_VALUE) {
                return new int[]{existing, price};
            }
            seen[idx] = price;
        }
        throw new AssertionError("No collision found for capacity=" + capacity);
    }

    private static int initialIndex(int priceTick, int mask) {
        return mix(priceTick) & mask;
    }

    private static int mix(int price) {
        int x = price;
        x ^= (x >>> 16);
        x *= 0x7feb352d;
        x ^= (x >>> 15);
        x *= 0x846ca68b;
        x ^= (x >>> 16);
        return x;
    }
}
