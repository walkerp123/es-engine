package com.asd.v12_2.core.book;

import java.util.Arrays;

/**
 * Maps price ticks to level slots for each side and tracks best bid/ask.
 */
public final class PriceLevelIndex {

    private static final byte EMPTY = 0;
    private static final byte USED = 1;
    private static final byte TOMBSTONE = 2;

    private final int capacity;
    private final int mask;
    private final int[] bidPrices;
    private final byte[] bidState;
    private final int[] askPrices;
    private final byte[] askState;
    private int bestBid = Integer.MIN_VALUE;
    private int bestAsk = Integer.MAX_VALUE;

    public PriceLevelIndex(int capacity) {
        this.capacity = capacity;
        this.mask = capacity - 1;
        this.bidPrices = new int[capacity];
        this.bidState = new byte[capacity];
        this.askPrices = new int[capacity];
        this.askState = new byte[capacity];
    }

    public void clear() {
        Arrays.fill(bidState, EMPTY);
        Arrays.fill(bidPrices, 0);
        Arrays.fill(askState, EMPTY);
        Arrays.fill(askPrices, 0);
        bestBid = Integer.MIN_VALUE;
        bestAsk = Integer.MAX_VALUE;
    }

    public int ensureLevel(boolean isBid, int priceTick) {
        int[] prices = isBid ? bidPrices : askPrices;
        byte[] state = isBid ? bidState : askState;
        int idx = priceMix(priceTick) & mask;
        int firstTombstone = -1;
        while (state[idx] != EMPTY) {
            if (state[idx] == USED) {
                if (prices[idx] == priceTick) {
                    return idx;
                }
            } else if (firstTombstone < 0) {
                firstTombstone = idx;
            }
            idx = (idx + 1) & mask;
        }
        int insertIdx = firstTombstone >= 0 ? firstTombstone : idx;
        state[insertIdx] = USED;
        prices[insertIdx] = priceTick;
        if (isBid) {
            if (priceTick > bestBid) {
                bestBid = priceTick;
            }
        } else {
            if (priceTick < bestAsk) {
                bestAsk = priceTick;
            }
        }
        return insertIdx;
    }

    public int findLevel(boolean isBid, int priceTick) {
        int[] prices = isBid ? bidPrices : askPrices;
        byte[] state = isBid ? bidState : askState;
        int idx = priceMix(priceTick) & mask;
        while (state[idx] != EMPTY) {
            if (state[idx] == USED && prices[idx] == priceTick) {
                return idx;
            }
            idx = (idx + 1) & mask;
        }
        return -1;
    }

    public void removeLevel(boolean isBid, int levelIdx) {
        if (levelIdx < 0 || levelIdx >= capacity) {
            return;
        }
        if (!isUsed(isBid, levelIdx)) {
            return;
        }
        int price = priceAt(isBid, levelIdx);
        setState(isBid, levelIdx, TOMBSTONE);
        setPrice(isBid, levelIdx, 0);
        if (isBid) {
            if (price == bestBid) {
                recalcBest(true);
            }
        } else {
            if (price == bestAsk) {
                recalcBest(false);
            }
        }
    }

    public int bestBid() {
        return bestBid;
    }

    public int bestAsk() {
        return bestAsk;
    }

    public int capacity() {
        return capacity;
    }

    public boolean isUsed(boolean isBid, int idx) {
        return (isBid ? bidState[idx] : askState[idx]) == USED;
    }

    public int priceAt(boolean isBid, int idx) {
        return isBid ? bidPrices[idx] : askPrices[idx];
    }

    private void setPrice(boolean isBid, int idx, int price) {
        if (isBid) {
            bidPrices[idx] = price;
        } else {
            askPrices[idx] = price;
        }
    }

    private void setState(boolean isBid, int idx, byte value) {
        if (isBid) {
            bidState[idx] = value;
        } else {
            askState[idx] = value;
        }
    }

    private int priceMix(int price) {
        int x = price;
        x ^= (x >>> 16);
        x *= 0x7feb352d;
        x ^= (x >>> 15);
        x *= 0x846ca68b;
        x ^= (x >>> 16);
        return x;
    }

    private void recalcBest(boolean isBid) {
        int best = isBid ? Integer.MIN_VALUE : Integer.MAX_VALUE;
        int[] prices = isBid ? bidPrices : askPrices;
        byte[] state = isBid ? bidState : askState;
        for (int i = 0; i < capacity; i++) {
            if (state[i] != USED) {
                continue;
            }
            int price = prices[i];
            if (isBid) {
                if (price > best) {
                    best = price;
                }
            } else {
                if (price < best) {
                    best = price;
                }
            }
        }
        if (isBid) {
            bestBid = best;
        } else {
            bestAsk = best;
        }
    }
}
