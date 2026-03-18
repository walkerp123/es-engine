package com.asd.v12_2.replay;

import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.id.IdKeyCodec;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.TreeMap;

/**
 * Reference book for BBO validation in replay.
 * Phase 4 collision-guarded keying: all order lookups use OrderKey(key64, fp32); HashMap
 * keys compare both parts in equals/hashCode so both must match on get/remove/put.
 */
public final class ReferenceBook {

    private final Map<OrderKey, Order> orders = new HashMap<>();
    private final TreeMap<Integer, Level> bids = new TreeMap<>((a, b) -> Integer.compare(b, a));
    private final TreeMap<Integer, Level> asks = new TreeMap<>();

    /**
     * Phase 4: MBO_ADD with collision-guarded lookup.
     * Uses both key64 and fp32 to guard against hash collisions.
     */
    public void onMboAdd(long key, int fp, byte side, int price, int size) {
        if (size <= 0) {
            return;
        }
        // Phase 4: Collision-guarded removal
        OrderKey lookup = new OrderKey(key, fp);
        Order existing = orders.remove(lookup);
        if (existing != null) {
            removeFromLevel(existing);
        }
        Order order = new Order(key, fp, side, price, size);
        orders.put(order.key, order);
        addToLevel(order);
    }

    /**
     * Phase 4: MBO_REPLACE with collision-guarded lookup.
     * Lookups check both key64 and fp32 before modifying.
     */
    public void onMboReplace(long key, int fp, byte side, int price, int size) {
        OrderKey lookup = new OrderKey(key, fp);
        Order existing = orders.get(lookup);
        if (size == 0) {
            if (existing != null) {
                orders.remove(lookup);
                removeFromLevel(existing);
            }
            return;
        }
        if (existing == null) {
            onMboAdd(key, fp, side, price, size);
            return;
        }
        byte resolvedSide = side;
        if (resolvedSide == Layouts.SIDE_UNKNOWN) {
            resolvedSide = existing.side;
        }
        boolean sideChanged = resolvedSide != existing.side;
        boolean priceChanged = price != existing.price;
        if (sideChanged || priceChanged) {
            removeFromLevel(existing);
            existing.side = resolvedSide;
            existing.price = price;
            existing.size = size;
            addToLevel(existing);
        } else {
            int delta = size - existing.size;
            if (delta != 0) {
                Level level = levelFor(existing.side, existing.price, false);
                if (level != null) {
                    level.size += delta;
                    if (level.size <= 0) {
                        removeLevel(existing.side, existing.price);
                    }
                }
            }
            existing.size = size;
        }
    }

    /**
     * Phase 4: MBO_CANCEL with collision-guarded lookup.
     * Verifies both key64 and fp32 match before canceling.
     */
    public void onMboCancel(long key, int fp) {
        OrderKey lookup = new OrderKey(key, fp);
        Order existing = orders.remove(lookup);
        if (existing != null) {
            removeFromLevel(existing);
        }
    }

    public void onTrade(int price, int size, boolean bidAggressor) {
        if (size <= 0) {
            return;
        }
        boolean restingBid = !bidAggressor;
        Level level = levelFor(restingBid ? Layouts.SIDE_BID : Layouts.SIDE_ASK, price, false);
        if (level == null) {
            return;
        }
        int remaining = size;
        for (OrderKey key : level.orderKeys) {
            Order order = orders.get(key);
            if (order == null || order.size <= 0) {
                continue;
            }
            int take = Math.min(order.size, remaining);
            order.size -= take;
            level.size -= take;
            remaining -= take;
            if (order.size == 0) {
                orders.remove(order.key);
                level.removals.add(order.key);
            }
            if (remaining == 0) {
                break;
            }
        }
        if (!level.removals.isEmpty()) {
            level.orderKeys.removeAll(level.removals);
            level.removals.clear();
        }
        if (level.size <= 0) {
            removeLevel(restingBid ? Layouts.SIDE_BID : Layouts.SIDE_ASK, price);
        }
    }

    public int bestBid() {
        return bids.isEmpty() ? Integer.MIN_VALUE : bids.firstKey();
    }

    public int bestAsk() {
        return asks.isEmpty() ? Integer.MAX_VALUE : asks.firstKey();
    }

    /** Phase 5 acceptance: aggregated depth at price (for depth-at-BBO comparison with engine). */
    public int depthAt(boolean isBid, int price) {
        Level level = levelFor(isBid ? Layouts.SIDE_BID : Layouts.SIDE_ASK, price, false);
        return level == null ? 0 : level.size;
    }

    private void addToLevel(Order order) {
        Level level = levelFor(order.side, order.price, true);
        level.size += order.size;
        level.orderKeys.add(order.key);
    }

    private void removeFromLevel(Order order) {
        Level level = levelFor(order.side, order.price, false);
        if (level == null) {
            return;
        }
        level.size -= order.size;
        level.orderKeys.remove(order.key);
        if (level.size <= 0 || level.orderKeys.isEmpty()) {
            removeLevel(order.side, order.price);
        }
    }

    private void removeLevel(byte side, int price) {
        if (side == Layouts.SIDE_BID) {
            bids.remove(price);
        } else {
            asks.remove(price);
        }
    }

    private Level levelFor(byte side, int price, boolean create) {
        Map<Integer, Level> levels = side == Layouts.SIDE_BID ? bids : asks;
        Level level = levels.get(price);
        if (level == null && create) {
            level = new Level();
            levels.put(price, level);
        }
        return level;
    }

    /**
     * Phase 4: Collision-guarded OrderKey with 96-bit effective hash.
     * 
     * Stores both:
     * - key (64-bit): Primary hash from XXH3_64 or parsed long
     * - fp (32-bit): Secondary fingerprint from XXH32 or mix32
     * 
     * Equality and hashCode check BOTH values, providing collision guard.
     */
    private static final class OrderKey {
        final long key;
        final int fp;

        OrderKey(long key, int fp) {
            this.key = key;
            this.fp = fp;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof OrderKey)) {
                return false;
            }
            OrderKey that = (OrderKey) other;
            // Phase 4: Both key64 and fp32 must match for equality
            return IdKeyCodec.matches(this.key, this.fp, that.key, that.fp);
        }

        @Override
        public int hashCode() {
            // Phase 4: Combine both parts for HashMap bucket distribution
            long mix = key ^ (key >>> 33);
            mix = mix * 0xff51afd7ed558ccdL + fp;
            return (int) (mix ^ (mix >>> 32));
        }
    }

    private static final class Order {
        final OrderKey key;
        byte side;
        int price;
        int size;

        Order(long key, int fp, byte side, int price, int size) {
            this.key = new OrderKey(key, fp);
            this.side = side;
            this.price = price;
            this.size = size;
        }
    }

    private static final class Level {
        int size;
        final LinkedHashSet<OrderKey> orderKeys = new LinkedHashSet<>();
        final LinkedHashSet<OrderKey> removals = new LinkedHashSet<>();
    }
}
