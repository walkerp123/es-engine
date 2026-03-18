package com.asd.v12_2.core.id;

/**
 * Phase 4: Collision-guarded order ID codec with 96-bit effective hash path.
 * <p>
 * Hashing strategy:
 * <ul>
 *   <li>If OrderID is fully numeric and fits in unsigned long: key64 = parsed value, fp32 = mix32(parsed)</li>
 *   <li>Otherwise (non-numeric or overflow): key64 = XXH3_64(chars), fp32 = XXH32(chars).
 *       Alternative: Hashers.murmur3_32(chars, seed) may be used for fp32 if preferred.</li>
 * </ul>
 * Collision guarding:
 * <ul>
 *   <li>All open-addressed maps MUST store both key64 and fp32 and require BOTH to match on lookups.</li>
 *   <li>Use {@link #matches(long, int, long, int)} or OrderKey.equals() for comparisons.</li>
 *   <li>96-bit effective space: collision probability O(1/2^96).</li>
 * </ul>
 * Optional "max safety" mode (not implemented): XXH3_128 → store hi64/lo64 for true 128-bit key.
 * Allocation-free: hashes directly from CharSequence; ThreadLocal scratch used only for numeric parsing.
 */
public final class IdKeyCodec {

    private static final int FP_SEED = 0;
    private static final ThreadLocal<Hashers.MutableLong> PARSE_SCRATCH = ThreadLocal
            .withInitial(Hashers.MutableLong::new);

    private IdKeyCodec() {
    }

    /**
     * Phase 4: Full pair hash into mutable OrderKey object.
     * Used by non-hot-path code and replay.
     */
    public static void hash(CharSequence orderId, OrderKey out) {
        if (out == null) {
            return;
        }
        if (orderId == null || orderId.length() == 0) {
            out.key = 0L;
            out.fingerprint = 0;
            return;
        }

        // Try numeric parse first (fast path)
        if (Hashers.isAllDigits(orderId)) {
            Hashers.MutableLong parsed = PARSE_SCRATCH.get();
            if (Hashers.tryParseUnsignedLong(orderId, parsed)) {
                long value = parsed.value;
                out.key = value;
                out.fingerprint = Hashers.mix32(value);
                return;
            }
        }

        // Fallback: 96-bit effective hash path (key64 + fp32)
        long key64 = Hashers.xxh3_64(orderId);
        int fp32 = Hashers.xxh32(orderId, FP_SEED);
        out.key = key64;
        out.fingerprint = fp32;
    }

    /**
     * Phase 2/4 hot-path: hash orderId to key64 only.
     * Must be paired with hashFingerprint() for full pair.
     */
    public static long hashKey(CharSequence orderId) {
        if (orderId == null || orderId.length() == 0) {
            return 0L;
        }

        if (Hashers.isAllDigits(orderId)) {
            Hashers.MutableLong parsed = PARSE_SCRATCH.get();
            if (Hashers.tryParseUnsignedLong(orderId, parsed)) {
                return parsed.value;
            }
        }

        return Hashers.xxh3_64(orderId);
    }

    /**
     * Phase 2/4 hot-path: hash orderId to fp32 only.
     * Must be paired with hashKey() for full pair.
     */
    public static int hashFingerprint(CharSequence orderId) {
        if (orderId == null || orderId.length() == 0) {
            return 0;
        }

        if (Hashers.isAllDigits(orderId)) {
            Hashers.MutableLong parsed = PARSE_SCRATCH.get();
            if (Hashers.tryParseUnsignedLong(orderId, parsed)) {
                return Hashers.mix32(parsed.value);
            }
        }

        return Hashers.xxh32(orderId, FP_SEED);
    }

    /**
     * Phase 4: Collision-guarded lookup check.
     * Use this in all open-addressed map implementations when comparing keys.
     * 
     * Returns true only if BOTH key64 AND fp32 match, providing 96-bit effective collision guard.
     */
    public static boolean matches(long key64a, int fp32a, long key64b, int fp32b) {
        return key64a == key64b && fp32a == fp32b;
    }

    public static final class OrderKey {
        public long key;
        public int fingerprint;

        public OrderKey() {
            this(0L, 0);
        }

        public OrderKey(long key, int fingerprint) {
            this.key = key;
            this.fingerprint = fingerprint;
        }

        /**
         * Phase 4: Explicit collision guard check.
         */
        public boolean matches(OrderKey other) {
            if (other == null) {
                return false;
            }
            return IdKeyCodec.matches(this.key, this.fingerprint, other.key, other.fingerprint);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof OrderKey)) return false;
            OrderKey that = (OrderKey) o;
            // Phase 4: Both key64 and fp32 must match for equality
            return key == that.key && fingerprint == that.fingerprint;
        }

        @Override
        public int hashCode() {
            // Phase 4: Combine both parts for HashMap bucket distribution
            long mix = key ^ (key >>> 33);
            mix = mix * 0xff51afd7ed558ccdL + fingerprint;
            return (int) (mix ^ (mix >>> 32));
        }
    }
}
