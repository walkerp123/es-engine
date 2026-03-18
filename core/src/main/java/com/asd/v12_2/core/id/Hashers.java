package com.asd.v12_2.core.id;

/**
 * Allocation-free hashing utilities for CharSequence inputs.
 * Phase 4 collision-guarded keying:
 * - XXH3_64 for the 64-bit key; XXH32 or Murmur3_32 for the 32-bit fingerprint.
 * - mix32(long) for numeric order IDs (fp32 from parsed value).
 */
public final class Hashers {

    private Hashers() {
    }

    private static final long PRIME64_1 = 0x9E3779B185EBCA87L;
    private static final long PRIME64_2 = 0xC2B2AE3D27D4EB4FL;
    private static final long PRIME64_3 = 0x165667B19E3779F9L;
    private static final long PRIME64_4 = 0x85EBCA77C2B2AE63L;
    private static final long PRIME64_5 = 0x27D4EB2F165667C5L;

    private static final int PRIME32_1 = 0x9E3779B1;
    private static final int PRIME32_2 = 0x85EBCA77;
    private static final int PRIME32_3 = 0xC2B2AE3D;
    private static final int PRIME32_4 = 0x27D4EB2F;
    private static final int PRIME32_5 = 0x165667B1;

    private static final long MAX_DIV_10 = Long.divideUnsigned(-1L, 10L);
    private static final int MAX_MOD_10 = (int) Long.remainderUnsigned(-1L, 10L);

    // Default XXH3 secret (192 bytes)
    private static final byte[] XXH3_SECRET = new byte[]{
            (byte) 0xb8, (byte) 0xfe, 0x6c, 0x39, 0x23, (byte) 0xa4, 0x4a, (byte) 0xbc,
            (byte) 0x9c, (byte) 0x86, (byte) 0xd4, (byte) 0xd5, 0x1b, 0x74, 0x40, (byte) 0xe0,
            (byte) 0xd3, (byte) 0xb0, (byte) 0xb6, 0x76, 0x18, (byte) 0xb4, (byte) 0x8d, 0x39,
            0x7a, 0x0e, 0x31, 0x65, (byte) 0xb4, (byte) 0xda, 0x65, (byte) 0xd9,
            (byte) 0xd9, (byte) 0xc0, 0x6c, 0x6a, 0x55, (byte) 0xb2, (byte) 0xdc, 0x4d,
            (byte) 0xe5, (byte) 0xc0, (byte) 0xcc, 0x0a, (byte) 0xa0, (byte) 0xd1, (byte) 0x9d, 0x6c,
            0x4f, (byte) 0x9f, (byte) 0x9d, (byte) 0xc7, (byte) 0xa5, (byte) 0x8f, 0x3d, 0x3c,
            0x6e, 0x1a, (byte) 0xd3, 0x73, (byte) 0xc8, (byte) 0xa0, (byte) 0xa0, (byte) 0xe1,
            0x7f, 0x0c, 0x7d, 0x58, (byte) 0xf0, (byte) 0xc9, 0x4c, (byte) 0x83,
            0x5d, 0x5e, 0x05, 0x0e, 0x38, 0x12, 0x60, 0x0a,
            0x5f, 0x14, (byte) 0xab, 0x4b, 0x1d, 0x50, (byte) 0xc4, 0x6f,
            0x2a, 0x5a, (byte) 0xd0, (byte) 0xe8, (byte) 0xf0, (byte) 0xc0, (byte) 0xe0, (byte) 0xe6,
            0x0f, (byte) 0xd2, 0x60, 0x21, (byte) 0x99, 0x4d, (byte) 0xdf, (byte) 0xea,
            0x6c, (byte) 0x89, 0x3a, 0x18, 0x48, (byte) 0x94, 0x6e, 0x6f,
            (byte) 0x9b, (byte) 0xd5, (byte) 0x9e, 0x2b, 0x06, (byte) 0x9c, 0x02, 0x4a,
            (byte) 0x9f, 0x09, 0x09, (byte) 0x83, 0x1b, (byte) 0x96, (byte) 0x9d, 0x3f,
            (byte) 0xec, (byte) 0x9f, (byte) 0xf0, (byte) 0x96, 0x0e, 0x2d, (byte) 0x8b, 0x0d,
            (byte) 0x81, 0x35, (byte) 0x97, (byte) 0xd7, (byte) 0x87, (byte) 0xf6, 0x19, (byte) 0xa6,
            0x7f, 0x6a, 0x54, 0x41, 0x27, (byte) 0xd5, 0x6f, 0x6e,
            (byte) 0xe3, 0x4c, 0x43, 0x2a, (byte) 0xc5, (byte) 0xc5, (byte) 0x8f, 0x1f,
            0x4d, (byte) 0xea, (byte) 0xa0, 0x66, (byte) 0xd0, (byte) 0xb9, 0x24, 0x2b,
            (byte) 0x84, 0x7d, (byte) 0xd2, 0x2d, 0x17, (byte) 0x9e, (byte) 0xc2, 0x12,
            0x2e, (byte) 0xab, (byte) 0xdb, 0x69, (byte) 0xd4, 0x4b, (byte) 0xdb, (byte) 0xbd,
            (byte) 0x9c, (byte) 0xd5, 0x05, 0x74, 0x7c, (byte) 0xac, (byte) 0xc0, 0x6e
    };

    public static long parseUnsignedLong(CharSequence s) {
        long result = 0L;
        for (int i = 0; i < s.length(); i++) {
            int digit = s.charAt(i) - '0';
            if (digit < 0 || digit > 9) {
                throw new NumberFormatException("Non-digit in numeric parse path");
            }
            if (Long.compareUnsigned(result, MAX_DIV_10) > 0
                    || (result == MAX_DIV_10 && digit > MAX_MOD_10)) {
                throw new NumberFormatException("Unsigned long overflow");
            }
            result = result * 10L + digit;
        }
        return result;
    }

    /**
     * Non-throwing unsigned-long parser. Returns false on overflow or non-digit input.
     */
    public static boolean tryParseUnsignedLong(CharSequence s, MutableLong out) {
        if (out == null || s == null || s.length() == 0) {
            return false;
        }
        long result = 0L;
        for (int i = 0; i < s.length(); i++) {
            int digit = s.charAt(i) - '0';
            if (digit < 0 || digit > 9) {
                return false;
            }
            if (Long.compareUnsigned(result, MAX_DIV_10) > 0
                    || (result == MAX_DIV_10 && digit > MAX_MOD_10)) {
                return false;
            }
            result = result * 10L + digit;
        }
        out.value = result;
        return true;
    }

    public static boolean isAllDigits(CharSequence s) {
        if (s == null || s.length() == 0) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    /**
     * Phase 4: Mix a 64-bit value (e.g. parsed numeric order ID) to a 32-bit fingerprint.
     * Used when order ID is fully numeric: fp32 = mix32(parsed).
     */
    public static int mix32(long v) {
        int h = (int) (v ^ (v >>> 32));
        h ^= (h >>> 15);
        h *= 0x2c1b3c6d;
        h ^= (h >>> 12);
        h *= 0x297a2d39;
        h ^= (h >>> 15);
        return h;
    }

    // Murmur3 32-bit constants (Phase 4 alternative fingerprint for non-numeric order IDs)
    private static final int M3_C1 = 0xcc9e2d51;
    private static final int M3_C2 = 0x1b873593;
    private static final int M3_F1 = 0x85ebca6b;
    private static final int M3_F2 = 0xc2b2ae35;

    /**
     * Phase 4: Murmur3 32-bit hash over CharSequence (UTF-16 as bytes).
     * Alternative to XXH32 for fp32 when order ID is non-numeric; use with XXH3_64 for 96-bit keying.
     */
    public static int murmur3_32(CharSequence s, int seed) {
        int lenBytes = s.length() << 1;
        int h = seed;
        int index = 0;

        while (index <= lenBytes - 4) {
            int k = fetch32(s, index);
            k *= M3_C1;
            k = Integer.rotateLeft(k, 15);
            k *= M3_C2;
            h ^= k;
            h = Integer.rotateLeft(h, 13);
            h = h * 5 + 0xe6546b64;
            index += 4;
        }

        int k = 0;
        int remaining = lenBytes - index;
        if (remaining >= 3) {
            k ^= (getByte(s, index + 2) & 0xFF) << 16;
        }
        if (remaining >= 2) {
            k ^= (getByte(s, index + 1) & 0xFF) << 8;
        }
        if (remaining >= 1) {
            k ^= getByte(s, index) & 0xFF;
            k *= M3_C1;
            k = Integer.rotateLeft(k, 15);
            k *= M3_C2;
            h ^= k;
        }

        h ^= lenBytes;
        h ^= h >>> 16;
        h *= M3_F1;
        h ^= h >>> 13;
        h *= M3_F2;
        h ^= h >>> 16;
        return h;
    }

    public static int xxh32(CharSequence s, int seed) {
        int lenBytes = s.length() << 1;
        int index = 0;
        int h32;

        if (lenBytes >= 16) {
            int v1 = seed + PRIME32_1 + PRIME32_2;
            int v2 = seed + PRIME32_2;
            int v3 = seed;
            int v4 = seed - PRIME32_1;

            int limit = lenBytes - 16;
            while (index <= limit) {
                v1 = round32(v1, fetch32(s, index));
                v2 = round32(v2, fetch32(s, index + 4));
                v3 = round32(v3, fetch32(s, index + 8));
                v4 = round32(v4, fetch32(s, index + 12));
                index += 16;
            }

            h32 = Integer.rotateLeft(v1, 1)
                    + Integer.rotateLeft(v2, 7)
                    + Integer.rotateLeft(v3, 12)
                    + Integer.rotateLeft(v4, 18);
        } else {
            h32 = seed + PRIME32_5;
        }

        h32 += lenBytes;

        while (index <= lenBytes - 4) {
            h32 = mixTail32(h32, fetch32(s, index));
            index += 4;
        }

        while (index < lenBytes) {
            int b = getByte(s, index) & 0xFF;
            h32 ^= b * PRIME32_5;
            h32 = Integer.rotateLeft(h32, 11) * PRIME32_1;
            index++;
        }

        h32 ^= h32 >>> 15;
        h32 *= PRIME32_2;
        h32 ^= h32 >>> 13;
        h32 *= PRIME32_3;
        h32 ^= h32 >>> 16;
        return h32;
    }

    public static long xxh3_64(CharSequence s) {
        int lenBytes = s.length() << 1;
        if (lenBytes <= 16) {
            return xxh3Len0to16(s, lenBytes);
        }
        if (lenBytes <= 128) {
            return xxh3Len17to128(s, lenBytes);
        }
        return xxh3Long(s, lenBytes);
    }

    private static long xxh3Len0to16(CharSequence s, int len) {
        if (len > 8) {
            long inputLo = fetch64(s, 0);
            long inputHi = fetch64(s, len - 8);
            long bitflip = fetch64(XXH3_SECRET, 24) ^ fetch64(XXH3_SECRET, 32);
            long keyed = (inputLo ^ (inputHi ^ bitflip));
            return xxh3Avalanche(len ^ (long) swap64(keyed) * PRIME64_1);
        }
        if (len >= 4) {
            long input1 = fetch32(s, 0) & 0xFFFFFFFFL;
            long input2 = fetch32(s, len - 4) & 0xFFFFFFFFL;
            long bitflip = (fetch32(XXH3_SECRET, 8) ^ fetch32(XXH3_SECRET, 12)) & 0xFFFFFFFFL;
            long keyed = (input1 + (input2 << 32)) ^ bitflip;
            return xxh3Avalanche(len ^ (keyed * PRIME64_1));
        }
        if (len > 0) {
            int c1 = getByte(s, 0) & 0xFF;
            int c2 = getByte(s, len >> 1) & 0xFF;
            int c3 = getByte(s, len - 1) & 0xFF;
            int combined = (c1 << 16) | (c2 << 8) | c3 | (len << 24);
            long bitflip = (fetch32(XXH3_SECRET, 0) ^ fetch32(XXH3_SECRET, 4)) & 0xFFFFFFFFL;
            return xxh3Avalanche(bitflip ^ combined);
        }
        return xxh3Avalanche(fetch64(XXH3_SECRET, 56));
    }

    private static long xxh3Len17to128(CharSequence s, int len) {
        long acc = len * PRIME64_1;
        int index = 0;
        int secretIndex = 0;
        while (index + 16 <= len) {
            long input1 = fetch64(s, index);
            long input2 = fetch64(s, index + 8);
            long secret1 = fetch64(XXH3_SECRET, secretIndex);
            long secret2 = fetch64(XXH3_SECRET, secretIndex + 8);
            acc += mix16B(input1, input2, secret1, secret2);
            index += 16;
            secretIndex = (secretIndex + 16) % (XXH3_SECRET.length - 16);
        }
        return xxh3Avalanche(acc);
    }

    private static long xxh3Long(CharSequence s, int lenBytes) {
        int nbBlocks = lenBytes / 64;
        long acc1 = PRIME64_1 + PRIME64_2;
        long acc2 = PRIME64_2;
        long acc3 = 0;
        long acc4 = -PRIME64_1;
        int secretIndex = 0;
        int index = 0;
        for (int i = 0; i < nbBlocks; i++) {
            acc1 = accumulate(acc1, s, index, secretIndex);
            acc2 = accumulate(acc2, s, index + 16, secretIndex + 16);
            acc3 = accumulate(acc3, s, index + 32, secretIndex + 32);
            acc4 = accumulate(acc4, s, index + 48, secretIndex + 48);
            index += 64;
            secretIndex = (secretIndex + 64) % (XXH3_SECRET.length - 64);
        }
        long acc = acc1 + acc2 + acc3 + acc4;
        acc = mergeAccs(acc, acc1, acc2, acc3, acc4);

        int remaining = lenBytes - (nbBlocks * 64);
        if (remaining > 0) {
            int start = lenBytes - 64;
            acc = accumulate(acc, s, start, XXH3_SECRET.length - 64);
        }
        acc = xxh3Avalanche(acc);
        acc += ((long) lenBytes * PRIME64_3);
        return xxh3Avalanche(acc);
    }

    private static long accumulate(long acc, CharSequence s, int offset, int secretOffset) {
        for (int i = 0; i < 4; i++) {
            long input1 = fetch64(s, offset + (i * 16));
            long input2 = fetch64(s, offset + (i * 16) + 8);
            long key1 = fetch64(XXH3_SECRET, secretOffset + (i * 16));
            long key2 = fetch64(XXH3_SECRET, secretOffset + (i * 16) + 8);
            acc += mix16B(input1, input2, key1, key2);
        }
        return acc;
    }

    private static long mergeAccs(long acc, long a1, long a2, long a3, long a4) {
        acc ^= rotl(a1 * PRIME64_1, 1) + a2 * PRIME64_4;
        acc ^= rotl(a3 * PRIME64_2, 7) + a4 * PRIME64_3;
        acc = acc * 9 + PRIME64_5;
        acc += 0x52dce729;
        return acc;
    }

    private static long mix16B(long input1, long input2, long secret1, long secret2) {
        long r1 = input1 ^ secret1;
        long r2 = input2 ^ secret2;
        long mul = r1 * r2;
        long folded = (mul ^ (mul >>> 47)) ^ (r2 * PRIME64_1);
        return folded;
    }

    private static long xxh3Avalanche(long h64) {
        h64 ^= h64 >>> 37;
        h64 *= 0x165667919E3779F9L;
        h64 ^= h64 >>> 32;
        return h64;
    }

    private static int round32(int acc, int input) {
        acc += input * PRIME32_2;
        acc = Integer.rotateLeft(acc, 13);
        acc *= PRIME32_1;
        return acc;
    }

    private static int mixTail32(int acc, int input) {
        acc ^= round32(0, input);
        acc = Integer.rotateLeft(acc, 17) * PRIME32_4;
        acc += PRIME32_5;
        return acc;
    }

    private static byte getByte(CharSequence s, int byteIndex) {
        int charIndex = byteIndex >>> 1;
        char c = s.charAt(charIndex);
        if ((byteIndex & 1) == 0) {
            return (byte) c;
        }
        return (byte) (c >>> 8);
    }

    private static int fetch32(CharSequence s, int offset) {
        int b0 = getByte(s, offset) & 0xFF;
        int b1 = getByte(s, offset + 1) & 0xFF;
        int b2 = getByte(s, offset + 2) & 0xFF;
        int b3 = getByte(s, offset + 3) & 0xFF;
        return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
    }

    private static long fetch64(CharSequence s, int offset) {
        long low = fetch32(s, offset) & 0xFFFFFFFFL;
        long high = fetch32(s, offset + 4) & 0xFFFFFFFFL;
        return low | (high << 32);
    }

    private static int fetch32(byte[] data, int offset) {
        int b0 = data[offset] & 0xFF;
        int b1 = data[offset + 1] & 0xFF;
        int b2 = data[offset + 2] & 0xFF;
        int b3 = data[offset + 3] & 0xFF;
        return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
    }

    private static long fetch64(byte[] data, int offset) {
        long low = fetch32(data, offset) & 0xFFFFFFFFL;
        long high = fetch32(data, offset + 4) & 0xFFFFFFFFL;
        return low | (high << 32);
    }

    public static final class MutableLong {
        public long value;
    }

    private static long rotl(long x, int r) {
        return (x << r) | (x >>> (64 - r));
    }

    private static long swap64(long x) {
        return Long.reverseBytes(x);
    }
}
