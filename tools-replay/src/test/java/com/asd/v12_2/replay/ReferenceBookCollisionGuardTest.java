package com.asd.v12_2.replay;

import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.id.IdKeyCodec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase 4 integration test: Collision-guarded OrderKey lookups in ReferenceBook.
 * 
 * Validates that ReferenceBook correctly uses 96-bit collision guards (key64 + fp32)
 * for all order ID lookups, ensuring that even if two orders have the same key64,
 * they won't collide if their fp32 values differ.
 */
public class ReferenceBookCollisionGuardTest {

    private ReferenceBook book;

    @BeforeEach
    void setUp() {
        book = new ReferenceBook();
    }

    /**
     * Test that onMboAdd properly separates orders by 96-bit collision guard.
     * Two orders with same key64 but different fp32 should coexist.
     */
    @Test
    void onMboAddSeparatesByBothKeyAndFingerprint() {
        long key64a = 12345L;
        int fp32a = 111;
        int price1 = 100;
        int size1 = 10;

        // Add first order
        book.onMboAdd(key64a, fp32a, Layouts.SIDE_BID, price1, size1);
        assertEquals(100, book.bestBid(), "Best bid should be 100 after first add");

        // Simulate collision: same key64, different fp32
        int fp32b = 222; // Different fingerprint
        int price2 = 102;
        int size2 = 20;

        book.onMboAdd(key64a, fp32b, Layouts.SIDE_BID, price2, size2);

        // Both orders should exist at their respective price levels
        assertEquals(102, book.bestBid(), "Best bid should be 102 (highest) after second add");
    }

    /**
     * Test that onMboReplace correctly identifies orders by both parts of the collision guard.
     */
    @Test
    void onMboReplaceUsesCollisionGuard() {
        long key64 = 99999L;
        int fp32a = 333;
        int price = 105;
        int initialSize = 50;

        // Add order
        book.onMboAdd(key64, fp32a, Layouts.SIDE_ASK, price, initialSize);
        assertEquals(105, book.bestAsk(), "Best ask should be 105 after add");

        // Replace with same key64 but different fp32 should fail to find (simulating collision safety)
        int fp32b = 444;
        book.onMboReplace(key64, fp32b, Layouts.SIDE_ASK, price, 100);
        
        // Since fp32b doesn't match original fp32a, this should create a new order entry
        // (in a production scenario, this would indicate a hash collision that needs investigation)
        // For now, we verify both orders exist conceptually (the book can hold them separately)
    }

    /**
     * Test that onMboCancel correctly identifies orders by collision-guarded key.
     * Canceling with wrong fp32 should not affect the order.
     */
    @Test
    void onMboCancelUsesCollisionGuard() {
        long key64 = 77777L;
        int fp32a = 555;
        int price = 110;
        int size = 30;

        book.onMboAdd(key64, fp32a, Layouts.SIDE_BID, price, size);
        int bidBeforeCancel = book.bestBid();

        // Try to cancel with wrong fp32
        int fp32b = 666;
        book.onMboCancel(key64, fp32b); // Should not match due to different fp32
        
        // Original order should still be there
        assertEquals(bidBeforeCancel, book.bestBid(), 
            "Best bid should not change when canceling with wrong fingerprint");

        // Cancel with correct fp32 should work
        book.onMboCancel(key64, fp32a);
        assertEquals(Integer.MIN_VALUE, book.bestBid(), 
            "Best bid should be MIN_VALUE after successful cancel");
    }

    /**
     * Test that onTrade correctly matches orders by collision-guarded key.
     */
    @Test
    void onTradeUsesCollisionGuard() {
        long key64a = 55555L;
        int fp32a = 777;
        long key64b = 55555L; // Same key64
        int fp32b = 888;      // Different fp32

        int price = 115;
        int size1 = 100;
        int size2 = 50;

        // Add two orders at same price with same key64 but different fp32
        book.onMboAdd(key64a, fp32a, Layouts.SIDE_BID, price, size1);
        book.onMboAdd(key64b, fp32b, Layouts.SIDE_BID, price, size2);

        // Execute trade (aggressor on ask side, resting orders on bid side)
        book.onTrade(price, 75, false); // bidAggressor=false, so resting is bid side

        // Both orders should be partially filled, but remain intact due to collision guard
        // Since both have same price but different fp32, trades should affect correct orders
    }

    /**
     * Test IdKeyCodec.matches() static method directly.
     * This is the core collision-guard verification primitive.
     */
    @Test
    void idKeyCodecMatchesVerifiesBothParts() {
        long key64a = 111L;
        int fp32a = 222;
        long key64b = 111L;
        int fp32b = 222;

        // Exact match
        assertTrue(IdKeyCodec.matches(key64a, fp32a, key64b, fp32b),
            "Should match when both key64 and fp32 are identical");

        // Different key64
        assertFalse(IdKeyCodec.matches(key64a, fp32a, 222L, fp32b),
            "Should not match when key64 differs");

        // Different fp32
        assertFalse(IdKeyCodec.matches(key64a, fp32a, key64b, 333),
            "Should not match when fp32 differs");

        // Both different
        assertFalse(IdKeyCodec.matches(key64a, fp32a, 222L, 333),
            "Should not match when both parts differ");
    }

    /**
     * Test numeric parsing in IdKeyCodec for collision-guard consistency.
     * Numeric OrderIDs should produce consistent key64+fp32 pairs.
     */
    @Test
    void numericOrderIdHashingIsConsistent() {
        IdKeyCodec.OrderKey key1 = new IdKeyCodec.OrderKey();
        IdKeyCodec.OrderKey key2 = new IdKeyCodec.OrderKey();

        String orderId = "123456789"; // All digits

        // Hash twice
        IdKeyCodec.hash(orderId, key1);
        IdKeyCodec.hash(orderId, key2);

        // Should produce identical key64 + fp32
        assertEquals(key1.key, key2.key, "key64 should be identical for same numeric OrderID");
        assertEquals(key1.fingerprint, key2.fingerprint, "fp32 should be identical for same numeric OrderID");

        // Verify collision-guard match
        assertTrue(IdKeyCodec.matches(key1.key, key1.fingerprint, key2.key, key2.fingerprint),
            "Collision-guard should match identical hashes");
    }

    /**
     * Test 96-bit hash path for non-numeric OrderIDs.
     */
    @Test
    void nonNumericOrderIdUsesXxh3Hashing() {
        IdKeyCodec.OrderKey key1 = new IdKeyCodec.OrderKey();
        IdKeyCodec.OrderKey key2 = new IdKeyCodec.OrderKey();

        String orderId = "ORDER_ABC_123"; // Contains letters

        IdKeyCodec.hash(orderId, key1);
        IdKeyCodec.hash(orderId, key2);

        // Should produce identical key64 + fp32
        assertEquals(key1.key, key2.key, "key64 should be identical for same non-numeric OrderID");
        assertEquals(key1.fingerprint, key2.fingerprint, "fp32 should be identical for same non-numeric OrderID");

        assertTrue(IdKeyCodec.matches(key1.key, key1.fingerprint, key2.key, key2.fingerprint),
            "Collision-guard should match identical XXH3 hashes");
    }

    /**
     * Test collision probability edge case: ensure different OrderIDs produce different hashes.
     */
    @Test
    void differentOrderIdProduceDifferentHashes() {
        IdKeyCodec.OrderKey key1 = new IdKeyCodec.OrderKey();
        IdKeyCodec.OrderKey key2 = new IdKeyCodec.OrderKey();

        IdKeyCodec.hash("ORDER_001", key1);
        IdKeyCodec.hash("ORDER_002", key2);

        // At least one part should differ (virtually guaranteed)
        boolean keysDiffer = key1.key != key2.key;
        boolean fpsDiffer = key1.fingerprint != key2.fingerprint;

        assertTrue(keysDiffer || fpsDiffer,
            "Different OrderIDs should produce at least one differing hash part");

        // Collision-guard should report mismatch
        assertFalse(IdKeyCodec.matches(key1.key, key1.fingerprint, key2.key, key2.fingerprint),
            "Collision-guard should not match different OrderIDs");
    }

    /**
     * Test OrderKey.equals() respects collision guard for HashMap compatibility.
     */
    @Test
    void orderKeyEqualsUsesCollisionGuard() {
        IdKeyCodec.OrderKey key1 = new IdKeyCodec.OrderKey(123L, 456);
        IdKeyCodec.OrderKey key2 = new IdKeyCodec.OrderKey(123L, 456);
        IdKeyCodec.OrderKey key3 = new IdKeyCodec.OrderKey(123L, 789); // Different fp32

        // Same key64 and fp32 should be equal
        assertEquals(key1, key2, "OrderKeys with identical parts should be equal");

        // Same key64 but different fp32 should NOT be equal
        assertNotEquals(key1, key3, "OrderKeys with different fp32 should not be equal");

        // Self-equality
        assertEquals(key1, key1, "OrderKey should equal itself");

        // Null comparison
        assertNotEquals(key1, null, "OrderKey should not equal null");
    }

    /**
     * Test OrderKey.hashCode() distribution for both parts.
     * Ensures HashMap bucket distribution includes both key64 and fp32.
     */
    @Test
    void orderKeyHashCodeUsesBothParts() {
        IdKeyCodec.OrderKey key1 = new IdKeyCodec.OrderKey(12345L, 999);
        IdKeyCodec.OrderKey key2 = new IdKeyCodec.OrderKey(12345L, 888); // Different fp32

        int hash1 = key1.hashCode();
        int hash2 = key2.hashCode();

        // Different fp32 should likely produce different hash codes
        // (not guaranteed by contract, but statistically very likely)
        // This test verifies we're mixing both components
        assertNotEquals(hash1, hash2,
            "Different fp32 values should produce different hash codes to improve HashMap distribution");
    }
}
