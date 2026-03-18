package com.asd.v12_2.core.strategy;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GatesTest {

    @Test
    void allowsEntriesBasedOnSessionTimeOfDay() {
        long dayNs = 24L * 60L * 60L * 1_000_000_000L;
        long hourNs = 60L * 60L * 1_000_000_000L;
        long minuteNs = 60L * 1_000_000_000L;
        long sessionStartNs = 9L * hourNs + 30L * minuteNs;
        long sessionEndNs = 16L * hourNs;
        long lunchStartNs = 12L * hourNs;
        long lunchEndNs = 13L * hourNs;
        Gates gates = new Gates(true, true, sessionStartNs, sessionEndNs, lunchStartNs, lunchEndNs);

        long baseDay = 3L * dayNs;
        assertTrue(gates.allowEntries(baseDay + 10L * hourNs));
        assertFalse(gates.allowEntries(baseDay + 12L * hourNs + 30L * minuteNs));
        assertFalse(gates.allowEntries(baseDay + 8L * hourNs));
        assertFalse(gates.allowEntries(baseDay + 16L * hourNs + 30L * minuteNs));
    }
}
