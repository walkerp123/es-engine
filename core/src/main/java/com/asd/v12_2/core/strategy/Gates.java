package com.asd.v12_2.core.strategy;

/**
 * Session/time gating helper. Currently a thin wrapper over boolean flags; extend as needed.
 */
public final class Gates {
    private final boolean sessionGating;
    private final boolean blockLunch;
    private final long sessionStartNs;
    private final long sessionEndNs;
    private final long lunchStartNs;
    private final long lunchEndNs;

    public Gates(boolean sessionGating, boolean blockLunch, long sessionStartNs, long sessionEndNs, long lunchStartNs,
                 long lunchEndNs) {
        this.sessionGating = sessionGating;
        this.blockLunch = blockLunch;
        this.sessionStartNs = sessionStartNs;
        this.sessionEndNs = sessionEndNs;
        this.lunchStartNs = lunchStartNs;
        this.lunchEndNs = lunchEndNs;
    }

    public boolean allowEntries(long nowNs) {
        if (!sessionGating) {
            return true;
        }
        long timeOfDayNs = floorMod(nowNs, 24L * 60L * 60L * 1_000_000_000L);
        if (!withinWindow(timeOfDayNs, sessionStartNs, sessionEndNs)) {
            return false;
        }
        if (blockLunch && lunchStartNs >= 0 && lunchEndNs >= 0
                && withinWindow(timeOfDayNs, lunchStartNs, lunchEndNs)) {
            return false;
        }
        return true;
    }

    private boolean withinWindow(long timeOfDayNs, long startNs, long endNs) {
        if (startNs < 0 || endNs < 0) {
            return true;
        }
        if (startNs <= endNs) {
            return timeOfDayNs >= startNs && timeOfDayNs <= endNs;
        }
        return timeOfDayNs >= startNs || timeOfDayNs <= endNs;
    }

    private long floorMod(long x, long y) {
        long r = x % y;
        return (r >= 0) ? r : r + y;
    }
}
