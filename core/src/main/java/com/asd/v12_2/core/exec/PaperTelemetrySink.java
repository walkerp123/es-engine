package com.asd.v12_2.core.exec;

/**
 * Sink for paper execution telemetry: virtual entry/exit and P&L.
 */
public interface PaperTelemetrySink {
    /**
     * Called when a paper entry fills.
     *
     * @param entryNs         virtual entry fill time (event ns)
     * @param entryPriceTicks virtual entry fill price (ticks)
     * @param size            filled size
     */
    default void onPaperEntryFill(long entryNs, int entryPriceTicks, int size) {
    }

    /**
     * Called when a paper entry fills, including whether replay-soft handling was required.
     */
    default void onPaperEntryFill(long entryNs, int entryPriceTicks, int size,
                                  boolean replaySoftFill, String replaySoftMode) {
        onPaperEntryFill(entryNs, entryPriceTicks, size);
    }

    /**
     * Called when replay-only soft handling is armed for a short marketable paper entry.
     */
    default void onPaperReplaySoftEntryWindow(long entryNs, int entryPriceTicks, int size,
                                              long graceNs, int touchSlackTicks) {
    }

    /**
     * Called when replay-only soft handling converts a near-touch marketable paper entry into a fill.
     */
    default void onPaperReplaySoftEntryFill(long fillNs, int entryPriceTicks, int size) {
    }

    /**
     * Called when a paper trade completes (entry filled and OCO exited, or entry timed out).
     *
     * @param entryNs       virtual entry fill time (event ns)
     * @param exitNs        virtual exit time (event ns); same as entryNs if entry timed out
     * @param entryPriceTicks entry fill price (ticks)
     * @param exitPriceTicks  exit fill price (ticks); same as entry if timeout
     * @param exitReason    TARGET_HIT, STOP_HIT, ENTRY_TIMEOUT
     * @param pnlTicks      signed P&L in ticks
     * @param pnlUsd        P&L in USD (e.g. pnlTicks * tickSize * multiplier if available)
     */
    void onPaperTrade(long entryNs, long exitNs, int entryPriceTicks, int exitPriceTicks,
                      String exitReason, double pnlTicks, double pnlUsd);
}
