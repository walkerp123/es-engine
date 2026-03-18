package com.asd.v12_2.core.replay;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.integrity.ReplayRebuildCallback;

/**
 * Replay-only coordinator that rebuilds a consistent order book from the replay stream
 * (bootstrap window when no snapshot callback exists), then transitions integrity RESYNC → OK.
 * v12.2-BL Option A: deterministic recovery so signals are no longer gated forever.
 */
public final class ReplaySnapshotRebuildCoordinator implements ReplayRebuildCallback {

    private static final int MIN_VALID_BOOTSTRAP_EVENTS = 2;

    public enum Phase {
        /** Not rebuilding. */
        IDLE,
        /** Book cleared, about to collect. */
        RESETTING,
        /** Collecting depth/MBO events into empty book. */
        BOOTSTRAP,
        /** Checking book sanity. */
        VALIDATING,
        /** Holdoff before declaring OK. */
        HOLDOFF,
        /** Rebuild done, integrity moved to OK. */
        COMPLETE
    }

    private final RebuildPolicy policy;
    private Phase phase = Phase.IDLE;
    private long bootstrapStartNs = 0L;
    private int bootstrapEventCount = 0;
    private long holdoffEndNs = 0L;
    private int bootstrapRetries = 0;
    private long rebuildCompleteNs = 0L;
    private long eventVersion = 0L;
    private String latestEventLogLine = "[ASD][REPLAY_REBUILD] phase=IDLE";
    private String lastValidationReason = "NONE";
    private int lastValidatedBestBid = Integer.MIN_VALUE;
    private int lastValidatedBestAsk = Integer.MAX_VALUE;
    private int lastValidatedSpread = -1;
    private int lastValidatedBidDepth = 0;
    private int lastValidatedAskDepth = 0;
    private int lastValidatedBookSize = 0;

    /** Orphan updates observed during rebuild (count only; no integrity escalation). */
    private int orphanCountDuringRebuild = 0;
    /** Liquidity mismatches observed during rebuild (count only). */
    private int mismatchCountDuringRebuild = 0;

    public ReplaySnapshotRebuildCoordinator(RebuildPolicy policy) {
        this.policy = policy != null ? policy : RebuildPolicy.defaults();
    }

    public boolean rebuildInProgress() {
        return phase != Phase.IDLE && phase != Phase.COMPLETE;
    }

    public Phase getPhase() {
        return phase;
    }

    public int getOrphanCountDuringRebuild() {
        return orphanCountDuringRebuild;
    }

    public int getMismatchCountDuringRebuild() {
        return mismatchCountDuringRebuild;
    }

    public long getRebuildCompleteNs() {
        return rebuildCompleteNs;
    }

    public long getEventVersion() {
        return eventVersion;
    }

    public String latestEventLogLine() {
        return latestEventLogLine;
    }

    public int getBootstrapEventCount() {
        return bootstrapEventCount;
    }

    public int getBootstrapRetries() {
        return bootstrapRetries;
    }

    public String getLastValidationReason() {
        return lastValidationReason;
    }

    @Override
    public void onOrphanDuringRebuild() {
        if (rebuildInProgress()) {
            orphanCountDuringRebuild++;
        }
    }

    @Override
    public void onMismatchDuringRebuild() {
        if (rebuildInProgress()) {
            mismatchCountDuringRebuild++;
        }
    }

    /**
     * Start rebuild: clear book and begin bootstrap window.
     * Caller must ensure we are in replay mode and RESYNC.
     */
    public void beginRebuild(long nowNs, OrderBookMboWindow book, Runnable bookClear) {
        if (book == null) {
            return;
        }
        phase = Phase.RESETTING;
        orphanCountDuringRebuild = 0;
        mismatchCountDuringRebuild = 0;
        bootstrapRetries = 0;
        rebuildCompleteNs = 0L;
        bootstrapStartNs = nowNs;
        bootstrapEventCount = 0;
        holdoffEndNs = 0L;
        resetValidationSnapshot();
        if (bookClear != null) {
            bookClear.run();
        } else {
            book.clearForReplayRebuild();
        }
        phase = Phase.BOOTSTRAP;
        publishEvent(String.format(
                "[ASD][REPLAY_REBUILD] start phase=BOOTSTRAP bootstrapMs=%d bootstrapMinEvents=%d holdoffMs=%d maxRetries=%d",
                policy.bootstrapMs,
                policy.bootstrapMinEvents,
                policy.resyncHoldoffMs,
                policy.maxBootstrapRetries));
    }

    /** Called for each MBO/depth event during dispatch. Advances bootstrap or no-op. */
    public void onMboEvent(long nowNs) {
        if (phase != Phase.BOOTSTRAP) {
            return;
        }
        bootstrapEventCount++;
    }

    /**
     * Called from Engine on each interval. Drives phase: bootstrap end → validate → holdoff → complete.
     * Uses event time (nowNs) for deterministic timing.
     */
    public void onInterval(long nowNs, DataIntegrityFsm integrity, OrderBookMboWindow book,
                           Runnable onComplete) {
        if (integrity == null || book == null) {
            return;
        }
        switch (phase) {
            case IDLE:
            case COMPLETE:
                return;
            case BOOTSTRAP: {
                long elapsedNs = nowNs - bootstrapStartNs;
                boolean byTime = elapsedNs >= policy.bootstrapNs();
                boolean byEvents = policy.bootstrapMinEvents > 0 && bootstrapEventCount >= policy.bootstrapMinEvents;
                if (byTime || byEvents) {
                    phase = Phase.VALIDATING;
                }
                break;
            }
            case VALIDATING: {
                ValidationSnapshot snapshot = validateBook(book);
                captureValidationSnapshot(snapshot);
                if (snapshot.valid) {
                    phase = Phase.HOLDOFF;
                    holdoffEndNs = nowNs + policy.resyncHoldoffNs();
                    publishEvent(String.format(
                            "[ASD][REPLAY_REBUILD] validated phase=HOLDOFF bootstrapEvents=%d retries=%d holdoffMs=%d bestBid=%d bestAsk=%d spread=%d bidDepth=%d askDepth=%d bookSize=%d orphanDuringRebuild=%d mismatchDuringRebuild=%d",
                            bootstrapEventCount,
                            bootstrapRetries,
                            policy.resyncHoldoffMs,
                            snapshot.bestBid,
                            snapshot.bestAsk,
                            snapshot.spread,
                            snapshot.bidDepth,
                            snapshot.askDepth,
                            snapshot.bookSize,
                            orphanCountDuringRebuild,
                            mismatchCountDuringRebuild));
                } else {
                    if (bootstrapRetries < policy.maxBootstrapRetries) {
                        bootstrapRetries++;
                        phase = Phase.BOOTSTRAP;
                        bootstrapStartNs = nowNs;
                        bootstrapEventCount = 0;
                        book.clearForReplayRebuild();
                        publishEvent(String.format(
                                "[ASD][REPLAY_REBUILD] retry phase=BOOTSTRAP attempt=%d reason=%s bestBid=%d bestAsk=%d spread=%d bidDepth=%d askDepth=%d bookSize=%d orphanDuringRebuild=%d mismatchDuringRebuild=%d",
                                bootstrapRetries,
                                snapshot.reason,
                                snapshot.bestBid,
                                snapshot.bestAsk,
                                snapshot.spread,
                                snapshot.bidDepth,
                                snapshot.askDepth,
                                snapshot.bookSize,
                                orphanCountDuringRebuild,
                                mismatchCountDuringRebuild));
                    } else {
                        phase = Phase.IDLE;
                        publishEvent(String.format(
                                "[ASD][REPLAY_REBUILD] failed phase=IDLE retries=%d reason=%s bestBid=%d bestAsk=%d spread=%d bidDepth=%d askDepth=%d bookSize=%d orphanDuringRebuild=%d mismatchDuringRebuild=%d",
                                bootstrapRetries,
                                snapshot.reason,
                                snapshot.bestBid,
                                snapshot.bestAsk,
                                snapshot.spread,
                                snapshot.bidDepth,
                                snapshot.askDepth,
                                snapshot.bookSize,
                                orphanCountDuringRebuild,
                                mismatchCountDuringRebuild));
                    }
                }
                break;
            }
            case HOLDOFF:
                if (nowNs >= holdoffEndNs) {
                    rebuildCompleteNs = nowNs;
                    phase = Phase.COMPLETE;
                    publishEvent(completionLogLine(book));
                    integrity.forceResyncComplete(nowNs);
                    if (onComplete != null) {
                        onComplete.run();
                    }
                }
                break;
            default:
                break;
        }
    }

    /** Deterministic replay rebuild needs a two-sided top of book with real depth and at least two bootstrap events. */
    private ValidationSnapshot validateBook(OrderBookMboWindow book) {
        if (bootstrapEventCount < Math.max(MIN_VALID_BOOTSTRAP_EVENTS, policy.bootstrapMinEvents)) {
            return ValidationSnapshot.invalid("insufficient_bootstrap_events", book);
        }
        int bestBid = book.bestBid();
        int bestAsk = book.bestAsk();
        if (bestBid == Integer.MIN_VALUE || bestAsk == Integer.MAX_VALUE) {
            String reason = bestBid == Integer.MIN_VALUE ? "missing_best_bid" : "missing_best_ask";
            return ValidationSnapshot.invalid(reason, book);
        }
        if (bestBid >= bestAsk) {
            return ValidationSnapshot.invalid("crossed_or_locked_book", book);
        }
        int bidDepth = book.depthAt(true, bestBid);
        int askDepth = book.depthAt(false, bestAsk);
        if (bidDepth <= 0) {
            return ValidationSnapshot.invalid("missing_best_bid_depth", book);
        }
        if (askDepth <= 0) {
            return ValidationSnapshot.invalid("missing_best_ask_depth", book);
        }
        if (book.size() < 2) {
            return ValidationSnapshot.invalid("insufficient_live_orders", book);
        }
        return ValidationSnapshot.valid(book);
    }

    /** Log summary at rebuild completion (bestBid, bestAsk, spread, depth, time taken). */
    public String completionLogLine(OrderBookMboWindow book) {
        if (book == null) {
            return "[ASD][REPLAY_REBUILD] complete phase=COMPLETE";
        }
        int bestBid = book.bestBid();
        int bestAsk = book.bestAsk();
        int spread = (bestBid != Integer.MIN_VALUE && bestAsk != Integer.MAX_VALUE)
                ? bestAsk - bestBid
                : -1;
        int bidDepth = bestBid != Integer.MIN_VALUE ? book.depthAt(true, bestBid) : 0;
        int askDepth = bestAsk != Integer.MAX_VALUE ? book.depthAt(false, bestAsk) : 0;
        int bookSize = book.size();
        long timeMs = rebuildCompleteNs > 0 && bootstrapStartNs > 0
                ? (rebuildCompleteNs - bootstrapStartNs) / 1_000_000L
                : 0L;
        return String.format(
                "[ASD][REPLAY_REBUILD] complete phase=COMPLETE bestBid=%d bestAsk=%d spread=%d bidDepth=%d askDepth=%d bookSize=%d bootstrapEvents=%d retries=%d timeMs=%d orphanDuringRebuild=%d mismatchDuringRebuild=%d",
                bestBid, bestAsk, spread, bidDepth, askDepth, bookSize, bootstrapEventCount, bootstrapRetries, timeMs,
                orphanCountDuringRebuild, mismatchCountDuringRebuild);
    }

    /** Reset to IDLE (e.g. when leaving replay or starting a new rebuild). */
    public void reset() {
        phase = Phase.IDLE;
        bootstrapStartNs = 0L;
        bootstrapEventCount = 0;
        holdoffEndNs = 0L;
        bootstrapRetries = 0;
        rebuildCompleteNs = 0L;
        orphanCountDuringRebuild = 0;
        mismatchCountDuringRebuild = 0;
        resetValidationSnapshot();
        publishEvent("[ASD][REPLAY_REBUILD] phase=IDLE");
    }

    private void captureValidationSnapshot(ValidationSnapshot snapshot) {
        lastValidationReason = snapshot.reason;
        lastValidatedBestBid = snapshot.bestBid;
        lastValidatedBestAsk = snapshot.bestAsk;
        lastValidatedSpread = snapshot.spread;
        lastValidatedBidDepth = snapshot.bidDepth;
        lastValidatedAskDepth = snapshot.askDepth;
        lastValidatedBookSize = snapshot.bookSize;
    }

    private void resetValidationSnapshot() {
        lastValidationReason = "NONE";
        lastValidatedBestBid = Integer.MIN_VALUE;
        lastValidatedBestAsk = Integer.MAX_VALUE;
        lastValidatedSpread = -1;
        lastValidatedBidDepth = 0;
        lastValidatedAskDepth = 0;
        lastValidatedBookSize = 0;
    }

    private void publishEvent(String line) {
        eventVersion++;
        latestEventLogLine = line;
    }

    private static final class ValidationSnapshot {
        private final boolean valid;
        private final String reason;
        private final int bestBid;
        private final int bestAsk;
        private final int spread;
        private final int bidDepth;
        private final int askDepth;
        private final int bookSize;

        private ValidationSnapshot(boolean valid, String reason, int bestBid, int bestAsk,
                                   int spread, int bidDepth, int askDepth, int bookSize) {
            this.valid = valid;
            this.reason = reason;
            this.bestBid = bestBid;
            this.bestAsk = bestAsk;
            this.spread = spread;
            this.bidDepth = bidDepth;
            this.askDepth = askDepth;
            this.bookSize = bookSize;
        }

        private static ValidationSnapshot valid(OrderBookMboWindow book) {
            return build(true, "OK", book);
        }

        private static ValidationSnapshot invalid(String reason, OrderBookMboWindow book) {
            return build(false, reason, book);
        }

        private static ValidationSnapshot build(boolean valid, String reason, OrderBookMboWindow book) {
            int bestBid = book != null ? book.bestBid() : Integer.MIN_VALUE;
            int bestAsk = book != null ? book.bestAsk() : Integer.MAX_VALUE;
            int spread = (bestBid != Integer.MIN_VALUE && bestAsk != Integer.MAX_VALUE) ? bestAsk - bestBid : -1;
            int bidDepth = (book != null && bestBid != Integer.MIN_VALUE) ? book.depthAt(true, bestBid) : 0;
            int askDepth = (book != null && bestAsk != Integer.MAX_VALUE) ? book.depthAt(false, bestAsk) : 0;
            int bookSize = book != null ? book.size() : 0;
            return new ValidationSnapshot(valid, reason, bestBid, bestAsk, spread, bidDepth, askDepth, bookSize);
        }
    }
}
