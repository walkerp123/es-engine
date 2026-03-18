package com.asd.v12_2.core.book;

/**
 * Snapshot applier placeholder. Integrates with {@link OrderBookMboWindow} to reset book state.
 */
public final class SnapshotApplier {
    private final OrderBookMboWindow book;
    private boolean inProgress;

    public SnapshotApplier(OrderBookMboWindow book) {
        this.book = book;
    }

    public void begin() {
        inProgress = true;
        book.endReplayRecovery();
        book.clear();
    }

    public void beginReplayRebuild() {
        inProgress = true;
        book.clearForReplayRebuild();
        book.beginReplayRecovery();
    }

    public void clear() {
        book.endReplayRecovery();
        book.clear();
    }

    public void clearForReplayRebuild() {
        book.clearForReplayRebuild();
        book.beginReplayRecovery();
    }

    public void end() {
        inProgress = false;
        book.endReplayRecovery();
    }

    public boolean inProgress() {
        return inProgress;
    }

    public boolean applyOrder(long key, int fp, int priceTick, int size, boolean isBid) {
        if (!inProgress) {
            return false;
        }
        return book.onOrder(key, fp, priceTick, size, isBid);
    }
}
