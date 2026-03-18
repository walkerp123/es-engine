package com.asd.v12_2.core.integrity;

/**
 * Coordinates RESYNC lifecycle without altering integrity state space.
 */
final class ResyncController {

    private boolean active;
    private boolean snapshotRequested;
    private boolean snapshotInProgress;

    void begin() {
        active = true;
        snapshotRequested = false;
        snapshotInProgress = false;
    }

    void complete() {
        active = false;
        snapshotRequested = false;
        snapshotInProgress = false;
    }

    boolean isActive() {
        return active;
    }

    boolean isSnapshotRequested() {
        return snapshotRequested;
    }

    void markSnapshotRequested() {
        snapshotRequested = true;
    }

    void onSnapshotStart() {
        snapshotRequested = true;
        snapshotInProgress = true;
    }

    void onSnapshotEnd() {
        snapshotInProgress = false;
    }

    boolean isSnapshotInProgress() {
        return snapshotInProgress;
    }
}
