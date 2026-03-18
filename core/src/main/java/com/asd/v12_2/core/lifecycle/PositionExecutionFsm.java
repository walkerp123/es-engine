package com.asd.v12_2.core.lifecycle;

/**
 * Authoritative owner for the normative position/execution lifecycle.
 * This FSM represents one-position-at-a-time execution state at the strategy/runtime boundary.
 */
public final class PositionExecutionFsm {

    public enum State {
        FLAT,
        ENTRY_PENDING,
        LONG_OPEN,
        SHORT_OPEN,
        EXIT_PENDING,
        FLATTENING,
        ERROR_RECOVERY
    }

    public enum Reason {
        STARTUP,
        ENTRY_SUBMITTED,
        ENTRY_CANCELLED,
        ENTRY_REJECTED,
        POSITION_OPENED,
        EXIT_ORDERS_ACTIVE,
        EXIT_FILLED,
        FLAT_CONFIRMED,
        FLATTEN_REQUESTED,
        ERROR_DIVERGENCE,
        BRACKET_FAILED
    }

    private State state = State.FLAT;
    private Reason lastReason = Reason.STARTUP;
    private long lastTransitionNs;
    private int directionSign;

    public State state() {
        return state;
    }

    public Reason lastReason() {
        return lastReason;
    }

    public long lastTransitionNs() {
        return lastTransitionNs;
    }

    public void onEntrySubmitted(boolean isBuy, long nowNs) {
        directionSign = isBuy ? 1 : -1;
        transitionTo(State.ENTRY_PENDING, Reason.ENTRY_SUBMITTED, nowNs);
    }

    public void onEntryCancelled(Reason reason, long nowNs) {
        directionSign = 0;
        transitionTo(State.FLAT, reason != null ? reason : Reason.ENTRY_CANCELLED, nowNs);
    }

    public void onPositionOpened(int signedPosition, long nowNs) {
        if (signedPosition == 0) {
            return;
        }
        directionSign = Integer.signum(signedPosition);
        if (state == State.EXIT_PENDING) {
            return;
        }
        transitionTo(directionSign > 0 ? State.LONG_OPEN : State.SHORT_OPEN, Reason.POSITION_OPENED, nowNs);
    }

    public void onExitOrdersWorking(long nowNs) {
        if (directionSign == 0 && state != State.ENTRY_PENDING) {
            return;
        }
        transitionTo(State.EXIT_PENDING, Reason.EXIT_ORDERS_ACTIVE, nowNs);
    }

    public void onFlattening(long nowNs) {
        transitionTo(State.FLATTENING, Reason.FLATTEN_REQUESTED, nowNs);
    }

    public void onErrorRecovery(Reason reason, long nowNs) {
        transitionTo(State.ERROR_RECOVERY, reason != null ? reason : Reason.ERROR_DIVERGENCE, nowNs);
    }

    public void onFlat(Reason reason, long nowNs) {
        directionSign = 0;
        transitionTo(State.FLAT, reason != null ? reason : Reason.FLAT_CONFIRMED, nowNs);
    }

    public void reconcile(int position, boolean entryPending, boolean exitOrdersActive, long nowNs) {
        if (position == 0 && !entryPending && !exitOrdersActive) {
            onFlat(Reason.FLAT_CONFIRMED, nowNs);
            return;
        }
        if ((state == State.FLATTENING || state == State.ERROR_RECOVERY) && (position != 0 || entryPending || exitOrdersActive)) {
            return;
        }
        if (position != 0) {
            onPositionOpened(position, nowNs);
            if (exitOrdersActive) {
                onExitOrdersWorking(nowNs);
            }
            return;
        }
        if (entryPending) {
            transitionTo(State.ENTRY_PENDING, Reason.ENTRY_SUBMITTED, nowNs);
            return;
        }
        if (exitOrdersActive) {
            transitionTo(State.EXIT_PENDING, Reason.EXIT_ORDERS_ACTIVE, nowNs);
        }
    }

    private void transitionTo(State next, Reason reason, long nowNs) {
        if (next == state) {
            if (reason != null) {
                lastReason = reason;
            }
            return;
        }
        state = next;
        if (reason != null) {
            lastReason = reason;
        }
        if (nowNs > 0L) {
            lastTransitionNs = nowNs;
        }
    }
}
