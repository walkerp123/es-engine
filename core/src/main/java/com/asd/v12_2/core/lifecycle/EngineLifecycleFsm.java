package com.asd.v12_2.core.lifecycle;

/**
 * Authoritative engine lifecycle owner for the normative INIT/WARMUP/READY/ACTIVE/HALTED/ERROR states.
 * Terminal states are sticky for the lifetime of the owning StrategyContext instance.
 */
public final class EngineLifecycleFsm {

    public enum State {
        INIT,
        WARMUP,
        READY,
        ACTIVE,
        HALTED,
        ERROR
    }

    public enum Reason {
        STARTUP,
        BOUND,
        STARTUP_WARMUP,
        OPERATOR_DISABLED,
        OPERATOR_ENABLED,
        HALT_SIGNAL,
        RESYNC_TIMEOUT,
        RELOAD_CIRCUIT_BREAKER
    }

    private State state = State.INIT;
    private Reason lastReason = Reason.STARTUP;
    private long lastTransitionNs;
    private boolean bound;
    private boolean operatorEnabled = true;
    private boolean startupWarmupComplete;

    public State state() {
        return state;
    }

    public Reason lastReason() {
        return lastReason;
    }

    public long lastTransitionNs() {
        return lastTransitionNs;
    }

    public boolean isActive() {
        return state == State.ACTIVE;
    }

    public void onBound(long nowNs) {
        bound = true;
        refresh(nowNs);
    }

    public void setOperatorEnabled(boolean enabled, long nowNs) {
        operatorEnabled = enabled;
        refresh(nowNs);
    }

    public void setStartupWarmupComplete(boolean complete, long nowNs) {
        startupWarmupComplete = complete;
        refresh(nowNs);
    }

    public void onHalt(long nowNs) {
        transitionTo(State.HALTED, Reason.HALT_SIGNAL, nowNs);
    }

    public void onError(Reason reason, long nowNs) {
        transitionTo(State.ERROR, reason, nowNs);
    }

    private void refresh(long nowNs) {
        if (state == State.HALTED || state == State.ERROR) {
            return;
        }
        if (!bound) {
            transitionTo(State.INIT, Reason.STARTUP, nowNs);
            return;
        }
        if (!startupWarmupComplete) {
            transitionTo(State.WARMUP, Reason.STARTUP_WARMUP, nowNs);
            return;
        }
        if (!operatorEnabled) {
            transitionTo(State.READY, Reason.OPERATOR_DISABLED, nowNs);
            return;
        }
        transitionTo(State.ACTIVE, Reason.OPERATOR_ENABLED, nowNs);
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
