package com.asd.v12_2.core.lifecycle;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class EngineLifecycleFsmTest {

    @Test
    void transitionsThroughOperationalStates() {
        EngineLifecycleFsm fsm = new EngineLifecycleFsm();

        assertEquals(EngineLifecycleFsm.State.INIT, fsm.state());

        fsm.onBound(1L);
        assertEquals(EngineLifecycleFsm.State.WARMUP, fsm.state());
        assertEquals(EngineLifecycleFsm.Reason.STARTUP_WARMUP, fsm.lastReason());

        fsm.setStartupWarmupComplete(true, 2L);
        assertEquals(EngineLifecycleFsm.State.ACTIVE, fsm.state());
        assertEquals(EngineLifecycleFsm.Reason.OPERATOR_ENABLED, fsm.lastReason());

        fsm.setOperatorEnabled(false, 3L);
        assertEquals(EngineLifecycleFsm.State.READY, fsm.state());
        assertEquals(EngineLifecycleFsm.Reason.OPERATOR_DISABLED, fsm.lastReason());

        fsm.setOperatorEnabled(true, 4L);
        assertEquals(EngineLifecycleFsm.State.ACTIVE, fsm.state());
        assertEquals(4L, fsm.lastTransitionNs());
    }

    @Test
    void terminalStatesAreSticky() {
        EngineLifecycleFsm halted = new EngineLifecycleFsm();
        halted.onBound(1L);
        halted.setStartupWarmupComplete(true, 2L);
        halted.onHalt(3L);
        halted.setOperatorEnabled(false, 4L);
        halted.setStartupWarmupComplete(false, 5L);
        assertEquals(EngineLifecycleFsm.State.HALTED, halted.state());
        assertEquals(EngineLifecycleFsm.Reason.HALT_SIGNAL, halted.lastReason());

        EngineLifecycleFsm errored = new EngineLifecycleFsm();
        errored.onBound(1L);
        errored.setStartupWarmupComplete(true, 2L);
        errored.onError(EngineLifecycleFsm.Reason.RESYNC_TIMEOUT, 6L);
        errored.setOperatorEnabled(false, 7L);
        assertEquals(EngineLifecycleFsm.State.ERROR, errored.state());
        assertEquals(EngineLifecycleFsm.Reason.RESYNC_TIMEOUT, errored.lastReason());
    }
}
