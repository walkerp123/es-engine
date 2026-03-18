package com.asd.v12_2.core.lifecycle;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class PositionExecutionFsmTest {

    @Test
    void transitionsThroughNominalExecutionStates() {
        PositionExecutionFsm fsm = new PositionExecutionFsm();

        assertEquals(PositionExecutionFsm.State.FLAT, fsm.state());

        fsm.onEntrySubmitted(true, 1L);
        assertEquals(PositionExecutionFsm.State.ENTRY_PENDING, fsm.state());
        assertEquals(PositionExecutionFsm.Reason.ENTRY_SUBMITTED, fsm.lastReason());

        fsm.onPositionOpened(1, 2L);
        assertEquals(PositionExecutionFsm.State.LONG_OPEN, fsm.state());

        fsm.onExitOrdersWorking(3L);
        assertEquals(PositionExecutionFsm.State.EXIT_PENDING, fsm.state());

        fsm.onFlat(PositionExecutionFsm.Reason.EXIT_FILLED, 4L);
        assertEquals(PositionExecutionFsm.State.FLAT, fsm.state());
        assertEquals(PositionExecutionFsm.Reason.EXIT_FILLED, fsm.lastReason());
    }

    @Test
    void reconcileHandlesTerminalAndObservedStates() {
        PositionExecutionFsm fsm = new PositionExecutionFsm();

        fsm.onEntrySubmitted(false, 1L);
        fsm.onErrorRecovery(PositionExecutionFsm.Reason.ERROR_DIVERGENCE, 2L);
        assertEquals(PositionExecutionFsm.State.ERROR_RECOVERY, fsm.state());

        fsm.reconcile(-1, false, true, 3L);
        assertEquals(PositionExecutionFsm.State.ERROR_RECOVERY, fsm.state(), "terminal recovery state should hold while exposure remains");

        fsm.reconcile(0, false, false, 4L);
        assertEquals(PositionExecutionFsm.State.FLAT, fsm.state());
        assertEquals(PositionExecutionFsm.Reason.FLAT_CONFIRMED, fsm.lastReason());
    }
}
