package com.asd.v12_2.core.integrity;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataIntegrityReplayRebuildDisciplineTest {

    @Test
    void orphanUpdateMapsToStableBurstDedupClass() {
        assertEquals(DataIntegrityFsm.RebuildDedupClass.ORPHAN_BURST,
                DataIntegrityFsm.Reason.ORPHAN_UPDATE.rebuildDedupClass());
    }

    @Test
    void differentIntegrityReasonsCanOpenDifferentRebuildBursts() {
        assertEquals(DataIntegrityFsm.RebuildDedupClass.LIQUIDITY_BURST,
                DataIntegrityFsm.Reason.LIQUIDITY_MISMATCH.rebuildDedupClass());
        assertEquals(DataIntegrityFsm.RebuildDedupClass.RECOVERY_FAILURE,
                DataIntegrityFsm.Reason.RECOVERY_FAILED_NO_STABLE_OK_WINDOW.rebuildDedupClass());
        assertEquals(DataIntegrityFsm.RebuildDedupClass.HARD_FAULT,
                DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK.rebuildDedupClass());
        assertEquals(DataIntegrityFsm.RebuildDedupClass.HARD_FAULT,
                DataIntegrityFsm.Reason.SEQUENCE_GAP.rebuildDedupClass());
    }

    @Test
    void noneReasonIsNotValidForAutoRebuild() {
        assertFalse(DataIntegrityFsm.Reason.NONE.isValidAutoRebuildReason());
        assertFalse(DataIntegrityFsm.Reason.ORPHAN_UPDATE.isValidAutoRebuildReason());
        assertFalse(DataIntegrityFsm.Reason.LIQUIDITY_MISMATCH.isValidAutoRebuildReason());
        assertTrue(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST.isValidAutoRebuildReason());
        assertTrue(DataIntegrityFsm.Reason.RECOVERY_FAILED_NO_STABLE_OK_WINDOW.isValidAutoRebuildReason());
        assertTrue(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK.isValidAutoRebuildReason());
        assertTrue(DataIntegrityFsm.Reason.RECOVERY_FAILED_REPEATED_HARD_FAULT_AFTER_REBUILD.isValidAutoRebuildReason());
    }

    @Test
    void harderIntegrityReasonsEscalateAutoRebuildSeverity() {
        assertTrue(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST
                .isMaterialRebuildEscalationOver(DataIntegrityFsm.Reason.ORPHAN_UPDATE));
        assertTrue(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST
                .isMaterialRebuildEscalationOver(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST));
        assertTrue(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK
                .isMaterialRebuildEscalationOver(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_MISMATCH_BURST));
        assertTrue(DataIntegrityFsm.Reason.SEQUENCE_GAP
                .isMaterialRebuildEscalationOver(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_CROSSED_BOOK));
        assertFalse(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST
                .isMaterialRebuildEscalationOver(DataIntegrityFsm.Reason.RECOVERY_FAILED_PERSISTENT_ORPHAN_BURST));
    }
}
