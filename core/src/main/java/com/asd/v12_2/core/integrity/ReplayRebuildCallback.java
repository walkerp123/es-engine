package com.asd.v12_2.core.integrity;

/**
 * Callback for telemetry when ORPHAN_UPDATE or LIQUIDITY_MISMATCH occur during
 * replay rebuild (v12.2-BL). Integrity does not escalate; caller may count/log.
 */
public interface ReplayRebuildCallback {
    void onOrphanDuringRebuild();
    void onMismatchDuringRebuild();
}
