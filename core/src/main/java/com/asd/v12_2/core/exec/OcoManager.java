package com.asd.v12_2.core.exec;

import com.asd.v12_2.core.exec.ExecutionEngine.OrderStatusCode;
import com.asd.v12_2.core.exec.ExecutionEngine.IOrderUpdate;

/**
 * Minimal OCO/bracket tracker. Fixed fields only; no maps/allocations on hot path.
 * Phase 8 / Appendix A9: Partial fills trigger cancellation of the opposing exit for
 * the filled quantity — e.g. target partial fill reduces remainingSize, cancels the
 * stop order, and resubmits stop for the new remaining size (and vice versa for stop fills).
 */
final class OcoManager {

    static final String TARGET_CLIENT_ID = "tgt";
    static final String STOP_CLIENT_ID = "stp";

    private final ExecutionEngine.Gateway gateway;
    private final ExecutionEngine owner;

    private String targetOrderId;
    private String stopOrderId;
    private boolean active;
    private boolean targetActive;
    private boolean stopActive;
    private boolean pendingCancelTarget;
    private boolean pendingCancelStop;
    private boolean pendingResubmitTarget;
    private boolean pendingResubmitStop;
    private boolean stopRejectionHandled;  // Track if we've handled a stop rejection
    private boolean targetRejectionHandled; // §9.1: Track if we've notified target rejection fail-safe
    private boolean stopCancelledByOco;    // Track if stop was cancelled due to OCO (target fill)
    private int resubmitTargetSize;
    private int resubmitStopSize;
    private int targetPriceTicks;
    private int stopPriceTicks;
    private int stopLimitPriceTicks;
    private boolean exitIsBuy;
    private int remainingSize;
    private int targetFilled;
    private int stopFilled;

    OcoManager(ExecutionEngine.Gateway gateway, ExecutionEngine owner) {
        this.gateway = gateway;
        this.owner = owner;
    }

    /** Returns true if bracket is active (has working target or stop orders). */
    boolean isActive() {
        return active && (targetActive || stopActive || remainingSize > 0);
    }

    void openBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int stopLimitPriceTicks, int size) {
        // CRITICAL: If there's an active bracket with remaining size, cancel the other leg first!
        // This prevents orphan orders when a new bracket starts before the old one fully exits.
        if (active && remainingSize > 0) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] WARNING: Opening new bracket while previous bracket still active! "
                + "remainingSize=" + remainingSize + " targetOrderId=" + targetOrderId + " stopOrderId=" + stopOrderId
                + " - cancelling existing orders");
            // Try to cancel both legs to clean up
            if (targetOrderId != null && targetActive) {
                gateway.cancel(targetOrderId);
            }
            if (stopOrderId != null && stopActive) {
                gateway.cancel(stopOrderId);
            }
        }
        reset();
        active = true;
        targetActive = true;
        stopActive = true;
        this.exitIsBuy = exitIsBuy;
        this.targetPriceTicks = targetPriceTicks;
        this.stopPriceTicks = stopPriceTicks;
        this.stopLimitPriceTicks = stopLimitPriceTicks;
        this.remainingSize = Math.max(0, size);
        this.targetFilled = 0;
        this.stopFilled = 0;
        sendTarget(exitIsBuy, targetPriceTicks, size);
        sendStop(exitIsBuy, stopPriceTicks, stopLimitPriceTicks, size);
    }

    void onOrderUpdate(IOrderUpdate update) {
        if (!active || update == null) {
            return;
        }
        boolean isTarget = matches(TARGET_CLIENT_ID, targetOrderId, update.getClientId(), update.getOrderId());
        boolean isStop = matches(STOP_CLIENT_ID, stopOrderId, update.getClientId(), update.getOrderId());
        if (!isTarget && !isStop) {
            return;
        }
        if (isTarget && targetOrderId == null && update.getOrderId() != null) {
            targetOrderId = update.getOrderId();
            if (owner != null) owner.recordBracketAck();
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] targetOrderId set to: " + targetOrderId);
        }
        if (isStop && stopOrderId == null && update.getOrderId() != null) {
            stopOrderId = update.getOrderId();
            if (owner != null) owner.recordBracketAck();
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] stopOrderId set to: " + stopOrderId);
        }
        OrderStatusCode status = update.getStatus();
        if (isTarget) {
            if (pendingCancelTarget && targetOrderId != null && (status == null || status.isActive())) {
                gateway.cancel(targetOrderId);
                pendingCancelTarget = false;
            }
            if (update.getFilled() > targetFilled) {
                int delta = update.getFilled() - targetFilled;
                targetFilled = update.getFilled();
                onExitFill(delta, true);
            }
            targetActive = status != null && status.isActive();
            if (isFilled(update)) {
                stopCancelledByOco = true;  // Mark that stop is being cancelled due to target fill
                cancelStop();
                targetActive = false;
            } else if (status == OrderStatusCode.REJECTED || (status != null && !status.isActive())) {
                targetActive = false;
                pendingCancelTarget = false;
                if (status == OrderStatusCode.CANCELLED && owner != null) owner.recordBracketCancel();
                if (status == OrderStatusCode.REJECTED && remainingSize > 0 && !targetRejectionHandled) {
                    targetRejectionHandled = true;
                    if (owner != null) owner.notifyBracketPlacementFailed("target_rejected");
                }
            }
        }
        if (isStop) {
            if (pendingCancelStop && stopOrderId != null && (status == null || status.isActive())) {
                gateway.cancel(stopOrderId);
                pendingCancelStop = false;
            }
            if (update.getFilled() > stopFilled) {
                int delta = update.getFilled() - stopFilled;
                stopFilled = update.getFilled();
                if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] Stop partial/full fill: delta=" + delta
                    + " stopFilled=" + stopFilled + " remainingSize=" + remainingSize);
                onExitFill(delta, false);
            }
            stopActive = status != null && status.isActive();
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] Stop update: status=" + status + " isFilled=" + isFilled(update)
                + " stopActive=" + stopActive + " targetOrderId=" + targetOrderId);
            if (isFilled(update)) {
                if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] Stop FILLED - calling cancelTarget()");
                cancelTarget();
                stopActive = false;
            } else if (status == OrderStatusCode.REJECTED || status == OrderStatusCode.CANCELLED) {
                if (status == OrderStatusCode.CANCELLED && owner != null) owner.recordBracketCancel();
                // Stop order was rejected (e.g., price already through stop level)
                // or cancelled by simulator.
                // NOTE: We previously sent a fallback limit order here, but this caused phantom fills
                // in replay/simulation mode. The simulator cancels stops that are "already triggered"
                // and the fallback limit would fill immediately at the wrong price.
                // For now, we just log and let the position remain unprotected. In live trading,
                // this means manual intervention may be needed if a stop is genuinely rejected.
                if (remainingSize > 0 && !stopRejectionHandled && !stopCancelledByOco) {
                    stopRejectionHandled = true;
                    if (owner != null) owner.notifyBracketPlacementFailed("stop_rejected");
                    if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] Stop REJECTED/CANCELLED: exitIsBuy="
                        + exitIsBuy + " price=" + stopLimitPriceTicks + " size=" + remainingSize
                        + " - NOT sending fallback limit to prevent phantom fills in sim");
                }
                stopActive = false;
                pendingCancelStop = false;
            } else if (status != null && !status.isActive()) {
                stopActive = false;
                pendingCancelStop = false;
            }
        }
        if (!targetActive) {
            maybeResubmitTarget();
        }
        if (!stopActive) {
            maybeResubmitStop();
        }
        cleanupIfDone();
    }

    void onExecution(String orderId) {
        if (!active || orderId == null) {
            return;
        }
        if (orderId.equals(targetOrderId)) {
            stopCancelledByOco = true;  // Mark that stop is being cancelled due to target fill
            cancelStop();
            targetActive = false;
        } else if (orderId.equals(stopOrderId)) {
            cancelTarget();
            stopActive = false;
        }
        cleanupIfDone();
    }

    void cancelBracket() {
        if (!active) {
            return;
        }
        boolean cancelledAny = false;
        if (targetOrderId != null) {
            gateway.cancel(targetOrderId);
            cancelledAny = true;
        }
        if (stopOrderId != null) {
            gateway.cancel(stopOrderId);
            cancelledAny = true;
        }
        if (!cancelledAny) {
            if (owner != null) {
                owner.cancelAll();
            } else {
                gateway.cancelAll();
            }
        }
        reset();
    }

    void reset() {
        // SAFETY: Capture order IDs before logging/resetting since they'll be nulled
        String capturedTargetId = targetOrderId;
        String capturedStopId = stopOrderId;
        boolean wasActive = active;
        int wasRemainingSize = remainingSize;
        
        // Include caller info for debugging
        StackTraceElement[] stack = Thread.currentThread().getStackTrace();
        String caller = stack.length > 2 ? stack[2].getMethodName() : "unknown";
        String caller2 = stack.length > 3 ? stack[3].getMethodName() : "";
        
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] reset() called from " + caller + "/" + caller2
            + ". Previous targetOrderId=" + capturedTargetId + " stopOrderId=" + capturedStopId + " active=" + wasActive + " remainingSize=" + wasRemainingSize);

        if (wasActive) {
            if (capturedTargetId != null) {
                if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] SAFETY CANCEL target: " + capturedTargetId);
                gateway.cancel(capturedTargetId);
            }
            if (capturedStopId != null) {
                if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] SAFETY CANCEL stop: " + capturedStopId);
                gateway.cancel(capturedStopId);
            }
            // Sweep: if a resubmit was in flight (targetOrderId/stopOrderId already null),
            // the per-ID cancel above won't reach the new order. Fire cancelAll as a safety net.
            if (capturedTargetId == null || capturedStopId == null) {
                if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] SAFETY cancelAll sweep (resubmit may be in flight)");
                gateway.cancelAll();
            }
        }
        
        active = false;
        targetActive = false;
        stopActive = false;
        pendingCancelTarget = false;
        pendingCancelStop = false;
        pendingResubmitTarget = false;
        pendingResubmitStop = false;
        stopRejectionHandled = false;
        targetRejectionHandled = false;
        stopCancelledByOco = false;
        resubmitTargetSize = 0;
        resubmitStopSize = 0;
        targetOrderId = null;
        stopOrderId = null;
        remainingSize = 0;
        targetFilled = 0;
        stopFilled = 0;
        targetPriceTicks = 0;
        stopPriceTicks = 0;
        stopLimitPriceTicks = 0;
        exitIsBuy = false;
    }

    boolean hasActiveOrders() {
        return active;
    }

    private void cancelStop() {
        if (stopOrderId != null) {
            gateway.cancel(stopOrderId);
        } else {
            pendingCancelStop = true;
        }
        stopActive = false;
    }

    private void cancelTarget() {
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] cancelTarget() called: targetOrderId=" + targetOrderId + " targetActive=" + targetActive);
        if (targetOrderId != null) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] Sending CANCEL for target order: " + targetOrderId);
            gateway.cancel(targetOrderId);
        } else {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] targetOrderId is null, setting pendingCancelTarget=true");
            pendingCancelTarget = true;
        }
        targetActive = false;
    }

    /**
     * On partial or full fill of one leg: reduce remaining size and cancel/resubmit
     * the opposing exit for the filled quantity (Phase 8: partial fills cancel opposing exit).
     */
    private void onExitFill(int delta, boolean fromTarget) {
        if (delta <= 0) {
            return;
        }
        remainingSize = Math.max(0, remainingSize - delta);
        if (remainingSize == 0) {
            if (fromTarget) {
                cancelStop();
            } else {
                cancelTarget();
            }
            pendingResubmitTarget = false;
            pendingResubmitStop = false;
            // CRITICAL: Notify owner that bracket is fully exited so FSM can transition
            int totalFilled = targetFilled + stopFilled;
            owner.notifyBracketExit(totalFilled, fromTarget);
            return;
        }
        if (fromTarget) {
            scheduleResubmitStop(remainingSize);
        } else {
            scheduleResubmitTarget(remainingSize);
        }
    }

    private void scheduleResubmitTarget(int size) {
        resubmitTargetSize = size;
        pendingResubmitTarget = true;
        if (targetOrderId != null) {
            gateway.cancel(targetOrderId);
        } else {
            pendingCancelTarget = true;
        }
    }

    private void scheduleResubmitStop(int size) {
        resubmitStopSize = size;
        pendingResubmitStop = true;
        if (stopOrderId != null) {
            gateway.cancel(stopOrderId);
        } else {
            pendingCancelStop = true;
        }
    }

    private void maybeResubmitTarget() {
        if (!pendingResubmitTarget || resubmitTargetSize <= 0) {
            return;
        }
        sendTarget(exitIsBuy, targetPriceTicks, resubmitTargetSize);
        targetOrderId = null;
        targetFilled = 0;
        targetActive = true;
        pendingResubmitTarget = false;
    }

    private void maybeResubmitStop() {
        if (!pendingResubmitStop || resubmitStopSize <= 0) {
            return;
        }
        sendStop(exitIsBuy, stopPriceTicks, stopLimitPriceTicks, resubmitStopSize);
        stopOrderId = null;
        stopFilled = 0;
        stopActive = true;
        pendingResubmitStop = false;
    }

    private void sendTarget(boolean exitIsBuy, int targetPriceTicks, int size) {
        gateway.sendLimit(exitIsBuy, targetPriceTicks, size, TARGET_CLIENT_ID);
    }

    private void sendStop(boolean exitIsBuy, int stopPriceTicks, int stopLimitPriceTicks, int size) {
        gateway.sendStopLimit(exitIsBuy, stopPriceTicks, stopLimitPriceTicks, size, STOP_CLIENT_ID);
    }

    private void cleanupIfDone() {
        // CRITICAL: Only reset if remainingSize is 0 as well!
        // If orders become inactive but remainingSize > 0, we still have position
        // that needs protecting - don't reset state.
        if (!targetActive && !stopActive && !pendingCancelTarget && !pendingCancelStop
                && !pendingResubmitTarget && !pendingResubmitStop && remainingSize == 0) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] cleanupIfDone triggered reset: targetActive=" + targetActive + " stopActive=" + stopActive + " pendingCancelTarget=" + pendingCancelTarget + " pendingCancelStop=" + pendingCancelStop + " remainingSize=" + remainingSize);
            reset();
        } else if (!targetActive && !stopActive && !pendingCancelTarget && !pendingCancelStop
                && !pendingResubmitTarget && !pendingResubmitStop && remainingSize > 0) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[OcoManager] cleanupIfDone BLOCKED: orders inactive but remainingSize=" + remainingSize + " - position not fully exited");
        }
    }

    private static boolean matches(String expectedClientId, String knownOrderId, String clientId, String orderId) {
        if (clientId != null && expectedClientId.equals(clientId)) {
            return true;
        }
        return knownOrderId != null && knownOrderId.equals(orderId);
    }

    private static boolean isFilled(IOrderUpdate update) {
        if (update == null) {
            return false;
        }
        OrderStatusCode status = update.getStatus();
        if (status == OrderStatusCode.FILLED) {
            return true;
        }
        return update.getUnfilled() == 0 && update.getFilled() > 0 && status != OrderStatusCode.CANCELLED
                && status != OrderStatusCode.REJECTED;
    }
}
