package com.asd.v12_2.core.exec;

import java.util.UUID;
import java.util.function.LongSupplier;

/**
 * Execution layer: translates high-level intents into concrete order actions.
 * §10.1: Supported entry type is limit only ({@link Gateway#sendLimit}); marketability is defined
 * by the caller via the TTL passed to {@link #executeEntry} (e.g. shorter TTL for marketable intent).
 * Phase 8 / Appendix A9: processes immutable {@link OrderIntent}, strict risk, and synthetic OCO
 * (STOP + TARGET) when in IN_TRADE. Partial fills trigger cancellation of the opposing exit
 * for the filled quantity (see {@link OcoManager}). §10.3: Reconciliation and divergence
 * (no gateway update within {@link #checkReconciliation}) trigger ERROR_RECOVERY (flatten).
 */
public final class ExecutionEngine {

    /**
     * Listener for execution events like entry fills and bracket exits.
     */
    public interface ExecutionListener {
        default void onEntrySubmitted(boolean isBuy, int priceTicks, int size, long submitNs) {}
        void onEntryFilled(int filledQty, boolean isBuy, int fillPriceTicks);
        /** Called when an entry expires without any fill and no live order remains working. */
        default void onEntryExpiredNoFill(long nowNs) {}
        /** Called when OCO bracket fully exits (target or stop filled). */
        void onBracketExited(int filledQty, boolean targetHit);
        /** §9.1 Fail-safe: called when exit placement fails (e.g. target or stop rejected) with position remaining. */
        void onBracketPlacementFailed(String reason);
    }

    private static final long CANCEL_ALL_COOLDOWN_NS = 500_000_000L;
    /** §10.3: No gateway update for this long → treat as divergence, enter ERROR_RECOVERY (flatten). */
    private static final long RECONCILE_TIMEOUT_NS = 60L * 1_000_000_000L;
    public static final String ENTRY_CLIENT_ID = "entry";

    private final Gateway gateway;
    private final OcoManager ocoManager;
    private final LongSupplier clockNs;
    private final String instanceId = UUID.randomUUID().toString().substring(0, 8);
    private ExecutionListener listener;
    private RiskManager riskManager; // Phase 8: Optional strict risk enforcement
    private boolean autoBracketEnabled; // Phase 8: Auto-submit OCO on entry fill (IN_TRADE)
    private int autoBracketTargetTicks; // Target price (absolute) for auto-bracket
    private int autoBracketStopTicks; // Stop price (absolute) for auto-bracket
    private int autoBracketStopLimitTicks; // Stop limit price (absolute) for auto-bracket
    private boolean autoBracketUseOffsets; // If true, above ticks are offsets from entry price
    private String alias;
    private double tickSize = 1.0;
    private boolean workingOrder;
    private int currentPosition;
    private int referencePriceTicks = Integer.MIN_VALUE;
    private String entryOrderId;
    private String entryClientId = ENTRY_CLIENT_ID;
    private boolean entryActive;
    private boolean entryFillNotified;  // Track whether we've notified listener for this entry's fill
    private boolean entryIsBuy;
    private int entryTotalQty;
    private int entryFilledQty;
    private int entryPriceTicks;
    private long entryExpireNs;
    private long lastExchangeTimeNs;  // Track last known exchange time for lock release
    private long entrySendTimeNs;     // §10.3: When entry was sent (for divergence detection)
    private long lastEntryUpdateNs;  // §10.3: Last gateway callback for entry (0 until first update)
    private volatile boolean cancelAllInProgress = false;  // Single-consumer pattern flag
    private long lastCancelAllNs;
    private long cancelAllRequested;
    private long cancelAllSuppressedCooldown;
    private long cancelAllSuppressedNoWorkingOrders;
    /** §11.3 Execution counters (minimum) for telemetry. */
    private long orderAcks;
    private long orderCancels;
    private long orderFills;
    private long lastOrderActionTimestampNs;

    public ExecutionEngine(Gateway gateway) {
        this(gateway, () -> 0L);
    }

    public ExecutionEngine(Gateway gateway, LongSupplier clockNs) {
        this.gateway = gateway;
        this.clockNs = clockNs != null ? clockNs : () -> 0L;
        this.ocoManager = new OcoManager(gateway, this);
        this.autoBracketEnabled = false; // Default: manual bracket placement
        GlobalTradingLock.setClock(this.clockNs);
    }

    /**
     * Phase 8: Enable strict risk enforcement.
     * @param riskManager RiskManager with configured limits (inventory, losses, trade rate)
     */
    public void setRiskManager(RiskManager riskManager) {
        this.riskManager = riskManager;
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] RiskManager enabled for instance " + instanceId);
    }

    /**
     * Phase 8: Configure auto-bracket with absolute tick prices and enable OCO on entry fill.
     */
    public void configureAutoBracket(int targetTicks, int stopTriggerTicks, int stopLimitTicks) {
        this.autoBracketTargetTicks = targetTicks;
        this.autoBracketStopTicks = stopTriggerTicks;
        this.autoBracketStopLimitTicks = stopLimitTicks;
        this.autoBracketUseOffsets = false;
        this.autoBracketEnabled = true;
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] Auto-bracket ENABLED (absolute): target=" + targetTicks 
            + " stop=" + stopTriggerTicks + " stopLimit=" + stopLimitTicks);
    }

    /**
     * Phase 8 / Appendix A9: Configure auto-bracket with offsets from entry fill price.
     * When entry fills, target = entryPriceTicks + sign*targetOffset, stop = entryPriceTicks - sign*stopOffset.
     * Enables synthetic OCO (STOP + TARGET) immediately when entering IN_TRADE.
     */
    public void configureAutoBracketWithOffsets(int targetTicksOffset, int stopTicksOffset, int stopLimitTicksOffset) {
        this.autoBracketTargetTicks = targetTicksOffset;
        this.autoBracketStopTicks = stopTicksOffset;
        this.autoBracketStopLimitTicks = stopLimitTicksOffset;
        this.autoBracketUseOffsets = true;
        this.autoBracketEnabled = true;
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] Auto-bracket ENABLED (offsets): targetOff=" + targetTicksOffset 
            + " stopOff=" + stopTicksOffset + " stopLimitOff=" + stopLimitTicksOffset);
    }

    public boolean isAutoBracketEnabled() {
        return autoBracketEnabled;
    }

    /**
     * Phase 8: Disable automatic OCO submission.
     */
    public void disableAutoBracket() {
        this.autoBracketEnabled = false;
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] Auto-bracket DISABLED");
    }

    public void setListener(ExecutionListener listener) {
        this.listener = listener;
    }

    public void setInstrument(String alias, double tickSize) {
        this.alias = alias;
        this.tickSize = tickSize > 0.0 ? tickSize : 1.0;
    }

    /**
     * Process an immutable OrderIntent (NEW → limit, CANCEL → cancel, REPLACE → replace).
     * Phase 8: entry orders should use {@link #executeEntry(OrderIntent, long, long)} for risk checks and TTL.
     */
    public void execute(OrderIntent intent) {
        if (intent == null) {
            return;
        }
        switch (intent.type) {
            case NEW:
                executeNew(intent.isBuy, intent.price, intent.size, intent.clientId);
                break;
            case CANCEL:
                executeCancel(intent.orderId);
                break;
            case REPLACE:
                executeReplace(intent.orderId, intent.price);
                break;
            default:
                break;
        }
    }

    /**
     * Execute entry from an immutable OrderIntent. Phase 8 / Appendix A9: applies risk check
     * (inventory 1, max consec losses 3, 10 trades/5min), then sends limit order with TTL.
     * On fill, synthetic OCO (STOP + TARGET) is submitted when auto-bracket is enabled.
     */
    public void executeEntry(OrderIntent intent, long ttlNs, long nowNs) {
        if (intent == null || intent.type != OrderIntent.Type.NEW) {
            return;
        }
        String clientId = intent.clientId != null ? intent.clientId : ENTRY_CLIENT_ID;
        executeEntry(intent.isBuy, intent.price, intent.size, clientId, ttlNs, nowNs);
    }

    public void executeNew(boolean isBuy, int priceTicks, int size, String clientId) {
        gateway.sendLimit(isBuy, priceTicks, size, clientId);
        workingOrder = true;
    }

    public void executeEntry(boolean isBuy, int priceTicks, int size, String clientId, long ttlNs, long nowNs) {
        // CRITICAL: Block new entry if there's already an active entry!
        // The ExecutionEngine can only track ONE entry at a time. Allowing a second entry
        // would overwrite entryClientId/entryOrderId, causing the first entry's fill
        // to not be recognized (isEntryUpdate returns false), so no brackets placed.
        if (entryActive) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] executeEntry BLOCKED: entryActive=true");
            return;
        }
        // CRITICAL: Block new entry if bracket orders are still active!
        // This prevents multiple entries from overlapping when one trade's brackets are working.
        if (ocoManager.isActive()) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] executeEntry BLOCKED: ocoManager.isActive=true");
            return;
        }
        
        // Phase 8: STRICT RISK CHECK
        if (riskManager != null) {
            RiskManager.RiskResult riskResult = riskManager.checkNewOrder(isBuy, size, nowNs);
            if (riskResult != RiskManager.RiskResult.ALLOW) {
                if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] executeEntry BLOCKED by RiskManager: " 
                    + riskResult + " reason=" + riskManager.lastReason());
                return;
            }
        }
        
        // CRITICAL: Global lock check - prevents phantom fills from other instances!
        // If another instance holds the lock, we block. If unlocked, we acquire it.
        if (GlobalTradingLock.isLockedByOther(alias, instanceId)) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] executeEntry BLOCKED: global lock held by " 
                + GlobalTradingLock.getOwner(alias));
            return;
        }
        // Acquire global lock before sending order (pass exchange time for replay mode cooldown)
        long effectiveNowNs = resolveNow(nowNs);
        if (!GlobalTradingLock.acquire(alias, instanceId, "executeEntry", effectiveNowNs)) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] executeEntry BLOCKED: failed to acquire global lock (cooldown)");
            return;
        }
        String effectiveClientId = clientId != null ? clientId : ENTRY_CLIENT_ID;
        entryClientId = effectiveClientId;
        entryOrderId = null;
        entryActive = true;
        entryFillNotified = false;  // Reset for new entry
        entryIsBuy = isBuy;
        entryFilledQty = 0;
        entryPriceTicks = priceTicks;
        entryTotalQty = Math.max(0, size);
        entryExpireNs = ttlNs > 0L && effectiveNowNs > 0L ? effectiveNowNs + ttlNs : 0L;
        lastExchangeTimeNs = effectiveNowNs;  // Track for lock release
        entrySendTimeNs = effectiveNowNs;
        lastEntryUpdateNs = 0L;  // Reset until first gateway update
        if (listener != null) {
            listener.onEntrySubmitted(isBuy, priceTicks, size, effectiveNowNs);
        }
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] executeEntry SENDING: alias=" + alias + " instanceId=" + instanceId 
            + " isBuy=" + isBuy + " price=" + priceTicks + " size=" + size);
        lastOrderActionTimestampNs = effectiveNowNs;
        gateway.sendLimit(isBuy, priceTicks, size, effectiveClientId);
        workingOrder = true;
    }

    public void placeBracket(boolean exitIsBuy, int targetPriceTicks, int stopPriceTicks, int size) {
        // Guard against placing a new bracket while one is still active with remaining size
        if (ocoManager.isActive()) {
            if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] WARNING: placeBracket called while OcoManager still active! "
                + "Cancelling existing bracket first.");
            ocoManager.cancelBracket();
        }
        ocoManager.openBracket(exitIsBuy, targetPriceTicks, stopPriceTicks, stopPriceTicks, size);
        workingOrder = true;
    }

    public void cancelBracketOrders() {
        ocoManager.cancelBracket();
        workingOrder = false;
    }

    public void onOrderUpdate(IOrderUpdate update) {
        if (update == null) {
            return;
        }
        ocoManager.onOrderUpdate(update);
        boolean isEntry = isEntryUpdate(update);
        if (isEntry) {
            long nowNs = resolveNow(0L);
            lastEntryUpdateNs = nowNs;  // §10.3: Reconciliation - we received gateway callback
            if (entryOrderId == null && update.getOrderId() != null) {
                entryOrderId = update.getOrderId();
                orderAcks++;
                if (nowNs > 0L) {
                    lastOrderActionTimestampNs = nowNs;
                }
            }
            OrderStatusCode status = update.getStatus();
            if (status == OrderStatusCode.CANCELLED || status == OrderStatusCode.REJECTED) {
                orderCancels += (status == OrderStatusCode.CANCELLED ? 1 : 0);
                if (nowNs > 0L) {
                    lastOrderActionTimestampNs = nowNs;
                }
            }
            if (update.getUnfilled() >= 0) {
                int total = update.getFilled() + update.getUnfilled();
                if (total > entryTotalQty) {
                    entryTotalQty = total;
                }
            }
            int prevFilled = entryFilledQty;
            if (update.getFilled() > entryFilledQty) {
                entryFilledQty = update.getFilled();
            }
            if (status != null && !status.isActive()) {
                entryActive = false;
                workingOrder = false;
            }
            boolean justFilled = status == OrderStatusCode.FILLED || (update.getUnfilled() == 0 && update.getFilled() > 0);
            if (justFilled) {
                entryActive = false;
                workingOrder = false;
            }
            // Auto-bracket: place on first confirmed fill (entryFilledQty transitions from 0).
            // Bracket uses entryFilledQty which is set from the order update's high-water mark,
            // not from accumulated execution sizes, so it cannot double-count.
            if (prevFilled == 0 && entryFilledQty > 0 && autoBracketEnabled
                    && autoBracketTargetTicks != 0 && autoBracketStopTicks != 0 && !ocoManager.isActive()
                    && entryPriceTicks > 0) {
                boolean exitIsBuy = !entryIsBuy;
                int sign = entryIsBuy ? 1 : -1;
                int targetTicks = autoBracketUseOffsets
                    ? entryPriceTicks + sign * autoBracketTargetTicks
                    : autoBracketTargetTicks;
                int stopTicks = autoBracketUseOffsets
                    ? entryPriceTicks - sign * autoBracketStopTicks
                    : autoBracketStopTicks;
                int stopLimitTicks = autoBracketUseOffsets
                    ? entryPriceTicks - sign * autoBracketStopLimitTicks
                    : autoBracketStopLimitTicks;
                if (targetTicks <= 0 || stopTicks <= 0 || stopLimitTicks <= 0) {
                    if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] AUTO-BRACKET SKIPPED: invalid prices target="
                        + targetTicks + " stop=" + stopTicks + " stopLimit=" + stopLimitTicks + " entryPrice=" + entryPriceTicks);
                } else {
                    ocoManager.openBracket(exitIsBuy, targetTicks, stopTicks, stopLimitTicks, entryFilledQty);
                    if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] AUTO-BRACKET submitted: target=" + targetTicks
                        + " stop=" + stopTicks + " size=" + entryFilledQty);
                }
            }
        }
    }

    public void onExecution(String orderId) {
        if (orderId == null) {
            return;
        }
        ocoManager.onExecution(orderId);
    }

    public void onExecution(IExecutionUpdate update) {
        if (update == null) {
            return;
        }
        long nowNs = resolveNow(0L);
        orderFills++;
        if (nowNs > 0L) {
            lastOrderActionTimestampNs = nowNs;
        }
        boolean isEntryExecution = entryOrderId != null && entryOrderId.equals(update.getOrderId()) && update.getSize() > 0;
        if (isEntryExecution) {
            int thisFillSize = update.getSize();
            // Fill quantity tracking is handled by onOrderUpdate (idempotent high-water-mark).
            // Only update entryPriceTicks here — the execution carries the actual fill price
            // which onOrderUpdate does not provide reliably.
            if (update.getPrice() > 0 && tickSize > 0) {
                int fillPriceTicks = (int) Math.round(update.getPrice() / tickSize);
                if (fillPriceTicks != entryPriceTicks) {
                    if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] Entry fill price differs from limit: limitTicks=" 
                        + entryPriceTicks + " fillTicks=" + fillPriceTicks + " fillPrice=" + update.getPrice());
                    entryPriceTicks = fillPriceTicks;
                }
            }
            if (!entryFillNotified && listener != null) {
                entryFillNotified = true;
                if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] Notifying entry fill: size=" + thisFillSize 
                    + " price=" + entryPriceTicks);
                if (riskManager != null) {
                    riskManager.recordEntryFill(entryIsBuy, thisFillSize);
                }
                listener.onEntryFilled(thisFillSize, entryIsBuy, entryPriceTicks);
            }
        }
        ocoManager.onExecution(update.getOrderId());
    }
    
    /**
     * Update the current exchange time (should be called on each tick/event).
     * This is used for the global lock cooldown in replay mode.
     */
    public void updateExchangeTime(long exchangeTimeNs) {
        if (exchangeTimeNs > 0) {
            this.lastExchangeTimeNs = exchangeTimeNs;
        }
    }

    /**
     * Called by OcoManager when bracket fully exits (target or stop completely filled).
     * This notifies the listener so FSM can transition out of IN_TRADE state.
     */
    void notifyBracketExit(int filledQty, boolean targetHit) {
        workingOrder = false;
        entryActive = false;
        entryFillNotified = false;
        entryFilledQty = 0;
        entryOrderId = null;
        // Release global lock so the next entry can proceed
        GlobalTradingLock.release(alias, instanceId, lastExchangeTimeNs);
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] notifyBracketExit: filledQty=" + filledQty + " targetHit=" + targetHit
            + " alias=" + alias + " instanceId=" + instanceId + " exchangeTimeNs=" + lastExchangeTimeNs);
        if (listener != null) {
            listener.onBracketExited(filledQty, targetHit);
        }
    }

    /** §9.1 Fail-safe: OcoManager calls when a bracket leg is rejected and position remains. */
    void notifyBracketPlacementFailed(String reason) {
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] notifyBracketPlacementFailed: " + reason);
        if (listener != null) {
            listener.onBracketPlacementFailed(reason);
        }
    }

    /**
     * §10.3 Reconciliation: If entry was sent but no gateway update received for RECONCILE_TIMEOUT_NS,
     * treat as divergence, run deterministic safe action (flatten), and return true.
     * Call from Engine/StrategyContext on interval using the injected event/local clock.
     */
    public boolean checkReconciliation(long nowNs) {
        if (!entryActive || entryOrderId == null) {
            return false;
        }
        long now = resolveNow(nowNs);
        if (now <= 0L) {
            return false;
        }
        long lastActivity = lastEntryUpdateNs > 0L ? lastEntryUpdateNs : entrySendTimeNs;
        if (now - lastActivity <= RECONCILE_TIMEOUT_NS) {
            return false;
        }
        if (GlobalTradingLock.DEBUG) GlobalTradingLock.log("[ExecutionEngine] ERROR_RECOVERY: no gateway update for entry " + entryOrderId
            + " for " + ((now - lastActivity) / 1_000_000_000L) + "s -> flatten");
        flatten();
        entryActive = false;
        workingOrder = false;
        entryOrderId = null;
        entryExpireNs = 0L;
        entrySendTimeNs = 0L;
        lastEntryUpdateNs = 0L;
        return true;
    }

    public void executeCancel(String orderId) {
        if (orderId == null) {
            return;
        }
        gateway.cancel(orderId);
        workingOrder = false;
    }

    public void executeReplace(String orderId, int newPriceTicks) {
        if (orderId == null) {
            return;
        }
        gateway.replace(orderId, newPriceTicks);
    }

    /**
     * Cancel all working entry orders. Does NOT cancel bracket (stop/target) orders.
     * Bracket orders should only be cancelled via cancelBracketOrders() when 
     * explicitly closing a position.
     */
    public void cancelAll() {
        // SINGLE-CONSUMER: Called from Engine consumer thread only
        if (cancelAllInProgress) {
            return;
        }
        cancelAllInProgress = true;
        try {
            cancelAllRequested++;
            // Only consider entry orders, not bracket orders
            if (!workingOrder && !entryActive) {
                cancelAllSuppressedNoWorkingOrders++;
                return;
            }
            long nowNs = resolveNow(0L);
            if (nowNs <= 0L) {
                return;
            }
            if (nowNs - lastCancelAllNs < CANCEL_ALL_COOLDOWN_NS) {
                cancelAllSuppressedCooldown++;
                return;
            }
            lastCancelAllNs = nowNs;
            workingOrder = false;
            entryActive = false;
            entryExpireNs = 0L;
            // NOTE: DO NOT cancel bracket orders here!
            // cancelAll() is for cancelling entry orders only.
            // Bracket orders protect an open position and should only be
            // cancelled via cancelBracketOrders() when explicitly closing.
            // Cancel entry order specifically if we have the ID
            if (entryOrderId != null) {
                gateway.cancel(entryOrderId);
            } else {
                // Fallback: gateway cancelAll - but this may cancel brackets at gateway level
                // This is acceptable as a safety measure, and OcoManager will receive updates
                gateway.cancelAll();
            }
        } finally {
            cancelAllInProgress = false;
        }
    }

    public EntryCancelResult cancelEntryIfExpired(long nowNs) {
        if (!entryActive) {
            return EntryCancelResult.NOT_EXPIRED;
        }
        if (entryExpireNs <= 0L || nowNs < entryExpireNs) {
            return EntryCancelResult.NOT_EXPIRED;
        }
        boolean partial = entryFilledQty > 0;
        if (entryOrderId != null) {
            gateway.cancel(entryOrderId);
        } else {
            gateway.cancelAll();
        }
        entryActive = false;
        workingOrder = false;
        entryExpireNs = 0L;
        return partial ? EntryCancelResult.CANCELLED_PARTIAL : EntryCancelResult.CANCELLED_NO_FILL;
    }

    /** Engine-owned order status codes (Bookmap-agnostic). */
    public enum OrderStatusCode {
        WORKING,
        CANCELLED,
        FILLED,
        INACTIVE,
        REJECTED,
        PENDING_CANCEL,
        PENDING_SUBMIT,
        PENDING_MODIFY,
        SUSPENDED,
        DISCONNECTED,
        UNKNOWN;

        public boolean isActive() {
            switch (this) {
                case WORKING:
                case PENDING_CANCEL:
                case PENDING_SUBMIT:
                case PENDING_MODIFY:
                case SUSPENDED:
                case DISCONNECTED:
                    return true;
                default:
                    return false;
            }
        }
    }

    /** Read-only view for zero-GC pooled slots; OrderUpdate and Engine pool slots implement this. */
    public interface IOrderUpdate {
        long getOrderKey();
        int getFingerprint();
        String getOrderId();
        String getClientId();
        boolean isBuy();
        int getFilled();
        int getUnfilled();
        double getAverageFillPrice();
        OrderStatusCode getStatus();
    }

    /** Read-only view for zero-GC pooled slots. */
    public interface IExecutionUpdate {
        long getOrderKey();
        int getFingerprint();
        String getOrderId();
        int getSize();
        double getPrice();
    }

    /** Read-only view for zero-GC pooled slots. */
    public interface IStatusUpdate {
        double getRealizedPnl();
        int getPosition();
        double getAveragePrice();
    }

    /** Engine-owned order update DTO. */
    public static final class OrderUpdate implements IOrderUpdate {
        public final long orderKey;
        public final int fingerprint;
        public final String orderId;
        public final String clientId;
        public final boolean isBuy;
        public final int filled;
        public final int unfilled;
        public final double averageFillPrice;
        public final OrderStatusCode status;

        public OrderUpdate(long orderKey, int fingerprint, String orderId, boolean isBuy, int filled, int unfilled,
                           double averageFillPrice, OrderStatusCode status) {
            this(orderKey, fingerprint, orderId, null, isBuy, filled, unfilled, averageFillPrice, status);
        }

        public OrderUpdate(long orderKey, int fingerprint, String orderId, String clientId, boolean isBuy, int filled,
                           int unfilled, double averageFillPrice, OrderStatusCode status) {
            this.orderKey = orderKey;
            this.fingerprint = fingerprint;
            this.orderId = orderId;
            this.clientId = clientId;
            this.isBuy = isBuy;
            this.filled = filled;
            this.unfilled = unfilled;
            this.averageFillPrice = averageFillPrice;
            this.status = status;
        }

        @Override public long getOrderKey() { return orderKey; }
        @Override public int getFingerprint() { return fingerprint; }
        @Override public String getOrderId() { return orderId; }
        @Override public String getClientId() { return clientId; }
        @Override public boolean isBuy() { return isBuy; }
        @Override public int getFilled() { return filled; }
        @Override public int getUnfilled() { return unfilled; }
        @Override public double getAverageFillPrice() { return averageFillPrice; }
        @Override public OrderStatusCode getStatus() { return status; }
    }

    /** Engine-owned execution DTO. */
    public static final class ExecutionUpdate implements IExecutionUpdate {
        public final long orderKey;
        public final int fingerprint;
        public final String orderId;
        public final int size;
        public final double price;

        public ExecutionUpdate(long orderKey, int fingerprint, String orderId, int size, double price) {
            this.orderKey = orderKey;
            this.fingerprint = fingerprint;
            this.orderId = orderId;
            this.size = size;
            this.price = price;
        }

        @Override public long getOrderKey() { return orderKey; }
        @Override public int getFingerprint() { return fingerprint; }
        @Override public String getOrderId() { return orderId; }
        @Override public int getSize() { return size; }
        @Override public double getPrice() { return price; }
    }

    /** Engine-owned account/position status DTO. */
    public static final class StatusUpdate implements IStatusUpdate {
        public final double realizedPnl;
        public final int position;
        public final double averagePrice;

        public StatusUpdate(double realizedPnl, int position, double averagePrice) {
            this.realizedPnl = realizedPnl;
            this.position = position;
            this.averagePrice = averagePrice;
        }

        @Override public double getRealizedPnl() { return realizedPnl; }
        @Override public int getPosition() { return position; }
        @Override public double getAveragePrice() { return averagePrice; }
    }

    /**
     * Flatten/cancel safety hook invoked on integrity/risk halt.
     * CRITICAL: Must cancel bracket orders explicitly before resetting, otherwise
     * we can orphan stop orders if cancelAll() is suppressed by cooldown.
     */
    public void flatten() {
        // Cancel bracket orders explicitly first - this ensures stop/target are
        // cancelled even if cancelAll() would be suppressed by cooldown.
        ocoManager.cancelBracket();
        cancelAll();
        if (currentPosition != 0) {
            boolean buy = currentPosition < 0;
            int price = referencePriceTicks != Integer.MIN_VALUE
                    ? referencePriceTicks + (buy ? 100 : -100)
                    : (buy ? Integer.MAX_VALUE / 4 : Integer.MIN_VALUE / 4);
            gateway.flattenPosition(buy, Math.abs(currentPosition), price);
            currentPosition = 0;
        }
        // Note: ocoManager.cancelBracket() already calls reset(), so no need for extra reset
    }

    public boolean hasWorkingOrder() {
        return workingOrder;
    }

    /** Check if there's an active entry order (sent but not yet filled/cancelled). */
    public boolean hasActiveEntry() {
        return entryActive;
    }

    public void clearWorkingFlag() {
        workingOrder = false;
    }

    public long cancelAllRequested() {
        return cancelAllRequested;
    }

    public long cancelAllSuppressedCooldown() {
        return cancelAllSuppressedCooldown;
    }

    public long cancelAllSuppressedNoWorkingOrders() {
        return cancelAllSuppressedNoWorkingOrders;
    }

    /** §11.3: Called by OcoManager when a bracket order is acked (orderId assigned). */
    void recordBracketAck() {
        orderAcks++;
        long nowNs = resolveNow(0L);
        if (nowNs > 0L) {
            lastOrderActionTimestampNs = nowNs;
        }
    }

    /** §11.3: Called by OcoManager when a bracket order is cancelled. */
    void recordBracketCancel() {
        orderCancels++;
        long nowNs = resolveNow(0L);
        if (nowNs > 0L) {
            lastOrderActionTimestampNs = nowNs;
        }
    }

    /** §11.3: Total order acks (entry + bracket). */
    public long getOrderAcks() { return orderAcks; }

    /** §11.3: Total order cancels (entry + bracket). */
    public long getOrderCancels() { return orderCancels; }

    /** §11.3: Total fill events (entry + bracket legs). */
    public long getOrderFills() { return orderFills; }

    /** §11.3: 1 if bracket (OCO pair) is active, 0 otherwise. */
    public int getActiveOcoPairs() { return ocoManager.isActive() ? 1 : 0; }

    /** §11.3: Timestamp (ns) of last send/ack/reject/cancel/fill. */
    public long getLastOrderActionTimestampNs() { return lastOrderActionTimestampNs; }

    private boolean hasWorkingOrders() {
        return workingOrder || ocoManager.hasActiveOrders();
    }

    private boolean isEntryUpdate(IOrderUpdate update) {
        if (update == null) {
            return false;
        }
        if (update.getClientId() != null && update.getClientId().equals(entryClientId)) {
            return true;
        }
        return entryOrderId != null && entryOrderId.equals(update.getOrderId());
    }

    public enum EntryCancelResult {
        NOT_EXPIRED,
        CANCELLED_NO_FILL,
        CANCELLED_PARTIAL
    }

    /** Minimal execution gateway contract with primitive parameters. */
    public interface Gateway {
        void sendLimit(boolean isBuy, int priceTicks, int size, String clientId);
        void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size, String clientId);

        void cancel(String orderId);

        void replace(String orderId, int newPriceTicks);

        default void cancelAll() {
        }

        /**
         * Aggressively flatten an open position. Price ticks should be set to an aggressively executable level.
         */
        default void flattenPosition(boolean isBuy, int size, int aggressivePriceTicks) {
        }
    }

    public void updatePosition(int position, int lastPriceTicks) {
        this.currentPosition = position;
        if (lastPriceTicks != Integer.MIN_VALUE) {
            this.referencePriceTicks = lastPriceTicks;
        }
    }

    private long resolveNow(long candidateNowNs) {
        if (candidateNowNs > 0L) {
            return candidateNowNs;
        }
        return clockNs.getAsLong();
    }
}
