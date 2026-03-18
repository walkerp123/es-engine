package com.asd.v12_2.bookmap;

import com.asd.v12_2.core.exec.ExecutionEngine;
import velox.api.layer1.data.OrderCancelParameters;
import velox.api.layer1.data.OrderMoveParameters;
import velox.api.layer1.data.SimpleOrderSendParameters;
import velox.api.layer1.data.SimpleOrderSendParametersBuilder;
import velox.api.layer1.simplified.Api;

/**
 * Execution plane outbound bridge: zero-GC ExecutionEngine.Gateway → Bookmap (velox.api).
 * <p>
 * Sends, replaces, and cancels orders using primitive inputs only. Internal priceTicks
 * are in price-level units (actual_price / pips). Bookmap's order API expects actual
 * dollar prices, so the gateway converts via {@code priceTicks * tickSize}.
 * <p>
 * Order tracking: Bookmap returns String orderIds. The addon's OrdersListener must
 * hash each orderId with {@link com.asd.v12_2.core.id.IdKeyCodec} (key64 + fp32) and
 * pass those primitives into {@link ExecutionEngine.OrderUpdate} / ExecutionEngine
 * so internal state tracks by key64/fp32 without retaining the String.
 * <p>
 * Constraints: zero synchronized blocks; zero logging/string formatting in hot path.
 * Any diagnostic logging is gated by DEBUG.
 */
public final class BookmapOrderGateway implements ExecutionEngine.Gateway {

    public static final boolean DEBUG = false;

    private final Api api;
    private final String alias;
    private final double tickSize;

    public BookmapOrderGateway(Api api, String alias, double tickSize) {
        this.api = api;
        this.alias = alias;
        this.tickSize = tickSize > 0.0 ? tickSize : 1.0;
        if (DEBUG) {
            velox.api.layer1.common.Log.info("[ASD] BookmapOrderGateway created alias=" + alias + " tickSize=" + this.tickSize);
        }
    }

    @Override
    public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        if (api == null) return;
        double limitPrice = (double) priceTicks * tickSize;
        SimpleOrderSendParameters params = buildLimitParams(isBuy, limitPrice, size, clientId);
        sendAtBoundary(params);
    }

    @Override
    public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size, String clientId) {
        if (api == null) return;
        double stopPrice = (double) stopPriceTicks * tickSize;
        double limitPrice = (double) limitPriceTicks * tickSize;
        SimpleOrderSendParameters params = buildStopLimitParams(isBuy, stopPrice, limitPrice, size, clientId);
        sendAtBoundary(params);
    }

    @Override
    public void cancel(String orderId) {
        if (api == null || orderId == null) return;
        OrderCancelParameters params = new OrderCancelParameters(orderId);
        updateAtBoundary(params);
    }

    @Override
    public void replace(String orderId, int newPriceTicks) {
        if (api == null || orderId == null) return;
        double newPrice = (double) newPriceTicks * tickSize;
        OrderMoveParameters params = new OrderMoveParameters(orderId, newPrice, 0.0);
        updateAtBoundary(params);
    }

    @Override
    public void cancelAll() {
        if (api == null) return;
        OrderCancelParameters params = new OrderCancelParameters((String) null);
        updateAtBoundary(params);
    }

    @Override
    public void flattenPosition(boolean isBuy, int size, int aggressivePriceTicks) {
        sendLimit(isBuy, aggressivePriceTicks, size, "flatten");
    }

    /**
     * API boundary: single allocation (builder.build()). No allocations in caller before this.
     */
    private SimpleOrderSendParameters buildLimitParams(boolean isBuy, double limitPrice, int size, String clientId) {
        SimpleOrderSendParametersBuilder builder = new SimpleOrderSendParametersBuilder(alias, isBuy, size);
        builder.setLimitPrice(limitPrice);
        builder.setStopPrice(Double.NaN);
        builder.setClientId(clientId != null ? clientId : ExecutionEngine.ENTRY_CLIENT_ID);
        return builder.build();
    }

    /**
     * API boundary: single allocation (builder.build()).
     */
    private SimpleOrderSendParameters buildStopLimitParams(boolean isBuy, double stopPrice, double limitPrice,
                                                           int size, String clientId) {
        SimpleOrderSendParametersBuilder builder = new SimpleOrderSendParametersBuilder(alias, isBuy, size);
        builder.setLimitPrice(limitPrice);
        builder.setStopPrice(stopPrice);
        builder.setClientId(clientId != null ? clientId : ExecutionEngine.ENTRY_CLIENT_ID);
        return builder.build();
    }

    /**
     * API boundary: only place that calls api.sendOrder. Allocation is the params object from builder.
     */
    private void sendAtBoundary(SimpleOrderSendParameters params) {
        try {
            api.sendOrder(params);
        } catch (Exception e) {
            if (DEBUG) {
                velox.api.layer1.common.Log.warn("[ASD] sendOrder failed: " + e.getMessage());
            }
        }
    }

    /**
     * API boundary: only place that calls api.updateOrder. Allocation is the params object from caller.
     */
    private void updateAtBoundary(OrderCancelParameters params) {
        try {
            api.updateOrder(params);
        } catch (Exception e) {
            if (DEBUG) {
                velox.api.layer1.common.Log.warn("[ASD] updateOrder cancel failed: " + e.getMessage());
            }
        }
    }

    private void updateAtBoundary(OrderMoveParameters params) {
        try {
            api.updateOrder(params);
        } catch (Exception e) {
            if (DEBUG) {
                velox.api.layer1.common.Log.warn("[ASD] updateOrder move failed: " + e.getMessage());
            }
        }
    }
}
