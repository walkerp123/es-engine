package com.asd.v12_2.core.exec;

/**
 * Immutable order intent processed by the execution engine (Phase 8 / Appendix A9).
 * All fields are final; use static factories to create.
 */
public final class OrderIntent {
    public enum Type { NEW, CANCEL, REPLACE }

    public final Type type;
    public final boolean isBuy;
    public final int price;
    public final int size;
    public final String orderId;
    public final String clientId;

    private OrderIntent(Type type, boolean isBuy, int price, int size, String orderId, String clientId) {
        this.type = type;
        this.isBuy = isBuy;
        this.price = price;
        this.size = size;
        this.orderId = orderId;
        this.clientId = clientId;
    }

    public static OrderIntent newLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        return new OrderIntent(Type.NEW, isBuy, priceTicks, size, null, clientId);
    }

    public static OrderIntent cancel(String orderId) {
        return new OrderIntent(Type.CANCEL, false, 0, 0, orderId, null);
    }

    public static OrderIntent replace(String orderId, int newPriceTicks) {
        return new OrderIntent(Type.REPLACE, false, newPriceTicks, 0, orderId, null);
    }
}
