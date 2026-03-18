package com.asd.v12_2.core.strategy;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.exec.ExecutionEngine;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class StrategyContextAbsorptionConfigTest {

    @Test
    void bindWiresAbsorptionClearAfterLowCountFromConfig() throws Exception {
        EngineConfig.A3Params a3 = EngineConfig.defaults().toA3Params();
        a3.absClearAfterLowCount = 5;
        EngineConfig config = EngineConfig.defaults().rebuildWith(a3);

        StrategyContext ctx = new StrategyContext("TEST", 1.0, new NoopGateway(), () -> 0L, config, null);
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        ctx.bind(book, integrity);

        var signalsField = StrategyContext.class.getDeclaredField("signals");
        signalsField.setAccessible(true);
        Object signals = signalsField.get(ctx);
        var absorptionField = signals.getClass().getDeclaredField("absorption");
        absorptionField.setAccessible(true);
        Object absorption = absorptionField.get(signals);
        var clearField = absorption.getClass().getDeclaredField("clearAfterLowCount");
        clearField.setAccessible(true);

        assertEquals(5, clearField.getInt(absorption));
    }

    private static final class NoopGateway implements ExecutionEngine.Gateway {
        @Override
        public void sendLimit(boolean isBuy, int priceTicks, int size, String clientId) {
        }

        @Override
        public void sendStopLimit(boolean isBuy, int stopPriceTicks, int limitPriceTicks, int size,
                                  String clientId) {
        }

        @Override
        public void cancel(String orderId) {
        }

        @Override
        public void replace(String orderId, int newPriceTicks) {
        }
    }
}
