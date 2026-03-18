package com.asd.v12_2.core;

import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import com.asd.v12_2.core.signals.AsdSignalEngine;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class EngineReplaceSideInferenceTest {

    @Test
    void replacesResolveSideForAbsorption() throws Exception {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);

        book.onOrder(1L, 1, 100, 10, true);
        signals.onMboAdd(1L, 1, Layouts.SIDE_BID, 100, 10, 1_000L);

        book.replace(1L, 1, 100, 25, Layouts.SIDE_UNKNOWN);
        OrderBookMboWindow.EntryView view = new OrderBookMboWindow.EntryView();
        byte side = Layouts.SIDE_UNKNOWN;
        if (book.load(1L, 1, view)) {
            side = (byte) (view.isBid ? Layouts.SIDE_BID : Layouts.SIDE_ASK);
        }
        assertEquals(Layouts.SIDE_BID, side);
        Object absorption = getAbsorption(signals);
        applyAbsorption(absorption, 100, side, 3.0, 1_100L);
        assertEquals(Layouts.SIDE_BID, dominantSide(absorption));
        assertEquals(100, dominantPrice(absorption));
    }

    private static Object getAbsorption(AsdSignalEngine signals) throws Exception {
        Field field = AsdSignalEngine.class.getDeclaredField("absorption");
        field.setAccessible(true);
        return field.get(signals);
    }

    private static void applyAbsorption(Object absorption, int price, byte side, double zAbs, long nowNs)
            throws Exception {
        var method = absorption.getClass().getDeclaredMethod("update", int.class, byte.class, double.class, long.class,
                int.class, int.class);
        method.setAccessible(true);
        method.invoke(absorption, price, side, zAbs, nowNs, price, 10);
    }

    private static int dominantPrice(Object absorption) throws Exception {
        var method = absorption.getClass().getDeclaredMethod("dominantPrice");
        method.setAccessible(true);
        return (Integer) method.invoke(absorption);
    }

    private static byte dominantSide(Object absorption) throws Exception {
        var method = absorption.getClass().getDeclaredMethod("dominantSide");
        method.setAccessible(true);
        return (Byte) method.invoke(absorption);
    }

}
