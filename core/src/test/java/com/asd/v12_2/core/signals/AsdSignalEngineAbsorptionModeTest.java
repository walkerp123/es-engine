package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.EngineConfig;
import com.asd.v12_2.core.book.OrderBookMboWindow;
import com.asd.v12_2.core.bus.codecs.Layouts;
import com.asd.v12_2.core.integrity.DataIntegrityFsm;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

final class AsdSignalEngineAbsorptionModeTest {

    @Test
    void autoResolvedToIcebergDoesNotLetDepthTradeOverwriteDominantOnClusterRefresh() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.AUTO, EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        forceResolvedMode(signals, EngineConfig.AbsorptionMode.ICEBERG_RELOAD);
        seedDominant(signals, 100, Layouts.SIDE_BID, 3.0, nowNs);
        seedDepthTradeCandidate(signals, book, 101, Layouts.SIDE_ASK, nowNs + 1_000_000L);

        assertNull(signals.onTrade(101, 1, true, nowNs + 2_000_000L));
        SweepClusterer.Cluster emitted = signals.onTrade(100, 1, false, nowNs + 2_100_000L);

        assertNotNull(emitted);
        assertEquals(Layouts.SIDE_BID, signals.absorptionSide(),
                "AUTO resolved to ICEBERG_RELOAD must keep the iceberg-side dominant on cluster refresh");
    }

    @Test
    void explicitDepthTradeModeUsesDepthTradeOnClusterRefresh() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE, EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDepthTradeCandidate(signals, book, 101, Layouts.SIDE_ASK, nowNs + 1_000_000L);

        assertNull(signals.onTrade(101, 1, true, nowNs + 2_000_000L));
        SweepClusterer.Cluster emitted = signals.onTrade(100, 1, false, nowNs + 2_100_000L);

        assertNotNull(emitted);
        assertEquals(Layouts.SIDE_ASK, signals.absorptionSide(),
                "DEPTH_TRADE mode must refresh dominant absorption from depth-trade candidates");
    }

    @Test
    void depthTradeClusterRefreshPrefersSweepRestingSideOverStrongerOppositeCandidate() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 1.0, nowNs);
        seedDepthTradeCandidateDirect(signals, 101, Layouts.SIDE_ASK, 2.0, nowNs);

        assertEquals(Layouts.SIDE_ASK, globalDepthTradeCandidateSide(signals, 100, 10, nowNs),
                "Control: global depth-trade dominant is on the opposite side before cluster refresh");

        assertNull(signals.onTrade(100, 1, false, nowNs));
        SweepClusterer.Cluster emitted = signals.onTrade(101, 1, true, nowNs + 1_000_000L);

        assertNotNull(emitted);
        assertEquals(Layouts.SIDE_BID, signals.absorptionSide(),
                "DEPTH_TRADE cluster refresh must prefer the sweep-resting side candidate");
    }

    @Test
    void depthTradeClusterRefreshUsesPendingCurrentWindowAbsorptionBeforeIntervalExpiry() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 2.0, nowNs);
        seedPendingDepthTradeCandidate(signals, 101, Layouts.SIDE_ASK, 40, 60, nowNs + 1_000_000L);

        assertEquals(Layouts.SIDE_ASK, globalDepthTradeCandidateSide(signals, 100, 10, nowNs + 1_000_000L),
                "Pending current-window depth-trade absorption must already be visible to candidate selection");

        Object absorption = getPrivateField(signals, "absorption");
        Object depthTrade = getPrivateField(signals, "depthTradeAbsorption");
        Method updateFromDepthTrade = absorption.getClass().getDeclaredMethod("updateFromDepthTrade",
                depthTrade.getClass(), long.class, int.class, int.class, byte.class);
        updateFromDepthTrade.setAccessible(true);
        updateFromDepthTrade.invoke(absorption, depthTrade, nowNs + 2_000_000L, 100, 10, Layouts.SIDE_ASK);

        assertEquals(Layouts.SIDE_ASK, signals.absorptionSide(),
                "Cluster-time refresh must see the current window's ask-side depth-trade absorption");
        assertTrue(signals.absorptionCurrentStrength() > 0.0,
                "Cluster-time refresh must preserve a non-zero strength for the pending current-window candidate");
    }

    @Test
    void depthTradeClusterRefreshPromotesPreferredSideImmediatelyWithoutWaitingForNextPersistWindow() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.6, 1_000_000_000L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 100, Layouts.SIDE_BID, 2.0, nowNs);
        seedDepthTradeCandidateDirect(signals, 101, Layouts.SIDE_ASK, 1.2, nowNs);

        Object absorption = getPrivateField(signals, "absorption");
        Object depthTrade = getPrivateField(signals, "depthTradeAbsorption");
        Method updateFromDepthTradeCluster = absorption.getClass().getDeclaredMethod("updateFromDepthTradeCluster",
                depthTrade.getClass(), long.class, int.class, int.class, byte.class);
        updateFromDepthTradeCluster.setAccessible(true);
        updateFromDepthTradeCluster.invoke(absorption, depthTrade, nowNs + 1_000_000L, 100, 10, Layouts.SIDE_ASK);

        assertEquals(Layouts.SIDE_ASK, signals.absorptionSide(),
                "Cluster refresh must immediately promote the preferred same-side candidate instead of keeping the opposite-side incumbent");
    }

    @Test
    void depthTradeClusterRefreshDoesNotUseFlipTradeOppositeSideAgainstFinishedCluster() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 100, Layouts.SIDE_BID, 3.0, nowNs);

        assertNull(signals.onTrade(100, 1, false, nowNs),
                "First sell-side trade should only start the cluster");
        SweepClusterer.Cluster emitted = signals.onTrade(101, 40, true, nowNs + 1_000_000L);

        assertNotNull(emitted, "Side flip should emit the previous sell-side cluster");
        assertTrue(emitted.sellAggressor, "The emitted cluster must still be the sell-side cluster");
        assertEquals(Layouts.SIDE_BID, signals.absorptionSide(),
                "The first opposite-side flip trade must not override the finished cluster's absorption side");
    }

    @Test
    void depthTradeClusterEndTouchPromotesExpectedSideWhenItBeatsOppositeTouch() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 2.5, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 0.2, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 102;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 102;

        double expectedEndZ = signals.absorptionStrengthAt(100, Layouts.SIDE_BID, nowNs + 1_000_000L);
        double oppositeEndZ = signals.absorptionStrengthAt(100, Layouts.SIDE_ASK, nowNs + 1_000_000L);
        assertTrue(expectedEndZ > oppositeEndZ,
                "Test precondition failed: expected-side end-touch must be stronger than the opposite side");
        assertNotEquals(Layouts.SIDE_BID, signals.absorptionSide(),
                "Test precondition failed: dominant side must start on the opposite side");

        invokeReconcileClusterEndTouch(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        assertEquals(Layouts.SIDE_BID, signals.absorptionSide(),
                "Cluster-end touch must promote the expected resting side when it is stronger at sweep end");
        assertEquals(100, signals.absorptionPrice(),
                "Cluster-end touch promotion must anchor the dominant absorption at the sweep end price");
    }

    @Test
    void depthTradeClusterEndTouchDoesNotPromoteExpectedSideWhenOppositeTouchIsStronger() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 0.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 2.5, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 102;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 102;

        double expectedEndZ = signals.absorptionStrengthAt(100, Layouts.SIDE_BID, nowNs + 1_000_000L);
        double oppositeEndZ = signals.absorptionStrengthAt(100, Layouts.SIDE_ASK, nowNs + 1_000_000L);
        assertTrue(expectedEndZ < oppositeEndZ,
                "Test precondition failed: opposite-side end-touch must be stronger than the expected side");

        invokeReconcileClusterEndTouch(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        assertEquals(Layouts.SIDE_ASK, signals.absorptionSide(),
                "Cluster-end touch must not override the dominant when the opposite side is stronger at sweep end");
        assertEquals(96, signals.absorptionPrice());
    }

    @Test
    void depthTradeClusterEndTouchPrefersExpectedSideOnCloseTieAboveThreshold() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.6, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 0.725, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 0.750, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 102;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 102;

        invokeReconcileClusterEndTouch(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);
        invokeCaptureSweepIntoSnapshot(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_BID, snapshot.dominantSide,
                "Close-margin ties above threshold should prefer the expected sweep-end side for gating");
        assertEquals(100, snapshot.dominantPrice);
        assertTrue(snapshot.oppositeSideEndZ > snapshot.expectedSideEndZ,
                "Test precondition failed: opposite touch should still be slightly stronger than the expected side");
    }

    @Test
    void depthTradeClusterEndTouchPrefersExpectedSideWithinExpandedCloseMargin() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.6, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 0.720, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 0.970, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 102;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 102;

        invokeReconcileClusterEndTouch(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);
        invokeCaptureSweepIntoSnapshot(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_BID, snapshot.dominantSide,
                "Expected-side touch above threshold should win when the opposite touch is only modestly stronger");
        assertEquals(100, snapshot.dominantPrice);
        assertTrue(snapshot.oppositeSideEndZ > snapshot.expectedSideEndZ,
                "Test precondition failed: opposite touch should still be slightly stronger than the expected side");
    }

    @Test
    void depthTradeClusterEndTouchPrefersExpectedSideWithinWiderQualifiedMargin() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.6, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 0.710, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 1.160, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 102;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 102;

        invokeReconcileClusterEndTouch(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);
        invokeCaptureSweepIntoSnapshot(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_BID, snapshot.dominantSide,
                "Qualified expected-side end-touch should still win when the opposite side is only moderately stronger");
        assertEquals(100, snapshot.dominantPrice);
        assertTrue(snapshot.expectedSideEndZ >= 0.6);
        assertTrue(snapshot.oppositeSideEndZ > snapshot.expectedSideEndZ,
                "Test precondition failed: opposite touch should still be stronger than the expected side");
        assertTrue(snapshot.oppositeSideEndZ - snapshot.expectedSideEndZ < 0.5,
                "Test precondition failed: gap must stay inside the widened tie tolerance");
    }

    @Test
    void depthTradeClusterEndTouchPrefersExpectedSideAtReplayEdgeMargin() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.6, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 0.909, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 1.419, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 102;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 102;

        invokeReconcileClusterEndTouch(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);
        invokeCaptureSweepIntoSnapshot(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_BID, snapshot.dominantSide,
                "Replay edge cases with a very small residual opposite-side advantage should still prefer the qualified expected touch");
        assertEquals(100, snapshot.dominantPrice);
        assertTrue(snapshot.expectedSideEndZ >= 0.6);
        assertTrue(snapshot.oppositeSideEndZ > snapshot.expectedSideEndZ);
        assertTrue(snapshot.oppositeSideEndZ - snapshot.expectedSideEndZ > 0.5,
                "Test precondition failed: this case should sit just beyond the previous close-margin cutoff");
        assertTrue(snapshot.oppositeSideEndZ - snapshot.expectedSideEndZ < 0.55,
                "Test precondition failed: this case should stay within the updated close-margin cutoff");
    }

    @Test
    void icebergReloadSnapshotUsesQualifiedExpectedEndTouchPriceWhenGlobalDominantIsRemoteSameSide() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.6, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.ICEBERG_RELOAD,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.4, nowNs);
        seedIcebergCandidate(signals, 100, Layouts.SIDE_ASK, 0.950, nowNs);
        seedIcebergCandidate(signals, 100, Layouts.SIDE_BID, 0.120, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = false;
        cluster.startPrice = 98;
        cluster.endPrice = 100;
        cluster.minPrice = 98;
        cluster.maxPrice = 100;

        invokeCaptureSweepIntoSnapshot(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.ICEBERG_RELOAD, Layouts.SIDE_ASK);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_ASK, snapshot.dominantSide,
                "Snapshot gate should keep the expected side for ICEBERG_RELOAD");
        assertEquals(100, snapshot.dominantPrice,
                "Qualified expected end-touch should override a remote same-side dominant price");
        assertTrue(snapshot.expectedSideEndZ >= 0.6);
    }

    @Test
    void sweepIntoUsesFrozenClusterSnapshotInsteadOfLaterFlippedDominant() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 2.5, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 0.2, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 102;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 102;

        invokeReconcileClusterEndTouch(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);
        invokeCaptureSweepIntoSnapshot(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_BID, snapshot.dominantSide);
        assertTrue(snapshot.expectedSideEndZ > snapshot.oppositeSideEndZ);

        seedDominant(signals, 100, Layouts.SIDE_ASK, 3.0, nowNs + 2_000_000L);
        assertEquals(Layouts.SIDE_ASK, signals.absorptionSide(),
                "Control: live dominant was flipped after the cluster snapshot was captured");

        assertTrue(signals.isSweepInto(cluster, 2),
                "Sweep gate must use the frozen cluster snapshot instead of a later flipped dominant");
    }

    @Test
    void sweepIntoSnapshotPrefersExpectedEndTouchEvenWhenGlobalOppositeDominantRemainsStronger() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.6, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 1.2, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 0.9, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 0.0, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 102;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 102;

        invokeCaptureSweepIntoSnapshot(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_BID, snapshot.dominantSide,
                "Snapshot gate should use the stronger expected-side end touch even if the live dominant is elsewhere");
        assertEquals(100, snapshot.dominantPrice);
        assertEquals(snapshot.expectedSideEndZ, snapshot.dominantStrength, 1e-9,
                "Frozen snapshot should carry the chosen end-touch strength forward for later validation");
        assertTrue(snapshot.expectedSideEndZ >= 0.6);
        assertTrue(snapshot.expectedSideEndZ > snapshot.oppositeSideEndZ);
    }

    @Test
    void sweepIntoSnapshotSoftQualifiesStrongSweepExpectedEndTouchBelowFullThreshold() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(2.5, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.DEPTH_TRADE,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        seedDominant(signals, 96, Layouts.SIDE_ASK, 3.0, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_BID, 1.55, nowNs);
        seedDepthTradeCandidateDirect(signals, 100, Layouts.SIDE_ASK, 1.30, nowNs);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 104;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 104;
        cluster.zSweep = 2.6;

        invokeCaptureSweepIntoSnapshot(signals, cluster, nowNs + 1_000_000L,
                EngineConfig.AbsorptionMode.DEPTH_TRADE, Layouts.SIDE_BID);

        AsdSignalEngine.SweepIntoSnapshotView snapshot = signals.sweepIntoSnapshot(cluster);
        assertNotNull(snapshot);
        assertEquals(Layouts.SIDE_BID, snapshot.dominantSide,
                "Strong-sweep replay candidates should keep a truthful expected-side end touch even below the full absorption threshold");
        assertEquals(100, snapshot.dominantPrice);
        assertEquals(snapshot.expectedSideEndZ, snapshot.dominantStrength, 1e-9);
        assertTrue(snapshot.expectedSideEndZ < 2.5);
        assertTrue(snapshot.expectedSideEndZ >= 1.5);
        assertTrue(signals.isSweepInto(cluster, 3));
    }

    @Test
    void icebergReloadClusterRefreshPrefersSweepRestingSideOverStrongerOppositeCandidate() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.ICEBERG_RELOAD,
                EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        seedIcebergCandidate(signals, 100, Layouts.SIDE_BID, 1.0, 3_000_000_000L);
        seedIcebergCandidate(signals, 101, Layouts.SIDE_ASK, 2.0, 3_000_000_000L);

        assertEquals(Layouts.SIDE_ASK, globalIcebergCandidateSide(signals, 100, 10),
                "Control: global iceberg dominant is on the opposite side before cluster refresh");

        long nowNs = 3_000_000_000L;
        assertNull(signals.onTrade(100, 1, false, nowNs));
        SweepClusterer.Cluster emitted = signals.onTrade(101, 1, true, nowNs + 1_000_000L);

        assertNotNull(emitted);
        assertEquals(Layouts.SIDE_BID, signals.absorptionSide(),
                "ICEBERG_RELOAD cluster refresh must prefer the sweep-resting side candidate");
    }

    @Test
    void replayRebuildResetPreservesResolvedAbsorptionContinuity() throws Exception {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setActiveWindowTicks(10);
        signals.setAbsorptionThresholds(0.0, 0L, 1_000_000_000L);
        signals.setAbsorptionMode(EngineConfig.AbsorptionMode.AUTO, EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS);

        long nowNs = 3_000_000_000L;
        forceResolvedMode(signals, EngineConfig.AbsorptionMode.ICEBERG_RELOAD);
        seedIcebergCandidate(signals, 100, Layouts.SIDE_BID, 2.0, nowNs);
        seedDominant(signals, 100, Layouts.SIDE_BID, 2.0, nowNs);

        signals.resetForReplayRebuild();
        signals.onInterval(nowNs + 1_000_000L);

        assertEquals(EngineConfig.AbsorptionMode.ICEBERG_RELOAD, signals.effectiveAbsorptionMode());
        assertEquals(Layouts.SIDE_BID, signals.absorptionSide());
        assertTrue(signals.absorptionHasLevel(), "Replay rebuild reset should preserve the promoted absorption level");
        assertTrue(signals.absorptionCurrentStrength() > 0.0,
                "Replay rebuild reset must preserve raw absorption strength across rebuild");
    }

    @Test
    void frozenDistributionSnapshotSurvivesMutableFeatureReset() {
        OrderBookMboWindow book = seededBook();
        AsdSignalEngine signals = new AsdSignalEngine(book);
        signals.setDistributionWindowNs(1_000_000L);

        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = true;
        cluster.startPrice = 101;
        cluster.endPrice = 100;
        cluster.minPrice = 100;
        cluster.maxPrice = 101;
        cluster.endNs = 1_000_000L;

        signals.beginDistribution(cluster, Layouts.SIDE_BID, 100);
        signals.onInterval(3_000_000L);

        AsdSignalEngine.DistributionSnapshotView snapshot = signals.distributionSnapshot();
        assertNotNull(snapshot);
        assertTrue(snapshot.completed, "Completed distribution output must be frozen for later validation");

        signals.features().reset();

        com.asd.v12_2.core.stats.FeatureSet validationFeatures = new com.asd.v12_2.core.stats.FeatureSet();
        signals.overlayFrozenDistribution(validationFeatures);

        assertTrue(validationFeatures.distCompleted,
                "Frozen distribution snapshot must restore completed state after mutable features are reset");
        assertEquals(snapshot.noneReason, validationFeatures.distNoneReason);
        assertEquals(snapshot.referenceDeltaTicks, validationFeatures.distReferenceDeltaTicks, 1e-9);
    }

    private static OrderBookMboWindow seededBook() {
        DataIntegrityFsm integrity = new DataIntegrityFsm();
        OrderBookMboWindow book = new OrderBookMboWindow(integrity);
        book.onOrder(1L, 1, 100, 100, true);
        book.onOrder(2L, 2, 101, 100, false);
        return book;
    }

    private static void seedDominant(AsdSignalEngine signals, int price, byte side, double zAbs, long nowNs)
            throws Exception {
        Object absorption = getPrivateField(signals, "absorption");
        Method update = absorption.getClass().getDeclaredMethod("update", int.class, byte.class, double.class,
                long.class, int.class, int.class);
        update.setAccessible(true);
        update.invoke(absorption, price, side, zAbs, nowNs, 100, 10);
    }

    private static void seedDepthTradeCandidate(AsdSignalEngine signals, OrderBookMboWindow book, int price, byte side,
                                                long tradeNowNs) throws Exception {
        Object depthTrade = getPrivateField(signals, "depthTradeAbsorption");
        Method onAggressiveTrade = depthTrade.getClass().getDeclaredMethod("onAggressiveTrade", int.class, byte.class,
                int.class, int.class, long.class, int.class, int.class);
        onAggressiveTrade.setAccessible(true);
        Method onInterval = depthTrade.getClass().getDeclaredMethod("onInterval", long.class, OrderBookMboWindow.class);
        onInterval.setAccessible(true);

        int depthAtPrice = book.depthAt(side == Layouts.SIDE_BID, price);
        onAggressiveTrade.invoke(depthTrade, price, side, 40, depthAtPrice, tradeNowNs, 100, 10);
        onInterval.invoke(depthTrade, tradeNowNs + EngineConfig.DEFAULT_ABS_DEPTH_TRADE_WINDOW_NS + 1L, book);
    }

    private static void seedDepthTradeCandidateDirect(AsdSignalEngine signals, int price, byte side, double intensity,
                                                      long nowNs) throws Exception {
        Object depthTrade = getPrivateField(signals, "depthTradeAbsorption");
        primeDepthTradeStats(depthTrade, side);

        Method probePrice = depthTrade.getClass().getDeclaredMethod("probePrice", int.class, byte.class);
        probePrice.setAccessible(true);
        int index = (int) probePrice.invoke(depthTrade, price, side);

        boolean[] used = (boolean[]) getPrivateField(depthTrade, "used");
        int[] prices = (int[]) getPrivateField(depthTrade, "prices");
        byte[] sides = (byte[]) getPrivateField(depthTrade, "sides");
        double[] intensities = (double[]) getPrivateField(depthTrade, "intensity");
        long[] lastUpdateNs = (long[]) getPrivateField(depthTrade, "lastUpdateNs");

        used[index] = true;
        prices[index] = price;
        sides[index] = side;
        intensities[index] = intensity;
        lastUpdateNs[index] = nowNs;
    }

    private static void seedPendingDepthTradeCandidate(AsdSignalEngine signals, int price, byte side, int size,
                                                       int depthAtPrice, long nowNs) throws Exception {
        Object depthTrade = getPrivateField(signals, "depthTradeAbsorption");
        primeDepthTradeStats(depthTrade, side);

        Method onAggressiveTrade = depthTrade.getClass().getDeclaredMethod("onAggressiveTrade", int.class, byte.class,
                int.class, int.class, long.class, int.class, int.class);
        onAggressiveTrade.setAccessible(true);
        onAggressiveTrade.invoke(depthTrade, price, side, size, depthAtPrice, nowNs, 100, 10);
    }

    private static void forceResolvedMode(AsdSignalEngine signals, EngineConfig.AbsorptionMode mode) throws Exception {
        setPrivateField(signals, "effectiveAbsorptionMode", mode);
        setPrivateField(signals, "absAutoResolved", true);
        setPrivateField(signals, "absAutoStartNs", 1L);
    }

    private static void invokeReconcileClusterEndTouch(AsdSignalEngine signals, SweepClusterer.Cluster cluster,
                                                       long nowNs, EngineConfig.AbsorptionMode mode,
                                                       byte expectedSide) throws Exception {
        Method method = AsdSignalEngine.class.getDeclaredMethod("reconcileClusterEndTouch",
                SweepClusterer.Cluster.class, long.class, EngineConfig.AbsorptionMode.class, byte.class);
        method.setAccessible(true);
        method.invoke(signals, cluster, nowNs, mode, expectedSide);
    }

    private static void invokeCaptureSweepIntoSnapshot(AsdSignalEngine signals, SweepClusterer.Cluster cluster,
                                                       long nowNs, EngineConfig.AbsorptionMode mode,
                                                       byte expectedSide) throws Exception {
        Method method = AsdSignalEngine.class.getDeclaredMethod("captureSweepIntoSnapshot",
                SweepClusterer.Cluster.class, long.class, EngineConfig.AbsorptionMode.class, byte.class);
        method.setAccessible(true);
        method.invoke(signals, cluster, nowNs, mode, expectedSide);
    }

    private static void seedIcebergCandidate(AsdSignalEngine signals, int price, byte side, double intensity,
                                             long nowNs)
            throws Exception {
        Object iceberg = getPrivateField(signals, "iceberg");
        primeIcebergStats(iceberg, side);

        Method probePrice = iceberg.getClass().getDeclaredMethod("probePrice", int.class, byte.class);
        probePrice.setAccessible(true);
        int index = (int) probePrice.invoke(iceberg, price, side);

        boolean[] priceUsed = (boolean[]) getPrivateField(iceberg, "priceUsed");
        int[] prices = (int[]) getPrivateField(iceberg, "prices");
        byte[] priceSides = (byte[]) getPrivateField(iceberg, "priceSides");
        double[] intensities = (double[]) getPrivateField(iceberg, "intensity");
        long[] lastUpdateNs = (long[]) getPrivateField(iceberg, "lastUpdateNs");

        priceUsed[index] = true;
        prices[index] = price;
        priceSides[index] = side;
        intensities[index] = intensity;
        lastUpdateNs[index] = nowNs;
    }

    private static byte globalIcebergCandidateSide(AsdSignalEngine signals, int mid, int windowTicks) throws Exception {
        Object iceberg = getPrivateField(signals, "iceberg");
        IcebergDetector.MutableCandidate candidate = new IcebergDetector.MutableCandidate();
        Method dominantCandidate = iceberg.getClass().getDeclaredMethod("dominantCandidate",
                int.class, int.class, IcebergDetector.MutableCandidate.class);
        dominantCandidate.setAccessible(true);
        dominantCandidate.invoke(iceberg, mid, windowTicks, candidate);
        return candidate.side;
    }

    private static byte globalDepthTradeCandidateSide(AsdSignalEngine signals, int mid, int windowTicks, long nowNs)
            throws Exception {
        Object depthTrade = getPrivateField(signals, "depthTradeAbsorption");
        IcebergDetector.MutableCandidate candidate = new IcebergDetector.MutableCandidate();
        Method dominantCandidate = depthTrade.getClass().getDeclaredMethod("dominantCandidate",
                int.class, int.class, IcebergDetector.MutableCandidate.class, long.class);
        dominantCandidate.setAccessible(true);
        dominantCandidate.invoke(depthTrade, mid, windowTicks, candidate, nowNs);
        return candidate.side;
    }

    private static void primeIcebergStats(Object iceberg, byte side) throws Exception {
        Object stats = getPrivateField(iceberg, side == Layouts.SIDE_ASK ? "askStats" : "bidStats");
        setPrivateField(stats, "mean", 0.0);
        setPrivateField(stats, "variance", 1.0);
        setPrivateField(stats, "n", 2L);
    }

    private static void primeDepthTradeStats(Object depthTrade, byte side) throws Exception {
        Object stats = getPrivateField(depthTrade, side == Layouts.SIDE_ASK ? "askStats" : "bidStats");
        setPrivateField(stats, "mean", 0.0);
        setPrivateField(stats, "variance", 1.0);
        setPrivateField(stats, "n", 2L);
    }

    private static Object getPrivateField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void setPrivateField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
