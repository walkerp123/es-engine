package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class DistributionClassifierTest {

    @Test
    void classifiesVacuumOnContinuationWithLowRetrace() {
        DistributionClassifier classifier = new DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 4, 108, 109, 12, 6);
        DistributionClassifier.Features df = classifier.sample(2_000L, 3, 110, 111, 11, 5);

        assertTrue(df.completed);
        assertEquals(DistributionClassifier.Playbook.VACUUM, df.playbook);
        assertTrue(df.followThroughTicks > 0.0);
        assertTrue(df.retraceRatio < 0.2);
        assertTrue(df.continuationScore > df.reversalScore);
    }

    @Test
    void classifiesFadeOnHighRetraceAgainstSweep() {
        DistributionClassifier classifier = new DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 12, 103, 104, 10, 12);
        DistributionClassifier.Features df = classifier.sample(2_000L, 15, 99, 100, 9, 18);

        assertTrue(df.completed);
        assertEquals(DistributionClassifier.Playbook.FADE, df.playbook);
        assertTrue(df.maxAdverseExcursionTicks > 0.0);
        assertTrue(df.retraceRatio >= 1.0);
        assertTrue(df.reversalScore > df.continuationScore);
    }

    @Test
    void classifiesNoneWhenContinuationAndReversalAreAmbiguous() {
        DistributionClassifier classifier = new DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 9, 106, 107, 10, 10);
        DistributionClassifier.Features df = classifier.sample(2_000L, 9, 106, 107, 10, 10);

        assertTrue(df.completed);
        assertEquals(DistributionClassifier.Playbook.NONE, df.playbook);
        assertTrue(df.playbookConfidence < 0.6);
        assertEquals(DistributionClassifier.NoneReason.LOW_CONFIDENCE_CONTINUATION, df.noneReason);
        assertTrue(df.referenceDeltaTicks > 0.0);
    }

    @Test
    void classifiesNoneAsNoDisplacementWhenReferenceNeverMoves() {
        DistributionClassifier classifier = new DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 9, 105, 106, 10, 10);
        DistributionClassifier.Features df = classifier.sample(2_000L, 9, 105, 106, 10, 10);

        assertTrue(df.completed);
        assertEquals(DistributionClassifier.Playbook.NONE, df.playbook);
        assertEquals(DistributionClassifier.NoneReason.NO_DISPLACEMENT, df.noneReason);
        assertEquals(0.0, df.referenceDeltaTicks, 1e-9);
    }

    @Test
    void confidenceGateForcesNone() {
        DistributionClassifier classifier = new DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.9);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 4, 107, 108, 12, 6);
        DistributionClassifier.Features df = classifier.sample(2_000L, 4, 108, 109, 11, 5);

        assertTrue(df.completed);
        assertEquals(DistributionClassifier.Playbook.NONE, df.playbook);
        assertTrue(df.playbookConfidence < 0.9);
    }

    @Test
    void replaySparseWideSpreadUsesSweepTouchReferenceForContinuation() {
        DistributionClassifier classifier = new DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);
        classifier.configureReplaySparseReference(true, 4, 8);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 94, 106, 10, 10, 10, 2);

        classifier.sample(500L, 9, 92, 108, 10, 10);
        DistributionClassifier.Features df = classifier.sample(2_000L, 9, 90, 110, 10, 10);

        assertTrue(classifier.isReplaySparseReferenceActive());
        assertTrue(df.completed);
        assertEquals(DistributionClassifier.Playbook.VACUUM, df.playbook);
        assertTrue(df.referenceDeltaTicks > 0.0);
        assertTrue(df.followThroughTicks > 0.0);
    }

    private static SweepClusterer.Cluster cluster(boolean sellAggressor, int startPrice, int endPrice) {
        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = sellAggressor;
        cluster.startPrice = startPrice;
        cluster.endPrice = endPrice;
        cluster.minPrice = Math.min(startPrice, endPrice);
        cluster.maxPrice = Math.max(startPrice, endPrice);
        cluster.levelsCleared = 1;
        cluster.totalVolume = 10;
        cluster.startNs = 0L;
        cluster.endNs = 0L;
        cluster.zVol = 3.0;
        cluster.zVel = 1.0;
        cluster.zSweep = Math.max(Math.abs(cluster.zVel), Math.abs(cluster.zVol));
        return cluster;
    }
}
