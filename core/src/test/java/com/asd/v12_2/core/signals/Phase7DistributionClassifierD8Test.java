package com.asd.v12_2.core.signals;

import com.asd.v12_2.core.bus.codecs.Layouts;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class Phase7DistributionClassifierD8Test {

    @Test
    void classifiesVacuumOnContinuationWithLowRetrace() {
        Phase7DistributionClassifier classifier = new Phase7DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 4, 108, 109, 12, 6);
        Phase7DistributionClassifier.Classification result = classifier.sample(2_000L, 3, 110, 111, 11, 5);

        assertTrue(result.completed);
        assertEquals(Phase7DistributionClassifier.Playbook.VACUUM, result.playbook);
        assertTrue(result.followThroughTicks > 0.0);
        assertTrue(result.retraceRatio < 0.2);
        assertTrue(result.continuationScore > result.reversalScore);
    }

    @Test
    void classifiesFadeOnHighRetraceAgainstSweep() {
        Phase7DistributionClassifier classifier = new Phase7DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 12, 103, 104, 10, 12);
        Phase7DistributionClassifier.Classification result = classifier.sample(2_000L, 15, 99, 100, 9, 18);

        assertTrue(result.completed);
        assertEquals(Phase7DistributionClassifier.Playbook.FADE, result.playbook);
        assertTrue(result.maxAdverseExcursionTicks > 0.0);
        assertTrue(result.retraceRatio >= 1.0);
        assertTrue(result.reversalScore > result.continuationScore);
    }

    @Test
    void returnsNoneWhenDisplacementIsAmbiguous() {
        Phase7DistributionClassifier classifier = new Phase7DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 9, 106, 107, 10, 10);
        Phase7DistributionClassifier.Classification result = classifier.sample(2_000L, 9, 106, 107, 10, 10);

        assertTrue(result.completed);
        assertEquals(Phase7DistributionClassifier.Playbook.NONE, result.playbook);
        assertTrue(result.confidence < 0.6);
        assertEquals(Phase7DistributionClassifier.NoneReason.LOW_CONFIDENCE_CONTINUATION, result.noneReason);
        assertTrue(result.referenceDeltaTicks > 0.0);
    }

    @Test
    void returnsNoDisplacementReasonWhenReferenceNeverMoves() {
        Phase7DistributionClassifier classifier = new Phase7DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 105, 106, 10, 10, 10, 20);

        classifier.sample(500L, 9, 105, 106, 10, 10);
        Phase7DistributionClassifier.Classification result = classifier.sample(2_000L, 9, 105, 106, 10, 10);

        assertTrue(result.completed);
        assertEquals(Phase7DistributionClassifier.Playbook.NONE, result.playbook);
        assertEquals(Phase7DistributionClassifier.NoneReason.NO_DISPLACEMENT, result.noneReason);
        assertEquals(0.0, result.referenceDeltaTicks, 1e-9);
    }

    @Test
    void replaySparseWideSpreadUsesSweepTouchReferenceForContinuation() {
        Phase7DistributionClassifier classifier = new Phase7DistributionClassifier();
        classifier.setWindowNs(1_000L);
        classifier.setThresholds(0.7, 0.3, 0.6);
        classifier.configureReplaySparseReference(true, 4, 8);

        SweepClusterer.Cluster cluster = cluster(false, 100, 105);
        classifier.begin(cluster, Layouts.SIDE_ASK, 105, 94, 106, 10, 10, 10, 2);

        classifier.sample(500L, 9, 92, 108, 10, 10);
        Phase7DistributionClassifier.Classification result = classifier.sample(2_000L, 9, 90, 110, 10, 10);

        assertTrue(classifier.isReplaySparseReferenceActive());
        assertTrue(result.completed);
        assertEquals(Phase7DistributionClassifier.Playbook.VACUUM, result.playbook);
        assertTrue(result.referenceDeltaTicks > 0.0);
        assertTrue(result.followThroughTicks > 0.0);
    }

    private static SweepClusterer.Cluster cluster(boolean sellAggressor, int startPrice, int endPrice) {
        SweepClusterer.Cluster cluster = new SweepClusterer.Cluster();
        cluster.sellAggressor = sellAggressor;
        cluster.startPrice = startPrice;
        cluster.endPrice = endPrice;
        cluster.minPrice = Math.min(startPrice, endPrice);
        cluster.maxPrice = Math.max(startPrice, endPrice);
        cluster.levelsCleared = Math.max(1, (cluster.maxPrice - cluster.minPrice) + 1);
        cluster.totalVolume = 10;
        cluster.startNs = 0L;
        cluster.endNs = 0L;
        cluster.zVol = 3.0;
        cluster.zVel = 1.0;
        cluster.zSweep = Math.max(Math.abs(cluster.zVel), Math.abs(cluster.zVol));
        return cluster;
    }
}
