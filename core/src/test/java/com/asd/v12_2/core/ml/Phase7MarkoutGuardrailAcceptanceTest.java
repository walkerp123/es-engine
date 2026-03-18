package com.asd.v12_2.core.ml;

import com.asd.v12_2.core.stats.FeatureSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase 7 acceptance test: "trade less, trade better" selection layer.
 * With replay (or VOT simulation), model trains on markouts at 10ms/1s/60s;
 * trading disables itself under negative rolling markout (guardrail).
 */
@DisplayName("Phase 7: Rolling markout guardrail")
class Phase7MarkoutGuardrailAcceptanceTest {

    private static final int FEATURE_DIM = 11;
    private static final long HORIZON_1S_NS = 1_000_000_000L;

    private VotTracker vot;
    private FeatureSet features;

    @BeforeEach
    void setUp() {
        // Guardrail: floor 0, window 5 — after 5 samples, if avg < 0 then degraded
        vot = new VotTracker(FEATURE_DIM, 0.1, 0.55, 0.60, 0.0, null);
        vot.setMarkoutGuardrailWindow(5);
        features = new FeatureSet();
        features.zAbsorption = 2.0;
        features.zSweep = 2.5;
        features.distPlaybookConfidence = 0.7;
        features.distPlaybook = 1.0;
        features.toClippedArray(new double[FeatureSet.DIM]); // ensure no NaN
    }

    @Test
    @DisplayName("Model trains: VOT records 1s markouts and sample count increases")
    void modelTrainsOnMarkouts() {
        long t0 = 0L;
        vot.onSignal(true, 100, 10, features, t0);
        vot.onTrade(101, 1, true, t0 + 500_000_000L);  // price up → positive markout for long
        vot.onTime(t0 + HORIZON_1S_NS);
        assertTrue(vot.sampleCount() >= 1 || vot.markoutSampleCount() >= 1,
                "At least one 1s markout sample or fill label should be recorded");
    }

    @Test
    @DisplayName("Rolling markout guardrail: after 5 negative 1s markouts, guardrail is degraded")
    void rollingMarkoutGuardrailDegradesUnderNegativeMarkout() {
        long t0 = 0L;
        // 5 virtual longs at 100; price moves to 98 (adverse) so 1s markout = -2 each
        for (int i = 0; i < 5; i++) {
            vot.onSignal(true, 100, 10, features, t0 + i * 2 * HORIZON_1S_NS);
        }
        vot.onTrade(98, 1, false, t0 + 500_000_000L);  // lastTradePrice = 98 (adverse for long)
        for (int i = 0; i < 5; i++) {
            vot.onTime(t0 + (2 * i + 1) * HORIZON_1S_NS);
        }
        assertTrue(vot.markoutSampleCount() >= 5,
                "Should have at least 5 markout samples");
        assertTrue(vot.markoutAvg() < 0.0,
                "Rolling average markout should be negative (adverse move)");
        assertFalse(vot.guardrailHealthy(),
                "Guardrail should be degraded when rolling markout avg < floor (0)");
    }

    @Test
    @DisplayName("Trading disables under negative rolling markout: shouldFire is false when guardrail degraded")
    void tradingDisablesWhenGuardrailDegraded() {
        long t0 = 0L;
        for (int i = 0; i < 5; i++) {
            vot.onSignal(true, 100, 10, features, t0 + i * 2 * HORIZON_1S_NS);
        }
        vot.onTrade(98, 1, false, t0 + 500_000_000L);
        for (int i = 0; i < 5; i++) {
            vot.onTime(t0 + (2 * i + 1) * HORIZON_1S_NS);
        }
        assertFalse(vot.guardrailHealthy(), "Guardrail must be degraded for this test");
        // shouldFire = (P_dir > threshold && P_fill > threshold && guardrailHealthy())
        // So when guardrail is unhealthy, shouldFire must be false regardless of model output
        assertFalse(vot.shouldFire(features),
                "Real order gate must not fire when rolling markout is degraded");
    }
}
