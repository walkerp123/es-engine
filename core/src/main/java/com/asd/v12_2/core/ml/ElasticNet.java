package com.asd.v12_2.core.ml;

/**
 * Elastic Net regularization helper.
 */
final class ElasticNet {

    private final double l1;
    private final double l2;

    ElasticNet(double l1, double l2) {
        this.l1 = l1;
        this.l2 = l2;
    }

    double apply(double weight, double baseGrad) {
        return baseGrad + l2 * weight + l1 * Math.signum(weight);
    }
}
