package com.asd.v12_2.core.ml;

/**
 * Scales gradients to enforce a max norm.
 */
final class GradientClipper {

    private final double clip;

    GradientClipper(double clip) {
        this.clip = clip;
    }

    double scale(double norm) {
        if (clip <= 0.0 || norm <= clip || Double.isNaN(norm) || norm == 0.0) {
            return 1.0;
        }
        return clip / norm;
    }
}
