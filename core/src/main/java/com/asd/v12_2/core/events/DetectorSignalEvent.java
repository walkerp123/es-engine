package com.asd.v12_2.core.events;

public record DetectorSignalEvent(Kind kind, long localTs, byte side, int priceTick, double primaryScore,
                                  double secondaryScore, int quantity, boolean completed) {

    public enum Kind {
        ABSORPTION,
        SWEEP,
        DISTRIBUTION
    }
}
