package com.asd.v12_2.core.bus;

/**
 * Message type ids for v12.2 engine bus.
 */
public final class MsgTypes {

    private MsgTypes() {
    }

    public static final int MSG_MBO_ADD = 1;
    public static final int MSG_MBO_REPLACE = 2;
    public static final int MSG_MBO_CANCEL = 3;
    public static final int MSG_TRADE = 4;
    public static final int MSG_INTERVAL = 5;
    public static final int MSG_CONTROL_RESYNC = 6;
    public static final int MSG_MBO_DEPTH = 7;
}
