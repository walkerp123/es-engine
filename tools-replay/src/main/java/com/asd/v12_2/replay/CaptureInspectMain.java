package com.asd.v12_2.replay;

import com.asd.v12_2.capture.CaptureFormat;
import com.asd.v12_2.core.bus.codecs.Layouts;

import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Simple capture inspector: prints header, counts, timestamps, and markers.
 */
public final class CaptureInspectMain {

    private CaptureInspectMain() {
    }

    public static void main(String[] args) throws Exception {
        Args parsed = Args.parse(args);
        if (parsed.capturePath == null) {
            System.err.println("Usage: CaptureInspectMain <capture.bin> [--allow-missing-markers] "
                    + "[--allow-zero-intervals]");
            System.exit(1);
        }
        Result result = inspect(parsed.capturePath);
        printResult(parsed.capturePath, result);
        boolean fail = false;
        if (!parsed.allowZeroIntervals && result.intervalCount == 0L) {
            System.err.println("ERROR: intervals==0");
            fail = true;
        }
        if (!parsed.allowMissingMarkers && (!result.sawStartup || !result.sawShutdown)) {
            System.err.println("ERROR: missing STARTUP/SHUTDOWN markers");
            fail = true;
        }
        if (fail) {
            System.exit(2);
        }
    }

    private static Result inspect(Path path) throws IOException {
        Result result = new Result();
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            MappedByteBuffer buf = channel.map(FileChannel.MapMode.READ_ONLY, 0, channel.size());
            int version = CaptureFormat.readHeader(buf);
            if (version < 0) {
                throw new IOException("Invalid capture header");
            }
            if (version != CaptureFormat.HEADER_VERSION) {
                throw new IOException("Unsupported capture version " + version + " (expected "
                        + CaptureFormat.HEADER_VERSION + ").");
            }
            result.headerVersion = version;
            CaptureFormat.MboAddRecord add = new CaptureFormat.MboAddRecord();
            CaptureFormat.MboReplaceRecord rep = new CaptureFormat.MboReplaceRecord();
            CaptureFormat.MboCancelRecord can = new CaptureFormat.MboCancelRecord();
            CaptureFormat.MboDepthRecord depth = new CaptureFormat.MboDepthRecord();
            CaptureFormat.TradeRecord trade = new CaptureFormat.TradeRecord();
            CaptureFormat.IntervalRecord interval = new CaptureFormat.IntervalRecord();
            CaptureFormat.ControlRecord control = new CaptureFormat.ControlRecord();
            while (buf.hasRemaining()) {
                int type = CaptureFormat.readType(buf);
                if (type < 0) {
                    break;
                }
                switch (type) {
                    case CaptureFormat.REC_MBO_ADD:
                        if (CaptureFormat.readMboAdd(buf, add) < 0) {
                            throw new IOException("Truncated MBO_ADD record");
                        }
                        result.mboAddCount++;
                        updateExchTs(result, add.exchTs);
                        break;
                    case CaptureFormat.REC_MBO_REPLACE:
                        if (CaptureFormat.readMboReplace(buf, rep) < 0) {
                            throw new IOException("Truncated MBO_REPLACE record");
                        }
                        result.mboReplaceCount++;
                        updateExchTs(result, rep.exchTs);
                        break;
                    case CaptureFormat.REC_MBO_CANCEL:
                        if (CaptureFormat.readMboCancel(buf, can) < 0) {
                            throw new IOException("Truncated MBO_CANCEL record");
                        }
                        result.mboCancelCount++;
                        updateExchTs(result, can.exchTs);
                        break;
                    case CaptureFormat.REC_MBO_DEPTH:
                        if (CaptureFormat.readMboDepth(buf, depth) < 0) {
                            throw new IOException("Truncated MBO_DEPTH record");
                        }
                        result.mboDepthCount++;
                        updateExchTs(result, depth.exchTs);
                        break;
                    case CaptureFormat.REC_TRADE:
                        if (CaptureFormat.readTrade(buf, trade) < 0) {
                            throw new IOException("Truncated TRADE record");
                        }
                        result.tradeCount++;
                        updateExchTs(result, trade.exchTs);
                        updateLocalTs(result, trade.localTs);
                        break;
                    case CaptureFormat.REC_INTERVAL:
                        if (CaptureFormat.readInterval(buf, interval) < 0) {
                            throw new IOException("Truncated INTERVAL record");
                        }
                        result.intervalCount++;
                        updateLocalTs(result, interval.localTs);
                        break;
                    case CaptureFormat.REC_CONTROL_RESYNC:
                        if (CaptureFormat.readControlResync(buf, control) < 0) {
                            throw new IOException("Truncated CONTROL_RESYNC record");
                        }
                        result.controlCount++;
                        if (control.reason == Layouts.CONTROL_REASON_STARTUP) {
                            result.sawStartup = true;
                        } else if (control.reason == Layouts.CONTROL_REASON_SHUTDOWN) {
                            result.sawShutdown = true;
                        }
                        break;
                    default:
                        throw new IOException("Unknown record type: " + type);
                }
            }
        }
        return result;
    }

    private static void updateExchTs(Result result, long exchTs) {
        if (exchTs <= 0L) {
            return;
        }
        if (result.firstExchTs == 0L) {
            result.firstExchTs = exchTs;
        }
        result.lastExchTs = exchTs;
    }

    private static void updateLocalTs(Result result, long localTs) {
        if (localTs <= 0L) {
            return;
        }
        if (result.firstLocalTs == 0L) {
            result.firstLocalTs = localTs;
        }
        result.lastLocalTs = localTs;
    }

    private static void printResult(Path path, Result result) {
        System.out.println("capture=" + path.toAbsolutePath());
        System.out.println("headerVersion=" + result.headerVersion);
        System.out.println("counts mboAdd=" + result.mboAddCount
                + " mboReplace=" + result.mboReplaceCount
                + " mboCancel=" + result.mboCancelCount
                + " mboDepth=" + result.mboDepthCount
                + " trade=" + result.tradeCount
                + " interval=" + result.intervalCount
                + " control=" + result.controlCount);
        System.out.println("exchTs first=" + result.firstExchTs + " last=" + result.lastExchTs);
        System.out.println("localTs first=" + result.firstLocalTs + " last=" + result.lastLocalTs);
        System.out.println("markers startup=" + result.sawStartup + " shutdown=" + result.sawShutdown);
    }

    private static final class Result {
        int headerVersion;
        long mboAddCount;
        long mboReplaceCount;
        long mboCancelCount;
        long mboDepthCount;
        long tradeCount;
        long intervalCount;
        long controlCount;
        long firstExchTs;
        long lastExchTs;
        long firstLocalTs;
        long lastLocalTs;
        boolean sawStartup;
        boolean sawShutdown;
    }

    private static final class Args {
        private Path capturePath;
        private boolean allowMissingMarkers;
        private boolean allowZeroIntervals;

        private static Args parse(String[] args) {
            Args parsed = new Args();
            if (args == null) {
                return parsed;
            }
            for (String arg : args) {
                if ("--allow-missing-markers".equals(arg)) {
                    parsed.allowMissingMarkers = true;
                } else if ("--allow-zero-intervals".equals(arg)) {
                    parsed.allowZeroIntervals = true;
                } else if (arg.startsWith("--")) {
                    continue;
                } else if (parsed.capturePath == null) {
                    parsed.capturePath = Path.of(arg);
                }
            }
            return parsed;
        }
    }
}
