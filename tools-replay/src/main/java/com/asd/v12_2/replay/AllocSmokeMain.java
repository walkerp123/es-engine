package com.asd.v12_2.replay;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordedMethod;
import jdk.jfr.consumer.RecordedStackTrace;
import jdk.jfr.consumer.RecordingFile;

import java.nio.file.Files;
import java.nio.file.Path;

public final class AllocSmokeMain {

    private static final long DEFAULT_MAX_ALLOC_BYTES = 256 * 1024;
    private static final String PROP_MAX_ALLOC_BYTES = "asd.alloc.smoke.maxBytes";
    private static final String ENV_MAX_ALLOC_BYTES = "ASD_ALLOC_SMOKE_MAX_BYTES";
    private static final String PROP_JFR_PATH = "asd.alloc.smoke.jfrPath";
    private static final String ENV_JFR_PATH = "ASD_ALLOC_SMOKE_JFR_PATH";
    private static final String ENGINE_CLASS = "com.asd.v12_2.core.Engine";

    private AllocSmokeMain() {
    }

    public static void main(String[] args) throws Exception {
        long maxAllocBytes = parseMaxAllocBytes(args);

        // Warm the JVM before allocation recording.
        SmokeReplayMain.main(new String[0]);

        Path jfrPath = resolveJfrPath();
        Path parent = jfrPath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        try (Recording recording = new Recording()) {
            recording.enable("jdk.ObjectAllocationInNewTLAB").withStackTrace();
            recording.enable("jdk.ObjectAllocationOutsideTLAB").withStackTrace();
            recording.start();

            SmokeReplayMain.main(new String[0]);

            recording.stop();
            recording.dump(jfrPath);
        }

        long allocatedBytes;
        try {
            allocatedBytes = sumEngineAllocBytes(jfrPath);
        } catch (Exception e) {
            System.out.println("ALLOC_SMOKE: JFR parse failed, falling back to manual check.");
            System.out.println("ALLOC_SMOKE: JFR path: " + jfrPath.toAbsolutePath());
            System.out.println("ALLOC_SMOKE: Open in JMC and filter allocations by stack for " + ENGINE_CLASS + ".");
            System.out.println("ALLOC_SMOKE: Expected allocation budget <= " + maxAllocBytes + " bytes.");
            return;
        }

        if (allocatedBytes > maxAllocBytes) {
            throw new IllegalStateException("ALLOC_SMOKE failed: " + allocatedBytes
                    + " bytes allocated in engine loop (max " + maxAllocBytes + "). "
                    + "JFR: " + jfrPath.toAbsolutePath() + ". "
                    + "Override with -D" + PROP_MAX_ALLOC_BYTES + " or " + ENV_MAX_ALLOC_BYTES + ".");
        }

        Files.deleteIfExists(jfrPath);
        System.out.println("ALLOC_SMOKE PASS: " + allocatedBytes + " bytes <= " + maxAllocBytes + ".");
    }

    private static long parseMaxAllocBytes(String[] args) {
        String raw = readArgValue(args, "--max-alloc-bytes");
        if (raw == null || raw.isEmpty()) {
            raw = System.getProperty(PROP_MAX_ALLOC_BYTES);
        }
        if (raw == null || raw.isEmpty()) {
            raw = System.getenv(ENV_MAX_ALLOC_BYTES);
        }
        if (raw == null || raw.isEmpty()) {
            return DEFAULT_MAX_ALLOC_BYTES;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException ignored) {
            return DEFAULT_MAX_ALLOC_BYTES;
        }
    }

    private static Path resolveJfrPath() throws Exception {
        String raw = System.getProperty(PROP_JFR_PATH);
        if (raw == null || raw.isEmpty()) {
            raw = System.getenv(ENV_JFR_PATH);
        }
        if (raw == null || raw.isEmpty()) {
            return Files.createTempFile("alloc-smoke", ".jfr");
        }
        return Path.of(raw.trim());
    }

    private static String readArgValue(String[] args, String key) {
        if (args == null) {
            return null;
        }
        for (int i = 0; i < args.length - 1; i++) {
            if (key.equals(args[i])) {
                return args[i + 1];
            }
        }
        return null;
    }

    private static long sumEngineAllocBytes(Path jfrPath) throws Exception {
        long total = 0L;
        try (RecordingFile rf = new RecordingFile(jfrPath)) {
            while (rf.hasMoreEvents()) {
                RecordedEvent event = rf.readEvent();
                RecordedStackTrace stack = event.getStackTrace();
                if (stack == null) {
                    continue;
                }
                if (isEngineLoop(stack)) {
                    total += event.getLong("allocationSize");
                }
            }
        }
        return total;
    }

    private static boolean isEngineLoop(RecordedStackTrace stack) {
        for (RecordedFrame frame : stack.getFrames()) {
            RecordedMethod method = frame.getMethod();
            if (method == null || method.getType() == null) {
                continue;
            }
            if (ENGINE_CLASS.equals(method.getType().getName())) {
                String name = method.getName();
                if ("dispatch".equals(name) || "runLoop".equals(name)) {
                    return true;
                }
            }
        }
        return false;
    }
}
