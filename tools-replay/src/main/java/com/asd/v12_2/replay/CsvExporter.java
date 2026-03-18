package com.asd.v12_2.replay;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Locale;

/**
 * Deterministic CSV exporter for replay decisions/signals.
 * Writes rows in the exact order received; no randomness, no timestamps generated here.
 */
public final class CsvExporter implements AutoCloseable {

    private final BufferedWriter writer;
    private final StringBuilder sb = new StringBuilder(256);
    private final MessageDigest digest;

    public CsvExporter(File outFile) throws IOException {
        this(new FileOutputStream(outFile, false), null);
    }

    public CsvExporter(File outFile, MessageDigest digest) throws IOException {
        this(new FileOutputStream(outFile, false), digest);
    }

    public CsvExporter(OutputStream out, MessageDigest digest) throws IOException {
        this.writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8));
        this.digest = digest;
        writeHeader();
    }

    private void writeHeader() throws IOException {
        writer.write("type,ts,detail1,detail2,detail3\n");
    }

    // SINGLE-THREADED: Called only from Engine consumer thread
    public void recordSignal(long ts, String detail1, String detail2, String detail3) throws IOException {
        writeRow("signal", ts, detail1, detail2, detail3);
    }

    public void recordVot(long ts, double pDir, double pFill, double markout) throws IOException {
        writeRow("vot", ts,
                Double.toString(pDir),
                Double.toString(pFill),
                Double.toString(markout));
    }

    public void recordDecision(long ts, String decision, String reason) throws IOException {
        writeRow("decision", ts, decision, reason, "");
    }

    public void recordDecisionRecord(long ts, String detail1, String detail2, String detail3)
            throws IOException {
        writeRow("decision", ts, detail1, detail2, detail3);
    }

    public void recordState(long ts, String state) throws IOException {
        writeRow("state", ts, state, "", "");
    }

    public void recordOrder(long ts, boolean isBuy, int priceTicks, int size) throws IOException {
        writeRow("order", ts, Boolean.toString(isBuy), Integer.toString(priceTicks), Integer.toString(size));
    }

    private void writeRow(String type, long ts, String d1, String d2, String d3) throws IOException {
        sb.setLength(0);
        sb.append(type).append(',')
                .append(ts).append(',')
                .append(safe(d1)).append(',')
                .append(safe(d2)).append(',')
                .append(safe(d3)).append('\n');
        String row = sb.toString();
        writer.write(row);
        if (digest != null) {
            digest.update(row.getBytes(StandardCharsets.UTF_8));
        }
    }

    private String safe(String s) {
        return s == null ? "" : s.replace(',', ';');
    }

    public void flush() throws IOException {
        writer.flush();
    }

    @Override
    public void close() throws IOException {
        writer.flush();
        writer.close();
    }
}
