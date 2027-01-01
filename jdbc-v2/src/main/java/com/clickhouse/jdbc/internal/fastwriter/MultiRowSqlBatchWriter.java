package com.clickhouse.jdbc.internal.fastwriter;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Multi-row {@code INSERT ... VALUES (...), (...)} batch writer built on top of {@link FastSqlBatchWriter}.
 * <p>
 * Pre-encodes {@code header}, {@code rowDelimiter}, {@code footer}, and {@code rowTemplate} to UTF-8 bytes once
 * at initialization. Call {@link #beginBatch(OutputStream)}, one or more {@code writeRow(...)} overloads, and
 * {@link #endBatch(OutputStream)}.
 * <p>
 * Immutable pre-encoded templates can be shared across threads via {@link #newWriter()}; each writer instance
 * maintains its own batch state and scratch buffer and must be confined to a single thread.
 */
public final class MultiRowSqlBatchWriter {

    private static final byte[] EMPTY_BYTES = new byte[0];

    private final byte[] headerBytes;
    private final byte[] delimiterBytes;
    private final byte[] footerBytes;
    private final FastSqlBatchWriter rowWriter;

    private boolean batchOpen;
    private int rowCount;

    public MultiRowSqlBatchWriter(String header, String rowTemplate, String rowDelimiter, String footer) {
        Objects.requireNonNull(header, "header must not be null");
        Objects.requireNonNull(rowTemplate, "rowTemplate must not be null");
        Objects.requireNonNull(rowDelimiter, "rowDelimiter must not be null");
        this.headerBytes = header.isEmpty() ? EMPTY_BYTES : header.getBytes(StandardCharsets.UTF_8);
        this.delimiterBytes = rowDelimiter.isEmpty() ? EMPTY_BYTES : rowDelimiter.getBytes(StandardCharsets.UTF_8);
        this.footerBytes = (footer == null || footer.isEmpty()) ? EMPTY_BYTES : footer.getBytes(StandardCharsets.UTF_8);
        this.rowWriter = new FastSqlBatchWriter(rowTemplate);
    }

    private MultiRowSqlBatchWriter(byte[] headerBytes, byte[] delimiterBytes, byte[] footerBytes,
                                   FastSqlBatchWriter rowWriter) {
        this.headerBytes = headerBytes;
        this.delimiterBytes = delimiterBytes;
        this.footerBytes = footerBytes;
        this.rowWriter = rowWriter;
    }

    /**
     * Creates a new multi-row writer sharing the immutable compiled UTF-8 templates with independent batch state
     * and numeric scratch buffer.
     *
     * @return new {@link MultiRowSqlBatchWriter} sharing the compiled templates
     */
    public MultiRowSqlBatchWriter newWriter() {
        return new MultiRowSqlBatchWriter(headerBytes, delimiterBytes, footerBytes, rowWriter.newWriter());
    }

    public int getParameterCount() {
        return rowWriter.getParameterCount();
    }

    public int getRowCount() {
        return rowCount;
    }

    public SqlParameterBinder newBinder() {
        return rowWriter.newBinder();
    }

    public void beginBatch(OutputStream out) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        if (batchOpen) {
            throw new IllegalStateException("Batch is already open; call endBatch() before starting a new batch");
        }
        if (headerBytes.length > 0) {
            out.write(headerBytes);
        }
        batchOpen = true;
        rowCount = 0;
    }

    public void writeRow(OutputStream out, Object... params) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        ensureBatchOpen();
        rowWriter.validateParameterCount(params == null ? 0 : params.length);
        if (rowCount > 0 && delimiterBytes.length > 0) {
            out.write(delimiterBytes);
        }
        rowWriter.writeRow(out, params);
        rowCount++;
    }

    public void writeRow(OutputStream out, SqlParameterBinder binder) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        ensureBatchOpen();
        rowWriter.validateParameterCount(binder == null ? 0 : binder.size());
        if (rowCount > 0 && delimiterBytes.length > 0) {
            out.write(delimiterBytes);
        }
        rowWriter.writeRow(out, binder);
        rowCount++;
    }

    public void writeRow(OutputStream out, long p1, CharSequence p2, boolean p3) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        ensureBatchOpen();
        rowWriter.validateParameterCount(3);
        if (rowCount > 0 && delimiterBytes.length > 0) {
            out.write(delimiterBytes);
        }
        rowWriter.writeRow(out, p1, p2, p3);
        rowCount++;
    }

    public void endBatch(OutputStream out) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        ensureBatchOpen();
        if (footerBytes.length > 0) {
            out.write(footerBytes);
        }
        batchOpen = false;
        rowCount = 0;
    }

    private void ensureBatchOpen() {
        if (!batchOpen) {
            throw new IllegalStateException("Batch is not open; call beginBatch() first");
        }
    }
}
