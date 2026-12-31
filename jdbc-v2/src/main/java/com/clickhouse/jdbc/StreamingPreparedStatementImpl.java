package com.clickhouse.jdbc;

import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.clickhouse.jdbc.internal.ParsedPreparedStatement;
import com.clickhouse.jdbc.internal.fastwriter.FastSqlBatchWriter;
import com.clickhouse.jdbc.internal.fastwriter.SqlParameterBinder;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TimeZone;
import java.util.UUID;

/**
 * Streaming {@link PreparedStatement} implementation backed by {@link FastSqlBatchWriter} and
 * {@link SqlParameterBinder}.
 * <p>
 * Common parameter types are bound directly without boxing or intermediate {@link String} allocations and
 * written as UTF-8 bytes directly to the HTTP request stream (for single executions) or fixed-size byte chunks
 * (for batches). Complex JDBC types (arrays, tuples, maps, streams, etc.) reuse
 * {@link PreparedStatementImpl#encodeObject(Object, Long)} so SQL rendering stays consistent with the legacy path.
 */
public class StreamingPreparedStatementImpl extends PreparedStatementImpl implements PreparedStatement {

    private static final int STREAM_BUFFER_SIZE = 64 * 1024;
    private static final long MAX_SAFE_EPOCH_SECONDS = (Long.MAX_VALUE - 999_999_999L) / 1_000_000_000L;
    private static final long MIN_SAFE_EPOCH_SECONDS = Long.MIN_VALUE / 1_000_000_000L;

    private final FastSqlBatchWriter rawWriter;
    private final FastSqlBatchWriter escapedWriter;

    private final SqlParameterBinder binder;
    private final boolean[] paramSet;
    private TimeZone cachedTimeZone;
    private ZoneId cachedZoneId;

    private FastSqlBatchWriter batchWriter;
    private ChunkedByteBuffer batchBuffer;
    private int batchRowCount;
    private List<ChunkedByteBuffer> statementBatch;

    public StreamingPreparedStatementImpl(ConnectionImpl connection, String sql,
                                          ParsedPreparedStatement parsedStatement) throws SQLException {
        super(connection, sql, parsedStatement, false);

        this.rawWriter = new FastSqlBatchWriter(originalSql, parsedStatement);

        // JDBC escape syntax (e.g. {d '...'}, {ts '...'}, {fn ...}) can rewrite the SQL text,
        // shifting both the VALUES (...) bounds and every '?' offset — and can even turn a
        // non-batchable raw statement into a valid single-group INSERT ... VALUES (...) or vice versa.
        // Re-parse the translated SQL so escapedWriter owns a CompiledTemplate with exact bounds,
        // offsets, and batchability when escape processing is enabled.
        FastSqlBatchWriter escaped = this.rawWriter;
        if (originalSql.indexOf('{') >= 0) {
            String escapedSql = escapedSQLToNative(originalSql);
            if (!escapedSql.equals(originalSql)) {
                ParsedPreparedStatement escapedParsed = connection.getSqlParser().parsePreparedStatement(escapedSql);
                escaped = new FastSqlBatchWriter(escapedSql, escapedParsed);
            }
        }
        this.escapedWriter = escaped;

        this.binder = new SqlParameterBinder(argCount);
        this.paramSet = new boolean[argCount];
    }

    // Selected per execution rather than at construction because JDBC allows callers to toggle
    // Statement#setEscapeProcessing(boolean) after prepareStatement(sql) returns.
    private FastSqlBatchWriter activeWriter() {
        return isEscapeProcessingEnabled() ? escapedWriter : rawWriter;
    }

    private int checkParamIndex(int parameterIndex) throws SQLException {
        int idx = parameterIndex - 1;
        if (idx < 0 || idx >= argCount) {
            throw new SQLException("Parameter index out of range: " + parameterIndex
                    + " (expected 1.." + argCount + ")", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        return idx;
    }

    private void ensureAllParametersSet() throws SQLException {
        for (int i = 0; i < argCount; i++) {
            if (!paramSet[i]) {
                throw new SQLException("Parameter at position '" + (i + 1) + "' is not set");
            }
        }
    }

    private ZoneId getDefaultZoneId() {
        TimeZone tz = defaultCalendar.getTimeZone();
        if (cachedZoneId == null || !tz.equals(cachedTimeZone)) {
            cachedTimeZone = tz;
            cachedZoneId = tz.toZoneId();
        }
        return cachedZoneId;
    }

    private void bindEpochNanos(int idx, long epochSeconds, int nano, Object fallbackObject) throws SQLException {
        if (epochSeconds >= MIN_SAFE_EPOCH_SECONDS && epochSeconds <= MAX_SAFE_EPOCH_SECONDS) {
            binder.setUnixTimestamp64Nano(idx, epochSeconds * 1_000_000_000L + nano);
        } else {
            binder.setRawSql(idx, encodeObject(fallbackObject));
        }
        paramSet[idx] = true;
    }

    private void bindObject(int idx, Object x, Long length) throws SQLException {
        if (x == null) {
            binder.setNull(idx);
        } else if (x instanceof String) {
            binder.setCharSequence(idx, (String) x);
        } else if (x instanceof Integer) {
            binder.setInt(idx, ((Integer) x).intValue());
        } else if (x instanceof Long) {
            binder.setLong(idx, ((Long) x).longValue());
        } else if (x instanceof Boolean) {
            binder.setInt(idx, ((Boolean) x).booleanValue() ? 1 : 0);
        } else if (x instanceof Double) {
            binder.setDouble(idx, ((Double) x).doubleValue());
        } else if (x instanceof Float) {
            binder.setFloat(idx, ((Float) x).floatValue());
        } else if (x instanceof Short) {
            binder.setInt(idx, ((Short) x).shortValue());
        } else if (x instanceof Byte) {
            binder.setInt(idx, ((Byte) x).byteValue());
        } else if (x instanceof LocalDate) {
            binder.setLocalDate(idx, (LocalDate) x);
        } else if (x instanceof Date) {
            binder.setLocalDate(idx, ((Date) x).toLocalDate());
        } else if (x instanceof Timestamp) {
            binder.setLocalDateTime(idx, ((Timestamp) x).toLocalDateTime());
        } else if (x instanceof LocalDateTime) {
            LocalDateTime ldt = (LocalDateTime) x;
            long epochSeconds = ldt.toEpochSecond(getDefaultZoneId().getRules().getOffset(ldt));
            bindEpochNanos(idx, epochSeconds, ldt.getNano(), ldt);
            return;
        } else if (x instanceof Instant) {
            Instant instant = (Instant) x;
            bindEpochNanos(idx, instant.getEpochSecond(), instant.getNano(), instant);
            return;
        } else if (x instanceof OffsetDateTime) {
            Instant instant = ((OffsetDateTime) x).toInstant();
            bindEpochNanos(idx, instant.getEpochSecond(), instant.getNano(), instant);
            return;
        } else if (x instanceof ZonedDateTime) {
            Instant instant = ((ZonedDateTime) x).toInstant();
            bindEpochNanos(idx, instant.getEpochSecond(), instant.getNano(), instant);
            return;
        } else if (x instanceof UUID) {
            binder.setObject(idx, x);
        } else {
            binder.setRawSql(idx, encodeObject(x, length));
        }
        paramSet[idx] = true;
    }

    private void writeSingleStatement(OutputStream out, FastSqlBatchWriter writer) throws IOException {
        BufferedOutputStream buffered = new BufferedOutputStream(out, STREAM_BUFFER_SIZE);
        writer.writeStatement(buffered, binder);
        buffered.flush();
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        ensureOpen();
        ensureAllParametersSet();
        currentUpdateCount = -1;
        final FastSqlBatchWriter writer = activeWriter();
        currentResultSet = executeQueryStreamImpl(originalSql,
                out -> writeSingleStatement(out, writer), localSettings);
        if (currentResultSet == null) {
            throw new SQLException("executeQuery() requires a ResultSet; use execute() for statements that do not produce one.",
                    ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        return currentResultSet;
    }

    @Override
    public int executeUpdate() throws SQLException {
        return (int) executeLargeUpdate();
    }

    @Override
    public long executeLargeUpdate() throws SQLException {
        ensureOpen();
        ensureAllParametersSet();
        final FastSqlBatchWriter writer = activeWriter();
        return executeUpdateStreamImpl(originalSql,
                out -> writeSingleStatement(out, writer), localSettings);
    }

    @Override
    public boolean execute() throws SQLException {
        ensureOpen();
        ensureAllParametersSet();
        currentUpdateCount = -1;
        final FastSqlBatchWriter writer = activeWriter();
        if (parsedPreparedStatement.isHasResultSet()) {
            currentResultSet = executeQueryStreamImpl(originalSql,
                    out -> writeSingleStatement(out, writer), localSettings);
            return currentResultSet != null;
        } else {
            currentUpdateCount = executeUpdateStreamImpl(originalSql,
                    out -> writeSingleStatement(out, writer), localSettings);
            return false;
        }
    }

    @Override
    public void addBatch() throws SQLException {
        ensureOpen();
        ensureAllParametersSet();
        FastSqlBatchWriter writer = activeWriter();
        try {
            if (writer.isInsertValuesBatchable()) {
                if (batchBuffer == null) {
                    batchBuffer = new ChunkedByteBuffer();
                }
                if (batchRowCount == 0) {
                    batchWriter = writer;
                } else {
                    batchBuffer.write(',');
                }
                writer.writeRow(batchBuffer, binder);
                batchRowCount++;
            } else {
                if (statementBatch == null) {
                    statementBatch = new ArrayList<>();
                }
                ChunkedByteBuffer entry = new ChunkedByteBuffer();
                writer.writeStatement(entry, binder);
                statementBatch.add(entry);
            }
        } catch (IOException e) {
            throw new SQLException("Error buffering batch row", ExceptionUtils.SQL_STATE_SQL_ERROR, e);
        }
    }

    @Override
    public void clearBatch() throws SQLException {
        super.clearBatch();
        batchWriter = null;
        if (batchBuffer != null) {
            batchBuffer.reset();
        }
        batchRowCount = 0;
        if (statementBatch != null) {
            statementBatch.clear();
        }
    }

    @Override
    public int[] executeBatch() throws SQLException {
        long[] large = executeLargeBatch();
        int[] results = new int[large.length];
        for (int i = 0; i < large.length; i++) {
            results[i] = (int) large[i];
        }
        return results;
    }

    @Override
    public long[] executeLargeBatch() throws SQLException {
        ensureOpen();
        if (batchRowCount > 0) {
            int rowCount = batchRowCount;
            long updateCount;
            try {
                updateCount = executeBatchStream();
            } catch (SQLException e) {
                throw ExceptionUtils.toBatchUpdateException(e, new long[0]);
            }
            long[] results = new long[rowCount];
            Arrays.fill(results, updateCount == rowCount ? 1L : Statement.SUCCESS_NO_INFO);
            clearBatch();
            return results;
        }
        if (statementBatch == null || statementBatch.isEmpty()) {
            return new long[0];
        }
        long[] results = new long[statementBatch.size()];
        for (int i = 0; i < statementBatch.size(); i++) {
            final ChunkedByteBuffer entry = statementBatch.get(i);
            try {
                results[i] = executeUpdateStreamImpl(originalSql, entry::writeTo, localSettings);
            } catch (SQLException e) {
                throw ExceptionUtils.toBatchUpdateException(e, Arrays.copyOf(results, i));
            }
        }
        clearBatch();
        return results;
    }

    private long executeBatchStream() throws SQLException {
        final FastSqlBatchWriter writer = batchWriter != null ? batchWriter : activeWriter();
        final ChunkedByteBuffer buffer = batchBuffer;
        return executeUpdateStreamImpl(originalSql, out -> {
            writer.writePrefix(out);
            buffer.writeTo(out);
            writer.writeSuffix(out);
        }, localSettings);
    }

    @Override
    public void clearParameters() throws SQLException {
        ensureOpen();
        binder.reset();
        Arrays.fill(paramSet, false);
    }

    @Override
    public void close() throws SQLException {
        super.close();
        batchWriter = null;
        batchBuffer = null;
        batchRowCount = 0;
        statementBatch = null;
        binder.reset();
        Arrays.fill(paramSet, false);
    }

    @Override
    protected void setParameterValue(int parameterIndex, Object x, Long length) throws SQLException {
        bindObject(checkParamIndex(parameterIndex), x, length);
    }

    @Override
    void checkStreamParameterIndex(int parameterIndex) throws SQLException {
        checkParamIndex(parameterIndex);
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        ensureOpen();
        int idx = checkParamIndex(parameterIndex);
        binder.setInt(idx, x ? 1 : 0);
        paramSet[idx] = true;
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        setInt(parameterIndex, x);
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        setInt(parameterIndex, x);
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        ensureOpen();
        int idx = checkParamIndex(parameterIndex);
        binder.setInt(idx, x);
        paramSet[idx] = true;
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        ensureOpen();
        int idx = checkParamIndex(parameterIndex);
        binder.setLong(idx, x);
        paramSet[idx] = true;
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        ensureOpen();
        int idx = checkParamIndex(parameterIndex);
        binder.setFloat(idx, x);
        paramSet[idx] = true;
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        ensureOpen();
        int idx = checkParamIndex(parameterIndex);
        binder.setDouble(idx, x);
        paramSet[idx] = true;
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        ensureOpen();
        int idx = checkParamIndex(parameterIndex);
        binder.setCharSequence(idx, x);
        paramSet[idx] = true;
    }

    /**
     * Fixed-chunk {@link OutputStream} for batch row buffering without array-resizing copies.
     */
    private static final class ChunkedByteBuffer extends OutputStream {
        private static final int CHUNK_SIZE = 64 * 1024;
        private final List<byte[]> chunks = new ArrayList<>();
        private byte[] current;
        private int pos;

        ChunkedByteBuffer() {
            this.current = new byte[CHUNK_SIZE];
            this.chunks.add(this.current);
        }

        @Override
        public void write(int b) {
            if (pos == current.length) {
                nextChunk();
            }
            current[pos++] = (byte) b;
        }

        @Override
        public void write(byte[] b, int off, int len) {
            int remaining = len;
            int srcPos = off;
            while (remaining > 0) {
                int space = current.length - pos;
                if (space == 0) {
                    nextChunk();
                    space = current.length;
                }
                int toCopy = Math.min(space, remaining);
                System.arraycopy(b, srcPos, current, pos, toCopy);
                pos += toCopy;
                srcPos += toCopy;
                remaining -= toCopy;
            }
        }

        private void nextChunk() {
            current = new byte[CHUNK_SIZE];
            chunks.add(current);
            pos = 0;
        }

        void writeTo(OutputStream out) throws IOException {
            int lastIdx = chunks.size() - 1;
            for (int i = 0; i < lastIdx; i++) {
                byte[] chunk = chunks.get(i);
                out.write(chunk, 0, chunk.length);
            }
            if (pos > 0) {
                out.write(chunks.get(lastIdx), 0, pos);
            }
        }

        void reset() {
            byte[] first = chunks.get(0);
            chunks.clear();
            chunks.add(first);
            current = first;
            pos = 0;
        }
    }
}
