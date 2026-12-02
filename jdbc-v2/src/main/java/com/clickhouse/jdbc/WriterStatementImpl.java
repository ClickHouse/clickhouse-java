package com.clickhouse.jdbc;

import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatWriter;
import com.clickhouse.client.api.data_formats.RowBinaryFormatWriter;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.clickhouse.jdbc.internal.ParsedPreparedStatement;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLType;
import java.sql.SQLXML;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implements data streaming through Client Writer API.
 * See {@link PreparedStatementImpl}
 *
 */
public class WriterStatementImpl extends PreparedStatementImpl implements PreparedStatement {

    private static final Logger LOG = LoggerFactory.getLogger(WriterStatementImpl.class);

    /**
     * Default maximum size of the read buffer of the stream setters, in bytes or characters.
     */
    private static final int DEFAULT_STREAM_BUFFER_SIZE = 8192;

    private ByteArrayOutputStream out;
    private ClickHouseBinaryFormatWriter writer;
    private final TableSchema tableSchema;
    private final int streamBufferSize;

    public WriterStatementImpl(ConnectionImpl connection, String originalSql, TableSchema tableSchema,
                               ParsedPreparedStatement parsedStatement)
            throws SQLException {
        this(connection, originalSql, tableSchema, parsedStatement, DEFAULT_STREAM_BUFFER_SIZE);
    }

    /**
     * @param streamBufferSize maximum size of the read buffer of the stream setters, in bytes for an
     *                         {@code InputStream} and in characters for a {@code Reader}. A setter with a
     *                         length that is not more than this size reads into an array of that length.
     * @throws IllegalArgumentException when {@code streamBufferSize} is not positive
     */
    public WriterStatementImpl(ConnectionImpl connection, String originalSql, TableSchema tableSchema,
                               ParsedPreparedStatement parsedStatement, int streamBufferSize)
            throws SQLException {
        super(connection, originalSql, parsedStatement);
        if (streamBufferSize <= 0) {
            throw new IllegalArgumentException("Stream buffer size must be positive: " + streamBufferSize);
        }
        this.streamBufferSize = streamBufferSize;

        if (parsedStatement.getInsertColumns() != null) {
            List<ClickHouseColumn> insertColumns = new ArrayList<>();
            for (String column : parsedStatement.getInsertColumns()) {
                insertColumns.add(tableSchema.getColumnByName(column));
            }
            this.tableSchema = new TableSchema(tableSchema.getTableName(), tableSchema.getQuery(),
                    tableSchema.getDatabaseName(), insertColumns);
        } else {
            this.tableSchema = tableSchema;
        }
        try {
            resetWriter();
        } catch (IOException e) {
            throw new SQLException(e);
        }
    }

    private void resetWriter() throws IOException {
        if (out != null) {
            out.close();
        }

        out = new ByteArrayOutputStream();
        writer = new RowBinaryFormatWriter(out, tableSchema, tableSchema.hasDefaults() ?
                ClickHouseFormat.RowBinaryWithDefaults : ClickHouseFormat.RowBinary);
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        ensureOpen();
        throw new UnsupportedOperationException("bug. This PreparedStatement implementation should not be used with queries");
    }

    @Override
    public int executeUpdate() throws SQLException {
        return (int) this.executeLargeUpdate();
    }

    @Override
    public boolean getMoreResults() throws SQLException {
        return false; // no result sets
    }

    @Override
    public ResultSet getResultSet() throws SQLException {
        return null; // no result set
    }

    @Override
    public long executeLargeUpdate() throws SQLException {
        ensureOpen();

        // commit whatever changes
        try {
            writer.commitRow();
        } catch (Exception e) {
            handleSocketTimeoutException(e);
            throw new SQLException(e);
        }

        int updateCount = 0;
        InputStream in = new ByteArrayInputStream(out.toByteArray());
        InsertSettings settings = new InsertSettings();
        settings.setQueryId(setLastQueryID(settings.getQueryId()));

        try (InsertResponse response = queryTimeout == 0 ?
                connection.getClient().insert(tableSchema.getTableName(),in, writer.getFormat(), settings).get()
                : connection.getClient().insert(tableSchema.getTableName(),in, writer.getFormat(), settings).get(queryTimeout, TimeUnit.SECONDS)) {
            updateCount = Math.max(0, (int) response.getWrittenRows()); // when statement alters schema no result rows returned.
            lastQueryId = response.getQueryId();
        } catch (Exception e) {
            handleSocketTimeoutException(e);
            throw ExceptionUtils.toSqlState(e);
        } finally {
            try {
                resetWriter();
            } catch (Exception e) {
                LOG.debug("Failed to reset writer after insert", e);
            }
        }
        return updateCount;
    }

    @Override
    public void setNull(int parameterIndex, int sqlType) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, null);
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, x);
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        ensureOpen();
        writer.setByte(parameterIndex, x);
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        ensureOpen();
        writer.setShort(parameterIndex, x);
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        ensureOpen();
        writer.setInteger(parameterIndex, x);
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        ensureOpen();
        writer.setLong(parameterIndex, x);
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        ensureOpen();
        writer.setFloat(parameterIndex, x);
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        ensureOpen();
        writer.setDouble(parameterIndex, x);
    }

    @Override
    public void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLException {
        ensureOpen();
        writer.setBigDecimal(parameterIndex, x);
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        ensureOpen();
        writer.setString(parameterIndex, x);
    }

    @Override
    public void setBytes(int parameterIndex, byte[] x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, x);
    }

    @Override
    public void setDate(int parameterIndex, Date x) throws SQLException {
        setDate(parameterIndex, x, defaultCalendar);
    }

    @Override
    public void setTime(int parameterIndex, Time x) throws SQLException {
        setTime(parameterIndex, x, defaultCalendar);
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x) throws SQLException {
        setTimestamp(parameterIndex, x, defaultCalendar);
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, int length) throws SQLException {
        setAsciiStream(parameterIndex, x, (long) length);
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, readBytes(parameterIndex, x, Long.MAX_VALUE));
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, readBytes(parameterIndex, x, length));
    }

    @Override
    public void setUnicodeStream(int parameterIndex, InputStream x, int length) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, readBytes(parameterIndex, x, length));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, int length) throws SQLException {
        setBinaryStream(parameterIndex, x, (long) length);
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, readBytes(parameterIndex, x, Long.MAX_VALUE));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, readBytes(parameterIndex, x, length));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x, int length) throws SQLException {
        setCharacterStream(parameterIndex, x, (long) length);
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        writer.setString(parameterIndex, readChars(parameterIndex, x, length));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        writer.setString(parameterIndex, readChars(parameterIndex, x, Long.MAX_VALUE));
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader x) throws SQLException {
        setCharacterStream(parameterIndex, x);
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader x, long length) throws SQLException {
        setCharacterStream(parameterIndex, x, length);
    }

    /**
     * Reads the bytes of a stream parameter. The writer keeps only the value, so the stream is read when
     * the parameter is set.
     *
     * @param parameterIndex index of the parameter, for the error message
     * @param x              stream, or {@code null}
     * @param length         number of bytes to read, or {@link Long#MAX_VALUE} to read to the end of the stream
     * @return the bytes, or {@code null} when {@code x} is {@code null}
     * @throws SQLException when the length is negative, the stream ends before {@code length} bytes,
     *                      the stream returns more bytes than requested, or the stream cannot be read
     */
    private byte[] readBytes(int parameterIndex, InputStream x, long length) throws SQLException {
        checkStreamLength(parameterIndex, length);
        if (x == null) {
            return null;
        }
        try {
            if (length <= streamBufferSize) {
                // the value fits one buffer: read it into the result directly
                byte[] bytes = new byte[(int) length];
                checkStreamEnd(parameterIndex, length, fill(x, bytes, bytes.length));
                return bytes;
            }
            // the stream can be shorter than the length, so allocate only as the data arrives
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            byte[] buffer = new byte[streamBufferSize];
            long remaining = length;
            while (remaining > 0) {
                int chunk = (int) Math.min(buffer.length, remaining);
                int read = fill(x, buffer, chunk);
                bytes.write(buffer, 0, read);
                remaining -= read;
                if (read < chunk) {
                    break;
                }
            }
            if (length != Long.MAX_VALUE) {
                checkStreamEnd(parameterIndex, length, bytes.size());
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new SQLException("Failed to read the stream of parameter " + parameterIndex,
                    ExceptionUtils.SQL_STATE_SQL_ERROR, e);
        }
    }

    /**
     * Reads the characters of a character stream parameter. The writer keeps only the value, so the
     * stream is read when the parameter is set.
     *
     * @param parameterIndex index of the parameter, for the error message
     * @param x              reader, or {@code null}
     * @param length         number of characters to read, or {@link Long#MAX_VALUE} to read to the end of the
     *                       stream
     * @return the characters, or {@code null} when {@code x} is {@code null}
     * @throws SQLException when the length is negative, the stream ends before {@code length} characters,
     *                      the stream returns more characters than requested, or the stream cannot be read
     */
    private String readChars(int parameterIndex, Reader x, long length) throws SQLException {
        checkStreamLength(parameterIndex, length);
        if (x == null) {
            return null;
        }
        try {
            if (length <= streamBufferSize) {
                // the value fits one buffer: read it into an array of that length, with no builder
                char[] chars = new char[(int) length];
                checkStreamEnd(parameterIndex, length, fill(x, chars, chars.length));
                return new String(chars);
            }
            // the stream can be shorter than the length, so allocate only as the data arrives
            StringBuilder chars = new StringBuilder();
            char[] buffer = new char[streamBufferSize];
            long remaining = length;
            while (remaining > 0) {
                int chunk = (int) Math.min(buffer.length, remaining);
                int read = fill(x, buffer, chunk);
                chars.append(buffer, 0, read);
                remaining -= read;
                if (read < chunk) {
                    break;
                }
            }
            if (length != Long.MAX_VALUE) {
                checkStreamEnd(parameterIndex, length, chars.length());
            }
            return chars.toString();
        } catch (IOException e) {
            throw new SQLException("Failed to read the stream of parameter " + parameterIndex,
                    ExceptionUtils.SQL_STATE_SQL_ERROR, e);
        }
    }

    /**
     * Reads into {@code buffer} until {@code length} bytes are read or the stream has no more data. A read that
     * returns 0 bytes ends the data, as -1 does, so a stream that returns 0 cannot make the loop spin.
     *
     * @return number of bytes read, less than {@code length} only when the stream has no more data
     * @throws IOException when the stream cannot be read, or returns more bytes than requested
     */
    private int fill(InputStream x, byte[] buffer, int length) throws IOException {
        int count = 0;
        int read;
        while (count < length && (read = x.read(buffer, count, length - count)) > 0) {
            count = addRead(count, read, length);
        }
        return count;
    }

    /**
     * Reads into {@code buffer} until {@code length} characters are read or the stream has no more data. A read
     * that returns 0 characters ends the data, as -1 does, so a reader that returns 0 cannot make the loop spin.
     *
     * @return number of characters read, less than {@code length} only when the stream has no more data
     * @throws IOException when the stream cannot be read, or returns more characters than requested
     */
    private int fill(Reader x, char[] buffer, int length) throws IOException {
        int count = 0;
        int read;
        while (count < length && (read = x.read(buffer, count, length - count)) > 0) {
            count = addRead(count, read, length);
        }
        return count;
    }

    /**
     * @return {@code count + read}
     * @throws IOException when {@code read} is more than the {@code length - count} that was requested
     */
    private int addRead(int count, int read, int length) throws IOException {
        if (read > length - count) {
            throw new IOException("The stream returned " + read + " for a read of at most " + (length - count));
        }
        return count + read;
    }

    private void checkStreamLength(int parameterIndex, long length) throws SQLException {
        if (length < 0) {
            throw new SQLException("Stream length cannot be negative: " + length + " (parameter " + parameterIndex
                    + ")", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
    }

    /**
     * Checks that a stream of a known length gave exactly {@code length} bytes or characters.
     *
     * @param parameterIndex index of the parameter, for the error message
     * @param length         number of bytes or characters that the stream must give
     * @param read           number of bytes or characters read from the stream
     * @throws SQLException          when the stream ended before {@code length}
     * @throws IllegalStateException when more than {@code length} was read, which is a bug of this class
     */
    private void checkStreamEnd(int parameterIndex, long length, long read) throws SQLException {
        if (read < length) {
            throw new SQLException("The stream of parameter " + parameterIndex + " ended after " + read + " of "
                    + length, ExceptionUtils.SQL_STATE_SQL_ERROR);
        }
        if (read > length) {
            throw new IllegalStateException("Read " + read + " from the stream of parameter " + parameterIndex
                    + ", more than its length " + length);
        }
    }

    @Override
    public void clearParameters() throws SQLException {
        ensureOpen();
        writer.clearRow();
    }

    @Override
    public boolean execute() throws SQLException {
        executeLargeUpdate();
        return false; // no result set
    }

    @Override
    public void addBatch() throws SQLException {
        ensureOpen();
        try {
            writer.commitRow();
        } catch (Exception e) {
            handleSocketTimeoutException(e);
            throw new SQLException(e);
        }
    }

    @Override
    public void setClob(int parameterIndex, Clob x) throws SQLException {
        ensureOpen();
        setClob(parameterIndex, x.getCharacterStream());
    }

    @Override
    public void setClob(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        setClob(parameterIndex, x, -1);
    }

    @Override
    public void setClob(int parameterIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        writer.setReader(parameterIndex, x, length);
    }

    @Override
    public void setBlob(int parameterIndex, Blob x) throws SQLException {
        ensureOpen();
        setBlob(parameterIndex, x.getBinaryStream(), x.length());
    }

    @Override
    public void setBlob(int parameterIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        writer.setInputStream(parameterIndex, x, length);
    }

    @Override
    public void setBlob(int parameterIndex, InputStream inputStream) throws SQLException {
        ensureOpen();
        writer.setInputStream(parameterIndex, inputStream, -1);
    }

    @Override
    public void setNClob(int parameterIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        writer.setReader(parameterIndex, x, length);
    }

    @Override
    public void setNClob(int parameterIndex, NClob x) throws SQLException {
        ensureOpen();
        setNClob(parameterIndex, x.getCharacterStream(), x.length());
    }

    @Override
    public void setNClob(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        setNClob(parameterIndex, x, -1);
    }

    @Override
    public void setSQLXML(int parameterIndex, SQLXML x) throws SQLException {
        ensureOpen();
        writer.setReader(parameterIndex, x.getCharacterStream(), -1);
    }

    @Override
    public void setArray(int parameterIndex, Array x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, x.getArray());
    }

    @Override
    public void setDate(int parameterIndex, Date x, Calendar cal) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, DataTypeUtils.toLocalDate(x, cal.getTimeZone()));
    }

    @Override
    public void setTime(int parameterIndex, Time x, Calendar cal) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, DataTypeUtils.toLocalTime(x, cal.getTimeZone()));
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x, Calendar cal) throws SQLException {
        ensureOpen();
        writer.setDateTime(parameterIndex, DataTypeUtils.toLocalDateTime(x, cal.getTimeZone()));
    }

    @Override
    public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, null);
    }

    @Override
    public void setURL(int parameterIndex, URL x) throws SQLException {
        ensureOpen();
        writer.setString(parameterIndex, x == null ? null : x.toString());
    }

    @Override
    public void setRowId(int parameterIndex, RowId x) throws SQLException {
        ensureOpen();
        throw new SQLException("ROWID is not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }

    @Override
    public void setNString(int parameterIndex, String value) throws SQLException {
        ensureOpen();
        writer.setString(parameterIndex, value);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        ensureOpen();
        isValidForTargetType(x, targetSqlType);
        setObject(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        ensureOpen();
        isValidForTargetType(x, targetSqlType);
        setObject(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x, SQLType targetSqlType) throws SQLException {
        ensureOpen();
        isValidForTargetType(x, targetSqlType.getVendorTypeNumber());
        setObject(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x, SQLType targetSqlType, int scaleOrLength) throws SQLException {
        ensureOpen();
        isValidForTargetType(x, targetSqlType.getVendorTypeNumber());
        setObject(parameterIndex, x);
    }

    @Override
    public void close() throws SQLException {
        super.close();
        try {
            if (out != null) {
                out.close();
                out = null;
            }
            writer = null;
        } catch (Exception e) {
            LOG.debug("Failed to close writer output stream", e);
        }
    }

    @Override
    public void cancel() throws SQLException {
        try {
            resetWriter();
        } catch (Exception e ) {
            throw new SQLException(e);
        }
    }

    @Override
    public int[] executeBatch() throws SQLException {
        ensureOpen();
        int batchSize = writer.getRowCount();
        long rowsInserted = executeLargeUpdate();
        int[] results = new int[batchSize];
        Arrays.fill(results, batchSize == rowsInserted? 1 : PreparedStatement.SUCCESS_NO_INFO);
        return results;
    }

    @Override
    public long[] executeLargeBatch() throws SQLException {
        ensureOpen();
        int batchSize = writer.getRowCount();
        long rowsInserted = executeLargeUpdate();
        long[] results = new long[batchSize];
        Arrays.fill(results, batchSize == rowsInserted? 1 : PreparedStatement.SUCCESS_NO_INFO);
        return results;
    }
}
