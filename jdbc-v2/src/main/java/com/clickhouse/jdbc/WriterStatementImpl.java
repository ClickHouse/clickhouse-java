package com.clickhouse.jdbc;

import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatWriter;
import com.clickhouse.client.api.data_formats.RowBinaryFormatWriter;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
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
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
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
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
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
     * Column types that take a {@code String} value: text types, and types that hold a {@code String} as it is.
     */
    private static final Set<ClickHouseDataType> STRING_VALUE_TYPES = EnumSet.of(
            ClickHouseDataType.String, ClickHouseDataType.FixedString, ClickHouseDataType.Enum8,
            ClickHouseDataType.Enum16, ClickHouseDataType.JSON, ClickHouseDataType.Dynamic, ClickHouseDataType.Variant);

    private ByteArrayOutputStream out;
    private ClickHouseBinaryFormatWriter writer;
    private final TableSchema tableSchema;
    private final int streamBufferSize;

    // JDBC keeps the parameter values for the next rows, but the writer drops them after each row
    private final Object[] parameterValues;
    private final boolean[] parameterSet;
    private boolean parametersChanged; // a parameter was set after the last row was written

    public WriterStatementImpl(ConnectionImpl connection, String originalSql, TableSchema tableSchema,
                               ParsedPreparedStatement parsedStatement)
            throws SQLException {
        this(connection, originalSql, tableSchema, parsedStatement, DEFAULT_STREAM_BUFFER_SIZE);
    }

    /**
     * @param streamBufferSize maximum size of one read of the stream setters, in bytes for an
     *                         {@code InputStream} and in characters for a {@code Reader}. It is also the first
     *                         size of the value array when the length is unknown or larger.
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
        int parameterCount = Math.max(argCount, this.tableSchema.getColumns().size());
        this.parameterValues = new Object[parameterCount];
        this.parameterSet = new boolean[parameterCount];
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
                ClickHouseFormat.RowBinaryWithDefaults : ClickHouseFormat.RowBinary) {
            // all setters of the writer that take a column index call this method
            @Override
            public void setValue(int colIndex, Object value) {
                super.setValue(colIndex, value);
                parameterValues[colIndex - 1] = value;
                parameterSet[colIndex - 1] = true;
                parametersChanged = true;
            }
        };
    }

    /**
     * Writes one row with the current parameter values to the buffer. The values stay set for the next row.
     */
    private void writeRow() throws SQLException {
        for (int i = 0; i < argCount; i++) {
            if (!parameterSet[i]) {
                throw new SQLException("Parameter at position '" + (i + 1) + "' is not set");
            }
        }
        int bufferedBytes = out.size();
        try {
            for (int i = 0; i < parameterValues.length; i++) {
                if (parameterSet[i]) {
                    writer.setValue(i + 1, parameterValues[i]);
                }
            }
            writer.commitRow();
        } catch (Exception e) {
            // a rejected row can leave its first columns in the buffer
            byte[] buffer = out.toByteArray();
            out.reset();
            out.write(buffer, 0, bufferedBytes);
            handleSocketTimeoutException(e);
            throw new SQLException(e);
        }
        parametersChanged = false;
    }

    /**
     * The writer knows the column types, so it does not cast a {@code String} to another type: a {@code String} is
     * written only to a column of a type in {@link #STRING_VALUE_TYPES}. Values of a matching type are the
     * responsibility of the application.
     */
    private void checkValueType(int parameterIndex, Object value) throws SQLException {
        List<ClickHouseColumn> columns = tableSchema.getColumns();
        if (value instanceof String && parameterIndex >= 1 && parameterIndex <= columns.size()) {
            ClickHouseColumn column = columns.get(parameterIndex - 1);
            // The value type of an AggregateFunction is the type of its argument, but its value is a state.
            if (column.isAggregateFunction() || !STRING_VALUE_TYPES.contains(column.getValueDataType())) {
                throw new SQLException("Cannot convert a String value to " + column.getOriginalTypeName()
                        + " for column '" + column.getColumnName() + "' (parameter " + parameterIndex + ")",
                        ExceptionUtils.SQL_STATE_DATA_EXCEPTION);
            }
        }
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

        // The rows of addBatch() are sent too. The last of them is not written again when no parameter changed.
        if (parametersChanged || writer.getRowCount() == 0) {
            writeRow();
        }
        return sendRows();
    }

    /**
     * Sends all rows of the buffer in one insert.
     */
    private long sendRows() throws SQLException {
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
        checkValueType(parameterIndex, x);
        writer.setString(parameterIndex, x);
    }

    @Override
    public void setBytes(int parameterIndex, byte[] x) throws SQLException {
        ensureOpen();
        // the writer keeps the value until the row is committed, so a later change of the caller's array must not
        // change it
        writer.setValue(parameterIndex, x == null ? null : x.clone());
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
        writer.setValue(parameterIndex, textValue(parameterIndex, readStream(parameterIndex, x, null)));
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, textValue(parameterIndex, readStream(parameterIndex, x, length)));
    }

    @Override
    public void setUnicodeStream(int parameterIndex, InputStream x, int length) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, textValue(parameterIndex, readStream(parameterIndex, x, (long) length)));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, int length) throws SQLException {
        setBinaryStream(parameterIndex, x, (long) length);
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, readStream(parameterIndex, x, null));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, readStream(parameterIndex, x, length));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x, int length) throws SQLException {
        setCharacterStream(parameterIndex, x, (long) length);
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, textValue(parameterIndex, readStream(parameterIndex, x, length)));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, textValue(parameterIndex, readStream(parameterIndex, x, null)));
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
     * @return {@code true} for a {@code String} or {@code FixedString} column (also inside
     *         {@code SimpleAggregateFunction}), for which the writer sends the bytes of a value as they are
     */
    private boolean isStringColumn(int parameterIndex) {
        ClickHouseColumn column = tableSchema.getColumnByIndex(parameterIndex);
        if (column.getDataType() == ClickHouseDataType.SimpleAggregateFunction) {
            column = column.getNestedColumns().get(0);
        }
        switch (column.getDataType()) {
            case String:
            case FixedString:
                return true;
            default:
                return false;
        }
    }

    /**
     * Returns the value of a character stream parameter for the writer: the UTF-8 bytes for a {@code String} or
     * {@code FixedString} column, and a {@code String} for a column that the writer converts from text.
     */
    private Object textValue(int parameterIndex, char[] chars) {
        if (chars == null || !isStringColumn(parameterIndex)) {
            return chars == null ? null : new String(chars);
        }
        ByteBuffer utf8 = StandardCharsets.UTF_8.encode(CharBuffer.wrap(chars));
        byte[] bytes = new byte[utf8.remaining()];
        utf8.get(bytes);
        return bytes;
    }

    /**
     * Returns the value of an ASCII or Unicode stream parameter (UTF-8 text) for the writer: the bytes for a
     * {@code String} or {@code FixedString} column, and a {@code String} for a column that the writer converts from
     * text.
     */
    private Object textValue(int parameterIndex, byte[] utf8) {
        return utf8 == null || isStringColumn(parameterIndex) ? utf8 : new String(utf8, StandardCharsets.UTF_8);
    }

    @Override
    int getStreamBufferSize() {
        return streamBufferSize;
    }

    @Override
    public void clearParameters() throws SQLException {
        ensureOpen();
        writer.clearRow();
        Arrays.fill(parameterValues, null);
        Arrays.fill(parameterSet, false);
        parametersChanged = false;
    }

    @Override
    public boolean execute() throws SQLException {
        executeLargeUpdate();
        return false; // no result set
    }

    @Override
    public void addBatch() throws SQLException {
        ensureOpen();
        writeRow();
    }

    @Override
    public void setClob(int parameterIndex, Clob x) throws SQLException {
        ensureOpen();
        if (x == null) {
            writer.setValue(parameterIndex, null);
        } else {
            setClob(parameterIndex, x.getCharacterStream());
        }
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
        if (x == null) {
            writer.setValue(parameterIndex, null);
        } else {
            setBlob(parameterIndex, x.getBinaryStream(), x.length());
        }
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
        if (x == null) {
            writer.setValue(parameterIndex, null);
        } else {
            setNClob(parameterIndex, x.getCharacterStream(), x.length());
        }
    }

    @Override
    public void setNClob(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        setNClob(parameterIndex, x, -1);
    }

    @Override
    public void setSQLXML(int parameterIndex, SQLXML x) throws SQLException {
        ensureOpen();
        if (x == null) {
            writer.setValue(parameterIndex, null);
        } else {
            writer.setReader(parameterIndex, x.getCharacterStream(), -1);
        }
    }

    @Override
    public void setArray(int parameterIndex, Array x) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, x == null ? null : x.getArray());
    }

    @Override
    public void setDate(int parameterIndex, Date x, Calendar cal) throws SQLException {
        ensureOpen();
        writer.setValue(parameterIndex, DataTypeUtils.toLocalDate(x, cal.getTimeZone()));
    }

    @Override
    public void setTime(int parameterIndex, Time x, Calendar cal) throws SQLException {
        ensureOpen();
        LocalTime value = DataTypeUtils.toLocalTime(x, cal.getTimeZone());
        ClickHouseColumn column = timeColumn(parameterIndex);
        writer.setValue(parameterIndex, column == null ? value : timeTicks(column, value));
    }

    private boolean hasColumn(int parameterIndex) {
        return parameterIndex >= 1 && parameterIndex <= tableSchema.getColumns().size();
    }

    /**
     * @return the column of the parameter (inside {@code SimpleAggregateFunction}) when its type is {@code Time} or
     *         {@code Time64}, or {@code null}
     */
    private ClickHouseColumn timeColumn(int parameterIndex) {
        if (!hasColumn(parameterIndex)) {
            return null;
        }
        ClickHouseColumn column = tableSchema.getColumns().get(parameterIndex - 1);
        while (column.getDataType() == ClickHouseDataType.SimpleAggregateFunction) {
            column = column.getNestedColumns().get(0);
        }
        switch (column.getDataType()) {
            case Time:
            case Time64:
                return column;
            default:
                return null;
        }
    }

    /**
     * Returns a time of day as the value that the writer stores for a {@code Time} or {@code Time64} column: the
     * number of seconds, or the number of ticks of the column scale. The digits below the scale are dropped, as the
     * server does in a cast.
     */
    private static Object timeTicks(ClickHouseColumn column, LocalTime value) {
        if (column.getDataType() == ClickHouseDataType.Time) {
            return value.toSecondOfDay();
        }
        long ticks = value.toNanoOfDay();
        for (int scale = column.getScale(); scale < 9; scale++) {
            ticks /= 10;
        }
        return ticks;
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
        checkValueType(parameterIndex, value);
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
        // a String column stores the text of a java.sql.Array, as before
        if (x instanceof Array && !(hasColumn(parameterIndex) && isStringColumn(parameterIndex))) {
            setArray(parameterIndex, (Array) x);
            return;
        }
        if (x instanceof Time || x instanceof LocalTime) {
            ClickHouseColumn column = timeColumn(parameterIndex);
            if (column != null) {
                // the same conversion as the SQL path
                LocalTime value = x instanceof Time ? ((Time) x).toLocalTime() : (LocalTime) x;
                writer.setValue(parameterIndex, timeTicks(column, value));
                return;
            }
        }
        checkValueType(parameterIndex, x);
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
        if (batchSize == 0) {
            return new int[0];
        }
        long rowsInserted = sendRows();
        int[] results = new int[batchSize];
        Arrays.fill(results, batchSize == rowsInserted? 1 : PreparedStatement.SUCCESS_NO_INFO);
        return results;
    }

    @Override
    public long[] executeLargeBatch() throws SQLException {
        ensureOpen();
        int batchSize = writer.getRowCount();
        if (batchSize == 0) {
            return new long[0];
        }
        long rowsInserted = sendRows();
        long[] results = new long[batchSize];
        Arrays.fill(results, batchSize == rowsInserted? 1 : PreparedStatement.SUCCESS_NO_INFO);
        return results;
    }
}
