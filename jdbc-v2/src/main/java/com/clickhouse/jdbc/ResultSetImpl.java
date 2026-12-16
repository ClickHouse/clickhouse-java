package com.clickhouse.jdbc;

import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.data_formats.ClickHouseFormatReader;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.clickhouse.jdbc.internal.FeatureManager;
import com.clickhouse.jdbc.internal.JdbcUtils;
import com.clickhouse.jdbc.metadata.ResultSetMetaDataImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.math.BigDecimal;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLType;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public class ResultSetImpl implements ResultSet, JdbcV2Wrapper {
    private static final Logger log = LoggerFactory.getLogger(ResultSetImpl.class);
    private ResultSetMetaDataImpl metaData;
    protected ClickHouseFormatReader reader;
    private QueryResponse response;
    private boolean closed;
    private final StatementImpl parentStatement;
    private boolean wasNull;
    private final Calendar defaultCalendar;

    private final FeatureManager  featureManager;

    public static final int AFTER_LAST = -1;
    public static final int BEFORE_FIRST = 0;
    public static final int FIRST_ROW = 1;
    private int rowPos;

    private int fetchSize;
    private int fetchDirection;
    @SuppressWarnings("unused")
    private final int maxFieldSize;
    private final int maxRows;

    private Consumer<Exception> onDataTransferException;

    private final Map<String, Class<?>> connTypeMap;

    private final boolean multiDimensionalArrayElementType;

    public ResultSetImpl(StatementImpl parentStatement, QueryResponse response, ClickHouseFormatReader reader,
                         Consumer<Exception> onDataTransferException) throws SQLException {
        this(parentStatement, response, reader, onDataTransferException, JdbcUtils.DATA_TYPE_CLASS_MAP);
    }

    public ResultSetImpl(StatementImpl parentStatement, QueryResponse response, ClickHouseFormatReader reader,
                         Consumer<Exception> onDataTransferException,
                         Map<ClickHouseDataType, Class<?>> defaultTypeMap) throws SQLException {
        this.parentStatement = parentStatement;
        this.response = response;
        this.reader = reader;
        this.featureManager = new FeatureManager(parentStatement.getConnection().getJdbcConfig());
        TableSchema tableMetadata = reader.getSchema();
        this.connTypeMap = parentStatement.getConnection().getTypeMap();
        this.multiDimensionalArrayElementType = parentStatement.getConnection().getJdbcConfig()
                .isFlagSet(DriverProperties.MULTI_DIMENSIONAL_ARRAY_ELEMENT_TYPE);

        final Map<ClickHouseDataType, Class<?>> resolvedDefaultTypeMap =
                defaultTypeMap != null ? defaultTypeMap : JdbcUtils.DATA_TYPE_CLASS_MAP;

        // Result set contains columns from one database (there is a special table engine 'Merge' to do cross DB queries)
        // The metadata owns all column type bindings; this result set reuses them via resolveColumnClass(...).
        // Use the single connection type map snapshot taken above so metadata binding and getObject(...) stay
        // consistent even if the connection type map is replaced concurrently during iteration.
        this.metaData = new ResultSetMetaDataImpl(tableMetadata
                .getColumns(), response.getSettings().getDatabase(), "", tableMetadata.getTableName(),
                resolvedDefaultTypeMap, this.connTypeMap);
        this.closed = false;
        this.wasNull = false;
        this.defaultCalendar = parentStatement.getConnection().defaultCalendar;
        this.rowPos = BEFORE_FIRST;
        this.fetchSize = parentStatement.getFetchSize();
        this.fetchDirection = parentStatement.getFetchDirection();
        this.maxFieldSize = parentStatement.getMaxFieldSize();
        this.maxRows = parentStatement.getMaxRows();
        this.onDataTransferException = onDataTransferException;
    }

    private void checkClosed() throws SQLException {
        if (closed) {
            throw new SQLException("ResultSet is closed.", ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        }
    }

    public TableSchema getSchema() {
        return reader.getSchema();
    }

    private String columnIndexToName(int index) throws SQLException {
        checkColumnIndex(index);
        return getSchema().columnIndexToName(index);
    }

    /**
     * Checks that the result set has a column with the given 1-based index.
     * It does not check that the result set is open: call {@link #checkClosed()} first.
     *
     * @throws SQLException if the index is out of range
     */
    private void checkColumnIndex(int columnIndex) throws SQLException {
        if (columnIndex < 1 || columnIndex > metaData.getColumnCount()) {
            throw new SQLException("Column index out of range: " + columnIndex, ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
    }

    /**
     * Returns the 1-based index of the column with the given label.
     * It does not check that the result set is open: call {@link #checkClosed()} first.
     *
     * @throws SQLException if the result set has no column with this label
     */
    private int columnLabelToIndex(String columnLabel) throws SQLException {
        int columnIndex = getSchema().findColumnIndex(columnLabel);
        if (columnIndex < 1) {
            throw new SQLException("Column \"" + columnLabel + "\" does not exist.", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        return columnIndex;
    }


    @Override
    public boolean next() throws SQLException {
        checkClosed();

        if (rowPos == AFTER_LAST) {
            return false;
        }

        if (maxRows > 0 && rowPos == maxRows) {
            // rowPos is at current position. if we reached here it means we stepped over maxRows
            rowPos = AFTER_LAST;
            return false;
        }

        try {
            Object readerRow = reader.next();
            if (readerRow != null) {
                rowPos++;
            } else {
                rowPos = AFTER_LAST;
            }
            return readerRow != null;
        } catch (Exception e) {
            if (onDataTransferException != null) {
                onDataTransferException.accept(e);
            }
            throw ExceptionUtils.toSqlState(e);
        }
    }

    @Override
    public void close() throws SQLException {
        closed = true;

        Exception e = null;
        try {
            if (reader != null) {
                try {
                    reader.close();
                } catch (Exception re) {
                    log.debug("Error closing reader", re);
                    e = re;
                } finally {
                    reader = null;
                }
            }
        } finally {
            if (response != null) {
                try {
                    response.close();
                } catch (Exception re) {
                    log.debug("Error closing response", re);
                    e = re;
                } finally {
                    response = null;
                }
            }
            parentStatement.onResultSetClosed(this);
        }

        if (e != null) {
            throw ExceptionUtils.toSqlState(e);
        }
    }

    @Override
    public boolean wasNull() throws SQLException {
        checkClosed();
        return wasNull;
    }

    @Override
    public String getString(int columnIndex) throws SQLException {
        checkClosed();
        return getString(columnIndexToName(columnIndex));
    }

    @Override
    public boolean getBoolean(int columnIndex) throws SQLException {
        checkClosed();
        return getBoolean(columnIndexToName(columnIndex));
    }

    @Override
    public byte getByte(int columnIndex) throws SQLException {
        checkClosed();
        return getByte(columnIndexToName(columnIndex));
    }

    @Override
    public short getShort(int columnIndex) throws SQLException {
        checkClosed();
        return getShort(columnIndexToName(columnIndex));
    }

    @Override
    public int getInt(int columnIndex) throws SQLException {
        checkClosed();
        return getInt(columnIndexToName(columnIndex));
    }

    @Override
    public long getLong(int columnIndex) throws SQLException {
        checkClosed();
        return getLong(columnIndexToName(columnIndex));
    }

    @Override
    public float getFloat(int columnIndex) throws SQLException {
        checkClosed();
        return getFloat(columnIndexToName(columnIndex));
    }

    @Override
    public double getDouble(int columnIndex) throws SQLException {
        checkClosed();
        return getDouble(columnIndexToName(columnIndex));
    }

    @Override
    public BigDecimal getBigDecimal(int columnIndex, int scale) throws SQLException {
        checkClosed();
        return getBigDecimal(columnIndexToName(columnIndex), scale);
    }

    @Override
    public byte[] getBytes(int columnIndex) throws SQLException {
        checkClosed();
        checkColumnIndex(columnIndex);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getByteArray(columnIndex);
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getBytes(\"%d\") encountered an exception.", columnIndex),
                    String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public Date getDate(int columnIndex) throws SQLException {
        return getDate(columnIndex, defaultCalendar);
    }

    @Override
    public Time getTime(int columnIndex) throws SQLException {
        return getTime(columnIndex, defaultCalendar);
    }

    @Override
    public Timestamp getTimestamp(int columnIndex) throws SQLException {
        return getTimestamp(columnIndex, defaultCalendar);
    }

    @Override
    public InputStream getAsciiStream(int columnIndex) throws SQLException {
        checkClosed();
        return getAsciiStream(columnIndexToName(columnIndex));
    }

    @Override
    public InputStream getUnicodeStream(int columnIndex) throws SQLException {
        checkClosed();
        return getUnicodeStream(columnIndexToName(columnIndex));
    }

    @Override
    public InputStream getBinaryStream(int columnIndex) throws SQLException {
        checkClosed();
        checkColumnIndex(columnIndex);
        try {
            if (reader.hasValue(columnIndex)) {
                byte[] bytes = reader.getByteArray(columnIndex);
                if (bytes == null) {
                    wasNull = true;
                    return null;
                }
                wasNull = false;
                return new ByteArrayInputStream(bytes);
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getBinaryStream(\"%d\") encountered an exception.", columnIndex),
                    String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public String getString(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                String value = reader.getString(columnLabel);
                return value == null ? null : trimFixedString(columnLabel, value);
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getString(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

     /**
     * Cuts the text of a {@code FixedString} column after its last valid UTF-8 character. The server pads a
     * {@code FixedString(N)} value that is shorter than {@code N} bytes with zero bytes, and a value that is cut to
     * {@code N} bytes can end in an incomplete multi-byte character. The UTF-8 decoding gives {@code '\0'} for a zero
     * byte and the replacement character U+FFFD for bytes that are not valid UTF-8: the first 1, 2 or 3 bytes of a
     * 2-, 3- or 4-byte character decode to one U+FFFD. These characters are removed from the end, so the text ends
     * with the last complete character. The same characters inside the value are kept. The text of other column
     * types is returned unchanged.
     */
     private String trimFixedString(String columnLabel, String value) {
        if (getSchema().getColumnByName(columnLabel).getValueDataType() != ClickHouseDataType.FixedString) {
            return value;
        }
        final int originalLength = value.length();
        int lastCharPos = originalLength - 1;
        while (lastCharPos >= 0 && (value.charAt(lastCharPos) == '\0' || value.charAt(lastCharPos) == '\uFFFD')) {
            lastCharPos--;
        }
        final int trimmedLength = lastCharPos + 1;
        if (trimmedLength == originalLength) {
            return value;
        }
        return value.substring(0, trimmedLength);
    }

    @Override
    public boolean getBoolean(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getBoolean(columnLabel);
            } else {
                wasNull = true;
                return false;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getBoolean(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public byte getByte(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getByte(columnLabel);
            } else {
                wasNull = true;
                return 0;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getByte(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public short getShort(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getShort(columnLabel);
            } else {
                wasNull = true;
                return 0;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getShort(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public int getInt(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getInteger(columnLabel);
            } else {
                wasNull = true;
                return 0;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getInt(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public long getLong(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getLong(columnLabel);
            } else {
                wasNull = true;
                return 0;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getLong(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public float getFloat(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getFloat(columnLabel);
            } else {
                wasNull = true;
                return 0;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getFloat(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public double getDouble(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getDouble(columnLabel);
            } else {
                wasNull = true;
                return 0;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getDouble(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public BigDecimal getBigDecimal(String columnLabel, int scale) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getBigDecimal(columnLabel);
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getBigDecimal(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public byte[] getBytes(String columnLabel) throws SQLException {
        checkClosed();
        return getBytes(columnLabelToIndex(columnLabel));
    }

    @Override
    public Date getDate(String columnLabel) throws SQLException {
        return getDate(columnLabel, defaultCalendar);
    }

    @Override
    public Time getTime(String columnLabel) throws SQLException {
        return getTime(columnLabel, defaultCalendar);
    }

    @Override
    public Timestamp getTimestamp(String columnLabel) throws SQLException {
        return getTimestamp(columnLabel, defaultCalendar);
    }

    @Override
    public InputStream getAsciiStream(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getAsciiStream");

        return null;
    }

    @Override
    public InputStream getUnicodeStream(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return new ByteArrayInputStream(reader.getString(columnLabel).getBytes(StandardCharsets.UTF_8));
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getUnicodeStream(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public InputStream getBinaryStream(String columnLabel) throws SQLException {
        checkClosed();
        return getBinaryStream(columnLabelToIndex(columnLabel));
    }

    @Override
    public SQLWarning getWarnings() throws SQLException {
        checkClosed();
        return null;
    }

    @Override
    public void clearWarnings() throws SQLException {
        checkClosed();
    }

    @Override
    public String getCursorName() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getCursorName");
        return "";
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        checkClosed();
        return metaData;
    }

    protected void setMetaData(ResultSetMetaDataImpl metaData) {
        this.metaData = metaData;
    }

    @Override
    public int findColumn(String columnLabel) throws SQLException {
        checkClosed();
        try {
            return reader.getSchema().nameToColumnIndex(columnLabel);
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: findColumn(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public Reader getCharacterStream(int columnIndex) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getCharacterStream");

        return null;
    }

    @Override
    public Reader getCharacterStream(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getCharacterStream");

        return null;
    }

    @Override
    public BigDecimal getBigDecimal(int columnIndex) throws SQLException {
        checkClosed();
        return getBigDecimal(columnIndexToName(columnIndex));
    }

    @Override
    public BigDecimal getBigDecimal(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getBigDecimal(columnLabel);
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getBigDecimal(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public boolean isBeforeFirst() throws SQLException {
        checkClosed();
        return rowPos == BEFORE_FIRST;
    }

    @Override
    public boolean isAfterLast() throws SQLException {
        checkClosed();
        return rowPos == AFTER_LAST;
    }

    @Override
    public boolean isFirst() throws SQLException {
        checkClosed();
        return rowPos == FIRST_ROW;
    }

    @Override
    public boolean isLast() throws SQLException {
        checkClosed();
        return (!reader.hasNext() || rowPos == maxRows) && rowPos != AFTER_LAST && rowPos != BEFORE_FIRST;
    }

    @Override
    public void beforeFirst() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("beforeFirst");
    }

    @Override
    public void afterLast() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("afterLast");
    }

    @Override
    public boolean first() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("first");

        return false;
    }

    @Override
    public boolean last() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("last");

        return false;
    }

    @Override
    public int getRow() throws SQLException {
        checkClosed();
        return rowPos == AFTER_LAST ? 0 : rowPos;
    }

    @Override
    public boolean absolute(int row) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("absolute");

        return false;
    }

    @Override
    public boolean relative(int rows) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("relative");

        return false;
    }

    @Override
    public boolean previous() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("previous");

        return false;
    }

    @Override
    public int getFetchDirection() throws SQLException {
        checkClosed();
        return fetchDirection;
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        checkClosed();
        if (getType() == TYPE_FORWARD_ONLY && direction != ResultSet.FETCH_FORWARD) {
            throw new SQLException("This result set object is of FORWARD ONLY type. Only ResultSet.FETCH_FORWARD is allowed as fetchDirection.");
        }
        fetchDirection = direction;
    }

    @Override
    public int getFetchSize() throws SQLException {
        checkClosed();
        return fetchSize;
    }

    @Override
    public void setFetchSize(int rows) throws SQLException {
        checkClosed();
        if (rows < 0) {
            throw new SQLException("Number of rows should be a positive integer");
        }
        fetchSize = rows;
    }

    @Override
    public int getType() throws SQLException {
        checkClosed();
        return TYPE_FORWARD_ONLY;
    }

    @Override
    public int getConcurrency() throws SQLException {
        checkClosed();
        return CONCUR_READ_ONLY;
    }

    @Override
    public boolean rowUpdated() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("rowUpdated");

        return false;
    }

    @Override
    public boolean rowInserted() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("rowInserted");

        return false;
    }

    @Override
    public boolean rowDeleted() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("rowDeleted");

        return false;
    }

    @Override
    public void updateNull(int columnIndex) throws SQLException {
        checkClosed();
        updateNull(columnIndexToName(columnIndex));
    }

    @Override
    public void updateBoolean(int columnIndex, boolean x) throws SQLException {
        checkClosed();
        updateBoolean(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateByte(int columnIndex, byte x) throws SQLException {
        checkClosed();
        updateByte(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateShort(int columnIndex, short x) throws SQLException {
        checkClosed();
        updateShort(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateInt(int columnIndex, int x) throws SQLException {
        checkClosed();
        updateInt(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateLong(int columnIndex, long x) throws SQLException {
        checkClosed();
        updateLong(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateFloat(int columnIndex, float x) throws SQLException {
        checkClosed();
        updateFloat(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateDouble(int columnIndex, double x) throws SQLException {
        checkClosed();
        updateDouble(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateBigDecimal(int columnIndex, BigDecimal x) throws SQLException {
        checkClosed();
        updateBigDecimal(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateString(int columnIndex, String x) throws SQLException {
        checkClosed();
        updateString(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateBytes(int columnIndex, byte[] x) throws SQLException {
        checkClosed();
        updateBytes(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateDate(int columnIndex, Date x) throws SQLException {
        checkClosed();
        updateDate(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateTime(int columnIndex, Time x) throws SQLException {
        checkClosed();
        updateTime(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateTimestamp(int columnIndex, Timestamp x) throws SQLException {
        checkClosed();
        updateTimestamp(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x, int length) throws SQLException {
        checkClosed();
        updateAsciiStream(columnIndexToName(columnIndex), x, length);
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x, int length) throws SQLException {
        checkClosed();
        updateBinaryStream(columnIndexToName(columnIndex), x, length);
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x, int length) throws SQLException {
        checkClosed();
        updateCharacterStream(columnIndexToName(columnIndex), x, length);
    }

    @Override
    public void updateObject(int columnIndex, Object x, int scaleOrLength) throws SQLException {
        checkClosed();
        updateObject(columnIndexToName(columnIndex), x, scaleOrLength);
    }

    @Override
    public void updateObject(int columnIndex, Object x) throws SQLException {
        checkClosed();
        updateObject(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateNull(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateNull");

    }

    @Override
    public void updateBoolean(String columnLabel, boolean x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBoolean");

    }

    @Override
    public void updateByte(String columnLabel, byte x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateByte");

    }

    @Override
    public void updateShort(String columnLabel, short x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateShort");

    }

    @Override
    public void updateInt(String columnLabel, int x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateInt");

    }

    @Override
    public void updateLong(String columnLabel, long x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateLong");

    }

    @Override
    public void updateFloat(String columnLabel, float x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateFloat");

    }

    @Override
    public void updateDouble(String columnLabel, double x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateDouble");

    }

    @Override
    public void updateBigDecimal(String columnLabel, BigDecimal x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBigDecimal");

    }

    @Override
    public void updateString(String columnLabel, String x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateString");

    }

    @Override
    public void updateBytes(String columnLabel, byte[] x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBytes");

    }

    @Override
    public void updateDate(String columnLabel, Date x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateDate");

    }

    @Override
    public void updateTime(String columnLabel, Time x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateTime");

    }

    @Override
    public void updateTimestamp(String columnLabel, Timestamp x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateTimestamp");

    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x, int length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateAsciiStream");

    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x, int length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBinaryStream");

    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader, int length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateCharacterStream");

    }

    @Override
    public void updateObject(String columnLabel, Object x, int scaleOrLength) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateObject");

    }

    @Override
    public void updateObject(String columnLabel, Object x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateObject");

    }

    @Override
    public void insertRow() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("insertRow");
    }

    @Override
    public void updateRow() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateRow");
    }

    @Override
    public void deleteRow() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("deleteRow");
    }

    @Override
    public void refreshRow() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("refreshRow");
    }

    @Override
    public void cancelRowUpdates() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("cancelRowUpdates");
    }

    @Override
    public void moveToInsertRow() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("moveToInsertRow");
    }

    @Override
    public void moveToCurrentRow() throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("moveToCurrentRow");
    }

    @Override
    public Statement getStatement() throws SQLException {
        checkClosed();
        return this.parentStatement;
    }

    @Override
    public Ref getRef(int columnIndex) throws SQLException {
        checkClosed();
        return getRef(columnIndexToName(columnIndex));
    }

    @Override
    public Blob getBlob(int columnIndex) throws SQLException {
        checkClosed();
        return getBlob(columnIndexToName(columnIndex));
    }

    @Override
    public java.sql.Clob getClob(int columnIndex) throws SQLException {
        checkClosed();
        return getClob(columnIndexToName(columnIndex));
    }

    @Override
    public java.sql.Array getArray(int columnIndex) throws SQLException {
        return getObject(columnIndex, java.sql.Array.class);
    }

    @Override
    public Ref getRef(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getRef");

        return null;
    }

    @Override
    public Blob getBlob(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getBlob");

        return null;
    }

    @Override
    public Clob getClob(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getClob");

        return null;
    }

    @Override
    public java.sql.Array getArray(String columnLabel) throws SQLException {
        return getObject(columnLabel, java.sql.Array.class);
    }

    @Override
    public Date getDate(int columnIndex, Calendar cal) throws SQLException {
        checkClosed();
        return getDate(columnIndexToName(columnIndex), cal);
    }

    @Override
    public Date getDate(String columnLabel, Calendar cal) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (!reader.hasValue(columnIndex)) {
                wasNull = true;
                return null;
            }
            LocalDate ld = reader.getLocalDate(columnLabel);
            if (ld == null) {
                wasNull = true;
                return null;
            }
            wasNull = false;

            return DataTypeUtils.toSqlDate(ld, (cal != null ? cal : defaultCalendar).getTimeZone());
        } catch (Exception e) {
            ClickHouseColumn column = getSchema().getColumnByName(columnLabel);
            switch (column.getValueDataType()) {
                case Date:
                case Date32:
                case DateTime64:
                case DateTime:
                case DateTime32:
                    break;
                default:
                    throw new SQLException("Value of " + column.getValueDataType() + " type cannot be converted to Date value");
            }
            throw ExceptionUtils.toSqlState(String.format("Method: getDate(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public Time getTime(int columnIndex, Calendar cal) throws SQLException {
        checkClosed();
        return getTime(columnIndexToName(columnIndex), cal);
    }

    @Override
    public Time getTime(String columnLabel, Calendar cal) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);

        try {
            if (!reader.hasValue(columnIndex)) {
                wasNull = true;
                return null;
            }
            LocalDateTime ld = reader.getLocalDateTime(columnLabel);
            if (ld == null) {
                wasNull = true;
                return null;
            }
            wasNull = false;
            Calendar c = cal != null ? cal : defaultCalendar;
            long time = ld.atZone(c.getTimeZone().toZoneId()).toEpochSecond() * 1000 + TimeUnit.NANOSECONDS.toMillis(ld.getNano());
            return new Time(time);
        } catch (Exception e) {
            ClickHouseColumn column = getSchema().getColumnByName(columnLabel);
            switch (column.getValueDataType()) {
                case Time:
                case Time64:
                case DateTime64:
                case DateTime:
                case DateTime32:
                    break;
                default:
                    throw new SQLException("Value of " + column.getValueDataType() + " type cannot be converted to Time value");
            }

            throw ExceptionUtils.toSqlState(String.format("Method: getTime(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public Timestamp getTimestamp(int columnIndex, Calendar cal) throws SQLException {
        checkClosed();
        checkColumnIndex(columnIndex);
        try {
            if (!reader.hasValue(columnIndex)) {
                wasNull = true;
                return null;
            }
            ZonedDateTime zdt = reader.getZonedDateTime(columnIndex);
            if (zdt == null) {
                wasNull = true;
                return null;
            }
            wasNull = false;

            return DataTypeUtils.toSqlTimestamp(zdt.toLocalDateTime(), (cal != null ? cal : defaultCalendar).getTimeZone());
        } catch (Exception e) {
            ClickHouseColumn column = getSchema().getColumnByIndex(columnIndex);
            switch (column.getValueDataType()) {
                case DateTime64:
                case DateTime:
                case DateTime32:
                    break;
                default:
                    throw new SQLException("Value of " + column.getValueDataType() + " type cannot be converted to Timestamp value");
            }

            throw ExceptionUtils.toSqlState(String.format("Method: getTimestamp(\"%s\") encountered an exception.", columnIndex),
                    String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }

    }

    @Override
    public Timestamp getTimestamp(String columnLabel, Calendar cal) throws SQLException {
        checkClosed();
        return getTimestamp(columnLabelToIndex(columnLabel), cal);
    }

    @Override
    public URL getURL(int columnIndex) throws SQLException {
        checkClosed();
        return getURL(columnIndexToName(columnIndex));
    }

    @Override
    public URL getURL(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return new URL(reader.getString(columnLabel));
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getURL(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public void updateRef(int columnIndex, Ref x) throws SQLException {
        checkClosed();
        updateRef(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateRef(String columnLabel, Ref x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateRef");
    }

    @Override
    public void updateBlob(int columnIndex, Blob x) throws SQLException {
        checkClosed();
        updateBlob(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateBlob(String columnLabel, Blob x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateClob(int columnIndex, Clob x) throws SQLException {
        checkClosed();
        updateClob(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateClob(String columnLabel, Clob x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateArray(int columnIndex, java.sql.Array x) throws SQLException {
        checkClosed();
        updateArray(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateArray(String columnLabel, java.sql.Array x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateArray");
    }

    @Override
    public RowId getRowId(int columnIndex) throws SQLException {
        checkClosed();
        return getRowId(columnIndexToName(columnIndex));
    }

    @Override
    public RowId getRowId(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getRowId");
        return null;
    }

    @Override
    public void updateRowId(int columnIndex, RowId x) throws SQLException {
        checkClosed();
        updateRowId(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateRowId(String columnLabel, RowId x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateRowId");
    }

    @Override
    public int getHoldability() throws SQLException {
        checkClosed();
        return HOLD_CURSORS_OVER_COMMIT;
    }

    @Override
    public boolean isClosed() throws SQLException {
        return closed;
    }

    @Override
    public void updateNString(int columnIndex, String nString) throws SQLException {
        checkClosed();
        updateNString(columnIndexToName(columnIndex), nString);
    }

    @Override
    public void updateNString(String columnLabel, String nString) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateNString");
    }

    @Override
    public void updateNClob(int columnIndex, NClob nClob) throws SQLException {
        checkClosed();
        updateNClob(columnIndexToName(columnIndex), nClob);
    }

    @Override
    public void updateNClob(String columnLabel, NClob nClob) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public NClob getNClob(int columnIndex) throws SQLException {
        checkClosed();
        return getNClob(columnIndexToName(columnIndex));
    }

    @Override
    public NClob getNClob(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getNClob");

        return null;
    }

    @Override
    public SQLXML getSQLXML(int columnIndex) throws SQLException {
        checkClosed();
        return getSQLXML(columnIndexToName(columnIndex));
    }

    @Override
    public SQLXML getSQLXML(String columnLabel) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("getSQLXML");

        return null;
    }

    @Override
    public void updateSQLXML(int columnIndex, SQLXML xmlObject) throws SQLException {
        checkClosed();
        updateSQLXML(columnIndexToName(columnIndex), xmlObject);
    }

    @Override
    public void updateSQLXML(String columnLabel, SQLXML xmlObject) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateSQLXML");
    }

    @Override
    public String getNString(int columnIndex) throws SQLException {
        checkClosed();
        return getNString(columnIndexToName(columnIndex));
    }

    @Override
    public String getNString(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return reader.getString(columnLabel);
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getNString(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public Reader getNCharacterStream(int columnIndex) throws SQLException {
        checkClosed();
        return getNCharacterStream(columnIndexToName(columnIndex));
    }

    @Override
    public Reader getNCharacterStream(String columnLabel) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                return new StringReader(reader.getString(columnLabel));
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getNCharacterStream(\"%s\") encountered an exception.", columnLabel), String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public void updateNCharacterStream(int columnIndex, Reader x, long length) throws SQLException {
        checkClosed();
        updateNCharacterStream(columnIndexToName(columnIndex), x, length);
    }

    @Override
    public void updateNCharacterStream(String columnLabel, Reader reader, long length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateNCharacterStream");
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x, long length) throws SQLException {
        checkClosed();
        updateAsciiStream(columnIndexToName(columnIndex), x, length);
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x, long length) throws SQLException {
        checkClosed();
        updateBinaryStream(columnIndexToName(columnIndex), x, length);
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x, long length) throws SQLException {
        checkClosed();
        updateCharacterStream(columnIndexToName(columnIndex), x, length);
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x, long length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateAsciiStream");
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x, long length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBinaryStream");
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader, long length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateCharacterStream");
    }

    @Override
    public void updateBlob(int columnIndex, InputStream inputStream, long length) throws SQLException {
        checkClosed();
        updateBlob(columnIndexToName(columnIndex), inputStream, length);
    }

    @Override
    public void updateBlob(String columnLabel, InputStream inputStream, long length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateClob(int columnIndex, Reader reader, long length) throws SQLException {
        checkClosed();
        updateClob(columnIndexToName(columnIndex), reader, length);
    }

    @Override
    public void updateClob(String columnLabel, Reader reader, long length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateNClob(int columnIndex, Reader reader, long length) throws SQLException {
        checkClosed();
        updateNClob(columnIndexToName(columnIndex), reader, length);
    }

    @Override
    public void updateNClob(String columnLabel, Reader reader, long length) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public void updateNCharacterStream(int columnIndex, Reader x) throws SQLException {
        checkClosed();
        updateNCharacterStream(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateNCharacterStream(String columnLabel, Reader reader) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateNCharacterStream");
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x) throws SQLException {
        checkClosed();
        updateAsciiStream(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x) throws SQLException {
        checkClosed();
        updateBinaryStream(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x) throws SQLException {
        checkClosed();
        updateCharacterStream(columnIndexToName(columnIndex), x);
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateAsciiStream");
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBinaryStream");
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateCharacterStream");
    }

    @Override
    public void updateBlob(int columnIndex, InputStream inputStream) throws SQLException {
        checkClosed();
        updateBlob(columnIndexToName(columnIndex), inputStream);
    }

    @Override
    public void updateBlob(String columnLabel, InputStream inputStream) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateClob(int columnIndex, Reader reader) throws SQLException {
        checkClosed();
        updateClob(columnIndexToName(columnIndex), reader);
    }

    @Override
    public void updateClob(String columnLabel, Reader reader) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateNClob(int columnIndex, Reader reader) throws SQLException {
        checkClosed();
        updateNClob(columnIndexToName(columnIndex), reader);
    }

    @Override
    public void updateNClob(String columnLabel, Reader reader) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public Object getObject(int columnIndex) throws SQLException {
        checkClosed();
        return getObject(columnIndexToName(columnIndex));
    }

    @Override
    public Object getObject(String columnLabel) throws SQLException {
        return getObjectImpl(columnLabel, null, connTypeMap);
    }

    @Override
    public Object getObject(int columnIndex, Map<String, Class<?>> map) throws SQLException {
        checkClosed();
        return getObject(columnIndexToName(columnIndex), map);
    }

    @Override
    public Object getObject(String columnLabel, Map<String, Class<?>> map) throws SQLException {
        checkClosed();
        return getObjectImpl(columnLabel, null, map);
    }

    @Override
    public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
        checkClosed();
        return getObject(columnIndexToName(columnIndex), type);
    }

    @Override
    public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
        checkClosed();
        if (type == null) {
            throw new SQLException("Type cannot be null", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        return getObjectImpl(columnLabel, type, Collections.emptyMap());
    }

    @SuppressWarnings("unchecked")
    public <T> T getObjectImpl(String columnLabel, Class<?> type, Map<String, Class<?>> typeMap) throws SQLException {
        checkClosed();
        int columnIndex = columnLabelToIndex(columnLabel);
        try {
            ClickHouseColumn column = getSchema().getColumnByIndex(columnIndex);
            if (reader.hasValue(columnIndex)) {
                wasNull = false;
                Object value = reader.readValue(columnLabel);

                if (type == null) {
                    if (column.getDataType() == com.clickhouse.data.ClickHouseDataType.Array
                            && column.getArrayBaseColumn() == null) {
                        return (T) value;
                    }
                    type = metaData.resolveColumnClass(columnLabel, typeMap);
                } else {
                    ///  shortcut
                    if (type == Timestamp.class) {
                        return (T) getTimestamp(columnLabel);
                    } else if (type == Time.class) {
                        return (T) getTime(columnLabel);
                    } else if (type == Date.class) {
                        return (T) getDate(columnLabel);
                    }
                }

                if (type == null) {//As a fallback, try to get the value as is
                    return (T) value;
                }

                if (type == java.sql.Array.class
                        && column.getDataType() == com.clickhouse.data.ClickHouseDataType.Array
                        && column.getArrayBaseColumn() == null
                        && value instanceof List<?>) {
                    throw new SQLException("JSONEachRow arrays are returned as parser-native List values. " +
                            "Use getObject(...) to read this column.");
                }

                Object result = JdbcUtils.convert(value, type, column, multiDimensionalArrayElementType);
                return (T) (result instanceof String ? trimFixedString(columnLabel, (String) result) : result);
            } else {
                wasNull = true;
                return null;
            }
        } catch (Exception e) {
            throw ExceptionUtils.toSqlState(String.format("Method: getObject(\"%s\", %s) encountered an exception.", columnLabel, type),
                    String.format("SQL: [%s]", parentStatement.getLastStatementSql()), e);
        }
    }

    @Override
    public void updateObject(int columnIndex, Object x, SQLType targetSqlType, int scaleOrLength) throws SQLException {
        checkClosed();
        updateObject(columnIndexToName(columnIndex), x, targetSqlType, scaleOrLength);
    }

    @Override
    public void updateObject(String columnLabel, Object x, SQLType targetSqlType, int scaleOrLength) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateObject");
    }

    @Override
    public void updateObject(int columnIndex, Object x, SQLType targetSqlType) throws SQLException {
        checkClosed();
        updateObject(columnIndexToName(columnIndex), x, targetSqlType);
    }

    @Override
    public void updateObject(String columnLabel, Object x, SQLType targetSqlType) throws SQLException {
        checkClosed();
        featureManager.unsupportedFeatureThrow("updateObject");
    }
}
