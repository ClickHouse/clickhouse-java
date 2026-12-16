package com.clickhouse.jdbc.internal;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.jdbc.JdbcV2Wrapper;
import com.clickhouse.jdbc.ResultSetImpl;
import com.clickhouse.jdbc.metadata.ResultSetMetaDataImpl;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URL;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.function.Consumer;

/**
 * This class intended only for internal use because is based on internal API. Do not try using it in your application.
 * We may change it at any time because it is internal class.
 * This class should not be used in any other places than metadata resultsets.
 * This class will close parent resultset when close on this is called.
 */
public class DetachedResultSet implements ResultSet, JdbcV2Wrapper {

    private List<Map<String, Object>> records;

    private ListIterator<Map<String, Object>> iterator;

    private ResultSetMetaData metaData;

    private final Calendar defaultCalendar;

    private Map<String, Object> record;

    private boolean wasNull;

    private int row;

    private final int lastRow;

    private boolean closed;

    private final boolean ignoreUnsupportedRequests;

    private Map<String, Integer> columnMap;

    private DetachedResultSet(List<Map<String, Object>> records, ResultSetMetaData metaData, Calendar defaultCalendar,
                              boolean ignoreUnsupportedRequests) throws SQLException {
        this.ignoreUnsupportedRequests = ignoreUnsupportedRequests;
        this.records = records;
        this.iterator = records.listIterator();
        this.metaData = metaData;
        this.defaultCalendar = defaultCalendar;
        this.wasNull = false;
        this.row = ResultSetImpl.BEFORE_FIRST;
        this.lastRow = records.size();
        this.closed =  false;

        this.columnMap = new HashMap<>();
        for (int i = 1; i <= metaData.getColumnCount(); i++) {
            this.columnMap.put(metaData.getColumnName(i), i);
        }
    }

    public static DetachedResultSet createFromResultSet(ResultSet resultSet, Calendar defaultCalendar, Collection<Consumer<Map<String, Object>>> mutators) throws SQLException {
        return createFromResultSet(resultSet, defaultCalendar, mutators, false);
    }

    public static DetachedResultSet createFromResultSet(ResultSet resultSet, Calendar defaultCalendar,
                                                        Collection<Consumer<Map<String, Object>>> mutators,
                                                        boolean ignoreUnsupportedRequests) throws SQLException {
        ResultSetMetaData  metaData = resultSet.getMetaData();
        List<Map<String, Object>> records = new ArrayList<>();
        while (resultSet.next()) {
            Map<String, Object> record = new HashMap<>();
            for (int i = 1; i <= metaData.getColumnCount(); i++) {
                record.put(metaData.getColumnLabel(i), resultSet.getObject(i));
            }
            for (Consumer<Map<String, Object>> mutator : mutators) {
                mutator.accept(record);
            }
            records.add(record);
        }
        return new DetachedResultSet(records, metaData, defaultCalendar, ignoreUnsupportedRequests);
    }

    /**
     * Creates a result set from records built by the driver.
     *
     * @param records - rows, each maps a column name to its value
     * @param columns - columns of the result set
     * @param defaultCalendar - calendar used for date and time values
     * @return result set with the records
     * @throws SQLException - if the result set cannot be created
     */
    public static DetachedResultSet createFromRecords(List<Map<String, Object>> records, List<ClickHouseColumn> columns,
                                                      Calendar defaultCalendar) throws SQLException {
        return createFromRecords(records, columns, defaultCalendar, false);
    }

    public static DetachedResultSet createFromRecords(List<Map<String, Object>> records, List<ClickHouseColumn> columns,
                                                      Calendar defaultCalendar,
                                                      boolean ignoreUnsupportedRequests) throws SQLException {
        return new DetachedResultSet(records, new ResultSetMetaDataImpl(columns, "", "", "", null, null), defaultCalendar,
                ignoreUnsupportedRequests);
    }

    private void unsupportedFeatureThrow(String methodName) throws SQLException {
        if (!ignoreUnsupportedRequests) {
            throw new SQLFeatureNotSupportedException(methodName + " is not supported.",
                    ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
        }
    }

    @Override
    public boolean next() throws SQLException {
        ensureOpen();
        if (iterator.hasNext()) {
            row++;
            record  = iterator.next();
            return true;
        }
        row = ResultSetImpl.AFTER_LAST;
        return false;
    }

    @Override
    public void close() throws SQLException {
        closed = true;
        metaData = null;
        record = null;
        iterator = null;
    }

    @Override
    public boolean wasNull() throws SQLException {
        ensureOpen();
        return wasNull;
    }

    @Override
    public String getString(int columnIndex) throws SQLException {
        return getString(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public boolean getBoolean(int columnIndex) throws SQLException {
        return getBoolean(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public byte getByte(int columnIndex) throws SQLException {
        return getByte(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public short getShort(int columnIndex) throws SQLException {
        return getShort(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public int getInt(int columnIndex) throws SQLException {
        return getInt(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public long getLong(int columnIndex) throws SQLException {
        return getLong(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public float getFloat(int columnIndex) throws SQLException {
        return getFloat(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public double getDouble(int columnIndex) throws SQLException {
        return getDouble(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public BigDecimal getBigDecimal(int columnIndex, int scale) throws SQLException {
        return getBigDecimal(metaData.getColumnLabel(columnIndex), scale);
    }

    @Override
    public byte[] getBytes(int columnIndex) throws SQLException {
        return getBytes(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Date getDate(int columnIndex) throws SQLException {
        return getDate(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Time getTime(int columnIndex) throws SQLException {
        return getTime(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Timestamp getTimestamp(int columnIndex) throws SQLException {
        return getTimestamp(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public InputStream getAsciiStream(int columnIndex) throws SQLException {
        return getAsciiStream(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public InputStream getUnicodeStream(int columnIndex) throws SQLException {
        return getUnicodeStream(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public InputStream getBinaryStream(int columnIndex) throws SQLException {
        return getBinaryStream(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public String getString(String columnLabel) throws SQLException {
        ensureOpen();
        return getObject(columnLabel,  String.class);
    }


    @Override
    public boolean getBoolean(String columnLabel) throws SQLException {
        ensureOpen();
        return (boolean) getObjectImpl(columnLabel,  Boolean.class, Boolean.FALSE);
    }

    private Number getNumber(String columnLabel) throws SQLException {
        ensureOpen();
        return (Number) getObjectImpl(columnLabel, Number.class, BigInteger.ZERO);
    }

    @Override
    public byte getByte(String columnLabel) throws SQLException {
        ensureOpen();
        return getNumber(columnLabel).byteValue();
    }

    @Override
    public short getShort(String columnLabel) throws SQLException {
        ensureOpen();
        return getNumber(columnLabel).shortValue();
    }

    @Override
    public int getInt(String columnLabel) throws SQLException {
        ensureOpen();
        return getNumber(columnLabel).intValue();
    }

    @Override
    public long getLong(String columnLabel) throws SQLException {
        ensureOpen();
        return getNumber(columnLabel).longValue();
    }

    @Override
    public float getFloat(String columnLabel) throws SQLException {
        ensureOpen();
        return getNumber(columnLabel).floatValue();
    }

    @Override
    public double getDouble(String columnLabel) throws SQLException {
        return getNumber(columnLabel).doubleValue();
    }

    @Override
    public BigDecimal getBigDecimal(String columnLabel, int scale) throws SQLException {
        ensureOpen();
        return getObject(columnLabel, BigDecimal.class);
    }

    @Override
    public byte[] getBytes(String columnLabel) throws SQLException {
        ensureOpen();
        return getObject(columnLabel, byte[].class);
    }

    @Override
    public Date getDate(String columnLabel) throws SQLException {
        ensureOpen();
        return getDate(columnLabel, defaultCalendar);
    }

    @Override
    public Time getTime(String columnLabel) throws SQLException {
        ensureOpen();
        return getTime(columnLabel, defaultCalendar);
    }

    @Override
    public Timestamp getTimestamp(String columnLabel) throws SQLException {
        ensureOpen();
        return getTimestamp(columnLabel, defaultCalendar);
    }

    @Override
    public InputStream getAsciiStream(String columnLabel) throws SQLException {
        ensureOpen();
        return getObject(columnLabel, InputStream.class);
    }

    @Override
    public InputStream getUnicodeStream(String columnLabel) throws SQLException {
        ensureOpen();
        return getObject(columnLabel, InputStream.class);
    }

    @Override
    public InputStream getBinaryStream(String columnLabel) throws SQLException {
        ensureOpen();
        return getObject(columnLabel, InputStream.class);
    }

    @Override
    public SQLWarning getWarnings() throws SQLException {
        ensureOpen();
        return null;
    }

    @Override
    public void clearWarnings() throws SQLException {
        ensureOpen();
    }

    @Override
    public String getCursorName() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("getCursorName");
        return "";
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        ensureOpen();
        return metaData;
    }

    @Override
    public Object getObject(int columnIndex) throws SQLException {
        return getObject(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Object getObject(String columnLabel) throws SQLException {
        return getObject(columnLabel, Object.class);
    }

    @Override
    public int findColumn(String columnLabel) throws SQLException {
        ensureOpen();
        Integer index = columnMap.get(columnLabel);
        if (index == null) {
            throw new SQLException("Column not found: " + columnLabel, ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        return index;
    }

    @Override
    public Reader getCharacterStream(int columnIndex) throws SQLException {
        return getObject(columnIndex, Reader.class);
    }

    @Override
    public Reader getCharacterStream(String columnLabel) throws SQLException {
        return getObject(columnLabel, Reader.class);
    }

    @Override
    public BigDecimal getBigDecimal(int columnIndex) throws SQLException {
        return getBigDecimal(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public BigDecimal getBigDecimal(String columnLabel) throws SQLException {
        return getObject(columnLabel, BigDecimal.class);
    }

    @Override
    public boolean isBeforeFirst() throws SQLException {
        ensureOpen();
        return row == ResultSetImpl.BEFORE_FIRST;
    }

    @Override
    public boolean isAfterLast() throws SQLException {
        ensureOpen();
        return row == ResultSetImpl.AFTER_LAST;
    }

    @Override
    public boolean isFirst() throws SQLException {
        ensureOpen();
        return row == ResultSetImpl.FIRST_ROW;
    }

    @Override
    public boolean isLast() throws SQLException {
        ensureOpen();
        return row == lastRow;
    }

    @Override
    public void beforeFirst() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("beforeFirst");
    }

    @Override
    public void afterLast() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("afterLast");
    }

    @Override
    public boolean first() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("first");
        return false;
    }

    @Override
    public boolean last() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("last");
        return false;
    }

    @Override
    public int getRow() throws SQLException {
        ensureOpen();
        return Math.max(row, 0);
    }

    @Override
    public boolean absolute(int row) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("absolute");
        return false;
    }

    @Override
    public boolean relative(int rows) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("relative");
        return false;
    }

    @Override
    public boolean previous() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("previous");
        return false;
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        ensureOpen();
        if (direction != ResultSet.FETCH_FORWARD) {
            throw new SQLException("This result set object is of FORWARD ONLY type. Only ResultSet.FETCH_FORWARD is allowed as fetchDirection.");
        }
    }

    @Override
    public int getFetchDirection() throws SQLException {
        ensureOpen();
        return FETCH_FORWARD;
    }

    @Override
    public void setFetchSize(int rows) throws SQLException {
        ensureOpen();
    }

    @Override
    public int getFetchSize() throws SQLException {
        ensureOpen();
        return 0;
    }

    @Override
    public int getType() throws SQLException {
        ensureOpen();
        return TYPE_FORWARD_ONLY;
    }

    @Override
    public int getConcurrency() throws SQLException {
        ensureOpen();
        return CONCUR_READ_ONLY;
    }

    @Override
    public boolean rowUpdated() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("rowUpdated");
        return false;
    }

    @Override
    public boolean rowInserted() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("rowInserted");
        return false;
    }

    @Override
    public boolean rowDeleted() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("rowDeleted");
        return false;
    }

    @Override
    public void updateNull(int columnIndex) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNull");
    }

    @Override
    public void updateBoolean(int columnIndex, boolean x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBoolean");
    }

    @Override
    public void updateByte(int columnIndex, byte x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateByte");
    }

    @Override
    public void updateShort(int columnIndex, short x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateShort");
    }

    @Override
    public void updateInt(int columnIndex, int x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateInt");
    }

    @Override
    public void updateLong(int columnIndex, long x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateLong");
    }

    @Override
    public void updateFloat(int columnIndex, float x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateFloat");
    }

    @Override
    public void updateDouble(int columnIndex, double x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateDouble");
    }

    @Override
    public void updateBigDecimal(int columnIndex, BigDecimal x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBigDecimal");
    }

    @Override
    public void updateString(int columnIndex, String x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateString");
    }

    @Override
    public void updateBytes(int columnIndex, byte[] x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBytes");
    }

    @Override
    public void updateDate(int columnIndex, Date x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateDate");
    }

    @Override
    public void updateTime(int columnIndex, Time x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateTime");
    }

    @Override
    public void updateTimestamp(int columnIndex, Timestamp x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateTimestamp");
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x, int length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateAsciiStream");
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x, int length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBinaryStream");
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x, int length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateCharacterStream");
    }

    @Override
    public void updateObject(int columnIndex, Object x, int scaleOrLength) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateObject");
    }

    @Override
    public void updateObject(int columnIndex, Object x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateObject");
    }

    @Override
    public void updateNull(String columnLabel) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNull");
    }

    @Override
    public void updateBoolean(String columnLabel, boolean x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBoolean");
    }

    @Override
    public void updateByte(String columnLabel, byte x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateByte");
    }

    @Override
    public void updateShort(String columnLabel, short x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateShort");
    }

    @Override
    public void updateInt(String columnLabel, int x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateInt");
    }

    @Override
    public void updateLong(String columnLabel, long x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateLong");
    }

    @Override
    public void updateFloat(String columnLabel, float x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateFloat");
    }

    @Override
    public void updateDouble(String columnLabel, double x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateDouble");
    }

    @Override
    public void updateBigDecimal(String columnLabel, BigDecimal x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBigDecimal");
    }

    @Override
    public void updateString(String columnLabel, String x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateString");
    }

    @Override
    public void updateBytes(String columnLabel, byte[] x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBytes");
    }

    @Override
    public void updateDate(String columnLabel, Date x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateDate");
    }

    @Override
    public void updateTime(String columnLabel, Time x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateTime");
    }

    @Override
    public void updateTimestamp(String columnLabel, Timestamp x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateTimestamp");
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x, int length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateAsciiStream");
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x, int length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBinaryStream");
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader, int length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateCharacterStream");
    }

    @Override
    public void updateObject(String columnLabel, Object x, int scaleOrLength) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateObject");
    }

    @Override
    public void updateObject(String columnLabel, Object x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateObject");
    }

    @Override
    public void insertRow() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("insertRow");
    }

    @Override
    public void updateRow() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateRow");
    }

    @Override
    public void deleteRow() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("deleteRow");
    }

    @Override
    public void refreshRow() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("refreshRow");
    }

    @Override
    public void cancelRowUpdates() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("cancelRowUpdates");
    }

    @Override
    public void moveToInsertRow() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("moveToInsertRow");
    }

    @Override
    public void moveToCurrentRow() throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("moveToCurrentRow");
    }

    @Override
    public Statement getStatement() throws SQLException {
        ensureOpen();
        return null; // should return null as it is a detached result set
    }

    @Override
    public Object getObject(int columnIndex, Map<String, Class<?>> map) throws SQLException {
        return getObject(metaData.getColumnLabel(columnIndex), map);
    }

    @Override
    public Ref getRef(int columnIndex) throws SQLException {
        return getRef(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Blob getBlob(int columnIndex) throws SQLException {
        return getBlob(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Clob getClob(int columnIndex) throws SQLException {
        return getClob(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Array getArray(int columnIndex) throws SQLException {
        return getArray(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Object getObject(String columnLabel, Map<String, Class<?>> map) throws SQLException {
        ensureOpen();
        if (map == null) {
            throw new SQLException("map must be not null", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        int columnIndex = columnMap.getOrDefault(columnLabel, -1);
        if (columnIndex == -1) {
            throw new SQLException("column " + columnLabel + " doesn't exist", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }

        String typeName = metaData.getColumnTypeName(columnIndex);
        return getObject(columnLabel, map.get(typeName));
    }

    @Override
    public Ref getRef(String columnLabel) throws SQLException {
        return getObject(columnLabel, Ref.class);
    }

    @Override
    public Blob getBlob(String columnLabel) throws SQLException {
        return getObject(columnLabel, Blob.class);
    }

    @Override
    public Clob getClob(String columnLabel) throws SQLException {
        return getObject(columnLabel, Clob.class);
    }

    @Override
    public Array getArray(String columnLabel) throws SQLException {
        return getObject(columnLabel, Array.class);
    }

    @Override
    public Date getDate(int columnIndex, Calendar cal) throws SQLException {
        return getDate(metaData.getColumnLabel(columnIndex), cal);
    }

    @Override
    public Date getDate(String columnLabel, Calendar cal) throws SQLException {
        ensureOpen();
        try {
            Date date = getObject(columnLabel, Date.class);
            if (date != null) {
                Calendar c = (Calendar) (cal != null ? cal : defaultCalendar).clone();
                c.clear();
                LocalDate ld = date.toLocalDate();
                c.set(ld.getYear(), ld.getMonthValue() - 1, ld.getDayOfMonth(), 0, 0, 0);
                date = new Date(c.getTimeInMillis());
            }
            return date;
        } catch (Exception e) {
            throw new SQLException(String.format("Method: getDate(\"%s\") encountered an exception.", columnLabel), e);
        }
    }

    @Override
    public Time getTime(int columnIndex, Calendar cal) throws SQLException {
        return getTime(metaData.getColumnLabel(columnIndex), cal);
    }

    @Override
    public Time getTime(String columnLabel, Calendar cal) throws SQLException {
        ensureOpen();
        try {
            Time time = getObject(columnLabel, Time.class);
            if (time != null) {
                Calendar c = (Calendar) (cal != null ? cal : defaultCalendar).clone();
                c.clear();
                LocalTime ld = time.toLocalTime();
                c.set(1970, Calendar.JANUARY, 1, ld.getHour(), ld.getMinute(), ld.getSecond());
                time = new Time(c.getTimeInMillis());
            }
            return time;
        } catch (Exception e) {
            throw new SQLException(String.format("Method: getTime(\"%s\") encountered an exception.", columnLabel), e);
        }
    }

    @Override
    public Timestamp getTimestamp(int columnIndex, Calendar cal) throws SQLException {
        return getTimestamp(metaData.getColumnLabel(columnIndex), cal);
    }

    @Override
    public Timestamp getTimestamp(String columnLabel, Calendar cal) throws SQLException {
        ensureOpen();
        try {
            Timestamp timestamp = getObject(columnLabel, Timestamp.class);
            if (timestamp != null) {
                Calendar c = (Calendar) (cal != null ? cal : defaultCalendar).clone();
                c.clear();
                LocalDateTime ldt = timestamp.toLocalDateTime();
                c.set(ldt.getYear(), ldt.getMonthValue() - 1, ldt.getDayOfMonth(), ldt.getHour(), ldt.getMinute(),
                        ldt.getSecond());
                timestamp = new Timestamp(c.getTimeInMillis());
                timestamp.setNanos(ldt.getNano());
                return timestamp;
            }
            return timestamp;
        } catch (Exception e) {
            throw new SQLException(String.format("Method: getTimestamp(\"%s\") encountered an exception.", columnLabel), e);
        }
    }

    @Override
    public URL getURL(int columnIndex) throws SQLException {
        return getURL(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public URL getURL(String columnLabel) throws SQLException {
        return getObject(columnLabel, URL.class);
    }

    @Override
    public void updateRef(int columnIndex, Ref x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateRef");
    }

    @Override
    public void updateRef(String columnLabel, Ref x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateRef");
    }

    @Override
    public void updateBlob(int columnIndex, Blob x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateBlob(String columnLabel, Blob x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateClob(int columnIndex, Clob x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateClob(String columnLabel, Clob x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateArray(int columnIndex, Array x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateArray");
    }

    @Override
    public void updateArray(String columnLabel, Array x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateArray");
    }

    @Override
    public RowId getRowId(int columnIndex) throws SQLException {
        return getRowId(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public RowId getRowId(String columnLabel) throws SQLException {
        return getObject(columnLabel, RowId.class);
    }

    @Override
    public void updateRowId(int columnIndex, RowId x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateRowId");
    }

    @Override
    public void updateRowId(String columnLabel, RowId x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateRowId");
    }

    @Override
    public int getHoldability() throws SQLException {
        ensureOpen();
        return HOLD_CURSORS_OVER_COMMIT; // this result set remains open
    }

    @Override
    public boolean isClosed() throws SQLException {
        return closed;
    }

    @Override
    public void updateNString(int columnIndex, String nString) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNString");
    }

    @Override
    public void updateNString(String columnLabel, String nString) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNString");
    }

    @Override
    public void updateNClob(int columnIndex, NClob nClob) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public void updateNClob(String columnLabel, NClob nClob) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public NClob getNClob(int columnIndex) throws SQLException {
        return getNClob(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public NClob getNClob(String columnLabel) throws SQLException {
        return getObject(columnLabel, NClob.class);
    }

    @Override
    public SQLXML getSQLXML(int columnIndex) throws SQLException {
        return getSQLXML(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public SQLXML getSQLXML(String columnLabel) throws SQLException {
        return getObject(columnLabel, SQLXML.class);
    }

    @Override
    public void updateSQLXML(int columnIndex, SQLXML xmlObject) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateSQLXML");
    }

    @Override
    public void updateSQLXML(String columnLabel, SQLXML xmlObject) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateSQLXML");
    }

    @Override
    public String getNString(int columnIndex) throws SQLException {
        return getNString(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public String getNString(String columnLabel) throws SQLException {
        return getObject(columnLabel, String.class);
    }

    @Override
    public Reader getNCharacterStream(int columnIndex) throws SQLException {
        return getNCharacterStream(metaData.getColumnLabel(columnIndex));
    }

    @Override
    public Reader getNCharacterStream(String columnLabel) throws SQLException {
        return getObject(columnLabel, Reader.class);
    }

    @Override
    public void updateNCharacterStream(int columnIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNCharacterStream");
    }

    @Override
    public void updateNCharacterStream(String columnLabel, Reader reader, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNCharacterStream");
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateAsciiStream");
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBinaryStream");
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateCharacterStream");
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateAsciiStream");
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBinaryStream");
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateCharacterStream");
    }

    @Override
    public void updateBlob(int columnIndex, InputStream inputStream, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateBlob(String columnLabel, InputStream inputStream, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateClob(int columnIndex, Reader reader, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateClob(String columnLabel, Reader reader, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateNClob(int columnIndex, Reader reader, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public void updateNClob(String columnLabel, Reader reader, long length) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public void updateNCharacterStream(int columnIndex, Reader x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNCharacterStream");
    }

    @Override
    public void updateNCharacterStream(String columnLabel, Reader reader) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNCharacterStream");
    }

    @Override
    public void updateAsciiStream(int columnIndex, InputStream x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateAsciiStream");
    }

    @Override
    public void updateBinaryStream(int columnIndex, InputStream x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBinaryStream");
    }

    @Override
    public void updateCharacterStream(int columnIndex, Reader x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateCharacterStream");
    }

    @Override
    public void updateAsciiStream(String columnLabel, InputStream x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateAsciiStream");
    }

    @Override
    public void updateBinaryStream(String columnLabel, InputStream x) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBinaryStream");
    }

    @Override
    public void updateCharacterStream(String columnLabel, Reader reader) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateCharacterStream");
    }

    @Override
    public void updateBlob(int columnIndex, InputStream inputStream) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateBlob(String columnLabel, InputStream inputStream) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateBlob");
    }

    @Override
    public void updateClob(int columnIndex, Reader reader) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateClob(String columnLabel, Reader reader) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateClob");
    }

    @Override
    public void updateNClob(int columnIndex, Reader reader) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public void updateNClob(String columnLabel, Reader reader) throws SQLException {
        ensureOpen();
        unsupportedFeatureThrow("updateNClob");
    }

    @Override
    public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
        return getObject(metaData.getColumnLabel(columnIndex), type);
    }

    @Override
    public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
        ensureOpen();
        return (T) getObjectImpl(columnLabel, type, null);
    }

    private Object getObjectImpl(String columnLabel, Class<?> type, Object nullValue) throws SQLException {
        Object value = record.get(columnLabel);
        wasNull = value == null;
        if (wasNull) {
            return nullValue;
        }

        return JdbcUtils.convert(value, type);
    }

    private void ensureOpen() throws SQLException {
        if (closed) {
            throw new SQLException("ResultSet is closed.", ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        }
    }
}
