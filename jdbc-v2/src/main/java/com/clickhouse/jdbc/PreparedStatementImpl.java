package com.clickhouse.jdbc;

import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.Tuple;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.clickhouse.jdbc.internal.JdbcUtils;
import com.clickhouse.jdbc.internal.ParsedPreparedStatement;
import com.clickhouse.jdbc.metadata.ParameterMetaDataImpl;
import com.clickhouse.jdbc.metadata.ResultSetMetaDataImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLType;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Struct;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Stack;
import java.util.TimeZone;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.IntFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class PreparedStatementImpl extends StatementImpl implements PreparedStatement, JdbcV2Wrapper {
    private static final Logger LOG = LoggerFactory.getLogger(PreparedStatementImpl.class);

    /**
     * Default maximum size of the read buffer of the stream setters, in bytes or characters.
     */
    static final int DEFAULT_STREAM_BUFFER_SIZE = 8192;

    /**
     * Largest value of a stream setter, in bytes or characters: the largest array length that the JVM allocates,
     * as in {@link java.io.ByteArrayOutputStream}.
     */
    private static final int MAX_STREAM_VALUE_LENGTH = Integer.MAX_VALUE - 8;

    /**
     * Number of reads in a row that return 0, after which a stream setter takes the stream as ended. A stream can
     * return 0 before its end, for example {@code AudioInputStream} while it has only a part of a frame.
     */
    private static final int MAX_ZERO_READS_IN_A_ROW = 1000;

    protected final Calendar defaultCalendar;

    protected final String originalSql;
    private final String[] values; // temp value holder (set can be called > once)
    private final List<StringBuilder> batchValues; // composed value statements
    protected final ParsedPreparedStatement parsedPreparedStatement;
    private final boolean insertStmtWithValues;
    private final String valueListTmpl;
    private final int[] paramPositionsInDataClause;

    protected final int argCount;

    private final ParameterMetaData parameterMetaData;
    private ResultSetMetaData resultSetMetaData = null;

    public PreparedStatementImpl(ConnectionImpl connection, String sql, ParsedPreparedStatement parsedStatement) throws SQLException {
        this(connection, sql, parsedStatement, true);
    }

    protected PreparedStatementImpl(ConnectionImpl connection, String sql, ParsedPreparedStatement parsedStatement,
                                    boolean allocateLegacyBuffers) throws SQLException {
        super(connection);
        this.isPoolable = true; // PreparedStatement is poolable by default
        this.originalSql = sql;
        this.parsedPreparedStatement = parsedStatement;
        this.argCount = parsedStatement.getArgCount();

        this.defaultCalendar = connection.defaultCalendar;
        this.parameterMetaData = new ParameterMetaDataImpl(this.argCount);

        if (!allocateLegacyBuffers) {
            this.values = null;
            this.paramPositionsInDataClause = new int[0];
            this.batchValues = Collections.emptyList();
            this.valueListTmpl = "";
            this.insertStmtWithValues = false;
            return;
        }

        this.values = new String[argCount];

        int valueListStartPos = parsedStatement.getAssignValuesListStartPosition();
        int valueListStopPos = parsedStatement.getAssignValuesListStopPosition();
        if (parsedStatement.getAssignValuesGroups() == 1 && valueListStartPos > -1 && valueListStopPos > -1) {
            int[] positions = parsedStatement.getParamPositions();
            paramPositionsInDataClause = new int[argCount];
            for (int i = 0; i < argCount; i++) {
                int p = positions[i] - valueListStartPos;
                paramPositionsInDataClause[i] = p;
            }

            valueListTmpl = originalSql.substring(valueListStartPos, valueListStopPos + 1);
            insertStmtWithValues = true;
            batchValues = new ArrayList<>();
        } else {
            paramPositionsInDataClause = new int[0];
            batchValues = Collections.emptyList();
            valueListTmpl = "";
            insertStmtWithValues = false;
        }
    }

    private String buildSQL() throws SQLException {
        StringBuilder compiledSql = new StringBuilder(originalSql);
        int posOffset = 0;
        int[] positions = parsedPreparedStatement.getParamPositions();
        for (int i = 0; i < argCount; i++) {
            int p = positions[i] + posOffset;
            String val = values[i];
            if (val == null) {
                throw new SQLException("Parameter at position '" + (i + 1) + "' is not set");
            }
            compiledSql.replace(p, p+1, val);
            posOffset += val.length() - 1;
        }
        return compiledSql.toString();
    }

    private String substituteParameters(String value) {
        StringBuilder compiledSql = new StringBuilder(originalSql);
        int posOffset = 0;
        int[] positions = parsedPreparedStatement.getParamPositions();
        for (int i = 0; i < argCount; i++) {
            int p = positions[i] + posOffset;
            compiledSql.replace(p, p + 1, value);
            posOffset += value.length() - 1;
        }
        return compiledSql.toString();
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        ensureOpen();
        String buildSQL = buildSQL();
        return super.executeQuery(buildSQL);
    }

    @Override
    public int executeUpdate() throws SQLException {
        ensureOpen();
        return (int) super.executeUpdateImpl(buildSQL(), localSettings);
    }

    protected void setParameterValue(int parameterIndex, Object x) throws SQLException {
        setParameterValue(parameterIndex, x, null);
    }

    protected void setParameterValue(int parameterIndex, Object x, Long length) throws SQLException {
        values[parameterIndex - 1] = encodeObject(x, length);
    }

    @Override
    public void setNull(int parameterIndex, int sqlType) throws SQLException {
        ensureOpen();
        setNull(parameterIndex, sqlType, null);
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setBytes(int parameterIndex, byte[] x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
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
        ensureOpen();
        setAsciiStream(parameterIndex, x, (long)length);
    }

    @Override
    public void setUnicodeStream(int parameterIndex, InputStream x, int length) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, (long) length));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, int length) throws SQLException {
        ensureOpen();
        setBinaryStream(parameterIndex, x, (long)length);
    }

    @Override
    public void clearParameters() throws SQLException {
        ensureOpen();
        Arrays.fill(this.values, null);
    }

    int getParametersCount() {
        return argCount;
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        ensureOpen();

        isValidForTargetType(x, targetSqlType);
        setObjectValue(parameterIndex, x, null);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        ensureOpen();

        isValidForTargetType(x, targetSqlType);
        setObjectValue(parameterIndex, x, (long) scaleOrLength);
    }

    @Override
    public void setObject(int parameterIndex, Object x, SQLType targetSqlType) throws SQLException {
        ensureOpen();

        isValidForTargetType(x, targetSqlType.getVendorTypeNumber());
        setObjectValue(parameterIndex, x, null);
    }

    @Override
    public void setObject(int parameterIndex, Object x, SQLType targetSqlType, int scaleOrLength) throws SQLException {
        ensureOpen();
        isValidForTargetType(x, targetSqlType.getVendorTypeNumber());
        setObjectValue(parameterIndex, x, (long) scaleOrLength);
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        ensureOpen();
        setObjectValue(parameterIndex, x, null);
    }

    @Override
    public boolean execute() throws SQLException {
        ensureOpen();
        currentUpdateCount = -1;
        if (parsedPreparedStatement.isHasResultSet()) {
            currentResultSet = super.executeQueryImpl(buildSQL(), localSettings);
            return currentResultSet != null;
        } else {
            currentUpdateCount = super.executeUpdateImpl(buildSQL(), localSettings);
            return false;
        }
    }

    @Override
    public void addBatch() throws SQLException {
        ensureOpen();

        if (insertStmtWithValues) {
            StringBuilder valuesClause = new StringBuilder(valueListTmpl);
            int posOffset = 0;
            for (int i = 0; i < argCount; i++) {
                int p = paramPositionsInDataClause[i] + posOffset;
                valuesClause.replace(p, p + 1, values[i]);
                posOffset += values[i].length() - 1;
            }
            batchValues.add(valuesClause);
        } else {
            super.addBatch(buildSQL());
        }
    }

    @Override
    public int[] executeBatch() throws SQLException {
        ensureOpen();
        return executeBatchImpl().stream().mapToInt(Integer::intValue).toArray();
    }

    @Override
    public long[] executeLargeBatch() throws SQLException {
        ensureOpen();
        return executeBatchImpl().stream().mapToLong(Integer::longValue).toArray();
    }

    private List<Integer> executeBatchImpl() throws SQLException {
        List<Integer> results;
        if (insertStmtWithValues) {
            results = executeInsertBatch();
        } else {
            results = new ArrayList<>();
            for (String sql : batch) {
                results.add((int) executeUpdateImpl(sql, localSettings));
            }
        }
        clearBatch();
        return results;
    }

    @Override
    public void clearBatch() throws SQLException {
        super.clearBatch(); /// clear super#batch
        batchValues.clear();
    }

    private List<Integer> executeInsertBatch() throws SQLException {
        StringBuilder insertSql = new StringBuilder(originalSql.substring(0,
                parsedPreparedStatement.getAssignValuesListStartPosition()));

        for (StringBuilder valuesList : batchValues) {
            insertSql.append(valuesList).append(',');
        }
        insertSql.setLength(insertSql.length() - 1);

        int updateCount = (int) super.executeUpdateImpl(insertSql.toString(), localSettings);
        if (updateCount == batchValues.size()) {
            return Collections.nCopies(batchValues.size(), 1);
        } else {
            return Collections.nCopies(batchValues.size(), Statement.SUCCESS_NO_INFO);
        }
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x, int length) throws SQLException {
        ensureOpen();
        setCharacterStream(parameterIndex, x, (long)length);
    }

    @Override
    public void setRef(int parameterIndex, Ref x) throws SQLException {
        ensureOpen();
        if (!connection.config.isIgnoreUnsupportedRequests()) {
            throw new SQLFeatureNotSupportedException("Ref is not supported.", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
        }
    }

    @Override
    public void setBlob(int parameterIndex, Blob x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setClob(int parameterIndex, Clob x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setArray(int parameterIndex, Array x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        ensureOpen();

        if (resultSetMetaData == null && currentResultSet == null) {
            // before execution
            if (parsedPreparedStatement.isHasResultSet()) {
                try {
                    // Replace '?' with NULL to make SQL valid for DESCRIBE
                    String sql = substituteParameters(NULL_LITERAL);
                    TableSchema tSchema = connection.getClient().getTableSchemaFromQuery(sql);
                    resultSetMetaData = new ResultSetMetaDataImpl(tSchema.getColumns(),
                            connection.getSchema(), connection.getCatalog(),
                            tSchema.getTableName(), JdbcUtils.DATA_TYPE_CLASS_MAP, connection.getTypeMap());
                } catch (Exception e) {
                    // The SQL is not logged: it may carry sensitive literals.
                    LOG.debug("Failed to resolve result-set metadata for prepared statement; "
                            + "falling back to untyped metadata", e);
                }
            }

            if (resultSetMetaData == null) {
                List<ClickHouseColumn> columns = IntStream.range(0, argCount)
                        .mapToObj(value -> ClickHouseColumn.of("v_" + value, "Nothing"))
                        .collect(Collectors.toList());
                resultSetMetaData = new ResultSetMetaDataImpl(columns,
                        connection.getSchema(), connection.getCatalog(),
                        "", JdbcUtils.DATA_TYPE_CLASS_MAP, connection.getTypeMap());
            }
        } else if (currentResultSet != null) {
            resultSetMetaData = currentResultSet.getMetaData();
        }

        return resultSetMetaData;
    }

    public static final String NULL_LITERAL = "NULL";

    private static final Pattern REPLACE_Q_MARK_PATTERN = Pattern.compile("(\"[^\"]*\"|`[^`]*`|'[^']*')|(\\?)");

    public static String replaceQuestionMarks(String sql, final String replacement) {
        Matcher matcher = REPLACE_Q_MARK_PATTERN.matcher(sql);

        StringBuilder result = new StringBuilder();

        int lastPos = 0;
        while (matcher.find()) {
            String text;
            if ((text = matcher.group(1)) != null) {
                // Quoted string — keep as-is
                String str = Matcher.quoteReplacement(text);
                result.append(sql, lastPos, matcher.start()).append(str);
                lastPos = matcher.end();
            } else if (matcher.group(2) != null) {
                // Question mark outside quotes — replace it
                String str = Matcher.quoteReplacement(replacement);
                result.append(sql, lastPos, matcher.start()).append(str);
                lastPos = matcher.end();
            }
        }

        // Add rest of the `sql`
        result.append(sql, lastPos, sql.length());
        return result.toString();
    }

    @Override
    public void setDate(int parameterIndex, Date x, Calendar cal) throws SQLException {
        ensureOpen();
        TimeZone tz = (cal == null ? defaultCalendar : cal).getTimeZone();
        setParameterValue(parameterIndex, DataTypeUtils.toLocalDate(x, tz));
    }

    @Override
    public void setTime(int parameterIndex, Time x, Calendar cal) throws SQLException {
        ensureOpen();
        TimeZone tz = (cal == null ? defaultCalendar : cal).getTimeZone();
        setParameterValue(parameterIndex, DataTypeUtils.toLocalTime(x, tz));
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x, Calendar cal) throws SQLException {
        ensureOpen();
        TimeZone tz = (cal == null ? defaultCalendar : cal).getTimeZone();
        setParameterValue(parameterIndex, DataTypeUtils.toZonedDateTime(x, tz));
    }

    @Override
    public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, null);
    }

    @Override
    public void setURL(int parameterIndex, URL x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    /**
     * Returned metadata has only minimal information about parameters. Currently only their count.
     * Current implementation do not parse SQL to detect type of each parameter.
     *
     * @see ParameterMetaDataImpl
     * @return {@link ParameterMetaDataImpl}
     * @throws SQLException if the statement is close
     */
    @Override
    public ParameterMetaData getParameterMetaData() throws SQLException {
        ensureOpen();
        return parameterMetaData;
    }

    @Override
    public void setRowId(int parameterIndex, RowId x) throws SQLException {
        ensureOpen();
        throw new SQLException("ROWID type is not supported by ClickHouse.",
                ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }

    @Override
    public void setNString(int parameterIndex, String x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, length));
    }

    @Override
    public void setNClob(int parameterIndex, NClob x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setClob(int parameterIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readLob(parameterIndex, x, length));
    }

    @Override
    public void setBlob(int parameterIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readLob(parameterIndex, x, length));
    }

    @Override
    public void setNClob(int parameterIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readLob(parameterIndex, x, length));
    }

    @Override
    public void setSQLXML(int parameterIndex, SQLXML x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, x);
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, length));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x, long length) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readBinary(parameterIndex, x, length));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x, long length) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, length));
    }

    @Override
    public void setAsciiStream(int parameterIndex, InputStream x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, null));
    }

    @Override
    public void setBinaryStream(int parameterIndex, InputStream x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readBinary(parameterIndex, x, null));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, null));
    }

    @Override
    public void setNCharacterStream(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, null));
    }

    @Override
    public void setClob(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, null));
    }

    @Override
    public void setBlob(int parameterIndex, InputStream x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readBinary(parameterIndex, x, null));
    }

    @Override
    public void setNClob(int parameterIndex, Reader x) throws SQLException {
        ensureOpen();
        setParameterValue(parameterIndex, readText(parameterIndex, x, null));
    }

    @Override
    public long executeLargeUpdate() throws SQLException {
        return executeUpdate();
    }

    @Override
    public final void addBatch(String sql) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "addBatch(String) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final boolean execute(String sql) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "execute(String) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "execute(String, int) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final boolean execute(String sql, int[] columnIndexes) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "execute(String, int[]) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final boolean execute(String sql, String[] columnNames) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "execute(String, String[]) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final long executeLargeUpdate(String sql) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeLargeUpdate(String) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final long executeLargeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeLargeUpdate(String, int) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final long executeLargeUpdate(String sql, int[] columnIndexes) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeLargeUpdate(String, int[]) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final long executeLargeUpdate(String sql, String[] columnNames) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeLargeUpdate(String, String[]) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final ResultSet executeQuery(String sql) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeQuery(String) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final int executeUpdate(String sql) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeUpdate(String) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeUpdate(String, int) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeUpdate(String, int[]) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }

    @Override
    public final int executeUpdate(String sql, String[] columnNames) throws SQLException {
        ensureOpen();
        throw new SQLException(
                        "executeUpdate(String, String[]) cannot be called in PreparedStatement or CallableStatement!",
                ExceptionUtils.SQL_STATE_WRONG_OBJECT_TYPE);
    }
    protected String encodeObject(Object x) throws SQLException {
        return encodeObject(x, null);
    }
    
    private static final Instant MIN_NANOS = Instant.ofEpochSecond(0, Long.MIN_VALUE);
    private static final Instant MAX_NANOS = Instant.ofEpochSecond(0, Long.MAX_VALUE);
    // Scale 8 uses 10 ns per tick. Scale 7 covers the full calendar range through year 9999.
    private static final Instant SCALE_8_END = Instant.ofEpochSecond(Long.MAX_VALUE / 100_000_000L,
            (Long.MAX_VALUE % 100_000_000L + 1) * 10);
    private static final DateTimeFormatter SCALE_8_FORMAT = DateTimeFormatter
            .ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSSSS", Locale.ROOT).withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SCALE_7_FORMAT = DateTimeFormatter
            .ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSSS", Locale.ROOT).withZone(ZoneOffset.UTC);

    static String encodeTimestamp(Instant instant) {
        if (!instant.isBefore(MIN_NANOS) && !instant.isAfter(MAX_NANOS)) {
            return "fromUnixTimestamp64Nano(" + DataTypeUtils.toUnixTimestampString(instant) + ")";
        }
        if (instant.isBefore(SCALE_8_END)) {
            return "toDateTime64('" + SCALE_8_FORMAT.format(instant) + "', 8, 'UTC')";
        }
        return "toDateTime64('" + SCALE_7_FORMAT.format(instant) + "', 7, 'UTC')";
    }

    private static final char QUOTE = '\'';

    private static final char O_BRACKET = '[';
    private static final char C_BRACKET = ']';

    /**
     * Renders a parameter value as an SQL expression. A value of a class with no conversion of its own, for example a
     * {@link CharSequence} that is not a {@link String}, is sent as the quoted string literal of its
     * {@code toString()}; only a {@link Number} is sent without quotes.
     *
     * @throws SQLFeatureNotSupportedException for a {@link Blob}, {@link Clob} or {@link SQLXML} object, whose
     *         content the driver does not read
     */
    protected String encodeObject(Object x, Long length) throws SQLException {
        try {
            if (x == null) {
                return "NULL";
            } else if (x instanceof String) {
                return QUOTE + SQLUtils.escapeSingleQuotes((String) x) + QUOTE;
            } else if (x instanceof Boolean) {
                return (Boolean) x ? "1" : "0";
            } else if (x instanceof Date) {
                return QUOTE + DataTypeUtils.DATE_FORMATTER.format(((Date) x).toLocalDate()) + QUOTE;
            } else if (x instanceof LocalDate) {
                return QUOTE + DataTypeUtils.DATE_FORMATTER.format((LocalDate) x) + QUOTE;
            } else if (x instanceof Time) {
                return QUOTE + DataTypeUtils.TIME_FORMATTER.format(((Time) x).toLocalTime()) + QUOTE;
            } else if (x instanceof LocalTime) {
                return QUOTE + DataTypeUtils.TIME_WITH_NANOS_FORMATTER.format((LocalTime) x) + QUOTE;
            } else if (x instanceof Timestamp) {
                return QUOTE + DataTypeUtils.DATE_TIME_WITH_OPTIONAL_NANOS.format(((Timestamp) x).toLocalDateTime()) + QUOTE;
            } else if (x instanceof LocalDateTime) {
                LocalDateTime localTs = (LocalDateTime) x;
                // Same offset rule as DataTypeUtils.toUnixTimestampString(LocalDateTime, TimeZone)
                long epochSeconds = localTs.toEpochSecond(defaultCalendar.getTimeZone().toZoneId().getRules().getOffset(localTs));
                return encodeTimestamp(Instant.ofEpochSecond(epochSeconds, localTs.getNano()));
            } else if (x instanceof OffsetDateTime) {
                return encodeObject(((OffsetDateTime) x).toInstant());
            } else if (x instanceof ZonedDateTime) {
                return encodeObject(((ZonedDateTime) x).toInstant());
            } else if (x instanceof Instant) {
                return encodeTimestamp((Instant) x);
            } else if (x instanceof Duration) {
                return QUOTE + DataTypeUtils.durationToTimeString((Duration) x, 9) + QUOTE;
            } else if (x instanceof InetAddress) {
                return QUOTE + ((InetAddress) x).getHostAddress() + QUOTE;
            } else if (x instanceof byte[]) {
                return JdbcUtils.convertToUnhexExpression((byte[]) x);
            } else if (x instanceof BinaryStreamValue) {
                return JdbcUtils.convertToStringLiteral(((BinaryStreamValue) x).bytes);
            } else if (x instanceof java.sql.Array) {
                com.clickhouse.jdbc.types.Array array = (com.clickhouse.jdbc.types.Array) x;
                int nestedLevel = Math.max(1, array.getNestedLevel());
                return encodeArray((Object[]) array.getArray(), nestedLevel, array.getBaseDataType());
            } else if (x instanceof Object[]) {
                StringBuilder arrayString = new StringBuilder();
                arrayString.append(O_BRACKET);
                appendArrayElements((Object[]) x, arrayString);
                arrayString.append(C_BRACKET);
                return arrayString.toString();
            } else if (x.getClass().isArray()) {
                StringBuilder listString = new StringBuilder();
                listString.append(O_BRACKET);
                if (x.getClass().getComponentType().isPrimitive()) {
                    int len = java.lang.reflect.Array.getLength(x);
                    for (int  i = 0; i < len; i++) {
                        listString.append(encodeObject(java.lang.reflect.Array.get(x, i))).append(',');
                    }
                    if (len > 0) {
                        listString.setLength(listString.length() - 1);
                    }
                } else {
                    appendArrayElements((Object[]) x, listString);
                }
                listString.append(C_BRACKET);

                return listString.toString();
            } else if (x instanceof Collection) {
                StringBuilder listString = new StringBuilder();
                listString.append(O_BRACKET);
                Collection<?> collection = (Collection<?>) x;
                for (Object item : collection) {
                    listString.append(encodeObject(item)).append(',');
                }
                if (!collection.isEmpty()) {
                    listString.setLength(listString.length() - 1);
                }
                listString.append(C_BRACKET);

                return listString.toString();
            } else if (x instanceof Map) {
                Map<?, ?> tmpMap = (Map<?, ?>) x;
                StringBuilder mapString = new StringBuilder();
                mapString.append('{');
                for (Object key : tmpMap.keySet()) {
                    mapString.append(encodeObject(key)).append(": ").append(encodeObject(tmpMap.get(key))).append(',');
                }
                if (!tmpMap.isEmpty()) {
                    mapString.setLength(mapString.length() - 1);
                }

                mapString.append('}');

                return mapString.toString();
            } else if (x instanceof Reader) {
                return encodeCharacterStream((Reader) x, length);
            } else if (x instanceof InputStream) {
                return encodeCharacterStream((InputStream) x, length);
            } else if (x instanceof Tuple) {
                return encodeTuple(((Tuple)x).getValues());
            } else if (x instanceof Struct) {
                return encodeTuple(((Struct)x).getAttributes());
            } else if (x instanceof UUID) {
                return QUOTE + ((UUID) x).toString() + QUOTE;
            }

            if (x instanceof Blob || x instanceof Clob || x instanceof SQLXML) {
                throw new SQLFeatureNotSupportedException("Parameter of type " + x.getClass().getName()
                        + " is not supported. Pass its content with setBinaryStream, setCharacterStream or setString.",
                        ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
            }
            String text = SQLUtils.escapeSingleQuotes(x.toString());
            // EnumValue is a Number whose toString() is the name of the value
            boolean number = x instanceof Number && !(x instanceof BinaryStreamReader.EnumValue);
            return number ? text : QUOTE + text + QUOTE;
        } catch (SQLFeatureNotSupportedException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("Error encoding object", ExceptionUtils.SQL_STATE_SQL_ERROR, e);
        }
    }

    private void appendArrayElements(Object[] array, StringBuilder sb) throws SQLException {
        appendArrayElements(array, sb, null);
    }

    private void appendArrayElements(Object[] array, StringBuilder sb, ClickHouseDataType elementType) throws SQLException {
        if (array == null) {
            return;
        }
        for (Object item : array) {
            if (elementType == ClickHouseDataType.Tuple && item != null && item.getClass().isArray()) {
                sb.append(encodeTuple((Object[]) item));
            } else {
                sb.append(encodeObject(item)).append(',');
            }
        }
        if (array.length > 0) {
            sb.setLength(sb.length() - 1);
        }
    }

    public String encodeArray(Object[] elements, int levels, ClickHouseDataType elementType) throws SQLException {
        if (elements == null) {
            return "[]";
        }

        StringBuilder arraySb = new StringBuilder();
        Stack<ArrayProcessingCursor> stack = new Stack<>();
        ArrayProcessingCursor cursor = new ArrayProcessingCursor(elements, 0, levels);

        arraySb.append(O_BRACKET);
        while (cursor != null) {
            if (cursor.pos >= cursor.array.length) {
                if (cursor.array.length > 0) {
                    arraySb.setLength(arraySb.length() - 1);
                }
                arraySb.append(C_BRACKET);
                cursor = stack.isEmpty() ? null : stack.pop();
                if (cursor != null) {
                    arraySb.append(',');
                }
                continue;
            }

            Object element = cursor.array[cursor.pos];
            if (element == null) {
                if (cursor.level == 1) {
                    arraySb.append("NULL");
                } else {
                    arraySb.append("[]");
                }
                arraySb.append(',');
                cursor.pos++;
            } else if (cursor.arrayObjAsTuple) {
                arraySb.append(encodeTuple((Object[]) ((Array)element).getArray())).append(',');
                cursor.pos++;
            } else if (cursor.arrayAsTuple) {
                arraySb.append(encodeTuple((Object[]) element)).append(',');
                cursor.pos++;
            } else if (cursor.level == 1 && isTupleType(elementType) && element instanceof Array ) {
               cursor.arrayObjAsTuple = true;
            } else if (cursor.level == 1 && isTupleType(elementType) && element instanceof Object[] ) {
               cursor.arrayAsTuple = true;
            } else if (cursor.level == 1) {
                arraySb.append(encodeObject(element)).append(',');
                cursor.pos++;
            } else {
                cursor.pos++;
                stack.push(cursor);
                cursor = new  ArrayProcessingCursor((Object[]) element, 0, cursor.level - 1);
                arraySb.append(O_BRACKET);
            }
        }

        return arraySb.toString();
    }

    private static boolean isTupleType(ClickHouseDataType type ) {
        return type == ClickHouseDataType.Tuple || type == ClickHouseDataType.Point;
    }

    private static final class ArrayProcessingCursor {
        Object[] array; // current array
        int pos; // processing position
        int level;
        boolean arrayAsTuple = false;
        boolean arrayObjAsTuple = false;
        public  ArrayProcessingCursor(Object[] array, int pos, int level) {
            this.array = array;
            this.pos = pos;
            this.level = level;
        }
    }

    private String encodeTuple(Object[] array) throws SQLException {
        StringBuilder sb = new StringBuilder();
        sb.append('(');
        if (array != null) {
            appendArrayElements(array, sb);
        }
        sb.append(')');
        return sb.toString();
    }

    /**
     * Sets the value of a {@code setObject} method. The text of an {@code InputStream} or a {@code Reader} is read as
     * {@link #setAsciiStream(int, InputStream, long)} and {@link #setCharacterStream(int, Reader, long)} read it.
     *
     * @param length length of a stream value, or {@code null} to read the stream to its end
     */
    private void setObjectValue(int parameterIndex, Object x, Long length) throws SQLException {
        if (x instanceof InputStream) {
            setParameterValue(parameterIndex, readText(parameterIndex, (InputStream) x, length));
        } else if (x instanceof Reader) {
            setParameterValue(parameterIndex, readText(parameterIndex, (Reader) x, length));
        } else {
            setParameterValue(parameterIndex, x);
        }
    }

    /**
     * Reads the text of an ASCII or Unicode stream parameter: at most {@code length} bytes, decoded as UTF-8.
     *
     * @param length number of bytes, or {@code null} to read the stream to its end
     * @return the text, or {@code null} when {@code x} is {@code null}
     */
    private String readText(int parameterIndex, InputStream x, Long length) throws SQLException {
        byte[] utf8 = readStream(parameterIndex, x, length);
        return utf8 == null ? null : new String(utf8, StandardCharsets.UTF_8);
    }

    /**
     * Reads the text of a character stream parameter: at most {@code length} characters.
     *
     * @param length number of characters, or {@code null} to read the stream to its end
     * @return the text, or {@code null} when {@code x} is {@code null}
     */
    private String readText(int parameterIndex, Reader x, Long length) throws SQLException {
        char[] chars = readStream(parameterIndex, x, length);
        return chars == null ? null : new String(chars);
    }

    /**
     * The bytes of a binary stream parameter ({@code setBinaryStream} or {@code setBlob}). {@link #encodeObject}
     * sends them as a string literal of the same bytes, see {@link JdbcUtils#convertToStringLiteral(byte[])}.
     */
    private static final class BinaryStreamValue {
        private final byte[] bytes;

        private BinaryStreamValue(byte[] bytes) {
            this.bytes = bytes;
        }
    }

    /**
     * Reads the bytes of a binary stream parameter: at most {@code length} bytes.
     *
     * @param length number of bytes, or {@code null} to read the stream to its end
     * @return the bytes, or {@code null} when {@code x} is {@code null}
     */
    private BinaryStreamValue readBinary(int parameterIndex, InputStream x, Long length) throws SQLException {
        byte[] bytes = readStream(parameterIndex, x, length);
        return bytes == null ? null : new BinaryStreamValue(bytes);
    }

    /**
     * Reads the value of {@code setBlob} with a length. JDBC requires that the stream contains exactly {@code length}
     * bytes, so a stream that has more bytes fails too.
     *
     * @return the bytes, or {@code null} when {@code x} is {@code null}
     */
    private BinaryStreamValue readLob(int parameterIndex, InputStream x, long length) throws SQLException {
        BinaryStreamValue value = readBinary(parameterIndex, x, length);
        if (value != null) {
            checkNoDataAfterLength(parameterIndex, length, inputStreamRead(x), byte[]::new);
        }
        return value;
    }

    /**
     * Reads the value of {@code setClob} and {@code setNClob} with a length. JDBC requires that the reader contains
     * exactly {@code length} characters, so a reader that has more characters fails too.
     *
     * @return the text, or {@code null} when {@code x} is {@code null}
     */
    private String readLob(int parameterIndex, Reader x, long length) throws SQLException {
        char[] chars = readStream(parameterIndex, x, length);
        if (chars == null) {
            return null;
        }
        checkNoDataAfterLength(parameterIndex, length, x::read, char[]::new);
        return new String(chars);
    }

    /**
     * Reads a part of a stream into {@code buffer}, as {@link InputStream#read(byte[], int, int)} and
     * {@link Reader#read(char[], int, int)} do.
     */
    @FunctionalInterface
    private interface StreamRead<T> {
        int read(T buffer, int offset, int max) throws IOException;
    }

    /**
     * @return maximum size of one read of the stream setters, in bytes for an {@code InputStream} and in characters
     *         for a {@code Reader}. It is also the first size of the value array when the length is unknown or larger.
     */
    int getStreamBufferSize() {
        return DEFAULT_STREAM_BUFFER_SIZE;
    }

    /**
     * Reads the bytes of a stream parameter, as {@link #readStream(int, long, StreamRead, IntFunction, BiFunction)}
     * says.
     *
     * @param length number of bytes, or {@code null} to read the stream to its end
     * @return the bytes, or {@code null} when {@code x} is {@code null}
     */
    byte[] readStream(int parameterIndex, InputStream x, Long length) throws SQLException {
        checkStreamParameterIndex(parameterIndex);
        long limit = checkStreamLength(parameterIndex, length);
        return x == null ? null : readStream(parameterIndex, limit, inputStreamRead(x), byte[]::new, Arrays::copyOf);
    }

    /**
     * Reads the characters of a character stream parameter, as
     * {@link #readStream(int, long, StreamRead, IntFunction, BiFunction)} says.
     *
     * @param length number of characters, or {@code null} to read the stream to its end
     * @return the characters, or {@code null} when {@code x} is {@code null}
     */
    char[] readStream(int parameterIndex, Reader x, Long length) throws SQLException {
        checkStreamParameterIndex(parameterIndex);
        long limit = checkStreamLength(parameterIndex, length);
        return x == null ? null : readStream(parameterIndex, limit, x::read, char[]::new, Arrays::copyOf);
    }

    /**
     * Checks the index of a stream parameter before the stream is read, so that a wrong index leaves the stream
     * unread. This class does nothing here; {@link StreamingPreparedStatementImpl} overrides it with its index check.
     */
    void checkStreamParameterIndex(int parameterIndex) throws SQLException {
    }

    /**
     * Reads an {@code InputStream} as {@link InputStream#read(byte[], int, int)} does, and returns -1 for each
     * negative count: an {@code InputStream} that returns another negative count is at its end, as for
     * {@link java.io.InputStreamReader}. A {@code Reader} that returns a count less than -1 fails.
     */
    private static StreamRead<byte[]> inputStreamRead(InputStream x) {
        return (buffer, offset, max) -> {
            int readCount = x.read(buffer, offset, max);
            return readCount < 0 ? -1 : readCount;
        };
    }

    /**
     * Reads a stream parameter into one destination array, in reads of at most the stream buffer size. The statement
     * keeps only the value, so the stream is read when the parameter is set. The stream is not closed. A length that
     * is not larger than the buffer size gives a destination of that length at the first step. Else the destination
     * starts at the buffer size and doubles, up to the length, each time it is full. A stream that ends exactly when
     * the destination is full, with no length or before its length, makes it grow once more before the end is seen.
     * A read that returns -1 ends the stream. A read that returns 0 is repeated, because a stream can return 0 before
     * its end (for example {@code AudioInputStream}, while it has only a part of a frame or when the room is less
     * than one frame). When the room is less than the buffer size (or the rest of the length), the destination grows
     * first. {@link #MAX_ZERO_READS_IN_A_ROW} reads in a row that return 0 with that full room end the stream, so that
     * a stream that returns 0 at its end cannot make the loop spin.
     *
     * @param parameterIndex index of the parameter, for the error message
     * @param length         number of bytes or characters to read, or {@link Long#MAX_VALUE} to read to the end of
     *                       the stream
     * @param source         reads a part of the stream into the destination
     * @param newArray       makes an array of a given length
     * @param copyOf         copies an array to a given length
     * @return the bytes or characters
     * @throws SQLException when the stream ends before {@code length}, a read returns more than requested, the
     *                      destination must grow above the largest array, or the stream cannot be read
     */
    private <T> T readStream(int parameterIndex, long length, StreamRead<T> source, IntFunction<T> newArray,
                             BiFunction<T, Integer, T> copyOf) throws SQLException {
        int streamBufferSize = getStreamBufferSize();
        try {
            int capacity = (int) Math.min(length, streamBufferSize);
            T destination = newArray.apply(capacity);
            int filled = 0;
            int zeroReads = 0;
            while (filled < length) {
                int maxReadSize = (int) Math.min(streamBufferSize, length - filled);
                int readSize = Math.min(maxReadSize, capacity - filled);
                int readCount = readSize == 0 ? 0 : source.read(destination, filled, readSize);
                if (readCount > readSize || readCount < -1) {
                    throw new IOException("The stream returned " + readCount + " for a read of at most " + readSize);
                }
                if (readCount > 0) {
                    filled += readCount;
                    zeroReads = 0;
                } else if (readCount < 0) {
                    break; // end of the stream
                } else if (readSize < maxReadSize) {
                    // the destination is full, or can have less room than one frame of the stream
                    capacity = grownCapacity(capacity, length, (long) filled + maxReadSize);
                    destination = copyOf.apply(destination, capacity);
                } else if (++zeroReads == MAX_ZERO_READS_IN_A_ROW) {
                    break; // a stream that returns 0 at its end
                }
            }
            if (length != Long.MAX_VALUE) {
                checkStreamEnd(parameterIndex, length, filled);
            }
            return filled == capacity ? destination : copyOf.apply(destination, filled);
        } catch (IOException | RuntimeException e) {
            throw new SQLException("Failed to read the stream of parameter " + parameterIndex,
                    ExceptionUtils.SQL_STATE_SQL_ERROR, e);
        }
    }

    /**
     * @return the next capacity of the destination array: double, at least {@code needed}, up to {@code length} and
     *         the largest array
     * @throws IOException when the largest array cannot hold {@code needed}
     */
    private static int grownCapacity(int capacity, long length, long needed) throws IOException {
        long next = Math.min(Math.min(length, Math.max(2L * capacity, needed)), MAX_STREAM_VALUE_LENGTH);
        if (next < needed) {
            throw new IOException("Cannot read more than " + MAX_STREAM_VALUE_LENGTH + " from the stream");
        }
        return (int) next;
    }

    /**
     * @param length number of bytes or characters of the stream, or {@code null} for a stream with no length
     * @return {@code length}, or {@link Long#MAX_VALUE} for a stream with no length
     * @throws SQLException when the length is negative, or larger than the largest value that the driver can read
     */
    private static long checkStreamLength(int parameterIndex, Long length) throws SQLException {
        if (length == null) {
            return Long.MAX_VALUE;
        }
        if (length < 0) {
            throw new SQLException("Stream length cannot be negative: " + length + " (parameter " + parameterIndex
                    + ")", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        if (length > MAX_STREAM_VALUE_LENGTH) {
            throw new SQLException("Stream length " + length + " is larger than " + MAX_STREAM_VALUE_LENGTH
                    + " (parameter " + parameterIndex + ")", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        return length;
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
    private static void checkStreamEnd(int parameterIndex, long length, long read) throws SQLException {
        if (read < length) {
            throw new SQLException("The stream of parameter " + parameterIndex + " ended after " + read + " of "
                    + length, ExceptionUtils.SQL_STATE_SQL_ERROR);
        }
        if (read > length) {
            throw new IllegalStateException("Read " + read + " from the stream of parameter " + parameterIndex
                    + ", more than its length " + length);
        }
    }

    /**
     * Checks that a stream has no more data after the {@code length} that was read from it. It reads one more byte or
     * character. A read that returns 0 is repeated with room for the stream buffer size, because a stream can return
     * 0 when the room is less than one frame. Then reads that return 0 are repeated, as in
     * {@link #readStream(int, long, StreamRead, IntFunction, BiFunction)}.
     *
     * @param newArray makes an array of a given length, for the reads
     * @throws SQLException when the stream has more data, or cannot be read
     */
    private <T> void checkNoDataAfterLength(int parameterIndex, long length, StreamRead<T> source,
                                            IntFunction<T> newArray) throws SQLException {
        int streamBufferSize = getStreamBufferSize();
        try {
            int readSize = 1;
            T buffer = newArray.apply(readSize);
            int zeroReads = 0;
            while (zeroReads < MAX_ZERO_READS_IN_A_ROW) {
                int readCount = source.read(buffer, 0, readSize);
                if (readCount > readSize || readCount < -1) {
                    throw new IOException("The stream returned " + readCount + " for a read of at most " + readSize);
                } else if (readCount == -1) {
                    return;
                } else if (readCount > 0) {
                    throw new SQLException("The stream of parameter " + parameterIndex + " is longer than its length "
                            + length, ExceptionUtils.SQL_STATE_SQL_ERROR);
                } else if (readSize < streamBufferSize) {
                    readSize = streamBufferSize;
                    buffer = newArray.apply(readSize);
                } else {
                    zeroReads++;
                }
            }
        } catch (IOException | RuntimeException e) {
            throw new SQLException("Failed to read the stream of parameter " + parameterIndex,
                    ExceptionUtils.SQL_STATE_SQL_ERROR, e);
        }
    }

    private static String encodeCharacterStream(InputStream stream, Long length) throws SQLException {
        return encodeCharacterStream(new InputStreamReader(stream, StandardCharsets.UTF_8), length);
    }

    private static String encodeCharacterStream(Reader reader, Long length) throws SQLException {
        if (reader == null) {
            throw new  SQLException("Source cannot be null");
        }

        StringBuilder sb = new StringBuilder();
        try {
            char[] buffer = new char[1024];
            int len;
            while ((len = reader.read(buffer)) != -1) {
                sb.append(buffer, 0, len);
            }

            reader.close();
        } catch (IOException e) {
            throw new SQLException("Error reading string from input stream", ExceptionUtils.SQL_STATE_SQL_ERROR, e);
        }

        if (length == null) {
            return "'" + SQLUtils.escapeSingleQuotes(sb.toString()) + "'";
        } else {
            return "'" + SQLUtils.escapeSingleQuotes(sb.substring(0, length.intValue())) + "'";
        }
    }

    void isValidForTargetType(Object value, int targetType) throws SQLException {
        if (value == null) {
            return; // NULL is handled in encoding and server checks if value can be NULL
        }

        Class<?> vClass = value.getClass();

        // Here we validate only specific types
        switch (targetType) {
            case Types.DATE:
                if (vClass == LocalDate.class || vClass == java.sql.Date.class) {
                    return;
                }
                break;
            case Types.TIME:
            case Types.TIME_WITH_TIMEZONE:
                if (vClass == LocalTime.class || vClass == java.sql.Time.class || vClass == LocalDateTime.class || vClass == ZonedDateTime.class) {
                    return;
                }
                break;
            case Types.TIMESTAMP:
            case Types.TIMESTAMP_WITH_TIMEZONE:
                if (vClass == Timestamp.class || vClass == LocalDateTime.class || vClass == ZonedDateTime.class || vClass == OffsetDateTime.class) {
                    return;
                }
                break;
            default:
                return;
        }

        throw new SQLException("Cannot convert value of type " + value.getClass() + " to SQL type " + JDBCType.valueOf(targetType));
    }
}
