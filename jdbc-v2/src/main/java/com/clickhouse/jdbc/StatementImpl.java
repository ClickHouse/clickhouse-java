package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.DataStreamWriter;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.data_formats.ClickHouseFormatReader;
import com.clickhouse.client.api.data_formats.JSONEachRowFormatReader;
import com.clickhouse.client.api.internal.ClientUtils;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.clickhouse.jdbc.internal.FeatureManager;
import com.clickhouse.jdbc.internal.ParsedStatement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.SocketTimeoutException;
import java.sql.*;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class StatementImpl implements Statement, JdbcV2Wrapper {
    private static final Logger LOG = LoggerFactory.getLogger(StatementImpl.class);

    // Escape sequences are only recognized outside of quoted text, so their patterns are matched at a given position
    private static final Pattern DATE_ESCAPE = Pattern.compile("\\{d '([^']*)'\\}");
    private static final Pattern TIMESTAMP_ESCAPE = Pattern.compile("\\{ts '([^']*)'\\}");
    private static final String FUNCTION_ESCAPE_PREFIX = "{fn ";
    private static final int PLAIN_BRACE = -1;

    // Attributes
    ConnectionImpl connection;
    protected int queryTimeout;
    protected boolean isPoolable = false; // Statement is not poolable by default
    private final FeatureManager featureManager;

    // State
    private volatile boolean closed;
    private final ConcurrentLinkedQueue<ResultSetImpl> resultSets; // all result sets linked to this statement
    protected ResultSetImpl currentResultSet;
    protected long currentUpdateCount = -1;
    protected List<String> batch;
    private String lastStatementSql;
    private ParsedStatement parsedStatement;
    protected volatile String lastQueryId;
    private long maxRows;
    private boolean closeOnCompletion;
    private final boolean resultSetAutoClose;
    private int maxFieldSize;
    private boolean escapeProcessingEnabled;
    private final Supplier<String> queryIdGenerator;

    private int fetchSize = 1;

    // settings local to a statement
    protected QuerySettings localSettings;

    protected Integer connectionLvlExecTimeout; // to properly reset


    public StatementImpl(ConnectionImpl connection) throws SQLException {
        this.connection = connection;
        this.queryTimeout = 0;
        this.closed = false;
        this.batch = new ArrayList<>();
        this.maxRows = 0;
        this.localSettings = QuerySettings.merge(connection.getDefaultQuerySettings(), new QuerySettings());
        this.resultSets=  new ConcurrentLinkedQueue<>();
        this.resultSetAutoClose = connection.getJdbcConfig().isSet(DriverProperties.RESULTSET_AUTO_CLOSE);
        this.escapeProcessingEnabled = true;
        this.featureManager = new FeatureManager(connection.getJdbcConfig());
        this.queryIdGenerator = connection.getJdbcConfig().getQueryIdGenerator();

        this.connectionLvlExecTimeout = connection.getDefaultQuerySettings().getMaxExecutionTime();
    }

    protected void ensureOpen() throws SQLException {
        if (closed) {
            throw new SQLException("Statement is closed", ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        }
    }

    protected boolean isEscapeProcessingEnabled() {
        return escapeProcessingEnabled;
    }

    private String parseJdbcEscapeSyntax(String sql) {
        if (escapeProcessingEnabled) {
            sql = escapedSQLToNative(sql);
        }
        return sql;
    }

    public static String escapedSQLToNative(String sql) {
        if (sql == null) {
            throw new IllegalArgumentException("SQL may not be null");
        }

        final int len = sql.length();
        final StringBuilder sb = new StringBuilder(len);
        // Position in `sb` where a dropped `{fn ` prefix started, or PLAIN_BRACE for any other open brace
        final Deque<Integer> openBraces = new ArrayDeque<>();
        final Matcher dateEscape = DATE_ESCAPE.matcher(sql);
        final Matcher timestampEscape = TIMESTAMP_ESCAPE.matcher(sql);

        int i = 0;
        while (i < len) {
            char ch = sql.charAt(i);
            if (isQuote(ch)) {
                // Quoted text (string literal or quoted identifier) is data, not syntax: copy it verbatim
                i = appendQuotedText(sb, sql, i);
            } else if (isCommentStart(sql, i)) {
                // Comments are not syntax either and may contain unbalanced quotes and braces: copy them verbatim
                i = appendComment(sb, sql, i);
            } else if (ch == '{') {
                if (lookingAt(dateEscape, i, len)) {
                    // Replace {d 'YYYY-MM-DD'} with corresponding SQL date format
                    sb.append("toDate('").append(dateEscape.group(1)).append("')");
                    i = dateEscape.end();
                } else if (lookingAt(timestampEscape, i, len)) {
                    // Replace {ts 'YYYY-MM-DD HH:mm:ss'} with corresponding SQL timestamp format
                    sb.append("timestamp('").append(timestampEscape.group(1)).append("')");
                    i = timestampEscape.end();
                } else if (sql.startsWith(FUNCTION_ESCAPE_PREFIX, i)) {
                    // Unwrap function escape syntax {fn <function>} (e.g., {fn UCASE(name)}): the prefix is dropped
                    // here and the matching closing brace is dropped when it is reached
                    openBraces.push(sb.length());
                    i += FUNCTION_ESCAPE_PREFIX.length();
                } else {
                    // Not an escape sequence (e.g. a map literal or a {name:Type} query parameter)
                    openBraces.push(PLAIN_BRACE);
                    sb.append(ch);
                    i++;
                }
            } else if (ch == '}') {
                if (openBraces.isEmpty() || openBraces.pop() == PLAIN_BRACE) {
                    sb.append(ch);
                }
                i++;
            } else {
                sb.append(ch);
                i++;
            }
        }

        // Restore the prefix of any function escape that was never closed - such text is left as it was written.
        // Positions are in descending order, so earlier insertions do not shift later ones.
        for (Integer position : openBraces) {
            if (position != PLAIN_BRACE) {
                sb.insert(position, FUNCTION_ESCAPE_PREFIX);
            }
        }

        // Handle outer escape syntax
        //sql = sql.replaceAll("\\{escape '([^']*)'\\}", "'$1'");

        // Note: do not remove new lines because they may be used to delimit comments
        // Add more replacements as needed for other JDBC escape sequences

        return sb.toString();
    }

    private static boolean isQuote(char ch) {
        return ch == '\'' || ch == '"' || ch == '`';
    }

    private static boolean isCommentStart(String sql, int index) {
        char ch = sql.charAt(index);
        return ch == '#' || (ch == '-' && sql.startsWith("--", index)) || (ch == '/' && sql.startsWith("/*", index));
    }

    private static boolean lookingAt(Matcher matcher, int index, int end) {
        matcher.region(index, end);
        return matcher.lookingAt();
    }

    /**
     * Appends the comment starting at {@code start} to {@code sb} without any modification.
     *
     * @param sb    target buffer
     * @param sql   statement text
     * @param start index of the first character of the comment
     * @return index right after the comment, or the end of the statement when a block comment is not closed
     */
    private static int appendComment(StringBuilder sb, String sql, int start) {
        final int len = sql.length();
        int end;
        if (sql.charAt(start) == '/') { // block comment
            end = sql.indexOf("*/", start + 2);
            end = end < 0 ? len : end + 2;
        } else { // line comment - the new line itself is not part of it
            end = sql.indexOf('\n', start);
            end = end < 0 ? len : end;
        }

        sb.append(sql, start, end);
        return end;
    }

    /**
     * Appends the quoted text starting at {@code start} to {@code sb} without any modification.
     *
     * @param sb   target buffer
     * @param sql  statement text
     * @param start index of the opening quote
     * @return index right after the closing quote, or the end of the statement when the quote is not closed
     */
    private static int appendQuotedText(StringBuilder sb, String sql, int start) {
        final int len = sql.length();
        final char quote = sql.charAt(start);
        sb.append(quote);

        int i = start + 1;
        while (i < len) {
            char ch = sql.charAt(i);
            if (ch == '\\' && i + 1 < len) { // a backslash escapes the next character
                sb.append(ch).append(sql.charAt(i + 1));
                i += 2;
            } else if (ch == quote) {
                sb.append(ch);
                i++;
                if (i < len && sql.charAt(i) == quote) { // a doubled quote is an escaped quote
                    sb.append(quote);
                    i++;
                } else {
                    break;
                }
            } else {
                sb.append(ch);
                i++;
            }
        }

        return i;
    }

    protected String getLastStatementSql() {
        return lastStatementSql;
    }

    @Override
    public ResultSet executeQuery(String sql) throws SQLException {
        ensureOpen();
        currentUpdateCount = -1;
        currentResultSet = executeQueryImpl(sql, localSettings);
        if (currentResultSet == null) {
            throw new SQLException("executeQuery() requires a ResultSet; use execute() for statements that do not produce one.",
                    ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        return currentResultSet;
    }

    private void closeCurrentResultSet() {
        if (currentResultSet != null) {
            // Closing request blindly assuming that user do not care about it anymore (DDL request for example)
            try {
                currentResultSet.close();
            } catch (Exception e) {
                LOG.debug("Failed to close previous result set", e);
            } finally {
                currentResultSet = null; // no need to remember we have closed it already
            }
        }
    }

    /**
     * Sets last queryId and returns actual query Id
     * Accepts null
     * @param queryId
     * @return
     */
    protected String setLastQueryID(String queryId) {
        if (queryId == null) {
            queryId = queryIdGenerator == null ? UUID.randomUUID().toString() : queryIdGenerator.get();
        }
        lastQueryId = queryId;
        return queryId;
    }

    protected ResultSetImpl executeQueryImpl(String sql, QuerySettings settings) throws SQLException {
        ensureOpen();
        String nativeSql = parseJdbcEscapeSyntax(sql);
        return executeQueryInternal(nativeSql, settings,
                mergedSettings -> connection.getClient().query(nativeSql, mergedSettings));
    }

    protected ResultSetImpl executeQueryStreamImpl(String sqlTemplate, DataStreamWriter writer, QuerySettings settings) throws SQLException {
        return executeQueryInternal(sqlTemplate, settings,
                mergedSettings -> connection.getClient().queryStream(sqlTemplate, writer, mergedSettings));
    }

    private interface QueryFutureSupplier {
        CompletableFuture<QueryResponse> execute(QuerySettings mergedSettings) throws SQLException;
    }

    private ResultSetImpl executeQueryInternal(String sqlForState, QuerySettings settings,
                                               QueryFutureSupplier queryExecutor) throws SQLException {
        ensureOpen();

        // Closing before trying to do next request. Otherwise, deadlock because previous connection will not be
        // release before this one completes.
        if (resultSetAutoClose) {
            closeCurrentResultSet();
            // There is a feature `closeOnComplete` that dictates closing the statement when all
            // result sets are closed. Call to `closeCurrentResultSet` will trigger this statement
            // closure. But it should not happen because this was introduces instead of spec and will be removed in the future.
            // So we need to make this statement open again because we're going to create a new result set.
            this.closed = false;
        }

        QuerySettings mergedSettings = QuerySettings.merge(settings, new QuerySettings());
        mergedSettings.setQueryId(setLastQueryID(mergedSettings.getQueryId()));
        QueryResponse response = null;
        CompletableFuture<QueryResponse> future = null;
        try {
            lastStatementSql = sqlForState;
            future = queryExecutor.execute(mergedSettings);
            if (queryTimeout == 0) {
                response = future.get();
            } else {
                response = future.get(queryTimeout, TimeUnit.SECONDS);
            }

            ClickHouseFormatReader reader;
            ClickHouseFormat format = response.getFormat();
            if (format == ClickHouseFormat.JSONEachRow) {
                if (connection.getJsonParserFactory() == null) {
                    throw new SQLException("Response is in JSONEachRow format, but " +
                            DriverProperties.JSON_PARSER_FACTORY.getKey() + " is not configured. Set " +
                            DriverProperties.JSON_PARSER_FACTORY.getKey() + " to a JsonParserFactory implementation.",
                            ExceptionUtils.SQL_STATE_CLIENT_ERROR);
                }
                reader = new JSONEachRowFormatReader(connection.getJsonParserFactory().createJsonParser(response.getInputStream()));
            } else if (format != null && !format.isText()) {
                reader = connection.getClient().newBinaryFormatReader(response);
            } else {
                String formatStr = format != null ? format.name() : "unknown";
                throw new SQLException("Only RowBinaryWithNameAndTypes and JSONEachRow are supported for output format, but received format '"
                        + formatStr + "'. Please check your query or 'format' property configuration.",
                        ExceptionUtils.SQL_STATE_CLIENT_ERROR);
            }

            if (reader.getSchema() == null) {
                long writtenRows = 0L;
                try {
                    writtenRows = response.getWrittenRows();
                } catch (Exception e) {
                    // ignore: the written-rows count stays 0
                }
                this.currentUpdateCount = (int) Math.min(writtenRows, Integer.MAX_VALUE);
                try {
                    reader.close();
                } catch (Exception closeEx) {
                    LOG.debug("Failed to close reader when schema is null", closeEx);
                } finally {
                    try {
                        response.close();
                    } catch (Exception closeRespEx) {
                        LOG.debug("Failed to close response when schema is null", closeRespEx);
                    }
                }
                onResultSetClosed(null);
                return null;
            }
            return new ResultSetImpl(this, response, reader, this::handleSocketTimeoutException);
        } catch (Exception e) {
            if (response != null) {
                try {
                    response.close();
                } catch (Exception ex) {
                    LOG.debug("Failed to close response after exception", ex);
                }
            }
            if (response == null && isTimeoutOrInterrupted(e)) {
                // Timed out (or interrupted) while the request is still in flight: the future
                // completes later in the background, and its response must be closed then or
                // the pooled connection leaks (#3540).
                closeResponseOnTimeout(future);
                restoreInterruptFlag(e);
            }
            handleSocketTimeoutException(e);
            onResultSetClosed(null);
            throwOnExecutionTimeout(e, mergedSettings.getQueryId());
            throw ExceptionUtils.toSqlState(e);
        }
    }

    protected void handleSocketTimeoutException(Exception e) {
        if (e.getCause() instanceof SocketTimeoutException || e instanceof SocketTimeoutException) {
            this.connection.onNetworkTimeout();
        }
    }

    /**
     * Whether the exception (or its cause) is a timed-get {@link TimeoutException} or an
     * {@link InterruptedException} from {@code future.get(queryTimeout, TimeUnit.SECONDS)}.
     * In both cases the underlying request may still be running in the background.
     */
    static boolean isTimeoutOrInterrupted(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof TimeoutException || t instanceof InterruptedException) {
                return true;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }

    /**
     * Restores the interrupt flag when the timed wait was interrupted, so callers can still
     * observe that the current thread was interrupted. No-op otherwise.
     */
    static void restoreInterruptFlag(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
                return;
            }
            if (t.getCause() == t) {
                break;
            }
        }
    }

    /**
     * Closes a response that arrives after a query timeout / interruption (#3540). The future
     * is still running in the background; when it completes normally later, its response is
     * closed so the pooled connection goes back to the pool instead of leaking. Close errors
     * are swallowed (logged at debug). This does not stop the server-side query.
     *
     * @param future the dropped future, may be {@code null} if it was never created
     */
    static <T extends AutoCloseable> void closeResponseOnTimeout(CompletableFuture<T> future) {
        if (future == null) {
            return;
        }
        future.whenComplete((response, error) -> {
            if (response != null) {
                closeQuietly(response);
            }
        });
    }

    static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ex) {
            LOG.debug("Failed to close response", ex);
        }
    }

    /**
     * Closes a response whose body was never opened, propagating any close failure.
     * On the update paths the response body is never read ({@code getInputStream()} is not
     * called), so {@code TransportResponse.close()} rethrowing
     * {@link org.apache.hc.core5.http.ConnectionClosedException} when no data stream was
     * created is the only signal that the query failed after the response started. Swallowing
     * it here would report the update as successful, so the failure must reach the caller
     * (wrapped in {@link SQLTimeoutException} handling / {@code ExceptionUtils.toSqlState}
     * by the surrounding {@code catch} in the update methods, exactly as the previous
     * try-with-resources close did). Only for responses whose body was never consumed;
     * {@link #closeQuietly} remains right where the body was read or the outcome is already
     * determined (e.g. late close after a timeout).
     */
    static void closeAndPropagateFailure(AutoCloseable closeable) throws Exception {
        if (closeable != null) {
            closeable.close();
        }
    }

    protected void throwOnExecutionTimeout(Exception e, String queryId) throws SQLTimeoutException {
        boolean shouldThrow = e instanceof TimeoutException || e.getCause() instanceof TimeoutException;
        ServerException se = e instanceof ServerException ? (ServerException) e : e.getCause() instanceof ServerException ? (ServerException) e.getCause() : null;
        if (se != null && se.getCode() == ServerException.EXECUTION_TIMEOUT) {
            shouldThrow = true;
        }

        if (shouldThrow) {
            throw new SQLTimeoutException("Query execution time exceeded limit (queryId=" + queryId + ")", e);
        }
    }

    @Override
    public int executeUpdate(String sql) throws SQLException {
        ensureOpen();
        return (int)executeLargeUpdate(sql);
    }

    protected long executeUpdateImpl(String sql, QuerySettings settings) throws SQLException {
        ensureOpen();

        // Closing before trying to do next request. Otherwise, deadlock because previous connection will not be
        // release before this one completes.
        if (resultSetAutoClose) {
            closeCurrentResultSet();
        }

        QuerySettings mergedSettings = QuerySettings.merge(connection.getDefaultQuerySettings(), settings);
        mergedSettings.setQueryId(setLastQueryID(mergedSettings.getQueryId()));
        lastStatementSql = parseJdbcEscapeSyntax(sql);
        int updateCount = 0;
        CompletableFuture<QueryResponse> future = null;
        try {
            future = connection.getClient().query(lastStatementSql, mergedSettings);
            QueryResponse response = queryTimeout == 0 ? future.get()
                    : future.get(queryTimeout, TimeUnit.SECONDS);
            try {
                updateCount = Math.max(0, (int) response.getWrittenRows()); // when statement alters schema no result rows returned.
                lastQueryId = response.getQueryId();
            } finally {
                closeAndPropagateFailure(response);
            }
        } catch (Exception e) {
            if (isTimeoutOrInterrupted(e)) {
                closeResponseOnTimeout(future);
                restoreInterruptFlag(e);
            }
            handleSocketTimeoutException(e);
            throwOnExecutionTimeout(e, mergedSettings.getQueryId());
            throw ExceptionUtils.toSqlState(e);
        }

        return updateCount;
    }

    protected long executeUpdateStreamImpl(String sqlTemplate, DataStreamWriter writer, QuerySettings settings) throws SQLException {
        ensureOpen();

        if (resultSetAutoClose) {
            closeCurrentResultSet();
        }

        QuerySettings mergedSettings = QuerySettings.merge(connection.getDefaultQuerySettings(), settings);
        mergedSettings.setQueryId(setLastQueryID(mergedSettings.getQueryId()));
        lastStatementSql = sqlTemplate;
        long updateCount = 0;
        CompletableFuture<QueryResponse> future = null;
        try {
            future = connection.getClient().queryStream(lastStatementSql, writer, mergedSettings);
            QueryResponse response = queryTimeout == 0 ? future.get()
                    : future.get(queryTimeout, TimeUnit.SECONDS);
            try {
                updateCount = Math.max(0L, response.getWrittenRows());
                lastQueryId = response.getQueryId();
            } finally {
                closeAndPropagateFailure(response);
            }
        } catch (Exception e) {
            if (isTimeoutOrInterrupted(e)) {
                closeResponseOnTimeout(future);
                restoreInterruptFlag(e);
            }
            handleSocketTimeoutException(e);
            throwOnExecutionTimeout(e, mergedSettings.getQueryId());
            throw ExceptionUtils.toSqlState(e);
        }

        return updateCount;
    }

    private void postUpdateActions() throws SQLException {
        if (parsedStatement.getUseDatabase() != null) {
            this.localSettings.setDatabase(parsedStatement.getUseDatabase());
        }

        if (parsedStatement.getRoles() != null) {
            this.connection.getClient().setDBRoles(parsedStatement.getRoles());
            this.localSettings.setDBRoles(parsedStatement.getRoles());
        }
    }

    @Override
    public void close() throws SQLException {
        closed = true;
        closeCurrentResultSet();
        for (ResultSetImpl resultSet : resultSets) {
            if (resultSet != null &&  !resultSet.isClosed()) {
                try {
                    resultSet.close();
                } catch (Exception e) {
                    LOG.debug("Failed to close result set", e);
                }
            }
        }
    }

    @Override
    public int getMaxFieldSize() throws SQLException {
        ensureOpen();
        return this.maxFieldSize;
    }

    @Override
    public void setMaxFieldSize(int max) throws SQLException {
        ensureOpen();
        if (max < 0) {
            throw new SQLException("max should be a  positive integer.");
        }
        this.maxFieldSize = max;
    }

    @Override
    public int getMaxRows() throws SQLException {
        ensureOpen();
        return (int) getLargeMaxRows(); // skip overflow check.
    }

    @Override
    public void setMaxRows(int max) throws SQLException {
        setLargeMaxRows(max);
    }

    @Override
    public void setEscapeProcessing(boolean enable) throws SQLException {
        ensureOpen();
        this.escapeProcessingEnabled = enable;
    }

    @Override
    public int getQueryTimeout() throws SQLException {
        ensureOpen();
        return queryTimeout;
    }

    @Override
    public void setQueryTimeout(int seconds) throws SQLException {
        ensureOpen();
        if (seconds < 0) {
            throw new SQLException("Timeout should be >= 0 but " + seconds + " was passed");
        }

        if (seconds > 0) {
            boolean isAsyncEnabled;
            try {
                isAsyncEnabled = Boolean.parseBoolean(
                        getConnection().getClient().getConfiguration().getOrDefault(ClientConfigProperties.ASYNC_OPERATIONS.getKey(),
                        ClientConfigProperties.ASYNC_OPERATIONS.getDefaultValue()));
            } catch (Exception e) {
                LOG.warn("Failed to read client configuration " + ClientConfigProperties.ASYNC_OPERATIONS.getKey(), e);
                isAsyncEnabled = false;
            }

            if (!isAsyncEnabled) {
                // `max_execution_time` is only option when not async operations enabled
                getLocalSettings().setMaxExecutionTime(seconds);
            }
        } else if (connectionLvlExecTimeout != null) {
            getLocalSettings().setMaxExecutionTime(connectionLvlExecTimeout);
        } else {
            getLocalSettings().resetOption(ClientConfigProperties.serverSetting(ServerSettings.MAX_EXECUTION_TIME));
        }
        queryTimeout = seconds;
    }

    @Override
    public void cancel() throws SQLException {
        if (closed) {
            return;
        }

        // KILL QUERY must not run inside the same session as the query being canceled otherwise it will
        // cause "Session is locked by a concurrent client" (SESSION_IS_LOCKED) error.
        QuerySettings cancelSettings = QuerySettings.merge(getLocalSettings(), new QuerySettings()).clearSession();
        final String queryId = lastQueryId;
        try (QueryResponse response = connection.getClient().query(String.format("KILL QUERY%sWHERE query_id = '%s'",
                connection.onCluster ? " ON CLUSTER " + SQLUtils.enquoteIdentifier(connection.cluster, true) + ' ' : ' ',
                queryId), cancelSettings).get()){
            // nothing to read: the query is cancelled
        } catch (Exception e) {
            ServerException se = ClientUtils.findCause(e, ServerException.class);
            if (se != null && se.getCode() == ServerException.NOTHING_TO_KILL) {
                // The query is not running (it is finished or not started yet). A server with `kill_throw_if_noop`
                // enabled (the default since 26.11) reports this as an error, but there is nothing to cancel.
                LOG.debug("Query was not killed because it is not running");
                return;
            }
            throw new SQLException(e);
        }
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
    public void setCursorName(String name) throws SQLException {
        featureManager.unsupportedFeatureThrow("setCursorName(String)", true);
        ensureOpen();
    }

    @Override
    public boolean execute(String sql) throws SQLException {
        ensureOpen();
        parsedStatement = connection.getSqlParser().parsedStatement(sql);
        currentUpdateCount = -1;
        if (parsedStatement.isHasResultSet()) {
            currentResultSet = executeQueryImpl(sql, localSettings);
            return currentResultSet != null;
        } else {
            currentUpdateCount = executeUpdateImpl(sql, localSettings);
            postUpdateActions();
            return false;
        }
    }

    @Override
    public ResultSet getResultSet() throws SQLException {
        ensureOpen();

        return currentResultSet;
    }

    @Override
    public int getUpdateCount() throws SQLException {
        ensureOpen();
        return (int) getLargeUpdateCount();
    }

    @Override
    public boolean getMoreResults() throws SQLException {
        ensureOpen();
        return getMoreResults(Statement.CLOSE_CURRENT_RESULT);
    }

    @Override
    public void setFetchDirection(int direction) throws SQLException {
        ensureOpen();
        if (direction != ResultSet.FETCH_FORWARD && direction != ResultSet.FETCH_REVERSE && direction != ResultSet.FETCH_UNKNOWN) {
            throw new SQLException("Invalid fetch direction: " + direction + ". Should be one of ResultSet.FETCH_FORWARD, ResultSet.FETCH_REVERSE, or ResultSet.FETCH_UNKNOWN");
        }
    }

    @Override
    public int getFetchDirection() throws SQLException {
        ensureOpen();
        return ResultSet.FETCH_FORWARD;
    }

    @Override
    public void setFetchSize(int rows) throws SQLException {
        ensureOpen();
        if (rows < 0) {
            throw new SQLException("rows should be greater or equal to 0.");
        }
        this.fetchSize = rows;
    }

    @Override
    public int getFetchSize() throws SQLException {
        ensureOpen();
        return fetchSize;
    }

    @Override
    public int getResultSetConcurrency() throws SQLException {
        ensureOpen();
        return ResultSet.CONCUR_READ_ONLY;
    }

    @Override
    public int getResultSetType() throws SQLException {
        ensureOpen();
        return ResultSet.TYPE_FORWARD_ONLY;
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        ensureOpen();
        batch.add(sql);
    }

    @Override
    public void clearBatch() throws SQLException {
        ensureOpen();
        batch.clear();
    }

    @Override
    public int[] executeBatch() throws SQLException {
        return executeBatchImpl().stream().mapToInt(i -> i).toArray();
    }

    private List<Integer> executeBatchImpl() throws SQLException {
        ensureOpen();
        List<Integer> results = new ArrayList<>();
        for (String sql : batch) {
            results.add(executeUpdate(sql));
        }
        clearBatch();
        return results;
    }

    @Override
    public ConnectionImpl getConnection() throws SQLException {
        return connection;
    }

    /**
     * Returns instance of local settings. Can be used to override settings.
     *
     * @return QuerySettings that is used as base for each request.
     */
    public QuerySettings getLocalSettings() {
        return localSettings;
    }

    @Override
    public boolean getMoreResults(int current) throws SQLException {
        // This method designed to iterate over multiple resultsets after "execute(sql)" method is called
        // But we have at most only one always
        // Then we should close any existing and return false to indicate that no more result are present

        if (currentResultSet != null && current != Statement.KEEP_CURRENT_RESULT) {
            currentResultSet.close();
        }

        currentResultSet = null;
        currentUpdateCount = -1;
        return false; // false indicates that no more results (or it is an update count)
    }

//    @Override -- because doesn't exist in Java 8
    public String enquoteLiteral(String val) throws SQLException {
        return SQLUtils.enquoteLiteral(val);
    }

//    @Override -- because doesn't exist in Java 8
    public String enquoteIdentifier(String identifier, boolean alwaysQuote) throws SQLException {
        return SQLUtils.enquoteIdentifier(identifier, alwaysQuote);
    }

//    @Override -- because doesn't exist in Java 8
    public boolean isSimpleIdentifier(String identifier) throws SQLException {
        return SQLUtils.isSimpleIdentifier(identifier);
    }

//    @Override -- because doesn't exist in Java 8
    public String enquoteNCharLiteral(String val) throws SQLException {
        if (val == null) {
            throw new NullPointerException();
        }
        return "N" + SQLUtils.enquoteLiteral(val);
    }

    @Override
    public ResultSet getGeneratedKeys() throws SQLException {
        // TODO: return empty result set or throw exception
        return null;
    }

    @Override
    public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        featureManager.unsupportedFeatureThrow("executeUpdate(String, int)", autoGeneratedKeys != Statement.NO_GENERATED_KEYS);
        return executeUpdate(sql);
    }

    @Override
    public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
        featureManager.unsupportedFeatureThrow("executeUpdate(String, int[])");
        return executeUpdate(sql);
    }

    @Override
    public int executeUpdate(String sql, String[] columnNames) throws SQLException {
        featureManager.unsupportedFeatureThrow("executeUpdate(String, String[])");
        return executeUpdate(sql);
    }

    @Override
    public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
        featureManager.unsupportedFeatureThrow("execute(String, int)", autoGeneratedKeys != Statement.NO_GENERATED_KEYS);
        return execute(sql);
    }

    @Override
    public boolean execute(String sql, int[] columnIndexes) throws SQLException {
        featureManager.unsupportedFeatureThrow("execute(String, int[])");
        return execute(sql);
    }

    @Override
    public boolean execute(String sql, String[] columnNames) throws SQLException {
        featureManager.unsupportedFeatureThrow("execute(String, String[])");
        return execute(sql);
    }

    @Override
    public int getResultSetHoldability() throws SQLException {
        return ResultSet.HOLD_CURSORS_OVER_COMMIT; // we do not have transactions and result must be closed by app.
    }

    @Override
    public boolean isClosed() throws SQLException {
        return closed;
    }

    @Override
    public void setPoolable(boolean poolable) throws SQLException {
        ensureOpen();
        this.isPoolable = poolable;
    }

    @Override
    public boolean isPoolable() throws SQLException {
        return isPoolable;
    }

    @Override
    public void closeOnCompletion() throws SQLException {
        ensureOpen();
        this.closeOnCompletion = true;
    }

    // called each time query is complete or result set is closed
    public void onResultSetClosed(ResultSetImpl resultSet) throws SQLException {
        if (resultSet != null) {
            this.resultSets.remove(resultSet);
        }

        if (this.closeOnCompletion) {
            if ((resultSets.isEmpty()) && (currentResultSet == null || currentResultSet.isClosed())) {
                // last result set is closed.
                this.closed = true;
            }
        }
    }

    @Override
    public boolean isCloseOnCompletion() throws SQLException {
        return this.closeOnCompletion;
    }

    @Override
    public long getLargeUpdateCount() throws SQLException {
        ensureOpen();
        return currentUpdateCount;
    }

    @Override
    public void setLargeMaxRows(long max) throws SQLException {
        ensureOpen();
        maxRows = max;

        if (connection.getJdbcConfig().isFlagSet(DriverProperties.USE_MAX_RESULT_ROWS)) {
            // This method override user set overflow mode on purpose:
            // 1. Spec clearly states that after calling this method with a limit > 0 all rows over limit are dropped.
            // 2. Calling this method should not cause throwing exception for future queries what only `break` can guarantee
            // 3. If user wants different behavior then they are can use connection properties.
            if (max > 0) {
                localSettings.setOption(ClientConfigProperties.serverSetting(ServerSettings.MAX_RESULT_ROWS), maxRows);
                localSettings.setOption(ClientConfigProperties.serverSetting(ServerSettings.RESULT_OVERFLOW_MODE),
                        ServerSettings.RESULT_OVERFLOW_MODE_BREAK);
            } else {
                // overriding potential client settings (set thru connection setup)
                // there is no no limit value so we use very large limit.
                localSettings.setOption(ClientConfigProperties.serverSetting(ServerSettings.MAX_RESULT_ROWS), Long.MAX_VALUE);
                localSettings.setOption(ClientConfigProperties.serverSetting(ServerSettings.RESULT_OVERFLOW_MODE),
                        ServerSettings.RESULT_OVERFLOW_MODE_BREAK);
            }
        }
    }

    @Override
    public long getLargeMaxRows() throws SQLException {
        ensureOpen();
        return this.maxRows;
    }

    @Override
    public long[] executeLargeBatch() throws SQLException {
        return executeBatchImpl().stream().mapToLong(Integer::longValue).toArray();
    }

    @Override
    public long executeLargeUpdate(String sql) throws SQLException {
        parsedStatement = connection.getSqlParser().parsedStatement(sql);
        long updateCount = executeUpdateImpl(sql, localSettings);
        postUpdateActions();
        return updateCount;
    }

    @Override
    public long executeLargeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
        featureManager.unsupportedFeatureThrow("executeLargeUpdate(String, int)", autoGeneratedKeys != Statement.NO_GENERATED_KEYS);
        return executeLargeUpdate(sql);
    }

    @Override
    public long executeLargeUpdate(String sql, int[] columnIndexes) throws SQLException {
        featureManager.unsupportedFeatureThrow("executeLargeUpdate(String, int[])");
        return executeLargeUpdate(sql);
    }

    @Override
    public long executeLargeUpdate(String sql, String[] columnNames) throws SQLException {
        featureManager.unsupportedFeatureThrow("executeLargeUpdate(String, String[])");
        return executeLargeUpdate(sql);
    }

    /**
     * Return query ID of last executed statement. It is not guaranteed when statements is used concurrently.
     * @return query ID
     */
    public String getLastQueryId() {
        return lastQueryId;
    }
}
