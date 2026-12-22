package com.clickhouse.jdbc;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.data_formats.JsonParserFactory;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.observability.MetricsRecorder;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.clickhouse.jdbc.internal.FeatureManager;
import com.clickhouse.jdbc.internal.JdbcConfiguration;
import com.clickhouse.jdbc.internal.ParsedPreparedStatement;
import com.clickhouse.jdbc.internal.SqlParserFacade;
import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlStatement;
import com.clickhouse.jdbc.metadata.DatabaseMetaDataImpl;
import com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.time.Duration;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Executor;

public class ConnectionImpl implements Connection, JdbcV2Wrapper {
    private static final Logger LOG = LoggerFactory.getLogger(ConnectionImpl.class);

    protected final String url;
    private final Client client; // this member is private to force using getClient()
    protected final JdbcConfiguration config;

    private boolean closed = false;
    protected final boolean onCluster;
    protected final String cluster;
    private String catalog;
    private String schema;
    private String appName;
    private QuerySettings defaultQuerySettings;
    private boolean readOnly;
    private int holdability;

    private final DatabaseMetaDataImpl metadata;
    protected final Calendar defaultCalendar;

    private final SqlParserFacade sqlParser;

    private Executor networkTimeoutExecutor;

    private final FeatureManager featureManager;
    private volatile ImmutableMap<String, Class<?>> typeMap;

    private final JsonParserFactory jsonParserFactory;

    public ConnectionImpl(String url, Properties info) throws SQLException {
        try {
            this.url = url;//Raw URL
            this.config = new JdbcConfiguration(url, info);
            final String tmpClusterName = config.getDriverProperty(DriverProperties.CLUSTER_NAME.getKey(), DriverProperties.CLUSTER_NAME.getDefaultValue());
            this.cluster = tmpClusterName == null ? null : tmpClusterName.trim();
            this.onCluster = this.cluster != null && !this.cluster.isEmpty();
            this.appName = "";
            this.readOnly = false;
            this.holdability = ResultSet.HOLD_CURSORS_OVER_COMMIT;

            Map<String, String> clientProperties = config.getClientProperties();
            if (clientProperties.get(ClientConfigProperties.CLIENT_NAME.getKey()) != null) {
                this.appName = clientProperties.get(ClientConfigProperties.CLIENT_NAME.getKey()).trim();
            } else if (clientProperties.get(ClientConfigProperties.PRODUCT_NAME.getKey()) != null) {
                // Backward compatibility for old property
                this.appName = clientProperties.get(ClientConfigProperties.PRODUCT_NAME.getKey()).trim();
            }

            Client.Builder clientBuilder = this.config.applyClientProperties(new Client.Builder())
                    .setClientName(this.config.buildClientName(this.appName));
            final String metricsRecorderName = config.getDriverProperty(DriverProperties.METRICS_RECORDER.getKey(), null);
            if (metricsRecorderName != null) {
                clientBuilder.setMetricsRecorder(instantiateUserClass(metricsRecorderName, MetricsRecorder.class,
                        DriverProperties.METRICS_RECORDER.getKey()));
            }
            this.client = clientBuilder.build();
            String serverTimezone = this.client.getServerTimeZone();
            if (serverTimezone == null) {
                // we cannot operate without timezone
                this.client.loadServerInfo();
            }
            this.schema = client.getDefaultDatabase();
            this.defaultQuerySettings = new QuerySettings();

            String defaultQuerySettingsProp = config.getDriverProperty(DriverProperties.DEFAULT_QUERY_SETTINGS.getKey(), null);
            if (defaultQuerySettingsProp != null) {
                ClientConfigProperties.toKeyValuePairs(defaultQuerySettingsProp)
                        .forEach((k, v) -> this.defaultQuerySettings.serverSetting(k, v));
            }
            Map<String, String> clientProps = config.getClientProperties();
            for (Map.Entry<String, String> entry : clientProps.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    if (entry.getKey().startsWith(ClientConfigProperties.SERVER_SETTING_PREFIX)) {
                        this.defaultQuerySettings.setOption(entry.getKey(), entry.getValue());
                    }
                }
            }

            this.metadata = new DatabaseMetaDataImpl(this, false, url);
            this.defaultCalendar = Calendar.getInstance();


            this.sqlParser = SqlParserFacade.getParser(config.getDriverProperty(DriverProperties.SQL_PARSER.getKey(),
                    DriverProperties.SQL_PARSER.getDefaultValue()), config);
            this.featureManager = new FeatureManager(this.config);
            this.typeMap = ImmutableMap.<String, Class<?>>builder().putAll(this.config.getTypeMap()).buildKeepingLast();

            final String jsonParserFactoryName = config.getDriverProperty(DriverProperties.JSON_PARSER_FACTORY.getKey(), null);
            this.jsonParserFactory = jsonParserFactoryName == null ? null
                    : instantiateUserClass(jsonParserFactoryName, JsonParserFactory.class,
                            DriverProperties.JSON_PARSER_FACTORY.getKey());
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("Failed to create connection", ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION, e);
        }
    }

    /**
     * Creates the instance of a class a connection property names - a JSON parser factory, a metrics
     * recorder. The class is expected to have a public no-argument constructor, so every property that
     * names one reports the same failures in the same way.
     */
    private <T> T instantiateUserClass(String className, Class<T> type, String propertyKey) throws SQLException {
        if (className == null || className.trim().isEmpty()) {
            throw new SQLException("Value of '" + propertyKey + "' is empty string but should be a FQN of a class " +
                    "implementing " + type.getName() + ".");
        }
        try {
            Class<?> userClass = loadUserClass(className);
            if (!type.isAssignableFrom(userClass)) {
                throw new SQLException("Class '" + className + "' should implement " + type.getName());
            }

            return type.cast(userClass.getDeclaredConstructor().newInstance());
        } catch (ClassNotFoundException e) {
            throw new SQLException("Class '" + className + "' (implementing " + type.getName() + ") not found. Check " +
                    propertyKey + " property", e);
        } catch (InvocationTargetException | InstantiationException | IllegalAccessException |
                 NoSuchMethodException e) {
            throw new SQLException("Failed to instantiate '" + className + "'. Check class implementation.", e);
        }
    }

    /**
     * Resolves a user-supplied class name. JDBC drivers are commonly deployed in a
     * parent class loader (e.g. servlet container {@code lib/}) while caller-supplied classes
     * live in the application class loader, so the thread context class loader is tried first
     * and the driver's own class loader is used as a fallback.
     */
    private Class<?> loadUserClass(String className) throws ClassNotFoundException {
        ClassNotFoundException firstFailure = null;
        ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
        if (contextClassLoader != null) {
            try {
                return contextClassLoader.loadClass(className);
            } catch (ClassNotFoundException e) {
                firstFailure = e;
            }
        }
        try {
            return this.getClass().getClassLoader().loadClass(className);
        } catch (ClassNotFoundException e) {
            if (firstFailure != null) {
                e.addSuppressed(firstFailure);
            }
            throw e;
        }
    }

    public JsonParserFactory getJsonParserFactory() {
        return jsonParserFactory;
    }

    public SqlParserFacade getSqlParser() {
        return sqlParser;
    }

    public QuerySettings getDefaultQuerySettings() {
        return defaultQuerySettings;
    }

    public void setDefaultQuerySettings(QuerySettings settings) {
        this.defaultQuerySettings = settings;
    }

    public Calendar getDefaultCalendar() {
        return defaultCalendar;
    }

    public String getServerVersion() throws SQLException {
        GenericRecord result = client.queryAll("SELECT version() as server_version").stream()
                .findFirst().orElseThrow(() -> new SQLException("Failed to retrieve server version.", ExceptionUtils.SQL_STATE_CLIENT_ERROR));

        return result.getString("server_version");
    }

    /**
     * Returns configuration for current connection. Changes made to the instance of configuration may have side effects.
     * Application should avoid making changes to this object until it is documented.
     * @return - reference to internal instance of JdbcConfiguration
     */
    public JdbcConfiguration getJdbcConfig() {
        return this.config;
    }

    @Override
    public Statement createStatement() throws SQLException {
        ensureOpen();
        return createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY, ResultSet.CLOSE_CURSORS_AT_COMMIT);
    }

    @Override
    public PreparedStatement prepareStatement(String sql) throws SQLException {
        ensureOpen();
        return prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY, ResultSet.CLOSE_CURSORS_AT_COMMIT);
    }

    @Override
    public CallableStatement prepareCall(String sql) throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("prepareCall(String sql)");
        return null;
    }

    @Override
    public String nativeSQL(String sql) throws SQLException {
        ensureOpen();
        // Currently it replaces escaped functions with real ones.
        return StatementImpl.escapedSQLToNative(sql);
    }

    @Override
    public void setAutoCommit(boolean autoCommit) throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("setAutoCommit(false)", !autoCommit);
    }

    @Override
    public boolean getAutoCommit() throws SQLException {
        ensureOpen();
        return true;
    }

    @Override
    public void commit() throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("commit()");
    }

    @Override
    public void rollback() throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("rollback()");
    }

    @Override
    public void close() throws SQLException {
        if (isClosed()) {
            return;
        }
        closed = true; // mark as closed to prevent further invocations
        client.close(); // this will disrupt pending requests.
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public DatabaseMetaData getMetaData() throws SQLException {
        ensureOpen();
        return this.metadata;
    }

    @Override
    public void setReadOnly(boolean readOnly) throws SQLException {
        ensureOpen();
        // This method is just a hint for the driver. Documentation doesn't tell to block update operations.
        // Currently, we do not use this hint but some connection pools may use this property.
        // So we just save and return
        this.readOnly = readOnly;
    }

    @Override
    public boolean isReadOnly() throws SQLException {
        ensureOpen();
        return readOnly;
    }

    @Override
    public void setCatalog(String catalog) throws SQLException {
        ensureOpen();
//        this.catalog = catalog; currently not supported
    }

    @Override
    public String getCatalog() throws SQLException {
        ensureOpen();
        return catalog;
    }

    @Override
    public void setTransactionIsolation(int level) throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("setTransactionIsolation(TRANSACTION_NONE)", TRANSACTION_NONE != level);
    }

    @Override
    public int getTransactionIsolation() throws SQLException {
        ensureOpen();
        return TRANSACTION_NONE;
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
    public Statement createStatement(int resultSetType, int resultSetConcurrency) throws SQLException {
        ensureOpen();
        return createStatement(resultSetType, resultSetConcurrency, ResultSet.HOLD_CURSORS_OVER_COMMIT);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency) throws SQLException {
        ensureOpen();
        return prepareStatement(sql, resultSetType, resultSetConcurrency, ResultSet.HOLD_CURSORS_OVER_COMMIT);
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency) throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("prepareCall(String sql, int resultSetType, int resultSetConcurrency)");
        return null;
    }

    @Override
    public Map<String, Class<?>> getTypeMap() throws SQLException {
        ensureOpen();
        return this.typeMap;
    }

    @Override
    public void setTypeMap(Map<String, Class<?>> map) throws SQLException {
        ensureOpen();
        if (map == null) {
            throw new SQLException("Type map cannot be null", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        this.typeMap = ImmutableMap.<String, Class<?>>builder().putAll(map).buildKeepingLast();
    }

    @Override
    public void setHoldability(int holdability) throws SQLException {
        ensureOpen();
        if (holdability != ResultSet.HOLD_CURSORS_OVER_COMMIT && holdability != ResultSet.CLOSE_CURSORS_AT_COMMIT) {
            throw new SQLException("Only ResultSet.HOLD_CURSORS_OVER_COMMIT and  ResultSet.CLOSE_CURSORS_AT_COMMIT allowed for holdability");
        }
        // we do not support transactions and almost always use auto-commit.
        // holdability regulates is result set is open or closed on commit.
        // currently we ignore value and always set what we support.
        this.holdability = ResultSet.HOLD_CURSORS_OVER_COMMIT;
    }

    @Override
    public int getHoldability() throws SQLException {
        ensureOpen();
        return holdability;
    }

    @Override
    public Savepoint setSavepoint() throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("setSavepoint()");
        return null;
    }

    @Override
    public Savepoint setSavepoint(String name) throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("setSavepoint(String name)");
        return null;
    }

    @Override
    public void rollback(Savepoint savepoint) throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("rollback(Savepoint savepoint)");
    }

    @Override
    public void releaseSavepoint(Savepoint savepoint) throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("releaseSavepoint(Savepoint savepoint)");
    }

    @Override
    public Statement createStatement(int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
        ensureOpen();
        checkResultSetFlags(resultSetType, resultSetConcurrency, resultSetHoldability);
        return new StatementImpl(this);
    }

    private void checkResultSetFlags(int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
        if (!config.isIgnoreUnsupportedRequests()) {
            if (resultSetType != ResultSet.TYPE_FORWARD_ONLY) {
                throw new SQLFeatureNotSupportedException("Cannot create statement with result set type other then ResultSet.TYPE_FORWARD_ONLY",
                        ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
            }
            if (resultSetConcurrency != ResultSet.CONCUR_READ_ONLY) {
                throw new SQLFeatureNotSupportedException("Cannot create statement with result set concurrency other then ResultSet.CONCUR_READ_ONLY",
                        ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
            }
        }
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
        ensureOpen();
        checkResultSetFlags(resultSetType, resultSetConcurrency, resultSetHoldability);
        ParsedPreparedStatement parsedStatement = sqlParser.parsePreparedStatement(sql);

        if (parsedStatement.isInsert() && config.isBetaFeatureEnabled(DriverProperties.BETA_ROW_BINARY_WRITER)) {
            /*
             * RowBinary can be used when
             * - INSERT INTO t (c1, c2) VALUES (?, ?)
             * - INSERT INTO t VALUES (?, ?, ?)
             * - number of arguments matches schema or column list
             * RowBinary cannot be used when
             * - INSERT INTO t VALUES (now(), ?, ?) !# there is a function in the values
             * - INSERT INTO t VALUES (1, ?, ? + 1) !# there is a literal or an expression in the values
             * - INSERT INTO t VALUES (now(), ?, 1), (now(), ?, 2) !# multiple values list
             * - INSERT INTO t SELECT ?, ?, ? !# insert from select
             * - INSERT INTO [TABLE] FUNCTION f(...) VALUES (?) !# the target is a table function
             * - the target table could not be resolved from the statement
             */
            String table = parsedStatement.getTable();
            // The parsed table name has no quotes. The schema lookup and the insert use the identifier as the
            // statement writes it, so that the server reads the same name as in the statement.
            String tableIdentifier = parsedStatement.getTableIdentifier();
            if (!parsedStatement.isInsertWithSelect() && parsedStatement.getAssignValuesGroups() == 1
                    && !parsedStatement.isUseFunction()
                    && table != null && !ClickHouseSqlStatement.DEFAULT_TABLE.equals(table)
                    && tableIdentifier != null) {
                TableSchema tableSchema = client.getTableSchema(tableIdentifier, schema);
                return new WriterStatementImpl(this, sql, tableSchema, parsedStatement);
            }
        }
        if (config.isFlagSet(DriverProperties.STREAMING_PREPARED_STATEMENT)) {
            return new StreamingPreparedStatementImpl(this, sql, parsedStatement);
        }
        return new PreparedStatementImpl(this, sql, parsedStatement);
    }

    @Override
    public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("prepareCall(String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability)");
        return null;
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
        ensureOpen();
        //TODO: Should this be supported?
        if (!config.isIgnoreUnsupportedRequests()) {
            throw new SQLFeatureNotSupportedException("prepareStatement(String sql, int autoGeneratedKeys) not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
        } else {
            return prepareStatement(sql);
        }
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
        ensureOpen();
        //TODO: Should this be supported?
        if (!config.isIgnoreUnsupportedRequests()) {
            throw new SQLFeatureNotSupportedException("prepareStatement(String sql, int[] columnIndexes) not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
        } else {
            return prepareStatement(sql);
        }
    }

    @Override
    public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
        ensureOpen();
        //TODO: Should this be supported?
        if (!config.isIgnoreUnsupportedRequests()) {
            throw new SQLFeatureNotSupportedException("prepareStatement(String sql, String[] columnNames) not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
        } else {
            return prepareStatement(sql);
        }
    }

    @Override
    public Clob createClob() throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("createClob()");

        return null;
    }

    @Override
    public Blob createBlob() throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("createBlob()");
        return null;
    }

    @Override
    public NClob createNClob() throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("createNClob()");
        return null;
    }

    @Override
    public SQLXML createSQLXML() throws SQLException {
        ensureOpen();
        featureManager.unsupportedFeatureThrow("createSQLXML()");
        return null;
    }

    @Override
    public boolean isValid(int timeout) throws SQLException {
        if (timeout < 0) {
            throw new SQLException("Timeout must be >= 0", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        if (isClosed()) {
            return false;
        }
        return timeout == 0
            ? client.ping()
            : client.ping(Duration.ofSeconds(timeout).toMillis());
    }

    @Override
    public void setClientInfo(String name, String value) throws SQLClientInfoException {
        ensureOpenForClientInfo();
        if (ClientInfoProperties.APPLICATION_NAME.getKey().equals(name)) {
            config.updateUserClient(value, client);
            appName = value;
        }
        // TODO: generate warning for unknown properties
    }

    @Override
    public void setClientInfo(Properties properties) throws SQLClientInfoException {
        ensureOpenForClientInfo();
        Set<String> toSet = new HashSet<>();
        Set<String> toReset = new HashSet<>();
        for (ClientInfoProperties p : ClientInfoProperties .values()) {
            String key = p.getKey();
            if (properties.containsKey(key)) {
                toSet.add(key);
            } else {
                toReset.add(key);
            }
        }

        // first we reset value
        for (String key : toReset) {
            setClientInfo(key, null);
        }

        // then we set value, so aliases will not clean values accidentally
        for (String key : toSet) {
            setClientInfo(key, properties.getProperty(key));
        }
    }

    @Override
    public String getClientInfo(String name) throws SQLException {
        ensureOpen();
        if (ClientInfoProperties.APPLICATION_NAME.getKey().equals(name)) {
            return appName;
        } else {
            return null;
        }
    }

    @Override
    public Properties getClientInfo() throws SQLException {
        ensureOpen();
        Properties clientInfo = new Properties();
        clientInfo.put(ClientInfoProperties.APPLICATION_NAME.getKey(), appName);
        return clientInfo;
    }

    /**
     * Creating multilevel arrays may be confusing.
     * Spec doesn't tell much about it so there may be different variants.
     * Note: createArrayOf() expect type name be for element of the array and for
     * Array(Array(Int8)) it should be Int8 according to spec. However, element type
     * of 1st level array is Array(Int8)
     * @param typeName the SQL name of the type the elements of the array map to. The typeName is a
     * database-specific name which may be the name of a built-in type, a user-defined type or a standard  SQL type supported by this database. This
     *  is the value returned by {@code Array.getBaseTypeName}
     *
     * @param elements the elements that populate the returned object
     * @return
     * @throws SQLException
     */
    @Override
    public Array createArrayOf(String typeName, Object[] elements) throws SQLException {
        ensureOpen();
        if (typeName == null) {
            throw new SQLFeatureNotSupportedException("typeName cannot be null");
        }

        ClickHouseColumn column = parseColumnType("array", typeName);
        try {
            return new com.clickhouse.jdbc.types.Array(arrayOfColumn(column), elements,
                    config.isFlagSet(DriverProperties.MULTI_DIMENSIONAL_ARRAY_ELEMENT_TYPE));
        } catch (Exception e) {
            throw new SQLException("Failed to create array", ExceptionUtils.SQL_STATE_CLIENT_ERROR, e);
        }
    }

    /**
     * A geo value such as {@code Ring} is read as an array of its parts. An array that {@code createArrayOf}
     * creates with a geo element type holds whole geo values, so it gets the column of {@code Array(T)}, the
     * same as an array of that type read from the server.
     */
    private static ClickHouseColumn arrayOfColumn(ClickHouseColumn elementColumn) {
        switch (elementColumn.getDataType()) {
            case Point:
            case Ring:
            case LineString:
            case MultiPoint:
            case Polygon:
            case MultiLineString:
            case MultiPolygon:
                return ClickHouseColumn.of(elementColumn.getColumnName(),
                        "Array(" + elementColumn.getOriginalTypeName() + ")");
            default:
                return elementColumn;
        }
    }

    @Override
    public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
        ensureOpen();
        if (typeName == null) {
            throw new SQLFeatureNotSupportedException("typeName cannot be null");
        }
        ClickHouseColumn column = parseColumnType("v", typeName);
        if (column.getDataType().equals(ClickHouseDataType.Tuple)) {
            return new com.clickhouse.jdbc.types.Struct(column, attributes);
        } else {
            throw new SQLException("Only Tuple datatype is supported for Struct", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
    }

    private static ClickHouseColumn parseColumnType(String columnName, String typeName) throws SQLException {
        try {
            return ClickHouseColumn.of(columnName, typeName);
        } catch (RuntimeException e) {
            throw new SQLException("Invalid type name '" + typeName + "'", ExceptionUtils.SQL_STATE_CLIENT_ERROR, e);
        }
    }


    @Override
    public void setSchema(String schema) throws SQLException {
        ensureOpen();
        this.schema = schema;
        defaultQuerySettings.setDatabase(this.schema);
    }

    @Override
    public String getSchema() throws SQLException {
        ensureOpen();
        return schema;
    }

    @Override
    public void abort(Executor executor) throws SQLException {
        if (executor == null) {
            throw new SQLException("Executor must be not null");
        }
        // This method should check permissions with SecurityManager but the one is deprecated.
        // There is no replacement for SecurityManger and it is marked for removal.
        this.close();
    }

    @Override
    public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
        ensureOpen();

        // Very good mail thread about this method implementation. https://mail.openjdk.org/pipermail/jdbc-spec-discuss/2017-November/000236.html

        // This method should check permissions with SecurityManager but the one is deprecated.
        // There is no replacement for SecurityManger and it is marked for removal.
        if (milliseconds > 0 && executor == null) {
            // we need executor only for positive timeout values.
            throw new SQLException("Executor must be not null");
        }
        if (milliseconds < 0) {
            throw new SQLException("Timeout must be >= 0");
        }

        // How it should work:
        // if timeout is set with this method then any timeout exception should be reported to the connection
        // when connection get signal about timeout it uses executor to abort itself
        // Some connection pools set timeout before calling Connection#close() to ensure that this operation will not hang
        // The client keeps this as live connection-level state, so existing statements use the new value too.
        networkTimeoutExecutor = executor;
        client.setNetworkTimeout(milliseconds);
    }


    // Should be called by child object to notify about timeout.
    public synchronized void onNetworkTimeout() {
        if (this.closed || networkTimeoutExecutor == null) {
            return; // we closed already or have not set network timeout so do nothing.
        }

        networkTimeoutExecutor.execute(() -> {
            try {
                this.abort(networkTimeoutExecutor);
            } catch (SQLException e) {
                // Log so it is observable, then rethrow so a ThreadFactory's UncaughtExceptionHandler still sees it.
                LOG.error("Failed to abort connection on network timeout", e);
                throw new RuntimeException("Failed to abort connection", e);
            }
        });
    }

    @Override
    public int getNetworkTimeout() throws SQLException {
        ensureOpen();
        return client.getNetworkTimeout();
    }

    /**
     * Returns the {@link Client} instance used by this connection.
     * <p>
     * This can be used for operations that are not representable through the JDBC
     * API, such as consuming raw or format-specific response formats directly
     * from {@link com.clickhouse.client.api.query.QueryResponse#getInputStream()}.
     * The returned client is owned by this connection and must not be closed by
     * callers; closing the connection closes the client.
     *
     * @return client instance
     */
    public Client getClient() throws SQLException {
        ensureOpen();
        return client;
    }

    private void ensureOpenForClientInfo() throws SQLClientInfoException {
        if (isClosed()) {
            throw new SQLClientInfoException("Connection is closed",
                    ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION, Collections.emptyMap());
        }
    }

    private void ensureOpen() throws SQLException {
        if (isClosed()) {
            throw new SQLException("Connection is closed", ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        }
    }
}
