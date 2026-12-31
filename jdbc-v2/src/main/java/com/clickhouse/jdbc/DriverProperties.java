package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.internal.ConfigDescription;
import com.clickhouse.client.api.internal.ServerSettings;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/**
 * JDBC driver specific properties. Does not include anything from ClientConfigProperties.
 * Processing logic should be the follows
 * 1. If property is among DriverProperties then Driver handles it specially and will not pass to a client
 * 2. If property is not among DriverProperties then it is passed to a client
 */
public enum DriverProperties {

    /**
     * Indicates if driver should ignore unsupported values and methods.
     * JDBC allows throwing SQLException for unsupported values and methods.
     * But driver can ignore them and continue execution. Driver will do no operation in such case.
     */
    @ConfigDescription("Ignores unsupported JDBC methods and values. When it is false, the driver throws "
            + "SQLFeatureNotSupportedException.")
    IGNORE_UNSUPPORTED_VALUES("jdbc_ignore_unsupported_values", String.valueOf(Boolean.FALSE)),

    /**
     * Schema term to be used in the connection URL. Only `schema` is supported right now.
     */
    @ConfigDescription("Value that DatabaseMetaData.getSchemaTerm() returns. Only schema is supported.")
    SCHEMA_TERM("jdbc_schema_term", "schema"),

    /**
     * Indicates if driver should create a secure connection over SSL/TLS
     */
    @ConfigDescription("Uses HTTPS for the connection. It is not necessary when the URL has the https protocol.")
    SECURE_CONNECTION("ssl", String.valueOf(Boolean.FALSE)),

    /**
     * Query settings to be passed along with query operation.
     * {@see com.clickhouse.client.api.query.QuerySettings}
     */
    @ConfigDescription("Comma-separated key=value server settings that the driver sends with each query.")
    DEFAULT_QUERY_SETTINGS("default_query_settings", null),

    /**
     * Enables row binary writer for simple insert statements when
     * PreparedStatement is used. Has limitation and can be used with a simple form of insert like;
     * {@code INSERT INTO t VALUES (?, ?, ?...)}
     */
    @ConfigDescription("Beta. Uses the RowBinary writer for a PreparedStatement with a simple "
            + "INSERT INTO table VALUES (?, ?, ...) statement.")
    BETA_ROW_BINARY_WRITER("beta.row_binary_for_simple_insert", String.valueOf(Boolean.FALSE)),

    /**
     *  Enables closing result set before
     */
    @ConfigDescription("Closes the current ResultSet of a Statement before the Statement runs the next query.")
    RESULTSET_AUTO_CLOSE("jdbc_resultset_auto_close", String.valueOf(Boolean.TRUE)),

    /**
     * Enables using server property `max_result_rows` ({@link ServerSettings#MAX_RESULT_ROWS} to limit number of rows returned by query.
     * Enabling this property will override user set overflow mode. It may cause error if server doesn't allow changing properties.
     * When this property is not enabled then result set will stop reading data once limit is reached. As server may have
     * more in a result set then it will require time to read all data to make HTTP connection usable again. In most cases
     * this is fine. It is recommended to set limit in SQL query.
     *
     */
    @ConfigDescription("Makes Statement.setMaxRows() and setLargeMaxRows() send the limit as the server setting "
            + "max_result_rows with result_overflow_mode=break. This overrides the overflow mode that the user sets.")
    USE_MAX_RESULT_ROWS("jdbc_use_max_result_rows", String.valueOf(Boolean.FALSE)),

    /**
     * Makes Statement.setQueryTimeout() only store the value. Without it the driver sends the timeout as the server
     * setting max_execution_time, which a user with a readonly profile cannot change.
     */
    @ConfigDescription("Makes Statement.setQueryTimeout() do nothing except store the value for getQueryTimeout(): "
            + "the driver does not send max_execution_time and does not wait for the query with a timeout. Use it for "
            + "users with a readonly profile and call Statement.cancel() from your own timer instead.")
    IGNORE_QUERY_TIMEOUT("jdbc_ignore_query_timeout", String.valueOf(Boolean.FALSE)),

    /**
     * Configures what SQL parser will be used. Choices:
     * <ul>
     *     <li>ANTLR4 - parser extracts required information but PreparedStatement parameters parsed separately.</li>
     *     <li>ANTLR4_PARAMS_PARSER - parser extracts required information AND parameter positions.</li>
     *     <li>JAVACC - parser extracts required information but PreparedStatement parameters parsed separately.</li>
     * </ul>
     */
    @ConfigDescription("SQL parser of the driver. Choices: ANTLR4, ANTLR4_PARAMS_PARSER, JAVACC.")
    SQL_PARSER("jdbc_sql_parser", "JAVACC", Arrays.asList("ANTLR4", "ANTLR4_PARAMS_PARSER", "JAVACC")),

    /**
     * Sets query ID generator as {@link java.util.function.Supplier<String>} to be used for Query ID generation
     * before sending request with client.
     * When no set - queryID is generated by using {@link UUID#randomUUID()}.
     */
    @ConfigDescription("A java.util.function.Supplier<String> object that generates query IDs. Set it with "
            + "Properties.put(). When it is not set, the driver uses random UUIDs.")
    QUERY_ID_GENERATOR("jdbc_query_id_generator", null),

    /**
     * Controls logic of saving roles that were set using {@code SET <role>} statement.
     * Default: true - save roles
     */
    @ConfigDescription("Keeps the roles of the last SET ROLE statement and applies them to the next queries of the "
            + "connection.")
    REMEMBER_LAST_SET_ROLES("remember_last_set_roles", String.valueOf(Boolean.TRUE)),

    /**
     * Deprecated and will be removed.
     * This property is here to keep backward compatibility with {@code com.clickhouse.client.http.config.ClickHouseHttpOption#CUSTOM_PARAMS}.
     * Original property is deprecated for {@code com.clickhouse.client.config.ClickHouseClientOption#CUSTOM_SETTINGS}
     * This property is expected to be a comma separated list of key-value pair that should be sent to server.
     * Pairs will be converted to new properties for client config.
     * Use {@link ClientConfigProperties#serverSetting(String)} instead
     *
     */
    @Deprecated
    @ConfigDescription("Deprecated. Comma-separated key=value server settings. Use properties with the clickhouse_setting_ "
            + "prefix.")
    CUSTOM_HTTP_PARAMS("custom_http_params", null),


    /**
     * Deprecated and will be removed.
     * This property is here to keep backward compatibility with {@code com.clickhouse.client.config.ClickHouseClientOption#CUSTOM_SETTINGS}.
     * This property is expected to be a comma separated list of key-value pair that should be sent to server.
     * Pairs will be converted to new properties for client config.
     * Use {@link ClientConfigProperties#serverSetting(String)} instead
     *
     */
    @Deprecated
    @ConfigDescription("Deprecated. Comma-separated key=value server settings. Use properties with the clickhouse_setting_ "
            + "prefix.")
    CUSTOM_SETTINGS("custom_settings", null),

    /**
     * Deprecated as driver do not convert Date values to any timezone. Dates are sent as is.
     * Problem having this setting on connection level is that affects all child statements and
     * there is no way to control on column basis.
     * Driver ignores this setting but will throw exception when it is completely removed.
     */
    @Deprecated
    @ConfigDescription("Deprecated. The driver ignores this property.")
    USE_TZ_FOR_DATES("use_server_time_zone_for_dates", null),

    /**
     * Current driver implementation uses only one http provider. So setting it has no effect.
     * Deprecated will be removed soon
     */
    @Deprecated
    @ConfigDescription("Deprecated. The driver ignores this property.")
    HTTP_CONNECTION_PROVIDER("http_connection_provider", null),

    /**
     * Define cluster name for statement executions like KILL
     */
    @ConfigDescription("Cluster name. When it is set, the driver cancels a statement with KILL QUERY ON CLUSTER.")
    CLUSTER_NAME("jdbc_cluster_name", null),

    /**
     * Define custom type mappings for JDBC ResultSet#getObject() method.
     * Format of the property is 'key=value'.
     * Key is the ClickHouse type name.
     * Value is the Java class name.
     * Example: 'UInt64=java.lang.String'
     */
    @ConfigDescription("Comma-separated type=class mappings for ResultSet.getObject(). Example: UInt64=java.lang.String.")
    JDBC_TYPE_MAPPINGS("jdbc_type_mappings", null),

    /**
     * Deprecated and will be removed.
     * This property is here to keep backward compatibility with `typeMappings` property.
     * Use `jdbc_type_mappings` instead
     */
    @Deprecated
    @ConfigDescription("Deprecated. Use jdbc_type_mappings.")
    TYPE_MAPPINGS("typeMappings", null),

    /**
     * Defines which {@link com.clickhouse.client.api.data_formats.JsonParserFactory} implementation the connection
     * should use when the response is in {@code JSONEachRow} format. Value is the fully-qualified class name of
     * the factory class.
     */
    @ConfigDescription("Fully qualified class name of the JsonParserFactory for JSONEachRow responses.")
    JSON_PARSER_FACTORY("jdbc_json_parser_factory", null),

    /**
     * Defines which {@link com.clickhouse.client.api.observability.MetricsRecorder} implementation the connection
     * should report the metrics of its operations to. Value is the fully-qualified class name of a recorder that has
     * a public no-argument constructor; each connection creates its own instance. When not set, nothing is recorded.
     */
    @ConfigDescription("Fully qualified class name of the MetricsRecorder for the metrics of the connection. The class must "
            + "have a public constructor without arguments.")
    METRICS_RECORDER("jdbc_metrics_recorder", null),

    /**
     * Makes {@link java.sql.DatabaseMetaData#getSchemas()}, {@link java.sql.DatabaseMetaData#getSchemas(String, String)},
     * {@link java.sql.DatabaseMetaData#getTables} and {@link java.sql.DatabaseMetaData#getColumns} read metadata with
     * {@code SHOW DATABASES}, {@code SHOW TABLES} and {@code DESCRIBE TABLE} instead of {@code system.databases},
     * {@code system.tables} and {@code system.columns}. These statements also return tables that the system tables
     * hide by default, for example tables of {@code DataLakeCatalog} databases. With these statements
     * {@code getTables()} returns {@code null} in {@code REMARKS} and {@code TYPE_SCHEM}.
     * Default: true
     */
    @ConfigDescription("Reads database metadata with SHOW DATABASES, SHOW TABLES and DESCRIBE TABLE instead of the system "
            + "tables.")
    METADATA_USE_SHOW_STATEMENTS("jdbc_metadata_use_show_statements", String.valueOf(Boolean.TRUE)),

    /**
     * Disables detection of application frameworks (for example Apache Spark) for the {@code User-Agent} header.
     * Default: false
     */
    @ConfigDescription("Disables the detection of application frameworks for the User-Agent header.")
    DISABLE_FRAMEWORKS_DETECTION("disable_frameworks_detection", String.valueOf(Boolean.FALSE)),

    /**
     * Controls what {@link java.sql.Array#getBaseType()} and {@link java.sql.Array#getBaseTypeName()} return for a
     * multi-dimensional array like {@code Array(Array(Int32))}. When enabled, they return the element type, which is
     * the next array level ({@code ARRAY} and {@code Array(Int32)}). When disabled, they return the innermost
     * non-array type ({@code INTEGER} and {@code Int32}), as in earlier versions. One-level arrays are not affected.
     * The metadata of the {@code VALUE} column of {@link java.sql.Array#getResultSet()} always reports the next array
     * level and is not affected.
     * Default: true
     */
    @ConfigDescription("Makes Array.getBaseType() and Array.getBaseTypeName() of a multi-dimensional array return the next "
            + "array level. Set to false to return the innermost type that is not an array.")
    MULTI_DIMENSIONAL_ARRAY_ELEMENT_TYPE("jdbc_multi_dimensional_array_element_type", String.valueOf(Boolean.TRUE)),

    /**
     * Uses the streaming {@link java.sql.PreparedStatement} implementation ({@link StreamingPreparedStatementImpl}) for
     * parameterized SQL statements instead of building full SQL strings in memory.
     * Default: true
     */
    @ConfigDescription("Uses the streaming PreparedStatement implementation for parameterized queries and writes, "
            + "serializing parameters directly to UTF-8 bytes instead of building large SQL strings in memory.")
    STREAMING_PREPARED_STATEMENT("jdbc_streaming_prepared_statement", String.valueOf(Boolean.TRUE)),

    ;


    private final String key;

    private final String defaultValue;

    private final List<String> choices;

    DriverProperties(String key, String defaultValue) {
        this(key, defaultValue, Collections.emptyList());
    }

    DriverProperties(String key, String defaultValue, List<String> choices) {
        this.key = key;
        this.defaultValue = defaultValue;
        this.choices = choices;
    }

    public String getKey() {
        return key;
    }

    public String getDefaultValue() {
        return defaultValue;
    }

    public List<String> getChoices() {
        return choices;
    }


    public static String serverSetting(String key) {
        return ClientConfigProperties.serverSetting(key);
    }

    public static String httpHeader(String key) {
        return ClientConfigProperties.httpHeader(key);
    }
}
