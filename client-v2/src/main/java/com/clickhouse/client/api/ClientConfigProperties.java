package com.clickhouse.client.api;

import com.clickhouse.client.api.data_formats.ClickHouseFormatReader;
import com.clickhouse.client.api.data_formats.internal.AbstractBinaryFormatReader;
import com.clickhouse.client.api.enums.SSLMode;
import com.clickhouse.client.api.internal.CompressedBlockOutputStream;
import com.clickhouse.client.api.internal.ConfigDescription;
import com.clickhouse.client.api.internal.ValidationUtils;
import com.clickhouse.client.api.internal.WorkloadIdentitySupport;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Enumerates all client properties that are known at release.
 */
public enum ClientConfigProperties {

    @ConfigDescription("Comma-separated list of roles that the server applies to each query.")
    SESSION_DB_ROLES("session_db_roles", List.class),

    @ConfigDescription("Comment that the server writes to system.query_log for each query (server setting log_comment).")
    SETTING_LOG_COMMENT(serverSetting("log_comment"), String.class),

    @ConfigDescription("Sends the user and the password with HTTP Basic authentication. Set to false to send them in the "
            + "X-ClickHouse-User and X-ClickHouse-Key headers.")
    HTTP_USE_BASIC_AUTH("http_use_basic_auth", Boolean.class, "true"),

    @ConfigDescription("User name for authentication.")
    USER("user", String.class, "default"),

    @ConfigDescription("Password for authentication.")
    PASSWORD("password", String.class),

    /**
     * Maximum number of active connection in internal connection pool.
     */
    @ConfigDescription("Maximum number of open connections to one server in the connection pool.")
    HTTP_MAX_OPEN_CONNECTIONS("max_open_connections", Integer.class, "10"),

    /**
     * HTTP keep-alive timeout override.
     */
    @ConfigDescription("HTTP keep-alive timeout in milliseconds. It overrides the keep-alive timeout of the server. When it "
            + "is not set, the client uses the server value.")
    HTTP_KEEP_ALIVE_TIMEOUT("http_keep_alive_timeout", Long.class),

    @ConfigDescription("Uses the server time zone to decode Date and DateTime values.")
    USE_SERVER_TIMEZONE("use_server_time_zone", Boolean.class, "true"),

    @ConfigDescription("Time zone ID that the client uses to decode Date and DateTime values instead of the server time "
            + "zone.")
    USE_TIMEZONE("use_time_zone", TimeZone.class),

    @ConfigDescription("Server version that Client#getServerVersion() of client-v2 returns before the client reads the "
            + "version from the server. The JDBC driver does not use it.")
    SERVER_VERSION("server_version", String.class),

    @ConfigDescription("Time zone ID of the server. The client uses it to decode Date and DateTime values when "
            + "use_server_time_zone is true and the server response does not give a time zone.")
    SERVER_TIMEZONE("server_time_zone", TimeZone.class, "UTC"),

    @ConfigDescription("Runs each operation in a separate thread.")
    ASYNC_OPERATIONS("async", Boolean.class, "false"),

    @ConfigDescription("Time in milliseconds that a connection can stay in the connection pool. After this time, the pool "
            + "does not reuse the connection. -1 means no limit.")
    CONNECTION_TTL("connection_ttl", Long.class, "-1"),

    @ConfigDescription("Timeout in milliseconds to open a connection to the server.")
    CONNECTION_TIMEOUT("connection_timeout", Long.class),

    @ConfigDescription("Order in which the connection pool reuses idle connections. Choices: FIFO, LIFO.")
    CONNECTION_REUSE_STRATEGY("connection_reuse_strategy", ConnectionReuseStrategy.class, String.valueOf(ConnectionReuseStrategy.FIFO)),

    @ConfigDescription("Timeout in milliseconds to wait for data from the server. 0 means no timeout.")
    SOCKET_OPERATION_TIMEOUT("socket_timeout", Integer.class, "0"),

    /**
     * Socket receive buffer size in bytes (SO_RCVBUF). Not set by default: the operating system
     * sizes and auto-tunes the buffer. Setting it disables that auto-tuning and is not recommended
     * unless a measurement shows a benefit.
     */
    @ConfigDescription("Socket receive buffer size in bytes (SO_RCVBUF). When it is not set, the operating system sets and "
            + "tunes the size.")
    SOCKET_RCVBUF_OPT("socket_rcvbuf", Integer.class),

    /**
     * Socket send buffer size in bytes (SO_SNDBUF). Not set by default: the operating system
     * sizes and auto-tunes the buffer. Setting it disables that auto-tuning and is not recommended
     * unless a measurement shows a benefit.
     */
    @ConfigDescription("Socket send buffer size in bytes (SO_SNDBUF). When it is not set, the operating system sets and "
            + "tunes the size.")
    SOCKET_SNDBUF_OPT("socket_sndbuf", Integer.class),

    @ConfigDescription("Reserved for the socket option SO_REUSEADDR. The client does not apply it.")
    SOCKET_REUSEADDR_OPT("socket_reuseaddr", Boolean.class),

    @ConfigDescription("Reserved for the socket option SO_KEEPALIVE. The client does not apply it.")
    SOCKET_KEEPALIVE_OPT("socket_keepalive", Boolean.class),

    @ConfigDescription("Sets the socket option TCP_NODELAY. This disables the Nagle algorithm.")
    SOCKET_TCP_NO_DELAY_OPT("socket_tcp_nodelay", Boolean.class),

    @ConfigDescription("Socket linger time in seconds (SO_LINGER).")
    SOCKET_LINGER_OPT("socket_linger", Integer.class),

    @ConfigDescription("Default database for operations.")
    DATABASE("database", String.class, "default"),

    @ConfigDescription("Asks the server to compress the response data.")
    COMPRESS_SERVER_RESPONSE("compress", Boolean.class, "true"), // actually a server setting, but has client effect too

    @ConfigDescription("Compresses the request data that the client sends to the server.")
    COMPRESS_CLIENT_REQUEST("decompress", Boolean.class, "false"), // actually a server setting, but has client effect too

    @ConfigDescription("Uses HTTP compression. The Content-Encoding and Accept-Encoding headers control the compression of "
            + "requests and responses.")
    USE_HTTP_COMPRESSION("client.use_http_compression", Boolean.class, "false"),

    @ConfigDescription("Size in bytes of the buffer for uncompressed data in block compression and decompression (LZ4 and "
            + "ZSTD).")
    COMPRESSION_LZ4_UNCOMPRESSED_BUF_SIZE("compression.lz4.uncompressed_buffer_size", Integer.class, String.valueOf(CompressedBlockOutputStream.UNCOMPRESSED_BUFF_SIZE)),

    @ConfigDescription("Compression method for the request data that the client sends. Choices: LZ4, ZSTD.")
    COMPRESSION_METHOD("compression.method", CompressionMethod.class, CompressionMethod.ZSTD.name()),

    @ConfigDescription("Uses the Java implementation of LZ4 instead of the native implementation.")
    DISABLE_NATIVE_COMPRESSION("disable_native_compression", Boolean.class, "false"),

    @ConfigDescription("Type of the proxy server, in upper case. Choices: HTTP, SOCKS.")
    PROXY_TYPE("proxy_type", String.class), // "http"

    @ConfigDescription("Host name or IP address of the proxy server.")
    PROXY_HOST("proxy_host", String.class),

    @ConfigDescription("Port of the proxy server.")
    PROXY_PORT("proxy_port", Integer.class),

    @ConfigDescription("User name for authentication with the HTTP proxy server.")
    PROXY_USER("proxy_user", String.class),

    @ConfigDescription("Password for authentication with the HTTP proxy server.")
    PROXY_PASSWORD("proxy_password", String.class),

    @ConfigDescription("Maximum time in milliseconds that the client waits for the result of a blocking operation, for "
            + "example ping or queryAll. 0 means no limit. The client does not send it to the server. For the server "
            + "limit, use clickhouse_setting_max_execution_time (seconds).")
    MAX_EXECUTION_TIME("max_execution_time", Integer.class,"0"),

    @ConfigDescription("Path to the trust store file that the client uses to verify the server certificate.")
    SSL_TRUST_STORE("trust_store", String.class),

    @ConfigDescription("Type of the trust store file, for example JKS or PKCS12.")
    SSL_KEYSTORE_TYPE("key_store_type", String.class),

    @ConfigDescription("Reserved. The client does not use this property.")
    SSL_KEY_STORE("ssl_key_store", String.class),

    @ConfigDescription("Password of the trust store file.")
    SSL_KEY_STORE_PASSWORD("key_store_password",  String.class),

    @ConfigDescription("File path or PEM content of the private key of the client certificate.")
    SSL_KEY("ssl_key",  String.class),

    @ConfigDescription("File path or PEM content of the CA certificate that the client uses to verify the server "
            + "certificate.")
    CA_CERTIFICATE("sslrootcert", String.class),

    @ConfigDescription("File path or PEM content of the client certificate for mutual TLS and for SSL authentication.")
    SSL_CERTIFICATE("sslcert", String.class),

    @ConfigDescription("How the client verifies the server on secure connections. Choices: STRICT, VERIFY_CA, TRUST, "
            + "DISABLED. The JDBC driver also accepts none for TRUST.")
    SSL_MODE("ssl_mode", SSLMode.class, SSLMode.STRICT.name()),

    @ConfigDescription("A javax.net.ssl.SSLContext object for secure connections. Set it with Properties.put(). A string "
            + "value is not accepted.")
    SSL_CONTEXT("ssl_context", SSLContext.class),

    @ConfigDescription("Maximum number of retries for the failure causes in client_retry_on_failures.")
    RETRY_ON_FAILURE("retry", Integer.class, "3"),

    @ConfigDescription("Default data format of query results.")
    INPUT_OUTPUT_FORMAT("format", ClickHouseFormat.class, ClickHouseFormat.RowBinaryWithNamesAndTypes.name()),

    @ConfigDescription("Reserved. The client does not use this property.")
    MAX_THREADS_PER_CLIENT("max_threads_per_client", Integer.class, "0"),

    @ConfigDescription("Query ID that the client sends with the request.")
    QUERY_ID("query_id", String.class), // actually a server setting, but has client effect too

    @ConfigDescription("Size in bytes of the buffer that copies data between the socket and the application.")
    CLIENT_NETWORK_BUFFER_SIZE("client_network_buffer_size", Integer.class, "300000"),

    @ConfigDescription("Access token for authentication. The client sends it as is in the HTTP Authorization header.")
    ACCESS_TOKEN("access_token", String.class),

    @ConfigDescription("Uses the client certificate (sslcert) for authentication with the server.")
    SSL_AUTH("ssl_authentication", Boolean.class, "false"),

    @ConfigDescription("Enables the connection pool.")
    CONNECTION_POOL_ENABLED("connection_pool_enabled",  Boolean.class, "true"),

    @ConfigDescription("Timeout in milliseconds to get a connection from the connection pool.")
    CONNECTION_REQUEST_TIMEOUT("connection_request_timeout", Long.class, "10000"),

    @ConfigDescription("Comma-separated list of failure causes that the client retries. The values are the names of "
            + "ClientFaultCause constants. None disables the retries.")
    CLIENT_RETRY_ON_FAILURE("client_retry_on_failures", List.class,
            String.join(",", ClientFaultCause.NoHttpResponse.name(), ClientFaultCause.ConnectTimeout.name(),
            ClientFaultCause.ConnectionRequestTimeout.name(), ClientFaultCause.ServerRetryable.name())) {
        @Override
        public Object parseValue(String value) {
            List<String> strValues = (List<String>) super.parseValue(value);
            List<ClientFaultCause> failures = new ArrayList<ClientFaultCause>();
            if (strValues != null) {
                for (String strValue : strValues) {
                    failures.add(ClientFaultCause.valueOf(strValue));
                }
            }
            return failures;
        }
    },

    @ConfigDescription("Name of the application. The client sends it at the start of the User-Agent header.")
    CLIENT_NAME("client_name", String.class, ""),

    /**
     * An old alias to {@link ClientConfigProperties#CLIENT_NAME}. Using the last one is preferred.
     */
    @Deprecated
    @ConfigDescription("Deprecated. Use client_name.")
    PRODUCT_NAME("product_name", String.class),

    @ConfigDescription("Bearer token for authentication. The client sends it in the HTTP Authorization header after the "
            + "Bearer prefix.")
    BEARERTOKEN_AUTH ("bearer_token", String.class),
    /**
     * Indicates that data provided for write operation is compressed by application.
     */
    @ConfigDescription("Tells the client that the application compresses the data that it inserts.")
    APP_COMPRESSED_DATA("app_compressed_data", Boolean.class, "false"),

    /**
     * Name of the group under which client metrics appear
     */
    @ConfigDescription("Name of the group of the connection pool metrics.")
    METRICS_GROUP_NAME("metrics_name", String.class, "ch-http-pool"),

    @ConfigDescription("Keeps the HTTP cookies from the server and sends them back to the server.")
    HTTP_SAVE_COOKIES("client.http.cookies_enabled",  Boolean.class, "false"),

    @ConfigDescription("Lets the binary format reader reuse its buffers for numbers. This decreases memory allocation.")
    BINARY_READER_USE_PREALLOCATED_BUFFERS("client_allow_binary_reader_to_reuse_buffers", Boolean.class, "false"),

    /**
     * Defines mapping between ClickHouse data type and target Java type
     * Used by binary readers to convert values into desired Java type.
     */
    @ConfigDescription("Mapping of ClickHouse data types to the Java classes that the binary readers of client-v2 use for "
            + "values. The JDBC driver sets its own mapping. Use jdbc_type_mappings.")
    TYPE_HINT_MAPPING("type_hint_mapping", Map.class),

    /**
     * When enabled, {@code String} and {@code FixedString} columns are read into an intermediate {@code byte[]}
     * instead of decoding them into a {@link String}. Improves working with large strings and lets
     * {@link ClickHouseFormatReader#getByteArray} be used more effectively. Can be configured per operation.
     */
    @ConfigDescription("Reads String and FixedString columns into byte arrays instead of String objects.")
    BINARY_STRING_SUPPORT("binary_string_support", Boolean.class, "false"),

    /**
     * SNI SSL parameter that will be set for each outbound SSL socket.
     */
    @ConfigDescription("Server name for SNI (Server Name Indication) on each SSL socket. When it is set, the client also "
            + "sends this name in the Host header and does not verify the host name in the server certificate.")
    SSL_SOCKET_SNI("ssl_socket_sni", String.class,""),

    /**
     * If parameters should be sent in request body.
     * Note: work only with Server side compression. If compression is enabled on client level it will be disabled
     * for query requests with parameters.
     */
    @ConfigDescription("Sends a query that has parameters as HTTP form data in the request body. This works only with "
            + "server compression.")
    HTTP_SEND_PARAMS_IN_BODY("client.http.use_form_request_for_query", Boolean.class, "false"),

    /**
     * When enabled for JSONEachRow queries, asks ClickHouse to emit large integer,
     * floating-point, and decimal values as JSON numbers instead of quoted strings.
     */
    @ConfigDescription("For JSONEachRow queries, asks the server to write large integer, floating-point and decimal values "
            + "as JSON numbers instead of quoted strings.")
    JSON_DISABLE_NUMBER_QUOTING("json_disable_number_quoting", Boolean.class, "false"),

    /**
     *  Prefix for custom settings. Should be aligned with server configuration.
     *  See <a href="https://clickhouse.com/docs/operations/settings/query-level#custom_settings">ClickHouse Docs</a>
     */
    @ConfigDescription("Prefix of custom server settings. It must agree with the server configuration.")
    CUSTOM_SETTINGS_PREFIX("custom_settings_prefix", String.class, "custom_"),

    /**
     * Comma-separated list of TLS cipher suites the client is allowed to negotiate on secure connections.
     * When set, only these cipher suites are enabled on the SSL socket (subject to what the JVM and server
     * support); when unset, the transport defaults are used (Apache HttpClient enables the JVM's default
     * suites minus those it considers weak).
     * <p>
     * The value is parsed into a sanitized list here, in the config-parsing layer (not in transport code):
     * blank tokens produced by a leading, trailing or doubled comma are dropped and each surviving name is
     * trimmed, so consumers receive a ready-to-use list. A null, empty or whitespace-only entry would
     * otherwise be rejected by the SSL socket and break the handshake even alongside valid suites.
     * <p>
     * Appended at the end of the enum on purpose: adding a constant in the middle would shift the ordinal
     * of every following constant (see {@code docs/changes_checklist.md}).
     */
    @ConfigDescription("Comma-separated list of TLS cipher suites that the client can use. When it is not set, the client "
            + "uses the default cipher suites of the transport.")
    SSL_CIPHER_SUITES("ssl_cipher_suites", List.class) {
        @Override
        @SuppressWarnings("unchecked")
        public Object parseValue(String value) {
            List<String> suites = (List<String>) super.parseValue(value);
            if (suites == null) {
                return null;
            }
            return suites.stream()
                    .filter(s -> s != null && !s.trim().isEmpty())
                    .map(String::trim)
                    .collect(Collectors.toList());
        }
    },

    /**
     * Key/value pairs, written as {@code key1=value1,key2=value2}, that the client adds to the comment group of the
     * {@code User-Agent} header. A {@code ,} or {@code \} in a value is escaped with {@code \}. This is a client-level
     * setting: it is not read from operation settings. See {@link Client.Builder#setClientName(String, Map)} for the
     * format and the rules for keys and values.
     */
    @ConfigDescription("Comma-separated key=value pairs that the client adds to the comment part of the User-Agent header.")
    CLIENT_ID_METADATA("client_id_metadata", Map.class) {
        @Override
        @SuppressWarnings("unchecked")
        public Object parseValue(String value) {
            Map<String, String> metadata = (Map<String, String>) super.parseValue(value);
            if (metadata != null) {
                metadata.forEach(WorkloadIdentitySupport::checkClientMetadataEntry);
            }
            return metadata;
        }
    },

    // Default 64 MiB. Allowed range is 1 MiB through the 1 GiB protocol limit.
    @ConfigDescription("Maximum uncompressed block size in bytes that the client accepts when reading compressed "
            + "response blocks (LZ4 and ZSTD).")
    COMPRESSION_MAX_BLOCK_SIZE("compression.max_block_size", Integer.class, "67108864"),
    ;

    private static final Logger LOG = LoggerFactory.getLogger(ClientConfigProperties.class);

    private final String key;

    private final Class<?> valueType;

    private final String defaultValue;

    private final Object defaultObjValue;

    private final List<String> choices;

    /**
     * The constants that have the {@link Deprecated} annotation. A plain set, not reflection, so that
     * {@link #isDeprecated()} also works in a native image.
     */
    private static final Set<ClientConfigProperties> DEPRECATED = Collections.unmodifiableSet(EnumSet.of(PRODUCT_NAME));

    /**
     * The properties whose value is a secret. Add a new property here when its value can be a password, a token or a
     * private key.
     */
    private static final Set<ClientConfigProperties> SENSITIVE = Collections.unmodifiableSet(EnumSet.of(PASSWORD,
            PROXY_PASSWORD, SSL_KEY_STORE_PASSWORD, SSL_KEY, ACCESS_TOKEN, BEARERTOKEN_AUTH));

    ClientConfigProperties(String key, Class<?> valueType) {
        this(key, valueType, null);
    }

    ClientConfigProperties(String key, Class<?> valueType, String defaultValue) {
        this.key = key;
        this.valueType = valueType;
        this.defaultValue = defaultValue;
        this.defaultObjValue = parseValue(defaultValue);
        this.choices = choicesOf(valueType);
    }

    public String getKey() {
        return key;
    }

    public String getDefaultValue() {
        return defaultValue;
    }

    @SuppressWarnings("unchecked")
    public <T> T getDefObjVal() {
        return (T) defaultObjValue;
    }

    /**
     * Returns the type of the value. {@link #parseValue(String)} converts a string to this type. For a list or a map
     * value, this is {@code List} or {@code Map}. For {@link #INPUT_OUTPUT_FORMAT}, {@link #parseValue(String)}
     * returns a {@code String} for a format name that is not a {@link ClickHouseFormat} constant.
     *
     * @return the value type, not {@code null}
     */
    public Class<?> getValueType() {
        return valueType;
    }

    /**
     * Returns the values that the property accepts when its value type is an enum: the names of the enum constants,
     * in the order of their declaration. The case of a value is not significant. Returns an empty list for other
     * value types, and for {@link #INPUT_OUTPUT_FORMAT}, which also accepts the names of formats that the client does
     * not know.
     *
     * @return an unmodifiable list of the values, or an empty list
     */
    public List<String> getChoices() {
        return choices;
    }

    /**
     * Returns {@code true} when the property is deprecated.
     *
     * @return {@code true} when the constant has the {@link Deprecated} annotation
     */
    public boolean isDeprecated() {
        return DEPRECATED.contains(this);
    }

    /**
     * Returns {@code true} when the value of the property is a secret, for example a password, a token or a private
     * key. A tool that shows or logs a configuration must hide such a value. A property with the prefix
     * {@link #HTTP_HEADER_PREFIX} or {@link #SERVER_SETTING_PREFIX} can also have a secret value.
     *
     * @return {@code true} when the value is a secret
     */
    public boolean isSensitive() {
        return SENSITIVE.contains(this);
    }

    private static List<String> choicesOf(Class<?> valueType) {
        if (!valueType.isEnum() || valueType.equals(ClickHouseFormat.class)) {
            return Collections.emptyList();
        }
        List<String> names = new ArrayList<>();
        for (Object constant : valueType.getEnumConstants()) {
            names.add(constant.toString());
        }
        return Collections.unmodifiableList(names);
    }


    public static final String HTTP_HEADER_PREFIX = "http_header_";

    public static final String SERVER_SETTING_PREFIX = "clickhouse_setting_";

    // Key used to identify default value in configuration map
    public static final String DEFAULT_KEY = "_default_";

    public static final String IGNORE_UNKNOWN_CONFIG_KEY = "ignore_unknown_config_key";

    public static String serverSetting(String key) {
        return SERVER_SETTING_PREFIX + key;
    }

    public static String httpHeader(String key) {
        return HTTP_HEADER_PREFIX + key.toUpperCase(Locale.US);
    }

    public static String commaSeparated(Collection<?> values) {
        StringBuilder sb = new StringBuilder();
        for (Object value : values) {
            sb.append(value.toString().replaceAll(",", "\\\\,")).append(",");
        }

        if (sb.length() > 0) {
            sb.setLength(sb.length() - 1);
        }
        return sb.toString();
    }

    public static List<String> valuesFromCommaSeparated(String value) {
        if (value == null || value.isEmpty()) {
            return Collections.emptyList();
        }

        return Arrays.stream(value.split("(?<!\\\\),")).map(s -> s.replaceAll("\\\\,", ","))
                .collect(Collectors.toList());
    }

    public Object parseValue(String value) {
        if (value == null) {
            return null;
        }

        if (valueType.equals(String.class)) {
            return value;
        }

        if (valueType.equals(Boolean.class)) {
            if (value.equals("1")) return true;
            if (value.equals("0")) return false;
            return Boolean.parseBoolean(value);
        }

        if (valueType.equals(Integer.class)) {
            return Integer.parseInt(value);
        }

        if (valueType.equals(Long.class)) {
            return Long.parseLong(value);
        }

        if (valueType.equals(List.class)) {
            return valuesFromCommaSeparated(value);
        }

        if (valueType.isEnum()) {
            String configValue = value.trim();
            if (configValue.isEmpty()) {
                return null;
            }
            if (valueType.equals(ClickHouseFormat.class)) {
                try {
                    return ClickHouseFormat.fromString(configValue);
                } catch (IllegalArgumentException e) {
                    return configValue;
                }
            }
            Object[] constants = valueType.getEnumConstants();
            for (Object constant : constants) {
                if (constant.toString().equalsIgnoreCase(configValue)) {
                    return constant;
                }
            }
            throw new IllegalArgumentException("Invalid constant name '" + value + "' for enum " + valueType.getName());
        }

        if (valueType.equals(TimeZone.class)) {
            return ValidationUtils.toTimeZone(value, key);
        }

        if (valueType.equals(Map.class)) {
            return toKeyValuePairs(value);
        }

        return null;
    }

    @SuppressWarnings("unchecked")
    public <T> T getOrDefault(Map<String, Object> configMap) {
        return (T) configMap.getOrDefault(getKey(), getDefObjVal());
    }

    public <T> void applyIfSet(Map<String, Object> configMap, Consumer<T> consumer) {
        T value = (T) configMap.get(getKey());
        if  (value != null) {
            consumer.accept(value);
        }
    }

    /**
     * Returns the property with the given key, or {@code null} when the key is not a known client property
     * (for example a server setting).
     */
    static ClientConfigProperties byKey(String key) {
        for (ClientConfigProperties property : values()) {
            if (property.key.equals(key)) {
                return property;
            }
        }
        return null;
    }

    /**
     * Converts a value set in the operation settings ({@code QuerySettings}, {@code InsertSettings} or
     * {@code CommandSettings}) to the type of this property, so that it can replace the parsed client
     * configuration value. A string is parsed as in the client configuration ({@link #parseValue(String)}),
     * a number is converted to {@code Integer} or {@code Long}, and the elements of a
     * {@link #CLIENT_RETRY_ON_FAILURE} collection may be {@link ClientFaultCause} constants or their names.
     * A value that is already of the property type is returned as is. Any other value, and a string that
     * cannot be parsed, is rejected with a {@link ClientException} before the request is sent, instead of
     * failing later with a {@link ClassCastException} that hides the error of the request.
     *
     * @param value the value from the operation settings, may be {@code null}
     * @return the converted value, or {@code null} when {@code value} is {@code null}
     */
    Object convertOperationSettingValue(Object value) {
        if (value == null) {
            return null;
        }
        if (this == CLIENT_RETRY_ON_FAILURE) {
            return convertRetryCauses(value);
        }
        if (valueType.isInstance(value)) {
            return value;
        }
        if (value instanceof String) {
            return parseOperationSettingValue((String) value);
        }
        if (value instanceof Number && (valueType.equals(Integer.class) || valueType.equals(Long.class))) {
            return convertNumber((Number) value);
        }
        if (valueType.equals(String.class) || valueType.equals(List.class) || valueType.equals(Map.class)) {
            // Left as is: consumers of these properties accept the value as given.
            return value;
        }
        throw invalidOperationSettingValue(value, null);
    }

    private Object parseOperationSettingValue(String value) {
        String trimmed = value.trim();
        try {
            if (valueType.equals(Boolean.class)) {
                if (trimmed.equalsIgnoreCase("true") || trimmed.equals("1")) {
                    return Boolean.TRUE;
                }
                if (trimmed.equalsIgnoreCase("false") || trimmed.equals("0")) {
                    return Boolean.FALSE;
                }
                throw new IllegalArgumentException("not a boolean value");
            }
            Object parsed = parseValue(valueType.equals(List.class) || valueType.equals(Map.class)
                    ? value : trimmed);
            if (parsed == null) {
                throw new IllegalArgumentException("a string cannot be converted to " + valueType.getSimpleName());
            }
            return parsed;
        } catch (RuntimeException e) {
            throw invalidOperationSettingValue(value, e);
        }
    }

    private Object convertNumber(Number value) {
        long longValue = value.longValue();
        if (value.doubleValue() != longValue
                || (valueType.equals(Integer.class)
                        && (longValue < Integer.MIN_VALUE || longValue > Integer.MAX_VALUE))) {
            throw invalidOperationSettingValue(value, null);
        }
        return valueType.equals(Integer.class) ? (Object) (int) longValue : (Object) longValue;
    }

    private List<ClientFaultCause> convertRetryCauses(Object value) {
        List<ClientFaultCause> causes = new ArrayList<>();
        try {
            if (value instanceof String) {
                for (String name : ((String) value).split(",")) {
                    if (!name.trim().isEmpty()) {
                        causes.add(ClientFaultCause.valueOf(name.trim()));
                    }
                }
            } else if (value instanceof ClientFaultCause) {
                causes.add((ClientFaultCause) value);
            } else if (value instanceof Collection) {
                for (Object element : (Collection<?>) value) {
                    if (element instanceof ClientFaultCause) {
                        causes.add((ClientFaultCause) element);
                    } else if (element instanceof String) {
                        causes.add(ClientFaultCause.valueOf(((String) element).trim()));
                    } else {
                        throw invalidOperationSettingValue(value, null);
                    }
                }
            } else {
                throw invalidOperationSettingValue(value, null);
            }
        } catch (IllegalArgumentException e) {
            throw invalidOperationSettingValue(value, e);
        }
        return causes;
    }

    private ClientException invalidOperationSettingValue(Object value, Throwable cause) {
        String expected = this == CLIENT_RETRY_ON_FAILURE
                ? "a List<ClientFaultCause> or a comma-separated list of ClientFaultCause names"
                : valueType.getSimpleName();
        String message = "Invalid value for operation setting '" + key + "': '" + value + "' ("
                + value.getClass().getSimpleName() + "), expected " + expected;
        return cause == null ? new ClientException(message) : new ClientException(message, cause);
    }

    public static Map<String, Object> parseConfigMap(Map<String, String> configMap) {
        return parseConfigMap(configMap, null);
    }

    /**
     * Checks a configuration map with the rules of {@link #parseConfigMap(Map)}, and returns the problems instead of
     * throwing an exception. A property has a problem when:
     * <ul>
     *     <li>its key is not the key of a constant and does not start with {@link #SERVER_SETTING_PREFIX},
     *     {@link #HTTP_HEADER_PREFIX} or the prefix of custom settings ({@link #CUSTOM_SETTINGS_PREFIX}, default
     *     {@code custom_}). The key is reported also when {@link #IGNORE_UNKNOWN_CONFIG_KEY} is {@code true};</li>
     *     <li>its value cannot be converted to the value type of its constant ({@link #parseValue(String)});</li>
     *     <li>it is {@link #SSL_CONTEXT}, also with a {@code null} value: a string cannot be an {@code SSLContext};</li>
     *     <li>it is {@link #CUSTOM_SETTINGS_PREFIX} and its value is empty;</li>
     *     <li>its key is {@code null}.</li>
     * </ul>
     * As for {@link Client.Builder#setOption(String, String)}, a property with a {@code null} value is not set, so it is
     * not checked. The classes of {@link #TYPE_HINT_MAPPING} are loaded but not initialized. Rules that combine more
     * than one property, for example the authentication options or SSL material together with an {@code SSLContext},
     * are not checked.
     * A Boolean value other than {@code true}, {@code 1} and {@code 0} converts to {@code false}, so it is not
     * reported. {@link Client.Builder#build()} and the transport also check some values that
     * {@link #parseValue(String)} accepts, and this method does not report them: for example a Boolean value other
     * than {@code true} and {@code false} (also {@code null}) for {@link #USE_SERVER_TIMEZONE}, a negative
     * {@link #SOCKET_OPERATION_TIMEOUT} or {@link #CONNECTION_TIMEOUT}, an empty {@link #SSL_MODE}, and a
     * {@link #PROXY_TYPE} other than {@code HTTP} or {@code SOCKS}.
     *
     * @param configMap configuration properties, by key
     * @return an unmodifiable map from the key of each property that has a problem to a description of the problem,
     *         sorted by key, with a {@code null} key first; an empty map when no property has a problem
     */
    public static Map<String, String> validateConfigMap(Map<String, String> configMap) {
        Map<String, String> problems = new TreeMap<>(Comparator.nullsFirst(Comparator.<String>naturalOrder()));
        Map<String, String> setProperties = new HashMap<>();
        for (Map.Entry<String, String> entry : configMap.entrySet()) {
            if (entry.getKey() == null) {
                problems.put(null, "The property name is null");
            } else if (entry.getKey().equals(SSL_CONTEXT.getKey())) {
                problems.put(SSL_CONTEXT.getKey(), "A string value cannot be an SSLContext. Use "
                        + "Client.Builder.setSSLContext(SSLContext)");
            } else if (entry.getValue() != null) {
                setProperties.put(entry.getKey(), entry.getValue());
            }
        }
        parseConfigMap(setProperties, problems);
        return Collections.unmodifiableMap(problems);
    }

    /**
     * Parses the configuration map. When {@code problems} is {@code null}, a problem throws an exception. Otherwise,
     * each problem is added to {@code problems} by key, and nothing is thrown.
     */
    private static Map<String, Object> parseConfigMap(Map<String, String> configMap, Map<String, String> problems) {
        Map<String, Object> parsedConfig = new HashMap<>();

        Map<String, String> tmpMap = new HashMap<>(configMap);

        for (ClientConfigProperties config : ClientConfigProperties.values()) {
            String value = tmpMap.remove(config.getKey());
            if (value != null) {
                Object parsedValue;
                try {
                    switch (config) {
                        case TYPE_HINT_MAPPING:
                            parsedValue = translateTypeHintMapping(value, problems == null);
                            break;
                        default:
                            parsedValue = config.parseValue(value);
                    }
                } catch (RuntimeException | LinkageError e) {
                    if (problems == null) {
                        throw e;
                    }
                    problems.put(config.getKey(), "Invalid value: "
                            + (e.getMessage() == null ? e.toString() : e.getMessage()));
                    continue;
                }
                if (parsedValue != null) {
                    parsedConfig.put(config.getKey(), parsedValue);
                }
            }
        }

        String customSettingsPrefix = configMap.getOrDefault(ClientConfigProperties.CUSTOM_SETTINGS_PREFIX.getKey(),
                CUSTOM_SETTINGS_PREFIX.getDefaultValue());
        if (customSettingsPrefix == null || customSettingsPrefix.isEmpty()) {
            String msg = ClientConfigProperties.CUSTOM_SETTINGS_PREFIX.getKey() + " must be not-blank";
            if (problems == null) {
                throw new ClientException(msg);
            }
            problems.put(CUSTOM_SETTINGS_PREFIX.getKey(), msg);
            customSettingsPrefix = null;
        }
        for (String key : new HashSet<>(tmpMap.keySet())) {
            if (key.startsWith(HTTP_HEADER_PREFIX) || key.startsWith(SERVER_SETTING_PREFIX)) {
                parsedConfig.put(key, tmpMap.remove(key));
            } else if (customSettingsPrefix != null && key.startsWith(customSettingsPrefix)) {
                parsedConfig.put(serverSetting(key), tmpMap.remove(key));
            }
        }

        tmpMap.remove(ClientConfigProperties.IGNORE_UNKNOWN_CONFIG_KEY);
        if (!tmpMap.isEmpty()) {
            if (problems != null) {
                for (String key : tmpMap.keySet()) {
                    problems.put(key, "Unknown and unmapped config property");
                }
                return parsedConfig;
            }
            String msg = "Unknown and unmapped config properties: " + tmpMap.keySet();
            if (Boolean.parseBoolean(String.valueOf(configMap.get(IGNORE_UNKNOWN_CONFIG_KEY)))) {
                LOG.warn(msg);
            } else {
                throw new ClientMisconfigurationException(msg);
            }
        }

        return parsedConfig;
    }


    /**
     * Converts given string to key value pairs.
     * This is very simple implementation that do not handle edge cases like
     * {@code k1=v1, ,k2=v2}
     *
     * @param str string
     * @return non-null key value pairs
     */
    public static Map<String, String> toKeyValuePairs(String str) {
        if (str == null || str.isEmpty()) {
            return Collections.emptyMap();
        }

        Map<String, String> map = new LinkedHashMap<>();
        String key = null;
        StringBuilder builder = new StringBuilder();
        for (int i = 0, len = str.length(); i < len; i++) {
            char ch = str.charAt(i);
            if (ch == '\\' && i + 1 < len) {
                ch = str.charAt(++i);
                builder.append(ch);
                continue;
            }

            if (Character.isWhitespace(ch)) {
                if (builder.length() > 0) {
                    builder.append(ch);
                }
            } else if (ch == '=' && key == null) {
                key = builder.toString().trim();
                builder.setLength(0);
            } else if (ch == ',' && key != null) {
                String value = builder.toString().trim();
                builder.setLength(0);
                if (!key.isEmpty() && !value.isEmpty()) {
                    map.put(key, value);
                }
                key = null;
            } else {
                builder.append(ch);
            }
        }

        if (key != null && builder.length() > 0) {
            String value = builder.toString().trim();
            if (!key.isEmpty() && !value.isEmpty()) {
                map.put(key, value);
            }
        }

        return Collections.unmodifiableMap(map);
    }



    /**
     * Inverse of {@link #toKeyValuePairs(String)}: escapes {@code \}, {@code ,} and {@code =} with {@code \} and
     * skips entries with a {@code null} key or value.
     */
    static String fromKeyValuePairs(Map<String, String> map) {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> entry : map.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                continue;
            }
            if (sb.length() > 0) {
                sb.append(',');
            }
            appendEscaped(sb, entry.getKey()).append('=');
            appendEscaped(sb, entry.getValue());
        }
        return sb.toString();
    }

    private static StringBuilder appendEscaped(StringBuilder sb, String str) {
        for (int i = 0; i < str.length(); i++) {
            char ch = str.charAt(i);
            if (ch == '\\' || ch == ',' || ch == '=') {
                sb.append('\\');
            }
            sb.append(ch);
        }
        return sb;
    }

    public static String mapToString(Map<?,?> map, Function<Object, String> valueConverter) {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            sb.append(entry.getKey()).append("=").append(valueConverter.apply(entry.getValue())).append(",");
        }

        if (sb.length() > 0) {
            sb.setLength(sb.length() - 1);
        }
        return sb.toString();
    }

    public static Map<ClickHouseDataType, Class<?>> translateTypeHintMapping(String mappingStr) {
        return translateTypeHintMapping(mappingStr, true);
    }

    /**
     * Translates a type-hint mapping. When {@code initialize} is {@code false}, the classes are loaded but not
     * initialized, so that a check of the mapping runs no code of the application.
     */
    private static Map<ClickHouseDataType, Class<?>> translateTypeHintMapping(String mappingStr, boolean initialize) {
        if (mappingStr == null || mappingStr.isEmpty()) {
            return AbstractBinaryFormatReader.NO_TYPE_HINT_MAPPING;
        }

        Map<String, String> mapping= ClientConfigProperties.toKeyValuePairs(mappingStr);
        Map<ClickHouseDataType, Class<?>> hintMapping = new HashMap<>();
        try {
            for (Map.Entry<String, String> entry : mapping.entrySet()) {
                hintMapping.put(ClickHouseDataType.of(entry.getKey()), initialize ? Class.forName(entry.getValue())
                        : Class.forName(entry.getValue(), false, ClientConfigProperties.class.getClassLoader()));
            }
        } catch (ClassNotFoundException e) {
            throw new ClientMisconfigurationException("Failed to translate type-hint mapping", e);
        }
        return hintMapping;
    }
}
