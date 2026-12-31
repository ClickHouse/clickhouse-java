package com.clickhouse.client.api;

import com.clickhouse.client.api.auth.AuthRefreshResult;
import com.clickhouse.client.api.auth.Token;
import com.clickhouse.client.api.auth.TokenProvider;
import com.clickhouse.client.api.auth.TokenProviderFactory;
import com.clickhouse.client.api.command.CommandResponse;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.data_formats.ClickHouseFormatReader;
import com.clickhouse.client.api.data_formats.NativeFormatReader;
import com.clickhouse.client.api.data_formats.RowBinaryFormatReader;
import com.clickhouse.client.api.data_formats.RowBinaryWithNamesAndTypesFormatReader;
import com.clickhouse.client.api.data_formats.RowBinaryWithNamesFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.data_formats.internal.MapBackedRecord;
import com.clickhouse.client.api.data_formats.internal.ProcessParser;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.enums.ProxyType;
import com.clickhouse.client.api.enums.SSLMode;
import com.clickhouse.client.api.http.ClickHouseHttpProto;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.internal.ClientStatisticsHolder;
import com.clickhouse.client.api.internal.ClientUtils;
import com.clickhouse.client.api.internal.CredentialsManager;
import com.clickhouse.client.api.internal.DataTypeConverter;
import com.clickhouse.client.api.internal.HttpAPIClientHelper;
import com.clickhouse.client.api.internal.MapUtils;
import com.clickhouse.client.api.internal.TableSchemaParser;
import com.clickhouse.client.api.internal.ValidationUtils;
import com.clickhouse.client.api.internal.Versions;
import com.clickhouse.client.api.internal.WorkloadIdentitySupport;
import com.clickhouse.client.api.metadata.ColumnToMethodMatchingStrategy;
import com.clickhouse.client.api.metadata.DefaultColumnToMethodMatchingStrategy;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.metrics.ClientMetrics;
import com.clickhouse.client.api.metrics.OperationMetrics;
import com.clickhouse.client.api.metrics.OperationType;
import com.clickhouse.client.api.observability.DefaultMetricsRecorder;
import com.clickhouse.client.api.observability.DefaultSpanRecorder;
import com.clickhouse.client.api.observability.MetricsRecorder;
import com.clickhouse.client.api.observability.Span;
import com.clickhouse.client.api.observability.SpanRecorder;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.api.query.Records;
import com.clickhouse.client.api.serde.DataSerializationException;
import com.clickhouse.client.api.serde.POJOFieldDeserializer;
import com.clickhouse.client.api.serde.POJOFieldSerializer;
import com.clickhouse.client.api.serde.POJOSerDe;
import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.client.api.transport.ClientNodeSelector;
import com.clickhouse.client.api.transport.Endpoint;
import com.clickhouse.client.api.transport.HttpEndpoint;
import com.clickhouse.client.api.transport.internal.TransportRequest;
import com.clickhouse.client.api.transport.internal.TransportResponse;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseFormat;
import com.google.common.collect.ImmutableList;
import net.jpountz.lz4.LZ4Factory;
import org.apache.hc.core5.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.time.Duration;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * <p>Client is the starting point for all interactions with ClickHouse. </p>
 *
 * <p>{@link Builder} is designed to construct a client object with required configuration:</p>
 * {@code
 *
 *  Client client = new Client.Builder()
 *        .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort())
 *        .addUsername("default")
 *        .build();
 *  }
 *
 *
 *
 * <p>When client object is created any operation method can be called on it:</p>
 * {@code
 *
 *  if (client.ping()) {
 *      QuerySettings settings = new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
 *      try (QueryResponse response = client.query("SELECT * FROM " + table, settings).get(10, TimeUnit.SECONDS)) {
 *          ...
 *      }
 *  }
 * }
 *
 *
 *
 * <p>Client is thread-safe. It uses exclusive set of object to perform an operation.
 * Exception is client global authentication configuration. Application should handle it in the way it is designed.</p>
 *
 */
public class Client implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(Client.class);

    private static final int REQ_REGISTRY_SIZE = 1000; // initial capacity hint for the ongoing-request registry, not a hard limit; no separate config needed.

    private HttpAPIClientHelper httpClientHelper = null;

    private final WorkloadIdentitySupport workloadIdentitySupport;

    private final List<Endpoint> endpoints;
    private final Map<String, Object> configuration;
    private final Session session;

    private final Map<String, String> readOnlyConfig;

    private final POJOSerDe pojoSerDe;

    private final ExecutorService sharedOperationExecutor;

    private final boolean isSharedOpExecutorOwned;

    private final Map<String, ClientStatisticsHolder> globalClientStats = new ConcurrentHashMap<>();

    private final Map<String, TableSchema> tableSchemaCache = new ConcurrentHashMap<>();

    private final Map<String, Boolean> tableSchemaHasDefaults = new ConcurrentHashMap<>();

    private final Map<ClickHouseDataType, Class<?>> typeHintMapping;

    private final ConcurrentHashMap<String, TransportRequest> ongoingRequests = new ConcurrentHashMap<>(REQ_REGISTRY_SIZE);

    // Server context
    private String dbUser;
    private String serverVersion;
    private final Object metricsRegistry;
    private LZ4Factory lz4Factory = null;
    private final Supplier<String> queryIdGenerator;
    private final ClientNodeSelector nodeSelector;
    private final CredentialsManager credentialsManager;

    private final boolean isTokenProviderOwned;

    /**
     * Recorder registered by an application; called first for every span the client starts, with
     * everything the client knows about the operation. Never {@code null} - it is
     * {@link DefaultSpanRecorder#NOOP} when observability is not configured, so no null check is
     * needed on the operation paths.
     */
    private final SpanRecorder spanRecorder;

    /**
     * Recorder registered by an application; called once for every operation the client completes,
     * with everything the client knows about it. Never {@code null} - it is
     * {@link DefaultMetricsRecorder#NOOP} when observability is not configured, so no null check is
     * needed on the operation paths.
     */
    private final MetricsRecorder metricsRecorder;

    private Client(Collection<Endpoint> endpoints, Map<String,String> configuration,
                   ExecutorService sharedOperationExecutor, ColumnToMethodMatchingStrategy columnToMethodMatchingStrategy,
                   Object metricsRegistry, Supplier<String> queryIdGenerator, CredentialsManager cManager,
                   boolean isTokenProviderOwned, SSLContext sslContext, SpanRecorder spanRecorder,
                   MetricsRecorder metricsRecorder) {
        Map<String, Object> parsedConfiguration = new ConcurrentHashMap<>(ClientConfigProperties.parseConfigMap(configuration));
        if (sslContext != null) {
            parsedConfiguration.put(ClientConfigProperties.SSL_CONTEXT.getKey(), sslContext);
        }
        this.credentialsManager = cManager;
        this.isTokenProviderOwned = isTokenProviderOwned;
        this.spanRecorder = Objects.requireNonNull(spanRecorder,
                "spanRecorder is required; use DefaultSpanRecorder.NOOP to record nothing");
        this.metricsRecorder = Objects.requireNonNull(metricsRecorder,
                "metricsRecorder is required; use DefaultMetricsRecorder.NOOP to record nothing");
        this.session = Session.extractFrom(parsedConfiguration);
        this.configuration = new ConcurrentHashMap<>(parsedConfiguration);
        this.readOnlyConfig = Collections.unmodifiableMap(configuration);
        this.metricsRegistry = metricsRegistry;
        this.queryIdGenerator = queryIdGenerator;

        // Serialization
        this.pojoSerDe = new POJOSerDe(columnToMethodMatchingStrategy);

        // Operation Execution
        boolean isAsyncEnabled = ClientConfigProperties.ASYNC_OPERATIONS.getOrDefault(this.configuration);

        if (isAsyncEnabled && sharedOperationExecutor == null) {
            this.isSharedOpExecutorOwned = true;
            this.sharedOperationExecutor = Executors.newCachedThreadPool(new DefaultThreadFactory("chc-operation"));
        } else {
            this.isSharedOpExecutorOwned = false;
            this.sharedOperationExecutor = sharedOperationExecutor;
        }

        // Transport
        ImmutableList.Builder<Endpoint> tmpEndpoints = ImmutableList.builder();
        boolean initSslContext = false;
        for (Endpoint ep : endpoints) {
            if (ep instanceof HttpEndpoint) {
                HttpEndpoint httpEndpoint = (HttpEndpoint) ep;
                if (httpEndpoint.isSecure()) {
                    initSslContext = true;
                }
                tmpEndpoints.add(httpEndpoint);
            } else {
                throw new ClientException("Unsupported endpoint type: " + ep.getClass().getName());
            }
        }

        this.endpoints = tmpEndpoints.build();
        this.nodeSelector = new ClientNodeSelector(this.endpoints);

        boolean useNativeCompression = !MapUtils.getFlag(configuration, ClientConfigProperties.DISABLE_NATIVE_COMPRESSION.getKey(), false);
        if (useNativeCompression) {
            this.lz4Factory = LZ4Factory.fastestInstance();
        } else {
            this.lz4Factory = LZ4Factory.fastestJavaInstance();
        }

        this.workloadIdentitySupport = new WorkloadIdentitySupport(this.configuration);
        this.httpClientHelper = new HttpAPIClientHelper(this.configuration, metricsRegistry, initSslContext, lz4Factory,
                this.spanRecorder, this.workloadIdentitySupport);
        this.serverVersion = configuration.getOrDefault(ClientConfigProperties.SERVER_VERSION.getKey(), "unknown");
        this.dbUser = configuration.getOrDefault(ClientConfigProperties.USER.getKey(), ClientConfigProperties.USER.getDefObjVal());
        this.typeHintMapping = (Map<ClickHouseDataType, Class<?>>) this.configuration.get(ClientConfigProperties.TYPE_HINT_MAPPING.getKey());
    }

    /**
     * Loads essential information about a server. Should be called after client creation.
     *
     */
    public void loadServerInfo() {
        try (QueryResponse response = this.query("SELECT currentUser() AS user, timezone() AS timezone, version() AS version LIMIT 1").get()) {
            try (ClickHouseBinaryFormatReader reader = this.newBinaryFormatReader(response)) {
                if (reader.next() != null) {
                    String tmpDbUser = reader.getString("user");
                    if (tmpDbUser != null && !tmpDbUser.isEmpty()) {
                        this.dbUser = tmpDbUser;
                    }
                    this.configuration.put(ClientConfigProperties.SERVER_TIMEZONE.getKey(),
                            ClientConfigProperties.SERVER_TIMEZONE.parseValue(reader.getString("timezone")));
                    serverVersion = reader.getString("version");
                }
            }
        } catch (Exception e) {
            throw new ClientException("Failed to get server info", e);
        }
    }

    /**
     * Returns default database name that will be used by operations if not specified.
     *
     * @return String - actual default database name.
     */
    public String getDefaultDatabase() {
        return (String) this.configuration.get(ClientConfigProperties.DATABASE.getKey());
    }

    /**
     * Frees the resources associated with the client.
     * <ul>
     *     <li>Shuts down the shared operation executor by calling {@code shutdownNow()}</li>
     * </ul>
     */
    @Override
    public void close() {
        if (isSharedOpExecutorOwned) {
            try {
                if (sharedOperationExecutor != null && !sharedOperationExecutor.isShutdown()) {
                    this.sharedOperationExecutor.shutdownNow();
                }
            } catch (Exception e) {
                LOG.warn("Failed to close shared operation executor", e);
            }
        } else {
            LOG.debug("Skip closing operation executor because not owned by client");
        }

        if (httpClientHelper != null) {
            httpClientHelper.close();
        }
        if (credentialsManager != null) {
            credentialsManager.close(isTokenProviderOwned);
        }
    }


    public static class Builder {
        private Set<Endpoint> endpoints;

        // Read-only configuration
        private Map<String, String> configuration;

        private ExecutorService sharedOperationExecutor = null;
        private ColumnToMethodMatchingStrategy columnToMethodMatchingStrategy;
        private Object metricRegistry = null;
        private Supplier<String> queryIdGenerator;
        private SSLContext sslContext = null;
        private TokenProvider tokenProvider = null;
        private TokenProviderFactory tokenProviderFactory = null;
        private boolean retryOnFailuresExplicitlySet = false;
        private SpanRecorder spanRecorder = DefaultSpanRecorder.NOOP;
        private MetricsRecorder metricsRecorder = DefaultMetricsRecorder.NOOP;

        // Trust/key material options that feed a context the client would otherwise build; none of them
        // may be combined with an application-supplied SSLContext (see build()).
        private static final ClientConfigProperties[] SSL_MATERIAL_PROPERTIES = {
                ClientConfigProperties.SSL_TRUST_STORE,
                ClientConfigProperties.SSL_KEYSTORE_TYPE,
                ClientConfigProperties.SSL_KEY_STORE_PASSWORD,
                ClientConfigProperties.SSL_KEY,
                ClientConfigProperties.CA_CERTIFICATE,
                ClientConfigProperties.SSL_CERTIFICATE,
        };
        // 1 MiB matches the ClickHouse HTTP response compression buffer (DBMS_DEFAULT_BUFFER_SIZE).
        private static final int MIN_COMPRESSION_BLOCK_SIZE = 1024 * 1024;
        private static final int MAX_COMPRESSION_BLOCK_SIZE = 0x40000000;

        public Builder() {
            this.endpoints = new LinkedHashSet<>();
            this.configuration = new HashMap<>();

            for (ClientConfigProperties p : ClientConfigProperties.values()) {
                if (p.getDefaultValue() != null) {
                    this.configuration.put(p.getKey(), p.getDefaultValue());
                }
            }

            allowBinaryReaderToReuseBuffers(false);
            columnToMethodMatchingStrategy = DefaultColumnToMethodMatchingStrategy.INSTANCE;
        }

        /**
         * Server address to which client may connect. If there are multiple endpoints then client will
         * connect to one of them.
         * Acceptable formats are:
         * <ul>
         *     <li>{@code http://localhost:8123}</li>
         *     <li>{@code https://localhost:8443}</li>
         *     <li>{@code http://localhost:8123/clickhouse} (with path for reverse proxy scenarios)</li>
         * </ul>
         *
         * @param endpoint - URL formatted string with protocol, host, port, and optional path.
         */
        public Builder addEndpoint(String endpoint) {
            try {
                return addEndpoint(new HttpEndpoint(endpoint));
            } catch (ValidationUtils.SettingsValidationException e) {
                throw e;
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Endpoint should be a valid URL string, but was " + endpoint, e);
            }
        }

        /**
         * Server address to which client may connect. If there are multiple endpoints then client will
         * connect to one of them.
         *
         * @param protocol - Endpoint protocol
         * @param host - Endpoint host
         * @param port - Endpoint port
         */
        public Builder addEndpoint(Protocol protocol, String host, int port, boolean secure) {
            return addEndpoint(protocol, host, port, secure, "/");
        }

        public Builder addEndpoint(Protocol protocol, String host, int port, boolean secure, String basePath) {
            ValidationUtils.checkNotNull(protocol, "protocol");
            ValidationUtils.checkNotNull(basePath, "basePath");

            if (protocol == Protocol.HTTP) {
                return addEndpoint(new HttpEndpoint(host, port, secure, basePath));
            } else {
                throw new IllegalArgumentException("Unsupported protocol: " + protocol);
            }
        }

        private Builder addEndpoint(Endpoint endpoint) {
            this.endpoints.add(endpoint);
            return this;
        }


        /**
         * Sets a configuration option. This method can be used to set any configuration option.
         * There is no specific validation is done on the key or value.
         *
         * @param key - configuration option name
         * @param value - configuration option value
         */
        public Builder setOption(String key, String value) {
            if (key.equals(ClientConfigProperties.SSL_CONTEXT.getKey())) {
                throw new ClientMisconfigurationException("'" + ClientConfigProperties.SSL_CONTEXT.getKey()
                        + "' cannot be set as a string; supply a javax.net.ssl.SSLContext object via "
                        + "Client.Builder.setSSLContext(...)");
            }
            if (key.equals(ClientConfigProperties.TOKEN_PROVIDER.getKey())) {
                throw new ClientMisconfigurationException("'" + ClientConfigProperties.TOKEN_PROVIDER.getKey()
                        + "' cannot be set as a string; supply a TokenProvider or TokenProviderFactory via "
                        + "Client.Builder.setTokenProvider(...)");
            }
            if (value == null) {
                this.configuration.remove(key);
            } else {
                this.configuration.put(key, value);
            }
            if (key.equals(ClientConfigProperties.PRODUCT_NAME.getKey())) {
                setClientName(value);
            }
            if (key.equals(ClientConfigProperties.BEARERTOKEN_AUTH.getKey())) {
                useBearerTokenAuth(value);
            }
            if (key.equals(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey())) {
                this.retryOnFailuresExplicitlySet = (value != null);
            }
            return this;
        }

        /**
         * Username for authentication with server. Required for all operations.
         * Same username will be used for all endpoints.
         *
         * @param username - a valid username
         */
        public Builder setUsername(String username) {
            this.configuration.put(ClientConfigProperties.USER.getKey(), username);
            return this;
        }

        /**
         * Password for authentication with server. Required for all operations.
         * Same password will be used for all endpoints.
         *
         * @param password - plain text password
         */
        public Builder setPassword(String password) {
            this.configuration.put(ClientConfigProperties.PASSWORD.getKey(), password);
            return this;
        }

        /**
         * Access token for authentication with server. Required for all operations.
         * Same access token will be used for all endpoints.
         *
         * @param accessToken - plain text access token
         */
        public Builder setAccessToken(String accessToken) {
            this.configuration.put(ClientConfigProperties.ACCESS_TOKEN.getKey(), accessToken);
            return this;
        }

        /**
         * Makes client to use SSL Client Certificate to authenticate with server.
         * Client certificate should be set as well. {@link Builder#setClientCertificate(String)}
         * @param useSSLAuthentication
         * @return
         */
        public Builder useSSLAuthentication(boolean useSSLAuthentication) {
            this.configuration.put(ClientConfigProperties.SSL_AUTH.getKey(), String.valueOf(useSSLAuthentication));
            return this;
        }

        /**
         * Configures client to use build-in connection pool
         * @param enable - if connection pool should be enabled
         * @return
         */
        public Builder enableConnectionPool(boolean enable) {
            this.configuration.put(ClientConfigProperties.CONNECTION_POOL_ENABLED.getKey(), String.valueOf(enable));
            return this;
        }

        /**
         * Default connection timeout in milliseconds. Timeout is applied to establish a connection.
         *
         * @param timeout - connection timeout in milliseconds
         */
        public Builder setConnectTimeout(long timeout) {
            this.configuration.put(ClientConfigProperties.CONNECTION_TIMEOUT.getKey(), String.valueOf(timeout));
            return this;
        }

        /**
         * Default connection timeout in milliseconds. Timeout is applied to establish a connection.
         *
         * @param timeout - connection timeout value
         * @param unit - time unit
         */
        public Builder setConnectTimeout(long timeout, ChronoUnit unit) {
            return this.setConnectTimeout(Duration.of(timeout, unit).toMillis());
        }

        /**
         * Set timeout for waiting a free connection from a pool when all connections are leased.
         * This configuration is important when need to fail fast in high concurrent scenarios.
         * Default is 10 s.
         * @param timeout - connection timeout in milliseconds
         * @param unit - time unit
         */
        public Builder setConnectionRequestTimeout(long timeout, ChronoUnit unit) {
            this.configuration.put(ClientConfigProperties.CONNECTION_REQUEST_TIMEOUT.getKey(), String.valueOf(Duration.of(timeout, unit).toMillis()));
            return this;
        }

        /**
         * Sets the maximum number of connections that can be opened at the same time to a single server. Limit is not
         * a hard stop. It is done to prevent threads stuck inside a connection pool waiting for a connection.
         * Default is 10. It is recommended to set a higher value for a high concurrent applications. It will let
         * more threads to get a connection and execute a query.
         *
         * @param maxConnections - maximum number of connections
         */
        public Builder setMaxConnections(int maxConnections) {
            this.configuration.put(ClientConfigProperties.HTTP_MAX_OPEN_CONNECTIONS.getKey(), String.valueOf(maxConnections));
            return this;
        }

        /**
         * Sets how long any connection would be considered as active and able for a lease.
         * After this time connection will be marked for sweep and will not be returned from a pool.
         * Has more effect than keep-alive timeout.
         * @param timeout - time in unit
         * @param unit - time unit
         * @return
         */
        public Builder setConnectionTTL(long timeout, ChronoUnit unit) {
            this.configuration.put(ClientConfigProperties.CONNECTION_TTL.getKey(), String.valueOf(Duration.of(timeout, unit).toMillis()));
            return this;
        }

        /**
         * Sets keep alive timeout for a connection to override server value. If set to -1 then server value will be used.
         * Default is -1.
         * Doesn't override connection TTL value.
         * {@see Client#setConnectionTTL}
         * @param timeout - time in unit
         * @param unit - time unit
         * @return
         */
        public Builder setKeepAliveTimeout(long timeout, ChronoUnit unit) {
            this.configuration.put(ClientConfigProperties.HTTP_KEEP_ALIVE_TIMEOUT.getKey(), String.valueOf(Duration.of(timeout, unit).toMillis()));
            return this;
        }

        /**
         * Sets strategy of how connections are reuse.
         * Default is {@link ConnectionReuseStrategy#FIFO} to evenly distribute load between them.
         *
         * @param strategy - strategy for connection reuse
         * @return
         */
        public Builder setConnectionReuseStrategy(ConnectionReuseStrategy strategy) {
            this.configuration.put(ClientConfigProperties.CONNECTION_REUSE_STRATEGY.getKey(), strategy.name());
            return this;
        }

        // SOCKET SETTINGS

        /**
         * Default socket timeout in milliseconds. Timeout is applied to read and write operations.
         *
         * @param timeout - socket timeout in milliseconds
         */
        public Builder setSocketTimeout(long timeout) {
            this.configuration.put(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey(), String.valueOf(timeout));
            return this;
        }

        /**
         * Default socket timeout in milliseconds. Timeout is applied to read and write operations.
         * Default is 0.
         *
         * @param timeout - socket timeout value
         * @param unit - time unit
         */
        public Builder setSocketTimeout(long timeout, ChronoUnit unit) {
            return this.setSocketTimeout(Duration.of(timeout, unit).toMillis());
        }

        /**
         * Socket receive buffer size in bytes (SO_RCVBUF). Not set by default: the operating system
         * sizes and auto-tunes the buffer. Calling this method disables that auto-tuning and is not
         * recommended unless a measurement shows a benefit. The value is also capped by the operating
         * system limits, so a large value may have no effect.
         *
         * @param size - socket receive buffer size in bytes
         */
        public Builder setSocketRcvbuf(long size) {
            this.configuration.put(ClientConfigProperties.SOCKET_RCVBUF_OPT.getKey(), String.valueOf(size));
            return this;
        }

        /**
         * Socket send buffer size in bytes (SO_SNDBUF). Not set by default: the operating system
         * sizes and auto-tunes the buffer. Calling this method disables that auto-tuning and is not
         * recommended unless a measurement shows a benefit. The value is also capped by the operating
         * system limits, so a large value may have no effect.
         *
         * @param size - socket send buffer size in bytes
         */
        public Builder setSocketSndbuf(long size) {
            this.configuration.put(ClientConfigProperties.SOCKET_SNDBUF_OPT.getKey(), String.valueOf(size));
            return this;
        }

        /**
         * Default socket reuse address option.
         *
         * @param value - socket reuse address option
         */
        public Builder setSocketReuseAddress(boolean value) {
            this.configuration.put(ClientConfigProperties.SOCKET_REUSEADDR_OPT.getKey(), String.valueOf(value));
            return this;
        }

        /**
         * Default socket keep alive option.If set to true socket will be kept alive
         * until terminated by one of the parties.
         *
         * @param value - socket keep alive option
         */
        public Builder setSocketKeepAlive(boolean value) {
            this.configuration.put(ClientConfigProperties.SOCKET_KEEPALIVE_OPT.getKey(), String.valueOf(value));
            return this;
        }

        /**
         * Default socket tcp_no_delay option. If set to true, disables Nagle's algorithm.
         *
         * @param value - socket tcp no delay option
         */
        public Builder setSocketTcpNodelay(boolean value) {
            this.configuration.put(ClientConfigProperties.SOCKET_TCP_NO_DELAY_OPT.getKey(), String.valueOf(value));
            return this;
        }

        /**
         * Default socket linger option. If set to true, socket will linger for the specified time.
         *
         * @param secondsToWait - socket linger time in seconds
         */
        public Builder setSocketLinger(int secondsToWait) {
            this.configuration.put(ClientConfigProperties.SOCKET_LINGER_OPT.getKey(), String.valueOf(secondsToWait));
            return this;
        }

        /**
         * Server response compression. If set to true server will compress the response.
         * Has most effect for read operations. Default is true.
         *
         * @param enabled - indicates if server response compression is enabled
         */
        public Builder compressServerResponse(boolean enabled) {
            this.configuration.put(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), String.valueOf(enabled));
            return this;
        }

        /**
         * Client request compression. If set to true client will compress the request.
         * Has most effect for write operations. Default is false.
         *
         * @param enabled - indicates if client request compression is enabled
         */
        public Builder compressClientRequest(boolean enabled) {
            this.configuration.put(ClientConfigProperties.COMPRESS_CLIENT_REQUEST.getKey(), String.valueOf(enabled));
            return this;
        }

        /**
         * Configures the client to use HTTP compression. In this case compression is controlled by
         * http headers. Client compression will set {@code Content-Encoding: lz4} header and server
         * compression will set {@code Accept-Encoding: lz4} header. Default is false.
         *
         * @param enabled - indicates if http compression is enabled
         * @return
         */
        public Builder useHttpCompression(boolean enabled) {
            this.configuration.put(ClientConfigProperties.USE_HTTP_COMPRESSION.getKey(), String.valueOf(enabled));
            return this;
        }

        /**
         * Tell client that compression will be handled by application.
         * @param enabled - indicates that feature is enabled.
         * @return
         */
        public Builder appCompressedData(boolean enabled) {
            this.configuration.put(ClientConfigProperties.APP_COMPRESSED_DATA.getKey(), String.valueOf(enabled));
            return this;
        }

        /**
         * Sets buffer size for uncompressed data in LZ4 compression.
         * For outgoing data it is the size of a buffer that will be compressed.
         * For incoming data it is the size of a buffer that will be decompressed.
         *
         * @param size - size of the buffer in bytes
         * @return
         */
        public Builder setLZ4UncompressedBufferSize(int size) {
            this.configuration.put(ClientConfigProperties.COMPRESSION_LZ4_UNCOMPRESSED_BUF_SIZE.getKey(), String.valueOf(size));
            return this;
        }

        /**
         * Sets the maximum uncompressed native block size that the client will accept while reading.
         * The compressed block size is bounded by the codec worst-case expansion for this limit
         * (capped at the 1 GiB ClickHouse protocol limit). The default is 64 MiB. Allowed values
         * are 1 MiB through 1 GiB.
         *
         * @param size maximum uncompressed block size in bytes
         * @return this builder
         */
        public Builder setMaxCompressionBlockSize(int size) {
            ValidationUtils.checkRange(size, MIN_COMPRESSION_BLOCK_SIZE, MAX_COMPRESSION_BLOCK_SIZE,
                    ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey());
            this.configuration.put(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey(), String.valueOf(size));
            return this;
        }

        /**
         * Disable native compression. If set to true then native compression will be disabled.
         * If from some reason the native compressor is not working then it can be disabled.
         * @param disable
         * @return
         */
        public Builder disableNativeCompression(boolean disable) {
            this.configuration.put(ClientConfigProperties.DISABLE_NATIVE_COMPRESSION.getKey(), String.valueOf(disable));
            return this;
        }

        /**
         * Sets the default database name that will be used by operations if not specified.
         * @param database - actual default database name.
         */
        public Builder setDefaultDatabase(String database) {
            this.configuration.put(ClientConfigProperties.DATABASE.getKey(), database);
            return this;
        }

        public Builder addProxy(ProxyType type, String host, int port) {
            ValidationUtils.checkNotNull(type, "type");
            ValidationUtils.checkNonBlank(host, "host");
            ValidationUtils.checkRange(port, 1, ValidationUtils.TCP_PORT_NUMBER_MAX, "port");

            this.configuration.put(ClientConfigProperties.PROXY_TYPE.getKey(), type.name());
            this.configuration.put(ClientConfigProperties.PROXY_HOST.getKey(), host);
            this.configuration.put(ClientConfigProperties.PROXY_PORT.getKey(), String.valueOf(port));
            return this;
        }

        public Builder setProxyCredentials(String user, String pass) {
            this.configuration.put("proxy_user", user);
            this.configuration.put("proxy_password", pass);
            return this;
        }

        /**
         * Sets the maximum time for operation to complete. By default, it is unlimited.
         * Value is saved in milliseconds always.
         *
         * @param timeout value of the timeout
         * @param timeUnit time unit of the timeout value
         * @return this instance
         */
        public Builder setExecutionTimeout(long timeout, ChronoUnit timeUnit) {
            this.configuration.put(ClientConfigProperties.MAX_EXECUTION_TIME.getKey(), String.valueOf(Duration.of(timeout, timeUnit).toMillis()));
            return this;
        }

        public Builder setHttpCookiesEnabled(boolean enabled) {
            //TODO: extract to settings string constants
            this.configuration.put("client.http.cookies_enabled", String.valueOf(enabled));
            return this;
        }

        /**
         * Defines path to the trust store file. It cannot be combined with
         * certificates. Either trust store or certificates should be used.
         * {@see setSSLTrustStorePassword} and {@see setSSLTrustStoreType}
         * @param path
         * @return
         */
        public Builder setSSLTrustStore(String path) {
            this.configuration.put(ClientConfigProperties.SSL_TRUST_STORE.getKey(), path);
            return this;
        }

        /**
         * Password for the SSL Trust Store.
         *
         * @param password
         * @return
         */
        public Builder setSSLTrustStorePassword(String password) {
            this.configuration.put(ClientConfigProperties.SSL_KEY_STORE_PASSWORD.getKey(), password);
            return this;
        }

        /**
         * Type of the SSL Trust Store. Usually JKS
         *
         * @param type
         * @return
         */
        public Builder setSSLTrustStoreType(String type) {
            this.configuration.put(ClientConfigProperties.SSL_KEYSTORE_TYPE.getKey(), type);
            return this;
        }

        /**
         * Defines path to the key store file. It cannot be combined with
         * certificates. Either key store or certificates should be used.
         *
         * {@see setSSLKeyStorePassword} and {@see setSSLKeyStoreType}
         * @param path
         * @return
         */
        public Builder setRootCertificate(String path) {
            this.configuration.put(ClientConfigProperties.CA_CERTIFICATE.getKey(), path);
            return this;
        }

        /**
         * Client certificate for mTLS.
         * @param path
         * @return
         */
        public Builder setClientCertificate(String path) {
            this.configuration.put(ClientConfigProperties.SSL_CERTIFICATE.getKey(), path);
            return this;
        }

        /**
         * Client key for mTLS.
         * @param path
         * @return
         */
        public Builder setClientKey(String path) {
            this.configuration.put(ClientConfigProperties.SSL_KEY.getKey(), path);
            return this;
        }

        /**
         * Defines how strictly the client verifies a server identity on secure connections.
         *
         * <p>Supported modes:</p>
         * <ul>
         *     <li>{@link SSLMode#DISABLED} - SSL is not used; only meaningful with plain protocols</li>
         *     <li>{@link SSLMode#TRUST} - encrypt, but accept any server certificate and skip
         *     hostname verification; a configured trust store or CA certificate is ignored (a warning
         *     is logged), while a client certificate/key is still applied for mTLS</li>
         *     <li>{@link SSLMode#VERIFY_CA} - validate the server certificate chain, but skip
         *     hostname verification</li>
         *     <li>{@link SSLMode#STRICT} - full verification of the certificate chain and the
         *     hostname (default)</li>
         * </ul>
         *
         * <p>The mode applies only when a secure protocol is in use - for the HTTP transport that
         * means an {@code https://} endpoint. Setting any mode does <b>not</b> make the client use
         * encryption on a plain HTTP endpoint: the endpoint scheme always decides whether the
         * connection is encrypted.</p>
         *
         * @param sslMode ssl mode
         * @return same instance of the builder
         */
        public Builder setSSLMode(SSLMode sslMode) {
            this.configuration.put(ClientConfigProperties.SSL_MODE.getKey(), sslMode.name());
            return this;
        }

        /**
         * Restricts the TLS cipher suites the client may negotiate on secure connections. When set, only
         * the listed cipher suites are enabled on the SSL socket (subject to what the JVM and the server
         * support); when not set, the transport defaults are used (Apache HttpClient enables the JVM's
         * default suites minus those it considers weak). Suite names use the standard JSSE names, for
         * example {@code TLS_AES_256_GCM_SHA384}.
         *
         * @param cipherSuites cipher suite names to enable
         * @return same instance of the builder
         */
        public Builder setSSLCipherSuites(String... cipherSuites) {
            this.configuration.put(ClientConfigProperties.SSL_CIPHER_SUITES.getKey(),
                    ClientConfigProperties.commaSeparated(Arrays.asList(cipherSuites)));
            return this;
        }

        /**
         * Supplies a pre-built {@link SSLContext}. When set, it is used as is instead of a context built
         * from the configured trust/key material (which then cannot be set alongside it). {@link SSLMode}
         * still applies, but only to server hostname verification: {@link SSLMode#STRICT} (default) enforces
         * it while {@link SSLMode#TRUST} and {@link SSLMode#VERIFY_CA} skip it.
         *
         * @param sslContext a fully configured SSL context; {@code null} clears any previously set context
         * @return same instance of the builder
         */
        public Builder setSSLContext(SSLContext sslContext) {
            this.sslContext = sslContext;
            return this;
        }

        /**
         * Configures a caller-owned {@link TokenProvider} for dynamic bearer token authentication.
         *
         * <p>The provider may be shared across multiple {@code Client} instances and is not closed when
         * {@link Client#close()} runs. Unless {@link #retryOnFailures(ClientFaultCause...)} or
         * {@code client_retry_on_failures} is configured explicitly, {@link ClientFaultCause#AuthFailed}
         * is added to the retry causes automatically. An authentication retry counts toward the configured
         * {@code retry} limit, so increase {@link #setMaxRetries(int)} if you also need network retries.
         * Calling this method replaces any previously configured {@link TokenProviderFactory}.</p>
         *
         * @param tokenProvider non-null token provider
         * @return same instance of the builder
         */
        public Builder setTokenProvider(TokenProvider tokenProvider) {
            this.tokenProvider = Objects.requireNonNull(tokenProvider, "tokenProvider cannot be null");
            this.tokenProviderFactory = null;
            return this;
        }

        /**
         * Configures a {@link TokenProviderFactory} that creates a client-owned {@link TokenProvider}
         * during {@link #build()}.
         *
         * <p>The created provider is closed automatically when {@link Client#close()} runs (or if
         * {@link #build()} fails after creating it). Unless {@link #retryOnFailures(ClientFaultCause...)} or
         * {@code client_retry_on_failures} is configured explicitly, {@link ClientFaultCause#AuthFailed}
         * is added to the retry causes automatically. An authentication retry counts toward the configured
         * {@code retry} limit, so increase {@link #setMaxRetries(int)} if you also need network retries.
         * Calling this method replaces any previously configured {@link TokenProvider}.</p>
         *
         * @param tokenProviderFactory non-null token provider factory
         * @return same instance of the builder
         */
        public Builder setTokenProvider(TokenProviderFactory tokenProviderFactory) {
            this.tokenProviderFactory = Objects.requireNonNull(tokenProviderFactory,
                    "tokenProviderFactory cannot be null");
            this.tokenProvider = null;
            return this;
        }

        /**
         * Configure client to use server timezone for date/datetime columns. Default is true.
         * If this options is selected then server timezone should be set as well.
         *
         * @param useServerTimeZone - if to use server timezone
         * @return
         */
        public Builder useServerTimeZone(boolean useServerTimeZone) {
            this.configuration.put(ClientConfigProperties.USE_SERVER_TIMEZONE.getKey(), String.valueOf(useServerTimeZone));
            return this;
        }

        /**
         * Configure client to use specified timezone. If set using server TimeZone should be
         * set to false
         *
         * @param timeZone
         * @return
         */
        public Builder useTimeZone(String timeZone) {
            this.configuration.put(ClientConfigProperties.USE_TIMEZONE.getKey(), timeZone);
            // switch using server timezone to false
            this.configuration.put(ClientConfigProperties.USE_SERVER_TIMEZONE.getKey(), String.valueOf(Boolean.FALSE));
            return this;
        }

        /**
         * Specify server timezone to use. If not set then UTC will be used.
         *
         * @param timeZone - server timezone
         * @return
         */
        public Builder setServerTimeZone(String timeZone) {
            this.configuration.put(ClientConfigProperties.SERVER_TIMEZONE.getKey(), timeZone);
            return this;
        }

        /**
         * Configures client to execute requests in a separate thread. By default, operations (query, insert)
         * are executed in the same thread as the caller.
         * It is possible to set a shared executor for all operations. See {@link #setSharedOperationExecutor(ExecutorService)}
         *
         * Note: Async operations a using executor what expects having a queue of tasks for a pool of executors.
         * The queue size limit is small it may quickly become a problem for scheduling new tasks.
         *
         * @param async - if to use async requests
         * @return
         */
        public Builder useAsyncRequests(boolean async) {
            this.configuration.put(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), String.valueOf(async));
            return this;
        }

        /**
         * Sets an executor for running operations. If async operations are enabled and no executor is specified
         * client will create a default executor.
         * Executor will stay running after {@code Client#close() } is called. It is application responsibility to close
         * the executor.
         * @param executorService - executor service for async operations
         * @return
         */
        public Builder setSharedOperationExecutor(ExecutorService executorService) {
            this.sharedOperationExecutor = executorService;
            return this;
        }

        /**
         * Set size of a buffers that are used to read/write data from the server. It is mainly used to copy data from
         * a socket to application memory and visa-versa. Setting is applied for both read and write operations.
         * Default is 300,000 bytes.
         *
         * @param size - size in bytes
         * @return
         */
        public Builder setClientNetworkBufferSize(int size) {
            this.configuration.put(ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getKey(), String.valueOf(size));
            return this;
        }


        /**
         * Sets list of causes that should be retried on.
         * Default {@code [NoHttpResponse, ConnectTimeout, ConnectionRequestTimeout, ServerRetryable]}
         * Use {@link ClientFaultCause#None} to disable retries.
         * A retry can run a write statement two times, because the server can have run the first request (for
         * example after {@link ClientFaultCause#NoHttpResponse}). The settings of one operation can turn off its
         * retries: see {@link ClientFaultCause#NoHttpResponse}.
         *
         * @param causes - list of causes
         * @return
         */
        public Builder retryOnFailures(ClientFaultCause ...causes) {
            StringJoiner joiner = new StringJoiner(VALUES_LIST_DELIMITER);
            for (ClientFaultCause cause : causes) {
                joiner.add(cause.name());
            }
            this.configuration.put(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(), joiner.toString());
            this.retryOnFailuresExplicitlySet = true;
            return this;
        }

        public Builder setMaxRetries(int maxRetries) {
            this.configuration.put(ClientConfigProperties.RETRY_ON_FAILURE.getKey(), String.valueOf(maxRetries));
            return this;
        }

        /**
         * Configures client to reuse allocated byte buffers for numbers. It affects how binary format reader is working.
         * If set to 'true' then {@link  Client#newBinaryFormatReader(QueryResponse)} will construct reader that will
         * reuse buffers for numbers. It improves performance for large datasets by reducing number of allocations
         * (therefore GC pressure).
         * Enabling this feature is safe because each reader suppose to be used by a single thread and readers are not reused.
         *
         * Default is false.
         * @param reuse - if to reuse buffers
         * @return
         */
        public Builder allowBinaryReaderToReuseBuffers(boolean reuse) {
            this.configuration.put(ClientConfigProperties.BINARY_READER_USE_PREALLOCATED_BUFFERS.getKey(), String.valueOf(reuse));
            return this;
        }

        /**
         * Defines list of headers that should be sent with each request. The Client will use a header value
         * defined in {@code headers} instead of any other.
         * Operation settings may override these headers.
         * The {@code User-Agent} header is different: the client adds its own part to the end of the value. To identify
         * the application, use {@link #setClientName(String)} instead of the {@code User-Agent} header.
         *
         * @see InsertSettings#httpHeaders(Map)
         * @see QuerySettings#httpHeaders(Map)
         * @see CommandSettings#httpHeaders(Map)
         * @param key - a name of the header.
         * @param value - a value of the header.
         * @return same instance of the builder
         */
        public Builder httpHeader(String key, String value) {
            this.configuration.put(ClientConfigProperties.httpHeader(key), value);
            return this;
        }

        /**
         * {@see #httpHeader(String, String)} but for multiple values.
         * @param key - name of the header
         * @param values - collection of values
         * @return same instance of the builder
         */
        public Builder httpHeader(String key, Collection<String> values) {
            this.configuration.put(ClientConfigProperties.httpHeader(key), ClientConfigProperties.commaSeparated(values));
            return this;
        }

        /**
         * {@see #httpHeader(String, String)} but for multiple headers.
         * @param headers - map of headers
         * @return same instance of the builder
         */
        public Builder httpHeaders(Map<String, String> headers) {
            headers.forEach(this::httpHeader);
            return this;
        }

        /**
         * Defines list of server settings that should be sent with each request. The Client will use a setting value
         * defined in {@code settings} instead of any other.
         * Operation settings may override these values.
         *
         * @see InsertSettings#serverSetting(String, String) (Map)
         * @see QuerySettings#serverSetting(String, String) (Map)
         * @see CommandSettings#serverSetting(String, String) (Map)
         * @param name - name of the setting without special prefix
         * @param value - value of the setting
         * @return same instance of the builder
         */
        public Builder serverSetting(String name, String value) {
            this.configuration.put(ClientConfigProperties.SERVER_SETTING_PREFIX + name, value);
            return this;
        }

        /**
         * {@see #serverSetting(String, String)} but for multiple values.
         * @param name - name of the setting without special prefix
         * @param values - collection of values
         * @return same instance of the builder
         */
        public Builder serverSetting(String name,  Collection<String> values) {
            this.configuration.put(ClientConfigProperties.SERVER_SETTING_PREFIX + name, ClientConfigProperties.commaSeparated(values));
            return this;
        }

        /**
         * Sets ClickHouse session id to be sent with each request.
         */
        public Builder setSessionId(String sessionId) {
            ValidationUtils.checkNonBlank(sessionId, ClickHouseHttpProto.QPARAM_SESSION_ID);
            return serverSetting(ClickHouseHttpProto.QPARAM_SESSION_ID, sessionId);
        }

        /**
         * Sets ClickHouse session check flag to be sent with each request.
         */
        public Builder setSessionCheck(boolean sessionCheck) {
            return serverSetting(ClickHouseHttpProto.QPARAM_SESSION_CHECK, sessionCheck ? "1" : "0");
        }

        /**
         * Sets ClickHouse session timeout in seconds to be sent with each request.
         */
        public Builder setSessionTimeout(int timeoutInSeconds) {
            ValidationUtils.checkPositive(timeoutInSeconds, ClickHouseHttpProto.QPARAM_SESSION_TIMEOUT);
            return serverSetting(ClickHouseHttpProto.QPARAM_SESSION_TIMEOUT, String.valueOf(timeoutInSeconds));
        }

        /**
         * Sets ClickHouse session timezone to be sent with each request.
         */
        public Builder setSessionTimezone(String timezone) {
            ValidationUtils.checkNonBlank(timezone, ClickHouseHttpProto.QPARAM_SESSION_TIMEZONE);
            return serverSetting(ClickHouseHttpProto.QPARAM_SESSION_TIMEZONE, timezone);
        }

        public Builder use(Session session) {
            ValidationUtils.checkNotNull(session, "session");
            if (session.getSessionId() != null) {
                setSessionId(session.getSessionId());
            }
            if (session.getSessionCheck() != null) {
                setSessionCheck(session.getSessionCheck());
            }
            if (session.getSessionTimeout() != null) {
                setSessionTimeout(session.getSessionTimeout());
            }
            if (session.getSessionTimezone() != null) {
                setSessionTimezone(session.getSessionTimezone());
            }
            return this;
        }

        /**
         * Sets column to method matching strategy. It is used while registering POJO serializers and deserializers.
         * Default is {@link DefaultColumnToMethodMatchingStrategy}.
         *
         * @param strategy - matching strategy
         * @return same instance of the builder
         */
        public Builder columnToMethodMatchingStrategy(ColumnToMethodMatchingStrategy strategy) {
            this.columnToMethodMatchingStrategy = strategy;
            return this;
        }

        /**
         * Whether to use HTTP basic authentication. Default value is true.
         * Password that contain UTF8 characters may not be passed through http headers and BASIC authentication
         * is the only option here.
         * @param useBasicAuth - indicates if basic authentication should be used
         * @return same instance of the builder
         */
        public Builder useHTTPBasicAuth(boolean useBasicAuth) {
            this.configuration.put(ClientConfigProperties.HTTP_USE_BASIC_AUTH.getKey(), String.valueOf(useBasicAuth));
            return this;
        }

        /**
         * Sets the client name, which identifies the application to the server. The client sends it in the
         * {@code User-Agent} header, before its own part {@code clickhouse-java-v2/<version> (...)}. The server records
         * the header in the {@code http_user_agent} column of {@code system.query_log}.
         * <p>
         * To identify the application, set the client name. Do not set the {@code User-Agent} header with
         * {@link #httpHeader(String, String)}: a custom {@code User-Agent} header replaces the client name.
         * <p>
         * This method does not change the client metadata. To also add key/value pairs to the {@code User-Agent}
         * header, use {@link #setClientName(String, Map)}.
         *
         * @param clientName - client application name, for example {@code my-app/1.0}
         * @return same instance of the builder
         */
        public Builder setClientName(String clientName) {
            this.configuration.put(ClientConfigProperties.CLIENT_NAME.getKey(), clientName);
            return this;
        }

        /**
         * Sets the client name and the client metadata, which identify the application to the server. See
         * {@link #setClientName(String)} for the client name. The client adds the metadata to the comment group of the
         * {@code User-Agent} header, in the iteration order of {@code metadata}, and then its own {@code lv},
         * {@code os}, {@code arch} (CPU architecture) and {@code hc} (HTTP client) entries if the metadata does not set
         * these keys. For example, the client name {@code my-app/1.0} and the metadata {@code fv=flink/2.0.0} and
         * {@code api=table} give {@code my-app/1.0 clickhouse-java-v2/<version> (fv:flink/2.0.0; api:table;
         * lv:java/<java.version>; os:<os.name>; arch:<os.arch>; hc:ahc_<Apache HttpClient version>)}.
         * <p>
         * Keys and values are trimmed, and entries with a {@code null} or empty key or value are ignored. Keys and
         * values must be printable ASCII, a key must not contain spaces or any of {@code :;(),=}, and a value must not
         * contain any of {@code ;()}; otherwise {@link #build()} throws {@link ClientMisconfigurationException}. The
         * metadata is a client-level setting: it is kept when the client name changes with
         * {@link Client#updateClientName(String)}.
         *
         * @param clientName - client application name, for example {@code my-app/1.0}
         * @param metadata - key/value pairs; {@code null} or empty removes the previously set metadata
         * @return same instance of the builder
         * @see ClientConfigProperties#CLIENT_ID_METADATA
         */
        public Builder setClientName(String clientName, Map<String, String> metadata) {
            setClientName(clientName);
            if (metadata == null || metadata.isEmpty()) {
                this.configuration.remove(ClientConfigProperties.CLIENT_ID_METADATA.getKey());
            } else {
                this.configuration.put(ClientConfigProperties.CLIENT_ID_METADATA.getKey(),
                        ClientConfigProperties.fromKeyValuePairs(metadata));
            }
            return this;
        }

        /**
         * Sets client options from provided map. Values are copied as is
         * @param options - map of client options
         * @return same instance of the builder
         */
        public Builder setOptions(Map<String, String> options) {
            for (Map.Entry<String, String> entry : options.entrySet()) {
                setOption(entry.getKey(), entry.getValue());
            }
            return this;
        }

        /**
         * Specifies whether to use Bearer Authentication and what token to use.
         * The token will be sent as is, so it should be encoded before passing to this method.
         *
         * @param bearerToken - token to use (without {@code Bearer} prefix)
         * @return same instance of the builder
         */
        public Builder useBearerTokenAuth(String bearerToken) {
            // Most JWT libraries (https://jwt.io/libraries?language=Java) compact tokens in proper way
            // Bearer token in subset of access token
            setAccessToken(CredentialsManager.AUTH_HEADER_BEARER_PREFIX + bearerToken);
            return this;
        }

        /**
         * Registers http client metrics with MeterRegistry.
         *
         * @param registry - metrics registry
         * @param name - name of metrics group
         * @return same instance of the builder
         */
        public Builder registerClientMetrics(Object registry, String name) {
            this.metricRegistry = registry;
            this.configuration.put(ClientConfigProperties.METRICS_GROUP_NAME.getKey(), name);
            return this;
        }

        /**
         * Sets server version that the client is interacting with.
         *
         * @param serverVersion - ClickHouse server version
         * @return same instance of the builder
         */
        public Builder setServerVersion(String serverVersion) {
            this.configuration.put(ClientConfigProperties.SERVER_VERSION.getKey(), serverVersion);
            return this;
        }

        /**
         * Defines mapping between ClickHouse data type and target Java type
         * Used by binary readers to convert values into desired Java type.
         * @param typeHintMapping - map between ClickHouse data type and Java class
         * @return this builder instance
         */
        public Builder typeHintMapping(Map<ClickHouseDataType, Class<?>> typeHintMapping) {
            this.configuration.put(ClientConfigProperties.TYPE_HINT_MAPPING.getKey(),
                    ClientConfigProperties.mapToString(typeHintMapping, (v) -> {
                        return ((Class<?>) v).getName();
                    }));
            return this;
        }

        /**
         * Enables reading {@code String} and {@code FixedString} columns into an intermediate {@code byte[]}
         * (a new array each time) instead of decoding them into a {@link String}. This improves working with
         * large strings and allows {@link ClickHouseFormatReader#getByteArray} to be used more effectively. Can also be configured
         * per operation.
         *
         * @param enable - if the feature is enabled
         * @return this builder instance
         */
        public Builder binaryStringSupport(boolean enable) {
            this.configuration.put(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), String.valueOf(enable));
            return this;
        }


        /**
         * SNI SSL parameter that will be set for each outbound SSL socket.
         * SNI stands for Server Name Indication - an extension to the TLS protocol that allows multiple domains to share the same IP address.
         *
         * @param sni - SNI parameter
         * @return this builder instance
         */
        public Builder sslSocketSNI(String sni) {
            this.configuration.put(ClientConfigProperties.SSL_SOCKET_SNI.getKey(), sni);
            return this;
        }

        /**
         * Make sending statement parameters as HTTP Form data (in the body of a request).
         * Note: work only with Server side compression. If client compression is enabled it will be disabled
         * for query requests with parameters. It is because each parameter is sent as part of multipart content
         * what would require compressions of them separately.
         *
         * @param enable - if feature enabled
         * @return this builder instance
         */
        public Builder useHttpFormDataForQuery(boolean enable) {
            this.configuration.put(ClientConfigProperties.HTTP_SEND_PARAMS_IN_BODY.getKey(), String.valueOf(enable));
            return this;
        }

        /**
         * Sets query id generator. Will be used when operation settings (InsertSettings, QuerySettings) do not have query id set.
         * @param supplier
         * @return
         */
        public Builder setQueryIdGenerator(Supplier<String> supplier) {
            this.queryIdGenerator = supplier;
            return this;
        }

        /**
         * <p>Registers a {@link SpanRecorder} that observes client operations and the transport
         * requests made for them. Each operation (query, command, insert, ping, table-schema
         * lookup) produces one operation span, and every request attempt made for it - including
         * retries - produces a child request span.</p>
         *
         * <p>When no recorder is set nothing is recorded and no span-related work is done. The
         * default is {@link DefaultSpanRecorder#NOOP}, so registering that recorder is how an
         * application asks for nothing to be recorded; {@code null} is rejected because it is a
         * configuration error rather than a way to disable recording.</p>
         *
         * @param spanRecorder - recorder to notify; must not be {@code null}
         * @return same instance of the builder
         * @throws NullPointerException when {@code spanRecorder} is {@code null}
         */
        public Builder setSpanRecorder(SpanRecorder spanRecorder) {
            this.spanRecorder = Objects.requireNonNull(spanRecorder,
                    "spanRecorder is required; use DefaultSpanRecorder.NOOP to record nothing");
            return this;
        }

        /**
         * <p>Registers a {@link MetricsRecorder} that receives the metrics of client operations, so
         * an application can export them to any metrics backend. Each completed operation (query,
         * command, insert, ping, table-schema lookup) reports one success or one failure event, and
         * every retried attempt reports a retry event.</p>
         *
         * <p>When no recorder is set nothing is recorded and no metrics-related work is done. The
         * default is {@link DefaultMetricsRecorder#NOOP}, so registering that recorder is how an
         * application asks for nothing to be recorded; {@code null} is rejected because it is a
         * configuration error rather than a way to disable recording.</p>
         *
         * @param metricsRecorder - recorder to notify; must not be {@code null}
         * @return same instance of the builder
         * @throws NullPointerException when {@code metricsRecorder} is {@code null}
         */
        public Builder setMetricsRecorder(MetricsRecorder metricsRecorder) {
            this.metricsRecorder = Objects.requireNonNull(metricsRecorder,
                    "metricsRecorder is required; use DefaultMetricsRecorder.NOOP to record nothing");
            return this;
        }

        /**
         * Sets default format used when no format is specified in {@code QuerySettings}.
         * Accepts a ClickHouse format name as a String (e.g. "RowBinaryWithNamesAndTypes", "CSV", "JSONEachRow").
         * String input is accepted to allow usage of new ClickHouse formats not yet defined in {@link ClickHouseFormat}.
         * Pass {@code null} or an empty string to send no format header.
         *
         * @param format - ClickHouse format name, or null / empty string for no format header
         * @return this instance of builder
         */
        public Builder queryFormat(String format) {
            if (ClientUtils.isBlank(format)) {
                this.setOption(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), null);
                return this;
            }
            try {
                ClickHouseFormat chFormat = ClickHouseFormat.fromString(format);
                this.setOption(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), chFormat.name());
            } catch (IllegalArgumentException e) {
                this.setOption(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), format.trim());
            }
            return this;
        }

        /**
         * Compression method used by client when sending data to server.
         * @param method - method to use for compression (ex.: LZ4, ZSTD)
         * @return this instance of builder
         */
        public Builder compressionMethod(CompressionMethod method) {
            this.configuration.put(ClientConfigProperties.COMPRESSION_METHOD.getKey(), method.name());
            return this;
        }

        public Client build() {
            // check if endpoint are empty. so can not initiate client
            if (this.endpoints.isEmpty()) {
                throw new IllegalArgumentException("At least one endpoint is required");
            }

            String maxCompressionBlockSize =
                    configuration.get(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey());
            if (maxCompressionBlockSize != null) {
                ValidationUtils.checkRange(Integer.parseInt(maxCompressionBlockSize),
                        MIN_COMPRESSION_BLOCK_SIZE, MAX_COMPRESSION_BLOCK_SIZE,
                        ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey());
            }

            // A textual 'ssl_context' can never be a live context (also rejected in setOption).
            if (configuration.containsKey(ClientConfigProperties.SSL_CONTEXT.getKey())) {
                throw new ClientMisconfigurationException("'" + ClientConfigProperties.SSL_CONTEXT.getKey()
                        + "' cannot be set as a string; supply a javax.net.ssl.SSLContext object via "
                        + "Client.Builder.setSSLContext(...)");
            }
            if (configuration.containsKey(ClientConfigProperties.TOKEN_PROVIDER.getKey())) {
                throw new ClientMisconfigurationException("'" + ClientConfigProperties.TOKEN_PROVIDER.getKey()
                        + "' cannot be set as a string; supply a TokenProvider or TokenProviderFactory via "
                        + "Client.Builder.setTokenProvider(...)");
            }

            if (this.sslContext != null) {
                // A custom SSLContext replaces any context the client would build, so trust/key material
                // cannot be set alongside it. SSL_MODE (hostname verification) is still allowed.
                for (ClientConfigProperties material : SSL_MATERIAL_PROPERTIES) {
                    if (configuration.containsKey(material.getKey())) {
                        throw new ClientMisconfigurationException("'" + material.getKey() + "' cannot be combined"
                                + " with a custom SSLContext; the supplied context is used as is. Only 'ssl_mode'"
                                + " (hostname verification) may be set alongside it.");
                    }
                }
            } else if (configuration.containsKey(ClientConfigProperties.SSL_TRUST_STORE.getKey()) &&
                    configuration.containsKey(ClientConfigProperties.SSL_CERTIFICATE.getKey())) {
                throw new ClientMisconfigurationException("Trust store and certificates cannot be used together");
            }

            // Resolve ssl_mode case-insensitively and normalize it to the canonical enum name so that
            // downstream parsing is consistent and an unknown value is reported as a misconfiguration
            // here instead of failing later with a generic enum-parsing error.
            SSLMode resolvedSslMode = SSLMode.STRICT;
            String sslModeValue = configuration.get(ClientConfigProperties.SSL_MODE.getKey());
            if (sslModeValue != null) {
                try {
                    resolvedSslMode = SSLMode.fromValue(sslModeValue);
                } catch (IllegalArgumentException e) {
                    throw new ClientMisconfigurationException("Invalid value '" + sslModeValue + "' for '"
                            + ClientConfigProperties.SSL_MODE.getKey() + "'", e);
                }
                configuration.put(ClientConfigProperties.SSL_MODE.getKey(), resolvedSslMode.name());

                // SSLMode.DISABLED does not turn encryption off - the endpoint scheme decides that. So it
                // contradicts a secure (https) endpoint and must be rejected here, before the client is created.
                if (resolvedSslMode == SSLMode.DISABLED) {
                    for (Endpoint endpoint : this.endpoints) {
                        if ("https".equalsIgnoreCase(endpoint.getURI().getScheme())) {
                            throw new ClientMisconfigurationException("SSL mode '" + SSLMode.DISABLED
                                    + "' cannot be used with a secure (https) endpoint. Use '" + SSLMode.TRUST
                                    + "' to trust all certificates or use plain HTTP.");
                        }
                    }
                }
            }

            // Check timezone settings
            String useTimeZoneValue = this.configuration.get(ClientConfigProperties.USE_TIMEZONE.getKey());
            String serverTimeZoneValue = this.configuration.get(ClientConfigProperties.SERVER_TIMEZONE.getKey());
            boolean useServerTimeZone = MapUtils.getFlag(this.configuration, ClientConfigProperties.USE_SERVER_TIMEZONE.getKey());
            if (useTimeZoneValue != null) {
                if (useServerTimeZone) {
                    throw new IllegalArgumentException("USE_TIME_ZONE option cannot be used when using server timezone");
                }

                try {
                    LOG.debug("Using timezone: {} instead of server one", ZoneId.of(useTimeZoneValue));
                } catch (Exception e) {
                    throw new IllegalArgumentException("Invalid timezone value: " + useTimeZoneValue);
                }
            } else if (useServerTimeZone) {
                if (serverTimeZoneValue == null) {
                    serverTimeZoneValue = "UTC";
                }

                try {
                    LOG.debug("Using server timezone: {}", ZoneId.of(serverTimeZoneValue));
                } catch (Exception e) {
                    throw new IllegalArgumentException("Invalid server timezone value: " + serverTimeZoneValue);
                }
            } else {
                throw new IllegalArgumentException("Nor server timezone nor specific timezone is set");
            }

            TokenProvider resolvedTokenProvider = null;
            boolean tokenProviderOwned = false;
            if (this.tokenProviderFactory != null) {
                resolvedTokenProvider = this.tokenProviderFactory.create();
                if (resolvedTokenProvider == null) {
                    throw new ClientMisconfigurationException("TokenProviderFactory returned null TokenProvider");
                }
                tokenProviderOwned = true;
            } else if (this.tokenProvider != null) {
                resolvedTokenProvider = this.tokenProvider;
            }

            if (resolvedTokenProvider != null && !this.retryOnFailuresExplicitlySet) {
                String existing = this.configuration.get(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey());
                if (existing == null || existing.trim().isEmpty()) {
                    this.configuration.put(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(),
                            ClientFaultCause.AuthFailed.name());
                } else if (!existing.contains(ClientFaultCause.AuthFailed.name())) {
                    this.configuration.put(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(),
                            existing + VALUES_LIST_DELIMITER + ClientFaultCause.AuthFailed.name());
                }
            }

            try {
                CredentialsManager cManager = new CredentialsManager(this.configuration, resolvedTokenProvider);
                return new Client(this.endpoints, this.configuration, this.sharedOperationExecutor,
                        this.columnToMethodMatchingStrategy, this.metricRegistry, this.queryIdGenerator, cManager,
                        tokenProviderOwned, this.sslContext, this.spanRecorder, this.metricsRecorder);
            } catch (RuntimeException | Error e) {
                if (tokenProviderOwned && resolvedTokenProvider != null) {
                    try {
                        resolvedTokenProvider.close();
                    } catch (Exception closeEx) {
                        e.addSuppressed(closeEx);
                    }
                }
                throw e;
            }
        }
    }

    /**
     * Pings the server to check if it is alive
     * @return true if the server is alive, false otherwise
     */
    public boolean ping() {
        return ping(getOperationTimeout());
    }

    /**
     * Pings the server to check if it is alive. Maximum timeout is 10 minutes.
     *
     * @param timeout timeout in milliseconds
     * @return true if the server is alive, false otherwise
     */
    public boolean ping(long timeout) {
        long startTime = System.nanoTime();
        try {
            CompletableFuture<QueryResponse> future =
                    query("SELECT 1", new QuerySettings().setFormat(ClickHouseFormat.TabSeparated));
            try (QueryResponse response = timeout > 0 ? future.get(timeout, TimeUnit.MILLISECONDS) : future.get()) {
                return true;
            }
        } catch (Exception e) {
            // The exception message can carry the endpoint or a server message: log only its type.
            LOG.debug("Ping failed after {} ms: {}", durationSince(startTime).toMillis(),
                    ClientUtils.rootCauseClassName(e));
            return false;
        }
    }

    /**
     * <p>Registers a POJO class and maps its fields to a table schema</p>
     * <p>Note: table schema will be stored in cache to be used while other operations. Cache key is
     *  {@link TableSchema schemaId}. Call this method
     * to update cache.</p>
     *
     * @param clazz - class of a POJO
     * @param schema - correlating table schema
     */
    public synchronized void register(Class<?> clazz, TableSchema schema) {
        String schemaKey;
        if (schema.getTableName() != null && schema.getQuery() == null) {
            schemaKey = schema.getTableName();
        } else if (schema.getQuery() != null && schema.getTableName() == null) {
            schemaKey = schema.getQuery();
        } else {
            throw new IllegalArgumentException("Table schema has both query and table name set. Only one is allowed.");
        }
        tableSchemaCache.put(schemaKey, schema);
        tableSchemaHasDefaults.put(schemaKey, schema.hasDefaults());

        pojoSerDe.registerClass(clazz, schema);
    }

    /**
     * <p>Sends write request to database. List of objects is converted into a most suitable format
     * then it is sent to a server. Members of the list must be pre-registered using
     * {@link #register(Class, TableSchema)} method:</p>
     *
     * <pre>{@code
     * client.register(SamplePOJO.class, tableSchema);
     * List<Object> input = new ArrayList<>();
     * // ... Insert some items into input list
     * Future<InsertResponse> response = client.insert(tableName, simplePOJOs, settings);
     * }
     * </pre>
     *
     * <p>A retry can store the rows two times: see
     * {@link #insert(String, List, InputStream, ClickHouseFormat, InsertSettings)}.</p>
     *
     * @param tableName - destination table name
     * @param data  - data stream to insert
     * @return {@code CompletableFuture<InsertResponse>} - a promise to insert response
     */
    public CompletableFuture<InsertResponse> insert(String tableName, List<?> data) {
        return insert(tableName, data, new InsertSettings());
    }

    /**
     * <p>Sends write request to database. List of objects is converted into a most suitable format
     * then it is sent to a server. Members of the list must be pre-registered using
     * {@link #register(Class, TableSchema)} method:</p>
     *
     * <pre>{@code
     * client.register(SamplePOJO.class, tableSchema);
     * List<Object> input = new ArrayList<>();
     * // ... Insert some items into input list
     * Future<InsertResponse> response = client.insert(tableName, simplePOJOs, settings);
     * }
     * </pre>
     *
     * <p>A retry can store the rows two times: see
     * {@link #insert(String, List, InputStream, ClickHouseFormat, InsertSettings)}.</p>
     *
     * @param tableName - destination table name
     * @param data  - data stream to insert
     * @param settings - insert operation settings
     * @throws IllegalArgumentException when data is empty or not registered
     * @return {@code CompletableFuture<InsertResponse>} - a promise to insert response
     */
    public CompletableFuture<InsertResponse> insert(String tableName, List<?> data, InsertSettings settings) {
        if (data == null || data.isEmpty()) {
            throw new IllegalArgumentException("Data cannot be empty");
        }
        //Add format to the settings
        if (settings == null) {
            settings = new InsertSettings();
        }

        final InsertSettings requestSettings = new InsertSettings(buildRequestSettings(settings.getAllSettings()));

        String operationId = registerOperationMetrics();
        requestSettings.setOperationId(operationId);
        // Origin of the duration of a failed operation. Taken where the client starts OP_DURATION, which is
        // the duration reported for a successful operation, so that both outcomes measure the same work.
        final long operationStartNanos = System.nanoTime();
        globalClientStats.get(operationId).start(ClientMetrics.OP_DURATION);
        globalClientStats.get(operationId).start(ClientMetrics.OP_SERIALIZATION);


        boolean hasDefaults = this.tableSchemaHasDefaults.get(tableName);
        ClickHouseFormat format = hasDefaults? ClickHouseFormat.RowBinaryWithDefaults : ClickHouseFormat.RowBinary;
        requestSettings.setOption(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), format);
        TableSchema tableSchema = tableSchemaCache.get(tableName);
        if (tableSchema == null) {
            throw new IllegalArgumentException("Table schema not found for table: " + tableName + ". Did you forget to register it?");
        }
        //Lookup the Serializer for the POJO
        Map<String, POJOFieldSerializer> classSerializers = pojoSerDe.getFieldSerializers(data.get(0).getClass(),
                tableSchema);
        List<POJOFieldSerializer> serializersForTable = new ArrayList<>();
        for (ClickHouseColumn column : tableSchema.getColumns()) {
            if (column.hasDefault() && column.getDefaultValue() != ClickHouseColumn.DefaultValue.DEFAULT ) {
                continue;
            }
            POJOFieldSerializer serializer = classSerializers.get(column.getColumnName());
            if (serializer == null) {
                throw new IllegalArgumentException("No serializer found for column '" + column.getColumnName() + "'. Did you forget to register it?");
            }
            serializersForTable.add(serializer);
        }


        final int maxRetries = ClientConfigProperties.RETRY_ON_FAILURE.getOrDefault(requestSettings.getAllSettings());
        final int maxAttempts = Math.max(maxRetries, endpoints.size() - 1);

        requestSettings.setOption(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), format);
        if (requestSettings.getQueryId() == null && queryIdGenerator != null) {
            requestSettings.setQueryId(queryIdGenerator.get());
        }
        final Span operationSpan = orNoop(spanRecorder.startInsertSpan(requestSettings, tableName, data.size(),
                endpoints.get(0)));
        Supplier<InsertResponse> supplier = () -> {
            long startTime = System.nanoTime();
            // Selecting some node
            Endpoint selectedEndpoint = nodeSelector.getEndpoint();
            final String queryId = requestSettings.getQueryId();
            final boolean opAuthOverride = hasOperationAuthOverride(requestSettings.getAllSettings());
            RuntimeException lastException = null;
            boolean authRetried = false;
            Token pendingRetryToken = null;
            try {
                for (int i = 0; i <= maxAttempts; i++) {
                    failIfCancelled(queryId, i, lastException);
                    Token usedToken = applyAttemptToken(requestSettings.getAllSettings(), opAuthOverride, pendingRetryToken);
                    pendingRetryToken = null;
                    // Execute request
                    TransportRequest transportRequest = httpClientHelper.createRequest(selectedEndpoint, requestSettings.getAllSettings(),
                            out -> {
                                out.write("INSERT INTO ".getBytes());
                                out.write(tableName.getBytes());
                                out.write(" \n FORMAT ".getBytes());
                                out.write(format.name().getBytes());
                                out.write(" \n".getBytes());
                                for (Object obj : data) {

                                    for (POJOFieldSerializer serializer : serializersForTable) {
                                        try {
                                            serializer.serialize(obj, out);
                                        } catch (InvocationTargetException | IllegalAccessException e) {
                                            throw new DataSerializationException(obj, serializer, e);
                                        }
                                    }
                                }
                                out.close();
                            });

                    registerTransportReq(queryId, transportRequest);

                    try (TransportResponse transportResponse = httpClientHelper.executeRequest(transportRequest, operationSpan)) {
                        ClientStatisticsHolder clientStats = globalClientStats.remove(operationId);
                        OperationMetrics metrics = completeOperation(transportResponse, clientStats,
                                requestSettings.getQueryId(), OperationType.INSERT);

                        spanRecorder.recordInsertSuccess(operationSpan, metrics);
                        metricsRecorder.recordInsertSuccess(requestSettings, tableName, metrics);
                        logRecoveredRetries("Insert", i, lastException);
                        return new InsertResponse(transportResponse, metrics);
                    } catch (Exception e) {
                        String msg = requestExMsg("Insert", (i + 1), durationSince(startTime).toMillis(), requestSettings.getQueryId());
                        lastException = httpClientHelper.wrapException(msg, e, requestSettings.getQueryId());
                        if (credentialsManager.hasTokenProvider() && !opAuthOverride && isTokenAuthError(e)) {
                            boolean canRetry = !authRetried && i < maxAttempts
                                    && shouldRetryAuthFailed(requestSettings.getAllSettings())
                                    && requestIsNotCancelled(queryId);
                            AuthRefreshResult refreshResult = invokeAuthError((ServerException) e, usedToken, canRetry);
                            if (canRetry && refreshResult != null && refreshResult.shouldRetry()
                                    && refreshResult.getToken() != null) {
                                authRetried = true;
                                pendingRetryToken = refreshResult.getToken();
                                metricsRecorder.recordInsertRetry(requestSettings, tableName, lastException);
                                continue;
                            }
                            throw lastException;
                        }
                        if (httpClientHelper.shouldRetry(e, requestSettings.getAllSettings()) && requestIsNotCancelled(queryId)) {
                            if (i < maxAttempts) {
                                metricsRecorder.recordInsertRetry(requestSettings, tableName, lastException);
                                selectedEndpoint = nodeSelector.getNextAliveNode(selectedEndpoint);
                            } else {
                                nodeSelector.getNextAliveNode(selectedEndpoint);
                            }
                        } else {
                            throw lastException;
                        }
                    }
                }

                String errMsg = requestExMsg("Insert", maxAttempts + 1, durationSince(startTime).toMillis(), requestSettings.getQueryId());
                throw (lastException == null ? new ClientException(errMsg) : lastException);
            } catch (RuntimeException | Error e) {
                // Taken before any recorder runs, like the duration of a successful operation, which the
                // client stops in completeOperation.
                final Duration failureDuration = durationSince(operationStartNanos);
                spanRecorder.recordFailure(operationSpan, e);
                metricsRecorder.recordInsertFailure(requestSettings, tableName, failureDuration, e);
                throw e;
            } finally {
                // The request of the last attempt stays registered until the operation is over, so a cancellation
                // landing between two attempts is not lost.
                unregisterTransportReq(queryId);
                operationSpan.end();
            }
        };

        return runAsyncOperation(supplier, requestSettings.getAllSettings());
    }

    /**
     * <p>Sends write request to database. Input data is read from the input stream.</p>
     *
     * <p>See {@link #insert(String, List, InputStream, ClickHouseFormat, InsertSettings)} for how a retry uses
     * {@code data}.</p>
     *
     * @param tableName - destination table name
     * @param data  - data stream to insert
     * @param format - format of the data in the stream
     * @return {@code CompletableFuture<InsertResponse>} - a promise to insert response
     */
    public CompletableFuture<InsertResponse> insert(String tableName, InputStream data, ClickHouseFormat format) {
        return insert(tableName, Collections.emptyList(), data, format, new InsertSettings());
    }

    /**
     * <p>Sends write request to database. Input data is read from the input stream.</p>
     *
     * <p>See {@link #insert(String, List, InputStream, ClickHouseFormat, InsertSettings)} for how a retry uses
     * {@code data}.</p>
     *
     * @param tableName - destination table name
     * @param data  - data stream to insert
     * @param format - format of the data in the stream
     * @return {@code CompletableFuture<InsertResponse>} - a promise to insert response
     */
    public CompletableFuture<InsertResponse> insert(String tableName, List<String> columnNames, InputStream data, ClickHouseFormat format) {
        return insert(tableName, columnNames, data, format, new InsertSettings());
    }



    /**
     * Sends write request to database. Input data is read from the input stream.
     *
     * <p>See {@link #insert(String, List, InputStream, ClickHouseFormat, InsertSettings)} for how a retry uses
     * {@code data}.</p>
     *
     * @param tableName - destination table name
     * @param data  - data stream to insert
     * @param format - format of the data in the stream
     * @param settings - insert operation settings
     * @return {@code CompletableFuture<InsertResponse>} - a promise to insert response
     */
    public CompletableFuture<InsertResponse> insert(String tableName,
                                                    InputStream data,
                                                    ClickHouseFormat format,
                                                    InsertSettings settings) {
        return insert(tableName, Collections.emptyList(), data, format, settings);
    }
    /**
     * Sends write request to database. Input data is read from the input stream.
     *
     * <p>Before each retry, the client calls {@link InputStream#reset()} on {@code data}, also when the failed
     * attempt read no data. The client does not call {@link InputStream#mark(int)}, so the application must set a
     * mark at the start of the data (a {@link java.io.ByteArrayInputStream} has one by default). If
     * {@code reset()} throws an {@link java.io.IOException}, the operation fails with a {@link ClientException}. For a
     * stream that cannot be reset, use {@link #insert(String, List, DataStreamWriter, ClickHouseFormat, InsertSettings)},
     * or set {@link ClientConfigProperties#CLIENT_RETRY_ON_FAILURE} to
     * {@code Collections.singletonList(ClientFaultCause.None)} in {@code settings}.</p>
     *
     * <p>The server can have stored the data already, for example after {@link ClientFaultCause#NoHttpResponse} (in
     * the default retry causes), so a retry can store the rows two times. To prevent this, set an
     * {@code insert_deduplication_token} on a table with deduplication (it drops a block only while the first one is
     * in the deduplication window of the table), or turn off all retries in {@code settings}
     * (see {@link ClientFaultCause#NoHttpResponse}).</p>
     *
     * @param tableName - destination table name
     * @param columnNames - list of column names to insert data into. If null or empty, all columns will be used.
     * @param data  - data stream to insert
     * @param format - format of the data in the stream
     * @param settings - insert operation settings
     * @return {@code CompletableFuture<InsertResponse>} - a promise to insert response
     */
    public CompletableFuture<InsertResponse> insert(String tableName,
                                                    List<String> columnNames,
                                                    InputStream data,
                                                    ClickHouseFormat format,
                                                    InsertSettings settings) {

        final int writeBufferSize = settings.getInputStreamCopyBufferSize() <= 0 ?
                (int) configuration.get(ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getKey()) :
                settings.getInputStreamCopyBufferSize();

        if (writeBufferSize <= 0) {
            throw new IllegalArgumentException("Buffer size must be greater than 0");
        }

        return insert(tableName, columnNames, new DataStreamWriter() {
                    @Override
                    public void onOutput(OutputStream out) throws IOException {
                        byte[] buffer = new byte[writeBufferSize];
                        int bytesRead;
                        while ((bytesRead = data.read(buffer)) > 0) {
                            out.write(buffer, 0, bytesRead);
                        }
                        out.close();
                    }

                    @Override
                    public void onRetry() throws IOException {
                        data.reset();
                    }
                },
                format, settings);
    }

    /**
     * Does an insert request to a server. Data is pushed when a {@link DataStreamWriter#onOutput(OutputStream)} is called.
     *
     * <p>A retry can store the rows two times: see
     * {@link #insert(String, List, InputStream, ClickHouseFormat, InsertSettings)}.</p>
     *
     * @param tableName - target table name
     * @param writer - {@link DataStreamWriter} implementation
     * @param format - source format
     * @param settings - operation settings
     * @return {@code CompletableFuture<InsertResponse>} - a promise to insert response
     */
    public CompletableFuture<InsertResponse> insert(String tableName,
                                                    DataStreamWriter writer,
                                                    ClickHouseFormat format,
                                                    InsertSettings settings) {
        return insert(tableName, Collections.emptyList(), writer, format, settings);
    }

    /**
     * Does an insert request to a server. Data is pushed when a {@link DataStreamWriter#onOutput(OutputStream)} is called.
     *
     * <p>A retry can store the rows two times: see
     * {@link #insert(String, List, InputStream, ClickHouseFormat, InsertSettings)}.</p>
     *
     * @param tableName - target table name
     * @param columnNames - list of column names to insert data into. If null or empty, all columns will be used.
     * @param writer - {@link DataStreamWriter} implementation
     * @param format - source format
     * @param settings - operation settings
     * @return {@code CompletableFuture<InsertResponse>} - a promise to insert response
     */
    public CompletableFuture<InsertResponse> insert(String tableName,
                                     List<String> columnNames,
                                     DataStreamWriter writer,
                                     ClickHouseFormat format,
                                     InsertSettings settings) {
        if (settings == null) {
            throw new  IllegalArgumentException("Settings cannot be null");
        }
        final InsertSettings requestSettings = new InsertSettings(buildRequestSettings(settings.getAllSettings()));
        requestSettings.setOption(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), format);

        String operationId = requestSettings.getOperationId();
        ClientStatisticsHolder clientStats = null;
        if (operationId != null) {
            clientStats = globalClientStats.remove(operationId);
        }

        if (clientStats == null) {
            clientStats = new ClientStatisticsHolder();
        }
        // Origin of the duration of a failed operation. Taken where the client starts OP_DURATION, which is
        // the duration reported for a successful operation, so that both outcomes measure the same work.
        final long operationStartNanos = System.nanoTime();
        clientStats.start(ClientMetrics.OP_DURATION);
        final ClientStatisticsHolder finalClientStats = clientStats;



        final int writeBufferSize = requestSettings.getInputStreamCopyBufferSize() <= 0 ?
                (int) configuration.get(ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getKey()) :
                requestSettings.getInputStreamCopyBufferSize();

        if (writeBufferSize <= 0) {
            throw new IllegalArgumentException("Buffer size must be greater than 0");
        }

        StringBuilder sqlStmt = new StringBuilder("INSERT INTO ").append(tableName);
        if (columnNames != null && !columnNames.isEmpty()) {
            sqlStmt.append(" (");
            for (String columnName : columnNames) {
                sqlStmt.append(columnName).append(", ");
            }
            sqlStmt.deleteCharAt(sqlStmt.length() - 2);
            sqlStmt.append(")");
        }
        sqlStmt.append(" FORMAT ").append(format.name());
        requestSettings.serverSetting(ClickHouseHttpProto.QPARAM_QUERY_STMT, sqlStmt.toString());
        if (requestSettings.getQueryId() == null && queryIdGenerator != null) {
            requestSettings.setQueryId(queryIdGenerator.get());
        }

        final int maxRetries = ClientConfigProperties.RETRY_ON_FAILURE.getOrDefault(requestSettings.getAllSettings());
        final int maxAttempts = Math.max(maxRetries, endpoints.size() - 1);
        final Span operationSpan = orNoop(spanRecorder.startInsertSpan(requestSettings, tableName,
                SpanRecorder.BATCH_SIZE_UNKNOWN, endpoints.get(0)));
        Supplier<InsertResponse> responseSupplier = () -> {
            long startTime = System.nanoTime();
            // Selecting some node
            Endpoint selectedEndpoint = nodeSelector.getEndpoint();

            RuntimeException lastException = null;
            final String queryId = requestSettings.getQueryId();
            final boolean opAuthOverride = hasOperationAuthOverride(requestSettings.getAllSettings());
            boolean authRetried = false;
            Token pendingRetryToken = null;
            try {
                for (int i = 0; i <= maxAttempts; i++) {
                    failIfCancelled(queryId, i, lastException);
                    Token usedToken = applyAttemptToken(requestSettings.getAllSettings(), opAuthOverride, pendingRetryToken);
                    pendingRetryToken = null;
                    // Execute request
                    TransportRequest transportRequest = httpClientHelper.createRequest(selectedEndpoint, requestSettings.getAllSettings(),
                            out -> {
                                writer.onOutput(out);
                                out.close();
                            });
                    registerTransportReq(queryId, transportRequest);

                    try (TransportResponse transportResponse = httpClientHelper.executeRequest(transportRequest, operationSpan)) {
                        OperationMetrics metrics = completeOperation(transportResponse, finalClientStats,
                                requestSettings.getQueryId(), OperationType.INSERT);
                        spanRecorder.recordInsertSuccess(operationSpan, metrics);
                        metricsRecorder.recordInsertSuccess(requestSettings, tableName, metrics);
                        logRecoveredRetries("Insert", i, lastException);
                        return new InsertResponse(transportResponse, metrics);
                    } catch (Exception e) {
                        String msg = requestExMsg("Insert", (i + 1), durationSince(startTime).toMillis(), requestSettings.getQueryId());
                        lastException = httpClientHelper.wrapException(msg, e, requestSettings.getQueryId());
                        if (credentialsManager.hasTokenProvider() && !opAuthOverride && isTokenAuthError(e)) {
                            boolean canRetry = !authRetried && i < maxAttempts
                                    && shouldRetryAuthFailed(requestSettings.getAllSettings())
                                    && requestIsNotCancelled(queryId);
                            AuthRefreshResult refreshResult = invokeAuthError((ServerException) e, usedToken, canRetry);
                            if (canRetry && refreshResult != null && refreshResult.shouldRetry()
                                    && refreshResult.getToken() != null) {
                                authRetried = true;
                                pendingRetryToken = refreshResult.getToken();
                                metricsRecorder.recordInsertRetry(requestSettings, tableName, lastException);
                                try {
                                    writer.onRetry();
                                } catch (IOException ioe) {
                                    throw new ClientException("Failed to reset stream before next attempt", ioe);
                                }
                                continue;
                            }
                            throw lastException;
                        }
                        if (httpClientHelper.shouldRetry(e, requestSettings.getAllSettings()) && requestIsNotCancelled(requestSettings.getQueryId())) {
                            if (i < maxAttempts) {
                                metricsRecorder.recordInsertRetry(requestSettings, tableName, lastException);
                                selectedEndpoint = nodeSelector.getNextAliveNode(selectedEndpoint);
                            } else {
                                nodeSelector.getNextAliveNode(selectedEndpoint);
                            }
                        } else {
                            throw lastException;
                        }
                    }

                    if (i < maxAttempts) {
                        try {
                            writer.onRetry();
                        } catch (IOException ioe) {
                            throw new ClientException("Failed to reset stream before next attempt", ioe);
                        }
                    }
                }

                String errMsg = requestExMsg("Insert", maxAttempts + 1, durationSince(startTime).toMillis(), requestSettings.getQueryId());
                throw (lastException == null ? new ClientException(errMsg) : lastException);
            } catch (RuntimeException | Error e) {
                // Taken before any recorder runs, like the duration of a successful operation, which the
                // client stops in completeOperation.
                final Duration failureDuration = durationSince(operationStartNanos);
                spanRecorder.recordFailure(operationSpan, e);
                metricsRecorder.recordInsertFailure(requestSettings, tableName, failureDuration, e);
                throw e;
            } finally {
                // The request of the last attempt stays registered until the operation is over, so a cancellation
                // landing between two attempts is not lost.
                unregisterTransportReq(queryId);
                operationSpan.end();
            }
        };

        return runAsyncOperation(responseSupplier, requestSettings.getAllSettings());
    }

    /**
     * Sends SQL query to server. Default settings are applied. A retry can run a write statement two times: see
     * {@link #query(String, QuerySettings)}.
     * @param sqlQuery - complete SQL query.
     * @return {@code CompletableFuture<QueryResponse>} - a promise to query response.
     */
    public CompletableFuture<QueryResponse> query(String sqlQuery) {
        return query(sqlQuery, null, null);
    }

    /**
     * <p>Sends SQL query to server.</p>
     * <b>Notes:</b>
     * <ul>
     * <li>Server response format should be specified thru `settings` and not with a FORMAT clause in the SQL query.</li>
     * <li>If specified in both, the format that wins depends on the server version: a server before v26.8 uses the
     * format from the `sqlQuery`, a server since v26.8 uses the format from the `settings`.</li>
     * <li>After a failure in {@link ClientConfigProperties#CLIENT_RETRY_ON_FAILURE}, the client sends the statement
     * again. The server can have run the statement already, for example after {@link ClientFaultCause#NoHttpResponse}
     * (in the default list), so a write statement (for example {@code INSERT} or {@code ALTER TABLE ... UPDATE}) can
     * run two times. For a statement that must not run two times, turn off all retries in {@code settings}:
     * {@code settings.setOption(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(),
     * Collections.singletonList(ClientFaultCause.None))}.</li>
     * </ul>
     * @param sqlQuery - complete SQL query.
     * @param settings - query operation settings.
     * @return {@code CompletableFuture<QueryResponse>} - a promise to query response.
     */
    public CompletableFuture<QueryResponse> query(String sqlQuery, QuerySettings settings) {
        return query(sqlQuery, null, settings);
    }

    /**
     * <p>Sends SQL query to server with parameters. The map `queryParams` should contain keys that
     * match the placeholders in the SQL query.</p>
     * <p>For a parametrized query like:</p>
     * <pre>{@code
     * SELECT * FROM table WHERE int_column = {id:UInt8} and string_column = {phrase:String}
     * }
     * </pre>
     *
     * <p>Code to set the queryParams would be:</p>
     * <pre>{@code
     *      Map<String, Object> queryParams = new HashMap<>();
     *      queryParams.put("id", 1);
     *      queryParams.put("phrase", "hello");
     *      }
     * </pre>
     *
     * <b>Notes:</b>
     * <ul>
     * <li>Server response format should be specified through {@code settings} and not with a FORMAT clause in the
     * SQL query.</li>
     * <li>If specified in both, the format that wins depends on the server version: a server before v26.8 uses the
     * format from the {@code sqlQuery}, a server since v26.8 uses the format from the {@code settings}.</li>
     * <li>A retry can run a write statement two times: see {@link #query(String, QuerySettings)}.</li>
     * </ul>
     *
     * @param sqlQuery - complete SQL query.
     * @param settings - query operation settings.
     * @param queryParams - query parameters that are sent to the server. (Optional)
     * @return {@code CompletableFuture<QueryResponse>} - a promise to query response.
     */
    public CompletableFuture<QueryResponse> query(String sqlQuery, Map<String, Object> queryParams, QuerySettings settings) {
        if (settings == null) {
            settings = new QuerySettings();
        }
        final QuerySettings requestSettings = new QuerySettings(buildRequestSettings(settings.getAllSettings()));

        if (queryParams != null) {
            // Format parameter values here so the transport layer receives ready-to-send text:
            // Array/Map values are quoted the way the server's param_<name> parser expects
            // (e.g. {dates:Array(Date)} <- List<LocalDate> becomes ['2026-05-13'], not [2026-05-13]).
            Map<String, String> formattedParams = new LinkedHashMap<>();
            for (Map.Entry<String, Object> param : queryParams.entrySet()) {
                formattedParams.put(param.getKey(),
                        DataTypeConverter.INSTANCE.convertParameterToString(param.getValue()));
            }
            requestSettings.setOption(HttpAPIClientHelper.KEY_STATEMENT_PARAMS, formattedParams);
        }

        return queryInternal(sqlQuery, requestSettings,
                endpoint -> httpClientHelper.createRequest(endpoint, requestSettings.getAllSettings(), sqlQuery),
                null);
    }

    /**
     * Sends a SQL request whose body is written directly to the HTTP output stream through {@link DataStreamWriter}.
     * Use this when the SQL request body is large (for example a batched {@code INSERT ... VALUES} statement) to avoid
     * building the full SQL text as one {@link String} in memory. A retry sends the body again, so it can run a write
     * statement two times: see {@link #query(String, QuerySettings)}.
     *
     * @param sqlWriter writer that emits the UTF-8 SQL request body
     * @param settings  query operation settings (optional)
     * @return {@code CompletableFuture<QueryResponse>} - a promise to query response
     */
    public CompletableFuture<QueryResponse> queryStream(DataStreamWriter sqlWriter, QuerySettings settings) {
        return queryStream(null, sqlWriter, settings);
    }

    /**
     * Sends a SQL request whose body is written directly to the HTTP output stream through {@link DataStreamWriter}.
     * A retry sends the body again, so it can run a write statement two times: see
     * {@link #query(String, QuerySettings)}.
     *
     * @param queryDescription optional short SQL template or description for diagnostics and spans
     * @param sqlWriter        writer that emits the UTF-8 SQL request body
     * @param settings         query operation settings (optional)
     * @return {@code CompletableFuture<QueryResponse>} - a promise to query response
     */
    public CompletableFuture<QueryResponse> queryStream(String queryDescription, DataStreamWriter sqlWriter, QuerySettings settings) {
        Objects.requireNonNull(sqlWriter, "sqlWriter cannot be null");
        if (settings == null) {
            settings = new QuerySettings();
        }
        final QuerySettings requestSettings = new QuerySettings(buildRequestSettings(settings.getAllSettings()));

        return queryInternal(queryDescription, requestSettings,
                endpoint -> httpClientHelper.createRequest(endpoint, requestSettings.getAllSettings(), out -> {
                    sqlWriter.onOutput(out);
                    out.close();
                }),
                sqlWriter);
    }

    private CompletableFuture<QueryResponse> queryInternal(String sqlForSpan,
                                                           QuerySettings requestSettings,
                                                           Function<Endpoint, TransportRequest> requestFactory,
                                                           DataStreamWriter retryCallback) {
        applyFormatSpecificSettings(requestSettings);
        ClientStatisticsHolder clientStats = new ClientStatisticsHolder();
        // Origin of the duration of a failed operation. Taken where the client starts OP_DURATION, which is
        // the duration reported for a successful operation, so that both outcomes measure the same work.
        final long operationStartNanos = System.nanoTime();
        clientStats.start(ClientMetrics.OP_DURATION);

        if (requestSettings.getQueryId() == null && queryIdGenerator != null) {
            requestSettings.setQueryId(queryIdGenerator.get());
        }

        final int maxRetries = ClientConfigProperties.RETRY_ON_FAILURE.getOrDefault(requestSettings.getAllSettings());
        final int maxAttempts = Math.max(maxRetries, endpoints.size() - 1);
        // Started on the calling thread so that the span joins the caller's ambient trace even when
        // the operation itself runs on the shared operation executor.
        final Span operationSpan = orNoop(spanRecorder.startQuerySpan(requestSettings, sqlForSpan, endpoints.get(0)));
        Supplier<QueryResponse> responseSupplier = () -> {
                long startTime = System.nanoTime();
                // Selecting some node
                Endpoint selectedEndpoint = nodeSelector.getEndpoint();
                RuntimeException lastException = null;
                final String queryId = requestSettings.getQueryId();
                final boolean opAuthOverride = hasOperationAuthOverride(requestSettings.getAllSettings());
                boolean authRetried = false;
                Token pendingRetryToken = null;
                try {
                    for (int i = 0; i <= maxAttempts; i++) {
                        failIfCancelled(queryId, i, lastException);
                        Token usedToken = applyAttemptToken(requestSettings.getAllSettings(), opAuthOverride, pendingRetryToken);
                        pendingRetryToken = null;
                        TransportRequest request = requestFactory.apply(selectedEndpoint);
                        registerTransportReq(queryId, request);
                        TransportResponse transportResp = null;
                        try {
                            transportResp = httpClientHelper.executeRequest(request, operationSpan);
                            OperationMetrics metrics = completeOperation(transportResp, clientStats,
                                    requestSettings.getQueryId(), OperationType.QUERY);
                            ClickHouseFormat responseFormat = transportResp.getDataFormat();
                            if (responseFormat == null) {
                                responseFormat = requestSettings.getFormat();
                            }

                            spanRecorder.recordQuerySuccess(operationSpan, metrics);
                            metricsRecorder.recordQuerySuccess(requestSettings, metrics);
                            logRecoveredRetries("Query", i, lastException);
                            return new QueryResponse(transportResp, responseFormat, requestSettings, metrics);

                        } catch (Exception e) {
                            ClientUtils.quietClose(transportResp, LOG);
                            String msg = requestExMsg("Query", (i + 1), durationSince(startTime).toMillis(), requestSettings.getQueryId());
                            lastException = httpClientHelper.wrapException(msg, e, requestSettings.getQueryId());
                            if (credentialsManager.hasTokenProvider() && !opAuthOverride && isTokenAuthError(e)) {
                                boolean canRetry = !authRetried && i < maxAttempts
                                        && shouldRetryAuthFailed(requestSettings.getAllSettings())
                                        && requestIsNotCancelled(queryId);
                                AuthRefreshResult refreshResult = invokeAuthError((ServerException) e, usedToken, canRetry);
                                if (canRetry && refreshResult != null && refreshResult.shouldRetry()
                                        && refreshResult.getToken() != null) {
                                    authRetried = true;
                                    pendingRetryToken = refreshResult.getToken();
                                    metricsRecorder.recordQueryRetry(requestSettings, lastException);
                                    if (retryCallback != null) {
                                        try {
                                            retryCallback.onRetry();
                                        } catch (IOException ioe) {
                                            throw new ClientException("Failed to reset stream before next attempt", ioe);
                                        }
                                    }
                                    continue;
                                }
                                throw lastException;
                            }
                            if (httpClientHelper.shouldRetry(e, requestSettings.getAllSettings()) && requestIsNotCancelled(requestSettings.getQueryId())) {
                                if (i < maxAttempts) {
                                    metricsRecorder.recordQueryRetry(requestSettings, lastException);
                                    selectedEndpoint = nodeSelector.getNextAliveNode(selectedEndpoint);
                                } else {
                                    nodeSelector.getNextAliveNode(selectedEndpoint);
                                }
                            } else {
                                throw lastException;
                            }
                        }

                        if (retryCallback != null && i < maxAttempts) {
                            try {
                                retryCallback.onRetry();
                            } catch (IOException ioe) {
                                throw new ClientException("Failed to reset stream before next attempt", ioe);
                            }
                        }
                    }

                    String errMsg = requestExMsg("Query", maxAttempts + 1, durationSince(startTime).toMillis(), requestSettings.getQueryId());
                    throw (lastException == null ? new ClientException(errMsg) : lastException);
                } catch (RuntimeException | Error e) {
                    // Taken before any recorder runs, like the duration of a successful operation, which the
                    // client stops in completeOperation.
                    final Duration failureDuration = durationSince(operationStartNanos);
                    spanRecorder.recordFailure(operationSpan, e);
                    metricsRecorder.recordQueryFailure(requestSettings, failureDuration, e);
                    throw e;
                } finally {
                    // unregister transport request once we are done
                    unregisterTransportReq(queryId);
                    operationSpan.end();
                }
            };

        return runAsyncOperation(responseSupplier, requestSettings.getAllSettings());
    }

    /**
     * Logs one warning for an operation that succeeded after retries. Individual attempts are not logged, so that
     * a retried operation produces at most one message. The message names only the operation, the retry count and
     * the type of the last retried failure: endpoints, query IDs and exception messages can carry topology or
     * application data, and the metrics and spans already record each attempt.
     */
    private static void logRecoveredRetries(String operation, int retries, Throwable lastFailure) {
        if (retries > 0 && LOG.isWarnEnabled()) {
            LOG.warn("{} succeeded after {} {}; last retried failure: {}", operation, retries,
                    retries == 1 ? "retry" : "retries", ClientUtils.rootCauseClassName(lastFailure));
        }
    }

    /**
     * Replaces a span a recorder did not return with one that records nothing, so an incomplete
     * implementation cannot break an operation.
     */
    private static Span orNoop(Span span) {
        return span == null ? DefaultSpanRecorder.NOOP_SPAN : span;
    }

    private void registerTransportReq(String queryId, TransportRequest tr) {
        if (queryId != null) {
            ongoingRequests.put(queryId, tr);
        }
    }

    private void unregisterTransportReq(String queryId) {
        if (queryId != null) {
            ongoingRequests.remove(queryId);
        }
    }

    private boolean requestIsNotCancelled(String queryId) {
        if (queryId != null) {
            TransportRequest tr = ongoingRequests.get(queryId);
            return tr == null || !tr.isCancelled();
        }
        return true;
    }

    /**
     * Stops an operation that was cancelled before its next attempt is issued. A cancellation may have landed
     * between two attempts (on the stream insert path for instance from {@link DataStreamWriter#onRetry()}): the
     * request of the previous attempt stays registered until the operation is over, so it is seen here and no
     * further request is issued.
     * Only attempts that follow a failed one are checked: before the first attempt this operation has nothing
     * registered yet, so a request found under the same query id belongs to another operation that is still
     * running and its cancellation must not stop this one.
     * The same exception type and message are used when a cancellation aborts an in-flight request, so a caller
     * sees one outcome for a cancelled operation regardless of when the cancellation landed. The failure of the
     * last attempt is kept as cause. Called from the retry loop of every operation.
     */
    private void failIfCancelled(String queryId, int attempt, RuntimeException lastException) {
        if (attempt > 0 && !requestIsNotCancelled(queryId)) {
            throw new TransportException("Request was cancelled on client side", lastException, queryId);
        }
    }

    /**
     * Sends SQL query to server with parameters. Default settings are applied. A retry can run a write statement two
     * times: see {@link #query(String, QuerySettings)}.
     *
     * @param sqlQuery - complete SQL query.
     * @param queryParams - query parameters that are sent to the server.
     * @return {@code CompletableFuture<QueryResponse>} - a promise to query response.
     */
    public CompletableFuture<QueryResponse> query(String sqlQuery, Map<String, Object> queryParams) {
        return query(sqlQuery, queryParams, null);
    }

    private OperationMetrics completeOperation(TransportResponse transportResponse, ClientStatisticsHolder clientStats,
                                               String originalQueryId, OperationType operationType) {
        OperationMetrics metrics = new OperationMetrics(clientStats, operationType);
        String summary = transportResponse.getSummaryJson();
        ProcessParser.parseSummary(summary, metrics);
        String queryId = transportResponse.getQueryId();
        metrics.setQueryId(queryId == null ? originalQueryId : queryId);
        metrics.operationComplete();
        return metrics;
    }

    /**
     * <p>Queries data in one of descriptive format and creates a reader out of the response stream.</p>
     * <p>Format is selected internally so is ignored when passed in settings. If query contains format
     * statement then it may cause incompatibility error.</p>
     *
     * @param sqlQuery - SQL statement
     * @return - a promise to a result
     */
    public CompletableFuture<Records> queryRecords(String sqlQuery) {
        return queryRecords(sqlQuery, null, null);
    }

    /**
     * <p>Queries data in one of descriptive format and creates a reader out of the response stream.</p>
     * <p>Format is selected internally so is ignored when passed in settings. If query contains format
     * statement then it may cause incompatibility error.</p>
     *
     * @param sqlQuery - SQL statement
     * @param settings - operation settings
     * @return - a promise to a result
     */
    public CompletableFuture<Records> queryRecords(String sqlQuery, QuerySettings settings) {
        return queryRecords(sqlQuery, null, settings);
    }

    /**
     * <p>Queries data in one of descriptive format and creates a reader out of the response stream.</p>
     * <p>Format is selected internally so is ignored when passed in settings. If query contains format
     * statement then it may cause incompatibility error.</p>
     * See {@link #query(String, Map, QuerySettings)} for parametrized queries.
     * @param sqlQuery - SQL statement
     * @param params - sql parameters
     * @param settings - operation settings
     * @return - a promise to a result
     */
    public CompletableFuture<Records> queryRecords(String sqlQuery, Map<String, Object> params, QuerySettings settings) {
        if (settings == null) {
            settings = new QuerySettings();
        }
        final QuerySettings requestSettings = new QuerySettings(buildRequestSettings(settings.getAllSettings()));
        requestSettings.setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
        requestSettings.waitEndOfQuery(true); // we rely on the summery

        return query(sqlQuery, params, requestSettings).thenApply(response -> {
            try {
                return new Records(response, newBinaryFormatReader(response));
            } catch (Exception e) {
                ClientException wrapped = new ClientException("Failed to get query response", e);
                closeOnFailure(response, wrapped);
                throw wrapped;
            } catch (Throwable t) {
                closeOnFailure(response, t);
                throw t;
            }
        });
    }

    private static void closeOnFailure(AutoCloseable resource, Throwable primary) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Throwable closeException) {
                if (closeException != primary) {
                    primary.addSuppressed(closeException);
                }
            }
        }
    }

    public CompletableFuture<Records> queryRecords(String sqlQuery, Map<String, Object> params) {
        return queryRecords(sqlQuery, params, null);
    }

    /**
     * <p>Queries data in descriptive format and reads result to a collection.</p>
     * <p>Use this method for queries that would return only a few records only because client
     * will read whole dataset and convert it into a list of GenericRecord</p>
     *
     * See {@link #query(String, Map, QuerySettings)} for parametrized queries.
     * @param sqlQuery - SQL statement
     * @param params - query parameters
     * @param settings  - operation settings
     * @return - complete list of records
     */
    public List<GenericRecord> queryAll(String sqlQuery, Map<String, Object> params, QuerySettings settings) {
        if (settings == null) {
            settings = new QuerySettings();
        }
        try {
            int operationTimeout = getOperationTimeout();
            final QuerySettings requestSettings = new QuerySettings(buildRequestSettings(settings.getAllSettings()));
            requestSettings.setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
            requestSettings.waitEndOfQuery(true);

            CompletableFuture<QueryResponse> f = query(sqlQuery, params, requestSettings);
            try (QueryResponse response = operationTimeout == 0 ? f.get() : f.get(operationTimeout, TimeUnit.MILLISECONDS)) {
                List<GenericRecord> records = new ArrayList<>();
                RowBinaryWithNamesAndTypesFormatReader reader =
                        (RowBinaryWithNamesAndTypesFormatReader) newBinaryFormatReader(response);

                Map<String, Object> record;
                while (reader.readRecord((record = new LinkedHashMap<>()))) {
                    records.add(new MapBackedRecord(record, reader.getConvertions(), reader.getSchema()));
                }
                return records;
            }
        } catch (ExecutionException e) {
            throw new ClientException("Failed to get query response", e.getCause());
        } catch (Exception e) {
            throw new ClientException("Failed to get query response", e);
        }
    }

    public List<GenericRecord> queryAll(String sqlQuery, QuerySettings settings) {
        return queryAll(sqlQuery, null, settings);
    }

    public List<GenericRecord> queryAll(String sqlQuery, Map<String, Object> params) {
        return queryAll(sqlQuery, params, null);
    }

    public List<GenericRecord> queryAll(String sqlQuery) {
        return queryAll(sqlQuery, null, (QuerySettings) null);
    }

    public <T> List<T> queryAll(String sqlQuery, Class<T> clazz, TableSchema schema) {
        return queryAll(sqlQuery, clazz, schema, null);
    }

    /**
     * WARNING: Experimental API
     *
     * <p>Queries data and returns collection with whole result. Data is read directly to a DTO
     *  to save memory on intermediate structures. DTO will be instantiated with default constructor or
     *  by using allocator</p>
     * <p>{@code class} should be registered before calling this method using {@link #register(Class, TableSchema)}</p>
     * <p>Internally deserializer is compiled at the register stage. Compilation is done using ASM library by
     *  writing a bytecode</p>
     * <p>Note: this method will cache schema and it will use sql as a key for storage.</p>
     *
     *
     * @param sqlQuery - query to execute
     * @param clazz - class of the DTO
     * @param allocator - optional supplier to create new instances of the DTO.
     * @throws IllegalArgumentException when class is not registered or no setters found
     * @return List of POJOs filled with data
     * @param <T> type of POJO
     */
    @SuppressWarnings("unchecked")
    public <T> List<T> queryAll(String sqlQuery, Class<T> clazz, TableSchema schema, Supplier<T> allocator) {
        Map<String, POJOFieldDeserializer> classDeserializers = pojoSerDe.getFieldDeserializers(clazz, schema);

        if (classDeserializers.isEmpty()) {
            throw new IllegalArgumentException("No deserializers found for the query and class '" + clazz + "'. Did you forget to register it?");
        }

        try {
            int operationTimeout = getOperationTimeout();
            QuerySettings settings = new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
            CompletableFuture<QueryResponse> f = query(sqlQuery, settings);
            try (QueryResponse response = operationTimeout == 0 ? f.get() : f.get(operationTimeout, TimeUnit.MILLISECONDS)) {
                List<T> records = new ArrayList<>();
                RowBinaryWithNamesAndTypesFormatReader reader =
                        (RowBinaryWithNamesAndTypesFormatReader) newBinaryFormatReader(response);

                while (true) {

                    Object record;
                    try {
                        record = allocator == null ? clazz.getDeclaredConstructor().newInstance() : allocator.get();
                    } catch (NoSuchMethodException e) {
                        throw new ClientException("Failed to instantiate DTO to store data: no-args constructor is not defined");
                    }
                    if (reader.readToPOJO(classDeserializers, record)) {
                        records.add((T) record);
                    } else {
                        break;
                    }
                }

                return records;
            }
        } catch (ExecutionException e) {
            throw new ClientException("Failed to get query response", e.getCause());
        } catch (Exception e) {
            throw new ClientException("Failed to get query response", e);
        }
    }

    /**
     * <p>Fetches schema of a table and returns complete information about each column.
     * Information includes column name, type, default value, etc.</p>
     * <p>Important: table name should be properly escaped
     * (see @link com.clickhouse.client.api.sql.SQLUtils#enquoteIdentifier(java.lang.String, boolean)).
     * This method uses table name as is because method is not aware if database name also present and cannot properly escape it.</p>
     *
     * <p>See {@link #register(Class, TableSchema)}</p>
     *
     * @param table - table name
     * @return {@code TableSchema} - Schema of the table
     */
    public TableSchema getTableSchema(String table) {
        return getTableSchema(table, getDefaultDatabase());
    }

    /**
     * <p>Fetches schema of a table and returns complete information about each column.
     * Information includes column name, type, default value, etc.</p>
     * <p>See {@link #register(Class, TableSchema)}</p>
     * <p>Important: table name should be properly escaped
     * (see @link com.clickhouse.client.api.sql.SQLUtils#enquoteIdentifier(java.lang.String, boolean))
     * and should not contain database name</p>
     *
     * @param table - table name
     * @param database - database name
     * @return {@code TableSchema} - Schema of the table
     */
    public TableSchema getTableSchema(String table, String database) {
        final String sql = "DESCRIBE TABLE " + table;
        return getTableSchemaImpl(sql, table, null, database, null);
    }

    /**
     * <p>Creates table schema from a query.</p>
     * <p>Important: table name should be properly escaped
     * (see @link com.clickhouse.client.api.sql.SQLUtils#enquoteIdentifier(java.lang.String, boolean)).
     * This method doesn't validate or parse the SQL query</p>
     * @param sql - SQL query which schema to return
     * @return table schema for the query
     */
    public TableSchema getTableSchemaFromQuery(String sql) {
        return getTableSchemaFromQuery(sql, null);
    }

    /**
     * <p>Creates table schema from a query.</p>
     * <p>Important: table name should be properly escaped
     * (see @link com.clickhouse.client.api.sql.SQLUtils#enquoteIdentifier(java.lang.String, boolean)).
     * This method doesn't validate or parse the SQL query</p>
     * @param sql - SQL query which schema to return
     * @param params - server bound parameters
     * @return table schema for the query
     */
    public TableSchema getTableSchemaFromQuery(String sql, Map<String, Object> params) {
        final String describeQuery = "DESC (" + sql + ")";
        return getTableSchemaImpl(describeQuery, null, sql, getDefaultDatabase(), params);
    }

    private TableSchema getTableSchemaImpl(
            String describeQuery, String name, String originalQuery, String database, Map<String, Object> queryParams) {
        int operationTimeout = getOperationTimeout();

        // The format is requested thru settings (the X-ClickHouse-Format header) and not with a FORMAT clause:
        // since v26.8 the server lets the header override the format written in the query, so a query that asks
        // for one format while the client sends another in the header returns data the caller cannot parse.
        QuerySettings settings = new QuerySettings().setDatabase(database).setFormat(ClickHouseFormat.TSKV);
        try (QueryResponse response = operationTimeout == 0
                ? query(describeQuery, queryParams, settings).get()
                : query(describeQuery, queryParams, settings).get(operationTimeout, TimeUnit.MILLISECONDS)) {
            return TableSchemaParser.readTSKV(response.getInputStream(), name, originalQuery, database);
        } catch (TimeoutException e) {
            throw new ClientException("Operation has likely timed out after " + getOperationTimeout() + " milliseconds.", e);
        } catch (ExecutionException e) {
            throw new ClientException("Failed to get table schema", e.getCause());
        } catch (ServerException e) {
            throw e;
        } catch (Exception e) {
            throw new ClientException("Failed to get table schema", e);
        }
    }

    /**
     * <p>Executes a SQL command and doesn't care response. Useful for DDL statements, like `CREATE`, `DROP`, `ALTER`.
     * Method however returns execution errors from a server or summary in case of successful execution. </p>
     *
     * <p>A retry can run a command two times (for example an {@code INSERT} or an {@code ALTER TABLE ... UPDATE}):
     * the server can have run the command already, for example after {@link ClientFaultCause#NoHttpResponse} (in the
     * default retry causes). For a command that must not run two times, turn off all retries in {@code settings}:
     * {@code settings.setOption(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(),
     * Collections.singletonList(ClientFaultCause.None))}.</p>
     *
     * @param sql      - SQL command
     * @param settings - execution settings
     * @return {@code CompletableFuture<CommandResponse>} - a promise to command response
     */
    public CompletableFuture<CommandResponse> execute(String sql, CommandSettings settings) {
        return query(sql, settings)
                .thenApplyAsync(response -> {
                    try {
                        return new CommandResponse(response);
                    } catch (Exception e) {
                        throw new ClientException("Failed to get command response", e);
                    }
                });
    }

    /**
     * <p>Executes a SQL command and doesn't care response. Useful for DDL statements, like `CREATE`, `DROP`, `ALTER`.
     * Method however returns execution errors from a server or summary in case of successful execution. </p>
     *
     * <p>A retry can run a command two times: see {@link #execute(String, CommandSettings)}.</p>
     *
     * @param sql      - SQL command
     * @param params   - query parameters
     * @return {@code CompletableFuture<CommandResponse>} - a promise to command response
     */
    public CompletableFuture<CommandResponse> execute(String sql, Map<String, Object> params){
        return query(sql, params)
                .thenApplyAsync(response -> {
                    try {
                        return new CommandResponse(response);
                    } catch (Exception e) {
                        throw new ClientException("Failed to get command response", e);
                    }
                });
    }

    /**
     * <p>Executes a SQL command and doesn't care response. Useful for DDL statements, like `CREATE`, `DROP`, `ALTER`.
     * Method however returns execution errors from a server or summary in case of successful execution. </p>
     *
     * <p>A retry can run a command two times: see {@link #execute(String, CommandSettings)}.</p>
     *
     * @param sql      - SQL command
     * @param params   - query parameters
     * @param settings  - execution settings
     * @return {@code CompletableFuture<CommandResponse>} - a promise to command response
     */
    public CompletableFuture<CommandResponse> execute(String sql, Map<String, Object> params, CommandSettings settings){
        return query(sql, params, settings)
                .thenApplyAsync(response -> {
                    try {
                        return new CommandResponse(response);
                    } catch (Exception e) {
                        throw new ClientException("Failed to get command response", e);
                    }
                });
    }

    /**
     * <p>Executes a SQL command and doesn't care response. Useful for DDL statements, like `CREATE`, `DROP`, `ALTER`.
     * Method however returns execution errors from a server or summary in case of successful execution. </p>
     *
     * <p>A retry can run a command two times: see {@link #execute(String, CommandSettings)}.</p>
     *
     * @param sql - SQL command
     * @return {@code CompletableFuture<CommandResponse>} - a promise to command response
     */
    public CompletableFuture<CommandResponse> execute(String sql) {
        return query(sql)
                .thenApply(response -> {
                    try {
                        return new CommandResponse(response);
                    } catch (Exception e) {
                        throw new ClientException("Failed to get command response", e);
                    }
                });
    }

    /**
     * <p>Create an instance of {@link ClickHouseBinaryFormatReader} based on response. Table schema is option and only
     *  required for {@link ClickHouseFormat#RowBinaryWithNames}, {@link ClickHouseFormat#RowBinary}.
     *  Format {@link ClickHouseFormat#RowBinaryWithDefaults} is not supported for output (read operations).</p>
     * @param response
     * @param schema
     * @return
     */
    public ClickHouseBinaryFormatReader newBinaryFormatReader(QueryResponse response, TableSchema schema) {
        ClickHouseBinaryFormatReader reader = null;
        // Using caching buffer allocator is risky so this parameter is not exposed to the user
        boolean useCachingBufferAllocator = MapUtils.getFlag(configuration, "client_allow_binary_reader_to_reuse_buffers", false);
        BinaryStreamReader.ByteBufferAllocator byteBufferPool = useCachingBufferAllocator ?
                new BinaryStreamReader.CachingByteBufferAllocator() :
                new BinaryStreamReader.DefaultByteBufferAllocator();
        switch (response.getFormat()) {
            case Native:
                reader = new NativeFormatReader(response.getInputStream(), response.getSettings(),
                        byteBufferPool, typeHintMapping);
                break;
            case RowBinaryWithNamesAndTypes:
                reader = new RowBinaryWithNamesAndTypesFormatReader(response.getInputStream(), response.getSettings(), byteBufferPool, typeHintMapping);
                break;
            case RowBinaryWithNames:
                reader = new RowBinaryWithNamesFormatReader(response.getInputStream(), response.getSettings(), schema, byteBufferPool, typeHintMapping);
                break;
            case RowBinary:
                reader = new RowBinaryFormatReader(response.getInputStream(), response.getSettings(), schema,
                        byteBufferPool, typeHintMapping);
                break;
            default:
                throw new IllegalArgumentException("Binary readers doesn't support format: " + response.getFormat());
        }
        return reader;
    }

    public ClickHouseBinaryFormatReader newBinaryFormatReader(QueryResponse response) {
        return  newBinaryFormatReader(response, null);
    }

    private String registerOperationMetrics() {
        String operationId = UUID.randomUUID().toString();
        globalClientStats.put(operationId, new ClientStatisticsHolder());
        return operationId;
    }

    private <T> CompletableFuture<T> runAsyncOperation(Supplier<T> resultSupplier, Map<String, Object> requestSettings) {
        boolean isAsync = MapUtils.getFlag(requestSettings, configuration, ClientConfigProperties.ASYNC_OPERATIONS.getKey());
        if (isAsync) {
            return sharedOperationExecutor == null ? CompletableFuture.supplyAsync(resultSupplier) :
                    CompletableFuture.supplyAsync(resultSupplier, sharedOperationExecutor);
        }
        return CompletableFuture.completedFuture(resultSupplier.get());
    }

    @Override
    public String toString() {
        return "Client{" +
                "endpoints=" + endpoints +
                ",lz4factory" + lz4Factory +
                '}';
    }

    /**
     * Returns unmodifiable map of initial configuration options.
     * As authentication configuration values can change this map doesn't reflect them.
     * @return - configuration options
     */
    public Map<String, String> getConfiguration() {
        return readOnlyConfig;
    }

    /**
     * Sets the network timeout for subsequent requests.
     * <p>
     * The timeout is measured in milliseconds. A value of {@code 0} disables the timeout.
     * Requests that have already been created, including their retries, keep the timeout they
     * started with. An operation-level timeout in {@link QuerySettings} or {@link InsertSettings}
     * overrides this client-level value.
     *
     * @param timeout network timeout in milliseconds
     */
    public void setNetworkTimeout(int timeout) {
        ValidationUtils.checkRange(timeout, 0, Integer.MAX_VALUE,
                ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey());
        configuration.put(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey(), timeout);
    }

    /**
     * Sets the network timeout for subsequent requests.
     *
     * @param timeout network timeout value
     * @param unit timeout unit
     * @see #setNetworkTimeout(int)
     */
    public void setNetworkTimeout(long timeout, ChronoUnit unit) {
        ValidationUtils.checkNotNull(unit, "unit");
        long timeoutMillis;
        try {
            timeoutMillis = Duration.of(timeout, unit).toMillis();
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("Network timeout is outside the supported millisecond range", e);
        }
        ValidationUtils.checkRange(timeoutMillis, 0, Integer.MAX_VALUE,
                ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey());
        setNetworkTimeout((int) timeoutMillis);
    }

    /**
     * Returns the current client-level network timeout in milliseconds.
     *
     * @return network timeout in milliseconds; {@code 0} means disabled
     */
    public int getNetworkTimeout() {
        return ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.<Integer>getOrDefault(configuration);
    }

    /**
     * Returns operation ({@link ClientConfigProperties#MAX_EXECUTION_TIME}) timeout value in milliseconds.
     * @return timeout value in milliseconds.
     */
    protected int getOperationTimeout() {
        return ClientConfigProperties.MAX_EXECUTION_TIME.getOrDefault(configuration);
    }

    /**
     * Returns unmodifiable set of endpoints.
     * @return - set of endpoints
     * @deprecated
     */
    @Deprecated
    public Set<String> getEndpoints() {
        return endpoints.stream().map(endpoint -> endpoint.getURI().toString()).collect(Collectors.toSet());
    }

    public String getUser() {
        return dbUser;
    }

    public String getServerVersion() {
        return this.serverVersion;
    }

    public String getServerTimeZone() {
        TimeZone tz = (TimeZone) this.configuration.get(ClientConfigProperties.SERVER_TIMEZONE.getKey());
        return tz == null ? null : tz.getID();
    }

    public String getClientVersion() {
        return clientVersion;
    }

    /**
     * Sets list of DB roles that should be applied to each query.
     *
     * @param dbRoles
     */
    public void setDBRoles(Collection<String> dbRoles) {
        List<String> tmp = new ArrayList<>(dbRoles);
        this.configuration.put(ClientConfigProperties.SESSION_DB_ROLES.getKey(), tmp);
        this.unmodifiableDbRolesView = ImmutableList.copyOf(tmp);
    }

    /**
     * Updates the client name for all subsequent requests created by this client. The client composes the value of
     * the {@code User-Agent} header again, and keeps it.
     *
     * @param name - client application name, for example {@code my-app/1.0}
     */
    public void updateClientName(String name) {
        this.configuration.put(ClientConfigProperties.CLIENT_NAME.getKey(), name);
        this.workloadIdentitySupport.updateClientName(this.configuration);
    }

    /**
     * Updates ClickHouse session id for all subsequent requests created by this client.
     */
    public void updateSessionId(String sessionId) {
        ValidationUtils.checkNonBlank(sessionId, ClickHouseHttpProto.QPARAM_SESSION_ID);
        this.session.updateSessionId(sessionId);
    }

    // not a compile-time constant, so that code compiled against another version reads the version of this client
    public static final String clientVersion = String.valueOf(Versions.CLIENT);
    public static final String CLIENT_USER_AGENT = "clickhouse-java-v2/";

    private Collection<String> unmodifiableDbRolesView = Collections.emptyList();

    /**
     * Returns list of DB roles that should be applied to each query.
     *
     * @return List of DB roles
     */
    public Collection<String> getDBRoles() {
        return unmodifiableDbRolesView;
    }


    /**
     * Updates Bearer token for other requests.
     * This method is not thread-safe with respect to other credential updates
     * or concurrent request execution. Applications must coordinate access if
     * they require stronger consistency.
     * Method doesn't allow to switch authentication type
     * @param bearer - token to use without {@code "Bearer"} prefix.
     */
    public void updateBearerToken(String bearer) {
        ValidationUtils.checkNonBlank(bearer, "Bearer token");
        updateAccessToken(CredentialsManager.AUTH_HEADER_BEARER_PREFIX + bearer);
    }

    /**
     * Updates the user and password for all subsequential requests.
     * This method is not thread-safe with respect to other credential updates
     * or concurrent request execution. Applications must coordinate access if
     * they require stronger consistency.
     * Method doesn't allow to switch authentication type
     * @param username user name
     * @param password user password
     * @throws ClientMisconfigurationException if another authentication type in use.
     */
    public void updateUserAndPassword(String username, String password) {
        this.credentialsManager.setCredentials(username, password);
    }

    /**
     * Updates access token for the client. Change will be applied to all following requests.
     * This method is not thread-safe with respect to other credential updates
     * or concurrent request execution. Applications must coordinate access if
     * they require stronger consistency.
     * Method doesn't allow to switch authentication type
     * @param accessToken - plain text access token
     */
    public void updateAccessToken(String accessToken) {
        this.credentialsManager.setAccessToken(accessToken);
    }


    /**
     * Note: It is recommended to use operation timeout settings instead of this method.
     * Tries to cancel ongoing request. This method cancels IO operations but doesn't
     * kill query on server side. Original queryId should be used to cancel the request.
     * This operation cancels only operations on client side and only that still waiting
     * for response. A cancellation that lands between two attempts of a retried operation is effective too:
     * the operation stops instead of issuing another request.
     *
     * @param queryId - original query id that was passed in operation settings.
     */
    public void cancelTransportRequest(String queryId) {
        Objects.requireNonNull(queryId, "queryId should be not null");
        TransportRequest req = ongoingRequests.get(queryId);
        if (req != null) {
            req.cancel();
        }
    }

    /**
     * Kills a query on the server: sends {@code KILL QUERY WHERE query_id = '<queryId>'}.
     * See {@link #killQuery(String, String)}.
     *
     * @param queryId - ID of the query to kill, for example {@link QueryResponse#getQueryId()}
     */
    public void killQuery(String queryId) {
        killQuery(queryId, null);
    }

    /**
     * Kills a query on the server: sends {@code KILL QUERY WHERE query_id = '<queryId>'}.
     * The cluster name is needed to form {@code KILL QUERY ON CLUSTER <clusterName>}, which goes to all servers of
     * the cluster: use it when the requests of the client can go to different servers, for example through a load
     * balancer or on ClickHouse Cloud. Use this method to stop a long query, for example from another thread while
     * {@link QueryResponse#close()} reads the rest of a result that the application does not need.
     *
     * @param queryId - ID of the query to kill, for example {@link QueryResponse#getQueryId()}
     * @param clusterName - name of the cluster, or {@code null} for a {@code KILL QUERY} without {@code ON CLUSTER}
     * @throws ServerException if the server rejects the {@code KILL QUERY}, for example for an unknown cluster
     * @throws ClickHouseException if the client cannot send the {@code KILL QUERY}
     */
    public void killQuery(String queryId, String clusterName) {
        Objects.requireNonNull(queryId, "queryId should be not null");
        String sql = "KILL QUERY"
                + (clusterName == null ? "" : " ON CLUSTER " + SQLUtils.enquoteIdentifier(clusterName))
                + " WHERE query_id = " + SQLUtils.enquoteLiteral(queryId);
        // Not on the operation executor: the caller can be a task of that executor, and the KILL QUERY would wait
        // for it. Not with the query ID generator: it can give the ID of the query to stop. A distributed (ON CLUSTER)
        // KILL QUERY sends a status row for each server: with wait_end_of_query, the error of a server comes in the
        // HTTP status, and it is not lost when the response closes unread.
        QuerySettings settings = new QuerySettings()
                .clearSession()
                .setQueryId(UUID.randomUUID().toString())
                .waitEndOfQuery(true)
                .setOption(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), false);
        try (QueryResponse response = query(sql, settings).get()) {
            // nothing to read: the server stops the query
        } catch (ServerException e) {
            if (e.getCode() == ServerException.NOTHING_TO_KILL) {
                // The query is not running (it ended or did not start): there is nothing to stop.
                LOG.debug("Query was not killed because it is not running");
                return;
            }
            throw e;
        } catch (ClickHouseException e) {
            throw e;
        } catch (Exception e) {
            throw new ClientException("Failed to kill query", e);
        }
    }

    public static final String VALUES_LIST_DELIMITER = ",";

    /**
     * Produces a merge of operation and client settings.
     * Operation settings override client settings
     * @param opSettings - operation settings
     * @return request settings - merged client and operation settings
     */
    private Map<String, Object> buildRequestSettings(Map<String, Object> opSettings) {
        Map<String, Object> requestSettings = new HashMap<>(configuration);
        session.applyTo(requestSettings);
        credentialsManager.applyCredentials(requestSettings);
        requestSettings.putAll(opSettings);
        return requestSettings;
    }

    private boolean hasOperationAuthOverride(Map<String, Object> requestSettings) {
        return credentialsManager.hasTokenProvider()
                && requestSettings.get(CredentialsManager.AUTHORIZATION_HEADER_KEY) != null;
    }

    private Token applyAttemptToken(Map<String, Object> requestSettings, boolean opAuthOverride,
                                    Token pendingRetryToken) {
        if (pendingRetryToken != null) {
            requestSettings.put(CredentialsManager.AUTHORIZATION_HEADER_KEY,
                    CredentialsManager.AUTH_HEADER_BEARER_PREFIX + pendingRetryToken.getValue());
            return pendingRetryToken;
        }
        if (credentialsManager.hasTokenProvider() && !opAuthOverride) {
            return credentialsManager.applyDynamicToken(requestSettings);
        }
        return null;
    }

    private static boolean shouldRetryAuthFailed(Map<String, Object> requestSettings) {
        List<ClientFaultCause> retryCauses = ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getOrDefault(requestSettings);
        if (retryCauses.contains(ClientFaultCause.None)) {
            return false;
        }
        return retryCauses.contains(ClientFaultCause.AuthFailed);
    }

    private static boolean isTokenAuthError(Throwable e) {
        if (!(e instanceof ServerException)) {
            return false;
        }
        ServerException se = (ServerException) e;
        int code = se.getCode();
        int httpStatus = se.getTransportProtocolCode();
        return code == ServerException.AUTHENTICATION_FAILED || httpStatus == 401 || httpStatus == 403;
    }

    private AuthRefreshResult invokeAuthError(ServerException se, Token usedToken, boolean canRetry) {
        try {
            return credentialsManager.handleAuthError(se, usedToken);
        } catch (RuntimeException refreshEx) {
            if (!canRetry) {
                LOG.warn("Token refresh after authentication error failed ({}); preserving original server error",
                        refreshEx.getClass().getSimpleName());
                return AuthRefreshResult.noRetry();
            }
            throw refreshEx;
        }
    }

    /**
     * Applies format-specific server-side settings to the already merged request settings.
     * Must be called after {@link #buildRequestSettings(Map)} and after the request format has been resolved
     * (either provided by the caller or defaulted), so that the inspected format reflects the final value.
     *
     * <p>For {@link ClickHouseFormat#JSONEachRow}, callers may opt in to plain JSON numbers by setting
     * {@link ClientConfigProperties#JSON_DISABLE_NUMBER_QUOTING}. Explicit server settings are otherwise
     * left untouched.</p>
     * <ul>
     *     <li>{@code output_format_json_quote_64bit_integers}</li>
     *     <li>{@code output_format_json_quote_64bit_floats}</li>
     *     <li>{@code output_format_json_quote_decimals}</li>
     * </ul>
     */
    private static void applyFormatSpecificSettings(QuerySettings requestSettings) {
        boolean disableNumberQuoting = ClientConfigProperties.JSON_DISABLE_NUMBER_QUOTING
                .getOrDefault(requestSettings.getAllSettings());
        if (requestSettings.getFormat() == ClickHouseFormat.JSONEachRow && disableNumberQuoting) {
            requestSettings.serverSetting("output_format_json_quote_64bit_integers", "0");
            requestSettings.serverSetting("output_format_json_quote_64bit_floats", "0");
            requestSettings.serverSetting("output_format_json_quote_decimals", "0");
        }
    }

    private Duration durationSince(long sinceNanos) {
        return Duration.ofNanos(System.nanoTime() - sinceNanos);
    }

    private String requestExMsg(String operation, int attempt, long operationDuration, String queryId) {
        return operation + " request failed (attempt: " + attempt +", duration: " + operationDuration + "ms, queryId: " + queryId + ")";
    }
}
