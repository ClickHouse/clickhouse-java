package com.clickhouse.jdbc.internal;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientConfigPropertiesDescriptions;
import com.clickhouse.client.api.auth.TokenProvider;
import com.clickhouse.client.api.auth.TokenProviderFactory;
import com.clickhouse.client.api.enums.SSLMode;
import com.clickhouse.client.api.http.ClickHouseHttpProto;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.jdbc.Driver;
import com.clickhouse.jdbc.DriverProperties;
import com.clickhouse.jdbc.DriverPropertiesDescriptions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.net.ssl.SSLContext;

public class JdbcConfiguration {
    public static final Logger LOG = LoggerFactory.getLogger(JdbcConfiguration.class);

    private static final String FRAMEWORKS_METADATA_KEY = "fw";
    private static final String PREFIX_CLICKHOUSE = "jdbc:clickhouse:";
    private static final String PREFIX_CLICKHOUSE_SHORT = "jdbc:ch:";
    static final String USE_SSL_PROP = "ssl";
    private static final String SSL_MODE_NONE = "none";

    private static final String PARSE_URL_CONN_URL_PROP = "connection_url";
    private static final Pattern PATTERN_HTTP_TOKEN = Pattern.compile(
        "[A-Za-z0-9!#$%&'*+\\.\\^_`\\|~-]+");

    static final String USER_DEFINED_PROPERTY_DESCRIPTION = "(User Defined)";
    private static final Map<String, String> PROPERTY_DESCRIPTIONS = propertyDescriptions();

    /**
     * The choices of the client and driver properties that have choices, as the arrays of
     * {@link DriverPropertyInfo#choices}. They are made once, and all connections use the same arrays. The choices of
     * {@code ssl_mode} also have the driver alias {@code none}, which the client does not accept.
     */
    private static final Map<ClientConfigProperties, String[]> CLIENT_PROPERTY_CHOICES = clientPropertyChoices();
    private static final Map<DriverProperties, String[]> DRIVER_PROPERTY_CHOICES = driverPropertyChoices();

    private final boolean disableFrameworkDetection;
    private final Map<String, Class<?>> typeMap;
    private static final Map<String, Class<?>> COMMON_CLASSES;

    static {
        ImmutableMap.Builder<String, Class<?>> mapBuilder = ImmutableMap.builder();

        Arrays.stream(new Class<?>[] {
            String.class, Byte.class, Short.class, Integer.class, Long.class,
            Float.class, Double.class, Boolean.class, Character.class, Object.class,
            java.math.BigDecimal.class, java.math.BigInteger.class,
            java.util.UUID.class, java.util.Date.class, java.util.Map.class, java.util.List.class,
            java.time.LocalDate.class, java.time.LocalDateTime.class, java.time.LocalTime.class,
            java.time.OffsetDateTime.class, java.time.ZonedDateTime.class,
            com.clickhouse.data.ClickHouseDataType.class
        }).forEach(c -> mapBuilder.put(c.getName(), c));


        Arrays.stream(new Class<?>[] {
                String.class, Byte.class, Short.class, Integer.class, Long.class,
                Float.class, Double.class, Boolean.class,
                java.math.BigDecimal.class, java.math.BigInteger.class,
        }).forEach(c -> mapBuilder.put(c.getSimpleName(), c));

        COMMON_CLASSES = mapBuilder.buildKeepingLast();
    }

    final Map<String, String> clientProperties;
    public Map<String, String> getClientProperties() {
        return ImmutableMap.copyOf(clientProperties);
    }

    // A pre-built SSLContext can be passed only as a live object in the connection Properties, so it is
    // kept apart from the string-only clientProperties and forwarded to the underlying client directly.
    private SSLContext sslContext;
    public SSLContext getSslContext() {
        return sslContext;
    }

    // A live TokenProvider or TokenProviderFactory can be passed only as an object in connection Properties.
    private TokenProvider tokenProvider;
    private TokenProviderFactory tokenProviderFactory;

    public TokenProvider getTokenProvider() {
        return tokenProvider;
    }

    public TokenProviderFactory getTokenProviderFactory() {
        return tokenProviderFactory;
    }

    private final Map<String, String> driverProperties;

    private final String connectionUrl;

    public boolean isDisableFrameworkDetection() {
        return disableFrameworkDetection;
    }

    private boolean isIgnoreUnsupportedRequests;

    public boolean isIgnoreUnsupportedRequests() {
        return isIgnoreUnsupportedRequests;
    }

    public Map<String, Class<?>> getTypeMap() {
        return typeMap;
    }

    private static final Set<String> DRIVER_PROP_KEYS;
    static {
        ImmutableSet.Builder<String> driverPropertiesMapBuilder = ImmutableSet.builder();
        for (DriverProperties prop : DriverProperties.values()) {
            driverPropertiesMapBuilder.add(prop.getKey());
        }

        DRIVER_PROP_KEYS = driverPropertiesMapBuilder.build();
    }

    private final Supplier<String> queryIdGenerator;

    /**
     * Parses URL to get property and target host.
     * Properties that are passed in the {@code url} will override the {@code info} ones.
     * @param url - JDBC url
     * @param info - Driver and Client properties.
     */
    public JdbcConfiguration(String url, Properties info) throws SQLException {
        final Properties props = info == null ? new Properties() : info;
        this.clientProperties = new HashMap<>();
        this.driverProperties = new HashMap<>();

        // queryID generator should not be set in client because query ID is used in StatementImpl to know the last one
        this.queryIdGenerator = (Supplier<String>) props.remove(DriverProperties.QUERY_ID_GENERATOR.getKey());;

        Map<String, String> urlProperties = parseUrl(url);
        String tmpConnectionUrl = urlProperties.remove(PARSE_URL_CONN_URL_PROP);
        buildFinalProperties(urlProperties, props);
        this.disableFrameworkDetection = isSet(DriverProperties.DISABLE_FRAMEWORKS_DETECTION);

        // after initializing all properties - set final connection URL
        boolean useSSLInfo = Boolean.parseBoolean(props.getProperty(DriverProperties.SECURE_CONNECTION.getKey(), "false"));
        boolean useSSLUrlProperties = Boolean.parseBoolean(urlProperties.getOrDefault(DriverProperties.SECURE_CONNECTION.getKey(), "false"));
        boolean useSSL = useSSLInfo || useSSLUrlProperties;
        String bearerToken = props.getProperty(ClientConfigProperties.BEARERTOKEN_AUTH.getKey(), null);
        if (bearerToken != null) {
            clientProperties.put(ClientConfigProperties.BEARERTOKEN_AUTH.getKey(), bearerToken);
        }

        this.connectionUrl = createConnectionURL(tmpConnectionUrl, useSSL);
        this.isIgnoreUnsupportedRequests = Boolean.parseBoolean(getDriverProperty(DriverProperties.IGNORE_UNSUPPORTED_VALUES.getKey(), "false"));

        this.typeMap = loadTypeMap();
    }

    private Map<String, Class<?>> loadTypeMap() throws SQLException {
        String typeMappings = driverProperties.get(DriverProperties.JDBC_TYPE_MAPPINGS.getKey());
        String legacyTypeMappings = driverProperties.get(DriverProperties.TYPE_MAPPINGS.getKey());
        if (typeMappings != null && legacyTypeMappings != null) {
            throw new SQLException("Only one of " + DriverProperties.JDBC_TYPE_MAPPINGS.getKey() + " or " + DriverProperties.TYPE_MAPPINGS.getKey() + " can be specified.");
        }
        String mappingsStr = typeMappings != null ? typeMappings : legacyTypeMappings;
        return (mappingsStr == null || mappingsStr.trim().isEmpty()) ? Collections.emptyMap() : parseTypeMappings(mappingsStr);
    }

    private Map<String, Class<?>> parseTypeMappings(String mappingsStr) throws SQLException {
        Map<String, Class<?>> map = new HashMap<>();
        Map<String, String> parsed = ClientConfigProperties.toKeyValuePairs(mappingsStr);
        for (Map.Entry<String, String> entry : parsed.entrySet()) {
            String className = entry.getValue();
            Class<?> clazz = COMMON_CLASSES.get(className);
            if (clazz == null) {
                try {
                    clazz = Class.forName(className);
                } catch (ClassNotFoundException e) {
                    throw new SQLException("Class not found for type mapping: " + className, e);
                }
            }
            map.put(entry.getKey(), clazz);
        }
        return ImmutableMap.<String, Class<?>>builder().putAll(map).buildKeepingLast();
    }

    /**
     * This method (only) checks if this driver is probably responsible for the
     * connection as given in {@code url}, no further sanity checks are
     * performed.
     *
     * @param url
     *            the JDBC connection URL
     * @return {@link true} if ClickHouse JDBC driver is responsible for
     *         connection, {@code false} else
     * @throws SQLException
     *             if there is a technical error parsing the {@code url}
     */
    public static boolean acceptsURL(String url) throws SQLException {
        if (url == null) {
            throw new SQLException("URL is null");
        }
        if (!url.startsWith(PREFIX_CLICKHOUSE)
            && !url.startsWith(PREFIX_CLICKHOUSE_SHORT))
        {
            return false;
        }
        try {
            URI uri = new URI(url);
            // make sure uri is used
            return "jdbc".equals(uri.getScheme());
        } catch (URISyntaxException urise) {
            throw new SQLException(
                "Not a valid URL '" + url + "'. ", urise);
        }
    }

    public String getConnectionUrl() {
        return connectionUrl;
    }

    /**
     * Returns normalized URL that can be passed as parameter to Client#addEndpoint().
     * Returned url has only schema and authority and doesn't have query parameters or path.
     * JDBC URL should have only a single path parameter to specify database name.
     * Note: Some BI tools do not let pass JDBC URL, so ssl is passed as property.
     * @param url - JDBC url
     * @param ssl - if SSL protocol should be used
     * @return URL without JDBC prefix
     */
    private static String createConnectionURL(String url, boolean ssl) throws SQLException {
        String adjustedURL = ssl && url.startsWith("http://")
            ? "https://" + url.substring(7)
            : url;
        try {
            URI tmp = URI.create(adjustedURL);
            String asciiString = tmp.toASCIIString();
            if (tmp.getPort() < 0) {
                String port = ssl || adjustedURL.startsWith("https")
                    ? ":" + ClickHouseHttpProto.DEFAULT_HTTPS_PORT
                    : ":" + ClickHouseHttpProto.DEFAULT_HTTP_PORT;
                asciiString += port;
            }
            return asciiString;
        } catch (IllegalArgumentException iae) {
            throw new SQLException("Failed to parse URL '" + url + "'", iae);
        }
    }

    private static String stripJDBCPrefix(String url) {
        if (url.startsWith(PREFIX_CLICKHOUSE)) {
            return url.substring(PREFIX_CLICKHOUSE.length());
        } else if (url.startsWith(PREFIX_CLICKHOUSE_SHORT)) {
            return url.substring(PREFIX_CLICKHOUSE_SHORT.length());
        } else {
            throw new IllegalArgumentException("Specified JDBC URL doesn't have any of prefixes: [ "
                + PREFIX_CLICKHOUSE + ", " + PREFIX_CLICKHOUSE_SHORT + " ]");
        }
    }

    private List<DriverPropertyInfo> listOfProperties;

    private Map<String, String> parseUrl(String url) throws SQLException {
        Map<String, String> properties = new HashMap<>();
        String myURL = null;
        try {
            myURL = stripJDBCPrefix(url);
        } catch (Exception e) {
            throw new SQLException(
                "Error determining JDBC prefix from URL '" + url + "'", e);
        }
        if (myURL.startsWith("//")) {
            myURL = "http://" + myURL.substring(2);
        }
        URI uri = null;
        try {
            uri = new URI(myURL);
        } catch (URISyntaxException urise) {
            throw new SQLException(
                "Invalid JDBC URL '" + url + "'", urise);
        }
        if (uri.getAuthority() == null) {
            throw new SQLException(
                "Invalid authority part JDBC URL '" + url + "'");
        }
        if (uri.getAuthority().contains(",")) {
            throw new SQLException("Multiple endpoints not supported");
        }


        String rawPath = uri.getRawPath();
        String httpPath = "";
        String database = null;

        if (rawPath != null && !rawPath.trim().isEmpty() && !"/".equals(rawPath)) {
            // Remove leading slash for processing
            String pathWithoutLeadingSlash = rawPath.startsWith("/") ? rawPath.substring(1) : rawPath;
            int lastSlashIndex = pathWithoutLeadingSlash.lastIndexOf('/');

            String pathToDecode;
            if (lastSlashIndex > 0) {
                httpPath = "/" + pathWithoutLeadingSlash.substring(0, lastSlashIndex);
                pathToDecode = pathWithoutLeadingSlash.substring(lastSlashIndex + 1);
            } else {
                // No slash found (lastSlashIndex == -1), so it's a single segment representing the database name.
                // Example: "mydb" -> httpPath="", database="mydb"
                pathToDecode = pathWithoutLeadingSlash;
            }
            // requires 10+ java               database = URLDecoder.decode(pathWithoutLeadingSlash.substring(lastSlashIndex + 1), StandardCharsets.UTF_8);
            database = URLDecoder.decode(pathToDecode);
        }

        // Build connection URL with HTTP path preserved
        StringBuilder connectionUrl = new StringBuilder();
        connectionUrl.append(uri.getScheme()).append("://").append(uri.getRawAuthority());
        if (!httpPath.isEmpty()) {
            connectionUrl.append(httpPath);
        }
        properties.put(PARSE_URL_CONN_URL_PROP, connectionUrl.toString());

        if (database != null && !database.trim().isEmpty()) {
            properties.put(ClientConfigProperties.DATABASE.getKey(), database);
        }

        if (uri.getQuery() != null && !uri.getQuery().trim().isEmpty()) {
            for (String pair : uri.getRawQuery().split("&")) {
                try {
                    String[] p = pair.split("=", 2);
                    if (p.length != 2 || p[0] == null || p[1] == null) {
                        throw new SQLException("Invalid query parameter '" + pair + "'");
                    }
                    String key = URLDecoder.decode(p[0], StandardCharsets.UTF_8.name());
                    if (key == null || key.trim().isEmpty() || !PATTERN_HTTP_TOKEN.matcher(key).matches()) {
                        throw new SQLException("Invalid query parameter key in pair'" + pair + "'");
                    }
                    String value = URLDecoder.decode(p[1], StandardCharsets.UTF_8.name());
                    if (value == null || value.trim().isEmpty() || "=".equals(value)) {
                        throw new SQLException("Invalid query parameter value in pair '" + pair + "'");
                    }
                    properties.put(key.trim(), value);
                } catch (UnsupportedEncodingException e) {
                    throw new SQLException("Internal error'", e);
                }
            }
        }
        return properties;
    }

    /**
     * Combines url properties and provided ones via {@link java.sql.Driver#connect(String, Properties)}
     * @param urlProperties - properties parsed from URL
     * @param providedProperties - properties object provided by application
     */
    private void buildFinalProperties(Map<String, String> urlProperties, Properties providedProperties)
            throws SQLException {

        // Copy provided properties
        Map<String, String> props = new HashMap<>();
        // Set driver properties defaults (client will do the same)
        for (DriverProperties prop : DriverProperties.values()) {
            if (prop.getDefaultValue() != null) {
                props.put(prop.getKey(), prop.getDefaultValue());
            }
        }
        for (Map.Entry<Object, Object> entry : providedProperties.entrySet()) {
            if (entry.getKey() instanceof String && entry.getValue() instanceof String) {
                props.put((String) entry.getKey(), (String) entry.getValue());
            } else if (ClientConfigProperties.SSL_CONTEXT.getKey().equals(entry.getKey())
                    && entry.getValue() instanceof SSLContext) {
                // A pre-built SSLContext is allowed to carry a live object: it cannot be
                // represented as a string, so it is captured here and forwarded to the client separately.
                this.sslContext = (SSLContext) entry.getValue();
            } else if (ClientConfigProperties.TOKEN_PROVIDER.getKey().equals(entry.getKey())
                    && entry.getValue() instanceof TokenProvider) {
                this.tokenProvider = (TokenProvider) entry.getValue();
            } else if (ClientConfigProperties.TOKEN_PROVIDER.getKey().equals(entry.getKey())
                    && entry.getValue() instanceof TokenProviderFactory) {
                this.tokenProviderFactory = (TokenProviderFactory) entry.getValue();
            } else if (ClientConfigProperties.TOKEN_PROVIDER.getKey().equals(entry.getKey())) {
                throw new SQLException("Property '" + ClientConfigProperties.TOKEN_PROVIDER.getKey()
                        + "' must be a TokenProvider or TokenProviderFactory object supplied via Properties.put(...)");
            } else {
                throw new IllegalArgumentException("Property key and value should be a string");
            }
        }

        props.putAll(urlProperties);

        if (props.containsKey(ClientConfigProperties.USE_TIMEZONE.getKey())) {
            if (!props.containsKey(ClientConfigProperties.USE_SERVER_TIMEZONE.getKey())) {
                props.put(ClientConfigProperties.USE_SERVER_TIMEZONE.getKey(), String.valueOf(Boolean.FALSE));
            }
        }

        // Process all properties
        Map<String, DriverPropertyInfo> propertyInfos = new HashMap<>();

        // create initial list of properties that will be passed to a client
        for (Map.Entry<String, String> prop : props.entrySet()) {
            DriverPropertyInfo propertyInfo = new DriverPropertyInfo(prop.getKey(), prop.getValue());
            propertyInfo.description = PROPERTY_DESCRIPTIONS.getOrDefault(prop.getKey(), USER_DEFINED_PROPERTY_DESCRIPTION);
            propertyInfos.put(prop.getKey(), propertyInfo);

            if (DRIVER_PROP_KEYS.contains(prop.getKey())) {
                if (prop.getKey().equalsIgnoreCase(DriverProperties.CUSTOM_HTTP_PARAMS.getKey()) ||
                    prop.getKey().equalsIgnoreCase(DriverProperties.CUSTOM_SETTINGS.getKey())) {
                    ClientConfigProperties.toKeyValuePairs(prop.getValue())
                            .forEach((k, v) -> clientProperties.put(ClientConfigProperties.serverSetting(k), v));
                }
                driverProperties.put(prop.getKey(), prop.getValue());
            } else {
                clientProperties.put(prop.getKey(), prop.getValue());
            }
        }

        String sslMode = clientProperties.get(ClientConfigProperties.SSL_MODE.getKey());
        if (sslMode != null) {
            if (SSL_MODE_NONE.equalsIgnoreCase(sslMode)) {
                // JDBC drivers traditionally use 'none' for the no-verification SSL mode - alias it to 'trust'
                clientProperties.put(ClientConfigProperties.SSL_MODE.getKey(), SSLMode.TRUST.name());
            } else {
                try {
                    // values are case-insensitive in JDBC - normalize before passing to the client
                    clientProperties.put(ClientConfigProperties.SSL_MODE.getKey(), SSLMode.fromValue(sslMode).name());
                } catch (IllegalArgumentException e) {
                    throw new SQLException("Unknown value '" + sslMode + "' for property '"
                            + ClientConfigProperties.SSL_MODE.getKey() + "'", e);
                }
            }
        }

        // A pre-built SSLContext can only be supplied as a live object via Properties.put(...); such an
        // object is captured above and never lands in clientProperties. A textual 'ssl_context' value
        // (from a URL query parameter or setProperty) can never be a valid context, so reject it here
        // instead of silently forwarding it to the client where it would be ignored.
        if (clientProperties.containsKey(ClientConfigProperties.SSL_CONTEXT.getKey())) {
            throw new SQLException("Property '" + ClientConfigProperties.SSL_CONTEXT.getKey()
                    + "' must be a javax.net.ssl.SSLContext object supplied via Properties.put(...); "
                    + "it cannot be provided as a string or URL query parameter");
        }
        if (clientProperties.containsKey(ClientConfigProperties.TOKEN_PROVIDER.getKey())) {
            throw new SQLException("Property '" + ClientConfigProperties.TOKEN_PROVIDER.getKey()
                    + "' must be a TokenProvider or TokenProviderFactory object supplied via Properties.put(...); "
                    + "it cannot be provided as a string or URL query parameter");
        }

        // Fill list of client properties information, add not specified properties (doesn't affect client properties)
        for (ClientConfigProperties clientProp : ClientConfigProperties.values()) {
            DriverPropertyInfo propertyInfo = propertyInfos.get(clientProp.getKey());
            if (propertyInfo == null) {
                propertyInfo = new DriverPropertyInfo(clientProp.getKey(), clientProp.getDefaultValue());
                propertyInfo.description = PROPERTY_DESCRIPTIONS.get(clientProp.getKey());
                propertyInfos.put(clientProp.getKey(), propertyInfo);
            }
            propertyInfo.choices = CLIENT_PROPERTY_CHOICES.get(clientProp);
        }

        // Fill list of driver properties information, add not specified properties,
        // copy know driver properties from client properties
        for (DriverProperties driverProp : DriverProperties.values()) {
            DriverPropertyInfo propertyInfo = propertyInfos.get(driverProp.getKey());
            if (propertyInfo == null) {
                propertyInfo = new DriverPropertyInfo(driverProp.getKey(), driverProp.getDefaultValue());
                propertyInfo.description = PROPERTY_DESCRIPTIONS.get(driverProp.getKey());
                propertyInfos.put(driverProp.getKey(), propertyInfo);
            }
            propertyInfo.choices = DRIVER_PROPERTY_CHOICES.get(driverProp);
        }

        listOfProperties = propertyInfos.values().stream().sorted(Comparator.comparing(o -> o.name)).collect(Collectors.toList());
    }

    /**
     * Returns the descriptions of the client and driver properties by property key. The descriptions come from the
     * {@code @ConfigDescription} annotations of {@link ClientConfigProperties} and {@link DriverProperties}.
     */
    private static Map<String, String> propertyDescriptions() {
        Map<String, String> descriptions = new HashMap<>();
        ClientConfigPropertiesDescriptions.getDescriptions().forEach((p, d) -> descriptions.put(p.getKey(), d));
        DriverPropertiesDescriptions.getDescriptions().forEach((p, d) -> descriptions.put(p.getKey(), d));
        return Collections.unmodifiableMap(descriptions);
    }

    private static Map<ClientConfigProperties, String[]> clientPropertyChoices() {
        Map<ClientConfigProperties, String[]> choices = new EnumMap<>(ClientConfigProperties.class);
        for (ClientConfigProperties property : ClientConfigProperties.values()) {
            List<String> values = new ArrayList<>(property.getChoices());
            if (property == ClientConfigProperties.SSL_MODE) {
                values.add(SSL_MODE_NONE);
            }
            if (!values.isEmpty()) {
                choices.put(property, values.toArray(new String[0]));
            }
        }
        return Collections.unmodifiableMap(choices);
    }

    private static Map<DriverProperties, String[]> driverPropertyChoices() {
        Map<DriverProperties, String[]> choices = new EnumMap<>(DriverProperties.class);
        for (DriverProperties property : DriverProperties.values()) {
            if (!property.getChoices().isEmpty()) {
                choices.put(property, property.getChoices().toArray(new String[0]));
            }
        }
        return Collections.unmodifiableMap(choices);
    }

    /**
     * Returns a list of driver property information.
     * @return a list of driver property information for the driver
     */
    public List<DriverPropertyInfo> getDriverPropertyInfo() {
        return listOfProperties;
    }

    public String getDriverProperty(String key, String defaultValue) {
        return driverProperties.getOrDefault(key, defaultValue);
    }

    public Supplier<String> getQueryIdGenerator() {
        return queryIdGenerator;
    }

    public Boolean isSet(DriverProperties driverProp) {
        String v = driverProperties.getOrDefault(driverProp.getKey(), driverProp.getDefaultValue());
        return Boolean.parseBoolean(v);
    }

    public Client.Builder applyClientProperties(Client.Builder builder) {
        builder.addEndpoint(connectionUrl)
                .setOptions(clientProperties)
                .typeHintMapping(defaultTypeHintMapping());
        addDetectedFrameworks(builder);
        if (sslContext != null) {
            builder.setSSLContext(sslContext);
        }
        if (tokenProvider != null) {
            builder.setTokenProvider(tokenProvider);
        } else if (tokenProviderFactory != null) {
            builder.setTokenProvider(tokenProviderFactory);
        }
        return builder;
    }

    /**
     * Adds the detected frameworks to the client metadata, so they go to the comment group of the
     * {@code User-Agent} header: {@code (fw:apache.spark; lv:java/17; ...)}. A {@code fw} entry that the user set
     * with {@code client_id_metadata} is kept.
     */
    private void addDetectedFrameworks(Client.Builder builder) {
        if (isDisableFrameworkDetection()) {
            return;
        }
        String detectedFrameworks = Driver.FrameworksDetection.getFrameworksDetected();
        LOG.debug("Detected frameworks: {}", detectedFrameworks);
        if (detectedFrameworks.trim().isEmpty()) {
            return;
        }
        Map<String, String> metadata = new LinkedHashMap<>();
        String configured = clientProperties.get(ClientConfigProperties.CLIENT_ID_METADATA.getKey());
        if (configured != null) {
            @SuppressWarnings("unchecked")
            Map<String, String> parsed = (Map<String, String>) ClientConfigProperties.CLIENT_ID_METADATA.parseValue(configured);
            if (parsed != null) {
                metadata.putAll(parsed);
            }
        }
        for (String key : metadata.keySet()) {
            if (key.equalsIgnoreCase(FRAMEWORKS_METADATA_KEY)) {
                return;
            }
        }
        metadata.put(FRAMEWORKS_METADATA_KEY, detectedFrameworks);
        StringBuilder value = new StringBuilder();
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            if (value.length() > 0) {
                value.append(',');
            }
            value.append(escapeMetadata(entry.getKey())).append('=').append(escapeMetadata(entry.getValue()));
        }
        builder.setOption(ClientConfigProperties.CLIENT_ID_METADATA.getKey(), value.toString());
    }

    private static String escapeMetadata(String str) {
        return str.replace("\\", "\\\\").replace(",", "\\,").replace("=", "\\=");
    }

    public void updateUserClient(String clientName, Client client) {
        client.updateClientName(buildClientName(clientName));
    }

    public String buildClientName(String clientName) {
        return (clientName == null || clientName.isEmpty() ? "" : clientName + ' ') + getDefaultClientName();
    }

    public static String getDefaultClientName() {
        StringBuilder jdbcName = new StringBuilder();
        jdbcName.append(Driver.DRIVER_CLIENT_NAME)
                        .append(Driver.getLibraryVersion());

        return jdbcName.toString();
    }

    public boolean isBetaFeatureEnabled(DriverProperties prop) {
        return isFlagSet(prop);
    }

    public boolean isFlagSet(DriverProperties prop) {
        String value = driverProperties.getOrDefault(prop.getKey(), prop.getDefaultValue());
        return Boolean.parseBoolean(value);
    }

    private Map<ClickHouseDataType, Class<?>> defaultTypeHintMapping() {
        Map<ClickHouseDataType, Class<?>> mapping = new HashMap<>();
        mapping.put(ClickHouseDataType.Array, List.class);
        return mapping;
    }

    public boolean useMaxResultRows() {
        return isFlagSet(DriverProperties.USE_MAX_RESULT_ROWS);
    }
}
