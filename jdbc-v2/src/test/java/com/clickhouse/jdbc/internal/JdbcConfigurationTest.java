package com.clickhouse.jdbc.internal;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientConfigPropertiesDescriptions;
import com.clickhouse.client.api.ClientMisconfigurationException;
import com.clickhouse.client.api.enums.SSLMode;

import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.jdbc.Driver;
import com.clickhouse.jdbc.DriverProperties;
import com.clickhouse.jdbc.DriverPropertiesDescriptions;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.net.ssl.SSLContext;
import java.lang.reflect.Field;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

public class JdbcConfigurationTest {

    private static final  JdbcConfigurationTestData[] VALID_URLs = new JdbcConfigurationTestData[] {
        new JdbcConfigurationTestData("jdbc:ch://localhost"),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost"),
        new JdbcConfigurationTestData("jdbc:clickhouse:http://localhost"),
        new JdbcConfigurationTestData("jdbc:clickhouse:https://localhost")
            .withExpectedConnectionURL("https://localhost:8443"),
        new JdbcConfigurationTestData("jdbc:clickhouse:https://localhost:8123")
            .withExpectedConnectionURL("https://localhost:8123"),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost")
            .withAdditionalConnectionParameters(
                Map.of(JdbcConfiguration.USE_SSL_PROP, "true"))
            .withExpectedConnectionURL("https://localhost:8443"), // ssl should not be passed to client
        new JdbcConfigurationTestData("jdbc:clickhouse://[::1]")
            .withExpectedConnectionURL("http://[::1]:8123"),
        new JdbcConfigurationTestData("jdbc:clickhouse://[::1]:8123")
            .withExpectedConnectionURL("http://[::1]:8123"),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost:8443")
            .withExpectedConnectionURL("http://localhost:8443"),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost/database")
            .withAdditionalExpectedClientProperties(
                Map.of("database", "database")),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost:42/database")
            .withExpectedConnectionURL("http://localhost:42")
            .withAdditionalExpectedClientProperties(
                Map.of("database", "database")),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost/data-base")
            .withAdditionalExpectedClientProperties(
                Map.of("database", "data-base")),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost/data%20base")
            .withAdditionalExpectedClientProperties(
                Map.of("database", "data base")),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost/data%2Fbase")
            .withAdditionalExpectedClientProperties(
                Map.of("database", "data/base")),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost/☺")
            .withAdditionalExpectedClientProperties(
                Map.of("database", "☺")),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost/db?custom_key1=val1&custom_key2=val2")
            .withAdditionalExpectedClientProperties(
                Map.of(
                    "database", "db",
                    "custom_key1", "val1",
                    "custom_key2", "val2"
                )),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost/db?custom_key1=val%201")
            .withAdditionalExpectedClientProperties(
                Map.of(
                    "database", "db",
                    "custom_key1", "val 1"
                )),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost/?custom_key1=val1")
            .withAdditionalExpectedClientProperties(
                Map.of(
                    "custom_key1", "val1"
                )),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost?custom_key1=val1")
            .withAdditionalExpectedClientProperties(
                Map.of(
                    "custom_key1", "val1"
                )),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost:8123?custom_key1=val1")
            .withExpectedConnectionURL("http://localhost:8123")
            .withAdditionalExpectedClientProperties(
                Map.of(
                    "custom_key1", "val1"
                )),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost:8123/?custom_key1=val1")
            .withExpectedConnectionURL("http://localhost:8123")
            .withAdditionalExpectedClientProperties(
                Map.of(
                    "custom_key1", "val1"
                )),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost?custom_key1=☺")
            .withAdditionalExpectedClientProperties(
                Map.of(
                    "custom_key1", "☺"
                )),
        new JdbcConfigurationTestData("jdbc:clickhouse://localhost?custom_key1=val1,val2")
            .withAdditionalExpectedClientProperties(
                Map.of(
                    "custom_key1", "val1,val2"
                )),
        new JdbcConfigurationTestData(
            "jdbc:clickhouse://localhost:8443/default?http_header_roles=%22role%201,3,4%22,%27val2%27,val3&ssl=false")
                .withExpectedConnectionURL("http://localhost:8443")
                .withAdditionalExpectedClientProperties(
                    Map.of(
                        "database", "default",
                        "http_header_roles", "\"role 1,3,4\",'val2',val3"
                    ))
    };

    @SuppressWarnings("deprecation")
    @Test(dataProvider = "validURLTestData")
    public void testParseURLValid(String jdbcURL, Properties properties,
        String connectionURL, Map<String, String> expectedClientProps)
            throws Exception
    {
        JdbcConfiguration configuration = new JdbcConfiguration(jdbcURL, properties);
        assertEquals(configuration.getConnectionUrl(), connectionURL, "URL: " + jdbcURL);
        assertEquals(configuration.clientProperties, expectedClientProps, "expected: " + expectedClientProps
                + " actual: " + configuration.clientProperties);
        Client.Builder bob = new Client.Builder();
        configuration.applyClientProperties(bob);
        Client client = bob.build();
        assertEquals(client.getEndpoints().size(), 1);

        String actualUrl = client.getEndpoints().iterator().next();
        if (actualUrl != null && Math.abs(actualUrl.length() - connectionURL.length()) == 1) {
            assertTrue(actualUrl.contains(connectionURL));
        } else {
            assertEquals(actualUrl, connectionURL);
        }
    }

    @Test(dataProvider = "invalidURLs")
    public void testParseURLInvalid(String jdbcURL) {
        assertThrows(
            SQLException.class,
            () -> new JdbcConfiguration(jdbcURL, new Properties()));

    }

    @Test(dataProvider = "validURLs")
    public void testAcceptsURLValid(String url) throws Exception {
        Assert.assertTrue(JdbcConfiguration.acceptsURL(url), "URL: " + url);
    }

    @Test
    public void testConfigurationProperties() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.DATABASE.getKey(), "default2");
        properties.setProperty(DriverProperties.DEFAULT_QUERY_SETTINGS.getKey(),
            ClientConfigProperties.commaSeparated(Arrays.asList("http_headers=header1=3,header2=4")));
        String url = "jdbc:clickhouse://localhost:8123/clickhouse?client_name=test_application&database=default1";
        JdbcConfiguration configuration = new JdbcConfiguration(url, properties);
        assertEquals(configuration.getConnectionUrl(), "http://localhost:8123");
        DriverPropertyInfo p = configuration.getDriverPropertyInfo().stream()
            .filter(dpi -> ClientConfigProperties.DATABASE.getKey().equals(dpi.name))
            .findAny()
            .orElseThrow();
        assertEquals(p.value, "default1");
    }

    @Test
    public void testDriverPropertiesDescriptions() {
        Map<DriverProperties, String> descriptions = DriverPropertiesDescriptions.getDescriptions();
        assertEquals(new ArrayList<>(descriptions.keySet()), Arrays.asList(DriverProperties.values()));
        descriptions.forEach((p, d) -> assertFalse(d.trim().isEmpty(), "Description of " + p));
        assertThrows(UnsupportedOperationException.class, () -> descriptions.put(DriverProperties.SQL_PARSER, "a"));

        Set<String> driverKeys = Arrays.stream(DriverProperties.values()).map(DriverProperties::getKey)
            .collect(Collectors.toSet());
        Set<String> sharedKeys = Arrays.stream(ClientConfigProperties.values()).map(ClientConfigProperties::getKey)
            .filter(driverKeys::contains).collect(Collectors.toSet());
        assertTrue(sharedKeys.isEmpty(), "Keys of both a client and a driver property: " + sharedKeys);
    }

    @DataProvider(name = "propertyInfoDescriptions")
    public Object[][] propertyInfoDescriptions() {
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey(), "1000");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), "ANTLR4");
        properties.setProperty("custom_property", "a");
        return new Object[][] {
            { "jdbc:clickhouse://localhost:8123", new Properties(), Map.of() },
            { "jdbc:clickhouse://localhost:8123/db1?async=true&jdbc_resultset_auto_close=false"
                + "&clickhouse_setting_max_threads=2", null,
                Map.of(ClientConfigProperties.DATABASE.getKey(), "db1",
                    ClientConfigProperties.ASYNC_OPERATIONS.getKey(), "true",
                    DriverProperties.RESULTSET_AUTO_CLOSE.getKey(), "false",
                    ClientConfigProperties.serverSetting("max_threads"), "2") },
            { "jdbc:clickhouse://localhost:8123", properties,
                Map.of(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey(), "1000",
                    DriverProperties.SQL_PARSER.getKey(), "ANTLR4",
                    "custom_property", "a") },
        };
    }

    @Test(dataProvider = "propertyInfoDescriptions")
    public void testGetPropertyInfoDescriptions(String url, Properties properties, Map<String, String> setValues)
            throws Exception {
        Map<String, String> descriptions = new HashMap<>();
        ClientConfigPropertiesDescriptions.getDescriptions().forEach((p, d) -> descriptions.put(p.getKey(), d));
        DriverPropertiesDescriptions.getDescriptions().forEach((p, d) -> descriptions.put(p.getKey(), d));
        Map<String, DriverPropertyInfo> infos = new HashMap<>();
        for (DriverPropertyInfo info : new Driver().getPropertyInfo(url, properties)) {
            assertNotNull(info.description, "Description of " + info.name);
            assertFalse(info.description.trim().isEmpty(), "Description of " + info.name);
            infos.put(info.name, info);
        }

        Arrays.stream(ClientConfigProperties.values()).forEach(p -> assertTrue(infos.containsKey(p.getKey()), p.getKey()));
        Arrays.stream(DriverProperties.values()).forEach(p -> assertTrue(infos.containsKey(p.getKey()), p.getKey()));
        for (DriverPropertyInfo info : infos.values()) {
            String expected = descriptions.getOrDefault(info.name, JdbcConfiguration.USER_DEFINED_PROPERTY_DESCRIPTION);
            assertEquals(info.description, expected, "Description of " + info.name);
        }
        assertEquals(infos.get(ClientConfigProperties.USER.getKey()).description, "User name for authentication.");
        assertEquals(infos.get(DriverProperties.SQL_PARSER.getKey()).description,
            "SQL parser of the driver. Choices: ANTLR4, ANTLR4_PARAMS_PARSER, JAVACC.");
        setValues.forEach((key, value) -> assertEquals(infos.get(key).value, value, "Value of " + key));
    }

    @DataProvider(name = "propertyInfoChoices")
    public Object[][] propertyInfoChoices() {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), "ANTLR4");
        properties.setProperty("custom_property", "a");
        return new Object[][] {
            { "jdbc:clickhouse://localhost:8123", new Properties() },
            { "jdbc:clickhouse://localhost:8123?ssl_mode=trust&socket_timeout=1000", properties },
        };
    }

    @Test(dataProvider = "propertyInfoChoices")
    public void testGetPropertyInfoChoices(String url, Properties properties) throws Exception {
        Map<String, String[]> expected = Map.of(
            ClientConfigProperties.SSL_MODE.getKey(), new String[] { "DISABLED", "TRUST", "VERIFY_CA", "STRICT", "none" },
            ClientConfigProperties.COMPRESSION_METHOD.getKey(), new String[] { "LZ4", "ZSTD" },
            ClientConfigProperties.CONNECTION_REUSE_STRATEGY.getKey(), new String[] { "LIFO", "FIFO" },
            DriverProperties.SQL_PARSER.getKey(), new String[] { "ANTLR4", "ANTLR4_PARAMS_PARSER", "JAVACC" });
        DriverPropertyInfo[] infos = new Driver().getPropertyInfo(url, properties);
        for (DriverPropertyInfo info : infos) {
            assertEquals(info.choices, expected.get(info.name), "Choices of " + info.name);
        }

        Map<String, String[]> otherChoices = new HashMap<>();
        for (DriverPropertyInfo info : new Driver().getPropertyInfo("jdbc:clickhouse://localhost:8123", new Properties())) {
            otherChoices.put(info.name, info.choices);
        }
        for (DriverPropertyInfo info : infos) {
            if (info.choices != null) {
                assertSame(info.choices, otherChoices.get(info.name), "Choices of " + info.name + " are made once");
            }
        }
    }

    @DataProvider(name = "sslModeValues")
    public Object[][] sslModeValues() {
        return new Object[][] {
            // input value, expected client property value
            { "none", SSLMode.TRUST.name() }, // JDBC alias for the no-verification mode
            { "NONE", SSLMode.TRUST.name() },
            { "disabled", SSLMode.DISABLED.name() },
            { "Disabled", SSLMode.DISABLED.name() },
            { "trust", SSLMode.TRUST.name() },
            { "Trust", SSLMode.TRUST.name() },
            { "verify_ca", SSLMode.VERIFY_CA.name() },
            { "VERIFY_CA", SSLMode.VERIFY_CA.name() },
            { "strict", SSLMode.STRICT.name() },
            { "Strict", SSLMode.STRICT.name() },
        };
    }

    @Test
    public void testSSLModeDatasetCoversAllModes() {
        Set<String> covered = Arrays.stream(sslModeValues())
                .map(row -> (String) row[1])
                .collect(Collectors.toSet());
        Set<String> allModes = Arrays.stream(SSLMode.values())
                .map(Enum::name)
                .collect(Collectors.toSet());
        assertEquals(covered, allModes,
                "SSLMode constants changed - update the 'sslModeValues' dataset and the ssl_mode handling in JdbcConfiguration");
    }

    @Test(dataProvider = "sslModeValues")
    public void testSSLModeProperty(String value, String expected) throws Exception {
        // passed via Properties
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.SSL_MODE.getKey(), value);
        JdbcConfiguration configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties);
        assertEquals(configuration.getClientProperties().get(ClientConfigProperties.SSL_MODE.getKey()), expected);

        // passed as a URL parameter
        configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/?ssl_mode=" + value, new Properties());
        assertEquals(configuration.getClientProperties().get(ClientConfigProperties.SSL_MODE.getKey()), expected);
    }

    @Test
    public void testSSLModeInvalidValue() {
        assertThrows(SQLException.class,
                () -> new JdbcConfiguration("jdbc:clickhouse://localhost:8123/?ssl_mode=insecure", new Properties()));
    }

    @DataProvider(name = "disableFrameworksDetectionValues")
    public Object[][] disableFrameworksDetectionValues() {
        return new Object[][] {
            {"", null, false},
            {"", "true", true},
            {"", "false", false},
            {"?disable_frameworks_detection=true", null, true},
            {"?disable_frameworks_detection=false", null, false},
            {"?disable_frameworks_detection=true", "false", true},
        };
    }

    @Test(dataProvider = "disableFrameworksDetectionValues")
    public void testDisableFrameworksDetectionIsDriverProperty(String urlParams, String propertyValue,
                                                               boolean expected) throws Exception {
        Properties properties = new Properties();
        if (propertyValue != null) {
            properties.setProperty(DriverProperties.DISABLE_FRAMEWORKS_DETECTION.getKey(), propertyValue);
        }
        JdbcConfiguration configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/" + urlParams,
                properties);
        assertEquals(configuration.isDisableFrameworkDetection(), expected);
        Assert.assertFalse(configuration.getClientProperties()
                .containsKey(DriverProperties.DISABLE_FRAMEWORKS_DETECTION.getKey()));
    }

    @Test
    public void testUnknownPropertyForwardedToClientProperties() throws Exception {
        JdbcConfiguration configuration = new JdbcConfiguration(
                "jdbc:clickhouse://localhost:8123/?unknown_test_property=1", new Properties());
        assertEquals(configuration.getClientProperties().get("unknown_test_property"), "1");
    }

    @Test
    public void testSSLCipherSuitesForwardedToClientProperties() throws Exception {
        String cipherSuites = "TLS_AES_256_GCM_SHA384,TLS_AES_128_GCM_SHA256";

        // passed via Properties
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.SSL_CIPHER_SUITES.getKey(), cipherSuites);
        JdbcConfiguration configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties);
        assertEquals(configuration.getClientProperties().get(ClientConfigProperties.SSL_CIPHER_SUITES.getKey()),
                cipherSuites);

        // passed as a URL parameter
        configuration = new JdbcConfiguration(
                "jdbc:clickhouse://localhost:8123/?ssl_cipher_suites=" + cipherSuites, new Properties());
        assertEquals(configuration.getClientProperties().get(ClientConfigProperties.SSL_CIPHER_SUITES.getKey()),
                cipherSuites);
    }

    @Test
    public void testCustomSSLContextAcceptedViaProperties() throws Exception {
        SSLContext customContext = SSLContext.getInstance("TLS");
        customContext.init(null, null, null);

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.SSL_CONTEXT.getKey(), customContext);
        // Before the fix this threw IllegalArgumentException ("Property key and value should be a string").
        JdbcConfiguration configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties);
        Assert.assertSame(configuration.getSslContext(), customContext);
        // The live object must not leak into the string-only client properties.
        assertFalse(configuration.getClientProperties().containsKey(ClientConfigProperties.SSL_CONTEXT.getKey()));
    }

    @Test
    public void testCustomSSLContextForwardedToClient() throws Exception {
        SSLContext customContext = SSLContext.getInstance("TLS");
        customContext.init(null, null, null);

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.SSL_CONTEXT.getKey(), customContext);
        JdbcConfiguration configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties);

        Client.Builder builder = new Client.Builder();
        configuration.applyClientProperties(builder);

        // applyClientProperties must forward the captured context to the client builder.
        Field sslContextField = Client.Builder.class.getDeclaredField("sslContext");
        sslContextField.setAccessible(true);
        Assert.assertSame(sslContextField.get(builder), customContext,
                "The SSLContext supplied via JDBC Properties must be forwarded to the client builder");
    }

    @Test
    public void testNonStringPropertyOtherThanSSLContextStillRejected() {
        Properties properties = new Properties();
        properties.put("some_option", new Object());
        // The relaxation is scoped to ssl_context only; any other non-string value is still rejected.
        assertThrows(IllegalArgumentException.class,
                () -> new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties));
    }

    @Test
    public void testStringSSLContextViaUrlRejected() {
        // ssl_context carries a live object; a textual value in the URL can never be a real context, so it
        // must fail fast with a SQLException instead of being silently forwarded and ignored.
        assertThrows(SQLException.class,
                () -> new JdbcConfiguration("jdbc:clickhouse://localhost:8123/?ssl_context=not-a-context",
                        new Properties()));
    }

    @Test
    public void testStringSSLContextViaPropertyRejected() {
        Properties properties = new Properties();
        // A String value (setProperty) cannot represent an SSLContext, so it is rejected rather than ignored.
        properties.setProperty(ClientConfigProperties.SSL_CONTEXT.getKey(), "not-a-context");
        assertThrows(SQLException.class,
                () -> new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties));
    }

    @Test
    public void testCustomSSLContextRejectsTrustMaterial() throws Exception {
        SSLContext customContext = SSLContext.getInstance("TLS");
        customContext.init(null, null, null);

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.SSL_CONTEXT.getKey(), customContext);
        properties.setProperty(ClientConfigProperties.CA_CERTIFICATE.getKey(), "/path/to/ca.crt");
        JdbcConfiguration configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties);

        Client.Builder builder = new Client.Builder();
        configuration.applyClientProperties(builder);
        // A live context forwarded from Properties plus trust/key material is invalid configuration.
        assertThrows(ClientMisconfigurationException.class, builder::build);
    }

    @Test
    public void testTokenProviderAcceptedAndForwardedToClient() throws Exception {
        com.clickhouse.client.api.auth.TokenProvider provider =
                () -> new com.clickhouse.client.api.auth.Token("tok-1");

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.TOKEN_PROVIDER.getKey(), provider);
        JdbcConfiguration configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties);
        Assert.assertSame(configuration.getTokenProvider(), provider);
        Assert.assertNull(configuration.getTokenProviderFactory());
        assertFalse(configuration.getClientProperties().containsKey(ClientConfigProperties.TOKEN_PROVIDER.getKey()));

        Client.Builder builder = new Client.Builder();
        configuration.applyClientProperties(builder);
        Field field = Client.Builder.class.getDeclaredField("tokenProvider");
        field.setAccessible(true);
        Assert.assertSame(field.get(builder), provider);
    }

    @Test
    public void testTokenProviderFactoryAcceptedAndForwardedToClient() throws Exception {
        com.clickhouse.client.api.auth.TokenProviderFactory factory =
                () -> () -> new com.clickhouse.client.api.auth.Token("tok-2");

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.TOKEN_PROVIDER.getKey(), factory);
        JdbcConfiguration configuration = new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", properties);
        Assert.assertSame(configuration.getTokenProviderFactory(), factory);
        Assert.assertNull(configuration.getTokenProvider());
        assertFalse(configuration.getClientProperties().containsKey(ClientConfigProperties.TOKEN_PROVIDER.getKey()));

        Client.Builder builder = new Client.Builder();
        configuration.applyClientProperties(builder);
        Field field = Client.Builder.class.getDeclaredField("tokenProviderFactory");
        field.setAccessible(true);
        Assert.assertSame(field.get(builder), factory);
    }

    @Test
    public void testStringOrInvalidTokenProviderRejected() {
        assertThrows(SQLException.class,
                () -> new JdbcConfiguration("jdbc:clickhouse://localhost:8123/?token_provider=com.example.Evil",
                        new Properties()));

        Properties stringProps = new Properties();
        stringProps.setProperty(ClientConfigProperties.TOKEN_PROVIDER.getKey(), "com.example.Evil");
        assertThrows(SQLException.class,
                () -> new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", stringProps));

        Properties objProps = new Properties();
        objProps.put(ClientConfigProperties.TOKEN_PROVIDER.getKey(), new Object());
        assertThrows(SQLException.class,
                () -> new JdbcConfiguration("jdbc:clickhouse://localhost:8123/", objProps));
    }

    @DataProvider(name = "typeMappingsPropertyKey")
    public Object[][] typeMappingsPropertyKey() {
        return new Object[][] {
            { DriverProperties.JDBC_TYPE_MAPPINGS.getKey() }, // "jdbc_type_mappings"
            { DriverProperties.TYPE_MAPPINGS.getKey() },      // deprecated alias "typeMappings"
        };
    }

    /**
     * Verifies that both {@code jdbc_type_mappings} and the deprecated {@code typeMappings}
     * are accepted via {@link Properties} and URL parameters in the comma-separated {@code key=value} format
     * (e.g. {@code UInt64=java.lang.String}), are recognized as driver properties (kept in
     * driver properties and NOT leaked into client properties), and survive round-tripping
     * untouched so downstream consumers can parse them with
     * {@link ClientConfigProperties#toKeyValuePairs(String)}.
     */
    @SuppressWarnings("deprecation")
    @Test(dataProvider = "typeMappingsPropertyKey")
    public void testTypeMappingsPropertyAcceptsCommaSeparatedKeyValuePairs(String propertyKey)
        throws SQLException
    {
        String[] stringMappedTypes = {
            "UInt64", "UInt128", "Int128", "UInt256", "Int256",
            "Float32", "Float64", "BFloat16",
            "Decimal", "Decimal32", "Decimal64", "Decimal128", "Decimal256",
            "DateTime64"
        };

        Map<String, String> expected = new LinkedHashMap<>();
        for (String type : stringMappedTypes) {
            expected.put(type, "String");
        }
        expected.put("Enum8", "Byte");
        expected.put("UInt256", "String");

        StringBuilder mappingValueBuilder = new StringBuilder();
        for (Map.Entry<String, String> e : expected.entrySet()) {
            if (mappingValueBuilder.length() > 0) {
                mappingValueBuilder.append(',');
            }
            mappingValueBuilder.append(e.getKey()).append('=').append(e.getValue());
        }
        String mappingValue = mappingValueBuilder.toString();

        // 1. Test via Properties object
        Properties properties = new Properties();
        properties.setProperty(propertyKey, mappingValue);
        JdbcConfiguration configurationProp = new JdbcConfiguration("jdbc:clickhouse://localhost:8123", properties);
        verifyConfiguration(configurationProp, propertyKey, mappingValue, expected);

        // 2. Test via URL encoded value
        String encodedMappingValue = java.net.URLEncoder.encode(mappingValue, java.nio.charset.StandardCharsets.UTF_8);
        JdbcConfiguration configurationUrl = new JdbcConfiguration("jdbc:clickhouse://localhost:8123?" + propertyKey + "=" + encodedMappingValue, new Properties());
        verifyConfiguration(configurationUrl, propertyKey, mappingValue, expected);

        // 3. Test with raw (unencoded) value in URL which should also work due to how split("=", 2) works
        JdbcConfiguration configurationRawUrl = new JdbcConfiguration("jdbc:clickhouse://localhost:8123?" + propertyKey + "=" + mappingValue, new Properties());
        verifyConfiguration(configurationRawUrl, propertyKey, mappingValue, expected);
    }

    private void verifyConfiguration(JdbcConfiguration configuration, String propertyKey, String mappingValue, Map<String, String> expected) {
        assertEquals(
            configuration.getDriverProperty(propertyKey, null),
            mappingValue,
            "Driver property '" + propertyKey + "' should be preserved verbatim");

        assertFalse(
            configuration.getClientProperties().containsKey(propertyKey),
            "Driver property '" + propertyKey + "' must not leak into client properties");

        Map<String, String> parsed = ClientConfigProperties.toKeyValuePairs(
            configuration.getDriverProperty(propertyKey, null));
        assertEquals(parsed, expected, "Value should be parseable as CSV key=value pairs");

        Map<String, Class<?>> expectedClasses = new HashMap<>();
        expectedClasses.put("String", String.class);
        expectedClasses.put("Byte", Byte.class);
        expectedClasses.put("ClickHouseDataType", ClickHouseDataType.class);

        Map<String, Class<?>> typeMap = configuration.getTypeMap();
        for (String key : typeMap.keySet()) {
            Class<?> expectedClass = expectedClasses.get(expected.get(key));
            assertEquals(typeMap.get(key), expectedClass, "Type mapping for '" + key + "'");
        }
    }

    @Test
    public void testTypeMappingsThrowsIfBothPropertiesProvided() {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JDBC_TYPE_MAPPINGS.getKey(), "UInt64=java.lang.String");
        properties.setProperty(DriverProperties.TYPE_MAPPINGS.getKey(), "UInt64=java.lang.String");

        assertThrows(SQLException.class, () -> 
            new JdbcConfiguration("jdbc:clickhouse://localhost:8123", properties)
        );
    }

    @Test
    public void testTypeMappingsThrowsIfClassNotFound() {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JDBC_TYPE_MAPPINGS.getKey(), "UInt64=java.lang.UnknownClassXXX");

        assertThrows(SQLException.class, () -> 
            new JdbcConfiguration("jdbc:clickhouse://localhost:8123", properties)
        );
    }

    @DataProvider(name = "validURLTestData")
    public Object[][] createValidConnectionURLTestData() {
        return Arrays.stream(VALID_URLs)
            .map(d -> new Object[] {
                d.url,
                d.connectionParameters,
                d.expectedConnectionURL,
                d.expectedClientProperties
            })
            .toArray(Object[][]::new);
    }

    @DataProvider(name = "validURLs")
    public Object[][] createValidConnectionURLs() {
        return Arrays.stream(VALID_URLs)
            .map(d -> new Object[] {
                d.url
            })
            .toArray(Object[][]::new);
    }

    @DataProvider(name = "invalidURLs")
    public Object[][] createInvalidConnectionURLs() {
        return new String[][] {
            { null },
            { "" },
            { "    " },
            { " \r\n \t " },
            { "jdbc:error://foo.bar" },
            { "https://clickhouse.com" },
            { "jdbc:clickhouse: //foo.bar" },
            { "jdbc:ch" },
            { "jdbc:clickhouse://" },
            { "jdbc:clickhouse://  /" },
            { "jdbc:clickhouse:////foo.bar" },
            { "jdbc:clickhouse://local host" },
            { "jdbc:clickhouse://foo.bar/data base" },
            { "jdbc:clickhouse://foo.bar? = " },
            { "jdbc:clickhouse://foo.bar?x= " },
            { "jdbc:clickhouse://foo.bar? =x" },
            { "jdbc:clickhouse://foo.bar?%20=" },
            { "jdbc:clickhouse://foo.bar?%20=%20" },
            { "jdbc:clickhouse://foo.bar?x=%20%20" },
            { "jdbc:clickhouse://localhost/?key%201=val1" },
            { "jdbc:clickhouse://localhost/db?%20key1%20=%20val%20" },
            { "jdbc:clickhouse://foo.bar?x&y=z" },
            { "jdbc:clickhouse://foo.bar?x==&y=z" },
            { "jdbc:clickhouse://localhost?☺=value1" },
            // multiple endpoints are invalid
            { "jdbc:clickhouse://foo,bar" },
            { "jdbc:clickhouse://foo,bar.com:8123" },
        };
    }

    private static final class JdbcConfigurationTestData {

        private static final Map<String, String> DEFAULT_CONNECTION_PARAMS =
            Map.of( "user", "default", "password", "");

        private static final Map<String, String> DEFAULT_EXPECTED_CLIENT_PROPERTIES =
            Map.of( "user", "default", "password", "");

        private static final String DEFAULT_EXPECTED_CONNECTION_URL =
            "http://localhost:8123";

        private final String url;
        private final Properties connectionParameters;
        private String expectedConnectionURL;
        private final Map<String, String> expectedClientProperties;

        JdbcConfigurationTestData(String url) {
            this.url = Objects.requireNonNull(url);
            this.connectionParameters = new Properties();
            this.connectionParameters.putAll(DEFAULT_CONNECTION_PARAMS);
            this.expectedConnectionURL = DEFAULT_EXPECTED_CONNECTION_URL;
            this.expectedClientProperties = new HashMap<>(
                DEFAULT_EXPECTED_CLIENT_PROPERTIES); // modifiable
        }

        JdbcConfigurationTestData withAdditionalConnectionParameters(
            Map<String, String> additionalConnectionParameters)
        {
            this.connectionParameters.putAll(additionalConnectionParameters);
            return this;
        }

        JdbcConfigurationTestData withExpectedConnectionURL(
            String expectedConnectionURL)
        {
            this.expectedConnectionURL = Objects.requireNonNull(expectedConnectionURL);
            return this;
        }

        JdbcConfigurationTestData withAdditionalExpectedClientProperties(
            Map<String, String> additionalExpectedClientProperties)
        {
            this.expectedClientProperties.putAll(
                additionalExpectedClientProperties);
            return this;
        }

    }

}
