package com.clickhouse.client.api;


import com.clickhouse.client.api.enums.SSLMode;
import com.clickhouse.client.api.internal.ValidationUtils;
import com.clickhouse.data.ClickHouseFormat;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.net.ssl.SSLContext;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;


public class ClientConfigPropertiesTest {

    @Test(groups = {"unit"})
    public void testToKeyValuePairs() {

        Map<String, String> map = ClientConfigProperties.toKeyValuePairs("key1=value1,key2=value2");
        Assert.assertEquals(map.size(), 2);
        Assert.assertEquals(map.get("key1"), "value1");
        Assert.assertEquals(map.get("key2"), "value2");

        map = ClientConfigProperties.toKeyValuePairs("key1=value1, key2 = value2");
        Assert.assertEquals(map.size(), 2);
        Assert.assertEquals(map.get("key1"), "value1");
        Assert.assertEquals(map.get("key2"), "value2");

        map = ClientConfigProperties.toKeyValuePairs("key1");
        Assert.assertEquals(map.size(), 0);

        // TODO: improve implementation
//        map = ClientConfigProperties.toKeyValuePairs("key1=value1, ,key2=value2");
//        Assert.assertEquals(map.size(), 2);
//        Assert.assertEquals(map.get("key1"), "value1");
//        Assert.assertEquals(map.get("key2"), "value2");
    }

    @DataProvider(name = "sslCipherSuites")
    public static Object[][] sslCipherSuites() {
        return new Object[][]{
                // raw ssl_cipher_suites value -> expected parsed list
                {"TLS_AES_256_GCM_SHA384,TLS_AES_128_GCM_SHA256",
                        Arrays.asList("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256")},
                {"TLS_AES_128_GCM_SHA256", Collections.singletonList("TLS_AES_128_GCM_SHA256")},
                // each surviving name is trimmed
                {" TLS_AES_256_GCM_SHA384 , TLS_AES_128_GCM_SHA256 ",
                        Arrays.asList("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256")},
                // blank tokens from a leading, doubled or trailing comma (and whitespace-only) are dropped
                {",TLS_AES_256_GCM_SHA384,, TLS_AES_128_GCM_SHA256 ,",
                        Arrays.asList("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256")},
                // no usable suite -> empty list (treated downstream as "no restriction")
                {"", Collections.emptyList()},
                {"   ", Collections.emptyList()},
                {",, ,", Collections.emptyList()},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "sslCipherSuites")
    public void testSslCipherSuitesParsedAndSanitized(String raw, List<String> expected) {
        Assert.assertEquals(ClientConfigProperties.SSL_CIPHER_SUITES.parseValue(raw), expected);
    }

    @Test(groups = {"unit"})
    public void testSslCipherSuitesUnsetParsesToNull() {
        Assert.assertNull(ClientConfigProperties.SSL_CIPHER_SUITES.parseValue(null));
    }

    @Test(groups = {"unit"})
    public void testParseConfigMapSanitizesSslCipherSuites() {
        Map<String, String> raw = new HashMap<>();
        raw.put(ClientConfigProperties.SSL_CIPHER_SUITES.getKey(),
                ",TLS_AES_256_GCM_SHA384,, TLS_AES_128_GCM_SHA256 ,");
        Map<String, Object> parsed = ClientConfigProperties.parseConfigMap(raw);
        Assert.assertEquals(parsed.get(ClientConfigProperties.SSL_CIPHER_SUITES.getKey()),
                Arrays.asList("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"));
    }

    @DataProvider(name = "validClientMetadata")
    public static Object[][] validClientMetadata() {
        return new Object[][]{
                {"fv=flink/2.0.0,api=table", new String[]{"fv", "flink/2.0.0", "api", "table"}},
                {" api = table , os_version = Mac OS X ", new String[]{"api", "table", "os_version", "Mac OS X"}},
                {"url=http://host:8123/path?x=1", new String[]{"url", "http://host:8123/path?x=1"}},
                {"ver~=~1.0", new String[]{"ver~", "~1.0"}},
                {"os=Android 14,lv=java/8", new String[]{"os", "Android 14", "lv", "java/8"}},
                {"api=,fv=flink/2.0.0,=x", new String[]{"fv", "flink/2.0.0"}},
                {"", new String[0]},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "validClientMetadata")
    public void testClientMetadataParsed(String raw, String[] expectedEntries) {
        Map<String, String> expected = new LinkedHashMap<>();
        for (int i = 0; i < expectedEntries.length; i += 2) {
            expected.put(expectedEntries[i], expectedEntries[i + 1]);
        }
        Map<?, ?> parsed = (Map<?, ?>) ClientConfigProperties.CLIENT_ID_METADATA.parseValue(raw);
        Assert.assertEquals(new ArrayList<>(parsed.entrySet()), new ArrayList<>(expected.entrySet()));
    }

    @DataProvider(name = "invalidClientMetadata")
    public static Object[][] invalidClientMetadata() {
        return new Object[][]{
                {"a:b=c"}, {"a;b=c"}, {"a(b=c"}, {"a)b=c"}, {"a\\,b=c"}, {"a\\=b=c"}, {"my key=c"},
                {"k=v;x"}, {"k=v(x"}, {"k=v)x"},
                {"k=a\nb"}, {"k=a\tb"}, {"k=a\u001fb"}, {"k=a\u007fb"}, {"k\u007f=v"}, {"k=caf\u00e9"}, {"k\u00e9=v"},
                {"fv=flink/2.0.0,api=table; lv:java/8"},
                {",api=table"}, {"fv=flink/2.0.0,,api=table"}, {"fv=flink/2.0.0,api,ver=1"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "invalidClientMetadata")
    public void testInvalidClientMetadataRejected(String raw) {
        Assert.expectThrows(ClientMisconfigurationException.class,
                () -> ClientConfigProperties.CLIENT_ID_METADATA.parseValue(raw));
    }

    @Test(groups = {"unit"})
    public void testClientMetadataUnsetParsesToNull() {
        Assert.assertNull(ClientConfigProperties.CLIENT_ID_METADATA.parseValue(null));
    }

    @Test(groups = {"unit"})
    public void testFromKeyValuePairsRoundTrip() {
        Map<String, String> pairs = new LinkedHashMap<>();
        pairs.put("a=b", "c,d\\e=f");
        pairs.put("x,y", "z");
        Map<String, String> parsed = ClientConfigProperties.toKeyValuePairs(ClientConfigProperties.fromKeyValuePairs(pairs));
        Assert.assertEquals(new ArrayList<>(parsed.entrySet()), new ArrayList<>(pairs.entrySet()));
    }

    @DataProvider(name = "timeZoneProperties")
    public static Object[][] timeZoneProperties() {
        return new Object[][]{
                {ClientConfigProperties.USE_TIMEZONE}, {ClientConfigProperties.SERVER_TIMEZONE},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "timeZoneProperties")
    public void testTimeZoneParsing(ClientConfigProperties property) {
        Assert.assertEquals(property.parseValue("America/Los_Angeles"), TimeZone.getTimeZone("America/Los_Angeles"));
        Assert.assertEquals(property.parseValue("UTC+05:30"), TimeZone.getTimeZone("GMT+05:30"));
        IllegalArgumentException e = Assert.expectThrows(IllegalArgumentException.class,
                () -> property.parseValue("Mars/Olympus_Mons"));
        Assert.assertTrue(e.getMessage().contains(property.getKey()), e.getMessage());
        Assert.assertTrue(e.getMessage().contains("'Mars/Olympus_Mons'"), e.getMessage());
    }

    @Test(groups = {"unit"})
    public void testDescriptions() {
        Map<ClientConfigProperties, String> descriptions = ClientConfigPropertiesDescriptions.getDescriptions();
        Assert.assertEquals(new ArrayList<>(descriptions.keySet()), Arrays.asList(ClientConfigProperties.values()));
        descriptions.forEach((p, d) -> Assert.assertFalse(d.trim().isEmpty(), "Description of " + p));
        Assert.assertEquals(descriptions.get(ClientConfigProperties.USER), "User name for authentication.");
        Assert.expectThrows(UnsupportedOperationException.class,
                () -> descriptions.put(ClientConfigProperties.USER, "a"));
    }

    @DataProvider(name = "valueTypesAndChoices")
    public static Object[][] valueTypesAndChoices() {
        return new Object[][]{
                {ClientConfigProperties.SSL_MODE, SSLMode.class, Arrays.asList("DISABLED", "TRUST", "VERIFY_CA", "STRICT")},
                {ClientConfigProperties.COMPRESSION_METHOD, CompressionMethod.class, Arrays.asList("LZ4", "ZSTD")},
                {ClientConfigProperties.CONNECTION_REUSE_STRATEGY, ConnectionReuseStrategy.class,
                        Arrays.asList("LIFO", "FIFO")},
                {ClientConfigProperties.INPUT_OUTPUT_FORMAT, ClickHouseFormat.class, Collections.emptyList()},
                {ClientConfigProperties.SOCKET_OPERATION_TIMEOUT, Integer.class, Collections.emptyList()},
                {ClientConfigProperties.CONNECTION_TTL, Long.class, Collections.emptyList()},
                {ClientConfigProperties.HTTP_USE_BASIC_AUTH, Boolean.class, Collections.emptyList()},
                {ClientConfigProperties.PROXY_TYPE, String.class, Collections.emptyList()},
                {ClientConfigProperties.USE_TIMEZONE, TimeZone.class, Collections.emptyList()},
                {ClientConfigProperties.CLIENT_RETRY_ON_FAILURE, List.class, Collections.emptyList()},
                {ClientConfigProperties.CLIENT_ID_METADATA, Map.class, Collections.emptyList()},
                {ClientConfigProperties.SSL_CONTEXT, SSLContext.class, Collections.emptyList()},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "valueTypesAndChoices")
    public void testValueTypeAndChoices(ClientConfigProperties property, Class<?> valueType, List<String> choices) {
        Assert.assertEquals(property.getValueType(), valueType);
        Assert.assertEquals(property.getChoices(), choices);
        for (String choice : choices) {
            Assert.assertEquals(String.valueOf(property.parseValue(choice.toLowerCase(Locale.ROOT))), choice);
        }
        Assert.expectThrows(UnsupportedOperationException.class, () -> property.getChoices().add("A"));
    }

    @Test(groups = {"unit"})
    @SuppressWarnings("deprecation")
    public void testDeprecatedAndSensitiveProperties() {
        Set<ClientConfigProperties> deprecated = EnumSet.noneOf(ClientConfigProperties.class);
        Set<ClientConfigProperties> sensitive = EnumSet.noneOf(ClientConfigProperties.class);
        for (ClientConfigProperties property : ClientConfigProperties.values()) {
            if (property.isDeprecated()) {
                deprecated.add(property);
            }
            if (property.isSensitive()) {
                sensitive.add(property);
            }
        }
        Assert.assertEquals(deprecated, EnumSet.of(ClientConfigProperties.PRODUCT_NAME));
        for (ClientConfigProperties property : ClientConfigProperties.values()) {
            Assert.assertEquals(property.isDeprecated(), isAnnotatedDeprecated(property), property.name());
        }
        Assert.assertEquals(sensitive, EnumSet.of(ClientConfigProperties.PASSWORD, ClientConfigProperties.PROXY_PASSWORD,
                ClientConfigProperties.SSL_KEY_STORE_PASSWORD, ClientConfigProperties.SSL_KEY,
                ClientConfigProperties.ACCESS_TOKEN, ClientConfigProperties.BEARERTOKEN_AUTH));
    }

    private static boolean isAnnotatedDeprecated(ClientConfigProperties property) {
        try {
            return ClientConfigProperties.class.getField(property.name()).isAnnotationPresent(Deprecated.class);
        } catch (NoSuchFieldException e) {
            throw new AssertionError(e);
        }
    }

    private static Map<String, String> config(String... keysAndValues) {
        Map<String, String> config = new HashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            config.put(keysAndValues[i], keysAndValues[i + 1]);
        }
        return config;
    }

    @DataProvider(name = "configMaps")
    public static Object[][] configMaps() {
        return new Object[][]{
                // config, keys with a problem, exception of parseConfigMap, Client.Builder.build() throws
                {config("connection_timeout", "1000", "clickhouse_setting_max_threads", "2", "http_header_X_TEST", "a",
                        "custom_x", "1", "ssl_mode", "trust", "compression.method", "lz4",
                        "http_use_basic_auth", "yes", "socket_timeout", null),
                        Collections.emptyList(), null, false},
                {config("no_such_option", "1"), Collections.singletonList("no_such_option"),
                        ClientMisconfigurationException.class, true},
                {config("no_such_option", "1", "ignore_unknown_config_key", "true"),
                        Collections.singletonList("no_such_option"), null, false},
                {config("socket_timeout", "abc"), Collections.singletonList("socket_timeout"),
                        NumberFormatException.class, true},
                {config("connection_ttl", "1.5"), Collections.singletonList("connection_ttl"),
                        NumberFormatException.class, true},
                {config("ssl_mode", "none"), Collections.singletonList("ssl_mode"), IllegalArgumentException.class, true},
                {config("compression.method", "gzip"), Collections.singletonList("compression.method"),
                        IllegalArgumentException.class, true},
                {config("use_time_zone", "Mars/Olympus_Mons", "use_server_time_zone", "false"),
                        Collections.singletonList("use_time_zone"), ValidationUtils.SettingsValidationException.class,
                        true},
                {config("client_retry_on_failures", "NoSuchCause"),
                        Collections.singletonList("client_retry_on_failures"), IllegalArgumentException.class, true},
                {config("type_hint_mapping", "UInt64=no.such.Class"), Collections.singletonList("type_hint_mapping"),
                        ClientMisconfigurationException.class, true},
                {config("client_id_metadata", "a:b=c"), Collections.singletonList("client_id_metadata"),
                        ClientMisconfigurationException.class, true},
                {config("ssl_context", "x"), Collections.singletonList("ssl_context"), null, true},
                {config("custom_settings_prefix", "", "no_such_option", "1"),
                        Arrays.asList("custom_settings_prefix", "no_such_option"), ClientException.class, true},
                {config("custom_settings_prefix", null, "custom_x", "1"), Collections.emptyList(),
                        ClientException.class, false},
                {config("ssl_context", null), Collections.singletonList("ssl_context"), null, true},
                {config(null, "1", "socket_timeout", "abc"), Arrays.asList(null, "socket_timeout"),
                        NumberFormatException.class, true},
                {config("custom_settings_prefix", "my_", "my_x", "1", "custom_x", "1"),
                        Collections.singletonList("custom_x"), ClientMisconfigurationException.class, true},
                {config("socket_timeout", "abc", "no_such_option", "1", "ssl_mode", "foo"),
                        Arrays.asList("no_such_option", "socket_timeout", "ssl_mode"), NumberFormatException.class, true},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "configMaps")
    public void testValidateConfigMap(Map<String, String> config, List<String> problemKeys,
                                      Class<? extends Exception> parseException, boolean buildThrows) {
        Map<String, String> problems = ClientConfigProperties.validateConfigMap(config);
        Assert.assertEquals(new ArrayList<>(problems.keySet()), problemKeys);
        problems.forEach((key, problem) -> Assert.assertFalse(problem.trim().isEmpty(), "Problem of " + key));
        Assert.expectThrows(UnsupportedOperationException.class, () -> problems.put("a", "b"));

        if (parseException != null) {
            Exception e = Assert.expectThrows(Exception.class, () -> ClientConfigProperties.parseConfigMap(config));
            Assert.assertEquals(e.getClass(), parseException);
        } else {
            ClientConfigProperties.parseConfigMap(config);
        }

        Client.Builder builder = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("");
        if (buildThrows) {
            Assert.expectThrows(RuntimeException.class, () -> builder.setOptions(config).build().close());
        } else {
            builder.setOptions(config).build().close();
        }
    }

    private static int typeHintTargetInitializations;

    public static class TypeHintTarget {
        static {
            typeHintTargetInitializations++;
        }
    }

    @Test(groups = {"unit"})
    public void testValidateConfigMapDoesNotInitializeTypeHintClasses() {
        Map<String, String> config = config("type_hint_mapping", "UInt64=" + TypeHintTarget.class.getName());
        Assert.assertEquals(ClientConfigProperties.validateConfigMap(config), Collections.emptyMap());
        Assert.assertEquals(typeHintTargetInitializations, 0);
        ClientConfigProperties.parseConfigMap(config);
        Assert.assertEquals(typeHintTargetInitializations, 1);
    }

    @Test(groups = {"unit"})
    public void testValidateConfigMapProblems() {
        Map<String, String> problems = ClientConfigProperties.validateConfigMap(
                config("socket_timeout", "abc", "no_such_option", "1"));
        Assert.assertEquals(problems.get("socket_timeout"), "Invalid value: For input string: \"abc\"");
        Assert.assertEquals(problems.get("no_such_option"), "Unknown and unmapped config property");
    }

    @Test(groups = {"unit"})
    public void testConvertOperationSettingValueParsesStringForms() {
        // The string form of the client property, as set through operation settings (#3690).
        Assert.assertEquals(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.convertOperationSettingValue("None"),
                Collections.singletonList(ClientFaultCause.None));
        Assert.assertEquals(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE
                        .convertOperationSettingValue("NoHttpResponse, ConnectTimeout"),
                Arrays.asList(ClientFaultCause.NoHttpResponse, ClientFaultCause.ConnectTimeout));
        Assert.assertEquals(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE
                        .convertOperationSettingValue(Arrays.asList("ConnectTimeout")),
                Collections.singletonList(ClientFaultCause.ConnectTimeout));
        Assert.assertEquals(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE
                        .convertOperationSettingValue(Collections.singletonList(ClientFaultCause.None)),
                Collections.singletonList(ClientFaultCause.None));

        Assert.assertEquals(ClientConfigProperties.RETRY_ON_FAILURE.convertOperationSettingValue("0"), Integer.valueOf(0));
        Assert.assertEquals(ClientConfigProperties.RETRY_ON_FAILURE.convertOperationSettingValue(0L), Integer.valueOf(0));
        Assert.assertEquals(ClientConfigProperties.RETRY_ON_FAILURE.convertOperationSettingValue(2), Integer.valueOf(2));
        Assert.assertEquals(ClientConfigProperties.COMPRESS_SERVER_RESPONSE
                .convertOperationSettingValue("false"), Boolean.FALSE);
        Assert.assertEquals(ClientConfigProperties.COMPRESS_SERVER_RESPONSE
                .convertOperationSettingValue(Boolean.TRUE), Boolean.TRUE);
        Assert.assertNull(ClientConfigProperties.RETRY_ON_FAILURE.convertOperationSettingValue(null));
    }

    @Test(groups = {"unit"})
    public void testConvertOperationSettingValueRejectsInvalidValues() {
        ClientException e = Assert.expectThrows(ClientException.class,
                () -> ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.convertOperationSettingValue("NoSuchCause"));
        Assert.assertTrue(e.getMessage().contains("client_retry_on_failures"), e.getMessage());
        Assert.assertTrue(e.getCause() instanceof IllegalArgumentException);

        e = Assert.expectThrows(ClientException.class,
                () -> ClientConfigProperties.RETRY_ON_FAILURE.convertOperationSettingValue("abc"));
        Assert.assertTrue(e.getMessage().contains("retry"), e.getMessage());
        Assert.assertTrue(e.getCause() instanceof NumberFormatException);

        Assert.expectThrows(ClientException.class,
                () -> ClientConfigProperties.RETRY_ON_FAILURE.convertOperationSettingValue(1.5d));
        Assert.expectThrows(ClientException.class,
                () -> ClientConfigProperties.COMPRESS_SERVER_RESPONSE.convertOperationSettingValue("maybe"));
        Assert.expectThrows(ClientException.class,
                () -> ClientConfigProperties.COMPRESS_SERVER_RESPONSE.convertOperationSettingValue(1));
    }
}
