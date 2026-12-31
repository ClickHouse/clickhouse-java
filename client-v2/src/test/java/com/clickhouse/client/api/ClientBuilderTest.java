package com.clickhouse.client.api;

import com.clickhouse.client.api.enums.SSLMode;
import com.clickhouse.client.api.internal.HttpAPIClientHelper;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.net.ssl.SSLContext;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ClientBuilderTest {

    @Test
    public void testMaxCompressionBlockSize() {
        int configuredSize = 8 * 1024 * 1024;
        try (Client client = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("")
                .setMaxCompressionBlockSize(configuredSize)
                .build()) {
            Assert.assertEquals(
                    client.getConfiguration().get(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey()),
                    String.valueOf(configuredSize));
        }

        int minimumSize = 1024 * 1024;
        try (Client client = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("")
                .setMaxCompressionBlockSize(minimumSize)
                .build()) {
            Assert.assertEquals(
                    client.getConfiguration().get(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey()),
                    String.valueOf(minimumSize));
        }

        Assert.expectThrows(IllegalArgumentException.class,
                () -> new Client.Builder().setMaxCompressionBlockSize(minimumSize - 1));
        Assert.expectThrows(IllegalArgumentException.class,
                () -> new Client.Builder().setMaxCompressionBlockSize(
                        0x40000000 + 1));
    }

    @Test
    public void testMaxCompressionBlockSizeViaSetOption() {
        String configuredSize = "67108864";
        try (Client client = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setOption(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey(), configuredSize)
                .build()) {
            Assert.assertEquals(
                    client.getConfiguration().get(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey()),
                    configuredSize);
        }
    }

    @DataProvider
    public static Object[][] invalidMaxCompressionBlockSizes() {
        return new Object[][] {
                {"1048575"},
                {"1073741825"},
                {"invalid"},
        };
    }

    @Test(dataProvider = "invalidMaxCompressionBlockSizes")
    public void testInvalidMaxCompressionBlockSizeViaSetOption(String value) {
        Assert.expectThrows(IllegalArgumentException.class, () -> new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setOption(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey(), value)
                .build());
    }

    @Test
    public void testAddEndpointToleratesUnderscoreHostname() throws Exception {
        try (Client client = new Client.Builder()
                .addEndpoint("http://host_with_underscore:8123")
                .setUsername("default")
                .setPassword("")
                .build()) {

            String firstEndpoint = extractFirstEndpointUri(client);
            Assert.assertEquals(firstEndpoint, "http://host_with_underscore:8123/",
                    "Endpoint URI should preserve original hostname");
        }
    }

    @Test(dataProvider = "testSslModeViaString_DP")
    public void testSslModeViaString(String modeStr, SSLMode mode) {
        try (Client client = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("")
                .setOption(ClientConfigProperties.SSL_MODE.getKey(), modeStr)
                .build()) {
            Assert.assertEquals(client.getConfiguration().get(ClientConfigProperties.SSL_MODE.getKey()),
                    mode.name());
        }

        try (Client client = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("")
                .setSSLMode(mode)
                .build()) {
            Assert.assertEquals(client.getConfiguration().get(ClientConfigProperties.SSL_MODE.getKey()),
                    mode.name());
        }
    }

    @DataProvider
    public static Object[][] testSslModeViaString_DP() {
        return new Object[][] {
                {"DISABLED", SSLMode.DISABLED},
                {"disabled", SSLMode.DISABLED},
                {"TRUST", SSLMode.TRUST},
                {"trust", SSLMode.TRUST},
                {"VERIFY_CA", SSLMode.VERIFY_CA},
                {"verify_ca", SSLMode.VERIFY_CA},
                {"STRICT", SSLMode.STRICT},
                {"strict", SSLMode.STRICT},
        };
    }


    @Test
    public void testSslModeDisabledRejectedForHttpsRegardlessOfCase() {
        // Value supplied as a raw (non-canonical case) string via setOption must still be recognized
        // as DISABLED and rejected with ClientMisconfigurationException for an https endpoint.
        for (String value : new String[] { "DISABLED", "disabled", "Disabled" }) {
            Assert.expectThrows(ClientMisconfigurationException.class, () -> new Client.Builder()
                    .addEndpoint("https://localhost:8443")
                    .setUsername("default")
                    .setPassword("")
                    .setOption(ClientConfigProperties.SSL_MODE.getKey(), value)
                    .build());
        }
    }

    @Test
    public void testSslModeInvalidValueRejected() {
        Assert.expectThrows(ClientMisconfigurationException.class, () -> new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .setOption(ClientConfigProperties.SSL_MODE.getKey(), "verify-ca")
                .build());
    }

    @Test
    public void testSetSSLCipherSuitesStoredInConfiguration() throws Exception {
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .setSSLCipherSuites("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256")
                .build()) {
            Assert.assertEquals(extractConfiguration(client).get(ClientConfigProperties.SSL_CIPHER_SUITES.getKey()),
                    Arrays.asList("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"),
                    "Cipher suites set via the builder should be stored as a parsed list");
        }
    }

    @Test
    public void testStringSSLContextRejectedBySetOption() {
        Assert.expectThrows(ClientMisconfigurationException.class,
                () -> new Client.Builder().setOption(ClientConfigProperties.SSL_CONTEXT.getKey(), "not-a-context"));
    }

    @DataProvider(name = "sslMaterialWithCustomContext_DP")
    public static Object[][] sslMaterialWithCustomContext_DP() {
        return new Object[][] {
                { ClientConfigProperties.SSL_TRUST_STORE.getKey(), "/path/to/truststore.jks" },
                { ClientConfigProperties.SSL_KEYSTORE_TYPE.getKey(), "JKS" },
                { ClientConfigProperties.SSL_KEY_STORE_PASSWORD.getKey(), "secret" },
                { ClientConfigProperties.SSL_KEY.getKey(), "/path/to/client.key" },
                { ClientConfigProperties.CA_CERTIFICATE.getKey(), "/path/to/ca.crt" },
                { ClientConfigProperties.SSL_CERTIFICATE.getKey(), "/path/to/client.crt" },
        };
    }

    @Test(dataProvider = "sslMaterialWithCustomContext_DP")
    public void testCustomSSLContextRejectsOtherSslMaterial(String materialKey, String materialValue) throws Exception {
        SSLContext customContext = SSLContext.getInstance("TLS");
        customContext.init(null, null, null);

        Assert.expectThrows(ClientMisconfigurationException.class, () -> new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .setOption(materialKey, materialValue)
                .setSSLContext(customContext)
                .build());
    }

    @Test
    public void testCustomSSLContextAllowsSslMode() throws Exception {
        SSLContext customContext = SSLContext.getInstance("TLS");
        customContext.init(null, null, null);

        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .setSSLMode(SSLMode.VERIFY_CA)
                .setSSLContext(customContext)
                .build()) {
            Assert.assertSame(extractConfiguration(client).get(ClientConfigProperties.SSL_CONTEXT.getKey()),
                    customContext);
            Assert.assertEquals(client.getConfiguration().get(ClientConfigProperties.SSL_MODE.getKey()),
                    SSLMode.VERIFY_CA.name());
        }
    }

    @Test
    public void testSSLCipherSuitesViaSetOptionParsedAsList() throws Exception {
        // The comma-separated string form is the path used by URL/JDBC properties.
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .setOption(ClientConfigProperties.SSL_CIPHER_SUITES.getKey(),
                        "TLS_AES_256_GCM_SHA384,TLS_AES_128_GCM_SHA256")
                .build()) {
            Assert.assertEquals(extractConfiguration(client).get(ClientConfigProperties.SSL_CIPHER_SUITES.getKey()),
                    Arrays.asList("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"),
                    "Comma-separated cipher suites should be parsed into a list");
        }
    }

    @Test
    public void testTrustStoreAndClientCertificateConflictRejectedWithoutCustomContext() {
        // Contrast: without a custom SSLContext the trust-store/certificate conflict is still rejected.
        Assert.expectThrows(ClientMisconfigurationException.class, () -> new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .setSSLTrustStore("/path/to/truststore.jks")
                .setClientCertificate("client.crt")
                .build());
    }

    @Test
    public void testSetSSLContextStoredInConfiguration() throws Exception {
        SSLContext customContext = SSLContext.getInstance("TLS");
        customContext.init(null, null, null);

        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .setSSLContext(customContext)
                .build()) {
            Assert.assertSame(extractConfiguration(client).get(ClientConfigProperties.SSL_CONTEXT.getKey()),
                    customContext, "The application-supplied SSLContext should be stored in the configuration");
        }

        // Without setSSLContext the key must be absent so the client builds its own context.
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .build()) {
            Assert.assertNull(extractConfiguration(client).get(ClientConfigProperties.SSL_CONTEXT.getKey()),
                    "No SSLContext should be stored when none is supplied");
        }
    }

    @Test
    public void testClientBuildsWithCipherSuitesOverHttps() {
        // Exercises the HTTPS connection-socket-factory path with cipher suites configured (STRICT mode,
        // no SNI): the client must build without error.
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .setSSLCipherSuites("TLS_AES_256_GCM_SHA384")
                .build()) {
            Assert.assertNotNull(client);
        }
    }

    @Test
    public void testCreateSSLContextIgnoresCustomContext() throws Exception {
        SSLContext customContext = SSLContext.getInstance("TLS");
        customContext.init(null, null, null);

        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .build()) {
            HttpAPIClientHelper helper = extractHttpClientHelper(client);
            Map<String, Object> configWithCustom = new HashMap<>(extractConfiguration(client));
            configWithCustom.put(ClientConfigProperties.SSL_CONTEXT.getKey(), customContext);
            // createSSLContext only builds from trust/key material; selecting a custom context is
            // createHttpClient's responsibility, so this must not return the supplied context.
            Assert.assertNotSame(helper.createSSLContext(configWithCustom), customContext);
        }
    }

    @Test
    public void testCreateHttpClientRejectsNonSSLContextValue() throws Exception {
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setUsername("default")
                .setPassword("")
                .build()) {
            HttpAPIClientHelper helper = extractHttpClientHelper(client);
            Map<String, Object> configWithBadContext = new HashMap<>(extractConfiguration(client));
            configWithBadContext.put(ClientConfigProperties.SSL_CONTEXT.getKey(), "not-a-context");
            // A non-SSLContext value under 'ssl_context' is a misconfiguration; createHttpClient must
            // reject it instead of silently building a context from trust/key material.
            Assert.expectThrows(ClientMisconfigurationException.class,
                    () -> helper.createHttpClient(true, configWithBadContext));
        }
    }

    @Test(groups = {"unit"})
    public void testTokenProviderOwnershipAndContextInheritance() throws Exception {
        java.util.concurrent.atomic.AtomicInteger callerClosed = new java.util.concurrent.atomic.AtomicInteger();
        com.clickhouse.client.api.auth.TokenProvider sharedProvider = new com.clickhouse.client.api.auth.TokenProvider() {
            @Override
            public com.clickhouse.client.api.auth.Token getToken() {
                return new com.clickhouse.client.api.auth.Token("shared-token");
            }

            @Override
            public void close() {
                callerClosed.incrementAndGet();
            }
        };

        // Caller-supplied TokenProvider is NOT closed by Client.close() and rejects manual updaters.
        try (Client c1 = new Client.Builder().addEndpoint("http://localhost:8123").setTokenProvider(sharedProvider).build();
             Client c2 = new Client.Builder().addEndpoint("http://localhost:8123").setTokenProvider(sharedProvider).build()) {
            Assert.expectThrows(ClientMisconfigurationException.class, () -> c1.updateBearerToken("other"));
            Assert.expectThrows(ClientMisconfigurationException.class, () -> c1.updateAccessToken("Bearer other"));
            Assert.expectThrows(ClientMisconfigurationException.class, () -> c1.updateUserAndPassword("u", "p"));
        }
        Assert.assertEquals(callerClosed.get(), 0, "Client must not close caller-owned TokenProvider");

        // Factory-created TokenProvider IS closed by Client.close().
        java.util.concurrent.atomic.AtomicInteger factoryClosed = new java.util.concurrent.atomic.AtomicInteger();
        com.clickhouse.client.api.auth.TokenProviderFactory factory = () -> new com.clickhouse.client.api.auth.TokenProvider() {
            @Override
            public com.clickhouse.client.api.auth.Token getToken() {
                return new com.clickhouse.client.api.auth.Token("factory-token");
            }

            @Override
            public void close() {
                factoryClosed.incrementAndGet();
            }
        };

        try (Client c = new Client.Builder()
                .addEndpoint("https://localhost:8443")
                .setTokenProvider(factory)
                .build()) {
            Assert.assertNotNull(c);
        }
        Assert.assertEquals(factoryClosed.get(), 1, "Client must close factory-owned TokenProvider");

        // Partial-init failure closes factory-created TokenProvider before throwing.
        Assert.expectThrows(ClientMisconfigurationException.class, () -> new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("secret")
                .setTokenProvider(factory)
                .build());
        Assert.assertEquals(factoryClosed.get(), 2, "Factory-created provider must close when build() fails");

        // String token_provider is rejected in setOption.
        Assert.expectThrows(ClientMisconfigurationException.class,
                () -> new Client.Builder().setOption(ClientConfigProperties.TOKEN_PROVIDER.getKey(), "not-a-provider"));

        // setTokenProvider adds AuthFailed to client_retry_on_failures unless explicitly overridden.
        try (Client c = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setTokenProvider(sharedProvider)
                .build()) {
            @SuppressWarnings("unchecked")
            List<ClientFaultCause> causes = (List<ClientFaultCause>)
                    extractConfiguration(c).get(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey());
            Assert.assertTrue(causes.contains(ClientFaultCause.AuthFailed));
        }
        try (Client c = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .retryOnFailures(ClientFaultCause.NoHttpResponse)
                .setTokenProvider(sharedProvider)
                .build()) {
            @SuppressWarnings("unchecked")
            List<ClientFaultCause> causes = (List<ClientFaultCause>)
                    extractConfiguration(c).get(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey());
            Assert.assertFalse(causes.contains(ClientFaultCause.AuthFailed));
        }
        try (Client c = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("")
                .build()) {
            @SuppressWarnings("unchecked")
            List<ClientFaultCause> causes = (List<ClientFaultCause>)
                    extractConfiguration(c).get(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey());
            Assert.assertFalse(causes.contains(ClientFaultCause.AuthFailed));
        }
    }

    private static HttpAPIClientHelper extractHttpClientHelper(Client client) throws Exception {
        Field helperField = Client.class.getDeclaredField("httpClientHelper");
        helperField.setAccessible(true);
        return (HttpAPIClientHelper) helperField.get(client);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> extractConfiguration(Client client) throws Exception {
        Field configField = Client.class.getDeclaredField("configuration");
        configField.setAccessible(true);
        return (Map<String, Object>) configField.get(client);
    }

    private static String extractFirstEndpointUri(Client client) throws Exception {
        Field endpointsField = Client.class.getDeclaredField("endpoints");
        endpointsField.setAccessible(true);

        @SuppressWarnings("unchecked")
        List<com.clickhouse.client.api.transport.Endpoint> endpoints =
                (List<com.clickhouse.client.api.transport.Endpoint>) endpointsField.get(client);
        return endpoints.get(0).getURI().toString();
    }
}
