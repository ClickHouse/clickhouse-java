package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.ClientFaultCause;
import com.clickhouse.client.api.CompressionMethod;
import com.clickhouse.client.api.DataTransferException;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.enums.SSLMode;
import com.clickhouse.client.api.http.ClickHouseHttpProto;
import com.clickhouse.client.api.internal.HttpAPIClientHelper.CustomSSLConnectionFactory;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.api.transport.Endpoint;
import com.clickhouse.client.api.transport.HttpEndpoint;
import com.clickhouse.client.api.transport.internal.TransportRequest;
import com.clickhouse.client.api.transport.internal.TransportResponse;
import com.clickhouse.data.ClickHouseFormat;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.matching.RequestPatternBuilder;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import net.jpountz.lz4.LZ4Factory;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.io.BasicHttpClientConnectionManager;
import org.apache.hc.client5.http.ssl.SSLConnectionSocketFactory;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.io.entity.InputStreamEntity;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.http.message.BasicHeader;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.simple.SimpleLogger;
import org.slf4j.spi.LocationAwareLogger;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SNIServerName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.UnsupportedEncodingException;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.AlgorithmConstraints;
import java.security.AlgorithmParameters;
import java.security.CryptoPrimitive;
import java.security.Key;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.Provider;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Security;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class HttpAPIClientHelperTest {

    @Test
    public void testWrapExceptionAddsQueryIdToTransferFailure() {
        HttpAPIClientHelper helper = newHelper();
        DataTransferException failure = new DataTransferException("read failed");

        RuntimeException wrapped = helper.wrapException("request failed", failure, "query-123");

        assertSame(wrapped, failure);
        assertEquals(failure.getQueryId(), "query-123");
    }

    @Test
    public void testResponseStreamPreservesUnderlyingIOException() throws Exception {
        IOException socketClosed = new IOException("socket closed");
        InputStream failing = new InputStream() {
            @Override
            public int read() throws IOException {
                throw socketClosed;
            }
        };
        ClassicHttpResponse response = mock(ClassicHttpResponse.class);
        when(response.getCode()).thenReturn(200);
        when(response.getEntity()).thenReturn(new InputStreamEntity(failing, ContentType.APPLICATION_OCTET_STREAM));
        HttpAPIClientHelper helper = newHelper();
        injectMockHttpClient(helper, response);
        Map<String, Object> requestConfig = new HashMap<>();
        requestConfig.put(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), false);
        requestConfig.put(ClientConfigProperties.QUERY_ID.getKey(), "query-123");
        TransportRequest request = helper.createRequest(
                new HttpEndpoint("localhost", 8123, false, "/"), requestConfig, "SELECT 1");

        try (TransportResponse transportResponse = helper.executeRequest(request);
             InputStream input = transportResponse.createDataInputStream()) {
            IOException readFailure = Assert.expectThrows(IOException.class, input::read);
            assertSame(readFailure, socketClosed);
            IOException skipFailure = Assert.expectThrows(IOException.class, () -> input.skip(1));
            assertSame(skipFailure, socketClosed);
        }
    }

    /**
     * The configured cipher suites must be forwarded to the base {@link SSLConnectionSocketFactory}, which is
     * what enables them on each secure connection. This is the core of the cipher-suite feature.
     */
    @Test
    public void testCipherSuiteConstructorForwardsSuitesToBaseFactory() throws Exception {
        String[] suites = {"TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"};
        CustomSSLConnectionFactory factory = new CustomSSLConnectionFactory(
                null, SSLContext.getDefault(), (hostname, session) -> true, suites);

        assertEquals(baseSupportedCipherSuites(factory), suites,
                "configured cipher suites must reach the base socket factory that enables them per connection");
    }

    /**
     * The three-argument constructor is retained for backward compatibility and must delegate with no cipher
     * restriction, so callers that do not configure cipher suites keep the transport defaults.
     */
    @Test
    public void testLegacyConstructorAppliesNoCipherRestriction() throws Exception {
        CustomSSLConnectionFactory factory = new CustomSSLConnectionFactory(
                "legacy.example.com", SSLContext.getDefault(), (hostname, session) -> true);

        assertNull(baseSupportedCipherSuites(factory),
                "the legacy constructor must not restrict cipher suites");
    }

    /**
     * A configured SNI host is applied to every prepared socket via the standard SSL parameters.
     */
    @Test
    public void testConfiguredSniAppliedToPreparedSocket() throws Exception {
        CustomSSLConnectionFactory factory = new CustomSSLConnectionFactory(
                "sni.example.com", SSLContext.getDefault(), (hostname, session) -> true, null);

        SSLSocket socket = mock(SSLSocket.class);
        when(socket.getSSLParameters()).thenReturn(new SSLParameters());

        factory.prepareSocket(socket, null);

        ArgumentCaptor<SSLParameters> params = ArgumentCaptor.forClass(SSLParameters.class);
        verify(socket).setSSLParameters(params.capture());
        List<SNIServerName> serverNames = params.getValue().getServerNames();
        assertEquals(serverNames.size(), 1, "the configured SNI host must be applied to the socket");
        assertEquals(((SNIHostName) serverNames.get(0)).getAsciiName(), "sni.example.com");
    }

    /**
     * A blank SNI is treated as unset: the socket's SSL parameters must be left untouched so the defaults
     * (and any cipher suites the base factory already applied) are preserved.
     */
    @Test
    public void testBlankSniLeavesSocketParametersUntouched() throws Exception {
        CustomSSLConnectionFactory factory = new CustomSSLConnectionFactory(
                "  ", SSLContext.getDefault(), (hostname, session) -> true, null);

        SSLSocket socket = mock(SSLSocket.class);
        factory.prepareSocket(socket, null);

        verify(socket, never()).setSSLParameters(any());
    }

    /**
     * When cipher suites are configured in STRICT mode (no SNI), {@code createHttpClient} must build the
     * cipher-aware {@link CustomSSLConnectionFactory}, forward the configured suites to it, and pass a
     * {@code null} hostname verifier so the base factory keeps its default (verifying) behaviour - i.e.
     * restricting cipher suites must not silently disable hostname verification.
     */
    @Test
    public void testCreateHttpClientStrictWithCipherSuitesForwardsSuitesAndKeepsHostnameVerification() {
        Map<String, Object> config = new HashMap<>();
        config.put(ClientConfigProperties.SSL_CIPHER_SUITES.getKey(),
                Arrays.asList("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"));

        List<List<?>> calls = captureCustomFactoryConstruction(config);

        assertEquals(calls.size(), 1, "STRICT + cipher suites must build the cipher-aware custom factory");
        List<?> args = calls.get(0); // (socketSNI, sslContext, hostnameVerifier, enabledCipherSuites)
        assertNull(args.get(2), "STRICT must keep default hostname verification: the verifier passed to the "
                + "factory must be null so the base factory verifies hostnames");
        assertEquals((String[]) args.get(3), new String[]{"TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"},
                "the configured cipher suites must be forwarded to the connection socket factory");
    }

    /**
     * TRUST mode opts out of hostname verification, so the factory must receive a permissive (non-null)
     * verifier; with no cipher suites configured the factory must keep the transport defaults (no restriction).
     */
    @Test
    public void testCreateHttpClientTrustModeInstallsPermissiveVerifierWithoutCipherRestriction() {
        Map<String, Object> config = new HashMap<>();
        config.put(ClientConfigProperties.SSL_MODE.getKey(), SSLMode.TRUST);

        List<List<?>> calls = captureCustomFactoryConstruction(config);

        assertEquals(calls.size(), 1, "TRUST mode must build the custom factory to skip hostname verification");
        List<?> args = calls.get(0);
        assertNotNull(args.get(2), "TRUST mode must install a permissive hostname verifier");
        assertNull(args.get(3), "TRUST mode without configured cipher suites must not restrict cipher suites");
    }

    /**
     * A custom SNI host will not match the server certificate, so hostname verification is skipped (a
     * permissive verifier is installed) and the configured SNI is passed through to the factory.
     */
    @Test
    public void testCreateHttpClientCustomSniInstallsPermissiveVerifier() {
        Map<String, Object> config = new HashMap<>();
        config.put(ClientConfigProperties.SSL_SOCKET_SNI.getKey(), "sni.example.com");

        List<List<?>> calls = captureCustomFactoryConstruction(config);

        assertEquals(calls.size(), 1, "a custom SNI must build the custom factory");
        List<?> args = calls.get(0);
        assertEquals(args.get(0), "sni.example.com", "the configured SNI must be passed to the factory");
        assertNotNull(args.get(2), "a custom SNI host won't match the certificate, so a permissive verifier "
                + "is installed");
    }

    /**
     * Contrast case: the default STRICT path with no SNI and no cipher restriction must be unchanged - it
     * must NOT build the custom factory, so the plain verifying {@link SSLConnectionSocketFactory} is used.
     */
    @Test
    public void testCreateHttpClientStrictWithoutSniOrCiphersUsesPlainFactory() {
        List<List<?>> calls = captureCustomFactoryConstruction(new HashMap<>());

        assertEquals(calls.size(), 0, "default STRICT with no SNI and no cipher suites must keep using the "
                + "plain SSLConnectionSocketFactory (unchanged behaviour)");
    }

    /**
     * Socket buffer sizes are left to the operating system unless the application configures them: an
     * unconfigured buffer must stay at the transport default (0 = not applied to the socket), while a
     * configured one must reach the socket configuration.
     */
    @Test(dataProvider = "socketBufferSizes")
    public void testSocketBufferSizesAppliedOnlyWhenConfigured(Integer rcvBufSize, Integer sndBufSize,
                                                               int expectedRcvBufSize, int expectedSndBufSize) {
        Map<String, Object> config = new HashMap<>();
        if (rcvBufSize != null) {
            config.put(ClientConfigProperties.SOCKET_RCVBUF_OPT.getKey(), rcvBufSize);
        }
        if (sndBufSize != null) {
            config.put(ClientConfigProperties.SOCKET_SNDBUF_OPT.getKey(), sndBufSize);
        }
        config.put(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey(), 3000);

        SocketConfig socketConfig = captureSocketConfig(config);

        assertEquals(socketConfig.getRcvBufSize(), expectedRcvBufSize,
                "receive buffer size must be applied only when configured");
        assertEquals(socketConfig.getSndBufSize(), expectedSndBufSize,
                "send buffer size must be applied only when configured");
        // contrast: a socket option that is set must still reach the socket configuration
        assertEquals(socketConfig.getSoTimeout().toMilliseconds(), 3000);
    }

    @DataProvider(name = "socketBufferSizes")
    private static Object[][] socketBufferSizes() {
        return new Object[][]{
                {null, null, 0, 0},
                {100_000, null, 100_000, 0},
                {null, 200_000, 0, 200_000},
                {100_000, 200_000, 100_000, 200_000},
        };
    }

    /**
     * VERIFY_CA validates the certificate chain but skips hostname verification (the connection hostname may
     * legitimately differ), so - like TRUST - it must install a permissive verifier. This pins the second
     * mode that opts out of hostname verification, distinct from the TRUST path.
     */
    @Test
    public void testCreateHttpClientVerifyCaModeInstallsPermissiveVerifier() {
        Map<String, Object> config = new HashMap<>();
        config.put(ClientConfigProperties.SSL_MODE.getKey(), SSLMode.VERIFY_CA);

        List<List<?>> calls = captureCustomFactoryConstruction(config);

        assertEquals(calls.size(), 1, "VERIFY_CA must build the custom factory to skip hostname verification");
        List<?> args = calls.get(0);
        assertNotNull(args.get(2), "VERIFY_CA must install a permissive hostname verifier");
        assertNull(args.get(3), "VERIFY_CA without configured cipher suites must not restrict cipher suites");
    }

    /**
     * SNI and cipher suites are independent concerns and must combine: a custom SNI still installs the
     * permissive verifier while the configured cipher suites are forwarded to the same factory - i.e. cipher
     * forwarding is not tied to the STRICT/cipher-triggered path.
     */
    @Test
    public void testCreateHttpClientSniAndCipherSuitesCombine() {
        Map<String, Object> config = new HashMap<>();
        config.put(ClientConfigProperties.SSL_SOCKET_SNI.getKey(), "sni.example.com");
        config.put(ClientConfigProperties.SSL_CIPHER_SUITES.getKey(),
                Arrays.asList("TLS_AES_256_GCM_SHA384"));

        List<List<?>> calls = captureCustomFactoryConstruction(config);

        assertEquals(calls.size(), 1, "SNI + cipher suites must build the custom factory");
        List<?> args = calls.get(0);
        assertEquals(args.get(0), "sni.example.com", "the configured SNI must be passed to the factory");
        assertNotNull(args.get(2), "a custom SNI installs a permissive verifier even when cipher suites are set");
        assertEquals((String[]) args.get(3), new String[]{"TLS_AES_256_GCM_SHA384"},
                "the configured cipher suites must still be forwarded when SNI is also set");
    }

    /**
     * Boundary case: an empty cipher-suite list must be treated as "no restriction" (transport defaults), exactly
     * like an unset value - it must NOT be turned into an empty cipher array, which would enable zero suites
     * and make every handshake fail. STRICT with no SNI therefore keeps using the plain factory.
     */
    @Test
    public void testCreateHttpClientEmptyCipherSuitesTreatedAsNoRestriction() {
        Map<String, Object> config = new HashMap<>();
        config.put(ClientConfigProperties.SSL_CIPHER_SUITES.getKey(), Collections.emptyList());

        List<List<?>> calls = captureCustomFactoryConstruction(config);

        assertEquals(calls.size(), 0, "an empty cipher-suite list must be treated as no restriction "
                + "(transport defaults), so the plain SSLConnectionSocketFactory is used");
    }

    /** Connect, socket and query timeout of the clients of {@link #testTlsHandshakeWithLocalServer}. */
    private static final long LOCAL_TLS_TIMEOUT_MS = 10_000L;

    @DataProvider(name = "testTlsHandshakeWithLocalServerProvider")
    public static Object[][] testTlsHandshakeWithLocalServerProvider() throws Exception {
        // {the only TLS version of the server, its only named group or null for its defaults, an EC certificate of the
        // server besides its RSA certificate, connection pool, null for this JVM or a JVM option or CLIENT_FIRST for a
        // new JVM, the JVM option disables the TLS version of the server}
        List<Object[]> cases = new ArrayList<>();
        List<String> groups = Arrays.asList(LocalTlsServer.jdkNamedGroups());
        String laterGroup = groups.contains("secp384r1") ? "secp384r1" : groups.get(groups.size() - 1);
        for (String group : groups) {
            for (boolean connectionPool : new boolean[]{true, false}) {
                cases.add(new Object[]{"TLSv1.3", group, false, connectionPool, null, false});
            }
        }
        for (boolean connectionPool : new boolean[]{true, false}) {
            cases.add(new Object[]{"TLSv1.2", null, true, connectionPool, null, false});
            cases.add(new Object[]{"TLSv1.2", null, false, connectionPool, null, false});
            cases.add(new Object[]{"TLSv1.2", null, true, connectionPool, "-Djdk.tls.client.protocols=TLSv1.3", true});
            cases.add(new Object[]{"TLSv1.3", null, true, connectionPool, "-Djdk.tls.client.protocols=TLSv1.2", true});
            for (String configured : new String[]{"x25519", "secp384r1"}) {
                cases.add(new Object[]{"TLSv1.3", configured, false, connectionPool,
                        "-Djdk.tls.namedGroups=x25519,secp384r1", false});
            }
            cases.add(new Object[]{"TLSv1.3", laterGroup, false, connectionPool, LocalTlsServer.CLIENT_FIRST, false});
        }
        return cases.toArray(new Object[0][]);
    }

    /**
     * The client completes the TLS handshake with a local HTTPS server, and sends its query on that connection, with
     * one TLS connection. The server accepts one TLS version. For TLS 1.3, the server also accepts only one named
     * group, in one case for each group that a socket of the JDK offers by default. A group after the key shares of
     * the client needs a HelloRetryRequest. The client has the default TLS settings and its default retries, trusts
     * the test CA through {@link Client.Builder#setRootCertificate(String)}, and runs with and without a connection
     * pool. A socket of the JDK gives the expected result of each case. A case with a JVM option runs in a new JVM.
     * When the option does not enable the TLS version of the server, the client must fail the handshake and send no
     * query, and then complete it with a server of the other TLS version. In the {@link LocalTlsServer#CLIENT_FIRST}
     * case, the client makes the first SSL context of a new JVM. Each other case also runs a client with no TLS option
     * (when the default trust store of the JVM has a CA), and a client that trusts only another CA with the name of
     * the test CA. When the handshake must fail, they must fail it too. Else they must refuse the certificate of the
     * server: no CA that they trust signed it. Before each client and after its query, the TLS settings of the JVM
     * must be the ones that the JVM had at its start.
     */
    @Test(dataProvider = "testTlsHandshakeWithLocalServerProvider")
    public void testTlsHandshakeWithLocalServer(String protocol, String group, boolean ecCertificate,
                                                boolean connectionPool, String newJvm, boolean jdkMustFail)
            throws Exception {
        Map<String, String> startSettings = LocalTlsServer.startSettings();
        if (newJvm == null) {
            LocalTlsServer.checkClient(protocol, group, ecCertificate, connectionPool, false, startSettings);
        } else if (LocalTlsServer.CLIENT_FIRST.equals(newJvm)) {
            LocalTlsServer.checkClientFirst(group, connectionPool, startSettings);
        } else {
            LocalTlsServer.runInNewJvm(newJvm, "case", protocol, String.valueOf(group), String.valueOf(ecCertificate),
                    String.valueOf(connectionPool), String.valueOf(jdkMustFail));
        }
    }

    @Test
    public void testExecuteRequestThrowsConnectExceptionOn502() throws Exception {
        Map<String, Object> configuration = new HashMap<>();
        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(configuration, LZ4Factory.fastestInstance());

        CloseableHttpClient mockHttpClient = mock(CloseableHttpClient.class);
        Field httpClientField = HttpAPIClientHelper.class.getDeclaredField("httpClient");
        httpClientField.setAccessible(true);
        httpClientField.set(helper, mockHttpClient);

        ClassicHttpResponse mockResponse = mock(ClassicHttpResponse.class);
        when(mockResponse.getCode()).thenReturn(502);
        HttpEntity mockEntity = mock(HttpEntity.class);
        when(mockResponse.getEntity()).thenReturn(mockEntity);

        when(mockHttpClient.executeOpen(any(), any(), any())).thenReturn(mockResponse);

        Endpoint endpoint = new HttpEndpoint("localhost", 8123, false, "/");
        try {
            TransportRequest req = helper.createRequest(endpoint, new HashMap<>(), "SELECT 1");
            helper.executeRequest(req).close();
            Assert.fail("Expected ConnectException to be thrown");
        } catch (ConnectException e) {
            // expected
        } catch (Exception e) {
            Assert.fail("Expected ConnectException to be thrown, but got: " + e.getClass().getName(), e);
        }
    }

    @Test
    public void testExecuteRequestThrowsConnectExceptionOn503() throws Exception {
        Map<String, Object> configuration = new HashMap<>();
        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(configuration, LZ4Factory.fastestInstance());

        CloseableHttpClient mockHttpClient = mock(CloseableHttpClient.class);
        Field httpClientField = HttpAPIClientHelper.class.getDeclaredField("httpClient");
        httpClientField.setAccessible(true);
        httpClientField.set(helper, mockHttpClient);

        ClassicHttpResponse mockResponse = mock(ClassicHttpResponse.class);
        when(mockResponse.getCode()).thenReturn(503);
        HttpEntity mockEntity = mock(HttpEntity.class);
        when(mockResponse.getEntity()).thenReturn(mockEntity);

        when(mockHttpClient.executeOpen(any(), any(), any())).thenReturn(mockResponse);

        Endpoint endpoint = new HttpEndpoint("localhost", 8123, false, "/");
        try {
            TransportRequest req = helper.createRequest(endpoint, new HashMap<>(), "SELECT 1");
            helper.executeRequest(req).close();
            Assert.fail("Expected ConnectException to be thrown");
        } catch (ConnectException e) {
            // expected
        } catch (Exception e) {
            Assert.fail("Expected ConnectException to be thrown, but got: " + e.getClass().getName(), e);
        }
    }

    @DataProvider(name = "serverExceptionRetryCases")
    public static Object[][] serverExceptionRetryCases() {
        ServerException retryable = new ServerException(202, "TOO_MANY_SIMULTANEOUS_QUERIES", 500, "q1");
        ServerException nonRetryable = new ServerException(60, "TABLE_NOT_FOUND", 404, "q2");
        return new Object[][]{
                // ServerException thrown directly (behaviour that already worked; pinned as contrast).
                {retryable, true},
                {nonRetryable, false},
                // ServerException wrapped as the cause of another exception: the branch matches on the
                // cause, so the decision must come from the cause and must not throw ClassCastException.
                {new RuntimeException("transport failure", retryable), true},
                {new RuntimeException("transport failure", nonRetryable), false},
        };
    }

    /**
     * {@link HttpAPIClientHelper#shouldRetry} enters its ServerException branch when either the thrown
     * exception or its cause is a {@link ServerException}, so it must derive the retry decision from
     * whichever one is the {@code ServerException}. Casting the wrapper unconditionally throws
     * {@link ClassCastException} when only the cause is a {@code ServerException}.
     */
    @Test(dataProvider = "serverExceptionRetryCases")
    public void testShouldRetryUsesServerExceptionFromCause(Throwable ex, boolean expectedRetry) {
        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(new HashMap<>(), LZ4Factory.fastestInstance());
        // Empty request settings -> default client_retry_on_failures, which includes ServerRetryable.
        assertEquals(helper.shouldRetry(ex, new HashMap<>()), expectedRetry);
    }

    @DataProvider(name = "serverTimeoutExceededRetryCases")
    public static Object[][] serverTimeoutExceededRetryCases() {
        ServerException timeout = new ServerException(ServerException.EXECUTION_TIMEOUT, "TIMEOUT_EXCEEDED", 500, "q1");
        ServerException tooManyQueries = new ServerException(202, "TOO_MANY_SIMULTANEOUS_QUERIES", 500, "q2");
        List<ClientFaultCause> timeoutOnly = Collections.singletonList(ClientFaultCause.ServerTimeoutExceeded);
        List<ClientFaultCause> retryableOnly = Collections.singletonList(ClientFaultCause.ServerRetryable);
        return new Object[][]{
                {null, timeout, false},
                {timeoutOnly, timeout, true},
                {timeoutOnly, new RuntimeException("transport failure", timeout), true},
                {retryableOnly, timeout, false},
                {retryableOnly, new RuntimeException("transport failure", timeout), false},
                {timeoutOnly, tooManyQueries, false},
                {retryableOnly, tooManyQueries, true},
                {Arrays.asList(ClientFaultCause.ServerRetryable, ClientFaultCause.ServerTimeoutExceeded), timeout, true},
                {Arrays.asList(ClientFaultCause.None, ClientFaultCause.ServerTimeoutExceeded), timeout, false},
        };
    }

    @Test(dataProvider = "serverTimeoutExceededRetryCases")
    public void testShouldRetryServerTimeoutExceeded(List<ClientFaultCause> retryCauses, Throwable ex,
                                                     boolean expectedRetry) {
        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(new HashMap<>(), LZ4Factory.fastestInstance());
        Map<String, Object> requestSettings = new HashMap<>();
        if (retryCauses != null) {
            requestSettings.put(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(), retryCauses);
        }
        assertEquals(helper.shouldRetry(ex, requestSettings), expectedRetry);
    }

    /**
     * A multipart body (statement parameters sent as form data) is never compressed, so the request must not
     * declare a content encoding - the server would try to decompress the plain body and fail with
     * LZ4_DECODER_FAILED. A request that is not multipart, and response compression, keep their signalling.
     */
    @DataProvider(name = "requestCompressionSignalling")
    public static Object[][] requestCompressionSignalling() {
        return new Object[][] {
                // clientCompression, useHttpCompression, sendParamsInBody, withParams,
                //         contentEncoding, acceptEncoding, decompressParam
                {true, true, true, true, null, "lz4", false},
                {true, true, true, false, "lz4", "lz4", false}, // no parameters -> not a multipart request
                {true, true, false, true, "lz4", "lz4", false},
                {false, true, true, true, null, "lz4", false},
                {true, false, true, true, null, null, false},
                {true, false, false, true, null, null, true},
        };
    }

    @Test(dataProvider = "requestCompressionSignalling")
    public void testRequestCompressionSignalling(boolean clientCompression, boolean useHttpCompression,
                                                 boolean sendParamsInBody, boolean withParams,
                                                 String expectedContentEncoding, String expectedAcceptEncoding,
                                                 boolean expectDecompressParam) {
        Map<String, Object> reqConfig = compressionConfig(clientCompression, useHttpCompression, sendParamsInBody);
        if (withParams) {
            reqConfig.put(HttpAPIClientHelper.KEY_STATEMENT_PARAMS, Collections.singletonMap("p1", "1"));
        }

        HttpPost req = newHelper().createRequest(new HttpEndpoint("localhost", 8123, false, "/"), reqConfig,
                "SELECT {p1:Int32}").getDelegate();

        String setup = "clientCompression=" + clientCompression + ", useHttpCompression=" + useHttpCompression
                + ", sendParamsInBody=" + sendParamsInBody + ", withParams=" + withParams;
        assertEquals(headerValue(req, HttpHeaders.CONTENT_ENCODING), expectedContentEncoding,
                "unexpected " + HttpHeaders.CONTENT_ENCODING + " for " + setup);
        assertEquals(req.getEntity().getContentEncoding(), expectedContentEncoding,
                "the request body entity must declare the same encoding as the request for " + setup);
        assertEquals(headerValue(req, HttpHeaders.ACCEPT_ENCODING), expectedAcceptEncoding,
                "response compression signalling must not depend on the request body form");

        String query = req.getRequestUri();
        assertEquals(query.contains(ClickHouseHttpProto.QPARAM_DECOMPRESS + "=1"), expectDecompressParam,
                "unexpected " + ClickHouseHttpProto.QPARAM_DECOMPRESS + " parameter in " + query);
        assertEquals(query.contains(ClickHouseHttpProto.QPARAM_ENABLE_HTTP_COMPRESSION + "=1"), useHttpCompression,
                "unexpected " + ClickHouseHttpProto.QPARAM_ENABLE_HTTP_COMPRESSION + " parameter in " + query);
    }

    @DataProvider(name = "contentEncodingHeaderNames")
    public static Object[][] contentEncodingHeaderNames() {
        return new Object[][] {{HttpHeaders.CONTENT_ENCODING}, {"content-encoding"}};
    }

    /**
     * A content encoding set by the application through {@code http_header_*} cannot make the plain multipart
     * body compressed either, so it must not reach the server, whatever the header is spelled like.
     */
    @Test(dataProvider = "contentEncodingHeaderNames")
    public void testCustomContentEncodingHeaderRemovedForMultipartRequest(String headerName) {
        Map<String, Object> reqConfig = compressionConfig(false, false, true);
        reqConfig.put(HttpAPIClientHelper.KEY_STATEMENT_PARAMS, Collections.singletonMap("p1", "1"));
        reqConfig.put(ClientConfigProperties.HTTP_HEADER_PREFIX + headerName, "lz4");

        HttpPost req = newHelper().createRequest(new HttpEndpoint("localhost", 8123, false, "/"), reqConfig,
                "SELECT {p1:Int32}").getDelegate();

        assertNull(headerValue(req, HttpHeaders.CONTENT_ENCODING),
                "a custom " + headerName + " must be removed from a multipart request");
    }

    /**
     * A request that is not multipart is unaffected: a content encoding set by the application through
     * {@code http_header_*} still reaches the server.
     */
    @Test(dataProvider = "contentEncodingHeaderNames")
    public void testCustomContentEncodingHeaderKeptForRequestWithoutParams(String headerName) {
        Map<String, Object> reqConfig = compressionConfig(false, false, true);
        reqConfig.put(ClientConfigProperties.HTTP_HEADER_PREFIX + headerName, "lz4");

        HttpPost req = newHelper().createRequest(new HttpEndpoint("localhost", 8123, false, "/"), reqConfig,
                "SELECT 1").getDelegate();

        assertEquals(headerValue(req, HttpHeaders.CONTENT_ENCODING), "lz4",
                "a custom " + headerName + " must be kept on a request that is not multipart");
    }

    /**
     * Data is streamed into the request body, so an insert is never a multipart request and keeps compressing
     * its body even when the client is configured to send statement parameters in the body.
     */
    @Test
    public void testDataRequestKeepsContentEncodingWhenParamsInBodyEnabled() {
        Map<String, Object> reqConfig = compressionConfig(true, true, true);

        HttpPost req = newHelper().createRequest(new HttpEndpoint("localhost", 8123, false, "/"), reqConfig,
                out -> out.write(1)).getDelegate();

        assertEquals(headerValue(req, HttpHeaders.CONTENT_ENCODING), "lz4",
                "an insert body is compressed, so the request must declare the content encoding");
    }

    private static HttpAPIClientHelper newHelper() {
        return HttpAPIClientHelperFactory.newHelper(new HashMap<>(), LZ4Factory.fastestInstance());
    }

    private static Map<String, Object> compressionConfig(boolean clientCompression, boolean useHttpCompression,
                                                         boolean sendParamsInBody) {
        Map<String, Object> reqConfig = new HashMap<>();
        reqConfig.put(ClientConfigProperties.COMPRESS_CLIENT_REQUEST.getKey(), clientCompression);
        reqConfig.put(ClientConfigProperties.USE_HTTP_COMPRESSION.getKey(), useHttpCompression);
        reqConfig.put(ClientConfigProperties.HTTP_SEND_PARAMS_IN_BODY.getKey(), sendParamsInBody);
        return reqConfig;
    }

    /**
     * {@link Client#updateClientName(String)} composes the {@code User-Agent} value again and keeps it, so every
     * following request with that client name gets the same value.
     */
    @Test
    public void testUserAgentKeptAfterClientNameUpdate() throws Exception {
        try (Client client = newClient("my-app/1.0")) {
            client.updateClientName("new-app/2.0");
            HttpAPIClientHelper helper = helperOf(client);

            String userAgent = userAgentHeader(helper, "new-app/2.0");
            assertEquals(userAgent, "new-app/2.0 " + clientPart());
            assertSame(userAgentHeader(helper, "new-app/2.0"), userAgent);
        }
    }

    /**
     * A {@code User-Agent} value of the client configuration that is longer than 200 characters is reported by its
     * length, without the value, as a warning when the client is created and when the client name changes. A value composed for one request is not
     * logged, so that the log does not repeat for every request.
     */
    @Test
    public void testLongUserAgentLoggedAsWarning() throws Exception {
        String atLimit = String.join("", Collections.nCopies(200 - 1 - clientPart().length(), "x"));
        String overLimit = atLimit + "x";
        String warning = "The User-Agent value is ";

        assertFalse(captureStdErr(() -> newClient(atLimit).close()).contains(warning));
        String logged = captureStdErr(() -> newClient(overLimit).close());
        assertTrue(logged.contains(warning + "201 characters long, more than 200."), logged);
        assertFalse(logged.contains(overLimit), "the User-Agent value must not be logged: " + logged);

        try (Client client = newClient("my-app/1.0")) {
            HttpAPIClientHelper helper = helperOf(client);
            assertFalse(captureStdErr(() -> userAgentHeader(helper, overLimit)).contains(warning));
            assertTrue(captureStdErr(() -> client.updateClientName(overLimit)).contains(warning));
        }
    }

    private static Client newClient(String clientName) {
        return new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("")
                .setClientName(clientName)
                .build();
    }

    private static HttpAPIClientHelper helperOf(Client client) throws Exception {
        Field helperField = Client.class.getDeclaredField("httpClientHelper");
        helperField.setAccessible(true);
        return (HttpAPIClientHelper) helperField.get(client);
    }

    private static Map<String, Object> clientNameConfig(String clientName) {
        Map<String, Object> config = new HashMap<>();
        config.put(ClientConfigProperties.CLIENT_NAME.getKey(), clientName);
        return config;
    }

    private static String userAgentHeader(HttpAPIClientHelper helper, String clientName) {
        HttpPost req = helper.createRequest(new HttpEndpoint("localhost", 8123, false, "/"),
                clientNameConfig(clientName), "SELECT 1").getDelegate();
        return headerValue(req, HttpHeaders.USER_AGENT);
    }

    private static String clientPart() {
        return "clickhouse-java-v2/" + Client.clientVersion + " (lv:java/" + System.getProperty("java.version")
                + "; os:" + System.getProperty("os.name") + "; arch:" + System.getProperty("os.arch") + "; hc:ahc_"
                + Versions.APACHE_HTTP_CLIENT + ")";
    }

    private static String headerValue(HttpPost req, String name) {
        Header header = req.getFirstHeader(name);
        return header == null ? null : header.getValue();
    }

    /**
     * A server error is logged at WARN only for an unknown status code (the switch's default branch). Known
     * error paths emit no server-error WARN: readError surfaces an exception-code error, a mapped code (502)
     * throws a descriptive exception, and 200 is not an error.
     */
    @DataProvider(name = "serverErrorLogging")
    public static Object[][] serverErrorLogging() {
        return new Object[][] {
                // statusCode, exceptionCodeHeader (null => header absent), expectServerErrorWarn
                {480, null, true},    // unknown status code -> context-free ClientException -> logged
                {400, "62", false},   // known ClickHouse error (exception-code header) -> readError surfaces it
                {502, null, false},   // mapped status code -> descriptive ConnectException
                {200, null, false},   // success -> not an error
        };
    }

    @Test(dataProvider = "serverErrorLogging")
    public void testServerErrorLoggedOnlyForUnknownStatus(int statusCode, String exceptionCode,
                                                          boolean expectServerErrorWarn) throws Exception {
        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(new HashMap<>(), LZ4Factory.fastestInstance());
        injectMockHttpClient(helper, mockResponse(statusCode, exceptionCode));

        Map<String, Object> reqConfig = new HashMap<>();
        reqConfig.put(ClientConfigProperties.QUERY_ID.getKey(), "qid-log-test");
        Endpoint endpoint = new HttpEndpoint("localhost", 8123, false, "/");

        String logged = captureStdErr(() -> {
            try {
                helper.executeRequest(helper.createRequest(endpoint, reqConfig, "SELECT 1")).close();
            } catch (Exception expected) {
                // error status codes are rethrown to the caller; we assert only on what was logged
            }
        });

        if (expectServerErrorWarn) {
            assertTrue(logged.contains("Server returned error response"),
                    "an unknown status code must be logged at WARN: " + logged);
            assertTrue(logged.contains(String.valueOf(statusCode)), "the HTTP status code must be logged: " + logged);
            assertTrue(logged.contains("qid-log-test"), "the query id must be logged: " + logged);
            assertTrue(logged.contains("localhost:8123"), "the authority must be logged: " + logged);
        } else {
            assertFalse(logged.contains("Server returned error response"),
                    "status " + statusCode + " must not emit a server-error WARN: " + logged);
        }

    }

    /**
     * Response compression wraps the error body, but ClickHouse still sends that body as plain text.
     * The first compressed-block header byte then falls on the text ('x' or 'c' in "Exception").
     * The reader must keep that text, including the part past the 25-byte header.
     */
    @DataProvider(name = "plainTextErrorsMisreadAsLz4")
    public static Object[][] plainTextErrorsMisreadAsLz4() {
        return new Object[][] {
                // 3-digit code: header byte 16 is 'x' (120)
                {372, "Code: 372. DB::Exception: Session doesn't exist (SESSION_NOT_FOUND) marker-372"},
                // 2-digit code: header byte 16 is 'c' (99)
                {60, "Code: 60. DB::Exception: Table default.t does not exist (UNKNOWN_TABLE) marker-60"},
                // 4-digit code: the exception prefix runs past the compressed-block header
                {1002, "Code: 1002. DB::Exception: Unknown table function (UNKNOWN_FUNCTION) marker-1002"},
        };
    }

    @Test(dataProvider = "plainTextErrorsMisreadAsLz4")
    public void testPlainTextClickHouseErrorIsReadWhenResponseCompressionIsEnabled(int serverCode, String body) {
        HttpAPIClientHelper helper = newHelper();
        ClassicHttpResponse response = compressedPlainTextResponse(serverCode, body);

        String logged = captureStdErr(() -> {
            Exception error = helper.readError(new HttpPost("http://localhost:8123/"), response);
            ServerException serverError = (ServerException) error;
            assertEquals(serverError.getCode(), serverCode);
            assertTrue(serverError.getMessage().contains("marker-" + serverCode), serverError.getMessage());
            assertFalse(serverError.getMessage().contains("Unreadable error message"), serverError.getMessage());
        });
        assertFalse(logged.contains("Failed to read error message"), logged);
    }

    @Test
    public void testPlainTextNonClickHouseErrorIsReadWhenResponseCompressionIsEnabled() {
        String body = "upstream rejected the request before ClickHouse parsed it marker-proxy";
        HttpAPIClientHelper helper = newHelper();
        ClassicHttpResponse response = compressedPlainTextResponse(0, body);

        Exception error = helper.readError(new HttpPost("http://localhost:8123/"), response);
        ServerException serverError = (ServerException) error;
        assertEquals(serverError.getCode(), ServerException.CODE_UNKNOWN);
        assertTrue(serverError.getMessage().contains("marker-proxy"), serverError.getMessage());
    }

    @Test
    public void testPlainTextErrorIsRecoveredWhenMagicByteCollides() {
        byte[] body = new byte[48];
        Arrays.fill(body, (byte) 'a');
        body[CompressedBlockInputStream.MAGIC_NUM_POS] = CompressedBlockInputStream.MAGIC_LZ4;
        CompressedBlockInputStream.setInt32(body, 17, CompressedBlockInputStream.DEFAULT_MAX_BLOCK_SIZE + 1);
        HttpEntity raw = new ByteArrayEntity(body, ContentType.TEXT_PLAIN);
        HttpEntity compressed = new CompressedBlockEntity(raw, false, true, false, 1024,
                CompressedBlockInputStream.DEFAULT_MAX_BLOCK_SIZE, true,
                LZ4Factory.fastestInstance(), CompressionMethod.LZ4);
        HttpAPIClientHelper helper = newHelper();

        ServerException serverError = readNonClickHouseError(helper, responseWithEntity(compressed));

        assertFalse(serverError.getMessage().startsWith("unknown server error"), serverError.getMessage());
        assertTrue(serverError.getMessage().contains("transport error: 502"), serverError.getMessage());
    }

    /**
     * The compressed reader consumes the 25-byte header, then the body ends.
     * The message is that header, not "unknown server error".
     */
    @Test
    public void testNonClickHouseErrorKeepsHeaderWhenBodyEndsThere() {
        String headerText = "abcdefghijabcdefghijabcde"; // exactly one compressed-block header
        assertEquals(headerText.length(), CompressedBlockInputStream.HEADER_LENGTH);
        HttpAPIClientHelper helper = newHelper();

        ServerException serverError = readNonClickHouseError(helper, compressedPlainTextResponse(0, headerText));

        assertEquals(serverError.getMessage(), headerText + " (transport error: 502)");
    }

    /**
     * The reader keeps at most {@code ERROR_BODY_BUFFER_SIZE} bytes. Bytes past that cap are dropped.
     */
    @Test
    public void testNonClickHouseErrorMessageIsCappedAtBuffer() {
        final int cap = 1024;
        byte[] body = new byte[cap + 4];
        Arrays.fill(body, (byte) 'a');
        byte[] head = "HEAD".getBytes(StandardCharsets.UTF_8);
        byte[] tail = "TAIL".getBytes(StandardCharsets.UTF_8);
        System.arraycopy(head, 0, body, 0, head.length);
        body[cap - 1] = 'Z';
        System.arraycopy(tail, 0, body, cap, tail.length);
        HttpAPIClientHelper helper = newHelper();

        ServerException serverError = readNonClickHouseError(helper,
                compressedPlainTextResponse(0, new String(body, StandardCharsets.UTF_8)));

        assertEquals(serverError.getMessage(),
                new String(body, 0, cap, StandardCharsets.UTF_8) + " (transport error: 502)");
    }

    /**
     * A stream that reports more bytes than the destination array must not extend the message past the buffer.
     */
    @Test
    public void testNonClickHouseErrorIgnoresReadCountPastBuffer() {
        final int cap = 1024; // ERROR_BODY_BUFFER_SIZE
        byte[] payload = "proxy-marker".getBytes(StandardCharsets.UTF_8);
        InputStream lying = new InputStream() {
            private boolean readOnce;

            @Override
            public int read() {
                return -1;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (readOnce || len <= 0) {
                    return -1;
                }
                readOnce = true;
                Arrays.fill(b, off, off + len, (byte) 'x');
                System.arraycopy(payload, 0, b, off, Math.min(payload.length, len));
                return Integer.MAX_VALUE;
            }
        };
        HttpAPIClientHelper helper = newHelper();

        ServerException serverError = readNonClickHouseError(helper,
                responseWithEntity(new InputStreamEntity(lying, ContentType.TEXT_PLAIN)));

        String body = serverError.getMessage().substring(0, serverError.getMessage().indexOf(" (transport error:"));
        assertEquals(body.length(), cap);
        assertTrue(body.startsWith("proxy-marker"), body);
    }

    /**
     * A compressed-block header larger than the error buffer is copied only up to the buffer.
     */
    @Test
    public void testNonClickHouseErrorCapsCopiedHeaderAtBuffer() {
        final int cap = 1024;
        byte[] header = new byte[cap * 2];
        Arrays.fill(header, (byte) 'b');
        System.arraycopy("HEAD".getBytes(StandardCharsets.UTF_8), 0, header, 0, 4);
        System.arraycopy("TAIL".getBytes(StandardCharsets.UTF_8), 0, header, cap, 4);
        HttpAPIClientHelper helper = newHelper();
        InputStream body = new HeaderOverrideStream(header, new ByteArrayInputStream(new byte[0]));

        ServerException serverError = readNonClickHouseError(helper,
                responseWithEntity(new InputStreamEntity(body, ContentType.TEXT_PLAIN)));

        assertEquals(serverError.getMessage(),
                new String(header, 0, cap, StandardCharsets.UTF_8) + " (transport error: 502)");
    }

    /**
     * Bytes already taken from a false compressed header stay in the message when the remainder read fails.
     */
    @Test
    public void testNonClickHouseErrorKeepsHeaderWhenRemainderReadFails() {
        String headerText = "abcdefghijabcdefghijabcde";
        assertEquals(headerText.length(), CompressedBlockInputStream.HEADER_LENGTH);
        InputStream failingRemainder = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("remainder failed");
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                throw new IOException("remainder failed");
            }
        };
        HttpAPIClientHelper helper = newHelper();
        InputStream body = new HeaderOverrideStream(headerText.getBytes(StandardCharsets.UTF_8), failingRemainder);

        String logged = captureStdErr(() -> {
            ServerException serverError = readNonClickHouseError(helper,
                    responseWithEntity(new InputStreamEntity(body, ContentType.TEXT_PLAIN)));
            assertEquals(serverError.getMessage(), headerText + " (transport error: 502)");
        });
        assertTrue(logged.contains("Failed to read error message"), logged);
        assertTrue(logged.contains("remainder failed"), logged);
    }

    @Test
    public void testShortPlainTextNonClickHouseErrorIsReadWhenResponseCompressionIsEnabled() {
        HttpAPIClientHelper helper = newHelper();
        ClassicHttpResponse shortText = compressedPlainTextResponse(0, "404 page not found");

        String logged = captureStdErr(() -> {
            ServerException serverError = readNonClickHouseError(helper, shortText);
            assertEquals(serverError.getMessage(), "404 page not found (transport error: 502)");
        });
        assertFalse(logged.contains("Failed to read error message"), logged);

        ServerException whitespaceError = readNonClickHouseError(helper, compressedPlainTextResponse(0, "   \n"));
        assertEquals(whitespaceError.getMessage(), "<empty body response> (transport error: 502)");

        InputStream failingAtZero = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("connection reset");
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                throw new IOException("connection reset");
            }
        };
        HttpEntity compressedFailing = new CompressedBlockEntity(
                new InputStreamEntity(failingAtZero, ContentType.TEXT_PLAIN),
                false, true, false, 1024, CompressedBlockInputStream.DEFAULT_MAX_BLOCK_SIZE,
                true, LZ4Factory.fastestInstance(), CompressionMethod.LZ4);
        String loggedFailure = captureStdErr(() -> {
            ServerException serverError = readNonClickHouseError(helper, responseWithEntity(compressedFailing));
            assertEquals(serverError.getMessage(), "unknown server error (transport error: 502)");
        });
        assertTrue(loggedFailure.contains("Failed to read error message"), loggedFailure);
    }

    /**
     * A body shorter than a compressed block is a truncated read, not a plain-text error page.
     * It must stay an unreadable server error instead of being decoded from a partial header.
     */
    @Test
    public void testTruncatedCompressedErrorBodyStaysUnreadable() {
        HttpAPIClientHelper helper = newHelper();
        ClassicHttpResponse response = compressedPlainTextResponse(60, "Code: 60");

        String logged = captureStdErr(() -> {
            Exception error = helper.readError(new HttpPost("http://localhost:8123/"), response);
            ServerException serverError = (ServerException) error;
            assertEquals(serverError.getCode(), 60);
            assertTrue(serverError.getMessage().contains("Unreadable error message"), serverError.getMessage());
        });
        assertTrue(logged.contains("Failed to read error message"), logged);
    }

    private static ClassicHttpResponse compressedPlainTextResponse(int serverCode, String body) {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > CompressedBlockInputStream.MAGIC_NUM_POS) {
            int magic = bytes[CompressedBlockInputStream.MAGIC_NUM_POS] & 0xFF;
            assertFalse(magic == (CompressedBlockInputStream.MAGIC_LZ4 & 0xFF)
                            || magic == (CompressedBlockInputStream.MAGIC_ZSTD_3 & 0xFF)
                            || magic == (CompressedBlockInputStream.MAGIC_NONE & 0xFF),
                    "the body must be plain text, not a compressed block (magic " + magic + ")");
        }
        HttpEntity raw = new ByteArrayEntity(bytes, ContentType.TEXT_PLAIN);
        HttpEntity compressed = new CompressedBlockEntity(raw, false, true, false,
                1024, CompressedBlockInputStream.DEFAULT_MAX_BLOCK_SIZE, true,
                LZ4Factory.fastestInstance(), CompressionMethod.LZ4);

        ClassicHttpResponse response = mock(ClassicHttpResponse.class);
        when(response.getCode()).thenReturn(serverCode == 0 ? 502 : 500);
        when(response.getFirstHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE))
                .thenReturn(serverCode == 0 ? null
                        : new BasicHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, Integer.toString(serverCode)));
        when(response.getEntity()).thenReturn(compressed);
        return response;
    }

    /**
     * The server-error logger runs on the failure path, so it must be null-safe - never throw and mask the
     * real error - and it must surface the ClickHouse exception-code header value when the response carries one.
     */
    @Test
    public void testLogServerErrorResponseIsNullSafeAndLogsExceptionCode() throws Exception {
        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(new HashMap<>(), LZ4Factory.fastestInstance());
        Method log = HttpAPIClientHelper.class.getDeclaredMethod(
                "logServerErrorResponse", HttpPost.class, ClassicHttpResponse.class);
        log.setAccessible(true);
        HttpPost req = new HttpPost("http://localhost:8123/");
        ClassicHttpResponse responseWithCode = mockResponse(480, "241");

        // A null request or a null response must be a silent no-op: nothing logged, nothing thrown.
        assertFalse(captureStdErr(() -> invokeQuietly(log, helper, null, responseWithCode))
                .contains("Server returned error response"), "a null request must not be logged");
        assertFalse(captureStdErr(() -> invokeQuietly(log, helper, req, null))
                .contains("Server returned error response"), "a null response must not be logged");

        // A present exception-code header must be logged by value, not as the "<none>" placeholder.
        String logged = captureStdErr(() -> invokeQuietly(log, helper, req, responseWithCode));
        assertTrue(logged.contains("Server returned error response"), "the server error must be logged: " + logged);
        assertTrue(logged.contains("241"), "the exception-code header value must be logged: " + logged);
        assertFalse(logged.contains("<none>"), "a present exception-code header must not log the placeholder: " + logged);
    }

    private static final String WIRE_LOGGER = "org.apache.hc.client5.http.wire";
    private static final String CONNECTION_OPERATOR_LOGGER =
            "org.apache.hc.client5.http.impl.io.DefaultHttpClientConnectionOperator";
    private static final String CANARY_USER = "canary_user";
    private static final String CANARY_PASSWORD = "canary-password-7f3a";
    private static final String CANARY_BASIC = Base64.getEncoder()
            .encodeToString((CANARY_USER + ":" + CANARY_PASSWORD).getBytes(StandardCharsets.UTF_8));
    private static final String CANARY_TOKEN = "canary-token-2c9e";
    private static final String CANARY_HEADER_NAME = "X-Canary-Secret";
    private static final String CANARY_HEADER_VALUE = "canary-header-5b1d";
    private static final String CANARY_SQL = "SELECT 'canary-sql-8d4f'";
    private static final String CANARY_RESPONSE = "canary-response-1e6c";
    private static final String CANARY_ERROR = "canary-error-6f0a";
    private static final String CANARY_QUERY_ID = "canary-query-id-3a7e";
    private static final String CANARY_URL_VALUE = "canary-url-value-4d8f";
    private static final String CANARY_APP = "canary-app-9c2b";
    private static final String CANARY_METADATA = "canary-metadata-0b5e";
    private static final String DEAD_ENDPOINT = "http://127.0.0.1:1";
    /** Every logger of client-v2. slf4j-simple caches loggers by name, so a level set here is the level they use. */
    private static final List<String> CLIENT_LOGGERS = Arrays.asList(
            "com.clickhouse.client.api.Client",
            "com.clickhouse.client.api.ClientConfigProperties",
            "com.clickhouse.client.api.data_formats.internal.AbstractBinaryFormatReader",
            "com.clickhouse.client.api.data_formats.internal.ProcessParser",
            "com.clickhouse.client.api.internal.EnvUtils",
            "com.clickhouse.client.api.internal.HttpAPIClientHelper",
            "com.clickhouse.client.api.internal.WorkloadIdentitySupport",
            "com.clickhouse.client.api.serde.POJOSerDe",
            "com.clickhouse.client.api.transport.ClientNodeSelector");

    @DataProvider(name = "wireLoggingCases")
    public static Object[][] wireLoggingCases() {
        return new Object[][] {
                // connection pool, HTTPS, authentication, server error response
                {true, false, "basic", false},
                {false, false, "password_header", false},
                {true, true, "bearer", false},
                {false, true, "basic", false},
                {true, false, "password_header", true},
                {false, true, "bearer", true},
        };
    }

    /**
     * With the Apache HttpClient wire logger at DEBUG and every client logger at TRACE, a request that fails over
     * from a dead endpoint and then succeeds or gets a server error logs none of the credentials, headers, SQL,
     * bodies, URL values, application metadata or the query ID. (The endpoint address appears in the DEBUG log of
     * the Apache HttpClient connection operator, which this test enables, so it is checked by the failover test.)
     */
    @Test(dataProvider = "wireLoggingCases")
    public void testNoWireOrSensitiveLoggingAtTrace(boolean connectionPool, boolean secure, String auth,
                                                    boolean serverError) throws Exception {
        WireMockServer server = new WireMockServer(WireMockConfiguration.options().dynamicPort().dynamicHttpsPort()
                .notifier(new ConsoleNotifier(false)));
        int wireLevel = setLogLevel(WIRE_LOGGER, LocationAwareLogger.DEBUG_INT);
        int operatorLevel = setLogLevel(CONNECTION_OPERATOR_LOGGER, LocationAwareLogger.DEBUG_INT);
        Map<String, Integer> clientLevels = new HashMap<>();
        for (String logger : CLIENT_LOGGERS) {
            clientLevels.put(logger, setLogLevel(logger, LocationAwareLogger.TRACE_INT));
        }
        try {
            server.start();
            server.stubFor(WireMock.post(WireMock.anyUrl()).willReturn(serverError
                    ? WireMock.aResponse().withStatus(500)
                            .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "62")
                            .withBody("Code: 62. DB::Exception: " + CANARY_ERROR + " " + CANARY_SQL)
                    : WireMock.ok(CANARY_RESPONSE)));
            Client.Builder builder = new Client.Builder()
                    .addEndpoint(DEAD_ENDPOINT)
                    .addEndpoint(secure ? "https://localhost:" + server.httpsPort() : "http://localhost:" + server.port())
                    .enableConnectionPool(connectionPool)
                    .compressServerResponse(false)
                    .serverSetting("log_comment", CANARY_URL_VALUE)
                    .setClientName(CANARY_APP, Collections.singletonMap("canary", CANARY_METADATA))
                    .httpHeader(CANARY_HEADER_NAME, CANARY_HEADER_VALUE);
            if (secure) {
                builder.setSSLMode(SSLMode.TRUST);
            }
            if ("bearer".equals(auth)) {
                builder.useBearerTokenAuth(CANARY_TOKEN);
            } else {
                builder.setUsername(CANARY_USER).setPassword(CANARY_PASSWORD)
                        .useHTTPBasicAuth("basic".equals(auth));
            }

            assertTrue(LoggerFactory.getLogger(WIRE_LOGGER).isDebugEnabled());
            assertTrue(LoggerFactory.getLogger(Client.class).isTraceEnabled());
            CommandSettings settings = new CommandSettings();
            settings.setQueryId(CANARY_QUERY_ID);
            String logged = captureStdErr(() -> {
                try (Client client = builder.build()) {
                    client.execute(CANARY_SQL, settings).get(10, TimeUnit.SECONDS).close();
                    assertFalse(serverError, "a server error must fail the request");
                } catch (Exception e) {
                    Throwable failure = e instanceof ExecutionException ? e.getCause() : e;
                    assertTrue(serverError, "the request must succeed: " + failure);
                    assertTrue(failure.getMessage().contains(CANARY_ERROR),
                            "the server error must still reach the caller: " + failure);
                }
            });
            assertTrue(LoggerFactory.getLogger(WIRE_LOGGER).isDebugEnabled(), "the client must not change logger levels");

            RequestPatternBuilder sent = WireMock.postRequestedFor(WireMock.anyUrl())
                    .withHeader(CANARY_HEADER_NAME, WireMock.equalTo(CANARY_HEADER_VALUE))
                    .withRequestBody(WireMock.containing(CANARY_SQL));
            if ("bearer".equals(auth)) {
                sent.withHeader(HttpHeaders.AUTHORIZATION, WireMock.equalTo("Bearer " + CANARY_TOKEN));
            } else if ("basic".equals(auth)) {
                sent.withHeader(HttpHeaders.AUTHORIZATION, WireMock.equalTo("Basic " + CANARY_BASIC));
            } else {
                sent.withHeader(ClickHouseHttpProto.HEADER_DB_PASSWORD, WireMock.equalTo(CANARY_PASSWORD));
            }
            server.verify(1, sent);

            assertTrue(logged.contains(" connected "), "DEBUG logs of other Apache HttpClient loggers must stay: "
                    + logged);
            assertTrue(logged.contains("quarantined"), "the client logs must be captured: " + logged);
            if (!serverError) {
                assertTrue(logged.contains("Query succeeded after 1 retry;"),
                        "the recovered retry must be logged: " + logged);
            }
            // SQL and the server error text are not asserted: the DEBUG log of a failed request keeps the exception
            // with its stack trace, as the maintainer asked.
            for (String canary : Arrays.asList(CANARY_PASSWORD, CANARY_BASIC, CANARY_TOKEN, CANARY_HEADER_VALUE,
                    CANARY_RESPONSE, CANARY_URL_VALUE,
                    CANARY_APP, CANARY_METADATA)) {
                assertFalse(logged.contains(canary), "'" + canary + "' must not be logged: " + logged);
            }
        } finally {
            setLogLevel(WIRE_LOGGER, wireLevel);
            setLogLevel(CONNECTION_OPERATOR_LOGGER, operatorLevel);
            for (Map.Entry<String, Integer> level : clientLevels.entrySet()) {
                setLogLevel(level.getKey(), level.getValue());
            }
            server.stop();
        }
    }

    @Test
    public void testConnectionFactoryClosesSocketWhenBindFails() {
        SocketException bindFailure = new SocketException("bind failure");
        Socket socket = new Socket() {
            @Override
            public synchronized int getSoTimeout() throws SocketException {
                throw bindFailure;
            }
        };
        HttpAPIClientHelper.NoWireLoggingConnectionFactory factory =
                new HttpAPIClientHelper.NoWireLoggingConnectionFactory(null, null, null);

        SocketException thrown = Assert.expectThrows(SocketException.class, () -> factory.createConnection(socket));
        assertSame(thrown, bindFailure);
        assertTrue(socket.isClosed(), "the socket of a connection that failed to bind must be closed");
    }

    /** Returns the previous level. slf4j-simple, the test logging backend, has no API to change a logger level. */
    private static int setLogLevel(String loggerName, int level) throws Exception {
        Field levelField = SimpleLogger.class.getDeclaredField("currentLogLevel");
        levelField.setAccessible(true);
        Logger logger = LoggerFactory.getLogger(loggerName);
        int previous = levelField.getInt(logger);
        levelField.setInt(logger, level);
        return previous;
    }

    private static void invokeQuietly(Method method, Object target, Object... args) {
        try {
            method.invoke(target, args);
        } catch (Exception e) {
            throw new AssertionError("logServerErrorResponse must not throw on the error path", e);
        }
    }

    private static ClassicHttpResponse mockResponse(int statusCode, String serverExceptionCode) {
        ClassicHttpResponse response = mock(ClassicHttpResponse.class);
        when(response.getCode()).thenReturn(statusCode);
        boolean hasExceptionHeader = serverExceptionCode != null;
        when(response.containsHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE)).thenReturn(hasExceptionHeader);
        when(response.getFirstHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE))
                .thenReturn(hasExceptionHeader
                        ? new BasicHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, serverExceptionCode) : null);
        when(response.getEntity()).thenReturn(mock(HttpEntity.class));
        return response;
    }

    private static void injectMockHttpClient(HttpAPIClientHelper helper, ClassicHttpResponse response) throws Exception {
        CloseableHttpClient mockHttpClient = mock(CloseableHttpClient.class);
        when(mockHttpClient.executeOpen(any(), any(), any())).thenReturn(response);
        Field httpClientField = HttpAPIClientHelper.class.getDeclaredField("httpClient");
        httpClientField.setAccessible(true);
        httpClientField.set(helper, mockHttpClient);
    }

    /**
     * Captures everything written to {@code System.err} (the slf4j-simple target) while {@code action}
     * runs. slf4j-simple resolves {@code System.err} dynamically per log call, so the temporary swap
     * reliably captures WARN/INFO output emitted during the action.
     */
    private static String captureStdErr(Runnable action) {
        PrintStream original = System.err;
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        PrintStream capture;
        try {
            capture = new PrintStream(buf, true, "UTF-8");
        } catch (UnsupportedEncodingException e) {
            throw new RuntimeException(e);
        }
        System.setErr(capture);
        try {
            action.run();
        } finally {
            capture.flush();
            System.setErr(original);
        }
        try {
            return buf.toString("UTF-8");
        } catch (UnsupportedEncodingException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Builds an {@link HttpAPIClientHelper} and invokes {@link HttpAPIClientHelper#createHttpClient} with SSL
     * enabled while intercepting every {@link CustomSSLConnectionFactory} construction, returning the
     * constructor arguments of each construction (empty when the plain factory branch is taken instead).
     */
    private static List<List<?>> captureCustomFactoryConstruction(Map<String, Object> sslConfig) {
        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(new HashMap<>(), LZ4Factory.fastestJavaInstance());
        List<List<?>> constructorArgs = new ArrayList<>();
        try (MockedConstruction<CustomSSLConnectionFactory> mocked = mockConstruction(
                CustomSSLConnectionFactory.class,
                (mock, context) -> constructorArgs.add(context.arguments()))) {
            helper.createHttpClient(true, sslConfig);
        }
        return constructorArgs;
    }

    private static SocketConfig captureSocketConfig(Map<String, Object> configuration) {
        Map<String, Object> config = new HashMap<>(configuration);
        config.put(ClientConfigProperties.CONNECTION_POOL_ENABLED.getKey(), Boolean.FALSE);
        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(new HashMap<>(), LZ4Factory.fastestJavaInstance());
        try (MockedConstruction<BasicHttpClientConnectionManager> mocked =
                     mockConstruction(BasicHttpClientConnectionManager.class)) {
            helper.createHttpClient(false, config);
            ArgumentCaptor<SocketConfig> socketConfig = ArgumentCaptor.forClass(SocketConfig.class);
            verify(mocked.constructed().get(0)).setSocketConfig(socketConfig.capture());
            return socketConfig.getValue();
        }
    }

    private static String[] baseSupportedCipherSuites(CustomSSLConnectionFactory factory) throws Exception {
        Field field = SSLConnectionSocketFactory.class.getDeclaredField("supportedCipherSuites");
        field.setAccessible(true);
        return (String[]) field.get(factory);
    }

    private static ServerException readNonClickHouseError(HttpAPIClientHelper helper, ClassicHttpResponse response) {
        Exception error = helper.readError(new HttpPost("http://localhost:8123/"), response);
        ServerException serverError = (ServerException) error;
        assertEquals(serverError.getCode(), ServerException.CODE_UNKNOWN);
        return serverError;
    }

    private static ClassicHttpResponse responseWithEntity(HttpEntity entity) {
        ClassicHttpResponse response = mock(ClassicHttpResponse.class);
        when(response.getCode()).thenReturn(502);
        when(response.getFirstHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE)).thenReturn(null);
        when(response.getEntity()).thenReturn(entity);
        return response;
    }

    /**
     * Presents a caller-supplied header buffer, as {@link CompressedBlockInputStream#getHeaderBuffer()} does
     * after an invalid compressed-block magic byte.
     */
    private static final class HeaderOverrideStream extends CompressedBlockInputStream {
        private final byte[] header;
        private final InputStream rest;

        HeaderOverrideStream(byte[] header, InputStream rest) {
            super(new ByteArrayInputStream(new byte[0]), LZ4Factory.fastestInstance().fastDecompressor(), 64);
            this.header = header;
            this.rest = rest;
        }

        @Override
        public int read() throws IOException {
            throw new java.io.StreamCorruptedException("Invalid LZ4 magic byte");
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            throw new java.io.StreamCorruptedException("Invalid LZ4 magic byte");
        }

        @Override
        public byte[] getHeaderBuffer() {
            return header;
        }

        @Override
        public int getHeaderBytesRead() {
            return header.length;
        }

        @Override
        public InputStream getInputStream() {
            return rest;
        }
    }

    /**
     * A local HTTPS server for {@link #testTlsHandshakeWithLocalServer} that accepts only one TLS version and, when a
     * group is given, only that named group (through algorithm constraints). It counts the connections when it reads
     * their first bytes, keeps the body of each request, and answers each request with {@code 1}. Its certificates
     * for localhost come from a test CA that is made once: RSA, and also EC when asked.
     */
    static final class LocalTlsServer implements AutoCloseable {
        /** The mode of {@link #main} in which the client makes the first SSL context of the JVM. */
        static final String CLIENT_FIRST = "client-first";

        /** The default named groups of JDK 11 to 19. */
        private static final String[] JDK11_NAMED_GROUPS = {"x25519", "secp256r1", "secp384r1", "secp521r1", "x448",
                "ffdhe2048", "ffdhe3072", "ffdhe4096", "ffdhe6144", "ffdhe8192"};

        /** Security properties that change the TLS handshakes of the whole JVM. */
        private static final String[] JVM_TLS_SECURITY_PROPERTIES = {"jdk.tls.disabledAlgorithms",
                "jdk.disabled.namedCurves", "jdk.tls.legacyAlgorithms", "jdk.certpath.disabledAlgorithms"};

        /** System properties that change the TLS handshakes of the whole JVM. Passwords are left out. */
        private static final String[] JVM_TLS_SYSTEM_PROPERTIES = {"jdk.tls.namedGroups", "jdk.tls.client.protocols",
                "https.protocols", "https.cipherSuites", "jdk.tls.client.cipherSuites",
                "jdk.tls.client.SignatureSchemes", "jdk.tls.server.cipherSuites", "jdk.tls.server.SignatureSchemes",
                "javax.net.ssl.trustStore", "javax.net.ssl.trustStoreType", "javax.net.ssl.trustStoreProvider",
                "javax.net.ssl.keyStore", "javax.net.ssl.keyStoreType", "javax.net.ssl.keyStoreProvider"};

        /** Options of this JVM that a new JVM does not get: agents, a JMX port, a flight recording file. */
        private static final String[] OPTIONS_NOT_FOR_NEW_JVM = {"-javaagent", "-agentlib", "-agentpath", "-Xrunjdwp",
                "-Dcom.sun.management.jmxremote", "-XX:StartFlightRecording"};

        private enum Expect { COMPLETE, TLS_FAILURE, UNTRUSTED }

        private static Map<String, String> jvmStartSettings;
        private static KeyPair rsaKeyPair;
        private static KeyPair ecKeyPair;
        private static Certificate[] rsaCertificates;
        private static Certificate[] ecCertificates;
        private static X509Certificate caCertificate;
        private static String caPem;
        private static String otherCaPem;
        private static SSLContext rsaServerContext;
        private static SSLContext rsaAndEcServerContext;
        private static SSLContext clientContext;

        final AtomicInteger connections = new AtomicInteger();
        final List<String> requests = new CopyOnWriteArrayList<>();
        private final HttpsServer server;

        /** A server on {@code bound}, or on a free port of 127.0.0.1 when it is {@code null}. */
        LocalTlsServer(String protocol, String group, boolean ecCertificate, HttpsServer bound) throws Exception {
            AlgorithmConstraints onlyGroup = group == null ? null : onlyGroup(group);
            server = bound != null ? bound : bind();
            server.setHttpsConfigurator(new HttpsConfigurator(serverContext(ecCertificate)) {
                @Override
                public void configure(HttpsParameters params) {
                    // Called for each connection, when the server reads its first bytes.
                    connections.incrementAndGet();
                    SSLParameters parameters = new SSLParameters();
                    parameters.setProtocols(new String[]{protocol});
                    parameters.setCipherSuites(getSSLContext().getSupportedSSLParameters().getCipherSuites());
                    if (onlyGroup != null) {
                        parameters.setAlgorithmConstraints(onlyGroup);
                    }
                    params.setSSLParameters(parameters);
                }
            });
            server.createContext("/", exchange -> {
                ByteArrayOutputStream body = new ByteArrayOutputStream();
                try (InputStream in = exchange.getRequestBody()) {
                    byte[] buffer = new byte[1024];
                    for (int read; (read = in.read(buffer)) != -1; ) {
                        body.write(buffer, 0, read);
                    }
                }
                requests.add(body.toString("UTF-8"));
                byte[] answer = "1\n".getBytes(StandardCharsets.US_ASCII);
                exchange.getResponseHeaders().add(ClickHouseHttpProto.HEADER_QUERY_ID, UUID.randomUUID().toString());
                exchange.sendResponseHeaders(HttpStatus.SC_OK, answer.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(answer);
                }
            });
            server.start();
        }

        @Override
        public void close() {
            server.stop(0);
        }

        /** An HTTPS server on a free port of 127.0.0.1, with no SSL context and not started. */
        private static HttpsServer bind() throws IOException {
            return HttpsServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        }

        /**
         * In a new JVM: {@code settings <file>} writes {@link #jvmTlsSettings()} to the file.
         * {@code case <protocol> <group> <EC certificate> <connection pool> <JDK must fail>} runs one case of
         * {@link #testTlsHandshakeWithLocalServer}, compared with the settings that it reads first. When the JDK must
         * fail, it also runs the case with a server of the other TLS version.
         * {@code client-first <settings file> <group> <connection pool> <JDK completes>} runs
         * {@link #clientFirst}.
         */
        public static void main(String[] args) {
            try {
                if ("settings".equals(args[0])) {
                    writeSettings(jvmTlsSettings(), Paths.get(args[1]));
                } else if ("case".equals(args[0])) {
                    Map<String, String> startSettings = jvmTlsSettings();
                    boolean connectionPool = Boolean.parseBoolean(args[4]);
                    boolean jdkMustFail = Boolean.parseBoolean(args[5]);
                    checkClient(args[1], "null".equals(args[2]) ? null : args[2], Boolean.parseBoolean(args[3]),
                            connectionPool, jdkMustFail, startSettings);
                    if (jdkMustFail) {
                        checkClient("TLSv1.2".equals(args[1]) ? "TLSv1.3" : "TLSv1.2", null, true, connectionPool,
                                false, startSettings);
                    }
                } else {
                    clientFirst(readSettings(Paths.get(args[1])), args[2], Boolean.parseBoolean(args[3]),
                            Boolean.parseBoolean(args[4]));
                }
            } catch (Throwable t) {
                t.printStackTrace();
                System.exit(1);
            }
            System.exit(0);
        }

        /**
         * One case of {@link #testTlsHandshakeWithLocalServer} in this JVM. {@code startSettings}: the
         * {@link #jvmTlsSettings()} of this JVM at its start.
         */
        static void checkClient(String protocol, String group, boolean ecCertificate, boolean connectionPool,
                                boolean jdkMustFail, Map<String, String> startSettings) throws Exception {
            String server = describe(protocol, group, ecCertificate, connectionPool);
            checkSettingsAtStart(startSettings, server);
            SSLContext defaultContext = SSLContext.getDefault();
            boolean jdkCompletes = jdkCompletes(protocol, group, ecCertificate, jdkMustFail, server);
            Expect refusal = jdkCompletes ? Expect.UNTRUSTED : Expect.TLS_FAILURE;
            checkQuery(protocol, group, ecCertificate, connectionPool, caPem(false), false,
                    jdkCompletes ? Expect.COMPLETE : Expect.TLS_FAILURE, startSettings, defaultContext, server);
            TrustManagerFactory jdkTrust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            jdkTrust.init((KeyStore) null);
            if (((X509TrustManager) jdkTrust.getTrustManagers()[0]).getAcceptedIssuers().length > 0) {
                checkQuery(protocol, group, ecCertificate, connectionPool, null, false, refusal, startSettings,
                        defaultContext, server + ", a client with no TLS option");
            }
            checkQuery(protocol, group, ecCertificate, connectionPool, caPem(true), false, refusal, startSettings,
                    defaultContext, server + ", a client that trusts only another CA");
        }

        /**
         * The {@link #CLIENT_FIRST} case: in a new JVM, a client is made before any other SSL context of the JVM, and
         * then sends its query to a server with only TLS 1.3 and {@code group}. A socket of the JDK in this JVM gives
         * the expected result.
         */
        static void checkClientFirst(String group, boolean connectionPool, Map<String, String> startSettings)
                throws Exception {
            String server = describe("TLSv1.3", group, false, connectionPool);
            checkSettingsAtStart(startSettings, server);
            boolean jdkCompletes = jdkCompletes("TLSv1.3", group, false, false, server);
            Path file = Files.createTempFile("local-tls-settings-", ".properties");
            try {
                writeSettings(startSettings, file);
                runInNewJvm(null, CLIENT_FIRST, file.toString(), group, String.valueOf(connectionPool),
                        String.valueOf(jdkCompletes));
            } finally {
                Files.deleteIfExists(file);
            }
        }

        /** The part of {@link #checkClientFirst} in the new JVM. */
        private static void clientFirst(Map<String, String> startSettings, String group, boolean connectionPool,
                                        boolean jdkCompletes) throws Exception {
            checkQuery("TLSv1.3", group, false, connectionPool, caPem(false), true,
                    jdkCompletes ? Expect.COMPLETE : Expect.TLS_FAILURE, startSettings, null,
                    describe("TLSv1.3", group, false, connectionPool) + ", the client first");
        }

        /**
         * Sends the query of a client that trusts {@code rootCertificate} (no TLS option when {@code null}) to a new
         * server and checks the result. With {@code clientFirst}, the client comes before the server's SSL context.
         */
        private static void checkQuery(String protocol, String group, boolean ecCertificate, boolean connectionPool,
                                       String rootCertificate, boolean clientFirst, Expect expected,
                                       Map<String, String> startSettings, SSLContext defaultContext, String server)
                throws Exception {
            HttpsServer bound = bind();
            LocalTlsServer localServer = clientFirst ? null : new LocalTlsServer(protocol, group, ecCertificate, bound);
            String providers = Arrays.toString(Security.getProviders());
            String answer = null;
            Exception failure = null;
            try (Client client = newClient(expected == Expect.COMPLETE ? "localhost" : "127.0.0.1",
                    bound.getAddress().getPort(), connectionPool, rootCertificate)) {
                if (localServer == null) {
                    localServer = new LocalTlsServer(protocol, group, ecCertificate, bound);
                }
                answer = query(client);
            } catch (Exception e) {
                failure = e;
            } finally {
                bound.stop(0);
            }
            if (localServer == null) {
                throw new AssertionError("The client or the server could not be made (" + server + ")", failure);
            }
            checkResult(localServer, expected, answer, failure, startSettings, defaultContext, providers, server);
        }

        private static String describe(String protocol, String group, boolean ecCertificate, boolean connectionPool) {
            return "a server with only " + protocol + (group == null ? "" : " and " + group)
                    + (ecCertificate ? ", RSA and EC certificates" : ", an RSA certificate")
                    + (connectionPool ? "" : ", no connection pool");
        }

        /**
         * Whether the client must complete the handshake with the server of the case: whether a socket of the JDK
         * completes it. A JVM setting can disable a group that the JDK offers, or the RSA certificate (cipher suites,
         * signature schemes); then the client must fail too. Fails when the controls show that the test server, not
         * a JVM setting, causes the result. A handshake that must fail uses the IP address, because the client tries
         * the next address of a host name after a failed handshake.
         */
        private static boolean jdkCompletes(String protocol, String group, boolean ecCertificate, boolean jdkMustFail,
                                            String server) throws Exception {
            boolean jdkOffers;
            try (SSLSocket jdk = jdkSocket()) {
                jdkOffers = Arrays.asList(jdk.getEnabledProtocols()).contains(protocol)
                        && hasCipherSuiteFor(protocol, jdk.getEnabledCipherSuites())
                        && (group == null || Arrays.stream(jdkNamedGroups()).anyMatch(group::equalsIgnoreCase));
            }
            IOException reference = jdkHandshake(protocol, group, ecCertificate, null);
            if (reference != null && jdkOffers) {
                IOException unlimited = jdkHandshake(protocol, null, true, null);
                if (unlimited != null) {
                    throw new AssertionError("A socket of the JDK did not complete the handshake with the test server"
                            + " with RSA and EC certificates and no group limit (" + server + ")", unlimited);
                }
                IOException withoutLimit = ecCertificate ? null : jdkHandshake(protocol, null, false, null);
                if (withoutLimit != null && !tlsAlgorithmsLimited()) {
                    throw new AssertionError("A socket of the JDK did not complete the handshake with the test server"
                            + " with an RSA certificate and no group limit, and no JVM setting limits the cipher"
                            + " suites or signature schemes (" + server + ")", withoutLimit);
                }
                if (withoutLimit == null && (group == null
                        || jdkHandshake(protocol, null, ecCertificate, onlyGroup(group)) == null)) {
                    throw new AssertionError("The test server rejects " + (group == null ? protocol : group) + " ("
                            + server + ")", reference);
                }
            }
            boolean jdkCompletes = reference == null;
            if (jdkCompletes && (!jdkOffers || jdkMustFail)) {
                throw new AssertionError("A socket of the JDK completed the handshake with " + server + ", but "
                        + (jdkOffers ? "the JVM option must prevent it" : "it does not offer " + protocol + " or "
                        + group));
            }
            if (jdkCompletes && group != null
                    && jdkHandshake(protocol, group, ecCertificate, withoutGroup(group)) == null) {
                throw new AssertionError("A socket of the JDK without " + group + " completed the handshake with "
                        + server);
            }
            return jdkCompletes;
        }

        private static Client newClient(String host, int port, boolean connectionPool, String rootCertificate) {
            Client.Builder builder = new Client.Builder()
                    .addEndpoint("https://" + host + ":" + port)
                    .setUsername("default").setPassword("")
                    .enableConnectionPool(connectionPool)
                    .compressClientRequest(false).compressServerResponse(false)
                    .setConnectTimeout(LOCAL_TLS_TIMEOUT_MS).setSocketTimeout(LOCAL_TLS_TIMEOUT_MS);
            return (rootCertificate == null ? builder : builder.setRootCertificate(rootCertificate)).build();
        }

        /** The answer to {@code SELECT 1}, the query of {@link Client#ping()}. */
        private static String query(Client client) throws Exception {
            try (QueryResponse response = client.query("SELECT 1",
                    new QuerySettings().setFormat(ClickHouseFormat.TabSeparated))
                    .get(LOCAL_TLS_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                ByteArrayOutputStream content = new ByteArrayOutputStream();
                byte[] buffer = new byte[128];
                for (int read; (read = response.getInputStream().read(buffer)) != -1; ) {
                    content.write(buffer, 0, read);
                }
                return content.toString("UTF-8");
            }
        }

        /**
         * Fails when the query to {@code localServer} did not give the expected result, with one TLS connection, or
         * when the TLS settings of the JVM (and the default SSL context, when it is not {@code null}) changed, or the
         * security providers differ from {@code providers}, the providers before the client.
         */
        private static void checkResult(LocalTlsServer localServer, Expect expected, String answer,
                                        Exception failure, Map<String, String> startSettings,
                                        SSLContext defaultContext, String providers, String server) throws Exception {
            boolean handshakeFailure = false;
            boolean peerUnverified = false;
            boolean certificateError = false;
            for (Throwable t = failure; t != null; t = t.getCause()) {
                handshakeFailure |= t instanceof SSLHandshakeException;
                peerUnverified |= t instanceof SSLPeerUnverifiedException;
                // The trust validator throws a subclass of CertificateException, the host name check a plain one.
                certificateError |= t instanceof CertificateException
                        && (expected != Expect.UNTRUSTED || t.getClass() != CertificateException.class);
            }
            int connections = localServer.connections.get();
            List<String> requests = localServer.requests;
            List<String> changed = changedSettings(startSettings);
            if (defaultContext != null && SSLContext.getDefault() != defaultContext) {
                changed.add("default SSL context");
            }
            if (!Arrays.toString(Security.getProviders()).equals(providers)) {
                changed.add("security providers since the client was made");
            }
            String problem = null;
            if (!changed.isEmpty()) {
                problem = "the TLS settings " + changed + " of the JVM changed";
            } else if (connections != 1) {
                problem = connections + " TLS connections, expected 1";
            } else if (expected == Expect.COMPLETE) {
                if (failure != null) {
                    problem = "the query failed";
                } else if (!"1\n".equals(answer) || !requests.equals(Collections.singletonList("SELECT 1"))) {
                    problem = "the queries " + requests + " and the answer " + answer
                            + ", expected the query SELECT 1 and the answer 1";
                }
            } else if (!handshakeFailure || peerUnverified || !requests.isEmpty()
                    || certificateError != (expected == Expect.UNTRUSTED)) {
                problem = "the client did not fail the handshake with an SSLHandshakeException "
                        + (expected == Expect.UNTRUSTED ? "for a certificate that no CA that it trusts signed"
                        : "without a certificate error, as a socket of the JDK did") + " (queries " + requests + ")";
            }
            if (problem != null) {
                throw new AssertionError(problem + " with " + server, failure);
            }
        }

        /**
         * A TLS handshake of a socket of the JDK that trusts the test CA, with {@code constraints} when they are not
         * {@code null}, with a new server of {@code protocol} and {@code group}. Returns {@code null} when the
         * handshake completes, else its exception (a server that fails the handshake can also reset the connection).
         */
        private static IOException jdkHandshake(String protocol, String group, boolean ecCertificate,
                                                 AlgorithmConstraints constraints) throws Exception {
            try (LocalTlsServer reference = new LocalTlsServer(protocol, group, ecCertificate, null);
                 SSLSocket socket = (SSLSocket) clientContext.getSocketFactory().createSocket()) {
                socket.connect(reference.server.getAddress(), (int) LOCAL_TLS_TIMEOUT_MS);
                socket.setSoTimeout((int) LOCAL_TLS_TIMEOUT_MS);
                if (constraints != null) {
                    SSLParameters parameters = socket.getSSLParameters();
                    parameters.setAlgorithmConstraints(constraints);
                    socket.setSSLParameters(parameters);
                }
                socket.startHandshake();
                return null;
            } catch (SSLException | SocketException e) {
                return e;
            }
        }

        /** An unconnected client socket of a new SSL context of this JDK. */
        private static SSLSocket jdkSocket() throws Exception {
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, null, null);
            return (SSLSocket) context.getSocketFactory().createSocket();
        }

        /**
         * The named groups that {@link #jdkSocket()} offers: {@code SSLParameters.getNamedGroups()} on Java 20 and
         * later (called by reflection because the module builds for Java 8), else the system property
         * {@code jdk.tls.namedGroups}, else {@link #JDK11_NAMED_GROUPS}.
         */
        static String[] jdkNamedGroups() throws Exception {
            try (SSLSocket socket = jdkSocket()) {
                String[] groups = (String[]) SSLParameters.class.getMethod("getNamedGroups")
                        .invoke(socket.getSSLParameters());
                if (groups != null) {
                    return groups;
                }
            } catch (NoSuchMethodException e) {
                // before Java 20
            }
            String property = System.getProperty("jdk.tls.namedGroups", "").replace("\"", "").trim();
            return property.isEmpty() ? JDK11_NAMED_GROUPS.clone() : property.split("\\s*,\\s*");
        }

        /** Whether {@code suites} have a cipher suite of {@code protocol}: TLS 1.3 has its own suites. */
        private static boolean hasCipherSuiteFor(String protocol, String[] suites) {
            for (String suite : suites) {
                boolean tls13 = suite.startsWith("TLS_AES_") || suite.startsWith("TLS_CHACHA20_");
                if (!suite.endsWith("_SCSV") && tls13 == "TLSv1.3".equals(protocol)) {
                    return true;
                }
            }
            return false;
        }

        /** Whether a JVM setting limits the cipher suites or the signature schemes of TLS. */
        private static boolean tlsAlgorithmsLimited() {
            for (String name : JVM_TLS_SYSTEM_PROPERTIES) {
                if (name.matches(".*(cipherSuites|SignatureSchemes)") && System.getProperty(name) != null) {
                    return true;
                }
            }
            String disabled = String.valueOf(Security.getProperty("jdk.tls.disabledAlgorithms"))
                    .toLowerCase(Locale.ROOT);
            return disabled.contains("rsa_pss") || disabled.contains("rsassa-pss") || disabled.contains("rsa keysize");
        }

        /**
         * The TLS settings of this JVM that the client must not change: {@link #JVM_TLS_SECURITY_PROPERTIES},
         * {@link #JVM_TLS_SYSTEM_PROPERTIES}, the security providers, and the protocols, cipher suites, signature
         * schemes (Java 19 and later) and named groups that {@link #jdkSocket()} offers.
         */
        static Map<String, String> jvmTlsSettings() throws Exception {
            Map<String, String> settings = new TreeMap<>();
            for (String name : JVM_TLS_SECURITY_PROPERTIES) {
                settings.put("security property " + name, String.valueOf(Security.getProperty(name)));
            }
            for (String name : JVM_TLS_SYSTEM_PROPERTIES) {
                settings.put("system property " + name, String.valueOf(System.getProperty(name)));
            }
            StringBuilder providers = new StringBuilder();
            for (Provider provider : Security.getProviders()) {
                providers.append(provider.getName()).append(' ');
            }
            settings.put("security providers", providers.toString());
            try (SSLSocket socket = jdkSocket()) {
                settings.put("protocols", String.join(",", socket.getEnabledProtocols()));
                settings.put("cipher suites", String.join(",", socket.getEnabledCipherSuites()));
                String[] schemes = null;
                try {
                    schemes = (String[]) SSLParameters.class.getMethod("getSignatureSchemes")
                            .invoke(socket.getSSLParameters());
                } catch (NoSuchMethodException e) {
                    // before Java 19
                }
                settings.put("signature schemes", schemes == null ? "null" : String.join(",", schemes));
            }
            settings.put("named groups", String.join(",", jdkNamedGroups()));
            return settings;
        }

        /**
         * The {@link #jvmTlsSettings()} that this JVM had at its start, before any client code ran: those of a new JVM
         * with the options of this JVM.
         */
        static synchronized Map<String, String> startSettings() throws Exception {
            if (jvmStartSettings == null) {
                Path file = Files.createTempFile("local-tls-settings-", ".properties");
                try {
                    runInNewJvm(null, "settings", file.toString());
                    jvmStartSettings = readSettings(file);
                } finally {
                    Files.deleteIfExists(file);
                }
            }
            return jvmStartSettings;
        }

        private static void checkSettingsAtStart(Map<String, String> startSettings, String server) throws Exception {
            List<String> changed = changedSettings(startSettings);
            if (!changed.isEmpty()) {
                throw new AssertionError("The TLS settings " + changed + " of this JVM differ from those of a new JVM"
                        + " with the same JVM options, before the client for " + server + ". Surefire sets a -D"
                        + " option of Maven after the JVM starts: give JVM settings for this test in argLine, with a"
                        + " fork.");
            }
        }

        /**
         * The names of the {@link #jvmTlsSettings()} that differ from {@code startSettings}. Security providers that
         * were added after the providers of the start are allowed.
         */
        private static List<String> changedSettings(Map<String, String> startSettings) throws Exception {
            List<String> changed = new ArrayList<>();
            for (Map.Entry<String, String> setting : jvmTlsSettings().entrySet()) {
                String start = startSettings.get(setting.getKey());
                boolean same = "security providers".equals(setting.getKey()) && start != null
                        ? setting.getValue().startsWith(start) : setting.getValue().equals(start);
                if (!same) {
                    changed.add(setting.getKey());
                }
            }
            return changed;
        }

        private static void writeSettings(Map<String, String> settings, Path file) throws IOException {
            Properties properties = new Properties();
            properties.putAll(settings);
            try (OutputStream out = Files.newOutputStream(file)) {
                properties.store(out, null);
            }
        }

        private static Map<String, String> readSettings(Path file) throws IOException {
            Properties properties = new Properties();
            try (InputStream in = Files.newInputStream(file)) {
                properties.load(in);
            }
            Map<String, String> settings = new TreeMap<>();
            properties.stringPropertyNames().forEach(name -> settings.put(name, properties.getProperty(name)));
            return settings;
        }

        /**
         * Runs {@link #main} with {@code args} in a new JVM with the options of this JVM (except
         * {@link #OPTIONS_NOT_FOR_NEW_JVM}) and {@code jvmOption} (when it is not {@code null}), and fails with the
         * output of the JVM when it does not exit with 0.
         */
        static void runInNewJvm(String jvmOption, String... args) throws Exception {
            List<String> command = new ArrayList<>();
            command.add(System.getProperty("java.home") + File.separator + "bin" + File.separator + "java");
            for (String option : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
                boolean keep = true;
                for (String prefix : OPTIONS_NOT_FOR_NEW_JVM) {
                    keep &= !option.startsWith(prefix);
                }
                if (keep) {
                    command.add(option);
                }
            }
            if (jvmOption != null) {
                command.add(jvmOption);
            }
            command.addAll(Arrays.asList("-cp", testClassPath(), LocalTlsServer.class.getName()));
            command.addAll(Arrays.asList(args));
            Path output = Files.createTempFile("local-tls-", ".log");
            try {
                Process process = new ProcessBuilder(command)
                        .redirectErrorStream(true)
                        .redirectOutput(output.toFile())
                        .start();
                boolean exited = process.waitFor(60, TimeUnit.SECONDS);
                if (!exited) {
                    process.destroyForcibly().waitFor();
                }
                if (!exited || process.exitValue() != 0) {
                    Assert.fail("A new JVM" + (jvmOption == null ? "" : " with " + jvmOption) + " failed"
                            + (exited ? "" : " (timeout)") + ":\n"
                            + new String(Files.readAllBytes(output), StandardCharsets.UTF_8));
                }
            } finally {
                Files.deleteIfExists(output);
            }
        }

        /**
         * The class path of this class and the client: {@code java.class.path}, or the URLs of the class loader when
         * {@code java.class.path} does not have this class (Surefire without a fork).
         */
        private static String testClassPath() throws Exception {
            String classPath = System.getProperty("java.class.path");
            String own = new File(LocalTlsServer.class.getProtectionDomain().getCodeSource().getLocation().toURI())
                    .getPath();
            ClassLoader loader = LocalTlsServer.class.getClassLoader();
            if (Arrays.asList(classPath.split(File.pathSeparator)).contains(own)
                    || !(loader instanceof URLClassLoader)) {
                return classPath;
            }
            List<String> paths = new ArrayList<>();
            for (URL url : ((URLClassLoader) loader).getURLs()) {
                paths.add(new File(url.toURI()).getPath());
            }
            return String.join(File.pathSeparator, paths);
        }

        /**
         * The PEM of the test CA, or with {@code otherCa} of a CA with the name of the test CA and another key, which
         * signs no certificate. Makes the CAs and the certificates for localhost once, with no SSL context.
         */
        private static synchronized String caPem(boolean otherCa) throws Exception {
            if (caPem == null) {
                KeyPairGenerator rsa = KeyPairGenerator.getInstance("RSA");
                rsa.initialize(3072);
                KeyPair caKeys = rsa.generateKeyPair();
                caCertificate = certificate("CN=ClickHouse Java Test CA", caKeys.getPublic(), caKeys, true);
                rsaKeyPair = rsa.generateKeyPair();
                KeyPairGenerator ec = KeyPairGenerator.getInstance("EC");
                ec.initialize(new ECGenParameterSpec("secp256r1"));
                ecKeyPair = ec.generateKeyPair();
                rsaCertificates = new Certificate[]{certificate("CN=localhost", rsaKeyPair.getPublic(), caKeys, false),
                        caCertificate};
                ecCertificates = new Certificate[]{certificate("CN=localhost", ecKeyPair.getPublic(), caKeys, false),
                        caCertificate};
                caPem = pem(caCertificate);
                KeyPair otherKeys = rsa.generateKeyPair();
                otherCaPem = pem(certificate("CN=ClickHouse Java Test CA", otherKeys.getPublic(), otherKeys, true));
            }
            return otherCa ? otherCaPem : caPem;
        }

        private static String pem(X509Certificate certificate) throws Exception {
            return "-----BEGIN CERTIFICATE-----\n" + Base64.getMimeEncoder(64, new byte[]{'\n'})
                    .encodeToString(certificate.getEncoded()) + "\n-----END CERTIFICATE-----\n";
        }

        private static synchronized SSLContext serverContext(boolean withEc) throws Exception {
            if (rsaServerContext == null) {
                caPem(false);
                rsaServerContext = serverContext(rsaKeyPair, rsaCertificates, null, null);
                rsaAndEcServerContext = serverContext(rsaKeyPair, rsaCertificates, ecKeyPair, ecCertificates);
                KeyStore trustStore = KeyStore.getInstance("PKCS12");
                trustStore.load(null, null);
                trustStore.setCertificateEntry("ca", caCertificate);
                TrustManagerFactory trustManagers =
                        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trustManagers.init(trustStore);
                clientContext = SSLContext.getInstance("TLS");
                clientContext.init(null, trustManagers.getTrustManagers(), null);
            }
            return withEc ? rsaAndEcServerContext : rsaServerContext;
        }

        private static SSLContext serverContext(KeyPair rsaKeys, Certificate[] rsaChain, KeyPair ecKeys,
                                                Certificate[] ecChain) throws Exception {
            char[] password = "changeit".toCharArray();
            KeyStore keyStore = KeyStore.getInstance("PKCS12");
            keyStore.load(null, null);
            keyStore.setKeyEntry("rsa", rsaKeys.getPrivate(), password, rsaChain);
            if (ecKeys != null) {
                keyStore.setKeyEntry("ec", ecKeys.getPrivate(), password, ecChain);
            }
            KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keyManagers.init(keyStore, password);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(keyManagers.getKeyManagers(), null, null);
            return context;
        }

        /** A certificate signed by {@code issuer}: the CA when {@code ca}, else a server certificate for localhost. */
        private static X509Certificate certificate(String subject, PublicKey key, KeyPair issuer, boolean ca)
                throws Exception {
            long now = System.currentTimeMillis();
            JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(
                    new X500Name("CN=ClickHouse Java Test CA"), BigInteger.valueOf(now).add(BigInteger.valueOf(
                            new SecureRandom().nextInt(Integer.MAX_VALUE))), new Date(now - 60_000L),
                    new Date(now + 86_400_000L), new X500Name(subject), key);
            builder.addExtension(Extension.basicConstraints, true, new BasicConstraints(ca));
            if (!ca) {
                builder.addExtension(Extension.subjectAlternativeName, false,
                        new GeneralNames(new GeneralName(GeneralName.dNSName, "localhost")));
            }
            return new JcaX509CertificateConverter().getCertificate(
                    builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(issuer.getPrivate())));
        }

        /** Algorithm constraints that permit {@code group} and no other named group. */
        private static AlgorithmConstraints onlyGroup(String group) throws Exception {
            List<String> groups = new ArrayList<>(Arrays.asList(jdkNamedGroups()));
            groups.addAll(Arrays.asList(JDK11_NAMED_GROUPS));
            String[] known = groups.toArray(new String[0]);
            return keyAgreementConstraints(name -> name.equalsIgnoreCase(group)
                    || Arrays.stream(known).noneMatch(name::equalsIgnoreCase));
        }

        /** Algorithm constraints that do not permit {@code group}. */
        private static AlgorithmConstraints withoutGroup(String group) {
            return keyAgreementConstraints(name -> !name.equalsIgnoreCase(group));
        }

        /** Algorithm constraints that permit a key agreement only when {@code permitted} accepts its name. */
        private static AlgorithmConstraints keyAgreementConstraints(Predicate<String> permitted) {
            return new AlgorithmConstraints() {
                @Override
                public boolean permits(Set<CryptoPrimitive> primitives, String algorithm,
                                       AlgorithmParameters parameters) {
                    return !primitives.contains(CryptoPrimitive.KEY_AGREEMENT) || permitted.test(algorithm);
                }

                @Override
                public boolean permits(Set<CryptoPrimitive> primitives, Key key) {
                    return true;
                }

                @Override
                public boolean permits(Set<CryptoPrimitive> primitives, String algorithm, Key key,
                                       AlgorithmParameters parameters) {
                    return permits(primitives, algorithm, parameters);
                }
            };
        }
    }
}
