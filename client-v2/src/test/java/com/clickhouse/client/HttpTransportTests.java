package com.clickhouse.client;

import com.clickhouse.client.api.ClickHouseException;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.DataTransferException;
import com.clickhouse.client.api.ClientFaultCause;
import com.clickhouse.client.api.ClientMisconfigurationException;
import com.clickhouse.client.api.ConnectionInitiationException;
import com.clickhouse.client.api.ConnectionReuseStrategy;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.Session;
import com.clickhouse.client.api.command.CommandResponse;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.enums.ProxyType;
import com.clickhouse.client.api.enums.SSLMode;
import com.clickhouse.client.api.http.ClickHouseHttpProto;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.internal.DataTypeConverter;
import com.clickhouse.client.api.internal.HttpAPIClientHelper;
import com.clickhouse.client.api.internal.HttpAPIClientHelperFactory;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.internal.ValidationUtils;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.api.query.Records;
import com.clickhouse.client.api.transport.Endpoint;
import com.clickhouse.client.api.transport.HttpEndpoint;
import com.clickhouse.client.api.transport.internal.TransportRequest;
import com.clickhouse.client.api.transport.internal.TransportResponse;
import com.clickhouse.client.config.ClickHouseClientOption;
import com.clickhouse.data.ClickHouseFormat;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.common.Slf4jNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.http.Fault;
import com.github.tomakehurst.wiremock.http.trafficlistener.WiremockNetworkTrafficListener;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import net.jpountz.lz4.LZ4Factory;
import org.apache.hc.core5.http.ConnectionClosedException;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.ssl.TLS;
import org.apache.hc.core5.http.ssl.TlsCiphers;
import org.apache.hc.core5.net.URIBuilder;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyUsage;
import org.bouncycastle.cert.X509v3CertificateBuilder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509ExtensionUtils;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.utility.ThrowingFunction;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SNIServerName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.X509TrustManager;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringWriter;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyManagementException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Security;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPOutputStream;

import static com.clickhouse.client.ClusterTestUtils.waitForTableOnAllReplicas;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

@Test(groups = {"integration"})
public class HttpTransportTests extends BaseIntegrationTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(HttpTransportTests.class);

    @Test(groups = {"integration"},dataProvider = "testConnectionTTLProvider")
    @SuppressWarnings("java:S2925")
    public void testConnectionTTL(Long connectionTtl, Long keepAlive, int openSockets) throws Exception {
        if (isCloud()) {
            return; // skip cloud tests because of wiremock proxy. TODO: fix it
        }
        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);

        int proxyPort = new Random().nextInt(1000) + 10000;
        ConnectionCounterListener connectionCounter = new ConnectionCounterListener();
        WireMockServer proxy = new WireMockServer(WireMockConfiguration
                .options().port(proxyPort)
                .networkTrafficListener(connectionCounter)
                .notifier(new Slf4jNotifier(true)));
        proxy.start();
        URIBuilder targetURI = new URIBuilder(server.getBaseUri())
                .setPath("");
        proxy.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse().proxiedFrom(targetURI.build().toString())).build());

        Client.Builder clientBuilder = new Client.Builder()
                .addEndpoint(server.getBaseUri())
                .setUsername("default")
                .setPassword(getPassword())
                .addProxy(ProxyType.HTTP, "localhost", proxyPort);
        if (connectionTtl != null) {
            clientBuilder.setConnectionTTL(connectionTtl, ChronoUnit.MILLIS);
        }
        if (keepAlive != null) {
            clientBuilder.setKeepAliveTimeout(keepAlive, ChronoUnit.MILLIS);
        }

        try (Client client = clientBuilder.build()) {
            List<GenericRecord> resp = client.queryAll("select 1");
            Assert.assertEquals(resp.stream().findFirst().get().getString(1), "1");

            try {
                Thread.sleep(1000L);
            } catch (InterruptedException e) {
                Assert.fail("Unexpected exception", e);
            }

            resp = client.queryAll("select 1");
            Assert.assertEquals(resp.stream().findFirst().get().getString(1), "1");
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail("Unexpected exception", e);
        } finally {
            Assert.assertEquals(connectionCounter.opened.get(), openSockets);
            proxy.stop();
        }
    }

    @DataProvider(name = "testConnectionTTLProvider")
    public static Object[][]  testConnectionTTLProvider() {
        return new Object[][] {
                { 1000L, null, 2 },
                { 2000L, null, 1 },
                { null, 2000L, 1 },
                { null, 500L, 2 },
                { 1000L, 0L, 2 },
                { 1000L, 3000L, 2}
        };
    }

    private static class ConnectionCounterListener implements WiremockNetworkTrafficListener {

        private AtomicInteger opened = new AtomicInteger(0);
        private AtomicInteger closed = new AtomicInteger(0);

        @Override
        public void opened(Socket socket) {
            opened.incrementAndGet();
        }

        @Override
        public void incoming(Socket socket, ByteBuffer bytes) {
            // ignore
        }

        @Override
        public void outgoing(Socket socket, ByteBuffer bytes) {
            // ignore
        }

        @Override
        public void closed(Socket socket) {
            closed.incrementAndGet();
        }
    }

    @Test(groups = {"integration"})
    public void testConnectionRequestTimeout() {
        if (isCloud()) {
            return; // mocked server
        }

        int serverPort = new Random().nextInt(1000) + 10000;
        ConnectionCounterListener connectionCounter = new ConnectionCounterListener();
        WireMockServer proxy = new WireMockServer(WireMockConfiguration
                .options().port(serverPort)
                .networkTrafficListener(connectionCounter)
                .notifier(new Slf4jNotifier(true)));
        proxy.start();
        proxy.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse().withFixedDelay(5000)
                        .withStatus(HttpStatus.SC_NOT_FOUND)).build());

        Client.Builder clientBuilder = new Client.Builder()
                .addEndpoint("http://localhost:" + serverPort)
                .setUsername("default")
                .setPassword(getPassword())
                .retryOnFailures(ClientFaultCause.None)
                .setMaxConnections(1)
                .setOption(ClickHouseClientOption.ASYNC.getKey(), "true")
                .setSocketTimeout(10000, ChronoUnit.MILLIS)
                .setConnectionRequestTimeout(5, ChronoUnit.MILLIS);

        try (Client client = clientBuilder.build()) {
            CompletableFuture<QueryResponse> f1 = client.query("select 1");
            Thread.sleep(500L);
            CompletableFuture<QueryResponse> f2 = client.query("select 1");
            f2.get();
        } catch (ExecutionException e) {
            e.printStackTrace();
            Assert.assertEquals(e.getCause().getClass(), ConnectionInitiationException.class);
            Assert.assertEquals(e.getCause().getCause().getClass(), ConnectionRequestTimeoutException.class);
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail("Unexpected exception", e);
        } finally {
            proxy.stop();
        }
    }

    @Test(groups = {"integration"})
    public void testClosingLZ4InputStreamReleasesConnection() throws Exception {
        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        boolean isSecure = isCloud();

        try (Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, server.getHost(), server.getPort(), isSecure)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .compressServerResponse(true)
                .setMaxConnections(1)
                .setConnectionRequestTimeout(1, ChronoUnit.SECONDS)
                .build();
             QueryResponse firstResponse = client.query(
                     "SELECT number FROM numbers(1000000) FORMAT RowBinary").get(10, TimeUnit.SECONDS)) {
            try (InputStream stream = firstResponse.getInputStream()) {
                Assert.assertNotEquals(stream.read(), -1);
            }

            try (QueryResponse secondResponse = client.query("SELECT 1").get(10, TimeUnit.SECONDS)) {
                Assert.assertNotEquals(secondResponse.getInputStream().read(), -1);
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testClosingNotFullyReadResponseDataProvider")
    public void testClosingNotFullyReadResponse(boolean serverCompression, boolean useHttpCompression) throws Exception {
        if (isCloud()) {
            throw new SkipException("Test depends on how the server ends a failed response, a proxy can change it");
        }
        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        // The query fails after the first rows are sent, so the server ends the response body early.
        final String query = "SELECT number, randomPrintableASCII(100), throwIf(number = 100000)"
                + " FROM numbers(200000) SETTINGS max_block_size = 1000";

        try (Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, server.getHost(), server.getPort(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .compressServerResponse(serverCompression)
                .useHttpCompression(useHttpCompression)
                .setMaxConnections(1)
                .setConnectionRequestTimeout(1, ChronoUnit.SECONDS)
                .build()) {
            QueryResponse response = client.query(query).get(10, TimeUnit.SECONDS);
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());
            reader.close();
            response.close();

            response = client.query(query).get(10, TimeUnit.SECONDS);
            Assert.assertNotNull(client.newBinaryFormatReader(response).next());
            response.close();

            try (QueryResponse readResponse = client.query(query).get(10, TimeUnit.SECONDS);
                 ClickHouseBinaryFormatReader readReader = client.newBinaryFormatReader(readResponse)) {
                Assert.expectThrows(ClientException.class, () -> {
                    while (readReader.next() != null) {
                        // read to the end
                    }
                });
            }

            // A command does not read the response body, so closing it still reports the failure.
            Throwable thrown = Assert.expectThrows(Exception.class, () -> client.execute(query).get(10, TimeUnit.SECONDS));
            Assert.assertNotNull(findCause(thrown, ConnectionClosedException.class), "Unexpected command failure: " + thrown);

            try (QueryResponse nextResponse = client.query("SELECT 1").get(10, TimeUnit.SECONDS)) {
                Assert.assertNotEquals(nextResponse.getInputStream().read(), -1);
            }
        }
    }

    @DataProvider(name = "testClosingNotFullyReadResponseDataProvider")
    public static Object[][] testClosingNotFullyReadResponseDataProvider() {
        return new Object[][] {
                // serverCompression, useHttpCompression
                {false, false},
                {true, false},
                {true, true},
        };
    }

    @Test(groups = {"integration"})
    public void testConnectionReuseStrategy() {
        if (isCloud()) {
            return; // mocked server
        }

        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);

        try (Client client = new Client.Builder()
                .addEndpoint(server.getBaseUri())
                .setUsername("default")
                .setPassword(getPassword())
                .setConnectionReuseStrategy(ConnectionReuseStrategy.LIFO)
                .build()) {

            List<GenericRecord> records = client.queryAll("SELECT timezone()");
            Assert.assertTrue(records.size() > 0);
            Assert.assertEquals(records.get(0).getString(1), "UTC");
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail(e.getMessage());
        }
    }

    @Test(groups = { "integration" })
    public void testSecureConnection() {
        if (isCloud()) {
            return; // will fail in other tests
        }

        ClickHouseNode secureServer = getSecureServer(ClickHouseProtocol.HTTP);

        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:" + secureServer.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setRootCertificate("containers/clickhouse-server/certs/localhost.crt")
                .compressClientRequest(true)
                .build()) {

            List<GenericRecord> records = client.queryAll("SELECT timezone()");
            Assert.assertTrue(records.size() > 0);
            Assert.assertEquals(records.get(0).getString(1), "UTC");
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail(e.getMessage());
        }
    }

    @Test(groups = { "integration" })
    public void testSSLModeTrust() {
        if (isCloud()) {
            throw new SkipException("Test uses a self-signed certificate, not applicable to cloud");
        }

        ClickHouseNode secureServer = getSecureServer(ClickHouseProtocol.HTTP);

        // Default mode (Strict) without any trust material - the self-signed certificate must be rejected
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:" + secureServer.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .build()) {
            Assert.expectThrows(Exception.class, () -> client.queryAll("SELECT 1"));
        }

        // Trust mode - the same certificate is accepted without any trust material
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:" + secureServer.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setOption(ClientConfigProperties.SSL_MODE.getKey(), SSLMode.TRUST.name())
                .build()) {
            List<GenericRecord> records = client.queryAll("SELECT timezone()");
            Assert.assertEquals(records.get(0).getString(1), "UTC");
        } catch (Exception e) {
            Assert.fail("Trust SSL mode should accept a self-signed certificate", e);
        }

        // Trust mode ignores a configured trust store (a warning is logged). A non-existent path proves
        // the trust store is never loaded - the connection still succeeds by trusting any certificate.
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:" + secureServer.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setSSLMode(SSLMode.TRUST)
                .setSSLTrustStore("non-existent-trust-store.jks")
                .build()) {
            List<GenericRecord> records = client.queryAll("SELECT timezone()");
            Assert.assertEquals(records.get(0).getString(1), "UTC");
        } catch (Exception e) {
            Assert.fail("Trust SSL mode should ignore a configured trust store", e);
        }

        // Trust mode ignores a configured CA certificate as well (a warning is logged).
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:" + secureServer.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setSSLMode(SSLMode.TRUST)
                .setRootCertificate("non-existent-ca.crt")
                .build()) {
            List<GenericRecord> records = client.queryAll("SELECT timezone()");
            Assert.assertEquals(records.get(0).getString(1), "UTC");
        } catch (Exception e) {
            Assert.fail("Trust SSL mode should ignore a configured CA certificate", e);
        }
    }

    @Test(groups = { "integration" })
    public void testSSLModeVerifyCa() {
        if (isCloud()) {
            throw new SkipException("Test uses a self-signed certificate, not applicable to cloud");
        }

        ClickHouseNode secureServer = getSecureServer(ClickHouseProtocol.HTTP);
        // server certificate has CN=localhost, so connecting via 127.0.0.1 fails hostname verification
        final String endpointByIp = "https://127.0.0.1:" + secureServer.getPort();
        final String serverCertificate = "containers/clickhouse-server/certs/localhost.crt";

        // Strict mode (default): certificate chain is trusted, but the hostname does not match
        try (Client client = new Client.Builder()
                .addEndpoint(endpointByIp)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setRootCertificate(serverCertificate)
                .build()) {
            Assert.expectThrows(Exception.class, () -> client.queryAll("SELECT 1"));
        }

        // VerifyCa mode: certificate chain is validated, hostname mismatch is ignored
        try (Client client = new Client.Builder()
                .addEndpoint(endpointByIp)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setRootCertificate(serverCertificate)
                .setSSLMode(SSLMode.VERIFY_CA)
                .build()) {
            List<GenericRecord> records = client.queryAll("SELECT timezone()");
            Assert.assertEquals(records.get(0).getString(1), "UTC");
        } catch (Exception e) {
            Assert.fail("VerifyCa SSL mode should ignore hostname mismatch", e);
        }

        // VerifyCa mode still validates the certificate chain - without the CA it must fail
        try (Client client = new Client.Builder()
                .addEndpoint(endpointByIp)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setSSLMode(SSLMode.VERIFY_CA)
                .build()) {
            Assert.expectThrows(Exception.class, () -> client.queryAll("SELECT 1"));
        }
    }

    @Test(groups = { "integration" })
    public void testSSLModeDisabled() {
        if (isCloud()) {
            throw new SkipException("Plain HTTP is not available on cloud");
        }

        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);

        // Disabled mode with a plain HTTP endpoint - SSL is simply not used
        try (Client client = new Client.Builder()
                .addEndpoint("http://" + server.getHost() + ":" + server.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setSSLMode(SSLMode.DISABLED)
                .build()) {
            List<GenericRecord> records = client.queryAll("SELECT timezone()");
            Assert.assertEquals(records.get(0).getString(1), "UTC");
        } catch (Exception e) {
            Assert.fail("Disabled SSL mode should work with a plain HTTP endpoint", e);
        }

        ClickHouseNode secureServer = getSecureServer(ClickHouseProtocol.HTTP);
        // Disabled mode contradicts a secure (https) endpoint - the scheme decides encryption, not the mode
        Assert.expectThrows(ClientMisconfigurationException.class, () -> new Client.Builder()
                .addEndpoint("https://localhost:" + secureServer.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setSSLMode(SSLMode.DISABLED)
                .build());
    }

    @Test(groups = { "integration" })
    public void testSSLModeStrictWithTrustStoreAndCaCertificate() {
        if (isCloud()) {
            throw new SkipException("Test uses a self-signed certificate, not applicable to cloud");
        }

        ClickHouseNode secureServer = getSecureServer(ClickHouseProtocol.HTTP);
        // A trust store and a CA certificate cannot both take effect: the trust store is used and the
        // CA certificate is ignored (a warning is logged). The connection still succeeds via the trust store.
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:" + secureServer.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .build()) {
            ClientException ex = Assert.expectThrows(ClientException.class, () -> client.queryAll("SELECT timezone()"));

            Assert.assertTrue(ex.getCause() instanceof ClickHouseException);
            Assert.assertTrue(ex.getCause().getMessage().startsWith("SSL Problem"));
        }

        // A trust store and a CA certificate cannot both take effect: the trust store is used and the
        // CA certificate is ignored (a warning is logged). The connection still succeeds via the trust store.
        try (Client client = new Client.Builder()
                .addEndpoint("https://localhost:" + secureServer.getPort())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setSSLTrustStore("containers/clickhouse-server/certs/KeyStore.jks")
                .setSSLTrustStorePassword("iloveclickhouse")
                .setRootCertificate("containers/clickhouse-server/certs/localhost.crt")
                .build()) {
            List<GenericRecord> records = client.queryAll("SELECT timezone()");
            Assert.assertEquals(records.get(0).getString(1), "UTC");
        } catch (Exception e) {
            Assert.fail("Trust store should be used when a CA certificate is also configured", e);
        }
    }

    @Test(groups = { "integration" }, dataProvider = "NoResponseFailureProvider")
    public void testInsertAndNoHttpResponseFailure(String body, int maxRetries, ThrowingFunction<Client, Void> function,
                                                   boolean shouldFail) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer faultyServer = new WireMockServer( WireMockConfiguration
                .options().port(9090).notifier(new ConsoleNotifier(false)));
        faultyServer.start();

        // First request gets no response
        faultyServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .withRequestBody(WireMock.equalTo(body))
                .inScenario("Retry")
                .whenScenarioStateIs(STARTED)
                .willSetStateTo("Failed")
                .willReturn(WireMock.aResponse().withFault(Fault.EMPTY_RESPONSE)).build());

        // Second request gets a response (retry)
        faultyServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .withRequestBody(WireMock.equalTo(body))
                .inScenario("Retry")
                .whenScenarioStateIs("Failed")
                .willSetStateTo("Done")
                .willReturn(WireMock.aResponse()
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        Client mockServerClient = new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", faultyServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressClientRequest(false)
                .setMaxRetries(maxRetries)
                .build();

        try {
            function.apply(mockServerClient);
        } catch (ConnectionInitiationException e) {
            e.printStackTrace();
            if (!shouldFail) {
                Assert.fail("Unexpected exception", e);
            }
            return;
        } catch (Exception e) {
            Assert.fail("Unexpected exception", e);
        } finally {
            faultyServer.stop();
        }

        if (shouldFail) {
            Assert.fail("Expected exception");
        }
    }

    @DataProvider(name = "NoResponseFailureProvider")
    public static Object[][] noResponseFailureProvider() {

        String insertBody = "1\t2\t3\n";
        ThrowingFunction<Client, Void> insertFunction = (client) -> {
            InsertResponse insertResponse = client.insert("table01",
                    new ByteArrayInputStream("1\t2\t3\n".getBytes()), ClickHouseFormat.TSV).get(30, TimeUnit.SECONDS);
            insertResponse.close();
            return null;
        };

        String selectBody = "select timezone()";
        ThrowingFunction<Client, Void> queryFunction = (client) -> {
            QueryResponse response = client.query("select timezone()").get(30, TimeUnit.SECONDS);
            response.close();
            return null;
        };

        return new Object[][]{
                {insertBody, 1, insertFunction, false},
                {selectBody, 1, queryFunction, false},
                {insertBody, 0, insertFunction, true},
                {selectBody, 0, queryFunction, true}
        };
    }

    @Test(groups = { "integration" }, dataProvider = "testServerErrorHandlingDataProvider")
    public void testServerErrorHandling(ClickHouseFormat format, boolean serverCompression, boolean useHttpCompression) {
        if (isCloud()) {
            return; // mocked server
        }

        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        try (Client client = new Client.Builder()
                .addEndpoint(server.getBaseUri())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressServerResponse(serverCompression)
                .useHttpCompression(useHttpCompression)
                .build()) {

            QuerySettings querySettings = new QuerySettings().setFormat(format);
            try (QueryResponse response =
                         client.query("SELECT invalid;statement", querySettings).get(1, TimeUnit.SECONDS)) {
                Assert.fail("Expected exception");
            } catch (ServerException e) {
                e.printStackTrace();
                Assert.assertEquals(e.getCode(), 62);
                Assert.assertTrue(e.getMessage().startsWith("Code: 62. DB::Exception: Syntax error (Multi-statements are not allowed): failed at position 15 (end of query)"),
                        "Unexpected error message: " + e.getMessage());
            }

            try (QueryResponse response = client.query("SELECT * FROM remote('127.0.0.2:1', system.one)", querySettings)
                    .get(10, TimeUnit.SECONDS)) {
                Assert.fail("Expected exception");
            } catch (ServerException e) {
                e.printStackTrace();
                Assert.assertEquals(e.getCode(), 519);
                Assert.assertTrue(e.getMessage().startsWith("Code: 519. DB::NetException: All attempts to get table structure failed."),
                        "Unexpected error message: " + e.getMessage());
            }


            try (QueryResponse response = client.query("CREATE TABLE table_from_csv ORDER BY () AS SELECT * FROM file('empty.csv') ", querySettings)
                    .get(1, TimeUnit.SECONDS)) {
                Assert.fail("Expected exception");
            } catch (ServerException e) {
                e.printStackTrace();
                Assert.assertEquals(e.getCode(), 636);
                Assert.assertTrue(e.getMessage().contains("You can specify the structure manually: (in file/uri /var/lib/clickhouse/user_files/empty.csv). (CANNOT_EXTRACT_TABLE_STRUCTURE)"),
                        "Unexpected error message: " + e.getMessage());
            }

            querySettings.serverSetting("unknown_setting", "1");
            try (QueryResponse response = client.query("CREATE TABLE table_from_csv AS SELECT * FROM file('empty.csv')", querySettings)
                    .get(1, TimeUnit.SECONDS)) {
                Assert.fail("Expected exception");
            } catch (ServerException e) {
                e.printStackTrace();
                Assert.assertEquals(e.getCode(), 115);
                Assert.assertTrue(e.getMessage().startsWith("Code: 115. DB::Exception: Setting unknown_setting is neither a builtin setting nor started with the prefix 'custom_' registered for user-defined settings. (UNKNOWN_SETTING)"),
                        "Unexpected error message: " + e.getMessage());
            }

        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail(e.getMessage(), e);
        }

        try (Client client = new Client.Builder()
                .addEndpoint(server.getBaseUri())
                .setUsername("non-existing-user")
                .setPassword("nothing")
                .compressServerResponse(serverCompression)
                .useHttpCompression(useHttpCompression)
                .build()) {

            try (QueryResponse response = client.query("SELECT 1").get(1, TimeUnit.SECONDS)) {
                Assert.fail("Expected exception");
            } catch (ServerException e) {
                e.printStackTrace();
                Assert.assertEquals(e.getCode(), 516);
                Assert.assertTrue(e.getMessage().startsWith("Code: 516. DB::Exception: non-existing-user: Authentication failed: password is incorrect, or there is no user with such name. (AUTHENTICATION_FAILED)"),
                        e.getMessage());
            } catch (Exception e) {
                e.printStackTrace();
                Assert.fail("Unexpected exception", e);
            }
        }

        if (!isCloud()) {
            Client.Builder clientBuilder = new Client.Builder()
                    .addEndpoint("http://" + server.getHost() + ":" + server.getPort() + "/some-path")
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .compressServerResponse(serverCompression)
                    .useHttpCompression(useHttpCompression)
                    .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                    .serverSetting(ServerSettings.WAIT_END_OF_QUERY, "1");

            try (Client client = clientBuilder.build()) {
                client.queryAll("select 1");
                fail("Exception expected");
            } catch (ClientException e) {
                Assert.assertTrue(e.getCause() instanceof ServerException, "cause should be " + ServerException.class + " but was " + e.getCause().getClass());
                Assert.assertEquals(((ServerException)e.getCause()).getTransportProtocolCode(), 404, "Transport code should be NOT_FOUND 404");
            }
        }
    }

    @DataProvider(name = "testServerErrorHandlingDataProvider")
    public static Object[][] testServerErrorHandlingDataProvider() {
        EnumSet<ClickHouseFormat> formats = EnumSet.of(ClickHouseFormat.CSV, ClickHouseFormat.TSV,
                                            ClickHouseFormat.JSON, ClickHouseFormat.JSONCompact);

        int permutations = 3;
        Object[][] result = new Object[formats.size() * permutations][];

        int i = 0;
        for (ClickHouseFormat format : formats) {
            // format, server compression, http compression
            result[i++] = new Object[]{format, false, false};
            result[i++] = new Object[]{format, true, false};
            result[i++] = new Object[]{format, true, true};
        }

        return result;
    }

    @Test(groups = { "integration" })
    public void testErrorWithSuccessfulResponse() {
        WireMockServer mockServer = new WireMockServer( WireMockConfiguration
                .options().port(9090).notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressServerResponse(false)
                .build()) {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withChunkedDribbleDelay(2, 200)
                            .withHeader("X-ClickHouse-Exception-Code", "241")
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")
                            .withBody("Code: 241. DB::Exception: Memory limit (for query) exceeded: would use 97.21 MiB"))
                    .build());

            try (QueryResponse response = client.query("SELECT 1").get(1, TimeUnit.SECONDS)) {
                Assert.fail("Expected exception");
            } catch (ServerException e) {
                e.printStackTrace();
                Assert.assertTrue(e.getMessage().startsWith("Code: 241. DB::Exception: Memory limit (for query) exceeded: would use 97.21 MiB"));
            } catch (Exception e) {
                e.printStackTrace();
                Assert.fail("Unexpected exception", e);
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = { "integration" }, dataProvider = "testServerErrorsUncompressedDataProvider")
    public void testServerErrorsUncompressed(int code, String message, String expectedMessage) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer( WireMockConfiguration
                .options().port(9090).notifier(new ConsoleNotifier(false)));
        mockServer.start();

        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withChunkedDribbleDelay(2, 200)
                        .withHeader("X-ClickHouse-Exception-Code", String.valueOf(code))
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")
                        .withBody(message))
                .build());

        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressServerResponse(false)
                .build()) {

            try (QueryResponse response = client.query("SELECT 1").get(1, TimeUnit.SECONDS)) {
                Assert.fail("Expected exception");
            } catch (ServerException e) {
                e.printStackTrace();
                Assert.assertEquals(e.getCode(), code);
                Assert.assertTrue(e.getMessage().startsWith(expectedMessage), "but started with " + e.getMessage());
            } catch (Exception e) {
                e.printStackTrace();
                Assert.fail("Unexpected exception", e);
            }
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider(name = "testServerErrorsUncompressedDataProvider")
    public static Object[][] testServerErrorsUncompressedDataProvider() {
        return new Object[][] {
                { 241, "Code: 241. DB::Exception: Memory limit (for query) exceeded: would use 97.21 MiB",
                        "Code: 241. DB::Exception: Memory limit (for query) exceeded: would use 97.21 MiB"},
                {900, "Code: 900. DB::Exception: \uD83D\uDCBE Floppy disk is full",
                        "Code: 900. DB::Exception: \uD83D\uDCBE Floppy disk is full"},
                {901, "Code: 901. DB::Exception: I write, erase, rewrite\n" +
                        "Erase again, and then\n" +
                        "A poppy blooms\n" +
                        " (by Katsushika Hokusai)",
                        "Code: 901. DB::Exception: I write, erase, rewrite " +
                                "Erase again, and then " +
                                "A poppy blooms" +
                                " (by Katsushika Hokusai)"},
                {279, "Code: 279. DB::NetException: All connection tries failed. Log: \n\n" +
                        "Code: 210. DB::NetException: Connection refused (127.0.0.2:1). (NETWORK_ERROR)\n",
                        "Code: 279. DB::NetException: All connection tries failed. Log: " +
                                "Code: 210. DB::NetException: Connection refused (127.0.0.2:1). (NETWORK_ERROR)"},
                {999, "Code: 999. Coordination::Exception: Connection loss. (KEEPER_EXCEPTION)",
                        "Code: 999. Coordination::Exception: Connection loss. (KEEPER_EXCEPTION)"},
                {60, "Code: 600. DB::Exception: message in the data\nCode: 60. DB::Exception: Unknown table",
                        "Code: 60. DB::Exception: Unknown table"}
        };
    }

    @Test(groups = { "integration" })
    public void testAdditionalHeaders() {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer( WireMockConfiguration
                .options().port(9090).notifier(new ConsoleNotifier(false)));
        mockServer.start();


        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .httpHeader("X-ClickHouse-Test", "default_value")
                .httpHeader("X-ClickHouse-Test-2", Arrays.asList("default_value1", "default_value2"))
                .httpHeader("X-ClickHouse-Test-3", Arrays.asList("default_value1", "default_value2"))
                .httpHeader("X-ClickHouse-Test-4", "default_value4")
                .build()) {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withHeader("X-ClickHouse-Test", WireMock.equalTo("test"))
                    .withHeader("X-ClickHouse-Test-2", WireMock.equalTo("test1,test2"))
                    .withHeader("X-ClickHouse-Test-3", WireMock.equalTo("default_value1,default_value2"))
                    .withHeader("X-ClickHouse-Test-4", WireMock.equalTo("default_value4"))

                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            QuerySettings querySettings = new QuerySettings()
                    .httpHeader("X-ClickHouse-Test", "test")
                    .httpHeader("X-ClickHouse-Test-2", Arrays.asList("test1", "test2"));

            try (QueryResponse response = client.query("SELECT 1", querySettings).get(10, TimeUnit.SECONDS)) {
                Assert.assertEquals(response.getReadBytes(), 10);
            } catch (Exception e) {
                e.printStackTrace();
                Assert.fail("Unexpected exception", e);
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = { "integration" })
    public void testServerSettings() {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer( WireMockConfiguration
                .options().port(9090).notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .serverSetting("max_threads", "10")
                .serverSetting("async_insert", "1")
                .serverSetting("roles", Arrays.asList("role1", "role2"))
                .compressClientRequest(true)
                .build()) {

            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                            .withQueryParam("max_threads", WireMock.equalTo("10"))
                            .withQueryParam("async_insert", WireMock.equalTo("3"))
                            .withQueryParam("roles", WireMock.equalTo("role3,role2"))
                            .withQueryParam("compress", WireMock.equalTo("0"))
                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            QuerySettings querySettings = new QuerySettings()
                    .serverSetting("max_threads", "10")
                    .serverSetting("async_insert", "3")
                    .serverSetting("roles", Arrays.asList("role3", "role2"))
                    .serverSetting("compress", "0");
            try (QueryResponse response = client.query("SELECT 1", querySettings).get(1, TimeUnit.SECONDS)) {
                Assert.assertEquals(response.getReadBytes(), 10);
            } catch (Exception e) {
                e.printStackTrace();
                Assert.fail("Unexpected exception", e);
            } finally {
                mockServer.stop();
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSessionSettingsClientAndOperationLevels() {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        Session clientSession = new Session()
                .setSessionId("client-session")
                .setSessionCheck(false)
                .setSessionTimeout(60)
                .setSessionTimezone("Europe/London");

        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .use(clientSession)
                .compressClientRequest(false)
                .build()) {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withQueryParam("session_id", WireMock.equalTo("query-session"))
                    .withQueryParam("session_check", WireMock.equalTo("1"))
                    .withQueryParam("session_timeout", WireMock.equalTo("15"))
                    .withQueryParam("session_timezone", WireMock.equalTo("Asia/Tokyo"))
                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            Session querySession = new Session()
                    .setSessionId("query-session")
                    .setSessionCheck(true)
                    .setSessionTimeout(15)
                    .setSessionTimezone("Asia/Tokyo");
            QuerySettings querySettings = new QuerySettings().use(querySession);
            try (QueryResponse response = client.query("SELECT 1", querySettings).get(1, TimeUnit.SECONDS)) {
                Assert.assertEquals(response.getReadBytes(), 10);
            }

            mockServer.resetRequests();
            mockServer.resetMappings();
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withQueryParam("session_id", WireMock.equalTo("client-session"))
                    .withQueryParam("session_check", WireMock.equalTo("0"))
                    .withQueryParam("session_timeout", WireMock.equalTo("60"))
                    .withQueryParam("session_timezone", WireMock.equalTo("Europe/London"))
                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"11\", \"read_rows\": \"1\"}")).build());

            try (CommandResponse response = client.execute("SELECT 1").get(1, TimeUnit.SECONDS)) {
                Assert.assertEquals(response.getReadBytes(), 11);
            }

            mockServer.resetRequests();
            mockServer.resetMappings();
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withQueryParam("session_id", WireMock.equalTo("insert-session"))
                    .withQueryParam("session_check", WireMock.equalTo("0"))
                    .withQueryParam("session_timeout", WireMock.equalTo("90"))
                    .withQueryParam("session_timezone", WireMock.equalTo("America/Denver"))
                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"12\", \"read_rows\": \"1\"}")).build());

            Session insertSession = new Session()
                    .setSessionId("insert-session")
                    .setSessionCheck(false)
                    .setSessionTimeout(90)
                    .setSessionTimezone("America/Denver");
            InsertSettings insertSettings = new InsertSettings().use(insertSession);
            try (InsertResponse response = client.insert(
                    "test_table",
                    new ByteArrayInputStream("1\n".getBytes(StandardCharsets.UTF_8)),
                    ClickHouseFormat.CSV,
                    insertSettings).get(1, TimeUnit.SECONDS)) {
                Assert.assertEquals(response.getReadBytes(), 12);
            }
        } catch (Exception e) {
            Assert.fail("Unexpected exception", e);
        } finally {
            mockServer.stop();
        }
    }

    static {
        if (Boolean.getBoolean("test.debug")) {
            System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "DEBUG");
        }
    }

    @Test(groups = { "integration" })
    public void testSSLAuthentication() throws Exception {
        if (isCloud()) {
            return; // Current test is working only with local server because of self-signed certificates.
        }
        ClickHouseNode server = getSecureServer(ClickHouseProtocol.HTTP);
        String user = "some_user_" + UUID.randomUUID().toString().replace("-", "");
        try (Client adminClient = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost",server.getPort(), true)
                .setUsername("dba")
                .setPassword("dba")
                .setRootCertificate("containers/clickhouse-server/certs/localhost.crt")
                .build()) {

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost",server.getPort(), true)
                    .useSSLAuthentication(true)
                    .setUsername(user)
                    .setRootCertificate("containers/clickhouse-server/certs/localhost.crt")
                    .setClientCertificate("some_user.crt")
                    .setClientKey("some_user.key")
                    .compressServerResponse(false)
                    .build()) {

                try (CommandResponse resp = adminClient.execute("CREATE USER " + user + " IDENTIFIED WITH ssl_certificate CN 'some_user'").get()) {
                }
                waitForAllReplicas("users", "name = '" + user + "'", 1,
                        sql -> adminClient.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());

                try (QueryResponse resp = client.query("SELECT 1").get()) {
                    Assert.assertEquals(resp.getReadRows(), 1);
                }
            } finally {
                adminClient.execute("DROP USER IF EXISTS " + user).get().close();
            }
        }
    }

    @Test(groups = { "integration" }, dataProvider = "testPasswordAuthenticationProvider", dataProviderClass = HttpTransportTests.class)
    public void testPasswordAuthentication(String identifyWith, String identifyBy, boolean failsWithHeaders) throws Exception {
        if (isCloud()) {
            return; // Current test is working only with local server because of self-signed certificates.
        }
        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        String user = "some_user_" + UUID.randomUUID().toString().replace("-", "");

        try (Client adminClient = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost",server.getPort(), false)
                .setUsername("dba")
                .setPassword("dba")
                .build()) {

            try {
                try (CommandResponse resp = adminClient.execute("CREATE USER " + user + " IDENTIFIED WITH " + identifyWith + " BY '" + identifyBy + "'").get()) {
                } catch (Exception e) {
                    Assert.fail("Failed on setup", e);
                }
                waitForAllReplicas("users", "name = '" + user + "'", 1,
                        sql -> adminClient.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());

                try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost",server.getPort(), false)
                        .setUsername(user)
                        .setPassword(identifyBy)
                        .build()) {

                    Assert.assertEquals(client.queryAll("SELECT user()").get(0).getString(1), user);
                } catch (Exception e) {
                    Assert.fail("Failed to authenticate", e);
                }

                if (failsWithHeaders) {
                    try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost",server.getPort(), false)
                            .setUsername(user)
                            .setPassword(identifyBy)
                            .useHTTPBasicAuth(false)
                            .build()) {

                        Assert.expectThrows(ClientException.class, () ->
                                client.queryAll("SELECT user()").get(0).getString(1));

                    } catch (Exception e) {
                        Assert.fail("Unexpected exception", e);
                    }
                }
            } finally {
                adminClient.execute("DROP USER IF EXISTS " + user).get().close();
            }
        }
    }

    @DataProvider(name = "testPasswordAuthenticationProvider")
    public static Object[][] testPasswordAuthenticationProvider() {
        return new Object[][] {
                { "plaintext_password", "password", false},
                { "plaintext_password", "", false },
                { "plaintext_password", "S3Cr=?t", true},
                { "plaintext_password", "123§", true },
                { "sha256_password", "password", false },
                { "sha256_password", "123§", true },
                { "sha256_password", "S3Cr=?t", true},
                { "sha256_password", "S3Cr?=t", false},
        };
    }

    @Test(groups = { "integration" })
    public void testAuthHeaderIsKeptFromUser() throws Exception {
        if (isCloud()) {
            return; // Current test is working only with local server because of self-signed certificates.
        }
        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);

        String identifyWith = "sha256_password";
        String identifyBy = "123§";
        String user = "some_user_" + UUID.randomUUID().toString().replace("-", "");
        try (Client adminClient = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost",server.getPort(), false)
                .setUsername("dba")
                .setPassword("dba")
                .build()) {

            try {
                try (CommandResponse resp = adminClient.execute("CREATE USER " + user + " IDENTIFIED WITH " + identifyWith + " BY '" + identifyBy + "'").get()) {
                } catch (Exception e) {
                    Assert.fail("Failed on setup", e);
                }
                waitForAllReplicas("users", "name = '" + user + "'", 1,
                        sql -> adminClient.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());

                try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost",server.getPort(), false)
                        .setUsername(user)
                        .setPassword(identifyBy)
                        .useHTTPBasicAuth(false) // disable basic auth to produce CH headers
                        .httpHeader(HttpHeaders.AUTHORIZATION, "Basic " + Base64.getEncoder().encodeToString((user + ":" +identifyBy).getBytes()))
                        .build()) {

                    Assert.assertEquals(client.queryAll("SELECT user()").get(0).getString(1), user);
                } catch (Exception e) {
                    Assert.fail("Failed to authenticate", e);
                }
            } finally {
                adminClient.execute("DROP USER IF EXISTS " + user).get().close();
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSSLAuthentication_invalidConfig() throws Exception {
        if (isCloud()) {
            return; // Current test is working only with local server because of self-signed certificates.
        }
        ClickHouseNode server = getSecureServer(ClickHouseProtocol.HTTP);
        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost",server.getPort(), true)
                .useSSLAuthentication(true)
                .setUsername("some_user")
                .setPassword("s3cret")
                .setRootCertificate("containers/clickhouse-server/certs/localhost.crt")
                .setClientCertificate("some_user.crt")
                .setClientKey("some_user.key")
                .compressServerResponse(false)
                .build()) {
            fail("Expected exception");
        } catch (ClientMisconfigurationException e) {
            Assert.assertTrue(e.getMessage().startsWith("Only one of password, access token or SSL authentication"));
        }
    }

    @Test(groups = { "integration" })
    public void testErrorWithSendProgressHeaders() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        try (Client client = newClient().build()) {

            try (CommandResponse resp = client.execute("DROP TABLE IF EXISTS test_omm_table").get()) {
            }
            try (CommandResponse resp = client.execute("CREATE TABLE test_omm_table ( val String) ORDER BY () ").get()) {
            }
            waitForTableOnAllReplicas(client, "test_omm_table");

            QuerySettings settings = new QuerySettings()
                    .serverSetting("send_progress_in_http_headers", "1")
                    .serverSetting("max_memory_usage", "54M");

            try (QueryResponse resp = client.query("INSERT INTO test_omm_table SELECT randomString(16) FROM numbers(300000000)", settings).get()) {

            } catch (ServerException e) {
                // 241 - MEMORY_LIMIT_EXCEEDED or 243 -NOT_ENOUGH_SPACE
                Assert.assertTrue(e.getCode() == 241 || e.getCode() == 243);
            }
        }
    }


    @Test(groups = { "integration" }, dataProvider = "testUserAgentHasCompleteProductName_dataProvider", dataProviderClass = HttpTransportTests.class)
    public void testUserAgentHasCompleteProductName(String clientName, Pattern userAgentPattern) throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        try (Client client = new Client.Builder()
                .addEndpoint(server.getBaseUri())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setClientName(clientName)
                .build()) {

            String q1Id = UUID.randomUUID().toString();

            client.execute("SELECT 1", (CommandSettings) new CommandSettings().setQueryId(q1Id)).get().close();
            client.execute("SYSTEM FLUSH LOGS" + onCluster()).get().close();

            List<GenericRecord> logRecords = null;
            for (int i = 0; i < 10; i++) {
                logRecords = client.queryAll("SELECT http_user_agent, http_referer, " +
                        " forwarded_for  FROM clusterAllReplicas('default', system.query_log) WHERE query_id = '" + q1Id + "'");
                if (!logRecords.isEmpty()) {
                    break;
                }
                Thread.sleep(500);
            }
            Assert.assertFalse(logRecords.isEmpty(), "No records found in query log");

            for (GenericRecord record : logRecords) {
                System.out.println(record.getString("http_user_agent"));
                Assert.assertTrue(userAgentPattern.matcher(record.getString("http_user_agent")).matches(),
                        record.getString("http_user_agent") + " doesn't match \"" +
                                  userAgentPattern.pattern() + "\"");

            }
        }
    }


    @DataProvider(name = "testUserAgentHasCompleteProductName_dataProvider")
    public static Object[][] testUserAgentHasCompleteProductName_dataProvider() {
        return new Object[][] {
                { "", Pattern.compile("clickhouse-java-v2/[^ ]+ \\(lv:java/[^;]+; os:[^;()]+; arch:[^;()]+; hc:ahc_[\\d.]+\\)") },
                { "test-client/1.0", Pattern.compile("test-client/1.0 clickhouse-java-v2/[^ ]+ \\(lv:java/[^;]+; os:[^;()]+; arch:[^;()]+; hc:ahc_[\\d.]+\\)")},
                { "test-client/", Pattern.compile("test-client/ clickhouse-java-v2/[^ ]+ \\(lv:java/[^;]+; os:[^;()]+; arch:[^;()]+; hc:ahc_[\\d.]+\\)")}};
    }

    @Test(dataProvider = "testClientNameDataProvider")
    public void testClientName(String clientName, boolean setWithUpdate, String userAgentHeader, boolean setForRequest) throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        final String initialClientName = setWithUpdate ? "init clientName" : clientName;
        final String initialUserAgentHeader = setForRequest ? "init userAgentHeader" : userAgentHeader;
        final String clientReferer = "http://localhost/webpage";

        Client.Builder builder = newClient();
        if (initialClientName != null) {
            builder.setClientName(initialClientName);
        }
        if (initialUserAgentHeader != null) {
            builder.httpHeader(HttpHeaders.USER_AGENT, initialUserAgentHeader);
        }
        try (Client client = builder.build()) {
            String expectedClientNameStartsWith = initialClientName == null || initialUserAgentHeader != null ? initialUserAgentHeader : initialClientName;

            if (setWithUpdate) {
                client.updateClientName(clientName);
                expectedClientNameStartsWith = initialUserAgentHeader == null ? clientName : initialUserAgentHeader;
            }

            String qId = UUID.randomUUID().toString();
            QuerySettings settings = new QuerySettings()
                    .httpHeader(HttpHeaders.REFERER, clientReferer)
                    .setQueryId(qId);

            if (setForRequest) {
                settings.httpHeader(HttpHeaders.USER_AGENT, userAgentHeader);
                expectedClientNameStartsWith = userAgentHeader;
            }

            client.query("SELECT 1", settings).get().close();
            client.execute("SYSTEM FLUSH LOGS" + onCluster()).get().close();

            List<GenericRecord> logRecords = null;
            for (int i = 0; i < 10; i++) {
                logRecords = client.queryAll("SELECT query_id, client_name, http_user_agent, http_referer " +
                        " FROM clusterAllReplicas('default', system.query_log) WHERE query_id = '" + settings.getQueryId() + "'");
                if (!logRecords.isEmpty()) {
                    break;
                }
                Thread.sleep(500);
            }
            Assert.assertFalse(logRecords.isEmpty(), "No records found in query log");
            Assert.assertEquals(logRecords.get(0).getString("query_id"), settings.getQueryId());
            final String logUserAgent = logRecords.get(0).getString("http_user_agent");
            Assert.assertTrue(logUserAgent.startsWith(expectedClientNameStartsWith),
                    "Expected to start with \"" + expectedClientNameStartsWith + "\" but values was \"" + logUserAgent + "\"" );
            Assert.assertTrue(logUserAgent.contains(Client.CLIENT_USER_AGENT), "Expected to contain client v2 version but value was \"" + logUserAgent + "\"");
            Assert.assertEquals(logRecords.get(0).getString("http_referer"), clientReferer);
            Assert.assertEquals(logRecords.get(0).getString("client_name"), ""); // http client can't set this field
        }
    }

    @DataProvider(name = "testClientNameDataProvider")
    public static Object[][] testClientName() {
        return new Object[][] {
                {"test-product (app 1.0)", false, null, false}, // only client name set
                {"test-product (app 1.0)", false, "final product (app 1.1)", false}, // http header set and overrides client name
                {"test-product (app 1.0)", true, null, false}, // client name set thru Client#updateClientName
                {"test-product (app 1.0)", true, "final product (app 1.1)", true}, // custom UserAgent header overrides client name
        };
    }

    @Test(dataProvider = "testClientNameThruRawOptionsDataProvider")
    public void testClientNameThruRawOptions(String property, String value, boolean setInClient) throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }
        Client.Builder builder = newClient();
        if (setInClient) {
            builder.setOption(property, value);
        }
        try (Client client = builder.build()) {

            String qId = UUID.randomUUID().toString();
            QuerySettings settings = new QuerySettings()
                    .setQueryId(qId);

            if (!setInClient) {
                settings.setOption(property, value);
            }

            client.query("SELECT 1", settings).get().close();
            client.execute("SYSTEM FLUSH LOGS" + onCluster()).get().close();

            List<GenericRecord> logRecords = null;
            for (int i = 0; i < 10; i++) {
                logRecords = client.queryAll("SELECT query_id, client_name, http_user_agent, http_referer " +
                        " FROM clusterAllReplicas('default', system.query_log) WHERE query_id = '" + settings.getQueryId() + "'");
                if (!logRecords.isEmpty()) {
                    break;
                }
                Thread.sleep(500);
            }
            Assert.assertFalse(logRecords.isEmpty(), "No records found in query log");
            Assert.assertEquals(logRecords.get(0).getString("query_id"), settings.getQueryId());
            final String logUserAgent = logRecords.get(0).getString("http_user_agent");
            Assert.assertTrue(logUserAgent.startsWith(value),
                    "Expected to start with \"" + value + "\" but values was \"" + logUserAgent + "\"" );
            Assert.assertTrue(logUserAgent.contains(Client.CLIENT_USER_AGENT), "Expected to contain client v2 version but value was \"" + logUserAgent + "\"");
        }
    }

    @DataProvider(name = "testClientNameThruRawOptionsDataProvider")
    public Object[][] testClientNameThruRawOptionsDataProvider() {
        return new Object[][] {
                {ClientConfigProperties.PRODUCT_NAME.getKey(), "my product 1", true},
                {ClientConfigProperties.CLIENT_NAME.getKey(), "my product 2", true},
                {ClientConfigProperties.PRODUCT_NAME.getKey(), "my product 1", false},
                {ClientConfigProperties.CLIENT_NAME.getKey(), "my product 2", false},
        };
    }

    @Test(groups = { "integration" })
    public void testBearerTokenAuth() throws Exception {
        if (isCloud() || isCluster()) {
            throw new SkipException("Mock-server test is not applicable to cloud or cluster runs");
        }

        WireMockServer mockServer = new WireMockServer( WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            String jwtToken1 = Arrays.stream(
                            new String[]{"header", "payload", "signature"})
                    .map(s -> Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)))
                    .reduce((s1, s2) -> s1 + "." + s2).get();
            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .useBearerTokenAuth(jwtToken1)
                    .compressServerResponse(false)
                    .build()) {

                mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                        .withHeader("Authorization", WireMock.equalTo("Bearer " + jwtToken1))
                        .willReturn(WireMock.aResponse()
                                .withHeader("X-ClickHouse-Summary",
                                        "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

                try (QueryResponse response = client.query("SELECT 1").get(1, TimeUnit.SECONDS)) {
                    Assert.assertEquals(response.getReadBytes(), 10);
                } catch (Exception e) {
                    Assert.fail("Unexpected exception", e);
                }
            }

            String jwtToken2 = Arrays.stream(
                            new String[]{"header2", "payload2", "signature2"})
                    .map(s -> Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)))
                    .reduce((s1, s2) -> s1 + "." + s2).get();

            mockServer.resetAll();
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withHeader("Authorization", WireMock.equalTo("Bearer " + jwtToken1))
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_UNAUTHORIZED))
                    .build());

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .useBearerTokenAuth(jwtToken1)
                    .compressServerResponse(false)
                    .build()) {

                try {
                    client.execute("SELECT 1").get();
                    fail("Exception expected");
                } catch (ServerException e) {
                    Assert.assertEquals(e.getTransportProtocolCode(), HttpStatus.SC_UNAUTHORIZED);
                }

                mockServer.resetAll();
                mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                        .withHeader("Authorization", WireMock.equalTo("Bearer " + jwtToken2))
                        .willReturn(WireMock.aResponse()
                                .withHeader("X-ClickHouse-Summary",
                                        "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}"))

                        .build());

                client.updateBearerToken(jwtToken2);
                client.execute("SELECT 1").get();

                Assert.expectThrows(ValidationUtils.SettingsValidationException.class, () -> client.updateBearerToken(null));
                Assert.expectThrows(ValidationUtils.SettingsValidationException.class, () -> client.updateBearerToken(""));
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = { "integration" })
    public void testAccessTokenAuth() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer( WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            String accessToken1 = Arrays.stream(
                            new String[]{"header", "payload", "signature"})
                    .map(s -> Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)))
                    .reduce((s1, s2) -> s1 + "." + s2).get();
            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .setAccessToken(accessToken1)
                    .compressServerResponse(false)
                    .build()) {

                mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                        .withHeader("Authorization", WireMock.equalTo(accessToken1))
                        .willReturn(WireMock.aResponse()
                                .withHeader("X-ClickHouse-Summary",
                                        "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

                try (QueryResponse response = client.query("SELECT 1").get(1, TimeUnit.SECONDS)) {
                    Assert.assertEquals(response.getReadBytes(), 10);
                } catch (Exception e) {
                    Assert.fail("Unexpected exception", e);
                }
            }

            String accessToken2 = Arrays.stream(
                            new String[]{"header2", "payload2", "signature2"})
                    .map(s -> Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)))
                    .reduce((s1, s2) -> s1 + "." + s2).get();

            mockServer.resetAll();
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withHeader("Authorization", WireMock.equalTo(accessToken1))
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_UNAUTHORIZED))
                    .build());

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .setAccessToken(accessToken1)
                    .compressServerResponse(false)
                    .build()) {

                try {
                    client.execute("SELECT 1").get();
                    fail("Exception expected");
                } catch (ServerException e) {
                    Assert.assertEquals(e.getTransportProtocolCode(), HttpStatus.SC_UNAUTHORIZED);
                }

                mockServer.resetAll();
                mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                        .withHeader("Authorization", WireMock.equalTo(accessToken2))
                        .willReturn(WireMock.aResponse()
                                .withHeader("X-ClickHouse-Summary",
                                        "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}"))

                        .build());

                client.updateAccessToken(accessToken2);
                client.execute("SELECT 1").get();

                Assert.expectThrows(ValidationUtils.SettingsValidationException.class, () -> client.updateAccessToken(null));
                Assert.expectThrows(ValidationUtils.SettingsValidationException.class, () -> client.updateAccessToken(""));
            }
        } finally {
            mockServer.stop();
        }
    }


    @Test(groups = { "integration" })
    public void testUpdateSessionIdAtRuntime() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setSessionId("session-initial")
                .setSessionCheck(false)
                .setSessionTimeout(60)
                .setSessionTimezone("UTC")
                .compressServerResponse(false)
                .build()) {

            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withQueryParam("session_id", WireMock.equalTo("session-initial"))
                    .withQueryParam("session_check", WireMock.equalTo("0"))
                    .withQueryParam("session_timeout", WireMock.equalTo("60"))
                    .withQueryParam("session_timezone", WireMock.equalTo("UTC"))
                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            try (CommandResponse response = client.execute("SELECT 1").get(1, TimeUnit.SECONDS)) {
                Assert.assertEquals(response.getReadBytes(), 10);
            }

            mockServer.resetAll();
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withQueryParam("session_id", WireMock.equalTo("session-updated"))
                    .withQueryParam("session_check", WireMock.equalTo("0"))
                    .withQueryParam("session_timeout", WireMock.equalTo("60"))
                    .withQueryParam("session_timezone", WireMock.equalTo("UTC"))
                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"11\", \"read_rows\": \"1\"}")).build());

            client.updateSessionId("session-updated");

            try (CommandResponse response = client.execute("SELECT 1").get(1, TimeUnit.SECONDS)) {
                Assert.assertEquals(response.getReadBytes(), 11);
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = { "integration" })
    public void testUpdateSessionIdRejectInvalidValues() {
        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", 8123, false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .build()) {
            Assert.assertThrows(IllegalArgumentException.class, () -> client.updateSessionId(""));
        }
    }

    @Test(groups = { "integration" })
    public void testBasicAuthWithNoPassword() throws Exception {
        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            // Expected: "default:" with empty password, not "default:null"
            String expectedAuth = "Basic " + Base64.getEncoder()
                    .encodeToString("default:".getBytes(StandardCharsets.UTF_8));

            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withHeader("Authorization", WireMock.equalTo(expectedAuth))
                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            try (Client client = new Client.Builder()
                    .addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .compressServerResponse(false)
                    // no setPassword() call — password should default to empty, not "null"
                    .build()) {

                try (QueryResponse response = client.query("SELECT 1").get(1, TimeUnit.SECONDS)) {
                    Assert.assertEquals(response.getReadBytes(), 10);
                } catch (Exception e) {
                    Assert.fail("Basic auth with no password should send empty password, not 'null'", e);
                }
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = { "integration" })
    public void testSetCredentialsAfterClientCreation() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            String user1 = "default";
            String password1 = "wrong-password";
            String user2 = "runtime-user";
            String password2 = "runtime-password";
            String basicAuth2 = "Basic " + Base64.getEncoder().encodeToString(
                    (user2 + ":" + password2).getBytes(StandardCharsets.UTF_8));

            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withHeader(HttpHeaders.AUTHORIZATION, WireMock.equalTo("Basic " + Base64.getEncoder().encodeToString(
                            (user1 + ":" + password1).getBytes(StandardCharsets.UTF_8))))
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_UNAUTHORIZED))
                    .build());

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .setUsername(user1)
                    .setPassword(password1)
                    .compressServerResponse(false)
                    .build()) {
                try {
                    client.execute("SELECT 1").get();
                    fail("Exception expected");
                } catch (ServerException e) {
                    Assert.assertEquals(e.getTransportProtocolCode(), HttpStatus.SC_UNAUTHORIZED);
                }

                mockServer.resetAll();
                mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                        .withHeader(HttpHeaders.AUTHORIZATION, WireMock.equalTo(basicAuth2))
                        .willReturn(WireMock.aResponse()
                                .withHeader("X-ClickHouse-Summary",
                                        "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}"))
                        .build());

                client.updateUserAndPassword(user2, password2);
                client.execute("SELECT 1").get();
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = { "integration" })
    public void testWithDefaultTimeouts() {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer proxy = new WireMockServer(WireMockConfiguration
                .options().dynamicPort()
                .notifier(new Slf4jNotifier(true)));
        proxy.start();
        int proxyPort = proxy.port();
        proxy.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse().withFixedDelay(5000)
                        .withStatus(HttpStatus.SC_OK)
                        .withHeader("X-ClickHouse-Summary", "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", proxyPort, false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .build()) {
            int startTime = (int) System.currentTimeMillis();
            try {
                client.query("SELECT 1").get();
            } catch (Exception e) {
                Assert.fail("Elapsed Time: " + (System.currentTimeMillis() - startTime), e);
            }
        } finally {
            proxy.stop();
        }
    }


    @Test(groups = { "integration" })
    public void testTimeoutsWithRetry() {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer faultyServer = new WireMockServer( WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        faultyServer.start();

        // First request gets no response
        faultyServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("Timeout")
                .withRequestBody(WireMock.containing("SELECT 1"))
                .whenScenarioStateIs(STARTED)
                .willSetStateTo("Failed")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withFixedDelay(5000)
                        .withHeader("X-ClickHouse-Summary",
                        "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        // Second request gets a response (retry)
        faultyServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("Timeout")
                .withRequestBody(WireMock.containing("SELECT 1"))
                .whenScenarioStateIs("Failed")
                .willSetStateTo("Done")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withFixedDelay(1000)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", faultyServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setSocketTimeout(3000)
                .retryOnFailures(ClientFaultCause.SocketTimeout)
                .build()) {
            int startTime = (int) System.currentTimeMillis();
            try {
                client.query("SELECT 1").get();
            } catch (Exception e) {
                Assert.fail("Elapsed Time: " + (System.currentTimeMillis() - startTime), e);
            }
        } finally {
            faultyServer.stop();
        }
    }

    @Test(groups = {"integration"})
    public void testSNIWithCloud() throws Exception {
        if (!isCloud()) {
            // skip for local env
            return;
        }

        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        String ip = InetAddress.getByName(node.getHost()).getHostAddress();
        try (Client c = new Client.Builder()
                .addEndpoint(Protocol.HTTP, ip, node.getPort(), true)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .sslSocketSNI(node.getHost()).build()) {
            c.execute("SELECT 1").get().close();
        }
    }

    private static final String HYBRID_KEX_GROUP = "X25519MLKEM768";

    /** The {@code case} of the PQ-TLS log line of {@link #testTlsHandshakeWithCloudHybridOnly()}. */
    private static final String HYBRID_ONLY_CASE = "hybrid-only";

    /**
     * The expected hybrid support of each JDK: JDK feature version to the first update release of it whose default
     * named groups contain X25519MLKEM768 (JEP 527: JDK 27 from its first release; JDK 25 from 25.0.5, a backport). A
     * feature version that is not in the table has the group when it is later than the latest entry, and does not have
     * it when it is earlier. A backport adds an entry, for example {@code 21 -> 15} for 21.0.15. The tests compare the
     * table with the default named groups of the running JDK and fail when they differ. The table is for Java 20 and
     * later: before Java 20 a test can neither read nor set the named groups.
     */
    private static final TreeMap<Integer, Integer> HYBRID_KEX_DEFAULT_SINCE = new TreeMap<>();

    static {
        HYBRID_KEX_DEFAULT_SINCE.put(25, 5);
        HYBRID_KEX_DEFAULT_SINCE.put(27, 0);
    }

    /** The classical group that a Cloud endpoint selects when it is not hybrid. */
    private static final String CLASSICAL_KEX_GROUP = "x25519";

    /**
     * Groups that are not in the default named groups of some JDKs: JDK 27 knows the FFDHE groups 6144 and 8192 and
     * the hybrid groups of JEP 527 other than X25519MLKEM768, and offers them when a list asks for them, but they are
     * not in its default list. The group lists of the {@code user-context} cases get the first group of each array
     * that the JDK default does not contain (a JDK that does not know it ignores it), so that a client that keeps only
     * the default groups of a list fails.
     */
    private static final String[] NON_DEFAULT_CLASSICAL_GROUPS = {"ffdhe8192", "ffdhe6144"};

    private static final String[] NON_DEFAULT_HYBRID_GROUPS = {"SecP256r1MLKEM768", "SecP384r1MLKEM1024"};

    /**
     * The TLS versions of the sockets of the SSL context that the {@code user-context} cases give the client: both, in
     * the reverse of the JDK order, so that a client that sets its own list on them, also one without TLS 1.2, fails.
     */
    private static final String[] USER_CONTEXT_PROTOCOLS = {"TLSv1.2", "TLSv1.3"};

    /** Queries, and so TLS connections, of each client of the TLS handshake tests. */
    private static final int TLS_HANDSHAKE_QUERIES = 2;

    /**
     * Connect timeout of the clients of the TLS handshake tests: the client applies it to the TCP connection and the
     * TLS handshake with each address of the host, so a stalled handshake fails the test.
     */
    private static final long TLS_CONNECT_TIMEOUT_MS = 10_000L;

    /** Socket timeout of the clients of the TLS handshake tests. */
    private static final long TLS_SOCKET_TIMEOUT_MS = 30_000L;

    /**
     * The time limit of each case of the TLS handshake tests, for all its queries and the handshakes of sockets of the
     * JDK that read the certificate chain: each of them gets the time that is left. The connect and socket timeouts
     * are limits for each read, so a server that sends a byte now and then keeps a query alive. At the limit the test
     * closes the client or the socket, and the failure says that the limit ended it. The limit is longer than the
     * connect timeout for 3 addresses and longer than the socket timeout, so that the client ends a query to a server
     * that does not answer with its own error, when the steps before it in the case took less than 10 seconds.
     */
    private static final long TLS_TIME_LIMIT_MS = 40_000L;

    /**
     * How long the test waits, after the step ends, for the close of the client or the socket that
     * {@link #TLS_TIME_LIMIT_MS} started. A close that does not end in this time is in the failure of the step.
     */
    private static final long TLS_CLOSE_WAIT_MS = 5_000L;

    /** The start of the failure of a query or a handshake that {@link #TLS_TIME_LIMIT_MS} ended. */
    private static final String TLS_TIME_LIMIT_ENDED = "the time limit of the test (" + TLS_TIME_LIMIT_MS / 1000
            + " s for each case) ended it";

    /** Security properties that change the TLS handshakes of the whole JVM. The client must not change them. */
    private static final String[] JVM_TLS_SECURITY_PROPERTIES = {"jdk.tls.disabledAlgorithms",
            "jdk.disabled.namedCurves", "jdk.tls.legacyAlgorithms", "jdk.certpath.disabledAlgorithms",
            "jdk.tls.keyLimits", "jdk.tls.alpnCharset", "jdk.tls.server.defaultDHEParameters",
            "jdk.security.legacyAlgorithms", "jdk.security.provider.preferred", "ssl.KeyManagerFactory.algorithm",
            "ssl.TrustManagerFactory.algorithm", "ssl.SocketFactory.provider", "ssl.ServerSocketFactory.provider",
            "ocsp.enable", "jdk.security.caDistrustPolicies", "keystore.type"};

    /**
     * Prefixes of the system properties that change TLS for the whole JVM, for example {@code jdk.tls.namedGroups},
     * {@code https.protocols} and {@code javax.net.ssl.trustStore}. The client must not set, change or remove them.
     */
    private static final String[] JVM_TLS_SYSTEM_PROPERTY_PREFIXES = {"jdk.tls.", "javax.net.ssl.", "https.",
            "jsse.", "com.sun.net.ssl.", "sun.security.ssl.", "com.sun.security.", "jdk.security."};

    /**
     * {@link #jvmTlsSettings()} when TestNG loads the test classes, which is before any test and any suite setup runs,
     * and so before the first client of the JVM. Each TLS handshake test compares the JVM with it before it starts,
     * without the BouncyCastle provider, which this class adds after this reference.
     * Only in a Cloud run, where the TLS handshake tests run: reading the settings starts the default SSL context of
     * the JVM and sets the default SSL socket factory of {@code HttpsURLConnection}.
     */
    private static final Map<String, Object> JVM_TLS_SETTINGS_AT_LOAD =
            ClickHouseServerForTest.isCloud() ? jvmTlsSettings() : null;

    /**
     * {@code <id>.<region>.<provider>.clickhouse.cloud}. A private endpoint has one more name before the provider:
     * {@code vpce} (AWS), {@code p} (GCP) or {@code privatelink} (Azure).
     */
    private static final Pattern CLOUD_HOST = Pattern.compile(
            "^[^.]+\\.([a-z0-9-]+)\\.(?:(?:vpce|p|privatelink)\\.)?([a-z0-9-]+)\\.clickhouse\\.cloud\\.?$",
            Pattern.CASE_INSENSITIVE);

    @DataProvider(name = "cloudLocations")
    public static Object[][] cloudLocations() {
        return new Object[][]{
                {"abc123.us-east-2.aws.clickhouse.cloud", "aws/us-east-2"},
                {"abc123.us-central1.gcp.clickhouse.cloud", "gcp/us-central1"},
                {"abc123.westus3.azure.clickhouse.cloud", "azure/westus3"},
                {"abc123.eu-west-1.vpce.aws.clickhouse.cloud", "aws/eu-west-1"},
                {"abc123.europe-west4.p.gcp.clickhouse.cloud", "gcp/europe-west4"},
                {"abc123.eastus2.privatelink.azure.clickhouse.cloud", "azure/eastus2"},
                {"ABC123.AP-SOUTHEAST-1.AWS.CLICKHOUSE.CLOUD.", "aws/ap-southeast-1"},
                {"localhost", "unknown"},
                {"127.0.0.1", "unknown"},
                {"::1", "unknown"},
                {"us-east-2.aws.clickhouse.cloud", "unknown"},
                {"abc123.us-east-2.aws.clickhouse.cloud.example.com", "unknown"},
                {"abc123.us-east-2.aws.example.com", "unknown"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "cloudLocations")
    public void testCloudLocationOfTlsLog(String host, String location) {
        assertEquals(cloudLocation(host), location);
    }

    /** The {@code cloud} field of the PQ-TLS log line: {@code <provider>/<region>} of a Cloud host, else unknown. */
    private static String cloudLocation(String host) {
        Matcher matcher = CLOUD_HOST.matcher(host);
        return matcher.matches() ? (matcher.group(2) + "/" + matcher.group(1)).toLowerCase(Locale.ROOT) : "unknown";
    }

    @DataProvider(name = "tlsEndpointForms")
    public static Object[][] tlsEndpointForms() {
        return new Object[][]{{"options"}, {"url"}, {"unpooled"}, {"user-context"}, {"user-context-hybrid"},
                {"user-context-cipher-suites"}, {"cipher-suites"}, {"unpooled-cipher-suites"}, {"sni"},
                {"ca-certificate"}};
    }

    /**
     * Connects to ClickHouse Cloud with the default TLS settings of the client and requires TLS 1.3, with the
     * endpoint given as options ({@code addEndpoint(Protocol.HTTP, host, port, true)}), as an {@code https} URL, and
     * as options with no connection pool ({@code unpooled}: the client then has another connection manager). The
     * test sees the SSL context that the client builds itself (see {@link TlsObserver}). It runs two queries, the
     * first with {@code Connection: close}, and requires exactly two TLS connections, each with a completed handshake:
     * the second one shows that the client keeps its TLS settings for a new connection after a handshake, as a pool
     * makes them. Each socket of the client must enable the TLS versions and the cipher suites of a socket of the
     * JDK without the weak ones, in the same order, and have the ALPN protocols and the signature schemes of a socket
     * of the JDK, and the server name (SNI) that the JDK sends for the host of the endpoint. The client must not change
     * the JVM-wide TLS settings: the TLS security and system properties, the order of the security providers, and the
     * default SSL context and its session cache. It must not change the TLS configuration that the test gives it
     * either: the array of the cipher-suite option, and the test's SSL context.
     * <p>
     * JSSE has no public API that gives the negotiated group, so the log line shows {@code group=unknown}, this test
     * passes with each group of the offer, and {@link #testTlsHandshakeWithCloudHybridOnly()} is the hybrid check.
     * This test checks the offer: on Java 20 and later, the client's socket must offer the default named groups of
     * the JDK and X25519; on a JDK with hybrid support ({@link #HYBRID_KEX_DEFAULT_SINCE}) also X25519MLKEM768,
     * and on another JDK no hybrid group, so that it negotiates a classical group. The log and the messages never
     * contain the host name or the credentials.
     * <p>
     * {@code user-context}, {@code user-context-hybrid} and {@code user-context-cipher-suites}: the test gives the
     * client its own SSL context ({@code setSSLContext}), whose sockets offer a group list that is not the JDK
     * default: secp384r1, x25519 and secp256r1, or (hybrid) secp256r1, X25519MLKEM768 and x25519, each with a group
     * that is not in the JDK default list as its second group, when there is one
     * ({@link #NON_DEFAULT_CLASSICAL_GROUPS}).
     * A Cloud endpoint accepts both. The sockets of that context enable TLS 1.2 and TLS 1.3, in this order, and the
     * cipher suites that the client enables by default without one TLS 1.2 suite. The client must use that context,
     * its trust manager, these TLS versions, these cipher suites (the cipher-suite option replaces them) and that group
     * list (Java 20 and later).
     * {@code cipher-suites}, {@code unpooled-cipher-suites} (with no connection pool) and
     * {@code user-context-cipher-suites}: the cipher-suite option
     * ({@code setSSLCipherSuites}) with the list that the client enables by default, in the reverse order and without
     * one TLS 1.2 suite and one TLS 1.3 suite (when the list has another one); the client's socket must enable exactly
     * that list. {@code sni}: the server name option ({@code sslSocketSNI}) with the host of the endpoint; the socket
     * must send exactly that name. The cipher-suite and the server name options make the client use its other socket
     * factory, so these cases check its TLS settings. For a Cloud host the JDK sends the same name by default, so
     * {@code sni} does not show whether the client uses the option. {@code ca-certificate}: the CA certificate option
     * ({@code setRootCertificate}) with the CAs of the JDK trust store except one that the endpoint does not use, and a
     * CA made for this run ({@link #caOptionCertificates}); the SSL context that the client builds must trust exactly
     * these CAs, and its trust manager must check the server certificate of each connection. Then the trust manager of
     * a client with only the CA made for this run must reject the server certificate, and no handshake may complete.
     */
    @Test(groups = {"integration"}, dataProvider = "tlsEndpointForms")
    public void testTlsHandshakeWithCloud(String endpointForm) throws Exception {
        if (!isCloud()) {
            throw new SkipException("Needs the HTTPS endpoint of ClickHouse Cloud (TEST_CLICKHOUSE_SECURE=true)");
        }
        tlsHandshake(endpointForm, null);
    }

    /**
     * The hybrid check of the Cloud TLS tests: the client's sockets offer only X25519MLKEM768, so that the handshake
     * completes only when the Cloud endpoint selects that group, and the test fails against a classical endpoint.
     * JSSE has no public API that gives the negotiated group, so this connection is the check in place of the group
     * of the default connection. On a JDK without hybrid support ({@link #HYBRID_KEX_DEFAULT_SINCE}), the test
     * checks that the JDK has no hybrid group by default, logs the reason, and makes no connection. Before Java 20
     * it cannot check that, and skips.
     */
    @Test(groups = {"integration"})
    public void testTlsHandshakeWithCloudHybridOnly() throws Exception {
        if (!isCloud()) {
            throw new SkipException("Needs the HTTPS endpoint of ClickHouse Cloud (TEST_CLICKHOUSE_SECURE=true)");
        }
        String hybridSupport = hybridKexSupport(jdkNamedGroups());
        if (!"yes".equals(hybridSupport)) {
            LOGGER.info("PQ-TLS hybrid check not run:{}", tlsLogFields(hybridSupport, HYBRID_ONLY_CASE));
            if (hybridSupport.endsWith(",unchecked")) {
                throw new SkipException("No API for the default named groups of the JDK, hybrid_support="
                        + hybridSupport);
            }
            return;
        }
        tlsHandshake("options", HYBRID_KEX_GROUP);
    }

    /**
     * The feature version and the update release of this JDK: {@code 1.8.0_514} is {8, 514}, {@code 21.0.13.1} is
     * {21, 13}.
     */
    private static int[] javaVersion() {
        String version = System.getProperty("java.version");
        try {
            String[] parts = version.split("[^0-9]+");
            int first = "1".equals(parts[0]) ? 1 : 0;
            int update = parts.length > first + 2 ? Integer.parseInt(parts[first + 2]) : 0;
            return new int[]{Integer.parseInt(parts[first]), update};
        } catch (RuntimeException e) {
            // Never "no": a JDK marked "no" also passes when a JVM setting turns its hybrid group off.
            throw new AssertionError("HYBRID_KEX_DEFAULT_SINCE cannot place java.version " + version
                    + ": update javaVersion() and the table", e);
        }
    }

    private Client.Builder tlsClientBuilder(String endpointForm, String[] cipherSuites) {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        Client.Builder builder = new Client.Builder();
        if ("url".equals(endpointForm)) {
            builder.addEndpoint("https://" + node.getHost() + ":" + node.getPort());
        } else {
            builder.addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), true);
        }
        if (endpointForm.startsWith("unpooled")) {
            builder.enableConnectionPool(false);
        }
        if (endpointForm.endsWith("cipher-suites")) {
            builder.setSSLCipherSuites(cipherSuites);
        }
        if ("sni".equals(endpointForm)) {
            builder.sslSocketSNI(node.getHost());
        }
        // A retry opens another TLS connection, which fails the test anyway: no retries, so that a failure takes
        // one timeout, not one for each retry.
        return builder.setUsername(ClickHouseServerForTest.getUsername())
                .setPassword(ClickHouseServerForTest.getPassword())
                .setConnectTimeout(TLS_CONNECT_TIMEOUT_MS)
                .setSocketTimeout(TLS_SOCKET_TIMEOUT_MS)
                .setMaxRetries(0);
    }

    /**
     * The CA certificates of the {@code ca-certificate} case: the CAs of the JDK default trust store except one, and,
     * last, a CA made for this run, whose key the test does not keep, so that no trust store has it. The CA that is
     * left out has neither the name nor the issuer of a certificate of the chain of the endpoint (the JDK also trusts
     * a cross-signed copy of a root that it has): a handshake of a socket of the JDK with each address of the host
     * reads the chains before the case. So the option trusts the endpoint also when a backend has a chain from
     * another CA, and a client that ignores the option, or adds the JDK default trust store to it, trusts another
     * set. With a trust store that has only the CAs of the chain, no CA is left out.
     */
    private List<X509Certificate> caOptionCertificates(long deadline) throws Exception {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, null, null);
        Set<Object> names = new HashSet<>();
        String failure = null;
        InetAddress[] addresses = new InetAddress[0];
        try {
            addresses = InetAddress.getAllByName(node.getHost());
        } catch (IOException e) {
            // The message of the exception names the host.
            failure = e.getClass().getName();
        }
        for (InetAddress address : addresses) {
            try (Socket plain = new Socket()) {
                String handshake = withTimeLimit(deadline, IOException.class, plain, () -> {
                    plain.connect(new InetSocketAddress(address, node.getPort()), (int) TLS_CONNECT_TIMEOUT_MS);
                    plain.setSoTimeout((int) TLS_CONNECT_TIMEOUT_MS);
                    // Layered with the host name, so that the socket sends it as the server name.
                    try (SSLSocket socket = (SSLSocket) context.getSocketFactory()
                            .createSocket(plain, node.getHost(), node.getPort(), true)) {
                        socket.startHandshake();
                        for (Certificate certificate : socket.getSession().getPeerCertificates()) {
                            names.add(((X509Certificate) certificate).getSubjectX500Principal());
                            names.add(((X509Certificate) certificate).getIssuerX500Principal());
                        }
                    }
                    return null;
                });
                failure = handshake != null ? handshake : failure;
            }
        }
        if (names.isEmpty()) {
            fail("A socket of the JDK did not complete the TLS handshake that reads the certificate chain for the CA"
                    + " certificate option: " + failure);
        }
        List<X509Certificate> certificates = new ArrayList<>();
        boolean leftOut = false;
        boolean chainCa = false;
        for (X509Certificate ca : new CountingTrustManager().getAcceptedIssuers()) {
            boolean named = names.contains(ca.getSubjectX500Principal());
            chainCa |= named;
            if (!named && !leftOut) {
                leftOut = true;
                continue;
            }
            certificates.add(ca);
        }
        Assert.assertTrue(chainCa, "No CA of the JDK trust store has the name or the issuer of a certificate of the"
                + " chain of the endpoint");
        KeyPair key = generateRsaKeyPair();
        X500Name name = new X500Name("CN=ClickHouse TLS test CA " + UUID.randomUUID());
        certificates.add(generateCertificate(name, name, key.getPublic(), key.getPrivate(), key.getPublic(), true,
                null));
        return certificates;
    }

    /**
     * The client of the {@code ca-certificate} case with only the CA that the test made for this run, which did not
     * issue the certificate of the endpoint, with {@link TlsObserver} installed: its query must fail, the trust manager
     * of the SSL context that it builds must reject each server certificate that it checks (at least one), and no
     * handshake may complete. Each TLS connection of that client must reach the check of the server certificate, and
     * it may make no SSL engine. A client that also trusts the JDK default trust store when the CA option does not
     * trust the server passes the other checks of the case, and so does a client that tries again with a connection
     * that ends before the certificate. The client tries each address of the host and reports only the error of the
     * last one, so the test does not read the result from the exception.
     */
    private void checkCaOptionRejects(X509Certificate runCa, String connection, long deadline) throws Exception {
        String causes;
        int trustManagers = 0;
        int checks = 0;
        int rejections = 0;
        int connected = 0;
        int completed = 0;
        int engines = 0;
        Map<String, Object> settingsBefore = jvmTlsSettings();
        Set<String> changedByClient = new LinkedHashSet<>();
        try (TlsObserver observer = new TlsObserver(null)) {
            // Also while the observer is installed: its close() restores the default SSL context and its cache.
            Map<String, Object> clientBefore = jvmTlsSettings();
            try (Client client = tlsClientBuilder("ca-certificate", null).setRootCertificate(toPem(runCa)).build()) {
                causes = withTimeLimit(deadline, Exception.class, () -> observer.closeClient(client, null), () -> {
                    client.queryAll("SELECT 1");
                    return null;
                });
                changedByClient.addAll(changedSettings(clientBefore, jvmTlsSettings()));
            } catch (Exception e) {
                causes = causeClasses(e);
            }
            changedByClient.addAll(changedSettings(clientBefore, jvmTlsSettings()));
            for (ObservingContextSpi context : observer.contexts) {
                for (TrustCounts counts : context.trust) {
                    trustManagers++;
                    checks += counts.serverChecks.get();
                    rejections += counts.rejections.get();
                }
            }
            for (ObservingContextSpi context : observer.allContexts(null)) {
                for (SSLSocket socket : context.sockets) {
                    if (socket.isConnected()) {
                        connected++;
                        completed += completedSession(socket) != null ? 1 : 0;
                    }
                }
                engines += context.engines.get();
            }
        }
        List<String> changed = changedSettings(settingsBefore, jvmTlsSettings());
        String client = "with only a CA that did not issue the server certificate, after the case with " + connection;
        Assert.assertTrue(changedByClient.isEmpty(), "JVM-wide TLS settings that changed while a client " + client
                + " ran: " + changedByClient);
        Assert.assertTrue(changed.isEmpty(), "JVM-wide TLS settings that changed with a client " + client + ": "
                + changed);
        Assert.assertTrue(causes != null, "The query of a client " + client + " worked");
        Assert.assertFalse(causes.startsWith(TLS_TIME_LIMIT_ENDED), "The query of a client " + client + ": " + causes);
        assertEquals(completed, 0, "TLS handshakes that completed for a client " + client + " (" + causes + ")");
        assertEquals(engines, 0, "SSL engines that a client built " + client);
        Assert.assertTrue(connected > 0 && connected <= checks, "A client " + client + " made " + connected
                + " TLS connections, and its trust manager checked " + checks + " server certificates: each connection"
                + " must reach the check (" + causes + ")");
        assertEquals(trustManagers, 1, "Trust managers of the SSL context that a client built " + client + " ("
                + causes + ")");
        Assert.assertTrue(checks > 0 && rejections == checks, "The trust manager of a client " + client + " rejected "
                + rejections + " of the " + checks + " server certificates that it checked, expected all and at least"
                + " one (" + causes + ")");
    }

    /**
     * The named groups that a socket of a new SSL context of this JDK offers, or {@code null} before Java 20.
     * {@code SSLParameters.getNamedGroups()} is a Java 20 API, called by reflection because the module builds for
     * Java 8.
     */
    private static String[] jdkNamedGroups() throws Exception {
        try (SSLSocket socket = jdkSocket()) {
            return namedGroups(socket);
        }
    }

    /** An unconnected socket of a new SSL context of this JDK. */
    private static SSLSocket jdkSocket() throws Exception {
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, null, null);
        return (SSLSocket) context.getSocketFactory().createSocket();
    }

    /**
     * The values of {@link #JVM_TLS_SECURITY_PROPERTIES} and of the system properties with a prefix of
     * {@link #JVM_TLS_SYSTEM_PROPERTY_PREFIXES}; the order of the security providers; the default SSL context and its
     * session cache; and the default host name verifier and SSL socket factory of {@code HttpsURLConnection}. Objects
     * are compared by identity: they keep Object.equals.
     */
    private static Map<String, Object> jvmTlsSettings() {
        Map<String, Object> settings = new TreeMap<>();
        for (String name : JVM_TLS_SECURITY_PROPERTIES) {
            settings.put("security property " + name, Security.getProperty(name));
        }
        for (String name : System.getProperties().stringPropertyNames()) {
            for (String prefix : JVM_TLS_SYSTEM_PROPERTY_PREFIXES) {
                if (name.startsWith(prefix)) {
                    settings.put("system property " + name, System.getProperty(name));
                    break;
                }
            }
        }
        settings.put("HttpsURLConnection default host name verifier", HttpsURLConnection.getDefaultHostnameVerifier());
        settings.put("HttpsURLConnection default SSL socket factory", HttpsURLConnection.getDefaultSSLSocketFactory());
        List<String> providers = new ArrayList<>();
        for (Provider provider : Security.getProviders()) {
            providers.add(provider.getName());
        }
        settings.put("security providers", providers);
        SSLContext defaultContext;
        try {
            defaultContext = SSLContext.getDefault();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        settings.put("default SSL context", defaultContext);
        putSessionCache(settings, "default SSL context", defaultContext);
        return settings;
    }

    /** {@code settings} with no BouncyCastle provider in the order of the security providers. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> withoutBouncyCastle(Map<String, Object> settings) {
        Map<String, Object> copy = new TreeMap<>(settings);
        List<String> providers = new ArrayList<>((List<String>) settings.get("security providers"));
        providers.remove(BouncyCastleProvider.PROVIDER_NAME);
        copy.put("security providers", providers);
        return copy;
    }

    /** The cache size and the timeout of the client and the server session contexts of {@code context}. */
    private static void putSessionCache(Map<String, Object> settings, String name, SSLContext context) {
        SSLSessionContext client = context.getClientSessionContext();
        SSLSessionContext server = context.getServerSessionContext();
        settings.put(name + " client session cache size", client.getSessionCacheSize());
        settings.put(name + " client session timeout", client.getSessionTimeout());
        settings.put(name + " server session cache size", server.getSessionCacheSize());
        settings.put(name + " server session timeout", server.getSessionTimeout());
    }

    /**
     * The TLS configuration that the test gives the client: the array of the cipher-suite option, and for the
     * {@code user-context} cases the number of initializations of the test's SSL context (its key managers, trust
     * managers and random source) and its session cache. The client must not change them.
     */
    private static Map<String, Object> testTlsConfiguration(String[] suitesOption, SSLContext context,
            ObservingContextSpi spi) {
        Map<String, Object> configuration = new TreeMap<>();
        configuration.put("cipher-suite option", new ArrayList<>(Arrays.asList(suitesOption)));
        if (context != null) {
            configuration.put("initializations of the SSL context", spi.inits.get());
            putSessionCache(configuration, "SSL context", context);
        }
        return configuration;
    }

    /** The names of the settings that differ between {@code before} and {@code after}, also one in only one of them. */
    private static List<String> changedSettings(Map<String, Object> before, Map<String, Object> after) {
        Set<String> names = new LinkedHashSet<>(before.keySet());
        names.addAll(after.keySet());
        List<String> changed = new ArrayList<>();
        for (String name : names) {
            if (before.containsKey(name) != after.containsKey(name)
                    || !Objects.equals(before.get(name), after.get(name))) {
                changed.add(name);
            }
        }
        return changed;
    }

    private static String constraintsClass(SSLSocket socket) {
        Object constraints = socket.getSSLParameters().getAlgorithmConstraints();
        return constraints == null ? "none" : constraints.getClass().getName();
    }

    private static String[] namedGroups(SSLSocket socket) {
        return sslParameter(socket, "getNamedGroups");
    }

    /**
     * The value of an {@code SSLParameters} getter of the socket that returns a {@code String[]}, or {@code null} when
     * this JDK does not have the getter: {@code getNamedGroups} and {@code getSignatureSchemes} are Java 20 and 19
     * APIs, {@code getApplicationProtocols} is not in the Java 8 API that the module builds for.
     */
    private static String[] sslParameter(SSLSocket socket, String getter) {
        try {
            return (String[]) SSLParameters.class.getMethod(getter).invoke(socket.getSSLParameters());
        } catch (NoSuchMethodException e) {
            return null;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean containsGroup(String[] groups, String group) {
        for (String g : groups) {
            if (group.equalsIgnoreCase(g)) {
                return true;
            }
        }
        return false;
    }

    /** The first hybrid (ML-KEM) group of {@code groups}, or {@code null}. */
    private static String hybridGroup(String[] groups) {
        for (String g : groups) {
            if (g.toUpperCase(Locale.ROOT).contains("MLKEM")) {
                return g;
            }
        }
        return null;
    }

    /**
     * The hybrid support of this JDK from {@link #HYBRID_KEX_DEFAULT_SINCE}: {@code yes}, or {@code no:<reason>}, for
     * example {@code no:jdk<27}. Fails when the default named groups of the JDK ({@code jdkGroups}, Java 20 and later)
     * do not match it: no X25519MLKEM768 on a JDK with hybrid support, or a hybrid group on a JDK without it. Also
     * fails when they do not contain X25519, an empty list too. Before Java 20 there is no API for the default named
     * groups, so only the table applies, and the reason ends with {@code ,unchecked}.
     */
    private static String hybridKexSupport(String[] jdkGroups) {
        int[] version = javaVersion();
        Integer since = HYBRID_KEX_DEFAULT_SINCE.get(version[0]);
        boolean expected = since != null ? version[1] >= since : version[0] > HYBRID_KEX_DEFAULT_SINCE.lastKey();
        String reason = since != null ? "jdk" + version[0] + "-update<" + since
                : "jdk<" + HYBRID_KEX_DEFAULT_SINCE.lastKey();
        if (jdkGroups == null) {
            if (version[0] >= 20) {
                fail("No default named groups on JDK " + System.getProperty("java.version"));
            }
            return expected ? "yes" : "no:" + reason + ",unchecked";
        }
        // An empty list, or one without the classical fallback, would let a JDK without hybrid support pass unchecked.
        if (!containsGroup(jdkGroups, CLASSICAL_KEX_GROUP)) {
            fail("The default named groups of JDK " + System.getProperty("java.version") + " do not contain "
                    + CLASSICAL_KEX_GROUP + " (" + jdkGroups.length + " groups)");
        }
        String hybrid = hybridGroup(jdkGroups);
        if (expected && !containsGroup(jdkGroups, HYBRID_KEX_GROUP) || !expected && hybrid != null) {
            fail("The default named groups of JDK " + System.getProperty("java.version")
                    + (expected ? " do not contain " + HYBRID_KEX_GROUP : " contain " + hybrid)
                    + ", but HYBRID_KEX_DEFAULT_SINCE expects " + (expected ? "it" : "no hybrid group")
                    + ": add or change the entry of this JDK, or remove the JVM setting that changes the default"
                    + " named groups");
        }
        return expected ? "yes" : "no:" + reason;
    }

    /**
     * The fields of the PQ-TLS log line after {@code group}. {@code strict=1}: the hybrid check is always on.
     * {@code case}: the endpoint form, or {@code hybrid-only}, so that the Cloud job can count the lines of each case.
     */
    private String tlsLogFields(String hybridSupport, String testCase) throws Exception {
        String cloud = cloudLocation(getServer(ClickHouseProtocol.HTTP).getHost());
        return " hybrid_support=" + hybridSupport
                + " stack=JDK " + System.getProperty("java.version") + " "
                + SSLContext.getInstance("TLS").getProvider().getName()
                + " cloud=" + cloud
                + " strict=1"
                + " case=" + testCase;
    }

    /**
     * Builds a client and runs two queries with {@link TlsObserver} installed: the first with {@code Connection: close},
     * after which the test invalidates the TLS session, so that the second query makes a new connection with a full
     * handshake. Logs one PQ-TLS line for each TLS connection ({@code tls=none} when its handshake did not complete),
     * and then checks: the queries worked; the client created one SSL context (none for the {@code user-context}
     * cases) and no SSL engine; in the {@code user-context} cases, the trust manager of the test's context checked the
     * server certificate of each connection; the JVM-wide TLS settings and the TLS configuration that the test gave
     * the client ({@link #testTlsConfiguration}) did not change (read before the builder, after the queries and after
     * close); the JDK has default named groups (Java 20 and later) with x25519, and the hybrid
     * support table matches them; exactly two TLS connections (a socket that never connected does not count), through
     * the client's context, and their handshakes completed; for each of them: TLS 1.3; the algorithm constraints, the
     * enabled TLS versions, the cipher suites in their order, the server name, the ALPN protocols and the signature
     * schemes of the socket; the offered named groups (Java 20 and later): without
     * {@code onlyGroup}, the JDK default, X25519, and X25519MLKEM768 on a JDK with hybrid support or no hybrid group
     * on another JDK; with it, only that group; for the {@code user-context} cases, the list of the test's context.
     * So a client that changes a list fails. A failure gives only the exception types, because their messages can
     * contain the host name.
     */
    private void tlsHandshake(String endpointForm, String onlyGroup) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TLS_TIME_LIMIT_MS);
        String[] jdkGroups = jdkNamedGroups();
        // HttpClient enables the cipher suites of the JDK without the weak ones, in the order of the JDK. The
        // cipher-suite option selects another socket factory of the client.
        String[] expectedSuites;
        try (SSLSocket jdk = jdkSocket()) {
            expectedSuites = TlsCiphers.excludeWeak(jdk.getEnabledCipherSuites());
        }
        boolean userContext = endpointForm.startsWith("user-context");
        // The sockets of the test's SSL context enable that list without one TLS 1.2 suite, so that a client that
        // enables its own default list on them fails. The cipher-suite option replaces it.
        String[] userContextSuites = userContext
                ? withoutOneTls12Suite(new ArrayList<>(Arrays.asList(expectedSuites))).toArray(new String[0]) : null;
        if (endpointForm.endsWith("cipher-suites")) {
            // The option gets that list in the reverse order and without one suite of each TLS version (see
            // withoutOneTls12Suite; its first TLS 1.3 suite when it has another one), so that a client that ignores the
            // option, adds suites to it or removes suites from it fails. An empty option would mean the default
            // suites.
            List<String> option = new ArrayList<>(Arrays.asList(expectedSuites));
            Collections.reverse(option);
            option = withoutOneTls12Suite(option);
            List<String> tls13 = new ArrayList<>();
            for (String suite : option) {
                if (!suite.contains("_WITH_") && !suite.endsWith("_SCSV")) {
                    tls13.add(suite);
                }
            }
            if (tls13.size() > 1) {
                option.remove(tls13.get(0));
            }
            expectedSuites = option.toArray(new String[0]);
        } else if (userContext) {
            expectedSuites = userContextSuites;
        }
        String[] expectedGroups = onlyGroup == null ? null : new String[]{onlyGroup};
        if (userContext && jdkGroups != null) {
            // Lists in another order than the JDK default, and not sorted: a client that resets or sorts the list
            // fails. user-context is classical (a client that adds the hybrid group fails), user-context-hybrid has
            // the hybrid group (a client that removes it fails; a JDK without hybrid support does not offer it).
            // Before Java 20 the test cannot set a list: the cases then check the rest.
            boolean hybridList = "user-context-hybrid".equals(endpointForm);
            List<String> list = new ArrayList<>(Arrays.asList(hybridList
                    ? new String[]{"secp256r1", HYBRID_KEX_GROUP, CLASSICAL_KEX_GROUP}
                    : new String[]{"secp384r1", CLASSICAL_KEX_GROUP, "secp256r1"}));
            for (String group : hybridList ? NON_DEFAULT_HYBRID_GROUPS : NON_DEFAULT_CLASSICAL_GROUPS) {
                if (!containsGroup(jdkGroups, group)) {
                    list.add(1, group);
                    break;
                }
            }
            expectedGroups = list.toArray(new String[0]);
        }
        Set<String> caOption = null;
        String caOptionPem = null;
        X509Certificate runCa = null;
        if ("ca-certificate".equals(endpointForm)) {
            StringBuilder pem = new StringBuilder();
            caOption = new HashSet<>();
            for (X509Certificate certificate : caOptionCertificates(deadline)) {
                pem.append(toPem(certificate));
                caOption.add(Base64.getEncoder().encodeToString(certificate.getEncoded()));
                runCa = certificate;
            }
            caOptionPem = pem.toString();
        }
        String hybridSupport = hybridKexSupport(jdkGroups);
        String logFields = tlsLogFields(hybridSupport, onlyGroup != null ? HYBRID_ONLY_CASE : endpointForm);
        String connection = (onlyGroup != null ? "only " + onlyGroup + " offered"
                : "user-context-cipher-suites".equals(endpointForm)
                        ? "the SSL context of the test and the cipher-suite option"
                : userContext ? "the SSL context of the test"
                : "cipher-suites".equals(endpointForm) ? "the cipher-suite option"
                : "unpooled-cipher-suites".equals(endpointForm) ? "the cipher-suite option and no connection pool"
                : "sni".equals(endpointForm) ? "the server name option"
                : "ca-certificate".equals(endpointForm) ? "the CA certificate option" : "the default TLS settings")
                + " (" + logFields.trim() + ")";
        String queryFailure = null;
        List<SSLSocket> sockets = new ArrayList<>();
        List<String> changedSinceLoad = changedSettings(withoutBouncyCastle(JVM_TLS_SETTINGS_AT_LOAD),
                withoutBouncyCastle(jvmTlsSettings()));
        Assert.assertTrue(changedSinceLoad.isEmpty(), "JVM-wide TLS settings that changed in this JVM after the test"
                + " classes were loaded, before the case with " + connection + ": " + changedSinceLoad);
        // The observer stays installed until the client is closed, so that a second SSL context of the client also
        // counts, and the JVM-wide TLS settings are read before the builder is made, after the query, and after close.
        try (TlsObserver observer = new TlsObserver(userContext ? null : expectedGroups)) {
            Map<String, Object> settingsBefore = jvmTlsSettings();
            ObservingContextSpi userSpi = null;
            CountingTrustManager userTrust = null;
            SSLContext userSslContext = null;
            if (userContext) {
                userSpi = new ObservingContextSpi(observer, SSLContext.getInstance("TLS", observer.delegate),
                        expectedGroups, USER_CONTEXT_PROTOCOLS, userContextSuites);
                userSslContext = new SSLContext(userSpi, observer.delegate, "TLS") {
                };
                userTrust = new CountingTrustManager();
                userSslContext.init(null, new TrustManager[]{userTrust}, null);
                // Not the JDK defaults.
                userSslContext.getClientSessionContext().setSessionCacheSize(1001);
                userSslContext.getClientSessionContext().setSessionTimeout(3001);
                userSslContext.getServerSessionContext().setSessionCacheSize(1002);
                userSslContext.getServerSessionContext().setSessionTimeout(3002);
            }
            // A copy: the expected suites stay the test's own.
            String[] suitesOption = expectedSuites.clone();
            Map<String, Object> configurationBefore = testTlsConfiguration(suitesOption, userSslContext, userSpi);
            Client.Builder builder = tlsClientBuilder(endpointForm, suitesOption);
            if (userSslContext != null) {
                builder.setSSLContext(userSslContext);
            }
            if (caOptionPem != null) {
                builder.setRootCertificate(caOptionPem);
            }
            try (Client client = builder.build()) {
                // The first query closes its connection, and after each query the test invalidates the TLS sessions,
                // so that the second query makes a new connection with a full handshake, through the same context and
                // socket factory: a client that changes its TLS settings or the test's context after a handshake fails.
                for (int query = 1; query <= TLS_HANDSHAKE_QUERIES && queryFailure == null; query++) {
                    QuerySettings settings = new QuerySettings();
                    if (query < TLS_HANDSHAKE_QUERIES) {
                        settings.httpHeader(HttpHeaders.CONNECTION, "close");
                    }
                    ObservingContextSpi spi = userSpi;
                    AutoCloseable closer = () -> observer.closeClient(client, spi);
                    String failure = withTimeLimit(deadline, Exception.class, closer, () -> {
                        int rows = client.queryAll("SELECT 1", settings).size();
                        return rows == 1 ? null : rows + " rows in place of 1";
                    });
                    if (failure != null) {
                        queryFailure = failure + " (query " + query + " of " + TLS_HANDSHAKE_QUERIES + ")";
                    }
                    for (ObservingContextSpi context : observer.allContexts(userSpi)) {
                        for (SSLSocket socket : context.sockets) {
                            // No completed handshake: nothing to resume.
                            SSLSession session = completedSession(socket);
                            if (session != null) {
                                session.invalidate();
                            }
                        }
                    }
                }
                Map<String, Object> settingsAfterQuery = jvmTlsSettings();
                Map<String, Object> configurationAfterQuery =
                        testTlsConfiguration(suitesOption, userSslContext, userSpi);
                int failed = 0;
                int engines = 0;
                for (ObservingContextSpi context : observer.allContexts(userSpi)) {
                    for (SSLSocket socket : context.sockets) {
                        // A socket that never connected (for example one that the client only reads settings from)
                        // made no connection.
                        if (!socket.isConnected()) {
                            continue;
                        }
                        sockets.add(socket);
                        SSLSession session = completedSession(socket);
                        if (session == null) {
                            failed++;
                            LOGGER.info("PQ-TLS protocol=https tls=none group=unknown{}", logFields);
                            continue;
                        }
                        String protocol = session.getProtocol();
                        String[] offered = namedGroups(socket);
                        boolean onlyGroupKept = onlyGroup != null && offered != null
                                && Arrays.equals(offered, expectedGroups);
                        LOGGER.info("PQ-TLS protocol=https tls={} group={}{}", protocol,
                                onlyGroupKept ? onlyGroup : "unknown", logFields);
                    }
                    engines += context.engines.get();
                }
                List<String> changed = changedSettings(settingsBefore, settingsAfterQuery);
                Assert.assertTrue(changed.isEmpty(), "JVM-wide TLS settings that changed while the client ran with "
                        + connection + ": " + changed);
                changed = changedSettings(configurationBefore, configurationAfterQuery);
                Assert.assertTrue(changed.isEmpty(), "Parts of the TLS configuration of the test that the client"
                        + " changed while it ran with " + connection + ": " + changed);
                if (queryFailure != null) {
                    fail("Query failed with " + connection + ": " + queryFailure);
                }
                assertEquals(observer.contexts.size(), userContext ? 0 : 1,
                        "SSL contexts that the client created with " + connection);
                assertEquals(engines, 0, "SSL engines that the client created with " + connection);
                assertEquals(sockets.size(), TLS_HANDSHAKE_QUERIES, "TLS connections for " + TLS_HANDSHAKE_QUERIES
                        + " queries with " + connection + ", " + failed + " with a handshake that did not complete");
                assertEquals(failed, 0, "TLS handshakes that did not complete with " + connection);
                if (userTrust != null) {
                    assertEquals(userTrust.counts.serverChecks.get(), TLS_HANDSHAKE_QUERIES, "Server certificate"
                            + " checks of the trust manager of the SSL context of the test, one for each TLS"
                            + " connection, with " + connection);
                }
                if (caOption != null) {
                    // The certificates are compared by their encoding and not printed: CA names can contain dots.
                    List<TrustCounts> trust = observer.contexts.get(0).trust;
                    assertEquals(trust.size(), 1, "Trust managers of the SSL context that the client built with "
                            + connection);
                    Set<String> trusted = new HashSet<>();
                    for (X509Certificate certificate : trust.get(0).trustManager.getAcceptedIssuers()) {
                        trusted.add(Base64.getEncoder().encodeToString(certificate.getEncoded()));
                    }
                    Assert.assertTrue(trusted.equals(caOption), "The SSL context that the client built trusts "
                            + trusted.size() + " CAs, not exactly the " + caOption.size() + " CAs of the option, with "
                            + connection);
                    assertEquals(trust.get(0).serverChecks.get(), TLS_HANDSHAKE_QUERIES, "Server certificate checks"
                            + " of the trust manager of the SSL context that the client built, one for each TLS"
                            + " connection, with " + connection);
                }
                ObservingContextSpi expected = userContext ? userSpi : observer.contexts.get(0);
                int throughExpected = 0;
                for (SSLSocket socket : expected.sockets) {
                    throughExpected += socket.isConnected() ? 1 : 0;
                }
                assertEquals(throughExpected, TLS_HANDSHAKE_QUERIES, "TLS connections through the SSL context of the"
                        + " client with " + connection);
            }
            List<String> changed = changedSettings(settingsBefore, jvmTlsSettings());
            Assert.assertTrue(changed.isEmpty(), "JVM-wide TLS settings that changed after the client closed with "
                    + connection + ": " + changed);
            changed = changedSettings(configurationBefore, testTlsConfiguration(suitesOption, userSslContext, userSpi));
            Assert.assertTrue(changed.isEmpty(), "Parts of the TLS configuration of the test that the client"
                    + " changed after it closed with " + connection + ": " + changed);
        }
        if (runCa != null) {
            checkCaOptionRejects(runCa, connection, deadline);
        }
        // JSSE applies algorithm constraints when it builds the ClientHello, so they can remove an offered group that
        // getNamedGroups() still lists: the client's socket must have the constraints of a socket of a new SSL context.
        String jdkConstraints;
        String[] jdkProtocols;
        String[] jdkApplicationProtocols;
        String[] jdkSignatureSchemes;
        try (SSLSocket jdk = jdkSocket()) {
            jdkConstraints = constraintsClass(jdk);
            jdkProtocols = jdk.getEnabledProtocols();
            jdkApplicationProtocols = sslParameter(jdk, "getApplicationProtocols");
            jdkSignatureSchemes = sslParameter(jdk, "getSignatureSchemes");
        }
        // The server name is the one of an SSL engine of the JDK for the host of the endpoint (none for an IP address),
        // or the name of the server name option.
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        List<SNIServerName> expectedServerNames;
        if ("sni".equals(endpointForm)) {
            expectedServerNames = Collections.<SNIServerName>singletonList(new SNIHostName(node.getHost()));
        } else {
            SSLContext jdkContext = SSLContext.getInstance("TLS");
            jdkContext.init(null, null, null);
            expectedServerNames = serverNames(
                    jdkContext.createSSLEngine(node.getHost(), node.getPort()).getSSLParameters());
        }
        // HttpClient enables the TLS versions of the socket without the weak ones (SSL, TLS 1.0 and 1.1), so a JVM
        // limited to TLS 1.3 gives no TLS 1.2 either.
        String[] expectedProtocols = userContext ? USER_CONTEXT_PROTOCOLS : TLS.excludeWeak(jdkProtocols);
        for (int k = 0; k < sockets.size(); k++) {
            checkTlsSocket(sockets.get(k), connection + ", TLS connection " + (k + 1) + " of " + sockets.size(),
                    jdkConstraints, expectedProtocols, jdkApplicationProtocols, jdkSignatureSchemes, expectedSuites,
                    expectedServerNames, expectedGroups, jdkGroups, hybridSupport);
        }
    }

    /**
     * {@code suites} without its first TLS 1.2 suite, else without its last suite, when it has another suite.
     * TLS_EMPTY_RENEGOTIATION_INFO_SCSV is no suite.
     */
    private static List<String> withoutOneTls12Suite(List<String> suites) {
        int left = -1;
        int count = 0;
        for (int k = 0; k < suites.size(); k++) {
            if (!suites.get(k).endsWith("_SCSV")) {
                count++;
                if (left < 0 && suites.get(k).contains("_WITH_")) {
                    left = k;
                }
            }
        }
        for (int k = suites.size() - 1; left < 0 && k >= 0; k--) {
            if (!suites.get(k).endsWith("_SCSV")) {
                left = k;
            }
        }
        if (count > 1) {
            suites.remove(left);
        }
        return suites;
    }

    /** A query or a handshake of the TLS handshake tests: {@code null} when it worked, else its failure. */
    private interface TlsStep {
        String run() throws Exception;
    }

    /**
     * Runs {@code step} until {@code deadline} ({@code System.nanoTime()}): then it closes {@code resource} (a socket,
     * or the client with {@link TlsObserver#closeClient}), which ends its connections. Returns {@code null} when the
     * step worked before the deadline, else its failure: the types of an exception of class {@code failures} (their
     * messages can contain the host name), after {@link #TLS_TIME_LIMIT_ENDED} when the step ended at or after the
     * deadline. The step does not run when the deadline has passed. When the close that the limit started does not end
     * within {@link #TLS_CLOSE_WAIT_MS} after the step, the failure says so. Another exception fails the test.
     */
    private static String withTimeLimit(long deadline, Class<? extends Exception> failures, AutoCloseable resource,
            TlsStep step) throws Exception {
        if (System.nanoTime() - deadline >= 0) {
            // The steps before it in the case used all its time.
            return TLS_TIME_LIMIT_ENDED;
        }
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(task -> {
            // A close that does not end cannot keep the JVM alive.
            Thread thread = new Thread(task, "tls-test-time-limit");
            thread.setDaemon(true);
            return thread;
        });
        ScheduledFuture<?> limit = timer.schedule(() -> {
            resource.close();
            return null;
        }, Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        String failure = null;
        long ended;
        boolean closeEnded;
        try {
            failure = step.run();
        } catch (Exception e) {
            if (!failures.isInstance(e)) {
                throw e;
            }
            failure = causeClasses(e);
        } finally {
            ended = System.nanoTime();
            limit.cancel(false);
            timer.shutdown();
            closeEnded = timer.awaitTermination(TLS_CLOSE_WAIT_MS, TimeUnit.MILLISECONDS);
        }
        // The time decides. The limit closes the resource at the deadline, so an error before it keeps its own text.
        boolean limitFirst = ended - deadline >= 0;
        String result = limitFirst ? TLS_TIME_LIMIT_ENDED + (failure != null ? " (" + failure + ")" : "") : failure;
        if (!closeEnded) {
            result = (result != null ? result + "; " : "") + "the close at the time limit of the test did not end"
                    + " within " + TLS_CLOSE_WAIT_MS / 1000 + " s";
        }
        return result;
    }

    private static String causeClasses(Throwable throwable) {
        StringBuilder causes = new StringBuilder();
        for (Throwable t = throwable; t != null; t = t.getCause()) {
            causes.append(causes.length() == 0 ? "" : " <- ").append(t.getClass().getName());
        }
        return causes.toString();
    }

    /** The checks of {@link #tlsHandshake} for one socket of the client. */
    private void checkTlsSocket(SSLSocket socket, String connection, String jdkConstraints, String[] expectedProtocols,
            String[] jdkApplicationProtocols, String[] jdkSignatureSchemes, String[] expectedSuites,
            List<SNIServerName> expectedServerNames, String[] expectedGroups, String[] jdkGroups, String hybridSupport) {
        assertEquals(socket.getSession().getProtocol(), "TLSv1.3", "TLS version with " + connection);
        assertEquals(constraintsClass(socket), jdkConstraints,
                "Algorithm constraints of the client's socket with " + connection);
        assertEquals(socket.getEnabledProtocols(), expectedProtocols, "Enabled TLS versions of the client's socket,"
                + " compared with those of a socket of the JDK without the weak ones (for the SSL context of the test:"
                + " those of its sockets), with " + connection);
        // A server can accept only some cipher suites (for example only ECDSA suites, or one TLS 1.3 suite), and a
        // server that follows the order of the client selects by that order.
        assertEquals(socket.getEnabledCipherSuites(), expectedSuites, "Cipher suites of the client's socket, compared"
                + " with those of a socket of the JDK without the weak ones, in the same order (for the cipher-suite"
                + " option: the list of the option; else for the SSL context of the test: the list of its sockets),"
                + " with " + connection);
        // The server name, the ALPN protocols and the signature schemes change what a server selects too. The message
        // does not name the host.
        Assert.assertTrue(serverNames(socket.getSSLParameters()).equals(expectedServerNames),
                "The server name of the client's socket is not the one that a socket of the JDK sends for the host"
                        + " of the endpoint (for the server name option: that name) with " + connection);
        assertEquals(sslParameter(socket, "getApplicationProtocols"), jdkApplicationProtocols,
                "ALPN protocols of the client's socket, compared with a socket of the JDK, with " + connection);
        assertEquals(sslParameter(socket, "getSignatureSchemes"), jdkSignatureSchemes,
                "Signature schemes of the client's socket, compared with a socket of the JDK, with " + connection);
        String[] offered = namedGroups(socket);
        if (offered == null) {
            return;
        }
        if (expectedGroups == null) {
            assertEquals(offered, jdkGroups, "Named groups that the client offers, compared with the JDK default, with "
                    + connection);
            Assert.assertTrue(containsGroup(offered, CLASSICAL_KEX_GROUP),
                    "The client does not offer " + CLASSICAL_KEX_GROUP + " with " + connection);
            // On a JDK with hybrid support, a list without the hybrid group fails, also one that is set for the whole
            // JVM (jdk.tls.namedGroups), which the comparison with the JDK default does not see.
            if ("yes".equals(hybridSupport)) {
                Assert.assertTrue(containsGroup(offered, HYBRID_KEX_GROUP),
                        "The client does not offer " + HYBRID_KEX_GROUP + " with " + connection);
            }
        } else {
            assertEquals(offered, expectedGroups, "Named groups that the client offers with " + connection);
        }
    }

    private static List<SNIServerName> serverNames(SSLParameters parameters) {
        List<SNIServerName> names = parameters.getServerNames();
        return names == null ? Collections.<SNIServerName>emptyList() : names;
    }

    /**
     * The session of a connected client socket whose handshake completed, else {@code null}. It does not start a
     * handshake: {@code getSession()} starts one on a connected socket that has none, so it is called only when
     * {@code getApplicationProtocol()} (Java 9 and later, also 8u252 and later; by reflection) shows that the handshake
     * got that far.
     */
    private static SSLSession completedSession(SSLSocket socket) {
        if (!socket.isConnected()) {
            return null;
        }
        try {
            if (SSLSocket.class.getMethod("getApplicationProtocol").invoke(socket) == null) {
                return null;
            }
        } catch (NoSuchMethodException e) {
            // Before Java 9: getSession() only.
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
        SSLSession session = socket.getSession();
        // A socket whose handshake did not complete has the null session of JSSE (protocol NONE).
        return "NONE".equals(session.getProtocol()) ? null : session;
    }

    /**
     * A trust manager that delegates to another one and counts the checks of a server certificate. The trust manager
     * of the SSL context of the {@code user-context} cases delegates to the trust manager of the JDK default trust
     * store, so that a client that initializes that context again, without the trust manager of the application,
     * fails the test. {@link ObservingContextSpi} puts one around each trust manager of a context that it initializes.
     */
    private static final class CountingTrustManager extends X509ExtendedTrustManager {
        private final X509ExtendedTrustManager delegate;
        private final TrustCounts counts;

        CountingTrustManager(X509ExtendedTrustManager delegate) {
            this.delegate = delegate;
            this.counts = new TrustCounts(delegate);
        }

        CountingTrustManager() throws GeneralSecurityException {
            TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            factory.init((KeyStore) null);
            X509ExtendedTrustManager found = null;
            for (TrustManager manager : factory.getTrustManagers()) {
                if (manager instanceof X509ExtendedTrustManager) {
                    found = (X509ExtendedTrustManager) manager;
                    break;
                }
            }
            if (found == null) {
                throw new IllegalStateException("No X509ExtendedTrustManager in the JDK default trust managers");
            }
            delegate = found;
            counts = new TrustCounts(found);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            delegate.checkClientTrusted(chain, authType);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            delegate.checkClientTrusted(chain, authType, socket);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            delegate.checkClientTrusted(chain, authType, engine);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            counts.serverCheck(() -> delegate.checkServerTrusted(chain, authType));
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            counts.serverCheck(() -> delegate.checkServerTrusted(chain, authType, socket));
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            counts.serverCheck(() -> delegate.checkServerTrusted(chain, authType, engine));
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return delegate.getAcceptedIssuers();
        }
    }

    /** The checks of a server certificate by a trust manager that the test wraps, and the checks that it rejected. */
    private static final class TrustCounts {
        private final X509TrustManager trustManager;
        private final AtomicInteger serverChecks = new AtomicInteger();
        private final AtomicInteger rejections = new AtomicInteger();

        TrustCounts(X509TrustManager trustManager) {
            this.trustManager = trustManager;
        }

        void serverCheck(ServerCheck check) throws CertificateException {
            serverChecks.incrementAndGet();
            try {
                check.run();
            } catch (CertificateException e) {
                rejections.incrementAndGet();
                throw e;
            }
        }
    }

    private interface ServerCheck {
        void run() throws CertificateException;
    }

    /**
     * Counts the server certificate checks of a trust manager that is not an {@code X509ExtendedTrustManager}. It is
     * not one either, so that JSSE puts its own wrapper around it as around the trust manager of the client.
     */
    private static final class PlainCountingTrustManager implements X509TrustManager {
        private final X509TrustManager delegate;
        private final TrustCounts counts;

        PlainCountingTrustManager(X509TrustManager delegate) {
            this.delegate = delegate;
            this.counts = new TrustCounts(delegate);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            delegate.checkClientTrusted(chain, authType);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            counts.serverCheck(() -> delegate.checkServerTrusted(chain, authType));
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return delegate.getAcceptedIssuers();
        }
    }

    /**
     * A security provider that is first in the provider list while the test builds a client, runs its query and
     * closes the client, so that each {@code SSLContext.getInstance} of the client (for every SSL context name and
     * alias of the JDK provider) gives an {@link ObservingContextSpi}: the client's own SSL context, built from the
     * client's configuration, that keeps the client sockets. For the same time, the default SSL context of the JVM
     * ({@code SSLContext.getDefault()}) is a wrapper that keeps its sockets too, and the session cache of the default
     * SSL context has values that are not the JDK defaults. The contexts delegate to the provider that the JVM uses
     * without this one.
     */
    private static final class TlsObserver extends Provider implements AutoCloseable {
        private static final String NAME = "ClickHouseTestTlsObserver";
        /** Aliases that the JDK provider resolves itself, in addition to the names of its services. */
        private static final String[] ALIASES = {"TLS", "TLSv1", "TLSv1.1", "TLSv1.2", "TLSv1.3", "SSL", "SSLv3"};
        private final Provider delegate;
        /** Set by {@link #closeClient}: then each context of this observer closes each new socket at once. */
        private volatile boolean closed;
        private final SSLContext previousDefault;
        private final int[] previousCache;
        private final ObservingContextSpi defaultContext;
        private final List<ObservingContextSpi> contexts = new CopyOnWriteArrayList<>();

        @SuppressWarnings("deprecation")
        TlsObserver(String[] groups) throws NoSuchAlgorithmException {
            super(NAME, 1.0, "Keeps the client sockets of a TLS handshake test");
            delegate = SSLContext.getInstance("TLS").getProvider();
            Set<String> protocols = new LinkedHashSet<>(Arrays.asList(ALIASES));
            for (Service service : delegate.getServices()) {
                if ("SSLContext".equals(service.getType())) {
                    protocols.add(service.getAlgorithm());
                }
            }
            for (String protocol : protocols) {
                try {
                    SSLContext.getInstance(protocol, delegate);
                } catch (NoSuchAlgorithmException e) {
                    continue;
                }
                putService(new Service(this, "SSLContext", protocol, ObservingContextSpi.class.getName(), null, null) {
                    @Override
                    public Object newInstance(Object constructorParameter) throws NoSuchAlgorithmException {
                        ObservingContextSpi spi = new ObservingContextSpi(TlsObserver.this,
                                SSLContext.getInstance(protocol, delegate), groups);
                        contexts.add(spi);
                        return spi;
                    }
                });
            }
            previousDefault = SSLContext.getDefault();
            previousCache = new int[]{previousDefault.getClientSessionContext().getSessionCacheSize(),
                    previousDefault.getClientSessionContext().getSessionTimeout(),
                    previousDefault.getServerSessionContext().getSessionCacheSize(),
                    previousDefault.getServerSessionContext().getSessionTimeout()};
            try {
                // Not the JDK defaults.
                setSessionCache(previousDefault, new int[]{1003, 3003, 1004, 3004});
                defaultContext = new ObservingContextSpi(this, previousDefault, groups);
                SSLContext.setDefault(new SSLContext(defaultContext, previousDefault.getProvider(),
                        previousDefault.getProtocol()) {
                });
                if (Security.insertProviderAt(this, 1) == -1) {
                    throw new IllegalStateException("The provider " + NAME + " is installed already");
                }
            } catch (RuntimeException | Error e) {
                // A constructor that fails gets no close() from try-with-resources.
                SSLContext.setDefault(previousDefault);
                setSessionCache(previousDefault, previousCache);
                throw e;
            }
        }

        /** The SSL contexts that the client created, the default SSL context, and {@code userSpi} when not null. */
        List<ObservingContextSpi> allContexts(ObservingContextSpi userSpi) {
            List<ObservingContextSpi> all = new ArrayList<>(contexts);
            all.add(defaultContext);
            if (userSpi != null) {
                all.add(userSpi);
            }
            return all;
        }

        /**
         * Closes the client and, first, the TCP sockets under the TLS sockets of {@link #allContexts}: that ends a
         * read that waits for the server at once. After this, each context of this observer, also one that the client
         * makes later, closes each new socket at once. A client without a connection pool holds a lock while it
         * connects, also when it tries the next address of the host, and {@code Client.close()} waits for that lock.
         */
        void closeClient(Client client, ObservingContextSpi userSpi) {
            closed = true;
            try {
                for (ObservingContextSpi context : allContexts(userSpi)) {
                    for (Socket socket : context.tcpSockets) {
                        try {
                            socket.close();
                        } catch (IOException e) {
                            // The next sockets are closed too.
                        }
                    }
                }
            } finally {
                client.close();
            }
        }

        @Override
        public void close() {
            Security.removeProvider(NAME);
            SSLContext.setDefault(previousDefault);
            setSessionCache(previousDefault, previousCache);
        }

        private static void setSessionCache(SSLContext context, int[] values) {
            context.getClientSessionContext().setSessionCacheSize(values[0]);
            context.getClientSessionContext().setSessionTimeout(values[1]);
            context.getServerSessionContext().setSessionCacheSize(values[2]);
            context.getServerSessionContext().setSessionTimeout(values[3]);
        }
    }

    /**
     * An SSL context that delegates to {@code delegate}, except that its client sockets come from a factory that
     * keeps them, and that it counts the SSL engines that it creates. With {@code groups}, each socket offers only
     * those key exchange groups ({@code SSLParameters.setNamedGroups}, Java 20+); with {@code protocols} and
     * {@code cipherSuites}, each socket enables only those TLS versions and cipher suites.
     */
    private static final class ObservingContextSpi extends SSLContextSpi {
        private final SSLContext delegate;
        private final String[] groups;
        private final String[] protocols;
        private final String[] cipherSuites;
        private final List<SSLSocket> sockets = new CopyOnWriteArrayList<>();
        /** The TCP sockets under the sockets of {@link #sockets} that the factory layered TLS on. */
        private final List<Socket> tcpSockets = new CopyOnWriteArrayList<>();
        private final AtomicInteger engines = new AtomicInteger();
        private final AtomicInteger inits = new AtomicInteger();
        /**
         * The counts of the trust managers that the context got, each in a {@link CountingTrustManager} or a
         * {@link PlainCountingTrustManager}.
         */
        private final List<TrustCounts> trust = new CopyOnWriteArrayList<>();

        private final TlsObserver observer;

        ObservingContextSpi(TlsObserver observer, SSLContext delegate, String[] groups) {
            this(observer, delegate, groups, null, null);
        }

        ObservingContextSpi(TlsObserver observer, SSLContext delegate, String[] groups, String[] protocols,
                String[] cipherSuites) {
            this.observer = observer;
            this.delegate = delegate;
            this.groups = groups;
            this.protocols = protocols;
            this.cipherSuites = cipherSuites;
        }

        @Override
        protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom random)
                throws KeyManagementException {
            inits.incrementAndGet();
            TrustManager[] counted = tm == null ? null : tm.clone();
            for (int k = 0; counted != null && k < counted.length; k++) {
                if (counted[k] instanceof X509ExtendedTrustManager) {
                    CountingTrustManager counting = new CountingTrustManager((X509ExtendedTrustManager) counted[k]);
                    trust.add(counting.counts);
                    counted[k] = counting;
                } else if (counted[k] instanceof X509TrustManager) {
                    PlainCountingTrustManager counting = new PlainCountingTrustManager((X509TrustManager) counted[k]);
                    trust.add(counting.counts);
                    counted[k] = counting;
                }
            }
            delegate.init(km, counted, random);
        }

        @Override
        protected SSLSocketFactory engineGetSocketFactory() {
            return new ObservingSocketFactory(this, delegate.getSocketFactory());
        }

        @Override
        protected SSLServerSocketFactory engineGetServerSocketFactory() {
            return delegate.getServerSocketFactory();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine() {
            engines.incrementAndGet();
            return delegate.createSSLEngine();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine(String host, int port) {
            engines.incrementAndGet();
            return delegate.createSSLEngine(host, port);
        }

        @Override
        protected SSLSessionContext engineGetServerSessionContext() {
            return delegate.getServerSessionContext();
        }

        @Override
        protected SSLSessionContext engineGetClientSessionContext() {
            return delegate.getClientSessionContext();
        }

        @Override
        protected SSLParameters engineGetDefaultSSLParameters() {
            return delegate.getDefaultSSLParameters();
        }

        @Override
        protected SSLParameters engineGetSupportedSSLParameters() {
            return delegate.getSupportedSSLParameters();
        }

        private Socket observe(Socket socket) throws IOException {
            SSLSocket sslSocket = (SSLSocket) socket;
            if (observer.closed) {
                sslSocket.close();
                throw new IOException("The time limit of the test closed the client");
            }
            if (protocols != null) {
                sslSocket.setEnabledProtocols(protocols.clone());
            }
            if (cipherSuites != null) {
                sslSocket.setEnabledCipherSuites(cipherSuites.clone());
            }
            if (groups != null) {
                SSLParameters parameters = sslSocket.getSSLParameters();
                try {
                    SSLParameters.class.getMethod("setNamedGroups", String[].class)
                            .invoke(parameters, (Object) groups.clone());
                } catch (ReflectiveOperationException e) {
                    throw new IOException("Cannot limit the named groups", e);
                }
                sslSocket.setSSLParameters(parameters);
            }
            sockets.add(sslSocket);
            return sslSocket;
        }
    }

    /** Delegates to a socket factory and gives each socket that it creates to {@link ObservingContextSpi#observe}. */
    private static final class ObservingSocketFactory extends SSLSocketFactory {
        private final ObservingContextSpi context;
        private final SSLSocketFactory factory;

        ObservingSocketFactory(ObservingContextSpi context, SSLSocketFactory factory) {
            this.context = context;
            this.factory = factory;
        }

        @Override
        public String[] getDefaultCipherSuites() {
            return factory.getDefaultCipherSuites();
        }

        @Override
        public String[] getSupportedCipherSuites() {
            return factory.getSupportedCipherSuites();
        }

        @Override
        public Socket createSocket() throws IOException {
            return context.observe(factory.createSocket());
        }

        @Override
        public Socket createSocket(Socket s, String host, int port, boolean autoClose) throws IOException {
            context.tcpSockets.add(s);
            return context.observe(factory.createSocket(s, host, port, autoClose));
        }

        @Override
        public Socket createSocket(Socket s, InputStream consumed, boolean autoClose) throws IOException {
            context.tcpSockets.add(s);
            return context.observe(factory.createSocket(s, consumed, autoClose));
        }

        @Override
        public Socket createSocket(String host, int port) throws IOException {
            return context.observe(factory.createSocket(host, port));
        }

        @Override
        public Socket createSocket(String host, int port, InetAddress localHost, int localPort) throws IOException {
            return context.observe(factory.createSocket(host, port, localHost, localPort));
        }

        @Override
        public Socket createSocket(InetAddress host, int port) throws IOException {
            return context.observe(factory.createSocket(host, port));
        }

        @Override
        public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort)
                throws IOException {
            return context.observe(factory.createSocket(address, port, localAddress, localPort));
        }
    }

    @Test(groups = {"integration"})
    public void testEndpointUrlPathIsPreserved() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort()
                .notifier(new Slf4jNotifier(true)));
        mockServer.start();
        int serverPort = mockServer.port();

        try {
            // Setup stubs for two virtual ClickHouse instances behind a reverse proxy
            mockServer.addStubMapping(WireMock.post(WireMock.urlPathEqualTo("/sales/db"))
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"100\", \"read_rows\": \"10\"}")).build());

            mockServer.addStubMapping(WireMock.post(WireMock.urlPathEqualTo("/billing/db"))
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"200\", \"read_rows\": \"20\"}")).build());

            // Test sales virtual instance
            try (Client salesClient = new Client.Builder()
                    .addEndpoint("http://localhost:" + serverPort + "/sales/db")
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .compressServerResponse(false)
                    .build()) {

                try (QueryResponse response = salesClient.query("SELECT 1").get(10, TimeUnit.SECONDS)) {
                    Assert.assertEquals(response.getReadBytes(), 100);
                }
            }

            // Test billing virtual instance - also verify query parameters in URL are ignored
            try (Client billingClient = new Client.Builder()
                    .addEndpoint("http://localhost:" + serverPort + "/billing/db?ignored_param=value")
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .compressServerResponse(false)
                    .build()) {

                try (QueryResponse response = billingClient.query("SELECT 1").get(10, TimeUnit.SECONDS)) {
                    Assert.assertEquals(response.getReadBytes(), 200);
                }

                // Verify that ignored_param is not in the request URL
                mockServer.verify(WireMock.postRequestedFor(WireMock.urlPathEqualTo("/billing/db"))
                        .withoutQueryParam("ignored_param"));
            }

            // Verify requests were made to the correct paths
            mockServer.verify(WireMock.postRequestedFor(WireMock.urlPathEqualTo("/sales/db")));
            mockServer.verify(WireMock.postRequestedFor(WireMock.urlPathEqualTo("/billing/db")));

        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"})
    public void testMultiPartRequest() {
        final Map<String, Object> params = new HashMap<>();
        params.put("database_name", "system");
        params.put("table_names",
                DataTypeConverter.INSTANCE.arrayToString(Arrays.asList("COLLATIONS", "ENGINES"), "Array(String)"));

        // Use http compression
        try (Client client = newClient().useHttpCompression(true).setOption(ClientConfigProperties.HTTP_SEND_PARAMS_IN_BODY.getKey(), "true").build()) {
            List<GenericRecord> records = client.queryAll("SELECT database, name FROM system.tables WHERE name IN {table_names:Array(String)}",
                    params);

            Assert.assertEquals(records.get(0).getString("name"), "COLLATIONS");
            Assert.assertEquals(records.get(1).getString("name"), "ENGINES");
        }

        // Use http compression
        try (Client client = newClient().useHttpCompression(false).setOption(ClientConfigProperties.HTTP_SEND_PARAMS_IN_BODY.getKey(), "true").build()) {
            List<GenericRecord> records = client.queryAll("SELECT database, name FROM system.tables WHERE name IN {table_names:Array(String)}",
                    params);

            Assert.assertEquals(records.get(0).getString("name"), "COLLATIONS");
            Assert.assertEquals(records.get(1).getString("name"), "ENGINES");
        }

        // compress request
        try (Client client = newClient()
                .compressClientRequest(true)
                .setOption(ClientConfigProperties.HTTP_SEND_PARAMS_IN_BODY.getKey(), "true")
                .useHttpCompression(true).build()) {
            List<GenericRecord> records = client.queryAll("SELECT database, name FROM system.tables WHERE name IN {table_names:Array(String)}",
                    params);

            Assert.assertEquals(records.get(0).getString("name"), "COLLATIONS");
            Assert.assertEquals(records.get(1).getString("name"), "ENGINES");
        }
    }

    @Test(groups = {"integration"})
    public void testSmallNetworkBufferDoesNotBreakColumnDecoding() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        final int rowsToRead = 2_000;
        final int networkBufferSize = 8196;
        final String query = "SELECT toUInt32(number), toUInt64(number), now() FROM system.numbers LIMIT " + rowsToRead;
        byte[] validBody = fetchBinaryPayload(query, networkBufferSize, 60);

        Assert.assertTrue(validBody.length > 3, "Source binary payload is unexpectedly small");
        byte[] corruptedBody = Arrays.copyOf(validBody, validBody.length - 5);

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();
        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader("X-ClickHouse-Summary", "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")
                            .withBody(corruptedBody))
                    .build());
            Throwable thrown = assertBinaryDecodeFails(mockServer, query, networkBufferSize, 60,
                    "Expected failure when reading truncated binary stream");
            assertBinaryReadFailureContainsColumnName(thrown);
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"})
    public void testChunkedResponsePrematureEndIsReported() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        final String query = "SELECT toUInt32(number), toUInt64(number), now() FROM system.numbers LIMIT 10";

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();
        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader(HttpHeaders.TRANSFER_ENCODING, "chunked")
                            .withFault(Fault.MALFORMED_RESPONSE_CHUNK))
                    .build());
            Throwable thrown = assertBinaryDecodeFails(mockServer, query, null, 30,
                    "Expected failure when reading malformed chunked response");
            ConnectionClosedException connectionClosedException = findCause(thrown, ConnectionClosedException.class);
            boolean hasChunkedPrematureCloseSignature = containsMessageInCauseChain(thrown,
                    "closing chunk expected",
                    "premature end of chunk coded message body",
                    "failed to read header",
                    "bad chunk header",
                    "truncated chunk");
            Assert.assertTrue(connectionClosedException != null || hasChunkedPrematureCloseSignature,
                    "Expected chunked/premature-close failure signature, but was: " + describeCauseChain(thrown));
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"})
    public void testTailCorruptedStreamFailsDecoding() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        final int rowsToRead = 100_000;
        final int networkBufferSize = 8196;
        final String query = "SELECT toUInt32(number), toUInt64(number), now() FROM system.numbers LIMIT " + rowsToRead;
        byte[] validBody = fetchBinaryPayload(query, networkBufferSize, 60);

        final int removedBytes = 3;
        Assert.assertTrue(validBody.length > removedBytes, "Source binary payload is unexpectedly small");
        byte[] corruptedBody = Arrays.copyOf(validBody, validBody.length - removedBytes);

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();
        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader("X-ClickHouse-Summary", "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")
                            .withBody(corruptedBody))
                    .build());
            Throwable thrown = assertBinaryDecodeFails(mockServer, query, networkBufferSize, 60,
                    "Expected failure when reading binary stream truncated at tail");
            assertBinaryReadFailureContainsColumnName(thrown);
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"})
    public void testTailStreamFailureReportsPositiveTimeSinceLastNextCall() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        final int rowsToRead = 2000;
        final int networkBufferSize = 8196;
        final String query = "SELECT toUInt32(number), toUInt64(number), now() FROM system.numbers LIMIT " + rowsToRead;
        byte[] validBody = fetchBinaryPayload(query, networkBufferSize, 60);
        final int removedBytes = 3;
        Assert.assertTrue(validBody.length > removedBytes, "Source binary payload is unexpectedly small");
        byte[] corruptedBody = Arrays.copyOf(validBody, validBody.length - removedBytes);

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();
        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader("X-ClickHouse-Summary", "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")
                            .withBody(corruptedBody))
                    .build());

            QuerySettings querySettings = new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
            try (Client client = newMockServerClient(mockServer.port(), networkBufferSize)
                    .build();
                 QueryResponse response = client.query(query, querySettings).get(60, TimeUnit.SECONDS);
                 ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response)) {
                final int[] rowsRead = new int[] {0};
                Throwable thrown = Assert.expectThrows(Throwable.class, () -> {
                    while (true) {
                        if (rowsRead[0] >= 5) {
                            try {
                                Thread.sleep(25);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                            }
                        }
                        if (reader.next() == null) {
                            return;
                        }
                        rowsRead[0]++;
                    }
                });

                Assert.assertTrue(rowsRead[0] >= 5,
                        "Expected to read at least a few rows before failure, but read " + rowsRead[0]);
                ClientException clientException = findCause(thrown, ClientException.class);
                Assert.assertNotNull(clientException,
                        "Expected ClientException in cause chain, but was: " + thrown);
                Assert.assertTrue(containsMessageInCauseChain(thrown, "Reading column "),
                        "Expected column information in failure message chain, but was: " + thrown);

                String elapsedTimeMessage = findFirstMessageInCauseChain(thrown, "time since last next call");
                Assert.assertNotNull(elapsedTimeMessage,
                        "Expected elapsed-time fragment in failure message chain, but was: " + thrown);

                java.util.regex.Matcher matcher = Pattern.compile("time since last next call (\\d+)\\)")
                        .matcher(elapsedTimeMessage);
                Assert.assertTrue(matcher.find(),
                        "Expected elapsed-time fragment in message: " + elapsedTimeMessage);
                long elapsedSinceLastNext = Long.parseLong(matcher.group(1));
                Assert.assertTrue(elapsedSinceLastNext > 0,
                        "Expected positive elapsed time since last next call, but was " + elapsedSinceLastNext);
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testHttpStatusErrorBodyDataProvider")
    public void testHttpStatusErrorsIncludeResponseBody(int httpStatus, String responseBody, String expectedBodyPart) throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(httpStatus)
                            .withBody(responseBody))
                    .build());

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .compressServerResponse(false)
                    .build()) {

                Throwable thrown = Assert.expectThrows(Throwable.class,
                        () -> client.query("SELECT 1").get(1, TimeUnit.SECONDS));
                ServerException serverException = findServerException(thrown);
                Assert.assertNotNull(serverException, "Expected ServerException in cause chain");
                Assert.assertEquals(serverException.getTransportProtocolCode(), httpStatus);
                Assert.assertTrue(serverException.getMessage().contains(expectedBodyPart),
                        "Expected to contain '" + expectedBodyPart + "', but was: " + serverException.getMessage());
            }
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider(name = "testHttpStatusErrorBodyDataProvider")
    public static Object[][] testHttpStatusErrorBodyDataProvider() {
        return new Object[][]{
                {HttpStatus.SC_UNAUTHORIZED, "Unauthorized: invalid credentials for user default", "invalid credentials"},
                {HttpStatus.SC_FORBIDDEN, "Forbidden: user default has no access to this operation", "no access"},
                {HttpStatus.SC_NOT_FOUND, "Not found: requested endpoint does not exist", "requested endpoint"}
        };
    }

    @Test(groups = {"integration"}, dataProvider = "testHttpStatusWithoutBodyDataProvider")
    public void testHttpStatusErrorsWithoutBody(int httpStatus) throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse().withStatus(httpStatus))
                    .build());

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .compressServerResponse(false)
                    .build()) {

                Throwable thrown = Assert.expectThrows(Throwable.class,
                        () -> client.query("SELECT 1").get(1, TimeUnit.SECONDS));
                ServerException serverException = findServerException(thrown);
                Assert.assertNotNull(serverException, "Expected ServerException in cause chain");
                Assert.assertEquals(serverException.getTransportProtocolCode(), httpStatus);
                Assert.assertTrue(serverException.getMessage().contains("unknown server error"),
                        "Expected unknown error message for empty body, but was: " + serverException.getMessage());
            }
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider(name = "testHttpStatusWithoutBodyDataProvider")
    public static Object[][] testHttpStatusWithoutBodyDataProvider() {
        return new Object[][]{
                {HttpStatus.SC_UNAUTHORIZED},
                {HttpStatus.SC_FORBIDDEN},
                {HttpStatus.SC_NOT_FOUND}
        };
    }

    @Test(groups = {"integration"}, dataProvider = "testHttpStatusCompressedBodyDataProvider")
    public void testHttpStatusErrorsWithHttpCompression(int httpStatus, String responseBody, String expectedBodyPart) throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(httpStatus)
                            .withHeader(HttpHeaders.CONTENT_ENCODING, "gzip")
                            .withBody(gzip(responseBody)))
                    .build());

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .useHttpCompression(true)
                    .compressServerResponse(true)
                    .build()) {

                Throwable thrown = Assert.expectThrows(Throwable.class,
                        () -> client.query("SELECT 1").get(1, TimeUnit.SECONDS));
                ServerException serverException = findServerException(thrown);
                Assert.assertNotNull(serverException, "Expected ServerException in cause chain");
                Assert.assertEquals(serverException.getTransportProtocolCode(), httpStatus);
                Assert.assertTrue(serverException.getMessage().contains(expectedBodyPart),
                        "Expected compressed body part '" + expectedBodyPart + "', but was: " + serverException.getMessage());
            }
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider(name = "testHttpStatusCompressedBodyDataProvider")
    public static Object[][] testHttpStatusCompressedBodyDataProvider() {
        return new Object[][]{
                {HttpStatus.SC_UNAUTHORIZED, "Unauthorized: token is expired", "token is expired"},
                {HttpStatus.SC_FORBIDDEN, "Forbidden: policy denies this query", "policy denies"},
                {HttpStatus.SC_NOT_FOUND, "Not found: route does not exist", "route does not exist"}
        };
    }

    @Test(groups = {"integration"})
    public void test503ServiceUnavailableSurfacesAsConnectionInitiationException() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_SERVICE_UNAVAILABLE)
                            .withBody("Service Unavailable"))
                    .build());

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .compressServerResponse(false)
                    .retryOnFailures(ClientFaultCause.None)
                    .build()) {

                Throwable thrown = Assert.expectThrows(Throwable.class,
                        () -> client.query("SELECT 1").get(10, TimeUnit.SECONDS));

                ConnectionInitiationException connectionInitiationException =
                        findCause(thrown, ConnectionInitiationException.class);
                Assert.assertNotNull(connectionInitiationException,
                        "Expected 503 to be reported as a ConnectionInitiationException, but was: " + thrown);

                Assert.assertTrue(containsMessageInCauseChain(thrown, "503 Service Unavailable"),
                        "Expected '503 Service Unavailable' in failure message chain, but was: " + thrown);

                Assert.assertNull(findServerException(thrown),
                        "A bare 503 (no ClickHouse exception code) should not be reported as a ServerException, but was: " + thrown);
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"})
    public void test503ServiceUnavailableIsRetried() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            // First request fails with a retryable 503 server error
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .inScenario("ServiceUnavailable")
                    .withRequestBody(WireMock.containing("SELECT 1"))
                    .whenScenarioStateIs(STARTED)
                    .willSetStateTo("Recovered")
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_SERVICE_UNAVAILABLE)
                            .withHeader("X-ClickHouse-Exception-Code", "202")
                            .withBody("Code: 202. DB::Exception: Too many simultaneous queries. (TOO_MANY_SIMULTANEOUS_QUERIES)"))
                    .build());

            // Second request (retry) succeeds
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .inScenario("ServiceUnavailable")
                    .withRequestBody(WireMock.containing("SELECT 1"))
                    .whenScenarioStateIs("Recovered")
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader("X-ClickHouse-Summary", "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}"))
                    .build());

            try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .compressServerResponse(false)
                    .setMaxRetries(1)
                    .retryOnFailures(ClientFaultCause.ServerRetryable)
                    .build()) {

                try (QueryResponse response = client.query("SELECT 1").get(10, TimeUnit.SECONDS)) {
                    Assert.assertNotNull(response);
                }
            }

            mockServer.verify(2, WireMock.postRequestedFor(WireMock.anyUrl()));
        } finally {
            mockServer.stop();
        }
    }

    private byte[] fetchBinaryPayload(String query, int networkBufferSize, int timeoutSec) throws Exception {
        QuerySettings querySettings = new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
        try (Client client = newClient()
                .useHttpCompression(false)
                .compressServerResponse(false)
                .setOption(ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getKey(), String.valueOf(networkBufferSize))
                .build();
             QueryResponse response = client.query(query, querySettings).get(timeoutSec, TimeUnit.SECONDS)) {
            return readAllBytes(response.getInputStream());
        }
    }

    private Throwable assertBinaryDecodeFails(WireMockServer mockServer, String query, Integer networkBufferSize,
                                              int timeoutSec, String assertionMessage) throws Exception {
        QuerySettings querySettings = new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
        try (Client client = newMockServerClient(mockServer.port(), networkBufferSize).build()) {
            Throwable thrown = Assert.expectThrows(Throwable.class, () -> {
                try (QueryResponse response = client.query(query, querySettings).get(timeoutSec, TimeUnit.SECONDS);
                     ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response)) {
                    readAllRows(reader);
                }
            });
            Assert.assertNotNull(thrown, assertionMessage);
            return thrown;
        }
    }

    private Client.Builder newMockServerClient(int port, Integer networkBufferSize) {
        Client.Builder builder = new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", port, false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .serverSetting(ServerSettings.WAIT_END_OF_QUERY, "1")
                .useHttpCompression(false)
                .compressServerResponse(false);
        if (networkBufferSize != null) {
            builder.setOption(ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getKey(), String.valueOf(networkBufferSize));
        }
        return builder;
    }

    private static void readAllRows(ClickHouseBinaryFormatReader reader) {
        while (reader.next() != null) {
            reader.getInteger(1);
            reader.getLong(2);
            reader.getString(3);
        }
    }

    private static byte[] gzip(String value) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPOutputStream gzipOutputStream = new GZIPOutputStream(out)) {
            gzipOutputStream.write(value.getBytes(StandardCharsets.UTF_8));
        }
        return out.toByteArray();
    }

    private static byte[] readAllBytes(java.io.InputStream inputStream) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int read;
        while ((read = inputStream.read(buffer)) != -1) {
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }

    private static ServerException findServerException(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof ServerException) {
                return (ServerException) current;
            }
            current = current.getCause();
        }
        return null;
    }

    private static <T extends Throwable> T findCause(Throwable throwable, Class<T> clazz) {
        Throwable current = throwable;
        while (current != null) {
            if (clazz.isInstance(current)) {
                return clazz.cast(current);
            }
            current = current.getCause();
        }
        return null;
    }

    private static String describeCauseChain(Throwable throwable) {
        StringBuilder chain = new StringBuilder();
        Throwable current = throwable;
        while (current != null) {
            if (chain.length() > 0) {
                chain.append(" <- ");
            }
            chain.append(current.getClass().getName());
            if (current.getMessage() != null) {
                chain.append(": ").append(current.getMessage());
            }
            current = current.getCause();
        }
        return chain.toString();
    }

    private static boolean containsMessageInCauseChain(Throwable throwable, String... parts) {
        Throwable current = throwable;
        while (current != null) {
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase();
                for (String part : parts) {
                    if (lower.contains(part.toLowerCase())) {
                        return true;
                    }
                }
            }
            current = current.getCause();
        }
        return false;
    }

    private static String findFirstMessageInCauseChain(Throwable throwable, String part) {
        Throwable current = throwable;
        while (current != null) {
            String message = current.getMessage();
            if (message != null && message.contains(part)) {
                return message;
            }
            current = current.getCause();
        }
        return null;
    }

    private static void assertBinaryReadFailureContainsColumnName(Throwable thrown) {
        ClientException clientException = findCause(thrown, ClientException.class);
        Assert.assertNotNull(clientException,
                "Expected ClientException in cause chain, but was: " + thrown);
        Assert.assertTrue(containsMessageInCauseChain(thrown, "Reading column "),
                "Expected column information in failure message chain, but was: " + thrown);
    }

    @Test(groups = {"integration"})
    public void testConcurrentTokenChange() throws Exception {
        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try (Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .useBearerTokenAuth("token_0_predefined")
                .compressServerResponse(false)
                .build()) {

            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withHeader("Authorization", WireMock.matching("^(Bearer token_0_predefined|Bearer token_1_predefined)$"))
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader("X-ClickHouse-Summary", "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}"))
                    .build());

            int threads = 2;
            int iterations = 100;
            ExecutorService executorService = Executors.newFixedThreadPool(threads);

            List<Callable<Void>> tasks = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int threadId = i;
                tasks.add(() -> {
                    String token = "token_" + threadId + "_predefined";
                    for (int j = 0; j < iterations; j++) {
                        if (j % 2 == 0) {
                            client.updateBearerToken(token);
                        } else {
                            client.updateAccessToken("Bearer " + token);
                        }

                        client.execute("SELECT 1").get();
                    }
                    return null;
                });
            }

            for (java.util.concurrent.Future<Void> future : executorService.invokeAll(tasks)) {
                future.get();
            }
            executorService.shutdown();

            List<LoggedRequest> requests =
                    mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl()));
            
            Set<String> seenTokens = new HashSet<>();
            for (LoggedRequest req : requests) {
                seenTokens.add(req.getHeader("Authorization"));
            }
            
            boolean seenThread0 = seenTokens.contains("Bearer token_0_predefined");
            boolean seenThread1 = seenTokens.contains("Bearer token_1_predefined");

            Assert.assertTrue(seenThread0, "Should have seen tokens from thread 0");
            Assert.assertTrue(seenThread1, "Should have seen tokens from thread 1");
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testErrorWhenResponseIsOk_Dp")
    public void testErrorWhenResponseIsOk(boolean hasMsg) throws Exception {
        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().port(9090).notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try (Client client = new Client.Builder().addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .build()) {

            final String errorMsg = hasMsg ? "Code: 60. DB::Exception: Unknown table expression identifier" : "";
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "60")
                            .withBody(errorMsg))
                    .build());


            try (QueryResponse response = client.query("SELECT * FROM not_existing_table").get(1, TimeUnit.SECONDS)) {
                Assert.fail("Expected exception");
            } catch (Exception e) {
                ServerException se = null;
                if (e instanceof ServerException) {
                    se = (ServerException) e;
                } else if (e.getCause() instanceof ServerException) {
                    se = (ServerException) e.getCause();
                } else {
                    Assert.fail("Unexpected exception type", e);
                }

                Assert.assertEquals(se.getCode(), 60);
                if (hasMsg) {
                    Assert.assertEquals(se.getMessage().substring(0, errorMsg.length()), errorMsg);
                } else {
                    Assert.assertTrue(se.getMessage().contains("<Unreadable error message>"), "Error message was " + se.getMessage());
                }
            }
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider
    public static Object[][] testErrorWhenResponseIsOk_Dp() {
        return new Object[][]{{true}, {false}};
    }

    protected Client.Builder newClient() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        boolean isSecure = isCloud();
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isSecure)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressClientRequest(false)
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .serverSetting(ServerSettings.WAIT_END_OF_QUERY, "1");
    }

    private static final String BC_PROVIDER = BouncyCastleProvider.PROVIDER_NAME;

    static {
        if (Security.getProvider(BC_PROVIDER) == null) {
            Security.addProvider(new BouncyCastleProvider());
        }
    }

    @DataProvider(name = "testCustomCaCertificateProvider")
    public static Object[][] testCustomCaCertificateProvider() {
        return new Object[][]{
                {true},
                {false}};
    }

    /**
     * End-to-end verification that a client configured with only a custom root CA certificate
     * ({@link Client.Builder#setRootCertificate(String)}, no trust store involved) can establish a validated TLS
     * connection to a server whose certificate is signed by that CA, and successfully perform operations over it.
     * The certificate is passed either as a file or as a string with PEM content. As a control, a client without
     * the root CA must fail to validate the same server, proving the provided CA is what makes the trusted
     * connection possible.
     */
    @Test(groups = {"integration"}, dataProvider = "testCustomCaCertificateProvider")
    public void testCustomCaCertificate(boolean certAsString) throws Exception {
        if (isCloud()) {
            return; // test uses a local WireMock HTTPS server instead of a ClickHouse instance
        }

        // Generate a private CA and a server certificate (CN/SAN=localhost) signed by it.
        KeyPair caKeyPair = generateRsaKeyPair();
        X500Name caSubject = new X500Name("CN=ClickHouse Java Test CA");
        X509Certificate caCertificate = generateCertificate(caSubject, caSubject, caKeyPair.getPublic(),
                caKeyPair.getPrivate(), caKeyPair.getPublic(), true, null);

        KeyPair serverKeyPair = generateRsaKeyPair();
        X500Name serverSubject = new X500Name("CN=localhost");
        GeneralNames serverSans = new GeneralNames(new GeneralName[]{
                new GeneralName(GeneralName.dNSName, "localhost"),
                new GeneralName(GeneralName.iPAddress, "127.0.0.1")
        });
        X509Certificate serverCertificate = generateCertificate(serverSubject, caSubject, serverKeyPair.getPublic(),
                caKeyPair.getPrivate(), caKeyPair.getPublic(), false, serverSans);

        // Server side: PKCS12 keystore with the server key and its certificate chain for WireMock HTTPS.
        char[] keystorePassword = "changeit".toCharArray();
        KeyStore serverKeyStore = KeyStore.getInstance("PKCS12");
        serverKeyStore.load(null, null);
        serverKeyStore.setKeyEntry("server", serverKeyPair.getPrivate(), keystorePassword,
                new Certificate[]{serverCertificate, caCertificate});
        Path keyStoreFile = Files.createTempFile("ch-test-server-keystore-", ".p12");
        try (java.io.OutputStream out = Files.newOutputStream(keyStoreFile)) {
            serverKeyStore.store(out, keystorePassword);
        }

        // Client side: only the root CA certificate, either as PEM content or as a file.
        String caCertificatePem = toPem(caCertificate);
        Path caCertFile = Files.createTempFile("ch-test-ca-", ".crt");
        Files.write(caCertFile, caCertificatePem.getBytes(StandardCharsets.US_ASCII));
        String rootCertificateValue = certAsString ? caCertificatePem : caCertFile.toAbsolutePath().toString();

        WireMockServer httpsServer = new WireMockServer(WireMockConfiguration.options()
                .dynamicPort()
                .dynamicHttpsPort()
                .keystorePath(keyStoreFile.toAbsolutePath().toString())
                .keystorePassword(new String(keystorePassword))
                .keyManagerPassword(new String(keystorePassword))
                .keystoreType("PKCS12")
                .notifier(new ConsoleNotifier(false)));
        httpsServer.start();

        try {
            // ClickHouse-style success response for any query/command.
            httpsServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_OK)
                            .withHeader(ClickHouseHttpProto.HEADER_QUERY_ID, UUID.randomUUID().toString())
                            .withBody("1\n"))
                    .build());

            int httpsPort = httpsServer.httpsPort();
            String endpoint = "https://localhost:" + httpsPort;

            // Trusting client: configured with the root CA certificate only.
            try (Client client = new Client.Builder()
                    .addEndpoint(endpoint)
                    .setUsername("default")
                    .setPassword("")
                    .setRootCertificate(rootCertificateValue)
                    .compressClientRequest(false)
                    .compressServerResponse(false)
                    .build()) {

                // Ping executes "SELECT 1" - succeeds only if the TLS handshake validated the server certificate.
                Assert.assertTrue(client.ping(),
                        "Client should validate the server certificate using the root CA passed as "
                                + (certAsString ? "a string" : "a file"));

                // A real operation over the validated connection: read the result back.
                try (QueryResponse response =
                             client.query("SELECT 1 FORMAT TabSeparated").get(10, TimeUnit.SECONDS)) {
                    Assert.assertNotNull(response.getQueryId());
                    ByteArrayOutputStream content = new ByteArrayOutputStream();
                    byte[] buffer = new byte[128];
                    int read;
                    while ((read = response.getInputStream().read(buffer)) != -1) {
                        content.write(buffer, 0, read);
                    }
                    Assert.assertEquals(content.toString("UTF-8"), "1\n");
                }
            }

            // The operations actually reached the HTTPS mock server.
            httpsServer.verify(WireMock.moreThanOrExactly(1), WireMock.postRequestedFor(WireMock.anyUrl()));

            // Control client: without the root CA the default trust store rejects the private chain.
            try (Client client = new Client.Builder()
                    .addEndpoint(endpoint)
                    .setUsername("default")
                    .setPassword("")
                    .compressClientRequest(false)
                    .compressServerResponse(false)
                    .build()) {
                Assert.assertFalse(client.ping(),
                        "Client should not trust the server when the root CA is not provided");
            }
        } finally {
            httpsServer.stop();
            Files.deleteIfExists(keyStoreFile);
            Files.deleteIfExists(caCertFile);
        }
    }

    private static KeyPair generateRsaKeyPair() throws Exception {
        KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048, new SecureRandom());
        return keyPairGenerator.generateKeyPair();
    }

    private static X509Certificate generateCertificate(X500Name subject, X500Name issuer, PublicKey subjectPublicKey,
                                                       PrivateKey issuerPrivateKey, PublicKey issuerPublicKey,
                                                       boolean isCa, GeneralNames subjectAlternativeNames)
            throws Exception {
        Date notBefore = new Date(System.currentTimeMillis() - 60_000L);
        Date notAfter = new Date(System.currentTimeMillis() + Duration.ofDays(1).toMillis());
        BigInteger serial = new BigInteger(160, new SecureRandom()).abs().add(BigInteger.ONE);

        X509v3CertificateBuilder certBuilder = new JcaX509v3CertificateBuilder(
                issuer, serial, notBefore, notAfter, subject, subjectPublicKey);
        certBuilder.addExtension(Extension.basicConstraints, true, new BasicConstraints(isCa));
        certBuilder.addExtension(Extension.keyUsage, true, new KeyUsage(isCa
                ? KeyUsage.keyCertSign | KeyUsage.cRLSign
                : KeyUsage.digitalSignature | KeyUsage.keyEncipherment));

        JcaX509ExtensionUtils extensionUtils = new JcaX509ExtensionUtils();
        certBuilder.addExtension(Extension.subjectKeyIdentifier, false,
                extensionUtils.createSubjectKeyIdentifier(subjectPublicKey));
        certBuilder.addExtension(Extension.authorityKeyIdentifier, false,
                extensionUtils.createAuthorityKeyIdentifier(issuerPublicKey));
        if (subjectAlternativeNames != null) {
            certBuilder.addExtension(Extension.subjectAlternativeName, false, subjectAlternativeNames);
        }

        ContentSigner signer = new JcaContentSignerBuilder("SHA256withRSA")
                .setProvider(BC_PROVIDER)
                .build(issuerPrivateKey);
        return new JcaX509CertificateConverter()
                .setProvider(BC_PROVIDER)
                .getCertificate(certBuilder.build(signer));
    }

    private static String toPem(X509Certificate certificate) throws Exception {
        StringWriter stringWriter = new StringWriter();
        try (JcaPEMWriter pemWriter = new JcaPEMWriter(stringWriter)) {
            pemWriter.writeObject(certificate);
        }
        return stringWriter.toString();
    }

    /**
     * Exercises {@code HttpAPIClientHelper.TransportRequestImpl#cancel()}, which is not reachable through the
     * high-level {@link Client} API. A {@link HttpAPIClientHelper} is created directly and used to start a request
     * for an effectively endless stream (reading from {@code system.numbers}) to emulate a long-running query.
     * The test verifies the whole life cycle against the server:
     * <ol>
     *     <li>the query is observed running on the server ({@code system.processes});</li>
     *     <li>the in-flight request is cancelled from another thread and the reader stops with an error;</li>
     *     <li>the query is no longer running on the server;</li>
     *     <li>{@code system.query_log} contains a record proving the query was interrupted (not finished).</li>
     * </ol>
     */
    @Test(groups = {"integration"})
    @SuppressWarnings("java:S2925")
    public void testTransportRequestCancel() throws Exception {
        if (isCloud()) {
            throw new SkipException("Relies on direct transport access and local system tables (processes / query_log)");
        }

        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        String queryId = "transport-cancel-" + UUID.randomUUID();

        Map<String, Object> configuration = new HashMap<>();
        configuration.put(ClientConfigProperties.USER.getKey(), "default");
        configuration.put(ClientConfigProperties.PASSWORD.getKey(), ClickHouseServerForTest.getPassword());
        configuration.put(ClientConfigProperties.DATABASE.getKey(), ClickHouseServerForTest.getDatabase());
        configuration.put(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), Boolean.FALSE);
        configuration.put(ClientConfigProperties.COMPRESS_CLIENT_REQUEST.getKey(), Boolean.FALSE);

        HttpAPIClientHelper helper = HttpAPIClientHelperFactory.newHelper(new HashMap<>(configuration), LZ4Factory.fastestInstance());

        try (Client verifyClient = new Client.Builder()
                .addEndpoint(Protocol.HTTP, server.getHost(), server.getPort(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .compressClientRequest(false)
                .compressServerResponse(false)
                .build()) {

            Endpoint endpoint = new HttpEndpoint(server.getHost(), server.getPort(), false, "/");

            Map<String, Object> requestConfig = new HashMap<>(configuration);
            requestConfig.put(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), ClickHouseFormat.TSV);
            requestConfig.put(ClientConfigProperties.QUERY_ID.getKey(), queryId);

            // Endless result set so the query stays active on the server until the request is cancelled.
            TransportRequest request = helper.createRequest(endpoint, requestConfig,
                    "SELECT number FROM system.numbers");

            AtomicBoolean readStarted = new AtomicBoolean(false);
            AtomicLong bytesRead = new AtomicLong(0);
            AtomicReference<Throwable> readError = new AtomicReference<>();

            Thread reader = new Thread(() -> {
                long start = System.currentTimeMillis();
                try (TransportResponse response = helper.executeRequest(request);
                     InputStream in = response.createDataInputStream()) {
                    byte[] buffer = new byte[8192];
                    int read;
                    while ((read = in.read(buffer)) != -1) {
                        readStarted.set(true);
                        bytesRead.addAndGet(read);
                        // Safety valve so the test can never hang on the endless stream if cancel() fails.
                        if (System.currentTimeMillis() - start > 30_000) {
                            break;
                        }
                    }
                } catch (Throwable t) {
                    readStarted.set(true);
                    readError.set(t);
                }
            }, "transport-request-reader");
            reader.start();

            // 1. The query must actually be running on the server.
            Assert.assertTrue(waitForCondition(() -> isQueryRunning(verifyClient, queryId), 20_000),
                    "query was not observed running on the server (query_id=" + queryId + ")");
            Assert.assertNull(readError.get(), "reading should still be in progress while the query runs");

            // 2. Cancel the in-flight request from a separate thread.
            AtomicBoolean cancelled = new AtomicBoolean(false);
            AtomicReference<Throwable> cancelError = new AtomicReference<>();
            Thread canceller = new Thread(() -> {
                try {
                    cancelled.set(request.cancel());
                } catch (Throwable t) {
                    cancelError.set(t);
                }
            }, "transport-request-canceller");
            canceller.start();
            canceller.join(5_000);

            Assert.assertNull(cancelError.get(), "cancel() must not throw");
            Assert.assertTrue(cancelled.get(), "cancel() should report the request as cancelled");

            // The reader must stop with an error once the underlying connection is aborted.
            reader.join(15_000);
            Assert.assertFalse(reader.isAlive(), "reading must stop after the request was cancelled");
            Assert.assertNotNull(readError.get(),
                    "reading a cancelled request must fail, but read " + bytesRead.get() + " bytes");

            // 3. The server must stop running the query shortly after the client disconnects.
            Assert.assertTrue(waitForCondition(() -> !isQueryRunning(verifyClient, queryId), 20_000),
                    "query is still running on the server after cancellation (query_id=" + queryId + ")");

            // 4. The query_log must show the query was interrupted instead of finishing successfully.
            assertQueryWasInterrupted(verifyClient, queryId);
            assertTrue(request.cancel());
        } finally {
            helper.close();
        }
    }

    private static boolean isQueryRunning(Client client, String queryId) {
        List<GenericRecord> rows = client.queryAll(
                "SELECT count() AS c FROM clusterAllReplicas('default', system.processes) WHERE query_id = '" + queryId + "'");
        return !rows.isEmpty() && rows.get(0).getLong("c") > 0;
    }

    private static boolean waitForCondition(Supplier<Boolean> condition, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            try {
                if (Boolean.TRUE.equals(condition.get())) {
                    return true;
                }
            } catch (Exception ignore) {
                // transient query failures (e.g. server busy) are retried until the timeout elapses
            }
            Thread.sleep(100);
        }
        return false;
    }

    private static void assertQueryWasInterrupted(Client client, String queryId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;
        String seenTypes = "";
        while (System.currentTimeMillis() < deadline) {
            client.queryAll("SYSTEM FLUSH LOGS" + onCluster());
            List<GenericRecord> rows = client.queryAll(
                    "SELECT toString(type) AS type, exception_code FROM clusterAllReplicas('default', system.query_log) " +
                            "WHERE query_id = '" + queryId + "' AND event_date >= today() - 1");

            StringBuilder types = new StringBuilder();
            for (GenericRecord row : rows) {
                String type = row.getString("type");
                int exceptionCode = row.getInteger("exception_code");
                types.append(type).append('(').append(exceptionCode).append(") ");

                Assert.assertNotEquals(type, "QueryFinish",
                        "query unexpectedly finished successfully instead of being interrupted (query_id="
                                + queryId + ")");
                if ("ExceptionWhileProcessing".equals(type)) {
                    Assert.assertNotEquals(exceptionCode, 0,
                            "an interrupted query must be logged with a non-zero exception code (query_id="
                                    + queryId + ")");
                    return; // found the proof the query was interrupted on the server
                }
            }
            seenTypes = types.toString();
            Thread.sleep(250);
        }
        Assert.fail("no query_log record proving the query was interrupted (query_id=" + queryId
                + ", seen types: [" + seenTypes + "])");
    }

    @Test(groups = {"integration"})
    public void testStickyReplica() {
        if (isCloud()) {
            // https://clickhouse.com/docs/products/cloud/features/infrastructure/replica-aware-routing
            throw new SkipException("Replica-aware routing is not enabled on the Cloud test service");
        }
        final String replicaKey = UUID.randomUUID().toString();
        QuerySettings stickyReplica = new QuerySettings().httpHeader(ClickHouseHttpProto.HEADER_REPLICA_TAG, replicaKey);

        String prevHostname = null;
        for (int i = 0; i < 10; i++) {
            try (Client client = newClient().build()) {
                GenericRecord hostname1 = client.queryAll("SELECT hostname()", stickyReplica).get(0);
                if (prevHostname == null) {
                    prevHostname = hostname1.getString(1);
                } else {
                    assertEquals(hostname1.getString(1), prevHostname, "Failed to reach same replica on " + i + " iteration.");
                }
            }
        }
    }

    @DataProvider(name = "serverCompressionModes")
    private static Object[][] serverCompressionModes() {
        return new Object[][] {
                { false },
                { true },
        };
    }

    @Test(groups = {"integration"}, dataProvider = "serverCompressionModes")
    public void testMidStreamReadTimeoutExceptions(boolean compressResponse) throws Exception {
        String sql = "SELECT number, randomString(2097152) AS pad, if(number = 0, 0, sleepEachRow(1)) AS s "
                + "FROM system.numbers LIMIT 2";
        try (Client client = newClient()
                .compressServerResponse(compressResponse)
                .useHttpCompression(false)
                .binaryStringSupport(true)
                .setSocketTimeout(400, ChronoUnit.MILLIS)
                .setMaxRetries(0)
                .build()) {
            String rawQueryId = UUID.randomUUID().toString();
            QuerySettings rawSettings = new QuerySettings()
                    .setQueryId(rawQueryId)
                    .waitEndOfQuery(false)
                    .serverSetting("max_block_size", "1")
                    .serverSetting("max_threads", "1")
                    .serverSetting("http_response_buffer_size", "1")
                    .serverSetting("short_circuit_function_evaluation", "force_enable");

            Assert.expectThrows(SocketTimeoutException.class, () -> {
                try (QueryResponse response = client.query(sql, rawSettings).get(10, TimeUnit.SECONDS)) {
                    InputStream stream = response.getInputStream();
                    byte[] buf = new byte[8192];
                    int firstRead = stream.read(buf);
                    assertTrue(firstRead > 0, "Expected initial response bytes before stall, got: " + firstRead);
                    while (stream.read(buf) != -1) {
                        // keep draining until second block triggers socket timeout
                    }
                }
            });

            String readerQueryId = UUID.randomUUID().toString();
            QuerySettings readerSettings = new QuerySettings()
                    .setQueryId(readerQueryId)
                    .waitEndOfQuery(false)
                    .serverSetting("max_block_size", "1")
                    .serverSetting("max_threads", "1")
                    .serverSetting("http_response_buffer_size", "1")
                    .serverSetting("short_circuit_function_evaluation", "force_enable");

            ClientException readerEx = Assert.expectThrows(ClientException.class, () -> {
                try (QueryResponse response = client.query(sql, readerSettings).get(10, TimeUnit.SECONDS)) {
                    ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
                    assertNotNull(reader.next(), "Expected first row before stall");
                    while (reader.next() != null) {
                        // keep reading rows until second block triggers socket timeout
                    }
                }
            });
            assertTrue(hasSocketTimeoutCause(readerEx), "Expected SocketTimeoutException cause, got: " + readerEx);

            String queryAllId = UUID.randomUUID().toString();
            QuerySettings queryAllSettings = new QuerySettings()
                    .setQueryId(queryAllId)
                    .serverSetting("max_block_size", "1")
                    .serverSetting("max_threads", "1")
                    .serverSetting("short_circuit_function_evaluation", "force_enable");
            ClientException queryAllEx = Assert.expectThrows(
                    ClientException.class, () -> client.queryAll(sql, queryAllSettings));
            assertTrue(queryAllEx.getCause() instanceof DataTransferException,
                    "Expected DataTransferException cause, got: " + queryAllEx.getCause());
            assertEquals(((DataTransferException) queryAllEx.getCause()).getQueryId(), queryAllId);
            assertTrue(hasSocketTimeoutCause(queryAllEx), "Expected SocketTimeoutException cause, got: " + queryAllEx);
        }
    }

    @Test(groups = {"integration"})
    public void testQueryRecordsReleasesConnectionWhenReaderFails() throws Exception {
        try (Client client = newClient()
                .compressServerResponse(true)
                .useHttpCompression(false)
                .setMaxConnections(1)
                .setConnectionRequestTimeout(2, ChronoUnit.SECONDS)
                .build()) {
            QuerySettings smallLimit = new QuerySettings()
                    .setOption(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey(), 64);

            ExecutionException failure = Assert.expectThrows(ExecutionException.class, () -> {
                try (Records records = client.queryRecords("SELECT randomString(4096)", smallLimit)
                        .get(10, TimeUnit.SECONDS)) {
                    Assert.fail("Expected reader initialization to fail, got " + records);
                }
            });
            assertTrue(failure.getCause() instanceof ClientException,
                    "Expected ClientException cause, got: " + failure.getCause());
            assertTrue(hasCause(failure, java.io.StreamCorruptedException.class),
                    "Expected StreamCorruptedException in cause chain, got: " + describeCauseChain(failure));

            List<GenericRecord> followUp = client.queryAll("SELECT 42 AS answer");
            assertEquals(followUp.size(), 1);
            assertEquals(followUp.get(0).getInteger("answer"), 42);
        }
    }

    private static boolean hasSocketTimeoutCause(Throwable throwable) {
        return hasCause(throwable, SocketTimeoutException.class);
    }

    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> expectedType) {
        Throwable current = throwable;
        while (current != null) {
            if (expectedType.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
