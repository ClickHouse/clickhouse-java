package com.clickhouse.client;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.internal.SslContextProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.SkipException;
import org.testng.annotations.Test;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

/**
 * TLS handshake of the client with the ClickHouse Cloud HTTPS endpoint. The key exchange group comes from
 * the JDK: JSSE offers the hybrid post-quantum group X25519MLKEM768 by default from JDK 27, and only classical
 * groups before that. The Cloud job also runs this class on JDK 27.
 */
@Test(groups = {"integration"})
public class TlsHandshakeTests extends BaseIntegrationTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(TlsHandshakeTests.class);

    private static final String HYBRID_GROUP = "X25519MLKEM768";

    /** {@code <id>.<region>.<provider>.clickhouse.cloud} */
    private static final Pattern CLOUD_HOST =
            Pattern.compile("^[^.]+\\.([^.]+)\\.([^.]+)\\.clickhouse\\.cloud$", Pattern.CASE_INSENSITIVE);

    /**
     * Connects with the default TLS settings of the client and requires TLS 1.3. The server selects the key
     * exchange group, so the test passes with X25519MLKEM768 and with X25519. JSSE has no public API that
     * gives the negotiated group: the log shows {@code group=unknown}.
     * <p>
     * Strict mode ({@code CH_EXPECT_HYBRID_KEX=1}, for a service that is known to be hybrid): one more
     * connection offers only X25519MLKEM768, so its handshake completes only with that group. On a JDK that
     * does not offer the group by default, the strict part is skipped.
     * <p>
     * The log and the messages never contain the host name or the credentials.
     */
    @Test(groups = {"integration"})
    public void testTlsHandshakeWithCloud() {
        if (!isCloud()) {
            throw new SkipException("Needs the HTTPS endpoint of ClickHouse Cloud (TEST_CLICKHOUSE_SECURE=true)");
        }
        boolean strict = "1".equals(System.getenv("CH_EXPECT_HYBRID_KEX"));
        // The context that the client builds when no trust or key material is set.
        SSLContext defaultContext = new SslContextProvider().builder().build();
        String hybridSupport = hybridSupport(defaultContext);
        String logSuffix = " hybrid_support=" + hybridSupport
                + " stack=JDK " + System.getProperty("java.version") + " " + defaultContext.getProvider().getName()
                + " cloud=" + cloudRegion(getServer(ClickHouseProtocol.HTTP).getHost())
                + " strict=" + (strict ? 1 : 0);

        for (String tls : handshake(defaultContext, null, logSuffix)) {
            LOGGER.info("PQ-TLS protocol=https tls={} group=unknown{}", tls, logSuffix);
            assertEquals(tls, "TLSv1.3", "TLS version of the connection with the default TLS settings");
        }

        if (!strict) {
            return;
        }
        if (!"yes".equals(hybridSupport)) {
            throw new SkipException("Strict mode needs a JDK that offers " + HYBRID_GROUP
                    + " by default, hybrid_support=" + hybridSupport);
        }
        // The client offers only the hybrid group, so the server cannot select another group.
        for (String tls : handshake(new SslContextProvider().builder().build(), HYBRID_GROUP, logSuffix)) {
            LOGGER.info("PQ-TLS protocol=https tls={} group={}{}", tls, HYBRID_GROUP, logSuffix);
            assertEquals(tls, "TLSv1.3", "TLS version of the connection that offers only " + HYBRID_GROUP);
        }
    }

    /**
     * Runs a query through the client's own HTTP transport with {@code context}, and returns the TLS version
     * of each connection that it opened. A failure gives only the exception types, because the messages can
     * contain the host name, and the fields of the log line.
     */
    private List<String> handshake(SSLContext context, String onlyGroup, String logSuffix) {
        ObservingSocketFactory observer = new ObservingSocketFactory(context, onlyGroup);
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        String connection = onlyGroup == null ? "the default TLS settings" : "only " + onlyGroup + " offered";
        try (Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), true)
                .setUsername(ClickHouseServerForTest.getUsername())
                .setPassword(getPassword())
                .setSSLContext(observer.context())
                .build()) {
            assertEquals(client.queryAll("SELECT 1").size(), 1);
            assertFalse(observer.sockets.isEmpty(), "No TLS connection with " + connection);
            List<String> versions = new ArrayList<>();
            for (SSLSocket socket : observer.sockets) {
                versions.add(socket.getSession().getProtocol());
            }
            return versions;
        } catch (Exception e) {
            StringBuilder causes = new StringBuilder();
            for (Throwable t = e; t != null; t = t.getCause()) {
                causes.append(causes.length() == 0 ? "" : " <- ").append(t.getClass().getName());
            }
            throw new AssertionError("Query failed with " + connection + " (" + logSuffix.trim() + "): " + causes);
        }
    }

    /**
     * {@code yes} when the default named groups of {@code context} contain X25519MLKEM768, else
     * {@code no:<reason>}. {@code SSLParameters.getNamedGroups()} is a Java 20 API, called by reflection
     * because the module builds for Java 8.
     */
    private static String hybridSupport(SSLContext context) {
        String[] groups;
        try {
            groups = (String[]) SSLParameters.class.getMethod("getNamedGroups")
                    .invoke(context.getDefaultSSLParameters());
        } catch (NoSuchMethodException e) {
            return "no:no-named-groups-api";
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
        if (groups != null) {
            for (String group : groups) {
                if (HYBRID_GROUP.equalsIgnoreCase(group)) {
                    return "yes";
                }
            }
        }
        return "no:not-a-default-named-group";
    }

    private static String cloudRegion(String host) {
        Matcher m = CLOUD_HOST.matcher(host);
        return m.matches() ? (m.group(2) + "/" + m.group(1)).toLowerCase(Locale.ROOT) : "unknown";
    }

    /**
     * Delegates to the socket factory of an SSL context and keeps the sockets that it creates. With a group,
     * each socket offers only that key exchange group ({@code SSLParameters.setNamedGroups}, Java 20+).
     */
    private static final class ObservingSocketFactory extends SSLSocketFactory {
        private final SSLContext delegate;
        private final SSLSocketFactory factory;
        private final String onlyGroup;
        private final List<SSLSocket> sockets = new CopyOnWriteArrayList<>();

        ObservingSocketFactory(SSLContext delegate, String onlyGroup) {
            this.delegate = delegate;
            this.factory = delegate.getSocketFactory();
            this.onlyGroup = onlyGroup;
        }

        /** An SSL context that is {@code delegate}, except that its client sockets come from this factory. */
        SSLContext context() {
            SSLContextSpi spi = new SSLContextSpi() {
                @Override
                protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom random) {
                    throw new UnsupportedOperationException("The delegate context is already initialized");
                }

                @Override
                protected SSLSocketFactory engineGetSocketFactory() {
                    return ObservingSocketFactory.this;
                }

                @Override
                protected SSLServerSocketFactory engineGetServerSocketFactory() {
                    return delegate.getServerSocketFactory();
                }

                @Override
                protected SSLEngine engineCreateSSLEngine() {
                    return delegate.createSSLEngine();
                }

                @Override
                protected SSLEngine engineCreateSSLEngine(String host, int port) {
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
            };
            return new SSLContext(spi, delegate.getProvider(), delegate.getProtocol()) {
            };
        }

        private Socket observe(Socket socket) throws IOException {
            SSLSocket sslSocket = (SSLSocket) socket;
            if (onlyGroup != null) {
                SSLParameters parameters = sslSocket.getSSLParameters();
                try {
                    SSLParameters.class.getMethod("setNamedGroups", String[].class)
                            .invoke(parameters, (Object) new String[]{onlyGroup});
                } catch (ReflectiveOperationException e) {
                    throw new IOException("Cannot limit the named groups", e);
                }
                sslSocket.setSSLParameters(parameters);
            }
            sockets.add(sslSocket);
            return sslSocket;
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
        public Socket createSocket(Socket s, String host, int port, boolean autoClose) throws IOException {
            return observe(factory.createSocket(s, host, port, autoClose));
        }

        @Override
        public Socket createSocket(String host, int port) throws IOException {
            return observe(factory.createSocket(host, port));
        }

        @Override
        public Socket createSocket(String host, int port, InetAddress localHost, int localPort) throws IOException {
            return observe(factory.createSocket(host, port, localHost, localPort));
        }

        @Override
        public Socket createSocket(InetAddress host, int port) throws IOException {
            return observe(factory.createSocket(host, port));
        }

        @Override
        public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort)
                throws IOException {
            return observe(factory.createSocket(address, port, localAddress, localPort));
        }
    }
}
