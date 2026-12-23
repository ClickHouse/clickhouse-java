package com.clickhouse.examples.client_v2;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.enums.SSLMode;
import com.clickhouse.client.api.query.GenericRecord;
import lombok.extern.slf4j.Slf4j;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.List;

/**
 * Examples showing how to configure secure (TLS/HTTPS) connections with Client-v2.
 *
 * <p>Currently covered:</p>
 * <ul>
 *     <li>Connecting to a server whose certificate is signed by a custom (private) CA -
 *     the CA certificate is passed with {@link Client.Builder#setRootCertificate(String)}.
 *     No trust store configuration is needed: the certificate is added to a trust store
 *     used only by this client, so the JVM default trust store stays untouched.</li>
 *     <li>Passing the CA certificate as a PEM string instead of a file path - useful when the
 *     certificate comes from an environment variable or a secret manager (typical for
 *     Kubernetes/cloud deployments) and you do not want to write it to disk.</li>
 *     <li>Connecting to a server with a self-signed certificate without any trust material -
 *     {@link SSLMode#TRUST} accepts any server certificate and skips hostname verification.
 *     Use it only for testing. This example runs only in local mode.</li>
 *     <li>Restricting the negotiated TLS cipher suites with
 *     {@link Client.Builder#setSSLCipherSuites(String...)} - useful to enforce a stronger or
 *     compliance-mandated set of cipher suites instead of the transport defaults.</li>
 *     <li>Supplying a fully pre-built {@link javax.net.ssl.SSLContext} with
 *     {@link Client.Builder#setSSLContext(javax.net.ssl.SSLContext)} - useful when the trust/key
 *     material is assembled entirely in memory (e.g. fetched and decrypted from a secret store) and
 *     must never be written to disk. The client uses the context as is; {@link SSLMode} then only
 *     controls hostname verification.</li>
 * </ul>
 *
 * <p>More SSL examples (mTLS, trust stores, SNI) will be added to this class later.</p>
 *
 * <p>The example runs in one of two modes:</p>
 * <ul>
 *     <li><b>Local mode</b> (default, when {@code chHost} is not set) - starts a local ClickHouse
 *     server in Docker with a freshly generated self-signed certificate and verifies the whole
 *     scenario end to end. Requires a running Docker daemon.</li>
 *     <li><b>Standalone mode</b> (when {@code chHost} is set) - connects to your own server using
 *     the provided CA certificate. Use it to verify your own instance once the local scenario works.
 *     Standalone mode always verifies the server certificate: it needs {@code chRootCert} and does not
 *     run the {@link SSLMode#TRUST} example, so that the password is never sent to a server that is
 *     not verified.</li>
 * </ul>
 *
 * <p>Supported startup properties:</p>
 * <ul>
 *     <li>{@code chHost} - ClickHouse host. When set, standalone mode is used</li>
 *     <li>{@code chPort} - ClickHouse HTTPS port, default {@code 8443}</li>
 *     <li>{@code chDatabase} - database name, default {@code default}</li>
 *     <li>{@code chUser} and {@code chPassword} - credentials (standalone mode)</li>
 *     <li>{@code chRootCert} - path to the root CA certificate in PEM format. Required in
 *     standalone mode: without it, the example stops and does not connect</li>
 *     <li>{@code chImage} - Docker image for local mode, default {@code clickhouse/clickhouse-server:latest}</li>
 * </ul>
 */
@Slf4j
public class SSLExamples {

    public static void main(String[] args) {
        final String host = trimToNull(System.getProperty("chHost"));
        final String database = System.getProperty("chDatabase", "default");

        if (host != null) {
            // Standalone mode: verify a user-provided instance.
            final String port = System.getProperty("chPort", "8443");
            final String user = System.getProperty("chUser", "default");
            final String password = System.getProperty("chPassword", "");
            final String rootCert = trimToNull(System.getProperty("chRootCert"));

            if (rootCert == null) {
                // Do not fall back to SSLMode.TRUST: it would send the password to a server
                // whose identity is not verified.
                log.error("chRootCert is not set. Standalone mode verifies the server certificate and needs "
                        + "the path to the CA certificate (PEM) that signed it. No connection was made.");
                return;
            }
            log.info("Running in standalone mode against {}:{}", host, port);
            String endpoint = "https://" + host + ":" + port;
            connectWithCustomRootCertificate(endpoint, database, user, password, rootCert);
            connectWithRootCertificateAsString(endpoint, database, user, password, rootCert);
            connectWithCipherSuites(endpoint, database, user, password, rootCert);
            connectWithCustomSSLContext(endpoint, database, user, password, rootCert);
            return;
        }

        // Local mode: start a dockerized ClickHouse with a self-signed certificate and
        // verify the whole scenario end to end.
        final String image = System.getProperty("chImage", "clickhouse/clickhouse-server:latest");
        log.info("Running in local mode (set -DchHost to verify your own server)");
        try (SecureServerSupport server = SecureServerSupport.start(image)) {
            connectToSelfSignedServer(server.getEndpoint(), database,
                    SecureServerSupport.USER, SecureServerSupport.PASSWORD);
            connectWithCustomRootCertificate(server.getEndpoint(), database,
                    SecureServerSupport.USER, SecureServerSupport.PASSWORD, server.getCaCertPath());
            connectWithRootCertificateAsString(server.getEndpoint(), database,
                    SecureServerSupport.USER, SecureServerSupport.PASSWORD, server.getCaCertPath());
            connectWithCipherSuites(server.getEndpoint(), database,
                    SecureServerSupport.USER, SecureServerSupport.PASSWORD, server.getCaCertPath());
            connectWithCustomSSLContext(server.getEndpoint(), database,
                    SecureServerSupport.USER, SecureServerSupport.PASSWORD, server.getCaCertPath());
        } catch (Exception e) {
            log.error("Failed to run the SSL example against a local Docker server", e);
        }
    }

    /**
     * Connects to a ClickHouse server with a self-signed certificate without providing
     * any trust material. {@link SSLMode#TRUST} makes the client accept any server
     * certificate and skip hostname verification.
     *
     * <p><b>Warning:</b> the connection is encrypted, but the server identity is NOT verified,
     * which makes it susceptible to man-in-the-middle attacks: the password goes to any server that
     * answers. Use this mode only for testing. This example runs only in local mode, against the
     * Docker server that it starts. Prefer {@link Client.Builder#setRootCertificate(String)}
     * with the signing CA certificate whenever possible.</p>
     */
    static void connectToSelfSignedServer(String endpoint, String database, String user, String password) {
        log.info("Connecting to {} accepting any server certificate (SSLMode.TRUST)", endpoint);
        try (Client client = new Client.Builder()
                .addEndpoint(endpoint)
                .setUsername(user)
                .setPassword(password)
                .setDefaultDatabase(database)
                // Accept the self-signed certificate and skip hostname verification.
                .setSSLMode(SSLMode.TRUST)
                .build()) {

            List<GenericRecord> rows = client.queryAll("SELECT currentUser() AS user, version() AS version");
            log.info("Connected (server certificate not verified) as '{}' to ClickHouse {}",
                    rows.get(0).getString("user"), rows.get(0).getString("version"));
        } catch (Exception e) {
            log.error("Connection with SSLMode.TRUST failed", e);
        }
    }

    /**
     * Connects to a ClickHouse server using a custom root CA certificate.
     * Use this when the server certificate is signed by a private CA (corporate CA,
     * self-managed Kubernetes CA, etc.) that is not present in the JVM default trust store.
     */
    static void connectWithCustomRootCertificate(String endpoint, String database, String user, String password,
                                                 String rootCert) {
        log.info("Connecting to {} using root CA certificate from {}", endpoint, rootCert);
        try (Client client = new Client.Builder()
                .addEndpoint(endpoint)
                .setUsername(user)
                .setPassword(password)
                .setDefaultDatabase(database)
                // Only the CA certificate is required. The server certificate chain will be
                // validated against it, and hostname verification stays enabled.
                .setRootCertificate(rootCert)
                .build()) {

            List<GenericRecord> rows = client.queryAll("SELECT currentUser() AS user, version() AS version");
            log.info("Connected securely as '{}' to ClickHouse {}", rows.get(0).getString("user"),
                    rows.get(0).getString("version"));
        } catch (Exception e) {
            log.error("Secure connection with a custom root CA certificate failed", e);
        }
    }

    /**
     * Same as {@link #connectWithCustomRootCertificate}, but the CA certificate is passed as PEM
     * content instead of a file path. {@link Client.Builder#setRootCertificate(String)} accepts both:
     * any value containing a {@code -----BEGIN ...-----} block is treated as PEM content.
     *
     * <p>This is handy when the certificate is delivered through an environment variable or
     * a secret manager (e.g. a Kubernetes secret projected into {@code CLICKHOUSE_CA_CERT}),
     * so the application never has to write it to disk:</p>
     *
     * <pre>{@code
     * String caPem = System.getenv("CLICKHOUSE_CA_CERT");
     * Client client = new Client.Builder().setRootCertificate(caPem)...
     * }</pre>
     */
    static void connectWithRootCertificateAsString(String endpoint, String database, String user, String password,
                                                   String rootCertPath) {
        final String rootCertPem;
        try {
            // In a real application the PEM content would typically come from an env variable
            // or a secret manager; here we simply read the file generated for this example.
            rootCertPem = new String(Files.readAllBytes(Paths.get(rootCertPath)), StandardCharsets.US_ASCII);
        } catch (IOException e) {
            log.error("Failed to read the CA certificate from {}", rootCertPath, e);
            return;
        }

        log.info("Connecting to {} using root CA certificate passed as a PEM string", endpoint);
        try (Client client = new Client.Builder()
                .addEndpoint(endpoint)
                .setUsername(user)
                .setPassword(password)
                .setDefaultDatabase(database)
                // PEM content, not a path - detected by the "-----BEGIN" marker.
                .setRootCertificate(rootCertPem)
                .build()) {

            List<GenericRecord> rows = client.queryAll("SELECT currentUser() AS user, version() AS version");
            log.info("Connected securely (CA cert as string) as '{}' to ClickHouse {}",
                    rows.get(0).getString("user"), rows.get(0).getString("version"));
        } catch (Exception e) {
            log.error("Secure connection with a CA certificate passed as a string failed", e);
        }
    }

    /**
     * Connects while restricting the TLS cipher suites the client is allowed to negotiate, using
     * {@link Client.Builder#setSSLCipherSuites(String...)}. Only the listed suites are enabled on the
     * socket (subject to what the JVM and the server support); this is useful to enforce a stronger or
     * compliance-mandated set of cipher suites rather than relying on the transport defaults.
     *
     * <p>The CA certificate is still used to verify the server, and hostname verification stays enabled -
     * cipher-suite selection is independent of the trust configuration and the SSL mode. The suite below
     * is a TLS 1.3 suite with a 256-bit key, so the server and the JDK must support TLS 1.3. List only
     * suites that the JDK has: a suite that the JDK does not have makes each connection fail (for
     * example, JDK 8 does not have {@code TLS_CHACHA20_POLY1305_SHA256}). Keep at least one suite that the
     * server supports, or the handshake fails. The cipher suite does not select the key exchange: the
     * JDK selects the key-exchange group.</p>
     */
    static void connectWithCipherSuites(String endpoint, String database, String user, String password,
                                        String rootCert) {
        log.info("Connecting to {} with a restricted set of TLS cipher suites", endpoint);
        try (Client client = new Client.Builder()
                .addEndpoint(endpoint)
                .setUsername(user)
                .setPassword(password)
                .setDefaultDatabase(database)
                .setRootCertificate(rootCert)
                // Restrict negotiation to this TLS 1.3 cipher suite.
                .setSSLCipherSuites("TLS_AES_256_GCM_SHA384")
                .build()) {

            List<GenericRecord> rows = client.queryAll("SELECT currentUser() AS user, version() AS version");
            log.info("Connected securely (restricted cipher suites) as '{}' to ClickHouse {}",
                    rows.get(0).getString("user"), rows.get(0).getString("version"));
        } catch (Exception e) {
            log.error("Secure connection with restricted cipher suites failed", e);
        }
    }

    /**
     * Connects using a fully pre-built {@link SSLContext} supplied with
     * {@link Client.Builder#setSSLContext(SSLContext)}.
     *
     * <p>This mirrors an enterprise use-case where certificates and keys are held only in memory
     * (for example fetched and decrypted from a secret store) and must never be written to disk.
     * The whole {@link SSLContext} is assembled by the application and handed to the client, which
     * uses it as is; the CA certificate, trust store and client certificate/key builder options cannot
     * be combined with it and are rejected. {@link SSLMode} still applies to server hostname verification
     * only; here the default {@link SSLMode#STRICT} keeps full verification because the in-memory trust
     * material validates the whole certificate chain.</p>
     */
    static void connectWithCustomSSLContext(String endpoint, String database, String user, String password,
                                            String rootCertPath) {
        final SSLContext sslContext;
        try {
            // Build the trust material entirely in memory. In a real application the PEM bytes would come
            // from a secret manager; here we read the file generated for this example to keep it runnable.
            byte[] caPem = Files.readAllBytes(Paths.get(rootCertPath));
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            X509Certificate caCert = (X509Certificate) cf.generateCertificate(new ByteArrayInputStream(caPem));

            KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
            trustStore.load(null, null);
            trustStore.setCertificateEntry("ca", caCert);

            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(trustStore);

            sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, tmf.getTrustManagers(), null);
        } catch (Exception e) {
            log.error("Failed to build the in-memory SSLContext from {}", rootCertPath, e);
            return;
        }

        log.info("Connecting to {} using an application-supplied in-memory SSLContext", endpoint);
        try (Client client = new Client.Builder()
                .addEndpoint(endpoint)
                .setUsername(user)
                .setPassword(password)
                .setDefaultDatabase(database)
                // The client uses this context as is; trust/key builder options cannot be combined with it.
                .setSSLContext(sslContext)
                .build()) {

            List<GenericRecord> rows = client.queryAll("SELECT currentUser() AS user, version() AS version");
            log.info("Connected securely (custom SSLContext) as '{}' to ClickHouse {}",
                    rows.get(0).getString("user"), rows.get(0).getString("version"));
        } catch (Exception e) {
            log.error("Secure connection with a custom SSLContext failed", e);
        }
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }

        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
