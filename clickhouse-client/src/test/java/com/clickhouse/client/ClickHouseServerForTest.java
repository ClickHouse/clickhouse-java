package com.clickhouse.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testng.Assert;
import org.testng.annotations.AfterSuite;
import org.testng.annotations.BeforeSuite;

import com.clickhouse.client.ClickHouseTestEnvironment.ContainerMode;
import com.clickhouse.data.ClickHouseRecord;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * ClickHouse endpoint for integration tests.
 * <p>
 * What to start is {@code TEST_CLICKHOUSE_CONTAINER}: {@code single} (default) starts one
 * server, {@code cluster} starts three servers behind nginx, and {@code none} starts nothing.
 * Where tests connect when no container is started comes from {@code TEST_CLICKHOUSE_HOST}
 * (default {@code localhost}), {@code TEST_CLICKHOUSE_USER}, and {@code TEST_CLICKHOUSE_PASSWORD}.
 * {@code TEST_CLICKHOUSE_IMAGE_VERSION} is the image tag used to start a container.
 * The removed {@code clickhouseVersion} system property throws {@link IllegalArgumentException}.
 * {@code TEST_CLICKHOUSE_SECURE=true} selects the HTTPS endpoint on port 8443 (ClickHouse Cloud).
 */
@SuppressWarnings("squid:S2187")
public class ClickHouseServerForTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(ClickHouseServerForTest.class);
    private static final int REPLICA_CHECK_ATTEMPTS = 100;
    private static final long REPLICA_CHECK_INTERVAL_MS = 100L;

    private static final Network network;
    private static final ClickHouseTestEnvironment environment;
    private static final ClickHouseContainerStarter starter;

    private static final String proxyHost;
    private static final int proxyPort;
    private static final String proxyImage;

    static {
        ClickHouseTestEnvironment.rejectRemovedOptions(System.getProperties());
        network = Network.newNetwork();
        environment = ClickHouseTestEnvironment.from(System.getenv());
        LOGGER.info("Local database: {}", environment.isLocalDatabase());

        proxyHost = environment.getProxyHost();
        proxyPort = environment.getProxyPort();
        proxyImage = environment.getProxyImage();

        starter = ClickHouseContainerStarter.create(environment, network);

        LOGGER.info(
                "ClickHouse test target: container={}, image={}, host={}, user={}, secure={}, database={}",
                environment.getContainerMode(), environment.getImageRef(), environment.getHost(),
                environment.getUser(), environment.isSecure(), environment.getDatabase());
        System.out.println("TEST_CLICKHOUSE_CONTAINER="
                + environment.getContainerMode().name().toLowerCase(Locale.ROOT));
        System.out.println("TEST_CLICKHOUSE_IMAGE_VERSION=" + environment.getImageRef());
    }

    public static String getClickHouseVersion() {
        return environment.getClickHouseVersion();
    }

    public static boolean hasClickHouseContainer() {
        return starter != null;
    }

    public static GenericContainer<?> getClickHouseContainer() {
        return starter == null ? null : starter.getEndpointContainer();
    }

    public static String getClickHouseContainerTmpDir() {
        return ClickHouseContainerStarter.CONTAINER_TMP_DIR;
    }

    public static String getClickHouseAddress() {
        return getClickHouseAddress(ClickHouseProtocol.ANY, false);
    }

    public static String getClickHouseAddress(ClickHouseProtocol protocol, boolean useIPaddress) {
        if (isCloud()) {
            Endpoint endpoint = cloudHttpEndpoint();
            return "https://" + endpoint.host + ":" + endpoint.port;
        }
        Endpoint endpoint = resolve(protocol, protocol.getDefaultPort(), true);
        return endpoint.host + ":" + endpoint.port;
    }

    public static ClickHouseNode getClickHouseNode(ClickHouseProtocol protocol,
                                                   boolean useSecurePort,
                                                   ClickHouseNode template) {
        String database = template != null ? template.getDatabase().orElse("default") : "default";
        if (isCloud()) {
            Endpoint endpoint = cloudHttpEndpoint();
            return ClickHouseNode.builder(template)
                    .address(ClickHouseProtocol.HTTP, new InetSocketAddress(endpoint.host, endpoint.port))
                    .credentials(new ClickHouseCredentials(getUsername(), getPassword()))
                    .options(Collections.singletonMap("ssl", "true"))
                    .database(database)
                    .build();
        }

        int port = useSecurePort ? protocol.getDefaultSecurePort() : protocol.getDefaultPort();
        Endpoint endpoint = resolve(protocol, port, true);
        return ClickHouseNode.builder(template).address(protocol, new InetSocketAddress(endpoint.host, endpoint.port))
                .credentials(new ClickHouseCredentials(getUsername(), getPassword()))
                .build();
    }

    public static ClickHouseNode getClickHouseNode(ClickHouseProtocol protocol, int port) {
        if (isCloud()) {
            Endpoint endpoint = cloudHttpEndpoint();
            return ClickHouseNode.builder()
                    .address(protocol, new InetSocketAddress(endpoint.host, endpoint.port))
                    .credentials(new ClickHouseCredentials(getUsername(), getPassword()))
                    .database(getDatabase())
                    .build();
        }
        Endpoint endpoint = resolve(protocol, port, false);
        return ClickHouseNode.builder().address(protocol, new InetSocketAddress(endpoint.host, endpoint.port)).build();
    }

    public static ClickHouseNode getClickHouseNode(ClickHouseProtocol protocol, Map<String, String> options) {
        String url;
        if (isCloud()) {
            Endpoint endpoint = cloudHttpEndpoint();
            options.put("password", getPassword());
            url = String.format("https://%s:%d/%s", endpoint.host, endpoint.port, getDatabase());
        } else {
            Endpoint endpoint = resolve(protocol, protocol.getDefaultPort(), true);
            url = String.format("http://%s:%d/default", endpoint.host, endpoint.port);
        }
        return ClickHouseNode.of(url, options);
    }

    public static boolean hasProxyAddress() {
        return proxyHost != null;
    }

    public static String getProxyImage() {
        return proxyImage;
    }

    public static String getProxyHost() {
        return proxyHost;
    }

    public static int getProxyPort() {
        return proxyPort;
    }

    public static Network getNetwork() {
        return network;
    }

    public static String getUsername() {
        return environment.getUser();
    }

    public static String getPassword() {
        return environment.getPassword();
    }

    public static boolean isCloud() {
        return environment.isSecure();
    }

    public static boolean isCluster() {
    	return environment.getContainerMode() == ContainerMode.CLUSTER;
    }

    @BeforeSuite(groups = {"integration"})
    public static void beforeSuite() {
        if (starter != null) {
            if (!starter.isRunning()) {
                try {
                    starter.start();
                } catch (RuntimeException e) {
                    throw new IllegalStateException(new StringBuilder()
                            .append("Failed to start docker container for integration test.\r\n")
                            .append("To use an existing server, set TEST_CLICKHOUSE_CONTAINER=none ")
                            .append("and TEST_CLICKHOUSE_HOST. See ")
                            .append("https://github.com/ClickHouse/clickhouse-java#testing")
                            .toString(), e);
                }
            }
            if (starter.isRunning()) {
                createDatabaseOnServers();
            }
            return;
        }

        if (isCloud() && environment.isLocalDatabase()) {
            if (!runQuery("CREATE DATABASE IF NOT EXISTS `" + getDatabase() + "`")) {
                throw new RuntimeException("Failed to create database for testing.");
            }
        }
    }

    @AfterSuite(groups = {"integration"})
    public static void afterSuite() {
        if (starter != null) {
            starter.stop();
        }

        if (isCloud() && environment.isLocalDatabase() && starter == null) {
            if (!runQuery("DROP DATABASE IF EXISTS `" + getDatabase() + "`")) {
                LOGGER.warn("Failed to drop database for testing.");
            }
        }
    }

    public static String getDatabase() {
        return environment.getDatabase();
    }

    private static void createDatabaseOnServers() {
        String database = getDatabase();
        Exception lastFailure = null;
        for (int attempt = 1; attempt <= 10; attempt++) {
            try {
                starter.createDatabase(database, getUsername(), getPassword());
                return;
            } catch (Exception e) {
                lastFailure = e;
                LOGGER.warn("Creating database {} failed on attempt {}", database, attempt);
                try {
                    Thread.sleep(2000L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        throw new RuntimeException("Failed to create database " + database, lastFailure);
    }

    public static boolean runQuery(String sql) {
        LOGGER.info("runQuery: (\"{}\")", sql);
        ClickHouseNode server = getClickHouseNode(ClickHouseProtocol.HTTP, isCloud(), ClickHouseNode.builder().build());
        String uri = server.getBaseUri();

        try {
            URL serverURL = new URL(uri);
            LOGGER.info("sending request to {} (uri={})", serverURL, uri);
            byte[] postData = sql.getBytes(StandardCharsets.UTF_8);
            String authorization = Base64.getEncoder()
                    .encodeToString((getUsername() + ":" + getPassword()).getBytes(StandardCharsets.UTF_8));
            for (int attempts = 0; attempts < 10; attempts++) {
                HttpURLConnection httpConn = (HttpURLConnection) serverURL.openConnection();
                try {
                    httpConn.setRequestMethod("POST");
                    httpConn.setDoOutput(true);
                    httpConn.setRequestProperty("Authorization", "Basic " + authorization);
                    httpConn.setFixedLengthStreamingMode(postData.length);

                    try (OutputStream out = httpConn.getOutputStream()) {
                        out.write(postData, 0, postData.length);
                        out.flush();
                    }

                    if (httpConn.getResponseCode() == HttpURLConnection.HTTP_OK) {
                        return true;
                    }
                } finally {
                    httpConn.disconnect();
                }
            }
        } catch (Exception e) {
            LOGGER.error("failed to run query", e);
        }

        return false;
    }

    /**
     * Waits until each replica of the test cluster returns {@code expectedRows} rows of
     * {@code system.<table>} that match {@code condition}. Does nothing outside cluster mode.
     * Uses {@link ClickHouseClient}, which resolves to the HTTP client when that module is on the classpath.
     */
    public static void waitForAllReplicas(String table, String condition, int expectedRows) {
        if (!isCluster()) {
            return;
        }
        ClickHouseNode server = getClickHouseNode(ClickHouseProtocol.HTTP, isCloud(), ClickHouseNode.builder().build());
        try (ClickHouseClient client = ClickHouseClient.newInstance(ClickHouseProtocol.HTTP)) {
            waitForAllReplicas(table, condition, expectedRows, sql -> matchingRowCounts(client, server, sql));
        }
    }

    /**
     * Same check as {@link #waitForAllReplicas(String, String, int)}. {@code query} runs the
     * replica SQL and returns one matching-row count per replica host.
     */
    public static void waitForAllReplicas(String table, String condition, int expectedRows, ReplicaQuery query) {
        if (!isCluster()) {
            return;
        }
        String sql = "SELECT hostName() AS host, toInt64(countIf(" + condition + ")) AS matching_rows"
                + " FROM clusterAllReplicas('" + ClusterClickHouseContainerStarter.CLUSTER_NAME + "', system." + table
                + ") GROUP BY host";
        waitForReplicaCounts(sql, ClusterClickHouseContainerStarter.NODE_COUNT, table, condition, expectedRows, query);
    }

    /**
     * Same check as {@link #waitForAllReplicas(String, String, int, ReplicaQuery)} on the replicas of the ClickHouse
     * Cloud service (cluster {@code default}). Each replica counts its own rows, so a replica with an empty
     * {@code system.<table>} returns 0. There is no fixed replica count: {@code clusterAllReplicas} fails when a
     * replica of the cluster does not answer, and each attempt checks the replicas that the cluster has at that time.
     * Does nothing outside ClickHouse Cloud.
     */
    public static void waitForAllCloudReplicas(String table, String condition, int expectedRows, ReplicaQuery query) {
        if (!isCloud()) {
            return;
        }
        String sql = "SELECT matching_rows FROM clusterAllReplicas('default', view(SELECT toInt64(countIf("
                + condition + ")) AS matching_rows FROM system." + table + "))";
        waitForReplicaCounts(sql, 0, table, condition, expectedRows, query);
    }

    /**
     * Runs {@code sql} until each row it returns is {@code expectedRows}, and it returns {@code replicaCount} rows
     * (0: one row or more).
     */
    private static void waitForReplicaCounts(String sql, int replicaCount, String table, String condition,
            int expectedRows, ReplicaQuery query) {
        String state = "";
        for (int attempt = 1; attempt <= REPLICA_CHECK_ATTEMPTS; attempt++) {
            try {
                long[] counts = query.matchingRowCounts(sql);
                state = Arrays.toString(counts);
                if (hasRowsOnAllReplicas(counts, replicaCount, expectedRows)) {
                    return;
                }
            } catch (Exception e) {
                state = e.getMessage();
            }
            try {
                Thread.sleep(REPLICA_CHECK_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        Assert.fail("Expected " + expectedRows + " rows matching [" + condition + "] in system." + table + " on all "
                + (replicaCount > 0 ? replicaCount + " " : "") + "replicas, but got " + state);
    }

    private static long[] matchingRowCounts(ClickHouseClient client, ClickHouseNode server, String sql)
            throws ClickHouseException {
        try (ClickHouseResponse response = client.read(server).query(sql).executeAndWait()) {
            List<Long> counts = new ArrayList<>();
            for (ClickHouseRecord record : response.records()) {
                counts.add(record.getValue(1).asLong());
            }
            long[] result = new long[counts.size()];
            for (int i = 0; i < result.length; i++) {
                result[i] = counts.get(i);
            }
            return result;
        }
    }

    private static boolean hasRowsOnAllReplicas(long[] counts, int replicaCount, int expectedRows) {
        if (replicaCount > 0 ? counts.length != replicaCount : counts.length == 0) {
            return false;
        }
        for (long count : counts) {
            if (count != expectedRows) {
                return false;
            }
        }
        return true;
    }

    /**
     * Runs the replica-check SQL from {@link #waitForAllReplicas(String, String, int, ReplicaQuery)}.
     */
    @FunctionalInterface
    public interface ReplicaQuery {
        long[] matchingRowCounts(String sql) throws Exception;
    }

    private static Endpoint resolve(ClickHouseProtocol protocol, int port, boolean applyOverride) {
        if (starter != null) {
            int containerPort = (port == ClickHouseProtocol.HTTP.getDefaultPort())
                    ? ClickHouseContainerStarter.HTTP_PORT
                    : port;
            return new Endpoint(starter.getHost(), starter.getMappedPort(containerPort));
        }
        if (applyOverride) {
            String override = environment.portOverride(protocol);
            if (override != null) {
                port = Integer.parseInt(override);
            }
        }
        return new Endpoint(environment.getHost(), port);
    }

    private static Endpoint cloudHttpEndpoint() {
        if (starter != null) {
            int port = ClickHouseProtocol.HTTP.getDefaultSecurePort();
            return new Endpoint(starter.getHost(), starter.getMappedPort(port));
        }
        String override = environment.portOverride(ClickHouseProtocol.HTTP);
        int port = override != null ? Integer.parseInt(override) : ClickHouseProtocol.HTTP.getDefaultSecurePort();
        return new Endpoint(environment.getHost(), port);
    }

    private static final class Endpoint {
        private final String host;
        private final int port;

        private Endpoint(String host, int port) {
            this.host = host;
            this.port = port;
        }
    }
}
