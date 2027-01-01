package com.clickhouse.client;

import org.testng.annotations.AfterTest;
import org.testng.annotations.BeforeTest;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;

/**
 * Base class for all integration tests.
 */
public abstract class BaseIntegrationTest {
    @BeforeTest(groups = {"integration"})
    public static void setupClickHouseContainer() {
        ClickHouseServerForTest.beforeSuite();
    }

    @AfterTest(groups = {"integration"})
    public static void teardownClickHouseContainer() {
        ClickHouseServerForTest.afterSuite();
    }

    // review-lint: allow-deprecated (the ClickHouseNode of this module, not the V1 class)
    protected ClickHouseNode getSecureServer(ClickHouseProtocol protocol) {
        return ClickHouseServerForTest.getClickHouseNode(protocol, true);
    }

    // review-lint: allow-deprecated (the ClickHouseNode of this module, not the V1 class)
    protected ClickHouseNode getServer(ClickHouseProtocol protocol) {
        return ClickHouseServerForTest.getClickHouseNode(protocol, isCloud());
    }

    // review-lint: allow-deprecated (the ClickHouseNode of this module, not the V1 class)
    protected String getIpAddress(ClickHouseNode server) {
        String ipAddress = server.getHost();
        try {
            ipAddress = InetAddress.getByName(ipAddress).getHostAddress();
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException(
                    String.format(Locale.ROOT, "Not able to resolve %s to get its IP address", server.getHost()), e);
        }
        return ipAddress;
    }

    protected boolean isCloud() {
        return ClickHouseServerForTest.isCloud();
    }

    /**
     * Server settings that make a query see the inserts of earlier requests. On ClickHouse Cloud, each
     * request can go to another replica, and that replica can answer before it has the new data.
     * Empty outside ClickHouse Cloud: there, the cluster test environment waits for every replica
     * on insert ({@code insert_quorum}).
     */
    protected Map<String, String> readYourWritesSettings() {
        return isCloud() ? Collections.singletonMap("select_sequential_consistency", "1") : Collections.emptyMap();
    }

    protected String getConnectionProtocol() {
        if (isCloud()) {
            return "https";
        } else {
            return "http";
        }
    }

    protected String getPassword() {
        return ClickHouseServerForTest.getPassword();
    }

    protected boolean runQuery(String query) {
        return ClickHouseServerForTest.runQuery(query);
    }

    protected static boolean isCluster() {
        return ClickHouseServerForTest.isCluster();
    }

    /**
     * @return name of the cluster in the cluster mode, {@code null} otherwise
     */
    protected static String getClusterName() {
        return ClickHouseServerForTest.isCluster() ? "test_cluster" : null;
    }

    protected static String onCluster() {
        return ClickHouseServerForTest.isCluster() ? " ON CLUSTER '" + getClusterName() + "'" : "";
    }

    /**
     * Waits until each replica of the test cluster returns {@code expectedRows} rows of
     * {@code system.<table>} that match {@code condition}, so that the next request sees a
     * created or changed user, role, settings profile or grant on any replica.
     * {@code query} runs the replica SQL with the caller's client and returns one matching-row count
     * per replica host. Does nothing when the tests do not run on a cluster.
     */
    protected static void waitForAllReplicas(String table, String condition, int expectedRows,
            ClickHouseServerForTest.ReplicaQuery query) {
        ClickHouseServerForTest.waitForAllReplicas(table, condition, expectedRows, query);
    }

    protected boolean createDatabase(String dbName) {
        return ClickHouseServerForTest.runQuery("CREATE DATABASE IF NOT EXISTS `" + dbName + "`" + onCluster());
    }
    protected boolean dropDatabase(String dbName) {
        return ClickHouseServerForTest.runQuery("DROP DATABASE IF EXISTS `" + dbName + "`" + onCluster());
    }
}
