package com.clickhouse.jdbc;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.data.ClickHouseVersion;
import com.clickhouse.logging.Logger;
import com.clickhouse.logging.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.Properties;

public abstract class JdbcIntegrationTest extends BaseIntegrationTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(JdbcIntegrationTest.class);

    public static final String WAIT_ASYNC_SETTING_KEY = DriverProperties.serverSetting(ServerSettings.WAIT_ASYNC_INSERT);
    public static final String WAIT_QUERY_SETTING_KEY = DriverProperties.serverSetting(ServerSettings.WAIT_END_OF_QUERY);
    public static final String ASYNC_INSERT_SETTING_KEY = DriverProperties.serverSetting(ServerSettings.ASYNC_INSERT);

    public String getEndpointString() {
        return getEndpointString(isCloud());
    }

    public String getEndpointString(boolean includeDbName) {
        return "jdbc:ch:" + (isCloud() ? "" : "http://") +
                ClickHouseServerForTest.getClickHouseAddress(ClickHouseProtocol.HTTP, false) + "/" + (includeDbName ? ClickHouseServerForTest.getDatabase() : "");
    }

    public Connection getJdbcConnection() throws SQLException {
        return getJdbcConnection((Properties) null);
    }

    public Connection getJdbcConnection(Map<String, Object> propertiesMap) throws SQLException {
        Properties config = new Properties();
        if (propertiesMap != null && !propertiesMap.isEmpty()) {
            config.putAll(propertiesMap);
        }
        return getJdbcConnection(config);
    }

    public Connection getJdbcConnection(Properties properties) throws SQLException {
        Properties info = new Properties();
        info.setProperty("user", "default");
        info.setProperty("password", ClickHouseServerForTest.getPassword());

        if (properties != null) {
            info.putAll(properties);
        }

        info.putIfAbsent(ClientConfigProperties.DATABASE.getKey(), getDatabase());
        readYourWritesSettings().forEach((name, value) -> info.putIfAbsent(DriverProperties.serverSetting(name), value));

        return new ConnectionImpl(getEndpointString(), info);
    }

    protected static String getDatabase() {
        return ClickHouseServerForTest.getDatabase();
    }

    @Override
    protected boolean runQuery(String query) {
        runQuery(query, new Properties());
        return true;
    }

    protected void runQuery(String query, Properties connProperties) {
        try (Connection connection = getJdbcConnection(connProperties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute(query);
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }


    protected boolean earlierThan(int major, int minor) {
        String serverVersion = getServerVersion();
        if (serverVersion == null) {
            return false;
        }

        String[] parts = serverVersion.split("\\.");
        if (parts.length < 2) {
            return false;
        }

        try {
            int serverMajor = Integer.parseInt(parts[0]);
            int serverMinor = Integer.parseInt(parts[1]);
            return serverMajor < major || (serverMajor == major && serverMinor < minor);
        } catch (NumberFormatException e) {
            return false;
        }
    }

    protected String getServerVersion() {
        try (ConnectionImpl connection = (ConnectionImpl) getJdbcConnection()) {
            return connection.getServerVersion();
        } catch (SQLException e) {
            return null;
        }
    }

    protected boolean isVersionMatch(String versionExpression) {
        return ClickHouseVersion.of(getServerVersion()).check(versionExpression);
    }

    /**
     * Uses a client-v2 {@link Client} for the replica check. The v1 {@link com.clickhouse.client.ClickHouseClient}
     * implementation is not on this module's classpath.
     */
    protected static void waitForAllReplicas(String table, String condition, int expectedRows) {
        if (!isCluster()) {
            return;
        }
        try (Client client = newReplicaCheckClient()) {
            BaseIntegrationTest.waitForAllReplicas(table, condition, expectedRows, replicaQuery(client));
        }
    }

    /**
     * Waits until each replica of the ClickHouse Cloud service returns {@code expectedRows} rows of
     * {@code system.<table>} that match {@code condition}. On Cloud, each request can go to another replica, and a
     * replica shows a database or table that another replica created or dropped some time later;
     * {@link #readYourWritesSettings()} does not cover this. Call it after DDL whose result a later request reads
     * from a system table. Does nothing outside ClickHouse Cloud: in cluster mode, {@code ON CLUSTER} DDL waits for
     * the replicas. Every replica must answer the check. The test fails after 100 attempts (at least 10 s) if a
     * replica does not match.
     */
    protected static void waitForAllCloudReplicas(String table, String condition, int expectedRows) {
        if (!ClickHouseServerForTest.isCloud()) {
            return;
        }
        try (Client client = newReplicaCheckClient()) {
            int replicaCount = client.queryAll(
                    "SELECT toInt32(count()) AS replicas FROM system.clusters WHERE cluster = 'default'")
                    .get(0).getInteger("replicas");
            ClickHouseServerForTest.waitForAllReplicas("default", replicaCount, table, condition, expectedRows,
                    replicaQuery(client));
        }
    }

    private static Client newReplicaCheckClient() {
        ClickHouseNode node = ClickHouseServerForTest.getClickHouseNode(ClickHouseProtocol.HTTP,
                ClickHouseServerForTest.isCloud(), ClickHouseNode.builder().build());
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), ClickHouseServerForTest.isCloud())
                .setUsername(ClickHouseServerForTest.getUsername())
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .build();
    }

    private static ClickHouseServerForTest.ReplicaQuery replicaQuery(Client client) {
        return sql -> client.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray();
    }

    /**
     * Waits until each replica of the test cluster has started {@code table} in the test database: a replica is
     * read-only until it has started the table. Call it after {@code CREATE TABLE} and before the first insert.
     * Does nothing when the tests do not run on a cluster. In cluster mode, the test fails after about 10 s if a
     * replica does not show the table as started in {@code system.replicas}.
     *
     * @param table table name as in {@code CREATE TABLE}, in the test database, without the database; one pair of
     *              surrounding backquotes is removed
     */
    protected static void waitForTableOnAllReplicas(String table) {
        String name = table.length() > 1 && table.startsWith("`") && table.endsWith("`")
                ? table.substring(1, table.length() - 1) : table;
        waitForAllReplicas("replicas",
                "database = '" + getDatabase() + "' AND table = '" + name + "' AND is_readonly = 0", 1);
    }
}
