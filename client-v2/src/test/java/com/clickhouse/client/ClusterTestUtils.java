package com.clickhouse.client;

import com.clickhouse.client.api.Client;

/**
 * Checks for tests that run on the test cluster ({@code TEST_CLICKHOUSE_CONTAINER=cluster}).
 */
public final class ClusterTestUtils {

    private ClusterTestUtils() {
    }

    /**
     * Waits until each replica of the test cluster has started {@code table} in the default database of
     * {@code client}: a replica is read-only until it has started the table. Call it after {@code CREATE TABLE}
     * and before the first insert. Does nothing when the tests do not run on a cluster.
     *
     * @param client client that created the table
     * @param table  name of a replicated table, without the database
     */
    public static void waitForTableOnAllReplicas(Client client, String table) {
        ClickHouseServerForTest.waitForAllReplicas("replicas",
                "database = '" + client.getDefaultDatabase() + "' AND table = '" + table + "' AND is_readonly = 0", 1,
                sql -> client.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());
    }
}
