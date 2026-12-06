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
     * and before the first insert. Does nothing when the tests do not run on a cluster. In cluster mode, the test
     * fails after about 10 s if the table does not show in {@code system.replicas} of each replica.
     *
     * @param client client that created the table in its default database, with the default (replicated) engine
     * @param table  table name as in {@code CREATE TABLE}, without the database; one pair of surrounding
     *               backquotes is removed
     */
    public static void waitForTableOnAllReplicas(Client client, String table) {
        String name = table.length() > 1 && table.startsWith("`") && table.endsWith("`")
                ? table.substring(1, table.length() - 1) : table;
        ClickHouseServerForTest.waitForAllReplicas("replicas",
                "database = '" + client.getDefaultDatabase() + "' AND table = '" + name + "' AND is_readonly = 0", 1,
                sql -> client.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());
    }
}
