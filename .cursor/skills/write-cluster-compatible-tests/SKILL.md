---
name: write-cluster-compatible-tests
description: Write and fix ClickHouse integration tests in clickhouse-java so they pass under TEST_CLICKHOUSE_CONTAINER=cluster (3-replica cluster behind nginx with Keeper and a Replicated test database). Use when adding or fixing integration tests in client-v2, jdbc-v2, or clickhouse-client, or when a cluster run fails with ON CLUSTER errors, missing tables, missing rows, missing users/roles, or missing query_log entries, or a ClickHouse Cloud run finds no metadata for a database or table that the test just created.
---

# Write Cluster-Compatible Integration Tests

In cluster mode (`TEST_CLICKHOUSE_CONTAINER=cluster`), `ClusterClickHouseContainerStarter` starts 3 ClickHouse replicas (`clickhouse-1..3`, shard `s1`, cluster `test_cluster`), 1 `clickhouse-keeper`, and 1 `nginx` reverse proxy that routes each HTTP/TCP request to any replica.

`cluster_quorum.xml` sets `<default_table_engine>ReplicatedMergeTree</default_table_engine>` and `<insert_quorum>3</insert_quorum>` for the `default` user.

## Core Rule: `Replicated` Database vs. `Atomic` Database

How DDL must be written depends on **which database** the test targets:

| Database used by test | Engine in cluster mode | Table `CREATE` / `DROP` | Table `ENGINE` |
| --- | --- | --- | --- |
| `ClickHouseServerForTest.getDatabase()` (standard for `client-v2` / `jdbc-v2`) | `Replicated` | **Never** use `ON CLUSTER` (`Code: 80: ON CLUSTER is not allowed for Replicated database`) | Omit `ENGINE` (uses `ReplicatedMergeTree` default) or set `ReplicatedMergeTree` when `isCluster()` |
| `default` database | `Atomic` | **Must** use `onCluster()` (`ON CLUSTER 'test_cluster'`) | Omit `ENGINE` or set `ReplicatedMergeTree` when `isCluster()` |
| Custom DB created by test (`CREATE DATABASE db` + `onCluster()`) | `Atomic` | **Must** use `onCluster()` on `CREATE/DROP DATABASE` and every `CREATE/DROP TABLE` inside it | Omit `ENGINE` or set `ReplicatedMergeTree` when `isCluster()` |

### Why this matters

- `ClickHouseContainerStarter.createDatabase` creates `ClickHouseServerForTest.getDatabase()` on every node with `ENGINE = Replicated(...)`. ClickHouse replicates all DDL inside that database automatically and rejects `ON CLUSTER` with `INCORRECT_QUERY`.
- `TestDataSet.getCreateTableSql`:
  - Inside `ClickHouseServerForTest.getDatabase()`, call `dataSet.getCreateTableSql(table, null, isCluster())` and `DROP TABLE IF EXISTS <table> SYNC` (no `onCluster()`).
  - Inside `default` (or a custom `Atomic` DB), call `dataSet.getCreateTableSql(table, getClusterName())` and `DROP TABLE IF EXISTS <table>` + `onCluster()` + `SYNC`.

### Choosing the Table Engine

- Prefer omitting `ENGINE = ...` (`CREATE TABLE t (id Int32, ...) ORDER BY id`); single-node uses `MergeTree` and cluster uses `ReplicatedMergeTree`.
- When an explicit engine is required (e.g., `ReplacingMergeTree`), select the replicated variant in cluster mode:
  ```java
  String engine = isCluster() ? "ReplicatedReplacingMergeTree" : "ReplacingMergeTree";
  ```
- Avoid `ENGINE = MergeTree` or `ENGINE = Memory` for multi-statement tests: data inserted on one replica is invisible when `nginx` routes the `SELECT` to another replica.

### Inserting Right After `CREATE TABLE`

In the `Replicated` test database, `CREATE TABLE` can return before another replica has started the new table. An insert in that window can stay below `insert_quorum` until it times out (Code 159 with `async_insert`, else `insert_quorum_timeout`). In `client-v2` tests, wait for all 3 replicas between the `CREATE TABLE` and the first insert:

```java
client.execute("CREATE TABLE " + table + " (id Int32, name String) ORDER BY id").get();
waitForTableOnAllReplicas(client, table); // import static com.clickhouse.client.ClusterTestUtils.waitForTableOnAllReplicas
client.execute("INSERT INTO " + table + " VALUES (1, 'a')").get();
```

In `jdbc-v2` tests, use `JdbcIntegrationTest.waitForTableOnAllReplicas(table)` in the same place:

```java
stmt.execute("CREATE TABLE " + table + " (id Int32, name String) ORDER BY id");
waitForTableOnAllReplicas(table);
stmt.execute("INSERT INTO " + table + " VALUES (1, 'a')");
```

The table must be in the client's default database (for `jdbc-v2`: `getDatabase()`), with a replicated engine (the default engine, or an explicit `Replicated*MergeTree`), and not `ON CLUSTER`. Pass the bare table name, without the database and without double quotes (one pair of backquotes is accepted). Otherwise the wait fails the test after about 10 s.

### Reading Metadata Right After DDL on ClickHouse Cloud

On ClickHouse Cloud (`TEST_CLICKHOUSE_SECURE=true`), each request can also go to another replica, and a replica shows a database or table that another replica created or dropped some time later. `select_sequential_consistency=1` (`readYourWritesSettings()`) does not cover this. In `jdbc-v2`, after DDL whose result the next request reads from a system table (for example `DatabaseMetaData`), call `JdbcIntegrationTest.waitForAllCloudReplicas` (it does nothing outside Cloud):

```java
String db = getDatabase() + "_meta";
stmt.executeUpdate("DROP DATABASE IF EXISTS " + db + onCluster());
waitForAllCloudReplicas("databases", "name = " + SQLUtils.enquoteLiteral(db), 0);
stmt.executeUpdate("CREATE DATABASE " + db + onCluster());
waitForAllCloudReplicas("databases", "name = " + SQLUtils.enquoteLiteral(db), 1);
stmt.executeUpdate("CREATE TABLE " + db + ".t" + onCluster() + " (id Int32) ORDER BY id");
waitForAllCloudReplicas("tables", "database = " + SQLUtils.enquoteLiteral(db) + " AND name = 't'", 1);
```

- Start the name of a database that the test creates with `getDatabase()`: the Cloud runs share one service, so a fixed name can collide with a concurrent run, and `cloud-cleanup.yml` drops only names that start with `clickhouse_java_`.
- Wait after `CREATE DATABASE` too: else the `CREATE TABLE` can go to a replica that does not have the database yet.
- When a test drops and creates the same name again, also wait after the `DROP`: else a replica that has not yet applied the earlier `DROP` still shows the old table, and the wait after `CREATE TABLE` passes too early.
- The condition is SQL: write each name as a string literal (`SQLUtils.enquoteLiteral`). Every replica of the service must answer the check; the wait fails the test after 100 attempts (at least 10 s) if a replica does not match.

## Users, Roles, Profiles, and Grants

The cluster uses a Keeper-backed `<replicated>` user directory that propagates asynchronously across replicas.

1. Use unique names per test (e.g., random suffix) and clean up in `finally`.
2. After `CREATE USER`, `CREATE ROLE`, `CREATE SETTINGS PROFILE`, or `GRANT`, wait for all 3 replicas before using or dropping them:

```java
client.execute("CREATE USER " + user + " IDENTIFIED BY '" + password + "'").get().close();
waitForAllReplicas("users", "name = '" + user + "'", 1,
        sql -> client.queryAll(sql).stream().mapToLong(r -> r.getLong("matching_rows")).toArray());
```

(In `clickhouse-client` / `jdbc-v2` tests with `HttpURLConnection`/v1 client on classpath, the 3-arg `BaseIntegrationTest.waitForAllReplicas(table, condition, expectedRows)` also works.)

## `SYSTEM` Commands and System Tables

- **Flushing logs:** Append `onCluster()` so every replica flushes before querying `system.query_log`:
  ```java
  client.execute("SYSTEM FLUSH LOGS" + onCluster()).get().close();
  ```
- **Querying node-local system tables (`system.query_log`, `system.processes`):** Use `clusterAllReplicas(...)` when `isCluster()` so you find the query regardless of which replica handled it:
  ```java
  String from = isCluster()
          ? "clusterAllReplicas('" + getClusterName() + "', system.query_log)"
          : "system.query_log";
  ```

## Tests Requiring Single-Server Affinity

Skip tests with `if (isCloud() || isCluster())` when they depend on hitting the exact same ClickHouse instance across separate requests:

- Server-side HTTP `session_id` / `session_check` / `CREATE TEMPORARY TABLE`
- WireMock or single-endpoint tests where `nginx` / cluster routing does not apply

## Verification

Run targeted integration tests against the cluster setup before finishing:

```bash
# If clickhouse-client test helpers (e.g. TestDataSet, BaseIntegrationTest) changed:
mvn -q --no-transfer-progress --batch-mode -pl clickhouse-client -DskipTests install

# Run targeted cluster integration tests:
TEST_CLICKHOUSE_CONTAINER=cluster TEST_CLICKHOUSE_IMAGE_VERSION=25.8 \
  mvn --no-transfer-progress --batch-mode --projects client-v2 \
  -Dit.test="MyClusterTest" -DfailIfNoTests=false -DskipUTs=true verify
```
