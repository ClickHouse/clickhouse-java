# ClickHouse JDBC Integration Guide

## Preface 

This document describes usage of  **JDBC Driver V2** (`jdbc-v2`, published as `com.clickhouse:clickhouse-jdbc`). Here you will find information about different aspects of ClickHouse JDBC Driver integration (authentication, configuration, operations, etc) and about internal logic and mechanics of the driver. Treat this document as a guide of how to use driver for different use cases. Library documentation, however, stays single source of truth.


**Important:** Please read [integration-index.md](integration-index.md) to get over overview of `clickhouse-java` project as library and its components.

### Architecture in one line 

Every JDBC `Connection` wraps a `client-v2` [`Client`](../client-v2/src/main/java/com/clickhouse/client/api/Client.java) internally. JDBC is not a separate protocol stack — it is a `java.sql.*` facade over the Java Client.

```
    Application -> ConnectionImpl -> (Client + HTTP pool) -> ClickHouse
```

### Configuration References 

This guide names only the properties relevant to each step. The exhaustive lists live in [`DriverProperties`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/DriverProperties.java), [`ClientConfigProperties`](../client-v2/src/main/java/com/clickhouse/client/api/ClientConfigProperties.java), and the official docs. Configuration splits into two groups:
- **Init configuration** — set once via the JDBC URL or `Properties`: endpoint, connection pool size, authentication, TLS. Covered in Steps 1–3.
- **Operation configuration** — set per statement or as connection defaults: fetch size, timeouts, batch behavior, dedup tokens. Covered in Steps 4–6. 

- Property routing (see [`DriverProperties`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/DriverProperties.java)): if a property is a JDBC-specific driver property it is handled by the driver; **all other properties are forwarded to `ClientConfigProperties`**.
- Property descriptions: `Driver#getPropertyInfo` returns each client and driver property with its default value and a description. Each constant of `DriverProperties` and `ClientConfigProperties` has its description in a `@com.clickhouse.client.api.internal.ConfigDescription` annotation. At build time, the annotation processor in `clickhouse-annotation-processor` generates `DriverPropertiesDescriptions` and `ClientConfigPropertiesDescriptions` with the maps of these descriptions. The build fails when a constant has no description.

### Maven Artifacts

The driver is published to Maven Central as [**`com.clickhouse:clickhouse-jdbc`**](https://mvnrepository.com/artifact/com.clickhouse/clickhouse-jdbc).

Two distributions are published under the same artifact:

- **Standard artifact** (default, no classifier) — the driver together with its dependencies declared as ordinary transitive Maven dependencies. Recommended for managed builds in which the application controls the dependency tree.
- **Shaded artifact** (`all` classifier) — a single self-contained archive that bundles and **relocates** most third-party dependencies. Recommended when transitive dependencies cannot be managed.

---

## Integration path at a glance

Work through these steps in order. Each one covers a different aspect of the integration. "Common Pitfalls" highlights key considerations and potential dangers.

| # | Step                                                                             | Core decision |
|---|----------------------------------------------------------------------------------|---------------|
| 1 | [Instantiation strategy](#step-1--instantiation-strategy)                        | Connection lifecycle, pooling, and workload identification |
| 2 | [Authentication](#step-2--authentication)                                        | Which auth mechanism and how to configure it via URL/Properties |
| 3 | [Transport & connectivity](#step-3--transport--connectivity-tls-proxies-timeouts) | TLS/mTLS, proxies, timeouts, health checks |
| 4 | [Formats under the hood](#step-4--formats-under-the-hood)                        | What the driver does internally; when JDBC is not enough |
| 5 | [Read operations & tuning](#step-5--read-operations--tuning)                     | `ResultSet` streaming; type mapping; heavy-read tuning |
| 6 | [Write operations & tuning](#step-6--write-operations--tuning)                   | Batch vs RowBinary beta; heavy-ingest tuning; idempotency |
| 7 | [Metadata & schema discovery](#step-7--metadata--schema-discovery)               | `DatabaseMetaData`, `ResultSetMetaData`, type mapping |

---

## Step 1 — Instantiation strategy

**Goal:** decide the lifecycle of a JDBC `Connection` and how you pool connections.

### What the JDBC objects are

| Object | Class | Role |
|--------|-------|------|
| `Connection` | [`ConnectionImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/ConnectionImpl.java) | Wraps one `Client`; manages config and delegates to HTTP |
| `Statement` | [`StatementImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/StatementImpl.java) | Execute raw SQL strings |
| `PreparedStatement` | [`PreparedStatementImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/PreparedStatementImpl.java) | Parameterized SQL with `?` placeholders |
| Writer statement | [`WriterStatementImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/WriterStatementImpl.java) | Streaming RowBinary insert |
| `ResultSet` | [`ResultSetImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/ResultSetImpl.java) | Row-by-row streaming of query results |
| `Driver` | [`Driver`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/Driver.java) | Registers `jdbc:clickhouse:` and `jdbc:ch:` URLs |

### Configuration

JDBC interactions start with creating a `Connection` object via `Driver.connect()` and there are only two ways to configure connection and other components: pass a `Properties` or add to connection URL (see format below).

**JDBC URL format**:
```
jdbc:clickhouse://[host][:port][/[path/]database][?param=value&...]
jdbc:clickhouse:https://host:8443/mydb?ssl=true
jdbc:ch://localhost:8123/default
```

```java
public Connection createConnection() throws SQLException {
    Properties props = new Properties();
    props.setProperty("user", "default");
    props.setProperty("password", "secret");
    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8123/default", props);
}
```

Prefer `Properties` over embedding credentials in the URL. URL/Properties parsing is handled by [`JdbcConfiguration`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/internal/JdbcConfiguration.java); programmatic setup is available via [`DataSourceImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/DataSourceImpl.java).

#### User configuration

When an application expects external users to provide connection configuration, build an adaptation layer between the application and the JDBC driver properties to decouple your system from changes in the JDBC driver. Having this layer also helps with migrating to new versions and resolving compatibility issues. Always separate your application or connector configuration (such as common properties across connectors like `host`, `username`, and credentials) from the JDBC driver properties; otherwise, resolving name collisions and handling upgrades can become very problematic in the future. It is also important to document how the JDBC driver can be configured by users and where to find driver configuration references ([`DriverProperties`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/DriverProperties.java) and [`ClientConfigProperties`](../client-v2/src/main/java/com/clickhouse/client/api/ClientConfigProperties.java)).

**Important**
Pin  properties values by setting them at last configuration step for next two reasons: 
- Prevent behavior change with future upgrade of the library. If property is deprecated - then review will show it. Even if default value is fine for you, it make sense to pin it. 
- Prevent users override important configuration. It is also recommended to whitelist user configurable properties and document them (give reference to the driver documentation, too).

```java
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.jdbc.DriverProperties;

public Properties toDriverProperties(UserConnectorConfig userConfig) {
    Properties props = new Properties();

    // 1. Copy user-supplied driver properties (if allowed by the service)
    if (userConfig.getDriverProps() != null) {
        props.putAll(userConfig.getDriverProps());
    }

    // 2. Map common service-level properties to driver properties
    //    (can be adjusted on driver upgrades without changing UserConnectorConfig)
    props.setProperty(ClientConfigProperties.USER.getKey(), userConfig.getUsername());
    props.setProperty(ClientConfigProperties.PASSWORD.getKey(), userConfig.getPassword());
    props.setProperty(DriverProperties.SECURE_CONNECTION.getKey(), String.valueOf(userConfig.isSsl()));

    // 3. Enforce pin internal properties to prevent system overload (this step should be always last to override user set properties)
    props.setProperty(ClientConfigProperties.CLIENT_NAME.getKey(), "my-service/1.0");
    props.setProperty(ClientConfigProperties.HTTP_MAX_OPEN_CONNECTIONS.getKey(), "10");
    props.setProperty(ClientConfigProperties.CONNECTION_REQUEST_TIMEOUT.getKey(), "10000");

    return props;
}
```

**Security Note:** Always validate input for configuration. The JDBC driver verifies its own configuration, but some user-provided values can still be semantically invalid or unsafe for your environment (for example, do not let users reconfigure `client_name` or set unbounded connection/buffer limits).

### Server and Client Settings

Both forward through URL/Properties:

```java
public Connection createConfiguredConnection() throws SQLException {
    Properties props = new Properties();
    props.setProperty("user", "default");
    props.setProperty(com.clickhouse.jdbc.DriverProperties.serverSetting("max_execution_time"), "60");   // server setting
    props.setProperty("max_open_connections", "20");  // client setting
    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8123/default", props);
}
```

Client expect that server settings has prefix `clickhouse_setting_` in name and
handles them separately. Client (therefore JDBC Driver) will throw an exception then unknown parameter is passed.

Per-statement server settings:
- Available via `Statement` method like `Statement.setQueryTimeout(...)`.
- Can be in SQL `SETTINGS` clause (makes SQL not portable).
- Can be set by unwrapping `Statement` to library class and using `com.clickhouse.jdbc.StatementImpl.getLocalSettings`.


### Init configuration — pool sizing and threading

Because each `Connection` wraps a `Client` with its own HTTP pool, the client-level `max_open_connections` (default 10) forwards through. Two layers of pooling exist:

- **JDBC connection pool** (your responsibility) — controls how many `Connection` objects (and thus `Client` instances) exist.
- **HTTP pool per connection** — `max_open_connections` forwarded to `ClientConfigProperties`.

### Workload identification & client name

In production environments, a single ClickHouse cluster is often shared across diverse workloads: user-facing web services, streaming ingestion pipelines, ETL batch jobs, BI reporting dashboards (e.g., Superset, Tableau, Grafana), and ad-hoc analytics. When queries fail, time out, or consume excessive memory (`MEMORY_LIMIT_EXCEEDED`), identifying the originating application or workload is essential for fast troubleshooting, root-cause analysis, and resource attribution. Besides it gives very good statistics about usage.

#### Setting client name

Use a structured format such as `<application-name>/<version>` or `<application-name>:<workload-type>/<version>` (for example, `order-service/1.2.0` or `etl-worker:cdc/2.0.1`).

There are three ways to configure client identification in JDBC:

**1. Connection Properties or JDBC URL** (static setup for the connection or pool):

```java
import com.clickhouse.client.api.ClientConfigProperties;

public Connection createIdentifiedConnection() throws SQLException {
    Properties props = new Properties();
    props.setProperty("user", "default");
    props.setProperty("password", "secret");
    // Identify application workload in system.query_log (http_user_agent)
    props.setProperty(ClientConfigProperties.CLIENT_NAME.getKey(), "order-service/1.2.0");
    // Alternatively pass as string key:
    // props.setProperty("client_name", "order-service/1.2.0");

    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8123/default", props);
}
```

Or directly via JDBC URL query parameters:

```
jdbc:clickhouse://localhost:8123/default?client_name=order-service/1.2.0
```

**2. Standard JDBC `setClientInfo`** (dynamic per-connection or per-task setup):

When sharing pooled connections across different worker threads or tasks, set the application name dynamically on the borrowed connection before executing work:

```java
import com.clickhouse.jdbc.ClientInfoProperties;

public void executeWorkloadTask(Connection conn, String taskName) throws SQLException {
    // Dynamically tag the connection before executing queries
    conn.setClientInfo(ClientInfoProperties.APPLICATION_NAME.getKey(), "order-service:" + taskName + "/1.2.0");
    // Standard JDBC property name "ApplicationName" is also supported:
    // conn.setClientInfo("ApplicationName", "order-service:" + taskName + "/1.2.0");

    try (Statement stmt = conn.createStatement();
         ResultSet rs = stmt.executeQuery("SELECT count() FROM orders")) {
        // process query results
    }
}
```

#### How it is observed on the server (`User-Agent` header)

The JDBC driver communicates over HTTP and passes the client name as the leading segment of the HTTP `User-Agent` header. The driver automatically appends the JDBC driver version, the client version, and a comment group with detected frameworks (e.g. Apache Spark, as `fw`), the Java version (`lv`), the operating system (`os`), the CPU architecture (`arch`), and the HTTP client (`hc`: `ahc_` and the Apache HttpClient version):

```text
order-service/1.2.0 jdbc-v2/0.12.0 clickhouse-java-v2/0.12.0 (lv:java/17.0.2; os:Linux; arch:amd64; hc:ahc_5.6.4)
```

To add key/value pairs to the comment group of the header, set the `client_id_metadata` property (for example, `client_id_metadata=fv=flink/2.0.0,api=table` gives `(fv:flink/2.0.0; api:table; lv:java/17.0.2; os:Linux; arch:amd64; hc:ahc_5.6.4)`).

Always identify the application with the client name (`client_name` or `ApplicationName`). Do not set a custom `User-Agent` HTTP header for this: it replaces the application part of the header, including `jdbc-v2/<version>`.

> **CRITICAL SERVER OBSERVATION NOTE:**
> In ClickHouse's `system.query_log` and `system.processes`, HTTP requests record this information in the **`http_user_agent`** column. The `client_name` column in `system.query_log` is populated **only** for native TCP protocol connections. Always query `http_user_agent` when troubleshooting JDBC applications.

#### Finding workloads in `system.query_log`

Use the following queries on ClickHouse to troubleshoot and monitor application workloads:

**Find recent queries and execution metrics for a specific application:**
```sql
SELECT
    event_time,
    query_id,
    query_duration_ms,
    memory_usage,
    read_rows,
    read_bytes,
    result_rows,
    http_user_agent,
    query
FROM system.query_log
WHERE type = 'QueryFinish'
  AND http_user_agent LIKE '%order-service%'
  AND event_time >= now() - INTERVAL 1 HOUR
ORDER BY event_time DESC
LIMIT 100;
```

**Find failed queries and exceptions for a workload:**
```sql
SELECT
    event_time,
    query_id,
    exception_code,
    exception,
    http_user_agent,
    query
FROM system.query_log
WHERE type = 'ExceptionWhileProcessing'
  AND http_user_agent LIKE '%order-service%'
  AND event_time >= now() - INTERVAL 24 HOUR
ORDER BY event_time DESC
LIMIT 50;
```

**Aggregate workload resource consumption across all applications:**
```sql
SELECT
    extract(http_user_agent, '^([^ ]+)') AS workload,
    count() AS query_count,
    round(avg(query_duration_ms), 2) AS avg_duration_ms,
    round(quantile(0.95)(query_duration_ms), 2) AS p95_duration_ms,
    round(max(query_duration_ms), 2) AS max_duration_ms,
    formatReadableSize(sum(memory_usage)) AS total_memory,
    formatReadableQuantity(sum(read_rows)) AS total_read_rows,
    countIf(type = 'ExceptionWhileProcessing') AS error_count
FROM system.query_log
WHERE event_time >= now() - INTERVAL 24 HOUR
  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
GROUP BY workload
ORDER BY query_count DESC;
```

**Inspect active running queries (`system.processes`):**
```sql
SELECT
    query_id,
    elapsed,
    memory_usage,
    http_user_agent,
    query
FROM system.processes
WHERE http_user_agent LIKE '%order-service%';
```

**Query across a cluster:**
```sql
SELECT
    hostName() AS host,
    event_time,
    query_id,
    query_duration_ms,
    memory_usage,
    http_user_agent,
    query
FROM clusterAllReplicas('default', system.query_log)
WHERE type = 'QueryFinish'
  AND http_user_agent LIKE '%order-service%'
  AND event_time >= now() - INTERVAL 1 HOUR
ORDER BY event_time DESC
LIMIT 100;
```

### Common Pitfalls

<common-pitfalls>
- **CONSTRAINT:** Never share a `Connection` across threads. It causes data races — it is not thread-safe.
- **No connection pool** means a new `Client` + HTTP pool warm-up on every `getConnection()` — high latency.
- **Over-sized JDBC pool × per-connection HTTP pool** can multiply into far more server connections than expected. Size both deliberately.
- **`Connection.close()`** closes the underlying `Client` and its HTTP pool — expected when returning to a pool.

</common-pitfalls>

See [integration-testing.md — Connecting](integration-testing.md#connecting) for tests that verify pool sizing (`max_open_connections`) and connection release under load.

### Decisions

| Question | Recommended answer |
|----------|--------------------|
| How many connections? | **One per concurrent thread of work**, obtained from a pool. |
| Short- or long-lived? | Let a **connection pool** (HikariCP, DBCP, container-managed) manage lifetime; borrow and return. |
| Thread-safe? | **No** — `Connection` is *not* thread-safe. **CONSTRAINT:** Never share one across threads. |
| Own pool needed? | **Yes** — **CONSTRAINT:** Use a standard JDBC connection pool. Each `Connection` still owns an HTTP pool via its internal `Client`. |

---

## Step 2 — Authentication

**Goal:** choose exactly one primary authentication mechanism and pass it through the JDBC URL or `Properties`. The driver forwards these to the underlying client, whose `CredentialsManager` rejects mixed mechanisms.

> This section is intentionally self-contained (it mirrors the [Java Client guide](integration-client.md#step-2--authentication) but with **JDBC URL / `Properties` configuration**). For the full reference, see [authentication.md](authentication.md).

### Option A — Basic (username + password)

```java
public Connection createBasicAuthConnection() throws SQLException {
    Properties props = new Properties();
    props.setProperty("user", "default");
    props.setProperty("password", "secret");
    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8123/default", props);
}
```

### Option B — Token / bearer

Pass the token as a client property; it forwards to the underlying client's token auth:

```java
public Connection createTokenAuthConnection() throws SQLException {
    Properties props = new Properties();
    props.setProperty("access_token", "my_access_token");
    // or: props.setProperty("bearer_token", "my_access_token");
    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8123/default", props);
}
```

#### JWT Authentication (ClickHouse Cloud)

> **Main Documentation:** See [JWT Authentication in ClickHouse Cloud](https://clickhouse.com/docs/concepts/features/security/external-authenticators/jwt) and [JDBC JWT Authentication](https://clickhouse.com/docs/integrations/language-clients/java/jdbc#jwt-authentication).

- **Cloud-Only Feature:** JWT authentication is a **ClickHouse Cloud-only** feature. ClickHouse Cloud dynamically creates **ephemeral users** derived from token claims.
- **User-to-Service Authentication:** JWT authentication is designed for **user-to-service** authentication patterns.
- **Service-to-Service Recommendation:** Using JWT for **service-to-service** communication is **not recommended** because JWT tokens have a short lifespan and require frequent refreshing.
- **No Standard JDBC Token Update:** In standard JDBC, there is **no standard API or mechanism to update authentication tokens on active `Connection` instances**. Pooled JDBC connections are long-lived and initialized with static connection properties. While you can unwrap the underlying Java Client via `connection.unwrap(ConnectionImpl.class).getClient().updateBearerToken(...)` (see [JDBC JWT Authentication](https://clickhouse.com/docs/integrations/language-clients/java/jdbc#jwt-authentication)), this is non-standard for JDBC applications. For JDBC service applications, standard username/password authentication is recommended.

### Option C — Mutual TLS (client certificate)

```java
public Connection createMtlsConnection() throws SQLException {
    Properties props = new Properties();
    props.setProperty("ssl", "true");
    props.setProperty("ssl_authentication", "true");
    props.setProperty("sslcert", "/path/to/client.crt");
    props.setProperty("ssl_key", "/path/to/client.key");
    props.setProperty("sslrootcert", "/path/to/ca.crt"); // if server cert is self-signed
    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8443/default", props);
}
```

A trust store may be used instead: `trust_store`, `key_store_password`, `key_store_type`.

### Option D — Custom headers (proxies / gateways)

For OAuth gateways, custom authentication proxies, or API gateway configurations, inject arbitrary HTTP headers via connection properties using `DriverProperties.httpHeader(...)` (or the `http_header_<NAME>` property prefix):

```java
import com.clickhouse.jdbc.DriverProperties;

public Connection createCustomHeadersConnection() throws SQLException {
    Properties props = new Properties();
    props.setProperty("user", "default");
    props.setProperty("password", "secret");
    props.setProperty(DriverProperties.httpHeader("X-API-Key"), "my_custom_api_key");
    // or directly: props.setProperty("http_header_X-API-Key", "my_custom_api_key");
    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8123/default", props);
}
```

### Common Pitfalls

<common-pitfalls>
- **CONSTRAINT:** Do not mix auth mechanisms (password *and* token). It throws a misconfiguration error when the connection is created.
- **mTLS requires HTTPS** (`ssl=true` + port 8443) and a valid cert/key pair; a missing root CA for self-signed servers fails the handshake.
- **Credentials embedded in the JDBC URL** leak into logs and connection-pool config dumps — use `Properties`.

</common-pitfalls>

See [integration-testing.md — Configuration](integration-testing.md#configuration) for what to verify when testing authentication end-to-end (boundary/invalid values, certificate acceptance).

### Decisions

| Question | Guidance |
|----------|----------|
| Which mechanism? | Password for most deployments; `access_token`/`bearer_token` for gateway-fronted or cloud setups; mTLS for certificate-based zero-trust; custom headers for API gateways. |
| Credentials in URL or Properties? | **Properties** — keeps secrets out of URLs and logs. |
| Behind an auth proxy? | Prefer token auth (Option B) or custom headers via `http_header_<NAME>` (Option D). |

---

## Step 3 — Transport & connectivity (TLS, proxies, timeouts)

**Goal:** make the driver reach the server reliably. The driver delegates TLS and proxy handling to the underlying client; configure via URL/Properties.

### TLS / mTLS / proxies

| Scenario | Property / URL parameter                                                     |
|----------|------------------------------------------------------------------------------|
| Enable HTTPS | `ssl=true` + port 8443 or use `https` in connection URL                      |
| Self-signed server cert | `sslrootcert=/path/to/ca.crt`                                                |
| Client certificate (mTLS) | `sslcert`, `ssl_key`, `ssl_authentication=true`                              |
| Trust store | `trust_store`, `key_store_password`, `key_store_type`                        |
| HTTP proxy | `proxy_type=http`, `proxy_host`, `proxy_port`, `proxy_user`, `proxy_password` |

See [examples/jdbc SSLExamples](../examples/jdbc/src/main/java/com/clickhouse/examples/jdbc/SSLExamples.java) and [authentication.md](authentication.md). See also [integration-testing.md — Test Environment](integration-testing.md#test-environment) for testing across protocols, hosts, and ClickHouse versions.

### Health check

```java
public boolean checkConnectionHealth(Connection conn, int timeoutSeconds) throws SQLException {
    if (!conn.isValid(timeoutSeconds)) {
        // trigger recovery logic, mark service unhealthy, or fail fast
        return false;
    }
    return true;
}
```

**Note** 
This check can be used to wake up idle ClickHouse Cloud instance. 

### Common Pitfalls

<common-pitfalls>
- **Timeouts too aggressive** for heavy analytical queries cause spurious failures — align `max_execution_time` / `setQueryTimeout` with expected duration.
- **Proxy credentials omitted** on authenticated proxies produce opaque connection failures.

</common-pitfalls>

See [integration-testing.md — Connecting](integration-testing.md#connecting) for connection-timeout and concurrency test scenarios to cover.
---

## Step 4 — Formats under the hood

**Goal:** understand how JDBC handles format selection internally and how to configure custom formats like `JSONEachRow`.

JDBC uses the client's format selection mechanism under the hood. By default, the driver sends `X-ClickHouse-Format: RowBinaryWithNamesAndTypes` for query execution:

| Operation | Internal format | Notes |
|-----------|-----------------|-------|
| Query (`executeQuery`) | `RowBinaryWithNamesAndTypes` | Converted to JDBC `ResultSet` rows |
| Simple INSERT via `Statement` | SQL text | `INSERT INTO t VALUES (...)` |
| `PreparedStatement` INSERT | SQL text or RowBinary | RowBinary when `beta.row_binary_for_simple_insert=true` |
| Writer statement INSERT | RowBinary | Streaming binary writer |
| Batch INSERT | Multi-row SQL rewrite or RowBinary | Depends on statement shape |

### Format Selection and SQL `FORMAT` Clauses

The response format can be configured using the `format` connection property (`ClientConfigProperties.INPUT_OUTPUT_FORMAT` or `"format"`).

**Important for ClickHouse 26.8+:**
- On ClickHouse 26.8+, the request format header sent by the driver (`X-ClickHouse-Format`) takes priority over a `FORMAT` clause written in the SQL query string.
- By default, the driver sends `format=RowBinaryWithNamesAndTypes`.
- To read JSON in JDBC, the recommended approach is setting `format=JSONEachRow` in connection properties along with `jdbc_json_parser_factory`.
- Setting `format=` (empty string) or `null` to do not send anything:
  - Setting `format=` omits the `X-ClickHouse-Format` request header, allowing explicit SQL `FORMAT` clauses written in query strings to take effect.
  - **Caveat:** For any statement without an explicit SQL `FORMAT` clause, the server falls back to its `default_format` (`TabSeparated`). Because JDBC `ResultSet` only consumes `RowBinaryWithNamesAndTypes` and `JSONEachRow`, such queries fail with a `SQLException`.
  - `DatabaseMetaData` operations (e.g. `getTables()`, `getColumns()`) are not affected by the `format` property: they pin `RowBinaryWithNamesAndTypes` on the statements they run internally.

### Usage of `JSONEachRow` in JDBC

JDBC V2 supports streaming `JSONEachRow` responses as standard `ResultSet` instances. This feature is opt-in, is in beta, and requires configuring a `JsonParserFactory`. The parser of the factory decides the Java class of each value.

The driver has only the `JsonParserFactory` interface and the two factories (`JacksonJsonParserFactory`, `GsonJsonParserFactory`), not the JSON libraries: Jackson and Gson are `provided` dependencies. Add `com.fasterxml.jackson.core:jackson-databind` (2.11 or a later 2.x version) or `com.google.code.gson:gson` (2.8.9 or later) to the application. The `clickhouse-jdbc` `all` jar has neither library.

1. **Configure Driver Properties:**
   Set `jdbc_json_parser_factory` (`DriverProperties.JSON_PARSER_FACTORY`) to the fully-qualified class name of a `JsonParserFactory` implementation (such as `JacksonJsonParserFactory` or `GsonJsonParserFactory`).
   Set `format` (`ClientConfigProperties.INPUT_OUTPUT_FORMAT`) to `"JSONEachRow"`.

```java
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.data_formats.JacksonJsonParserFactory;
import com.clickhouse.jdbc.DriverProperties;

public Properties createJsonEachRowProperties() {
    Properties props = new Properties();
    props.setProperty(DriverProperties.JSON_PARSER_FACTORY.getKey(), JacksonJsonParserFactory.class.getName());
    props.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "JSONEachRow");
    return props;
}
```

2. **Execute Query and Process ResultSet:**

```java
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

public void readJsonEachRowResultSet(Connection conn) throws Exception {
    try (Statement stmt = conn.createStatement();
         ResultSet rs = stmt.executeQuery("SELECT id, name, payload FROM events ORDER BY id")) {
        while (rs.next()) {
            int id = rs.getInt("id");
            String name = rs.getString("name");
            Object payload = rs.getObject("payload"); // returns parser-native List/Map
        }
    }
}
```

3. **Check the number classes of the parser:**
   - `JacksonJsonParserFactory` reads a `Decimal` value with a fraction as `Double`, and the value can lose precision with no error. For exact values, set `clickhouse_setting_output_format_json_quote_decimals=1` and do not set `json_disable_number_quoting` (it sets that setting back to `0`), or use `GsonJsonParserFactory`.
   - `ResultSet.getObject(...)` converts each value to the class of the type taken from the first row, so read numbers with `getBigDecimal` or `getString` (`getLong` and `getInt` do not check the range).
   - With the `clickhouse-jdbc` `all` jar of version `0.11.3` and earlier, use `JacksonJsonParserFactory`: those jars relocate the Gson references, so `GsonJsonParserFactory` fails with `NoClassDefFoundError`.

See also example [application in repo](../examples/jdbc-v2-json-processors), and the [JSONEachRow Result Sets](https://clickhouse.com/docs/integrations/language-clients/java/jdbc#jsoneachrow) section of the JDBC docs.

### When JDBC's format contract is not enough

| Goal | JDBC approach | Better alternative |
|------|---------------|--------------------|
| Simple CRUD / reporting | Standard JDBC — sufficient | — |
| Bulk ingest (millions of rows) | Batch `PreparedStatement` + RowBinary beta | Java Client stream insert |
| Complex type handling | `getObject()` with type map | Java Client POJO/binary readers |
| Export to a file format | Not supported via ResultSet (ResultSet requires `RowBinaryWithNamesAndTypes` or `JSONEachRow`; text formats like CSV fail) | Java Client with format selection (`conn.unwrap(ConnectionImpl.class).getClient()`) |
| BI tool integration | JDBC is the right choice | — |

### Hybrid usage: dropping down to the Java Client

If you need maximum ingest throughput, specific binary formats, or POJO serialization, but your application is fundamentally built on JDBC, you can extract the underlying `Client` from the `Connection`.

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.jdbc.ConnectionImpl;

public void insertStreamViaHybridClient(Connection conn, InputStream dataStream) throws Exception {
    // Unwrap the JDBC connection to get the native Java Client
    Client client = conn.unwrap(ConnectionImpl.class).getClient();

    // Use native Java Client streaming capabilities while sharing the underlying HTTP connection pool
    InsertSettings settings = new InsertSettings().compressClientRequest(true);
    try (InsertResponse response = client.insert("events", dataStream, ClickHouseFormat.JSONEachRow, settings).get()) {
        // handle response metrics or confirmation
    }
}
```

This hybrid approach allows you to use standard JDBC for simple CRUD and metadata, while using the native Java Client for bulk ingest or custom data processing.

### Common Pitfalls

<common-pitfalls>
- **Format selection scope** — format selection can be configured via connection properties (`format=JSONEachRow` or setting `jdbc_json_parser_factory`), but standard JDBC `ResultSet` requires compatible row formats (`RowBinaryWithNamesAndTypes` or `JSONEachRow`). Other wire formats like `Native` or `Parquet` require dropping down to the Java Client.
- **Row-oriented output only** — no column-oriented or parallel block consumption.
- **No `WITH TOTALS` row** — a `ResultSet` has no totals row, because the server does not write it in the binary formats or `JSONEachRow`, and the driver raises no error. Use `WITH ROLLUP` (one key) or `GROUPING SETS ((key1, key2), ())` and select `grouping(...)` to find the grand total row, or read a `JSON` response through the Java Client ([Reading Totals](https://clickhouse.com/docs/integrations/language-clients/java/client#reading-totals)).
- **Type mapping layer** may lose precision or structure for complex types.
- **Text INSERT overhead** — default SQL-based inserts are slower than binary streaming. Use the [Java Client](integration-client.md) for maximum throughput.

</common-pitfalls>

See [integration-testing.md — Fetching Data](integration-testing.md#fetching-data) and [Loading Data](integration-testing.md#loading-data) for data-format test scenarios to cover.
---

## Step 5 — Read operations & tuning

**Goal:** read `ResultSet` rows correctly (especially ClickHouse-specific types) and tune heavy reads.

### General interface

```java
public void readEvents(Connection conn) throws SQLException {
    try (Statement stmt = conn.createStatement();
         ResultSet rs = stmt.executeQuery(
             "SELECT id, name, created_at FROM events LIMIT 1000")) {

        while (rs.next()) {
            long id = rs.getLong("id");
            String name = rs.getString("name");
            Timestamp created = rs.getTimestamp("created_at");
            // process row data
        }
    }
}
```

**Key classes:**

| Class | Role |
|-------|------|
| [`StatementImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/StatementImpl.java) | Execute queries, manage timeouts and cancellation |
| [`ResultSetImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/ResultSetImpl.java) | Row-by-row result streaming |
| [`PreparedStatementImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/PreparedStatementImpl.java) | Parameterized queries |

### Reading ClickHouse-specific types

```java
public void readSpecialTypes(ResultSet rs) throws SQLException {
    String uuid = rs.getString("uuid_col");
    BigDecimal decimal = rs.getBigDecimal("decimal_col");
    LocalDateTime timestamp = rs.getObject("ts_col", LocalDateTime.class); // java.time

    Map<String, Class<?>> typeMap = Collections.singletonMap("UInt64", BigInteger.class);
    BigInteger bigNum = (BigInteger) rs.getObject("big_num", typeMap);     // custom mapping

    Array array = rs.getArray("tags");                                     // Array
    Struct tuple = (Struct) rs.getObject("point");                         // Tuple
}
```

### PreparedStatement internals

[`ConnectionImpl#prepareStatement`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/ConnectionImpl.java) selects how the `?` values are sent:
- [`WriterStatementImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/WriterStatementImpl.java) sends the rows in RowBinary format. The driver uses it only when `beta.row_binary_for_simple_insert=true` and the statement is an `INSERT INTO <table> [(columns)] VALUES (?, ...)` with one `VALUES` list of only `?` values, into a table (not a table function).
- [`PreparedStatementImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/PreparedStatementImpl.java) puts the `?` values into the SQL text on the client side. The driver uses it for all other statements: `SELECT`, `INSERT ... SELECT`, a literal, a function or an expression in `VALUES`, more than one `VALUES` list.

The same rule applies to `executeBatch()`.

### Decimal parameters in queries

In the SQL text, `setBigDecimal()` and `setObject()` write a `BigDecimal` without quotes, with `BigDecimal.toString()`. ClickHouse reads an unquoted number with a decimal point or an exponent, or one that does not fit in 64 bits, as `Float64` (15–17 significant digits). Thus, `WHERE col_decimal < ?` can give a wrong result for high-precision `Decimal` columns. A `?` that is a full value in `INSERT INTO ... VALUES (?, ?)` keeps the full precision.

Send the value as a string and cast it to the type of the column. The expression keeps its `Decimal` type, also in `SELECT` and in arithmetic:

```java
public List<BigDecimal> findBelowThreshold(Connection conn, BigDecimal threshold) throws SQLException {
    String sql = "SELECT col_decimal FROM test_table WHERE col_decimal < CAST(? AS Decimal(38, 10))";
    List<BigDecimal> results = new ArrayList<>();
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
        // toPlainString() prevents scientific notation (for example 1E+20)
        ps.setString(1, threshold.toPlainString());
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                results.add(rs.getBigDecimal(1));
            }
        }
    }
    return results;
}
```

`toDecimal128(?, S)` and `toDecimal256(?, S)` with `setString()` also work. Without a cast, a string value works only in a comparison with a `Decimal` column. With the [Java Client](integration-client.md), a typed query parameter such as `{threshold:Decimal(38, 10)}` keeps the full precision. For details, see [Decimal and Float64 Values in Queries](https://clickhouse.com/docs/integrations/language-clients/java/jdbc#decimal-and-float64-values-in-queries).

### Operation configuration — tuning heavy reads

| Setting | Property / method | Notes                              |
|---------|-------------------|------------------------------------|
| Response compression | `compress=true` (default) | Server-side LZ4 / ZSTD             |
| Max execution time | `max_execution_time` | Server-side query timeout          |
| Max result rows | `jdbc_use_max_result_rows=true` | Enforce server `max_result_rows`   |
| Query timeout | `Statement.setQueryTimeout(seconds)` | JDBC-level timeout                 |
| Result-set auto-close | `jdbc_resultset_auto_close=true` (default) | Close previous result on new query |
| Fetch size | `Statement.setFetchSize(n)` | Streaming batch-size hint          |

**Tip:** enforce row limits in SQL (`LIMIT n`). With `jdbc_use_max_result_rows` disabled, the driver stops reading at the limit but the server may still send remaining data.

### Closing a result set before the end

If the application closes a `ResultSet` before it reads all rows, the driver reads the rest of the response and discards it. The same applies to `Statement#close()`. Apache HttpClient does this so that the pool can use the HTTP connection again. The server does not stop the query: it sends the full result. Thus, for a large result, `close()` can take as long as the full query.

To make this time short:

- Add `LIMIT` to the query when the application needs only some rows.
- Set a limit on the server:
  - `Statement#setMaxRows` with `jdbc_use_max_result_rows=true`: the driver sends `max_result_rows` with `result_overflow_mode = 'break'`, and the server stops after the block in which the result gets to the limit. Without this property, `setMaxRows` limits only the rows of the `ResultSet`, and `close()` reads the full result.
  - `Statement#setQueryTimeout(seconds)`: the driver sends `max_execution_time`, and the server stops the query after this time. With `async=true`, the driver does not send `max_execution_time`, and `close()` reads the full result.
- To stop a query that runs, call `Statement#cancel()` while the `ResultSet` closes. The driver sends `KILL QUERY` with the query ID (without the session ID), and the server stops the query:

```java
try (Statement stmt = conn.createStatement();
     ResultSet rs = stmt.executeQuery("SELECT * FROM events")) {
    while (rs.next()) {
        // process row data
        if (noMoreRowsNeeded()) {
            CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> {
                try {
                    stmt.cancel();
                } catch (SQLException e) {
                    throw new CompletionException(e);
                }
            });
            rs.close(); // reads the rest of the response until the server stops the query
            cancel.join();
            break;
        }
    }
}
```

- Call `cancel()` at the same time as `close()`, not before it. While the application does not read, the server waits until it can write the next data, and it can stop the query only after this write. A `cancel()` before `close()` then waits up to `http_send_timeout` (default 30 seconds) of the server, and `close()` then fails with an `SQLException`.
- `cancel()` uses a second connection of the pool (`max_open_connections`, default `10`).
- `KILL QUERY` stops a query only on the server that gets it. When a load balancer sends the connections of the pool to more than one server, set the connection property `jdbc_cluster_name`: then `cancel()` sends `KILL QUERY ON CLUSTER`.

### Read Specific Features 

#### `FINAL`

There is a need sometime to use [`FINAL`](https://clickhouse.com/docs/reference/statements/select/from#final-modifier) modifier for select a query without modifying this query (common for tools accepting raw SQL from user). In this case server setting `final=1` should be set via connection configuration or before executing statement (see [Server  and Client Settings](#Server-and-Client-Settings)

#### Sequential Consistency 

When reading data from cluster it may happen that `SELECT` reaches replica that has not replicated recently written data. In such cases queries can have setting `select_sequential_consistency = 1` . For more information see [documentation](https://clickhouse.com/docs/get-started/migrate/postgres/appendix#sequential-consistency). 

**Warning** 
Avoid using this option until absolutely needed. This setting puts pressure on inter-server communication and will slow down other operations. 

### Best practices

<best-practices>
- **Always use `LIMIT`** for exploratory queries.
- **Set a query timeout** to prevent hung queries.
- **Use try-with-resources** for `Connection`, `Statement`, `ResultSet`.
- **Prefer `PreparedStatement`** for repeated / parameterized queries.
- **Map large integers**: `jdbc_type_mappings=UInt64=java.math.BigInteger`.
- **Use `getObject(column, Class)`** for `java.time` types instead of legacy getters.
- **Off load data processing from read** when reading big chunks of data. Server may timeout on write if read is too slow.  

</best-practices>
### Common Pitfalls

<common-pitfalls>
- **`getInt()` on `UInt64`/`Int128`** overflows — use `getBigDecimal`/`BigInteger` or a custom mapping.
- **`setBigDecimal()` in a query condition** can lose precision — the value is a `Float64` literal; use `CAST(? AS Decimal(P, S))` with `setString()` ([Decimal parameters in queries](#decimal-parameters-in-queries)).
- **`getString()` on `Float64`** uses `Double.toString()` — for example `1.0E-4` and `1.0E7`, not the text of the server (`0.0001`, `10000000`).
- **Complex types** (`Array`, `Tuple`, `Map`, `Nested`, `Variant`, `Dynamic`, geometry) require `getObject()`/`getArray()`, not primitive getters.
- **Scrollable/updatable result sets are unsupported** — forward-only, read-only.
- **No server-side cursors** — the server streams the full result set.
- **Some frameworks materialize all rows** even though the driver streams — watch memory.

</common-pitfalls>

See [integration-testing.md — Fetching Data](integration-testing.md#fetching-data) for read-path test scenarios to cover (data types, formats, failure handling).
---

## Step 6 — Write operations & tuning

**Goal:** choose an insert path, tune batching, and make retries idempotent. ClickHouse has **no transactions** — every statement auto-commits immediately.

### Insert paths

**Simple INSERT via `Statement`:**

```java
public void insertDirect(Connection conn) throws SQLException {
    try (Statement stmt = conn.createStatement()) {
        stmt.executeUpdate("INSERT INTO events (id, name) VALUES (1, 'click'), (2, 'house')");
    }
}
```

**Batched INSERT via `PreparedStatement`:**

```java
public void insertEventsBatch(Connection conn, List<Event> events) throws SQLException {
    if (events.isEmpty()) {
        return;
    }

    try (PreparedStatement ps = conn.prepareStatement(
            "INSERT INTO events (id, name, created_at) VALUES (?, ?, ?)")) {
        for (Event event : events) {
            ps.setLong(1, event.getId());
            ps.setString(2, event.getName());
            ps.setObject(3, event.getCreatedAt());
            ps.addBatch();
        }
        ps.executeBatch();
    }
}
```

**RowBinary streaming insert (beta):** enable `beta.row_binary_for_simple_insert=true` so simple `INSERT INTO t VALUES (?, ?, ?)` statements serialize as RowBinary via [`WriterStatementImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/WriterStatementImpl.java) instead of SQL text.

Bind each value with the setter of a Java type that holds all values of the column type, for example `setInt` for `Int32`, `setLong` for `Int64` and `UInt32`, `setObject` with a `BigInteger` for `UInt64` and wider types, `setBigDecimal` for `Decimal`, and `setObject` with a `UUID` for `UUID`. Casts between different types are the responsibility of the application. The two insert paths are different here:

- With the RowBinary writer, the driver knows the column types of the table. It writes a `String` only to a `String`, `FixedString`, `Enum8`, `Enum16`, `JSON`, `Dynamic` or `Variant` column (also in `Nullable`, `LowCardinality` and `SimpleAggregateFunction`). For a column of another type, `setString`, `setNString` and the `setObject` methods with a non-`null` `String` throw `SQLException`. This check is only for the value of the column itself, not for the elements of an `Array`, `Tuple` or `Map`. It is also not done for the text of `setAsciiStream`, `setUnicodeStream`, `setCharacterStream`, `setNCharacterStream` and `setURL`: the writer parses that text for an integer, `Float32`, `Float64`, `Decimal`, `UUID` or `Time` column, and `addBatch` throws `SQLException` for other types.
- With SQL text, the driver does not know the column types. It sends a `String` as a quoted literal, and the server converts it to the column type with its own rules. Thus a `String` such as `"18446744073709551615"` is accepted for a `UInt64` column, a number that is out of the range of the column type can be wrapped (`"300"` for a `UInt8` column is stored as `44`), and a `String` that the server cannot parse (for example `"-1"` for an unsigned column) fails on the server.

```java
public Connection createRowBinaryInsertConnection() throws SQLException {
    Properties props = new Properties();
    props.setProperty("user", "default");
    props.setProperty("password", "secret");
    // switch using row binary writer for inserts
    props.setProperty("beta.row_binary_for_simple_insert", "true");
    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8123/default", props);
}
```

### Operation configuration — tuning heavy writes

| Setting | Property / method | Notes |
|---------|-------------------|-------|
| Batch inserts | `PreparedStatement.addBatch()` / `executeBatch()` | Multi-row rewrite for eligible INSERTs |
| RowBinary writer | `beta.row_binary_for_simple_insert=true` | Binary path for simple `VALUES (?, ?, ?)` |
| Client compression | `decompress=true` | LZ4-compress insert payload |
| HTTP compression | `client.use_http_compression=true` | Content-Encoding on the HTTP layer |
| Async insert | `async_insert=1` (server setting) | Server-side insert buffering |

When using the RowBinary writer for inserts, you can combine it with async inserts (`async_insert=1` and optionally `wait_async_insert=1`) to achieve very high-throughput, low-latency ingestion. The RowBinary format is efficient for bulk data transfer, while async insert lets the server buffer and process inserts in the background, enabling the client to proceed without blocking on disk writes.

**How this helps:**
- **Lower client-side latency:** The JDBC driver streams RowBinary-encoded data directly to the server; with async insert enabled, the server acknowledges receipt quickly, decoupling the client from storage latency.
- **Higher throughput:** The combination is ideal for ingest-heavy workloads—batches or streaming ETL—because the client isn't forced to wait for each insert to be durably stored before proceeding.
- **Optimized network and server utilization:** RowBinary reduces payload size and overhead, async insert handles bursty/high-rate loads by buffering, and both together reduce insert round-trip costs.

**Example: Batched, streaming async insert using RowBinary**

```java
public void asyncRowBinaryInsert(Connection conn, List<Event> events) throws SQLException {
    if (events.isEmpty()) {
        return;
    }
    try (PreparedStatement ps = conn.prepareStatement(
            "INSERT INTO events (id, name, created_at) " +
            "SETTINGS async_insert=1, wait_async_insert=1 VALUES (?, ?, ?)")) {
        for (Event event : events) {
            ps.setLong(1, event.getId());
            ps.setString(2, event.getName());
            ps.setObject(3, event.getCreatedAt());
            ps.addBatch();
        }
        ps.executeBatch();
    }
}
```

This leverages the JDBC driver's RowBinary streaming (when `beta.row_binary_for_simple_insert=true` is set) *plus* async server-side processing, so your application can ingest large volumes with minimal response-time overhead.

> **Tip:** For the best results on very high-volume pipelines, adjust both server async insert settings (see [ClickHouse docs](https://clickhouse.com/docs/en/operations/settings/settings#async_insert)) and the client's connection/HTTP pool size and streaming/chunking properties.
> 
> **Caution:** Remember that with async insert, success response means "data accepted for processing" — not yet "written." Use `wait_async_insert=1` to wait for commit, and deduplication tokens if retrying inserts to avoid duplicates.

### Idempotency — deduplication token

JDBC does not expose `insert_deduplication_token` as a first-class API. Three ways to use it:

**SQL `SETTINGS` clause** (per statement):

```java
public void insertWithPerStatementDedup(Connection conn, String token) throws SQLException {
    try (Statement stmt = conn.createStatement()) {
        stmt.executeUpdate(
            "INSERT INTO events SETTINGS insert_deduplication_token = '" + token + "' VALUES (1, 'a')");
    }
}
```

**2. Switch to the Java Client** for per-insert token control via `InsertSettings.setDeduplicationToken(...)`.

See [integration-client.md — deduplication token](integration-client.md#idempotency--deduplication-token) for semantics and requirements, and [integration-testing.md — Loading Data](integration-testing.md#loading-data) for how to verify the token is set correctly and honored.


**Async inserts** 
ClickHouse supports "async inserts", which allow inserts to buffer on the server side (`async_insert=1`), returning control to the client before the data is fully written to disk. **Caveat:** The insert operation may report success even though the data is not yet persisted, and you *cannot* reliably check row count in statistics to confirm completion.

**To ensure the insert is actually complete and data is committed, the only supported option is to use `wait_async_insert=1` in the SQL SETTINGS clause.** This makes the server wait for the buffered insert to finish before acknowledging the operation:

```java
public void safeAsyncInsert(Connection conn) throws SQLException {
    try (Statement stmt = conn.createStatement()) {
        stmt.executeUpdate(
            "INSERT INTO events SETTINGS async_insert=1, wait_async_insert=1 VALUES (1, 'a')");
    }
}
```

> **Note:** Inserts using async mode may interact with deduplication. If your workflow is retry-prone or idempotency is required, always set an explicit deduplication token (see prior section) in `insert_deduplication_token`. This avoids duplicate inserts if the first async INSERT is still being processed when a retry occurs.

**Summary:**  
- Never rely on server statistics/row count to determine async insert completion.
- Use `wait_async_insert=1` to guarantee data is committed before continuing.
- For deduplication, combine `insert_deduplication_token` with async inserts as needed (`SETTINGS async_insert=1, wait_async_insert=1, insert_deduplication_token = 'your_token'`).

### Failure Handling 

#### Retriable Operations

Most operations retried by the JDBC driver are **network-level failures** — for example, timeouts, connection drops, and intermediate transport errors.  
The underlying Java Client (`client-v2`) already implements robust automatic retry logic for such network and transient issues, so in almost all cases **explicit retry logic in application code is unnecessary**.

Some server-side errors, however, may also be transient and suitable for retry, depending on the use case:

- **Execution timeout errors**: If a query fails due to a timeout (e.g., server-side `max_execution_time` or too aggressive timeout settings), the operation may be retried with adjusted settings or after a backoff delay.
- **Schema mismatch errors** (see below): When the table schema changes between requests (causing errors such as "UNABLE TO READ ALL DATA"), retrying the operation after refreshing the schema can resolve the problem.
- **Server overloads or resource spikes**: Very occasionally, a server might return a retryable error indicating temporary overload; review the exception chain for details.

> **Best Practice:**  
> - Trust the client's network retry strategy for network or I/O failures.
> - For retrying queries after **server-side errors**, examine the exception code and context to determine whether a retry makes sense — especially for timeouts, schema mismatches, or temporary overloads.
> - Avoid blanket retries of all `SQLException`s, since some are non-retriable (invalid SQL, authentication failure, etc.), and indiscriminate retrying can produce duplicate writes if idempotency is not ensured.

See below for how to detect and handle schema mismatch errors specifically.

#### Schema mismatch

When working with a ClickHouse cluster, you may encounter errors if the table schema changes unexpectedly between queries or ingestion. While most JDBC applications escape this because generated SQL typically matches the current schema, dynamic ingestion workflows or custom binary writers (like RowBinary insert streams) are particularly sensitive.

**Typical error:**  
A schema change — such as adding, removing, or altering a column — can result in ingestion failures with errors like:

- **ClickHouse Error Code 33 — "UNABLE TO READ ALL DATA"**:  
  This error appears when the data sent from the client does not match the expected table schema on the server (column count, order, or types are incompatible).  
  - For example, if you use a RowBinary writer and the schema is out of sync, ClickHouse cannot parse the incoming data block, resulting in this error.
  - Code 33 may be reported as a generic SQL or framework exception, and the actual ClickHouse error details are accessible when a `com.clickhouse.client.api.ServerException` is present in the exception's cause chain.

**Detection & Handling:**
- **Detection:**  
  Error Code 33 signals that ClickHouse could not read all required data — most often due to a schema drift or column mismatch between the client and ClickHouse table.  
  While the JDBC driver preserves `com.clickhouse.client.api.ServerException` in the cause chain of `SQLException` (and copies its code to `SQLException.getErrorCode()` on direct wraps), higher-level frameworks (such as Spring `DataAccessException` or Hibernate `JDBCException`), connection pools, or async execution (`ExecutionException`) often wrap exceptions in multiple layers. Walk the full `getCause()` chain to locate `ServerException` and inspect its error code and message.
- **Best practices for handling:**  
  1. **Catch and walk the full exception cause chain.**  
     - Traverse `getCause()` until you find a `ServerException` with `getCode() == 33` (or a message indicating unable to read all data), and treat it as a schema mismatch.
  2. **Proactively refresh schema.**  
     - Fetch the latest table schema using JDBC's `DatabaseMetaData` or a `DESCRIBE TABLE` query.
  3. **Regenerate SQL or update your ingestion/mapping logic.**  
     - Make sure your SQL, `PreparedStatement`, or RowBinary column mapping exactly matches the current table schema.
  4. **Retry the operation.**

**Example: Handling Error Code 33 (walking the exception cause chain)**

```java
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.metadata.TableSchema;

public void writeData(Connection conn, List<Data> data, TableSchema schema) throws Exception {
    try {
        // ... ingestion code using schema ...
    } catch (Exception ex) {
        ServerException serverEx = findServerException(ex);
        // ClickHouse code 33: CANNOT_READ_ALL_DATA (schema mismatch)
        if (serverEx != null && serverEx.getCode() == 33) {
            // Possible table schema mismatch:
            // 1. Reload schema via DatabaseMetaData or DESCRIBE TABLE
            // 2. Update SQL or RowBinary mapping as needed
            // 3. Retry with updated logic
        } else {
            throw ex; // Not a schema mismatch or ServerException was not in the cause chain
        }
    }
}

private static ServerException findServerException(Throwable t) {
    Throwable curr = t;
    for (int depth = 0; curr != null && depth < 20; depth++) {
        if (curr instanceof ServerException) {
            return (ServerException) curr;
        }
        curr = curr.getCause() == curr ? null : curr.getCause();
    }
    return null;
}
```

> **Note:** Always ensure your application's data schema matches the target table one exactly when using RowBinary or similar binary ingestion APIs. If your code holds a schema cache, invalidate it and fetch the up-to-date schema on a Code 33 error before retrying.

See [ClickHouse error codes documentation](https://clickhouse.com/docs/en/operations/error-codes/) for more on Code 33 and related scenarios.

### Best practices

<best-practices>
- **Batch inserts** — hundreds to thousands of rows per batch.
- **Enable the RowBinary beta** for simple inserts — significantly faster than SQL text rendering.
- **Use `PreparedStatement`** so the driver escapes values correctly.
- **Set deduplication tokens** on retry-prone pipelines.
- **Tune batch size** by row width; watch `system.query_log` for insert performance.

</best-practices>
### Common Pitfalls

<common-pitfalls>
- **One row per `executeUpdate()`** — HTTP overhead dominates.
- **No transactional rollback** — a failed batch may leave partial data depending on the engine.
- **Batching complex INSERT shapes** (`INSERT SELECT`, multi-table) is unsupported — use `Statement`.
- **Retrying without a dedup token** on MergeTree can create duplicates.
- **Maximum ingest throughput** is not JDBC's strength — the [Java Client](integration-client.md) stream insert is faster.
</common-pitfalls>

---

## Step 7 — Metadata & schema discovery

**Goal:** use standard JDBC metadata interfaces, backed by ClickHouse system tables, and understand type mapping.

### DatabaseMetaData

```java
public TableMetadata buildMetadataModel(Connection conn, String database, String table) throws SQLException {
    DatabaseMetaData meta = conn.getMetaData();
    TableMetadata.Builder tableMetadataBuilder = new TableMetadata.Builder()
        .setDatabase(database)
        .setTableName(table);

    try (ResultSet tables = meta.getTables(null, database, table, new String[]{"TABLE"})) {
        if (tables.next()) {
            tableMetadataBuilder.setTableType(tables.getString("TABLE_TYPE"));
        }
    }

    try (ResultSet columns = meta.getColumns(null, database, table, "%")) {
        while (columns.next()) {
            String name = columns.getString("COLUMN_NAME");
            int jdbcType = columns.getInt("DATA_TYPE");
            String chType = columns.getString("TYPE_NAME");
            tableMetadataBuilder.addColumn(name, jdbcType, chType);
        }
    }

    return tableMetadataBuilder.build();
}
```

Implemented by [`DatabaseMetaDataImpl`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/metadata/DatabaseMetaDataImpl.java). Supports catalogs, schemas, tables/views/materialized views, column metadata (JDBC codes + native type names), primary keys, and index info (sorting keys), with table types mapped from ClickHouse engines.

### ResultSetMetaData & ParameterMetaData

```java
public void inspectResultSetMetadata(ResultSet rs) throws SQLException {
    ResultSetMetaData rsMeta = rs.getMetaData();
    for (int i = 1; i <= rsMeta.getColumnCount(); i++) {
        String colName = rsMeta.getColumnName(i);
        String chType = rsMeta.getColumnTypeName(i); // exact ClickHouse type, e.g. Nullable(UInt64)
        int jdbcType = rsMeta.getColumnType(i);     // mapped JDBC type code
        // process metadata
    }
}

public int getParameterCount(PreparedStatement ps) throws SQLException {
    return ps.getParameterMetaData().getParameterCount();
}
```

### Type mapping

The driver maps ClickHouse types to JDBC types (e.g. `UInt64` → `NUMERIC`, `Tuple` → `STRUCT`); see [JDBC Type Mapping](https://clickhouse.com/docs/integrations/language-clients/java/jdbc#jdbc-type-mapping) and the [Date/Time values guide](https://clickhouse.com/docs/integrations/language-clients/java/jdbc_date_time_guide). Override defaults:


```java
public Connection createConnection() throws SQLException {
    Properties props = new Properties();
    // .. base configuration 
    props.setProperty("jdbc_type_mappings", "UInt64=java.math.BigInteger,Int128=java.math.BigInteger");

    return DriverManager.getConnection(
        "jdbc:clickhouse://localhost:8123/default", props);
}
```

### Tools summary

| Tool | Interface | Use case |
|------|-----------|----------|
| Table discovery | `DatabaseMetaData.getTables()` | List tables and views |
| Column discovery | `DatabaseMetaData.getColumns()` | Schema inspection, ORM tooling |
| Query result schema | `ResultSetMetaData` | Dynamic query handling |
| Native type name | `getColumnTypeName()` | Exact ClickHouse type |
| JDBC type code | `getColumnType()` | Standard JDBC interop |
| Custom type map | `jdbc_type_mappings` / `setTypeMap()` | Override default mappings |
| Client-side schema | `ConnectionImpl.getClient().getTableSchema()` | Advanced: reach the underlying client API |

For schema-driven POJO binding and binary format writers, use the [Java Client integration guide](integration-client.md).

### Common Pitfalls

<common-pitfalls>
- **JDBC metadata may not reflect every ClickHouse type nuance** — use `getColumnTypeName()` for the native string.
- **Default type mappings** may not match your expectations for large integers or complex types — override with `jdbc_type_mappings`.
</common-pitfalls>

---

## JDBC-specific features

| Feature | How to use |
|---------|------------|
| Application name | Set via `client_name` property, URL parameter, or `Connection.setClientInfo("ApplicationName", "my-app")` — see [Workload identification & client name](#workload-identification--client-name) |
| Schema / database | `Connection.setSchema("analytics")` or the URL path |
| Query cancellation | `Statement.cancel()` → `KILL QUERY` (optionally `ON CLUSTER` via `jdbc_cluster_name`) |
| JDBC escape syntax | `{ts '...'}`, `{d '...'}`, `{fn ...}` — translated before execution |
| Default query settings | `default_query_settings` property |
| Role management | `SET ROLE` statements (roles remembered by default) |

Key JDBC-specific properties (see [`DriverProperties`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/DriverProperties.java)):

| Property | Default | Purpose |
|----------|---------|---------|
| `ssl` | `false` | Enable HTTPS |
| `jdbc_ignore_unsupported_values` | `false` | Silently ignore unsupported JDBC calls |
| `jdbc_resultset_auto_close` | `true` | Auto-close result set on new query |
| `jdbc_use_max_result_rows` | `false` | Enforce server `max_result_rows` |
| `beta.row_binary_for_simple_insert` | `false` | RowBinary writer for simple INSERT |
| `jdbc_sql_parser` | `JAVACC` | SQL parser backend |
| `jdbc_cluster_name` | — | Cluster for `KILL QUERY ON CLUSTER` |
| `jdbc_type_mappings` | — | Custom ClickHouse → Java type overrides |
| `default_query_settings` | — | Default settings for all queries |
| `jdbc_metrics_recorder` | — | Custom `MetricsRecorder` implementation class name |
| `jdbc_metadata_use_show_statements` | `true` | `DatabaseMetaData` schemas, tables and columns via `SHOW` / `DESCRIBE` instead of `system.*` tables |
| `jdbc_multi_dimensional_array_element_type` | `true` | `Array#getBaseType()` / `getBaseTypeName()` of a multi-dimensional array return the next array level; `false` returns the innermost non-array type |


## Observability & Monitoring

The ClickHouse JDBC driver (V2) supports metrics and distributed tracing by leveraging the underlying Client V2 engine and standard JDBC application instrumentation. For detailed metric definitions, span attributes, and OpenTelemetry semantic conventions, see the [JDBC Observability Documentation](https://clickhouse.com/docs/integrations/language-clients/java/jdbc#jdbc-v2-o11y) and [Client V2 Observability Documentation](https://clickhouse.com/docs/integrations/language-clients/java/client#v2-o11y).

### Distributed Tracing & Spans

When executing JDBC statements (`executeQuery`, `executeUpdate`, `executeBatch`), distributed tracing operates across a parent-child span hierarchy:

1. **Outer JDBC / Application Span:** Created automatically by the OpenTelemetry Java Agent or APM instrumentation when intercepting `java.sql` method calls (e.g., `PreparedStatement.executeBatch()`).
2. **Client V2 Operation Span:** Created by the underlying Client V2 engine under the current active trace context (`Context.current()`). Carries ClickHouse-specific metadata such as `clickhouse.query_id`, statement text (`db.query.text`), and server execution statistics (`clickhouse.response.read_rows`, `clickhouse.response.written_rows`).
3. **Transport Request Span:** Created per HTTP POST request attempt to the ClickHouse server, recording endpoint details (`server.address`, `server.port`), HTTP status codes (`http.response.status_code`), and retry attempts.

```text
Application HTTP Request Span
  └── JDBC Statement Span (e.g., PreparedStatement.executeQuery)
      └── Client V2 Operation Span (query default)
          └── Transport Request Span (POST http://localhost:8123)
```

Because Client V2 inherits `Context.current()`, JDBC database spans automatically join the ambient trace of the surrounding HTTP or messaging context without manual context propagation.

### JDBC Auto-Instrumentation

Standard JDBC operations (`Connection`, `PreparedStatement`, `ResultSet`, `executeBatch`) are automatically tracked by Java application runtime frameworks and APM agents:

- **OpenTelemetry Java Agent:** Automatically intercepts standard JDBC method invocations, creating trace spans for database executions (`SELECT`, `INSERT`, `TRUNCATE`) with `db.system=clickhouse`, statement text, and execution timings.
- **Spring Boot & Micrometer:** Spring Data JPA repositories and `JdbcTemplate` automatically instrument database calls when Spring Boot's Micrometer Observation or Spring Actuator metrics are active.

### Configuring Driver Metrics Recorders

You can enable Client V2 operational metrics (durations, counts, retries) for JDBC connections using the `jdbc_metrics_recorder` connection property. The driver instantiates the specified class via its public no-argument constructor per connection.

```java
// Configure via JDBC URL parameter

import java.sql.Connection;
import java.sql.SQLException;

Connection createConnection(String host) throws SQLException {
    final String url = "jdbc:clickhouse://" + host + "/default?jdbc_metrics_recorder=com.clickhouse.client.api.observability.micrometer.MicrometerMetricsRecorder";

    // Or set via java.util.Properties
    Properties properties = new Properties();
    properties.setProperty("jdbc_metrics_recorder", "com.clickhouse.client.api.observability.micrometer.MicrometerMetricsRecorder");
    return DriverManager.getConnection(url, properties);
}
```

*Note: `MicrometerMetricsRecorder` is shipped with the driver, but requires `io.micrometer:micrometer-core` to be available on the application's runtime classpath.*

### Spring Boot Demo Reference

For a complete sample demonstrating JDBC driver setup and telemetry in a Spring Boot service, see the `examples/demo-spring-service` module in this repository:

- **JDBC Datasource Setup** (`src/main/resources/application.yml`): Configures `spring.datasource` with `com.clickhouse.jdbc.ClickHouseDriver` and driver properties (`jdbc_ignore_unsupported_values: true`).
- **Spring Data JPA Integration** (`com.clickhouse.examples.repository.SignalRepository`): Shows repository-based entity persistence over ClickHouse JDBC.
- **`JdbcTemplate` Utilities** (`com.clickhouse.examples.schema.ClickHouseSchemaInitializer`): Demonstrates executing DDL and exporting metric points using Spring `JdbcTemplate`.


## References

**External resources:**

| Resource | Link |
|----------|------|
| Official docs | [clickhouse.com/docs/integrations/language-clients/java/jdbc](https://clickhouse.com/docs/integrations/language-clients/java/jdbc) |
| Javadoc | [javadoc.io/doc/com.clickhouse/clickhouse-jdbc](https://javadoc.io/doc/com.clickhouse/clickhouse-jdbc) |
| Maven artifact | `com.clickhouse:clickhouse-jdbc` (use the `all` classifier for bundled dependencies) |
| Examples | [examples/jdbc](../examples/jdbc) |
| Full property reference | [`DriverProperties`](../jdbc-v2/src/main/java/com/clickhouse/jdbc/DriverProperties.java), [`ClientConfigProperties`](../client-v2/src/main/java/com/clickhouse/client/api/ClientConfigProperties.java), and [ClickHouse server settings](https://clickhouse.com/docs/operations/settings/settings) |

**Related documents in this repository:**

- [integration-index.md](integration-index.md) — choosing JDBC vs Client
- [integration-client.md](integration-client.md) — Java Client integration path
- [integration-ops.md](integration-ops.md) — operations and observability guide
- [authentication.md](authentication.md) — full authentication and TLS reference
- [features.md](features.md) — compatibility contract
- [JDBC Type Mapping](https://clickhouse.com/docs/integrations/language-clients/java/jdbc#jdbc-type-mapping) — JDBC type mapping reference
- [integration-testing.md](integration-testing.md) — integration testing recommendations and practices