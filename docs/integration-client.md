# ClickHouse Java Client Integration Guide

This guide is a **end-to-end integration path** for the **Java Client V2** (`client-v2`). It is written to be used as context for building an application or a downstream integration spec: each step states the decisions you must make, how to configure them, and the common pitfalls to avoid. It is self-contained — you can work through it from the empty project to a running read/write path without other prerequisites.

### Configuration References

This guide names only the properties relevant to each step. The exhaustive lists live in [`ClientConfigProperties`](../client-v2/src/main/java/com/clickhouse/client/api/ClientConfigProperties.java), and [the official docs](https://clickhouse.com/docs/integrations/language-clients/java/client#configuration). Configuration splits into two groups:
- **Client configuration** — set once while creating client instance [Client.Builder](/client-v2/src/main/java/com/clickhouse/client/api/Client.java) This is base configuration used further in each operation by default. Covered in Steps 1–4.
- **Operation configuration** — set using operation settings class or using `com.clickhouse.client.api.Client` special method. Covered in Step 6 and 7. 


Here are examples of how each configuration approach looks in practice:

**1. Initial client configuration (`Client.Builder`):**

```java
import com.clickhouse.client.api.Client;

public Client.Builder createBaseClient() {
    return new Client.Builder()
        .addEndpoint("http://localhost:8123")
        .setUsername("default")
        .setPassword("secret")
        .setClientName("order-service/1.2.0")
        .setConnectTimeout(10, ChronoUnit.SECONDS)
        .serverSetting("max_threads", "4");
}

public Client createAnalyticsDBClient(Client.Builder baseClient) {
    return baseClient
        .setDefaultDatabase("analytics")
        .build();
}
```

**2. Runtime configuration (`Client` instance methods):**

```java
import com.clickhouse.client.api.Client;

public void applyRuntimeConfig(Client client, AppConfiguration appConf) {
    client.setDBRoles(appConf.activeRoles);
}
```

**3. Operation-level settings (`QuerySettings` and `InsertSettings`):**

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QuerySettings;

public List<GenericRecord> queryWithCustomSettings(Client client, String queryId) {
    QuerySettings settings = new QuerySettings()
        .setQueryId(queryId)
        .setDatabase("analytics")
        .setMaxExecutionTime(60)
        .serverSetting("max_threads", "8")
        .logComment("adhoc_report");

    return client.queryAll("SELECT id, name FROM events LIMIT 100", settings);
}

public void insertWithCustomSettings(Client client, List<Event> events, String deduplicationToken) throws Exception {
    if (events.isEmpty()) {
        return;
    }

    InsertSettings settings = new InsertSettings()
        .setDatabase("analytics")
        .setDeduplicationToken(deduplicationToken)
        .serverSetting("async_insert", "1");

    try (InsertResponse response = client.insert("events", events, settings).get()) {
        // handle response metrics or confirmation
    }
}
```


### Maven Artifacts

The client is published to Maven Central as [`com.clickhouse:client-v2`](https://central.sonatype.com/artifact/com.clickhouse/client-v2).

Two distributions are published under the same artifact:

- **Standard artifact** (default, no classifier) — the client together with its dependencies declared as ordinary transitive Maven dependencies. Recommended for managed builds in which the application controls the dependency tree.
- **Shaded artifact** (`all` classifier) — a single self-contained archive that bundles and **relocates** most third-party dependencies (Apache HttpClient, LZ4, RoaringBitmap, ASM, and others) under `com.clickhouse.shaded.*`. Recommended when transitive dependencies cannot be managed, such as self-contained deployment archives or standalone tooling.

**Dependency conflicts to anticipate.** The standard artifact introduces libraries that the application may already depend on at different versions — notably **Guava**, **Apache HttpClient 5**, and **commons-compress**. If the application declares incompatible versions, `NoSuchMethodError` or `LinkageError` may occur at runtime. Two approaches resolve this:

- Use the shaded artifact so that these dependencies are relocated and cannot collide. Note that `slf4j` and `micrometer` are intentionally left unshaded, so logging and metrics continue to bind to the application's own implementations.
- Alternatively, use the standard artifact and reconcile versions explicitly through dependency management or `<exclusions>`.

---

## Integration path at a glance

Work through these steps in order. Each one is a decision point; the "Common Pitfalls" notes describe the consequences of skipping it.

| # | Step | Core decision |
|---|-----------|---------------|
| 1 | [Instantiation](#step-1--instantiation) | Client lifecycle, pool sizing, and workload identification |
| 2 | [Authentication](#step-2--authentication) | Which auth mechanism and how to configure it |
| 3 | [Transport & connectivity](#step-3--transport--connectivity-tls-proxies-timeouts) | TLS/mTLS, proxies, timeouts, health checks |
| 4 | [Connections Configuration](#step-4--connections-configuration) | Pool sizing, async vs sync, sessions |
| 5 | [Data formats, readers & writers](#step-5--data-formats-readers--writers) | Which wire format and reader/writer to use |
| 6 | [Read operations & tuning](#step-6--read-operations--tuning) | Streaming vs materializing; heavy-read tuning; read errors |
| 7 | [Write operations & tuning](#step-7--write-operations--tuning) | Insert pattern; heavy-ingest tuning; idempotency; write errors |
| 8 | [Metadata & schema discovery](#step-8--metadata--schema-discovery) | How to obtain schemas without JDBC metadata |
| 9 | [Miscellaneous features](#step-9--miscellaneous-features) | Sessions and other optional capabilities |
| 10 | [Observability & monitoring](#observability--monitoring) | Metrics, distributed tracing spans, and connection pool gauges |

---

## Step 1 — Instantiation

**Goal:** decide how many `Client` instances exist, how long they live, and how the internal connection pool is sized, etc.

The **ClickHouse Java Client (`client-v2`)** provides an optimized set of tools with its own API to operate with ClickHouse:
- **Transport (HTTP for now)** — manages communication with ClickHouse and exposes direct `InputStream` / `OutputStream` access on operations, so any ClickHouse format can be read or written. Even columnar frameworks like **Apache Arrow** can use the client as a transport provider.
- **Operations** — `SELECT` queries (`query`, `queryRecords`, `queryAll`), `INSERT` operations (`insert` via POJO collections, `InputStream`, or `RowBinaryFormatWriter` callbacks), DDL/commands (`execute`), and connectivity checks (`ping`).
- **Format readers and writers** — built-in parsers and serializers for binary formats (`RowBinaryWithNamesAndTypes`, `RowBinaryWithNames`, `RowBinary`, `Native`), plus `JSONEachRowFormatReader` with `JacksonJsonParserFactory` / `GsonJsonParserFactory` adapters for reading `JSONEachRow`.
- **POJO serialization and deserialization** — `TableSchema` lookup and bytecode-compiled POJO mapping (`register`) for reading and writing Java objects without reflection.
- **Runtime reconfiguration** — updating credentials (`updateUserAndPassword`, `updateBearerToken`, `updateAccessToken`), DB roles (`setDBRoles`), client name (`updateClientName`), session ID (`updateSessionId`), and network timeout (`setNetworkTimeout`) on a live instance.

What the library **does not** handle:
- **Parsing or serializing non-ClickHouse-binary formats** — aside from `JSONEachRow` reader support (with Jackson/Gson adapters), formats such as `CSV`, `TabSeparated`, `Parquet`, or `Arrow` are exposed as raw streams (`InputStream` / `OutputStream`) to be parsed or produced by the developer's preferred library.
- **Load balancing and failover** — load balancing is the job of a dedicated load balancer because a single client instance cannot observe cluster-wide state (node health, replication lag, query load across all clients) and routing logic is often deployment-specific and non-standard.

The [com.clickhouse.client.api.Client](/client-v2/src/main/java/com/clickhouse/client/api/Client.java) is the library interface for these interactions:
- Read, write, and command operations
- Getting a table schema (`getTableSchema`) and creating binary format readers (`newBinaryFormatReader`)
- Registering POJOs (`register`) for read and insert operations
- Manipulating active sessions, cancelling in-flight requests (`cancelTransportRequest`), and stopping queries on the server (`killQuery`)
- Updating user credentials, roles, client name, and timeouts at runtime

Each `Client` instance is thread-safe and manages the state required to execute requests:
- **Connection pool and communication facility** (connection pooling, TLS context, LZ4 compression, retry policy) — each operation borrows a connection from the pool and returns it when the response closes
- **POJO SerDe registry and schema cache** (`POJOSerDe` compiled accessors and cached `TableSchema` definitions)
- **Credentials and session state** (`CredentialsManager` and client-wide `Session`)
- **Optional shared executor** for asynchronous operations and observability recorders (`SpanRecorder`, `MetricsRecorder`)

Understanding what a `Client` instance owns determines whether to share it or create separate instances: sharing a single instance reuses the connection pool and compiled POJO mappings across threads, whereas creating a new instance isolates connection pools, credentials, and session state.

This object is constructed using a `Client.Builder`:
```java
import com.clickhouse.client.api.Client;

public Client.Builder createBaseClient() {
    return new Client.Builder()
            .addEndpoint("http://localhost:8123")
            .setUsername("default")
            .setPassword("secret")
            .setClientName("order-service/1.2.0")
            // set common configuration
            ;
}

public Client createAnalyticsDBClient(Client.Builder baseClient) {
    return baseClient
        .setDefaultDatabase("analytics")
        // add db specific configuration
        .build();
}
```

### Instantiation and Life Cycle Strategies

- **Shared single instance:** to make request in the same domain and security context. Usually long living. For example, data sync job.
- **Short-lived instance:** to make multiple operations within one application request for a single user.   

> In ClickHouse Cloud instances can enter suspended mode when idle. Make sure to have a "wake-up" call using `Client#ping()`. Using suspended mode useful to reduce cost
> by not running instance when it is almost idle.

Application should take care of: 
- `Client` instances caching if needed. Library doesn't hold reference to instantiated `Client` objects
- Closing client when it is not needed. 
- Separating `Client` instances of different tenants.

> Even client init is a lightweight operation avoid make it in hot path. For example, prefer caching instances if working in multi-tenant environment

### Workload identification & client name

In production environments, a single ClickHouse cluster often handles diverse workloads from multiple services: real-time user-facing APIs, event ingestion pipelines (e.g., Kafka consumers, CDC streams), scheduled ETL batch jobs, BI reporting dashboards (e.g., Superset, Tableau, Grafana), and ad-hoc analytical queries. When queries fail, time out, or cause memory spikes (`MEMORY_LIMIT_EXCEEDED`), identifying the originating application or workload is essential for fast troubleshooting and resource attribution.

#### Setting client name

Use a structured format such as `<application-name>/<version>` or `<application-name>:<workload-type>/<version>` (for example, `order-service/1.2.0` or `etl-worker:cdc/2.0.1`).

Always identify the application with the client name. Do not set the `User-Agent` header (for example, with `httpHeader("User-Agent", ...)`): a custom `User-Agent` header replaces the client name in the header.

**1. Client Builder** (static setup at client creation):

```java
import com.clickhouse.client.api.Client;

public Client.Builder createBaseClient() {
    return new Client.Builder()
            .addEndpoint("http://localhost:8123")
            .setUsername("default")
            .setPassword("secret")
            .setClientName("order-service/1.2.0");
}
```

**2. Dynamic Runtime Update** (updating identity on an existing client):

```java
import com.clickhouse.client.api.Client;

public void updateClientWorkload(Client client, String workloadOrTenant) {
    // Dynamically update workload identifier at runtime
    client.updateClientName("order-service:" + workloadOrTenant + "/1.2.0");
}
```

#### How it is observed on the server (`User-Agent` header)

The Java Client communicates over HTTP and passes the client name as the leading segment of the HTTP `User-Agent` header. The client automatically appends the client library version and a comment group with the Java version (`lv`), the operating system (`os`), the CPU architecture (`arch`), and the HTTP client (`hc`: `ahc_` and the Apache HttpClient version), in the standard ClickHouse client format:

```text
order-service/1.2.0 clickhouse-java-v2/0.12.0 (lv:java/17.0.2; os:Linux; arch:amd64; hc:ahc_5.6.4)
```

To add key/value pairs to the comment group (for example, the version of a framework that the application runs in), use `setClientName(String, Map)`. The pairs are added in the iteration order of the map, then `lv`, `os`, `arch` and `hc` if the map does not set these keys (set them to replace the values of the client):

```java
import com.clickhouse.client.api.Client;

import java.util.LinkedHashMap;
import java.util.Map;

public Client createClientWithMetadata() {
    Map<String, String> metadata = new LinkedHashMap<>();
    metadata.put("fv", "flink/2.0.0");
    metadata.put("api", "table");

    return new Client.Builder()
            .addEndpoint("http://localhost:8123")
            .setUsername("default")
            .setPassword("secret")
            .setClientName("Flink-ClickHouse-Sink/0.2.0", metadata)
            .build();
}
```

```text
Flink-ClickHouse-Sink/0.2.0 clickhouse-java-v2/0.12.0 (fv:flink/2.0.0; api:table; lv:java/17.0.2; os:Linux; arch:amd64; hc:ahc_5.6.4)
```

The same pairs can be set with the `client_id_metadata` property, written as `fv=flink/2.0.0,api=table` (escape a `,` or `\` in a value with `\`). Keys and values must be printable ASCII, a key must not contain spaces or any of `:;(),=`, and a value must not contain any of `;()`. `setClientName(String)` and `client.updateClientName(...)` do not change the metadata.

> **CRITICAL SERVER OBSERVATION NOTE:**
> In ClickHouse's `system.query_log` and `system.processes`, HTTP requests record this information in the **`http_user_agent`** column. The `client_name` column in `system.query_log` is populated **only** for native TCP protocol connections. Always query `http_user_agent` when troubleshooting Java Client applications.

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

###  Default Database

If application works with specific database then default database can be set on client level: 

```java
import com.clickhouse.client.api.Client;

public Client createAnalyticsClient(Client.Builder baseClient) {
    return baseClient
        .setDefaultDatabase("analytics") // Default database for queries
        .build();
}
```

**Note**: when database is set on request level then it is recommended to set non-existing database as default one. It
will cause exception and will not let any data be written to `default` schema.

## Step 2 — Authentication

**Goal:** choose exactly one primary authentication mechanism and pass it through the JDBC URL or `Properties`. The driver forwards these to the underlying client, whose `CredentialsManager` rejects mixed mechanisms.

### Option A — Basic (username + password)

The standard mechanism. Default installs ship a `default` user with no password.

```java
import com.clickhouse.client.api.Client;

public Client.Builder createBaseClient() {
    return new Client.Builder()
            .addEndpoint("http://localhost:8123")
            .setUsername("default")
            .setPassword("secret")
            ;
}
```

Rotate credentials at runtime (thread-safe, non-blocking, applies to newly started requests):

```java
void updateClientCredentials(AppConfiguration appConf) {
    client.updateUserAndPassword(appConf.db_username, appConf.db_password);
} 
```

**Note**: realtime credentials update would work well with runtime configuration update but would not work for multi-tenant setup. Multi tenant application should organize exclusive access to client  while handling tenant operation to avoid cross-talk problem. Separate client instance per tenant must be used when each tenant has own database.

### Option B — Token / bearer

For the standard `Authorization: Bearer <token>` scheme use `useBearerTokenAuth(...)` (the `Bearer ` prefix is added for you):

```java
import com.clickhouse.client.api.Client;

public Client.Builder createBaseClient() {
    return new Client.Builder()
        .addEndpoint("http://localhost:8123")
        .useBearerTokenAuth("my_access_token");
}

```

For a non-`Bearer` scheme, use `setAccessToken(...)` — the value is sent verbatim, so include the scheme yourself. Runtime updates: `updateBearerToken(...)` (adds prefix) and `updateAccessToken(...)` (verbatim).

#### JWT Authentication (ClickHouse Cloud)

> **Main Documentation:** See [JWT Authentication in ClickHouse Cloud](https://clickhouse.com/docs/concepts/features/security/external-authenticators/jwt) and [Java Client JWT Authentication](https://clickhouse.com/docs/integrations/language-clients/java/client#jwt-authentication).

- **Cloud-Only Feature:** JWT authentication is a **ClickHouse Cloud-only** feature. ClickHouse Cloud dynamically creates **ephemeral users** derived from claims embedded in each token.
- **User-to-Service Authentication:** JWT authentication is intended for **user-to-service** authentication (e.g., authenticating end users or application sessions).
- **Service-to-Service Recommendation:** Using JWT for **service-to-service** communication is **not recommended** because JWT tokens have a short lifespan and require frequent refreshing. Traditional username/password credentials or long-lived tokens are preferred for service-to-service workloads.
- **Runtime Token Refresh API:** If token refresh is required on long-lived client instances, the client provides runtime update methods: `client.updateBearerToken(newJwtToken)` (adds `Bearer ` prefix) or `client.updateAccessToken(newRawToken)` (sent verbatim). See [Step 9 — Runtime credentials & Access Tokens](#runtime-credentials--access-tokens) for details.

**Note**: realtime credentials update would work well with runtime configuration update but would not work for multi-tenant setup. Multi tenant application should organize exclusive access to client 
while handling tenant operation to avoid cross-talk problem. Separate client instance per tenant must be used when each tenant has own database.

### Option C — Mutual TLS (client certificate)

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.enums.SSLMode;

public Client.Builder createBaseClient() {
    return new Client.Builder()
        .addEndpoint("https://localhost:8443")
        .useSSLAuthentication(true)
        .setClientCertificate("/path/to/client.crt")
        .setClientKey("/path/to/client.key")
        .setRootCertificate("/path/to/ca.crt") // if the server cert is self-signed
        .setSSLMode(SSLMode.STRICT) // STRICT (default), VERIFY_CA, TRUST, or DISABLED
        ;
}

```

Alternatively configure a trust store with `setSSLTrustStore(...)`, `setSSLTrustStorePassword(...)`, `setSSLTrustStoreType(...)`.

### Option D — Custom HTTP headers (proxies / gateways)

For OAuth gateways or custom handler configurations, inject arbitrary headers:

```java
import com.clickhouse.client.api.Client;

public Client.Builder createBaseClient() {
    return new Client.Builder()
        .addEndpoint("http://localhost:8123")
        .httpHeader("X-API-Key", "my_custom_api_key");
}

```

### Option E — Proxy credentials

If you connect to ClickHouse through an HTTP proxy that requires authentication, you can provide proxy credentials. This is configured alongside the proxy connection details and operates independently of the database authentication mechanism you chose above:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.enums.ProxyType;

public Client.Builder createBaseClient() {
    return new Client.Builder()
        .addEndpoint("http://localhost:8123")
        // Database credentials (e.g. Option A)
        .setUsername("default")
        .setPassword("secret")
        // Proxy configuration and credentials
        .addProxy(ProxyType.HTTP, "proxy.example.com", 8080)
        .setProxyCredentials("proxy_user", "proxy_password");
}
```

### Decisions

The mechanism follows from how the server and any fronting infrastructure are configured:

| Deployment | Required mechanism |
|------------|--------------------|
| Native ClickHouse users with passwords | Basic — username + password (Option A) |
| Bearer/token gateway or ClickHouse Cloud token | Token / bearer (Option B) |
| Certificate-based (zero-trust) access | Mutual TLS (Option C) |
| API gateway / Identity Aware Proxy in front of ClickHouse | Custom HTTP headers (Option D) |
| HTTP forward proxy requiring authentication | Proxy credentials (Option E) |

Runtime rotation via `updateUserAndPassword` / `updateBearerToken` updates the credentials of the **already-selected** mechanism; it throws `ClientMisconfigurationException` rather than switching to a different mechanism.

See [integration-testing.md — Configuration](integration-testing.md#configuration) for what to verify when testing authentication end-to-end (boundary/invalid values, certificate acceptance).

---

## Step 3 — Transport & connectivity (TLS, proxies, timeouts)

**Goal:** Configure the client to match the application's networking and infrastructure environment. Because the application determines these requirements, you must understand the physical and logical topology between the client and the server. The client relies on this initialization configuration to establish secure connectivity (TLS, proxies) and gracefully handle network conditions.

### TLS / mTLS / proxies

| Scenario                    | Property(ies)                                         | Builder methods                                      |
|-----------------------------|------------------------------------------------------|------------------------------------------------------|
| HTTPS with public CA        | -                                                    | `addEndpoint("https://host:8443")`                   |
| Self-signed server cert     | `sslrootcert`                                        | `setRootCertificate("/path/to/ca.crt")`              |
| mTLS (client certificate)   | `ssl_authentication`, `sslcert`, `ssl_key`           | `useSSLAuthentication(true)`, `setClientCertificate(...)`, `setClientKey(...)` |
| Trust store (JKS/PKCS12)    | `trust_store`, `key_store_password`                  | `setSSLTrustStore(...)`, `setSSLTrustStorePassword(...)` |
| HTTP proxy                  | `proxy_type`, `proxy_host`, `proxy_port`, `proxy_user`, `proxy_password` | `addProxy(ProxyType.HTTP, host, port)`, `setProxyCredentials(user, password)` |

See [SSLExamples](../examples/client-v2/src/main/java/com/clickhouse/examples/client_v2/SSLExamples.java) for a runnable walkthrough and [authentication.md](authentication.md) for full details. See also [integration-testing.md — Test Environment](integration-testing.md#test-environment) for testing across protocols, hosts, and ClickHouse versions.

### Operation Timeouts

Timeouts are critical parameters that directly impact application stability under load and over long run time:

- **Connection timeout** (`.setConnectTimeout()`): timeout for establishing connection. Setting this value too low can cause failures when the application and server are in different geographical regions. Additionally, connection timeouts are closely tied to the connection pool: if the application issues concurrent requests that exceed the available pool size, it may manifest as a connection timeout because no free connections are present.
- **Socket timeout** (`Client.Builder.setSocketTimeout()`): The initial timeout for underlying socket read/write operations. While it applies strictly to socket activity, it is vital because it dictates how long the client will wait for long-running queries to return data. If your workload involves heavy analytical queries, you may need a very long socket timeout. However, the trade-off of a long socket timeout is the increased risk of encountering stale or silently dropped connections.
- **TCP keepalive**: Can be enabled to mitigate stale connections, though the host operating system's settings may ultimately override it. System-level TCP keepalive defaults are often several hours; configuring a shorter keepalive period makes sense for long-running operations. Keep in mind that executing extremely long operations over the public internet remains inherently risky.

> **Note on runtime configuration:** `Client.setNetworkTimeout(int milliseconds)` and `Client.setNetworkTimeout(long timeout, ChronoUnit unit)` change the client-wide timeout for subsequent requests; `0` disables it. Requests already created, including their retries, retain the timeout they started with. You can override the client value for one operation with `QuerySettings.setNetworkTimeout(long timeout, ChronoUnit unit)`.

### Ping - check connectivity

Checking connectivity is a critical operation in the application lifecycle. The `client.ping()` method provides a lightweight way to verify that the ClickHouse server is reachable and responsive.

```java
import com.clickhouse.client.api.Client;

public boolean checkConnectivity(Client client) {
    if (!client.ping()) { 
        // trigger recovery logic, mark service unhealthy, or fail fast
        return false;
    }
    return true;
}
```

Key use cases include:
- **Application health checks**: Wire this method to your application's liveness or readiness probes (e.g., in Kubernetes or behind a load balancer) to automatically route traffic away from the application if the database connection is lost.
- **Handling recovery**: Use it in circuit breakers, reconnection logic, or recovery loops to verify that connectivity has been restored before resuming bulk operations or restarting failed data pipelines.

### Common Pitfalls

> **Timeouts too aggressive** for heavy analytical queries cause spurious failures — align `socket_timeout` with expected query duration or use per-operation network timeouts.
> 
> **Proxy credentials omitted** on authenticated proxies produce opaque connection failures.

See [integration-testing.md — Connecting](integration-testing.md#connecting) for connection-timeout and concurrency test scenarios to cover.
---

## Step 4 — Connections Configuration

In the Java Client a "connection" is an **HTTP connection borrowed from the internal pool**, not a long-lived database session. Each operation borrows a connection, sends a request, streams the response, and returns the connection to the pool.

### Sockets Configuration

- **Socket buffers** (`.setSocketRcvbuf()`, `.setSocketSndbuf()`): Not set by default, so the operating system sizes the socket buffers and auto-tunes them for the connection. Setting a fixed size turns that auto-tuning off and is additionally capped by the operating system limits, so a large value may have no effect. Configure these options only when a measurement shows a benefit for your workload.

### Connection limit (`max_open_connections`)

The pool size depends on your workload — specifically on its **concurrency**, not on how much data it moves. What matters is **how many operations run at the same time**, not the number of rows or bytes any single operation transfers. A pool of 20 connections serves at most 20 simultaneous operations regardless of whether each returns one row or a million. This is the single setting you actually tune. The table below will help to estimate rough number. Having slightly bigger number than actualy needed is not a problem because unused connections will be garbage collected. It is recommended to perform a load testing with one application instance to detect if estimated number works — see [integration-testing.md — Load Testing](integration-testing.md#load-testing) for how to design that test. 
Connection limit may acts as a backpreasure for incomming requests if they get blocked by DB access. When request backlog grows it may also slowdowns whole application so it is very important to find a balance between concurrent operations and their execution time. Be aware that in most applications allocated memory is freed only at the end of request.  


| Workload | Concurrent requests | Suggested `max_open_connections` | What happens |
|----------|---------------------|----------------------------------|--------------|
| **Short-lived reads, low concurrency** | a few per second | **10–20** | Enough for the traffic; under bursts a few requests briefly **wait for a connection** to be returned to the pool, which is acceptable. |
| **Short-lived reads, higher concurrency** | tens+ per second | **20–100** | More parallel operations need more connections. Connections are **reused many times**, so `connection_reuse_strategy` and `connection_ttl` start to matter. |
| **Long-running operations** (large reads/writes, streaming) | any | **no fixed rule** | A connection is held for the whole operation and rarely reused, so pool sizing matters less. Size to the number of concurrent long operations and focus on **data-transfer tuning** (Steps 6–7) instead. |

The reasoning is only valid for **short-lived read operations**, where connections cycle back to the pool quickly enough to be shared. For long operations the bottleneck is data transfer, not connection availability.

### Connection pool

The `Client` uses an internal Apache HttpClient 5 pool. Key pool settings exposed by client configuration are listed below:

| Property                     | Builder method                   | Default         | Recommended value                                                                                                     | Purpose                                                                         |
|------------------------------|----------------------------------|-----------------|-----------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------|
| `max_open_connections`       | `.setMaxConnections()`           | `10`            | Size to peak concurrent operations: typically `10–20` for low concurrency and `20–100` for high concurrency.          | Maximum open HTTP connections per server endpoint.                              |
| `connection_ttl`             | `.setConnectionTTL()`            | `-1` (no limit) | `20s` for ClickHouse Cloud or another load-balanced endpoint; otherwise keep the default unless rotation is required. | Time-to-live after which an active connection is closed and recreated.          |
| `http_keep_alive_timeout`    | `.setKeepAliveTimeout()`         | Server value    | Shorter than the server, proxy, or load balancer idle timeout; `10–15s` is a typical starting point.                  | HTTP Keep-Alive duration for idle pooled connections.                           |
| `connection_request_timeout` | `.setConnectionRequestTimeout()` | `10s`           | `5s` for fail-fast interactive traffic; up to `30s` for bounded batch workloads.                                      | Maximum time a thread blocks waiting for an available connection from the pool. |
| `connection_reuse_strategy`  | `.setConnectionReuseStrategy()`  | `FIFO`          | `FIFO` for load-balanced endpoints; `LIFO` for direct endpoints with bursty traffic.                                  | Connection pool allocation strategy.                                            |
| `connection_pool_enabled`    | `.enableConnectionPool()`        | `true`          | `true`                                                                                                                | Enable or disable HTTP connection pooling.                                      |


- **`http_keep_alive_timeout` and stale connections.** If your application encounters `NoHttpResponseException`, it usually indicates stale pooled connections that were closed by the server or an intermediate proxy/load balancer due to idle timeouts. Setting `setKeepAliveTimeout` to a duration shorter than the server's Keep-Alive timeout ensures idle connections are refreshed before sending a request.

- **`connection_ttl` against ClickHouse Cloud.** Keep it **relatively small** (e.g., **20s**) when the endpoint is a Cloud (or otherwise load-balanced) deployment. A short TTL forces connections to be retired and re-established frequently, so new connections keep going through the load balancer, which lets it **redistribute traffic across nodes** instead of pinning long-lived connections to whichever node they first landed on.

- **`connection_pool_enabled` is not recommended to change.** Leave pooling **enabled** (the default). The only reason to disable it is a workload with extreme concurrency where the internal Apache HttpClient connection pool itself becomes a contention point — under very high parallel request rates the pool's own bookkeeping can serialize threads. Disabling pooling avoids that bottleneck at the cost of a fresh connection per operation (higher latency, more sockets), so treat it as a last resort after measuring, not a default.

**Balancing connection reuse and pod utilization:**
Configuring the pool requires balancing two competing goals: **maximizing connection reuse** (to avoid TCP/TLS handshake latency on every request) and **distributing load across backend pods/nodes** (so a single replica is not overwhelmed while newly scaled or idle pods sit unused). Keeping connections alive too long pins traffic to the specific pods they first connected to, whereas expiring them too aggressively wastes time re-establishing connections. Tuning `connection_ttl` (around 20s for load-balanced endpoints), `http_keep_alive_timeout`, and `connection_reuse_strategy` (`FIFO` vs `LIFO`) lets you control this trade-off for your deployment topology.

**Baseline connection pool configuration (concurrent requests):**

Use this minimal configuration as a starting point for services executing concurrent requests (uses the default `FIFO` reuse strategy):

```java
import com.clickhouse.client.api.Client;

public Client createDefaultClient(String endpoint, String username, String password) {
    return new Client.Builder()
        .addEndpoint(endpoint)
        .setUsername(username)
        .setPassword(password)
        .setMaxConnections(20)
        .setKeepAliveTimeout(10, ChronoUnit.SECONDS)
        .setConnectionRequestTimeout(3, ChronoUnit.SECONDS)
        .build();
}
```

Here are a few common configuration examples:

#### 1. High-Concurrency API on ClickHouse Cloud / Load-Balanced Cluster

**Use case:** A user-facing service executing many short-lived queries concurrently through a load balancer or against ClickHouse Cloud.
- **Higher `max_open_connections` (50):** Supports high parallel request volume without starving threads.
- **Short `connection_ttl` (20s):** Forces active connections to rotate periodically so the load balancer redistributes traffic evenly across cluster pods/nodes (especially after scaling events) rather than pinning connections to the initial nodes.
- **`FIFO` reuse strategy:** Cycles through all pooled connections evenly to balance load across backend nodes.
- **Short `http_keep_alive_timeout` (10s):** Prevents `NoHttpResponseException` by closing idle connections before the cloud load balancer or server drops them.
- **Fail-fast `connection_request_timeout` (5s):** Prevents request threads from piling up indefinitely when the pool is saturated.

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ConnectionReuseStrategy;

public Client.Builder configureCloudApiPool(Client.Builder baseClient) {
    return baseClient
        .setMaxConnections(50)
        .setConnectionTTL(20, ChronoUnit.SECONDS)
        .setKeepAliveTimeout(10, ChronoUnit.SECONDS)
        .setConnectionReuseStrategy(ConnectionReuseStrategy.FIFO)
        .setConnectionRequestTimeout(5, ChronoUnit.SECONDS);
}
```

#### 2. Spiky / Variable-Traffic Service on a Direct Endpoint

**Use case:** An application with bursty or intermittent traffic connecting directly to a single ClickHouse node (or where minimizing open idle sockets during quiet periods is preferred).
- **`LIFO` reuse strategy:** Reuses the most recently returned connection first. During low-traffic periods, only a small core of connections stays active while the rest sit idle and expire.
- **Moderate `http_keep_alive_timeout` (15s):** Quickly reclaims excess connections opened during traffic bursts once load subsides, while avoiding stale-connection errors.

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ConnectionReuseStrategy;

public Client.Builder configureBurstyTrafficPool(Client.Builder baseClient) {
    return baseClient
        .setMaxConnections(30)
        .setConnectionReuseStrategy(ConnectionReuseStrategy.LIFO)
        .setKeepAliveTimeout(15, ChronoUnit.SECONDS)
        .setConnectionRequestTimeout(10, ChronoUnit.SECONDS);
}
```

#### 3. Background Batch / Streaming Ingestion Worker

**Use case:** An ETL job, scheduled worker, or streaming ingestion pipeline running a small, bounded number of heavy inserts or long-running analytical queries in parallel.
- **Small `max_open_connections` (5):** Sized strictly to match worker thread parallelism, acting as natural backpressure if additional tasks are queued.
- **Longer `connection_request_timeout` (30s):** Allows worker threads to wait for an in-flight batch to finish rather than failing immediately.
- **Short `http_keep_alive_timeout` (10s):** Ensures connections sitting idle between scheduled batch runs are refreshed rather than reused in a stale state.

```java
import com.clickhouse.client.api.Client;

public Client.Builder configureBatchWorkerPool(Client.Builder baseClient) {
    return baseClient
        .setMaxConnections(5)
        .setKeepAliveTimeout(10, ChronoUnit.SECONDS)
        .setConnectionRequestTimeout(30, ChronoUnit.SECONDS);
}
```

### Common Pitfalls

> **CONSTRAINT:** Do not create a `Client` per request. It destroys pool warm-up and adds latency on every call — the single most common mistake.
> 
> **Pool too small** (`max_open_connections`): Throttles concurrency and leads to operation timeouts under high request volume; size it to peak concurrent operations, not average.
> 
> **Stale connection errors (`NoHttpResponseException`):** Occurs when idle pooled connections are closed by server/proxy timeouts. Resolve by configuring `setKeepAliveTimeout` to be less than the server keep-alive duration.
> 
> **CONSTRAINT:** Always `close()` the client at shutdown to avoid leaking the pool and its threads.

See [integration-testing.md — Connecting](integration-testing.md#connecting) for tests that verify pool sizing (`max_open_connections`) and connection release under load.


---

### Handling Errors & Retry Policy

#### Retry Policy 

The `Client` has built-in support for retrying requests that fail due to *transient* conditions, such as network timeouts or server unavailability. The retry strategy is controlled by configuration properties, which can be set at the client or per-request level. 

**Stale Connection:** when connection in the pool is not used for a long time server can close it and next request that uses such a connection will fail. Usually it is `NoHttpResponse` error. Use `ClientFaultCause.NoHttpResponse` to retry on such errors. Usually TCP keepalive doesn't solve the problem because TCP will not check connection in hours and OS configuration would be needed to change this time period.

**A retry can run a write two times.** `NoHttpResponse` (in the default list) means that the client sent the request and got no response. The server can have run the request already, for example when the connection closed after the server got the request. A retry then sends the statement again: a mutation such as `ALTER TABLE ... UPDATE v = v + 1` runs two times, and an `INSERT` stores its rows two times (a table that deduplicates inserts, for example a `Replicated*MergeTree` table, drops the same block). Other failures in the default list can also come after the server got the request: a `502` or `503` response of a proxy (the client reports it as `ConnectTimeout`), and some `ServerRetryable` errors, for example `319` (`UNKNOWN_STATUS_OF_INSERT`). The same applies to `SocketTimeout` and `ServerTimeoutExceeded` when they are in the list. An `INSERT` that failed can also have stored a part of its rows (the blocks written before the failure), and a retry sends all rows again. So, for an operation that must not run two times, turn off all its retries in the operation settings, not only some causes. The value must be a `List<ClientFaultCause>`, and it replaces the client list for that operation:

```java
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientFaultCause;
import com.clickhouse.client.api.command.CommandSettings;
import java.util.Collections;
import java.util.UUID;

CommandSettings settings = new CommandSettings();
settings.setOption(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(),
        Collections.singletonList(ClientFaultCause.None));
settings.setQueryId(UUID.randomUUID().toString()); // to find the outcome after a failure
client.execute("ALTER TABLE events UPDATE v = v + 1 WHERE id = 1", settings).get();
```

`ClientFaultCause.None` also stops the client from sending the request to the next endpoint; `retry=0` does not when the client has more than one endpoint. The operation then fails with the first error (for example `ConnectionInitiationException` caused by `NoHttpResponseException`), which does not tell whether the statement ran. Before you run it again, find its outcome by its query id in `system.processes` and `system.query_log`: set the query id before the call, as in the example (without one, and without `Client.Builder#setQueryIdGenerator`, a `ConnectionInitiationException` has no query id). For a mutation (with the default `mutations_sync=0`), `QueryFinish` in `system.query_log` means only that the server queued it: check `is_done` and `latest_fail_reason` in `system.mutations` (it has no query id: find the row by `database`, `table`, `command` and `create_time`). The server writes `system.query_log` with a delay (`SYSTEM FLUSH LOGS` writes it at once), and on a cluster each replica has its own log (`clusterAllReplicas`), so a missing row alone does not prove that the statement did not run. An exception in `system.query_log` does not prove that an `INSERT` stored no rows: check the table, or send the insert again with the same `insert_deduplication_token` on a table with deduplication (the server drops the block only while the first one is in the deduplication window of the table). `InsertSettings` takes the same option for the insert methods.

**Configuring Retries:**

| Property                  | Builder Method                         | Purpose                                                    |
|---------------------------|----------------------------------------|------------------------------------------------------------|
| `retry`                   | `.setRetryOnFailure(int)`              | Max automatic retries for retriable (not user/SQL) errors. |
| `client_retry_on_failures`| `.setRetryOnFailureFor(ClientFaultCause...)` | Select which failure types will be retried.                |

Example:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientFaultCause;

public Client.Builder createResilientClient() {
    return new Client.Builder()
        .addEndpoint("http://localhost:8123")
        .setRetryOnFailure(5)
        .setRetryOnFailureFor(
            ClientFaultCause.NoHttpResponse,       // stale connection problem
            ClientFaultCause.ConnectTimeout,       // server did not accept connection
            ClientFaultCause.ServerRetryable       // transient HTTP 5xx errors, server overload
        );
}
```

#### Handling ServerException and Retriable Errors

Failed requests (e.g., a rejected query or a server-side error) throw a `ServerException`. Not all failures are safe to retry—retries make sense for *transient* problems, but not for syntax errors, quota violations, or authorization failures.

To determine whether an error is retriable, use the `isRetriable()` method on `ServerException`:

```java
import com.clickhouse.client.api.ServerException;

void doSync() {
    try {
        // ... client request ...
    } catch (ServerException e) {
        if (e.isRetriable()) {
            // A new attempt can help; a write can run two times (see Retry Policy)
            // (Most users should use the client's built-in retry mechanism instead)
        } else {
            // Not retriable: fail/abort or escalate
        }
    }
}
```

**What is considered retriable?**

- Server-side errors classified as *transient*: HTTP 502/503/504 responses, server overload, shutdown, resource limits that may be cleared after delay.
- Connection-level issues: `NoHttpResponse` (dropped/stale pooled connection), `ConnectTimeout`, etc.

See [`ClientFaultCause`](../client-v2/src/main/java/com/clickhouse/client/api/ClientFaultCause.java) for the full set.

A retriable error can go away on a new attempt, but a new attempt is not always safe for a write: after a connection-level failure or an error such as `319` (`UNKNOWN_STATUS_OF_INSERT`), the server can have run the write already. See "A retry can run a write two times" in [Retry Policy](#retry-policy).

> **Note:** Retries are never triggered for application errors (bad SQL, type mismatch), authentication failures, or client-side value validation errors.

#### Tuning retry logic

- Use a higher retry count in long-running ingestion or ETL jobs, but stick to fewer retries for user-facing APIs (to avoid delays).
- You may override `retry` and `client_retry_on_failures` **per query** via `setOption("retry", ...)` and `setOption("client_retry_on_failures", ...)` (the value of `client_retry_on_failures` is a `List<ClientFaultCause>`).

#### Negative test: Making sure unrecoverable errors are not retried

If you want to test that application errors *do not* trigger a retry, deliberately send a bad SQL and check that only a single attempt is made.

---

For further details and advanced configuration, see [ClientConfigProperties.java](../client-v2/src/main/java/com/clickhouse/client/api/ClientConfigProperties.java).


## Step 5 — Data formats, readers & writers

All formats are defined in [`ClickHouseFormat`](../clickhouse-data/src/main/java/com/clickhouse/data/ClickHouseFormat.java); each declares whether it supports input, output, binary encoding, headers, and row layout (see [supported formats](https://clickhouse.com/docs/integrations/language-clients/java/client#clickhouseformat)).

The client provides support for the `RowBinary` and `Native` format families through built-in readers and writers (see the list below). Users can also implement their own readers and writers, as the client provides direct access to the underlying `InputStream` and `OutputStream`.

We recommend using libraries like [Jackson](https://github.com/FasterXML/jackson) for processing text formats such as `JSON` or `CSV`. Any library capable of reading from a standard Java `InputStream` will work seamlessly. 

**Readers**

Select with `QuerySettings.setFormat(format)` and consume the response stream:

| Reader class | Formats |
|--------------|---------|
| [`NativeFormatReader`](../client-v2/src/main/java/com/clickhouse/client/api/data_formats/NativeFormatReader.java) | `Native` |
| [`RowBinaryFormatReader`](../client-v2/src/main/java/com/clickhouse/client/api/data_formats/RowBinaryFormatReader.java) | `RowBinary` variants |
| [`JSONEachRowFormatReader`](../client-v2/src/main/java/com/clickhouse/client/api/data_formats/JSONEachRowFormatReader.java) (beta) | `JSONEachRow`. A parser from a `JsonParserFactory` (Jackson or Gson) parses the stream and decides the Java class of each value. The client does not include Jackson or Gson (`provided` scope): add the library of the factory to the application. See [Reading JSONEachRow](https://clickhouse.com/docs/integrations/language-clients/java/client#reading-jsoneachrow) and [client-v2-json-support.md](client-v2-json-support.md). |

**Writers**

| Writer class | Use |
|--------------|-----|
| [`RowBinaryFormatWriter`](../client-v2/src/main/java/com/clickhouse/client/api/data_formats/RowBinaryFormatWriter.java) | Row-oriented binary insert |


**Choosing a format**

There is no silver bullet when choosing a data format—the best choice depends entirely on your data's origin, destination, and processing constraints. Client implements support of some ClickHouse formats. 
Text format like JSON will work with client but require using 3rd-party library to parse stream. 

Only `RowBinaryWithDefaults` is supported for write operations from the list of ClickHouse own formats. 

Consider these trade-offs:
- **Binary formats (e.g., `RowBinary`, `Native`):** Highly compact and CPU-efficient. Best for general-purpose, high-throughput data transfer where you are mapping Java objects directly to ClickHouse rows.
- **Text formats (e.g., `JSONEachRow`, `CSV`):** Ideal for zero-copy passthrough. If your application receives newline-delimited JSON from an upstream service, passing `JSONEachRow` directly to ClickHouse avoids the CPU overhead of parsing JSON into Java objects only to serialize them back into a binary format.
- **Columnar formats (e.g., `Parquet`, `Arrow`):** Excellent for bulk data exports or interoperability with other analytical systems.

Always pick the format that minimizes unnecessary transcoding in your application layer.

### Format Selection

The client provides transparent access to the response stream from ClickHouse. You can request any supported ClickHouse format in your request and read data via the `InputStream` from the `QueryResponse` object.

A response format can be specified in several ways:
- **`QuerySettings#setFormat(ClickHouseFormat format)`**: Sets the format header (`X-ClickHouse-Format`) for a specific query request.
- **`FORMAT` clause in SQL**: Appending `FORMAT <FormatName>` directly in the SQL query string.
- **Client default setting**: The client sets a default `format` option (`ClientConfigProperties.INPUT_OUTPUT_FORMAT`, defaulting to `RowBinaryWithNamesAndTypes`) at the client level. Configured via `Client.Builder#queryFormat(String format)` or `setOption("format", ...)`. Note that `queryFormat` accepts a `String` to allow using new ClickHouse formats not yet defined in the `ClickHouseFormat` enum, and passing `null` or an empty string omits the format header.
- **Server setting**: ClickHouse server session setting (`default_format`).

**Precedence and Version Differences:**

- **Client < 0.11.0 & ClickHouse < 26.8:** The `FORMAT` clause in the query string takes priority over the request format header.
- **Client >= 0.11.0 & ClickHouse >= 26.8:** The request format header (`X-ClickHouse-Format`) takes priority over the `FORMAT` clause in the query string.
- **Client 0.11.0+:** Default `format` is set at the client level rather than at the operation level. This allows existing code to work without changes, while new code can use a SQL `FORMAT` clause by setting `format` on the client or in `QuerySettings` to `null`.

**Inspecting Server Response Format:**

Use `QueryResponse#getFormat()` to inspect the format of the response data stream (resolved from the server `X-ClickHouse-Format` response header):

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;

public ClickHouseFormat inspectQueryFormat(Client client, String sql) throws Exception {
    QuerySettings settings = new QuerySettings().setFormat(ClickHouseFormat.JSONEachRow);
    try (QueryResponse response = client.query(sql, settings).get()) {
        return response.getFormat();
    }
}
```

### Data Types 

A clear type system is essential for integrating application components with ClickHouse. Decisions made at this stage carry over into the future evolution of your application, so review the type mappings carefully before finalizing your design.

Start by reviewing the [ClickHouse data types](https://clickhouse.com/docs/reference/data-types/index) (new types are added regularly), then check the client documentation for the list of [supported data types](https://clickhouse.com/docs/integrations/language-clients/java#supported-data-types). If you need support for a type that is not yet covered, feel free to raise an issue in the Java client repository.

Database data types are mapped to Java types by the reader or writer and generally follow similar rules across formats (though custom or format-specific readers and writers may use different mappings). 

Next read the official client documentation regarding [ClickHouse to Java data type mapping](https://clickhouse.com/docs/integrations/language-clients/java/client#data-types). Client API is built around JDK native data types to make 
application code more portable. Any additional traits can be implemented with different adaptors. 

## Step 6 — Read operations

**Goal:** read results efficiently and configure the operation-level settings for heavy analytical reads.

### Query methods overview

The `Client` interface offers multiple ways to read data, allowing you to balance memory constraints with data mapping requirements:

1. **`queryAll(...)`**: Materializes the entire result set into memory as a `List<GenericRecord>` or a list of POJOs. This is the simplest approach but should **only be used for small datasets**. For large result sets, it will consume significant heap space and risk an `OutOfMemoryError`.
2. **`queryRecords(...)`**: Returns an iterable `Records` object. This is ideal for iterating over rows sequentially as `GenericRecord` objects without loading the entire dataset into memory.
3. **`query(...)`**: Returns a `QueryResponse` object, offering the lowest-level control. Use this to initialize a `ClickHouseBinaryFormatReader` for high-performance streaming or to access the raw `InputStream` directly.

### POJO mapping

Mapping rows directly to Plain Old Java Objects (POJOs) is highly efficient when your class structure closely mirrors the table schema. However, before reading or writing POJOs, you **must** register the class and its corresponding schema with the client. This one-time registration compiles the necessary serializers and deserializers.

Keep the POJO definition independent of the client logic:

```java
public static class Event {
    public long id;
    public String name;
    public long timestamp;
}
```

Register the POJO once during application initialization and retain the schema for subsequent reads:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.metadata.TableSchema;


// pojoTables - mapping between POJO class and table 
void registerPojoMappings(Client client, Map<Class<?>, String> pojoTables) {
    for (Map.Entry<Class<?>, String> entry : pojoTables.entrySet()) {
        TableSchema schema = client.getTableSchema(entry.getValue());
        client.register(entry.getKey(), schema);
    }
}
```

Read rows into typed objects by passing the registered schema:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.metadata.TableSchema;

// schema that used in previous step so it make sense to build a cache for this mapping
public List<Event> readEvents(Client client, TableSchema schema) {
    return client.queryAll(
        "SELECT id, name, timestamp FROM events",
        Event.class,
        schema);
}
```

### Streaming with Readers

Readers (such as `ClickHouseBinaryFormatReader`) enable true data streaming. Because only a small buffer is kept in memory, processed rows become immediately eligible for garbage collection as new data is fetched from the network.

*Note:* To maintain high throughput, your application's processing loop must be fast enough to keep up with the incoming stream; otherwise, network backpressure will slow down the transfer.

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;

public void streamEvents(Client client) throws Exception {
    QuerySettings settings = new QuerySettings()
        .setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);

    try (QueryResponse response = client.query("SELECT * FROM events", settings)
            .get(30, TimeUnit.SECONDS)) {

        ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
        while (reader.hasNext()) {
            reader.next();
            long id = reader.getLong("id");
            String name = reader.getString("name");
            // process row data
        }
    }
}
```

> **Reader schema source.** The one-argument `client.newBinaryFormatReader(response)` only works when the format carries its own schema (e.g. `RowBinaryWithNamesAndTypes`, `Native`). For a plain `RowBinary` stream, which has no embedded column names/types, use the two-argument overload `client.newBinaryFormatReader(response, schema)` and pass a `TableSchema`, or the reader cannot decode the rows.

### Closing a response before the end

If the application closes a `QueryResponse` before it reads all rows, the client reads the rest of the response and discards it, so that the pool can use the HTTP connection again. The same applies to `close()` of the reader, of the `InputStream` of the response, and of `Records`. The server does not stop the query, so for a large result `close()` can take as long as the full query. To prevent this, add `LIMIT` to the query, set a limit on the server (`max_result_rows` with `result_overflow_mode = 'break'`, or `QuerySettings#setMaxExecutionTime`), or call `Client#killQuery` from another thread while `close()` of the response or reader runs (not with `wait_end_of_query`, which `queryRecords` uses). See [Closing a Response Before the End](https://clickhouse.com/docs/integrations/language-clients/java/client#closing-a-response-before-the-end) in the official documentation.

### Direct InputStream access

Sometimes it is more efficient to read data without materializing to any of the structures. For example, backend may request data in `JSONEachRow` format and stream it back to backend client (query should be well-designed to avoid
creating a tight coupling on database schema).  The `QueryResponse` object also provides direct access to the underlying input stream via `response.getInputStream()`. Such approach is useful to integrate with other libraries like 
Jackson to leverage its JSON/CSV parsing capabilities or to stream columnar formats directly into memory structures like **Apache Arrow**. (See our [examples directory](../examples/src/main/java/com/clickhouse/examples) for reference implementations).

### Parameterized queries

Parameterized queries use ClickHouse placeholder syntax `{name:Type}`:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;

public void queryEventsWithParam(Client client, long minId, QuerySettings settings) throws Exception {
    Map<String, Object> params = Collections.singletonMap("min_id", minId);
    try (QueryResponse response = client.query(
            "SELECT * FROM events WHERE id > {min_id:UInt64}", params, settings).get()) {
        // process query response
    }
}
```

**Key classes:**

| Class | Role |
|-------|------|
| [`QueryResponse`](../client-v2/src/main/java/com/clickhouse/client/api/query/QueryResponse.java) | Streaming HTTP response; must be closed |
| [`QuerySettings`](../client-v2/src/main/java/com/clickhouse/client/api/query/QuerySettings.java) | Per-query configuration |
| [`Records`](../client-v2/src/main/java/com/clickhouse/client/api/query/Records.java) | Lazy record iterator |
| [`GenericRecord`](../client-v2/src/main/java/com/clickhouse/client/api/query/GenericRecord.java) | Column access by name or index |
| [`OperationMetrics`](../client-v2/src/main/java/com/clickhouse/client/api/metrics/OperationMetrics.java) | Server timing and row counts via `QueryResponse.getMetrics()` |

### Operation configuration

The most useful **client settings** for reads are configured on `QuerySettings`:

| Setting | Property / method | Notes |
|---------|-------------------|-------|
| Output format | `QuerySettings.setFormat(...)` | Prefer binary formats for high throughput |
| Read buffer size | `QuerySettings.setReadBufferSize(n)` | Minimum 8192 bytes; raise for large streams |
| Network timeout | `QuerySettings.setNetworkTimeout(long, ChronoUnit)` | Per-operation socket timeout override; returns `void` (not chainable) |

> **Server settings**:
> Server settings control query execution on the ClickHouse server itself. Pass them via `QuerySettings.serverSetting(key, value)`. Examples include `serverSetting("max_result_rows", "10000")` or `serverSetting("max_threads", "4")`. (For limiting execution time, there is a dedicated helper: `QuerySettings.setMaxExecutionTime(seconds)`).

Useful correlation helpers: `settings.setQueryId(...)` and `settings.logComment(...)` surface in `system.query_log` alongside `http_user_agent` (set via `setClientName`).

### Errors & how to handle them

See the [Error model](#error-model) for the exception hierarchy and how to unwrap `ExecutionException`. Reads have **no side effects**, so a failed read is always safe to re-run from the start — the decisions are about *whether* it is worth retrying:

| Failure | Surfaces as | Handling |
|---------|-------------|----------|
| Bad SQL, unknown column, placeholder type mismatch, missing table | `ServerException` (e.g. code `60` table-not-found) | **Not retryable** — a retry produces the same error. Inspect `getCode()` and fix the query. |
| Server aborted an excessively heavy query | `ServerException` code `159` (`TIMEOUT_EXCEEDED`) | The query exceeded `max_execution_time`. Raise the limit or optimize the query; do not retry unconditionally. The client does not retry it by default; add the `ServerTimeoutExceeded` fault cause to `client_retry_on_failures` to retry it. |
| Transport connect/read timeout before response headers | `ConnectionInitiationException` / `DataTransferException` | Often transient. A read is idempotent, so re-running the whole query is safe. |
| Connection dropped or timed out **mid-stream** (after you began iterating) | `ClientException` (or `IOException` on `QueryResponse#getInputStream()`) | You cannot resume from the middle — some rows were already consumed. Close the `QueryResponse` and re-run the entire query. Make consumers tolerant of re-reading from the start. |

See [integration-testing.md — Fetching Data](integration-testing.md#fetching-data) for read-path test scenarios to cover (data types, formats, failure handling).

---

## Step 7 — Write operations

**Goal:** choose an insert pattern, tune it for bulk ingest, and make retries idempotent.

### Insert methods overview

The `Client` interface offers multiple ways to insert data, allowing you to choose the right balance of convenience and performance:

1. **`insert(..., List<T> pojos, ...)`**: The simplest approach for typed data. You pass a `List` of POJOs directly to the client.
2. **`insert(..., InputStream data, ...)`**: The best approach for bulk ingest or pre-serialized data. You pass an `InputStream` directly to the client, avoiding intermediate memory allocations.
3. **`insert(..., DataStreamWriter writer, ...)`**: The best approach for generating binary data on the fly. The client provides an `OutputStream` via a callback, allowing you to write rows directly to the network.

### POJO mapping

Just like with read operations, inserting POJOs requires you to register the class and schema first. 

POJO (DTO) to write:
```java
public static class Event {
    public long id;
    public String name;
    public long timestamp;
}
```

Register the POJO once during application initialization and retain the schema for subsequent reads:
```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.metadata.TableSchema;


// pojoTables - mapping between POJO class and table 
void registerPojoMappings(Client client, Map<Class<?>, String> pojoTables) {
    for (Map.Entry<Class<?>, String> entry : pojoTables.entrySet()) {
        TableSchema schema = client.getTableSchema(entry.getValue());
        client.register(entry.getKey(), schema);
    }
}
```

Write typed objects after registration. The insert uses the schema cached when `registerEventMapping` was called:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;

public void writeEvents(Client client, List<Event> events) throws Exception {
    if (events.isEmpty()) {
        return;
    }

    try (InsertResponse response = client.insert("events", events).get()) {
        // handle response metrics or confirmation
    }
}
```

### Direct InputStream access

If you already have serialized data (e.g., a file containing JSON or CSV, or data arriving from another network stream), you can pipe it directly into ClickHouse. This is highly efficient because it avoids parsing the data into Java objects.

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.data.ClickHouseFormat;

public void insertJsonStream(Client client, InputStream dataStream) throws Exception {
    InsertSettings settings = new InsertSettings().compressClientRequest(true);
    try (InsertResponse response = client.insert("events", dataStream, ClickHouseFormat.JSONEachRow, settings).get()) {
        // handle response metrics or confirmation
    }
}
```

### Callback writer

For maximum performance when generating data programmatically, use the callback-based `insert`. The client opens the stream, invokes your `DataStreamWriter`, and closes the stream for you. 

This approach is highly efficient because it writes directly to the network socket. By avoiding intermediate in-memory buffers (like building a massive `List` or a large `byte[]`), you eliminate extra memory allocations and garbage collection overhead—which can otherwise cause serious performance degradation on large datasets.

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.data_formats.RowBinaryFormatWriter;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseFormat;

public void writeEventsStream(Client client, TableSchema schema, List<Event> events) throws Exception {
    ClickHouseFormat format = ClickHouseFormat.RowBinary;

    try (InsertResponse response = client.insert("events", out -> {
        RowBinaryFormatWriter writer = new RowBinaryFormatWriter(out, schema, format);
        for (Event event : events) {
            writer.setValue("id", event.id);
            writer.setValue("name", event.name);
            writer.commitRow();
        }
    }, format, new InsertSettings()).get()) {
        // handle response metrics
    }
}
```

Populate each row with `setValue(column, value)` (by name or 1-based index) and finish it with `commitRow()`. Do not close the stream yourself — the client manages the lifecycle.

When a column is itself a container and you do not already hold the whole value, use the experimental streaming writer inside the same callback. `RowBinaryStreamWriter` writes each row and each nested value as a scope. Pass the element count to `beginArray` when you know it: the length goes out immediately and the elements follow with no extra copy. Close every scope, including the row. A column you do not write is an error. `RowBinaryFormatWriter` stays the API for named cells and for values you already have in memory. The matching reader is `RowBinaryStreamReader`. The full contract is in [reader_writer_api.md](reader_writer_api.md).

The example below expects columns `id Int64`, `name String`, and `tags Array(String)`, in that order.

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.data_formats.stream.RowBinaryStreamWriter;
import com.clickhouse.client.api.data_formats.stream.ValueWriter;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseFormat;

public static class TaggedEvent {
    public long id;
    public String name;
    public List<String> tags;
}

public void writeTaggedEvents(Client client, TableSchema schema, List<TaggedEvent> events) throws Exception {
    ClickHouseFormat format = ClickHouseFormat.RowBinary;

    try (InsertResponse response = client.insert("events", out -> {
        RowBinaryStreamWriter writer = new RowBinaryStreamWriter(out, schema, format);
        for (TaggedEvent event : events) {
            try (ValueWriter row = writer.beginRow()) {
                row.writeInt64(event.id);
                row.writeString(event.name);
                List<String> tags = event.tags == null ? Collections.emptyList() : event.tags;
                try (ValueWriter tagValues = row.beginArray(tags.size())) {
                    for (String tag : tags) {
                        tagValues.writeString(tag);
                    }
                }
            }
        }
    }, format, new InsertSettings()).get()) {
        // handle response metrics
    }
}
```

A `JSON` column is written the same way. `beginJson` opens the document. A nested object becomes dotted paths, `writeNull` writes a JSON null, and an array of objects is an `Array(JSON)` whose elements are documents. The column in this example is `doc JSON`.

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.data_formats.stream.RowBinaryStreamWriter;
import com.clickhouse.client.api.data_formats.stream.ValueWriter;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseFormat;

public void writeProfile(Client client, TableSchema schema) throws Exception {
    ClickHouseFormat format = ClickHouseFormat.RowBinary;
    ClickHouseColumn nullableString = ClickHouseColumn.of("e", "Nullable(String)");
    ClickHouseColumn json = ClickHouseColumn.of("e", "JSON");

    try (InsertResponse response = client.insert("profiles", out -> {
        RowBinaryStreamWriter writer = new RowBinaryStreamWriter(out, schema, format);
        try (ValueWriter row = writer.beginRow()) {
            try (ValueWriter doc = row.beginJson()) {
                doc.writeString("name", "ada");
                try (ValueWriter address = doc.beginObject("address", 2)) {
                    address.writeString("city", "Berlin");
                    address.writeNull("zip");
                }
                try (ValueWriter tags = doc.beginArray("tags", nullableString, 3)) {
                    tags.writeString("a");
                    tags.writeNull();
                    tags.writeString("b");
                }
                try (ValueWriter items = doc.beginArray("items", json, 1)) {
                    try (ValueWriter item = items.beginJson(1)) {
                        item.writeInt64("a", 100L);
                    }
                }
            }
        }
    }, format, new InsertSettings()).get()) {
        // handle response metrics
    }
}
```

**Key classes:**

| Class | Role |
|-------|------|
| [`InsertResponse`](../client-v2/src/main/java/com/clickhouse/client/api/insert/InsertResponse.java) | Insert result; must be closed |
| [`InsertSettings`](../client-v2/src/main/java/com/clickhouse/client/api/insert/InsertSettings.java) | Per-insert configuration |
| [`DataStreamWriter`](../client-v2/src/main/java/com/clickhouse/client/api/DataStreamWriter.java) | Callback interface for writer-based inserts |

### Operation configuration — tuning heavy writes

The most useful **client settings** for writes are configured on `InsertSettings`:

| Setting | Property / method | Notes |
|---------|-------------------|-------|
| Client request compression | `InsertSettings.compressClientRequest(true)` | LZ4-compress the insert body before sending |
| HTTP compression | `InsertSettings.useHttpCompression(true)` | Sets Content-Encoding HTTP header |
| Pre-compressed data | `InsertSettings.appCompressedData(true, "gzip")` | Informs the client you are providing already-compressed data |
| Copy buffer size | `InsertSettings.setInputStreamCopyBufferSize(n)` | Stream-to-stream copy buffer size |

> **Server settings**:
> Server settings control how ClickHouse processes the ingested data. Pass them via `InsertSettings.serverSetting(key, value)`. For example, `serverSetting("async_insert", "1")` enables server-side buffering, and `serverSetting("wait_for_async_insert", "1")` determines whether the client waits for the flush.

### Idempotency — deduplication token

On a `MergeTree`-family table with deduplication enabled, the **`insert_deduplication_token`** lets the server skip duplicate blocks so retries do not create duplicate rows.
Please read [official documentation](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries) and more about [deduplication strategies](https://clickhouse.com/docs/guides/developer/deduplication).

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.data.ClickHouseFormat;

public void insertWithDeduplication(Client client, InputStream dataStream, String deduplicationToken) throws Exception {
    InsertSettings settings = new InsertSettings()
        .setDeduplicationToken(deduplicationToken);

    try (InsertResponse response = client.insert("events", dataStream, ClickHouseFormat.JSONEachRow, settings).get()) {
        // handle response metrics
    }
}
```

- Assign a **stable** token per logical batch (file name, Kafka offset, job ID).
- Use it for retry-safe pipelines and at-least-once sources (Kafka, SQS, file reprocessing).
- Requires a `MergeTree` engine with deduplication configured. See [`InsertTests.testInsertSettingsDeduplicationToken`](../client-v2/src/test/java/com/clickhouse/client/insert/InsertTests.java).
- See [integration-testing.md — Loading Data](integration-testing.md#loading-data) for how to verify the deduplication token is set correctly and honored.

### Errors & how to handle them

See the [Error model](#error-model) for the exception hierarchy and how to unwrap `ExecutionException`. Writes have **side effects**, so error handling is fundamentally harder than for reads:

| Failure | Surfaces as | Handling |
|---------|-------------|----------|
| Type mismatch, missing/extra column, quota exceeded, read-only table | `ServerException` | Mostly **not retryable** (schema errors). Fix the payload or schema. Check `isRetryable()` before retrying. |
| Transient server condition (too-many-parts `252`, memory limit `241`, network `210`, ...) | `ServerException` with `isRetryable() == true` | The built-in `retry` policy already re-sends. See the caveat below before relying on it. |
| Timeout/drop **after** the server received the body | `ServerException` code `319` (`UNKNOWN_STATUS_OF_INSERT`) or transport error | **Ambiguous** — you cannot tell whether the insert committed. Treat as "maybe written" and rely on a deduplication token so a safe re-insert cannot double-write. The client retries `319` and a lost response by default: turn off the retries of the insert if the table does not deduplicate (see [Retry Policy](#retry-policy)). |

**Retrying an insert re-sends the whole payload — this is the key difference from reads.** On a retry the client calls `DataStreamWriter.onRetry()` and then re-invokes `onOutput(...)`, so your data source must be **replayable**:

- A one-shot `InputStream`, a drained queue, or a consumed iterator **cannot be re-read** — the retry either fails or sends truncated data. Buffer the batch in memory, hand the client a rewindable source, or implement `onRetry()` to reset your stream.
- Even a successful retry can **duplicate rows** unless you set a stable `insert_deduplication_token` (see [Idempotency](#idempotency--deduplication-token) above) on a MergeTree-family table.
- If retries are not safe for your source, disable them (`client_retry_on_failures` set to `Collections.singletonList(ClientFaultCause.None)` in the `InsertSettings`, see [Retry Policy](#retry-policy)) and handle re-submission at the application level with a dedup token.
---

## Optimization

Generally we want to optimize space and time. Memory is the main space in our case. If application reads big data chunks it will cost
memory first of all. Time depends on how much memory we used for request - it unfolds into memory allocation, data processing,
work of GC. All this defines application throughput. 

First we need to picture client operations stages. All starts with request to the client to execute request, and it should find or allocate connection 
to DBs. When done client can send/receive data - request send first that actual data comes. Commonly data is processed on application side while 
reading operation and on server while write. Each stage can be optimized in own way. 

### Compression

Network is relatively slow and unstable compare to memory. Reducing number of bytes sent via network reduces number of 
expensive interactions with operating system. Compression is the best way to reduce network traffic and request time. 

Here we need to note that historically there are two ways to compress data if using HTTP: 
- Data compression - data is compressed by server logic while writing response or reading data from client. There are two algorithms - `LZ4` and 
`ZSTD`. More details in [ClickHouse Compression Modes](https://clickhouse.com/docs/guides/clickhouse/data-modelling/compression/compression-modes). 
- HTTP compression - available only for HTTP interface (java client support only HTTP right now). [ClickHouse HTTP Interface — Compression](https://clickhouse.com/docs/interfaces/http#compression) — server-side behavior for `compress`, `decompress`, and `enable_http_compression`.

Java client can use both methods. See [Java Client V2 Configuration — Client configuration](https://clickhouse.com/docs/integrations/language-clients/java/client#client-configuration) and [Compression](https://clickhouse.com/docs/integrations/language-clients/java/client#v2-compression) . By default, **read compression (`compressServerResponse`) is enabled** and **write compression (`compressClientRequest`) is disabled**. You can enable write compression and select the native block algorithm (`LZ4` or `ZSTD`) at client initialization or per operation:


#### Configuration examples 


```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.CompressionMethod;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;

public Client.Builder configureNativeCompression(Client.Builder baseClient) {
    return baseClient
        .compressServerResponse(true) // enabled by default for reads
        .compressClientRequest(true)  // enable native block compression for writes
        .compressionMethod(CompressionMethod.LZ4) // use LZ4 (default is ZSTD)
        .setLZ4UncompressedBufferSize(65536);
}

public void insertWithClientCompression(Client client, InputStream dataStream) throws Exception {
    // Enable or override write compression for a single insert operation
    InsertSettings settings = new InsertSettings()
        .compressClientRequest(true)
        .setOption(ClientConfigProperties.COMPRESSION_METHOD.getKey(), CompressionMethod.ZSTD);

    try (InsertResponse response = client.insert("events", dataStream, ClickHouseFormat.RowBinary, settings).get()) {
        // handle response metrics
    }
}

public void queryWithoutCompression(Client client) throws Exception {
    // Disable server response compression for a specific small query if needed
    QuerySettings settings = new QuerySettings()
        .setOption(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), false);

    try (QueryResponse response = client.query("SELECT * FROM events LIMIT 10", settings).get()) {
        // process response
    }
}
```

**Enabling HTTP compression**

Enable HTTP compression when routing traffic through HTTP proxies/load balancers that inspect standard HTTP encodings or when you want to use `gzip`, `deflate`, `zstd`, or framed `lz4`.

When `useHttpCompression(true)` is set, the client defaults to `lz4` (`Accept-Encoding: lz4` for reads and `Content-Encoding: lz4` for writes). To use another algorithm (`gzip`, `zstd`, or `deflate`), set the `Accept-Encoding` or `Content-Encoding` HTTP header:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;

public Client.Builder configureHttpCompression(Client.Builder baseClient) {
    return baseClient
        .useHttpCompression(true)
        .compressServerResponse(true) // sends Accept-Encoding: lz4 by default
        .compressClientRequest(true); // sends Content-Encoding: lz4 by default
}

public void queryWithHttpCompression(Client client, String compressionAlgo) throws Exception {
    // compressionAlgo can be "lz4", "zstd", "gzip", or "deflate"
    QuerySettings settings = new QuerySettings()
        .httpHeader("Accept-Encoding", compressionAlgo);

    try (QueryResponse response = client.query("SELECT * FROM events", settings).get()) {
        // response stream is automatically decompressed by the client
    }
}

public void insertWithHttpCompression(Client client, InputStream dataStream, String compressionAlgo) throws Exception {
    // compressionAlgo can be "lz4", "zstd", "gzip", or "deflate"
    InsertSettings settings = new InsertSettings()
        .useHttpCompression(true)
        .compressClientRequest(true)
        .httpHeader("Content-Encoding", compressionAlgo);

    try (InsertResponse response = client.insert("events", dataStream, ClickHouseFormat.JSONEachRow, settings).get()) {
        // handle response metrics
    }
}
```

**Writing pre-compressed application data**

If your application already receives or stores compressed files/streams (for example, `.gz` or `.lz4` files in object storage), use `InsertSettings.appCompressedData(true, "<algorithm>")`. The client skips compressing the stream itself and sends the raw compressed bytes directly to ClickHouse with `enable_http_compression=1` and `Content-Encoding: <algorithm>`:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.data.ClickHouseFormat;

public void insertPreCompressedStream(Client client, InputStream gzippedJsonStream) throws Exception {
    InsertSettings settings = new InsertSettings()
        .appCompressedData(true, "gzip");

    try (InsertResponse response = client.insert("events", gzippedJsonStream, ClickHouseFormat.JSONEachRow, settings).get()) {
        // handle response metrics
    }
}
```

> **Important notes & constraints:**
> - **Parameterized queries with form data (`useHttpFormDataForQuery(true)`):** When `client.http.use_form_request_for_query` is enabled, query parameters are sent as `multipart/form-data` in the request body. Client-side request compression (`decompress`) is automatically disabled for multipart query requests, while server response compression (`compress`) remains active.
> - **Dependencies in standard vs. shaded jar:** Compression relies on `org.lz4:lz4-pure-java`, `com.github.luben:zstd-jni`, and `org.apache.commons:commons-compress`. In restricted environments where native JNI libraries cannot be loaded, call `disableNativeCompression(true)` on `Client.Builder`. 


### Connection Pool 

Connection pools is mostly useful when application handles many concurrent request because pool can utilize each connection more (creating a new one 
is expensive because of SSL handshake and initialization in the OS). In this case client should have been configured to have enough max number of connections. When limit is reached then all new request will line up and it will significantly increase operation time what will cause timeouts. However making max number of connections may result on uncontrolled pool grow what can overload client. 

See [Client - Connection Pooling](https://clickhouse.com/docs/integrations/language-clients/java/client#connection-pooling) for details about configuration.


### JVM Memory and GC 

Data processing consumes memory, and it creates different problems down the road. Java application commonly uses objects to store data and when 
reading a lot of data many objects are created on the heap. After processing all these objects should be GC'ed. Usually it happens on the edge of two requests (one finished and one starting).
The new request needs memory for its object and GC has to work hard to free it what may result in long world pause. This creates second problem network gets more data queued for client. 

Selection of proper GC would help and here is [official guide](https://docs.oracle.com/en/java/javase/27/gctuning/introduction-garbage-collection-tuning.html).
Allocating adequate amount of memory for JVM will reduce GC pressure but costs so we recommend load testing to find optimal values.
Using objects pool reduces number of memory allocations however considered unsafe in some cases (to avoid cross-talk, for example, when data of one customers present in objects of another customer).

## Step 8 — Metadata & schema discovery

**Goal:** obtain table and query schemas using the client API.

### Table schema from a table name

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;

public void inspectTableSchema(Client client, String tableName) {
    TableSchema schema = client.getTableSchema(tableName);
    // Alternatively, specify database explicitly:
    // TableSchema schema = client.getTableSchema(tableName, "analytics");

    for (ClickHouseColumn column : schema.getColumns()) {
        System.out.println(column.getColumnName() + " : " + column.getDataType());
    }
}
```

Internally runs `DESCRIBE TABLE` and parses via [`TableSchemaParser`](../client-v2/src/main/java/com/clickhouse/client/api/internal/TableSchemaParser.java).

### Schema from a query

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.metadata.TableSchema;

public TableSchema getQuerySchema(Client client) {
    return client.getTableSchemaFromQuery(
        "SELECT id, name, created_at FROM events WHERE id > 0");
}
```

### POJO registration

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.metadata.TableSchema;

public void registerAndProcessEvents(Client client) throws Exception {
    TableSchema schema = client.getTableSchema("events");
    client.register(Event.class, schema);

    // The typed queryAll takes the target class AND the schema to bind against.
    List<Event> events = client.queryAll("SELECT * FROM events", Event.class, schema);

    try (InsertResponse response = client.insert("events", events).get()) {
        // handle response metrics or confirmation
    }
}
```

Field-to-column matching is controlled by [`ColumnToMethodMatchingStrategy`](../client-v2/src/main/java/com/clickhouse/client/api/metadata/ColumnToMethodMatchingStrategy.java) (default: camelCase field → snake_case column). You can also register a known schema directly with `client.registerTableSchema("events", schema)`.

### Tools summary

| Tool | Method | Use case |
|------|--------|----------|
| Table schema | `getTableSchema(table)` | Inserts, POJO binding, writers |
| Query schema | `getTableSchemaFromQuery(sql)` | Dynamic queries, unknown result shape |
| POJO registry | `register(Class, schema)` | Typed query/insert |
| Column metadata | `TableSchema.getColumnByName(name)` | Type-aware read/write |
| Server info | `client.loadServerInfo()` (returns `void`) | Refreshes cached server info; then read `getServerVersion()`, `getServerTimeZone()`, `getUser()` |

---

## Step 9 — Miscellaneous features

### Runtime credentials & Access Tokens

ClickHouse supports authentication via access tokens (e.g., JWTs) instead of traditional username/password credentials. This is common in cloud deployments or when using an authentication proxy.

> **JWT Authentication Note:** JWT authentication is a **ClickHouse Cloud-only feature** intended for **user-to-service authentication**. Using JWT for **service-to-service** communication is **not recommended** due to short token lifespans and the requirement to refresh tokens. If token refreshing is necessary, use `client.updateBearerToken(...)`. For complete details, see [JWT Authentication in ClickHouse Cloud](https://clickhouse.com/docs/concepts/features/security/external-authenticators/jwt) and [Java Client JWT Authentication](https://clickhouse.com/docs/integrations/language-clients/java/client#jwt-authentication).

You can configure token authentication when building the client:

```java
import com.clickhouse.client.api.Client;

public Client.Builder createBearerAuthClient() {
    return new Client.Builder()
        .addEndpoint("https://my-cluster:8443")
        // Use either setAccessToken (raw token) OR useBearerTokenAuth (prepends "Bearer ")
        .useBearerTokenAuth("my_jwt_token");
}
```

> **Constraint:** You cannot mix authentication mechanisms. A client must be built with either a username/password OR a token, not both.

**Realtime credential updates**

If your application uses short-lived credentials (like expiring JWTs or rotated passwords), you can update the credentials on an existing `Client` instance without recreating it. All subsequent requests will use the new credentials:

```java
import com.clickhouse.client.api.Client;

public void updateBearerToken(Client client, String newJwtToken) {
    // If the client was built with a bearer token:
    client.updateBearerToken(newJwtToken);
}

public void updateAccessToken(Client client, String newRawToken) {
    // If the client was built with a raw access token:
    client.updateAccessToken(newRawToken);
}

public void updateBasicCredentials(Client client, String user, String newPassword) {
    // If the client was built with a username/password:
    client.updateUserAndPassword(user, newPassword);
}
```

> **Note:** The authentication *method* is fixed at construction time. If you built the client with a password, you cannot switch to a token at runtime (and vice versa). Attempting to do so will throw a `ClientMisconfigurationException`.

**Impersonation and Roles**

Updating the username and password at runtime is particularly useful for **impersonation** (e.g., a proxy or BI tool switching to a specific user's context). When using this pattern, the initial user passed to the `Client.Builder` should have limited permissions (e.g., only enough to bootstrap or `CREATE USER`/`GRANT`).

Alternatively, you can manage access using **roles** instead of switching users. Roles can be set globally on the client or overridden per-operation:

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;

public void configureClientRoles(Client client, List<String> roles) {
    // Set roles globally for all subsequent operations on this client
    client.setDBRoles(roles);
}

public void queryWithCustomRoles(Client client, List<String> roles) throws Exception {
    // Or set roles per-operation
    QuerySettings settings = new QuerySettings().setDBRoles(roles);
    try (QueryResponse response = client.query("SELECT * FROM sensitive_data", settings).get()) {
        // process response
    }
}
```

### Sessions

A [`Session`](../client-v2/src/main/java/com/clickhouse/client/api/Session.java) carries ClickHouse HTTP session state (`session_id`, `session_check`, `session_timeout`, `session_timezone`). This is completely optional and only needed if your application relies on ClickHouse session context.

- **Client-wide** — `Client.Builder.use(session)` applies to every operation.
- **Operation-wide** — `QuerySettings.use(session)` / `InsertSettings.use(session)` overrides the session per request.

> **Note on sessions behind a load balancer:** Using sessions behind a load balancer requires **server affinity** (sticky sessions). A session is pinned to a specific ClickHouse node; if a session-bound request is routed to a different node, it will fail. See the [Sessions example](../examples/client-v2/src/main/java/com/clickhouse/examples/client_v2/Sessions.java).

> **Note on timeouts and cancels:** a socket timeout and `cancelTransportRequest` do not stop the query on the server, and the session stays locked (`SESSION_IS_LOCKED`) until the query ends. See [Sessions](https://clickhouse.com/docs/integrations/language-clients/java/client#sessions) for how to free the session.

---

## Observability & Monitoring

The ClickHouse Java Client (V2) provides built-in observability features designed around OpenTelemetry semantic conventions and Micrometer metrics. The client enables monitoring operational durations, throughput, retries, server execution statistics, connection pool status, and distributed tracing spans.

For complete metric definitions, span hierarchies, attributes, dependency specifications, and custom recorder implementation details, see the [Client V2 Observability Documentation](https://clickhouse.com/docs/integrations/language-clients/java/client#v2-o11y).

### Client Builder Observability API

The `Client.Builder` provides methods to configure metrics collection, connection pool monitoring, and distributed tracing:

- `setMetricsRecorder(MetricsRecorder recorder)` — Registers a metrics recorder for operational metrics (`DefaultMetricsRecorder.NOOP` by default).
- `setSpanRecorder(SpanRecorder recorder)` — Registers a span recorder for distributed tracing (`DefaultSpanRecorder.NOOP` by default).
- `registerClientMetrics(Object registry, String groupName)` — Binds Apache HttpClient connection pool metrics to a Micrometer `MeterRegistry`.

Built-in recorders are provided via `OpenTelemetrySpanRecorder` and `MicrometerMetricsRecorder`. For configuration examples, integration patterns, and classpath dependency requirements, see the [Client Builder Observability API Documentation](https://clickhouse.com/docs/integrations/language-clients/java/client#v2-o11y-builder-api).

### Metrics & Spans Overview

Client V2 automatically exports operational metrics, connection pool statistics, and distributed tracing spans:

- **Metrics:** Operational timers/counters (`db.client.operation.duration`, `clickhouse.client.operation.count`, retries), connection pool gauges, and in-band execution statistics (`OperationMetrics`). See [Metrics Reported Documentation](https://clickhouse.com/docs/integrations/language-clients/java/client#v2-o11y-metrics).
- **Spans:** Parent-child span hierarchy representing operations (`QUERY` / `INSERT`) and transport requests (`POST`). See [Spans Reported Documentation](https://clickhouse.com/docs/integrations/language-clients/java/client#v2-o11y-spans) and [Span Attributes Documentation](https://clickhouse.com/docs/integrations/language-clients/java/client#v2-o11y-span-attributes).
- **Custom Recorders:** Applications can extend `DefaultMetricsRecorder` or `DefaultSpanRecorder` to integrate custom telemetry backends. See [Custom Recorders Documentation](https://clickhouse.com/docs/integrations/language-clients/java/client#v2-o11y-custom-recorders).

For a complete production-style Spring Boot service demonstrating telemetry setup, connection pooling, and trace context propagation across `@Async` boundaries, see the `examples/demo-spring-service` module in this repository.

---

## Error model

This is the shared exception reference used by the read ([Step 6](#step-6--read-operations--tuning)) and write ([Step 7](#step-7--write-operations--tuning)) error sections. All exceptions extend [`ClickHouseException`](../client-v2/src/main/java/com/clickhouse/client/api/ClickHouseException.java) (an unchecked `RuntimeException`). Because operations return `CompletableFuture`, a failed operation surfaces its cause wrapped in `java.util.concurrent.ExecutionException` when you call `.get()`; unwrap it with `getCause()`.

| Exception | Meaning | Typical cause |
|-----------|---------|---------------|
| [`ServerException`](../client-v2/src/main/java/com/clickhouse/client/api/ServerException.java) | ClickHouse rejected the request | Bad SQL, type mismatch, missing table; inspect `getCode()` for the CH error code, `isRetryable()`, and `getQueryId()` |
| [`ClientException`](../client-v2/src/main/java/com/clickhouse/client/api/ClientException.java) | Client-side or response-reading failure | Serialization, format reader/writer, mid-stream response read failure, or usage error |
| [`ClientMisconfigurationException`](../client-v2/src/main/java/com/clickhouse/client/api/ClientMisconfigurationException.java) | Invalid configuration | Mixed auth mechanisms; runtime mechanism switch |
| [`ConnectionInitiationException`](../client-v2/src/main/java/com/clickhouse/client/api/ConnectionInitiationException.java) | Could not establish a connection | Wrong endpoint, connect/pool timeout, stale connection |
| [`DataTransferException`](../client-v2/src/main/java/com/clickhouse/client/api/DataTransferException.java) | I/O failure while sending the request or awaiting response headers | Socket timeout or broken pipe during request execution |
| [`TransportException`](../client-v2/src/main/java/com/clickhouse/client/api/TransportException.java) | Transport-protocol failure | TLS/SSL handshake or framing failure (`SSLException`) |

```java
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.query.QueryResponse;

public void executeQueryWithErrorHandling(Client client, String sql) throws Exception {
    try (QueryResponse response = client.query(sql).get()) {
        // process query response
    } catch (ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof ServerException) {
            ServerException se = (ServerException) cause;
            // ServerException.TABLE_NOT_FOUND == 60
            // Handle or log ClickHouse specific error:
            // se.getCode(), se.getQueryId(), se.isRetryable(), se.getMessage()
        }
        throw e;
    }
}
```

> **On built-in retries.** `ServerException.isRetryable()` marks transient server codes (timeouts, network, memory-limit, too-many-parts, ...) and the client's own `retry` policy already re-sends those, except server error `159` (`TIMEOUT_EXCEEDED`), which is re-sent only when `client_retry_on_failures` contains `ServerTimeoutExceeded`. Do not add a second retry loop on top without accounting for it. Retries behave very differently for reads vs writes — see the per-operation "Errors & how to handle them" sections for the details (in particular, an insert retry must re-send the whole payload).

## References

**External resources:**

| Resource | Link |
|----------|------|
| Official docs | [clickhouse.com/docs/integrations/language-clients/java/client](https://clickhouse.com/docs/integrations/language-clients/java/client) |
| Javadoc | [javadoc.io/doc/com.clickhouse/client-v2](https://javadoc.io/doc/com.clickhouse/client-v2) |
| Artifact (versions + build snippets) | [central.sonatype.com/artifact/com.clickhouse/client-v2](https://central.sonatype.com/artifact/com.clickhouse/client-v2) |
| Runnable examples | [examples/client-v2](../examples/client-v2) |
| Full property reference | [`ClientConfigProperties`](../client-v2/src/main/java/com/clickhouse/client/api/ClientConfigProperties.java) and [ClickHouse server settings](https://clickhouse.com/docs/operations/settings/settings) |

**Related documents in this repository:**

- [integration-index.md](integration-index.md) — choosing JDBC vs Client
- [integration-jdbc.md](integration-jdbc.md) — JDBC integration path
- [integration-ops.md](integration-ops.md) — operations and observability guide
- [authentication.md](authentication.md) — full authentication and TLS reference (referenced from Steps 2–3)
- [features.md](features.md) — compatibility contract (referenced from Step 5)
- [integration-testing.md](integration-testing.md) — integration testing recommendations and practices
