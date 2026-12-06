# Troubleshooting Guide

Short answers to common problems with the Java Client (`client-v2`), the JDBC driver (`jdbc-v2`) and the V1 stack
(`clickhouse-client`, `clickhouse-http-client` and the V1 JDBC driver). Each row gives a symptom, its cause and the fix.
The links go to the full description.

## Before You Start

- **Find the component.** The artifact `com.clickhouse:clickhouse-jdbc` runs `jdbc-v2`. The system property or the URL
  parameter `clickhouse.jdbc.v1=true` selects the V1 driver. To find the module of a class in a stack trace, see
  [source-map.md](source-map.md).
- **Find the root cause.** In `client-v2`, the error can be the cause of another exception, for example of an
  `ExecutionException` (with `async=true`) or of a `ClientException` (`Client#queryAll`): read the chain of causes.
  `jdbc-v2` puts the client exception in `SQLException#getCause()` and, for most server errors, the server error code in
  `SQLException#getErrorCode()`.
- **Find the query on the server.** Get the query ID (`ServerException#getQueryId()`, `QueryResponse#getQueryId()` or
  `queryId` in the exception message) and read `system.query_log`. `jdbc-v2` sets a query ID for each statement. For a
  `client-v2` error that does not come from the server, the message has a query ID only when the application sets one
  (`QuerySettings#setQueryId` or `Client.Builder#setQueryIdGenerator`). See
  [integration-ops.md](integration-ops.md#2-query-correlation-with-server-logs-systemquery_log).
- **Read the logs.** Set the logger `com.clickhouse.client.api` (`client-v2`), `com.clickhouse.jdbc` (JDBC) or
  `com.clickhouse.client` (V1) to `DEBUG`. In the same configuration, set the Apache HttpClient loggers to `INFO`: at
  `DEBUG`, they write the request headers with the credentials. Their names start with `org.apache.hc`, or in a jar
  with the classifier `all`, with `com.clickhouse.shaded.org.apache.hc` (`client-v2`) or
  `com.clickhouse.client.internal.org.apache.hc` (`clickhouse-jdbc`, also with the classifier `all-dependencies`). The
  last one is under `com.clickhouse.client`: it gets the `DEBUG` level of `com.clickhouse.client` unless it has its own
  level, for example `<logger name="com.clickhouse.client.internal.org.apache.hc" level="INFO"/>` in Logback. See
  "Logging" in [clickhouse-docs/index.mdx](clickhouse-docs/index.mdx).

## Configuration

| Symptom | Cause and fix |
|---------|---------------|
| `ClientMisconfigurationException: Unknown and unmapped config properties: [<name>]`. In JDBC: `SQLException: Failed to create connection` with this cause. | `client-v2` accepts the keys of `ClientConfigProperties` (and, in JDBC, of `DriverProperties`), and keys with the prefix `clickhouse_setting_`, `http_header_` or `custom_` (`custom_settings_prefix`). Send a server setting as `clickhouse_setting_<name>` (`Client.Builder#serverSetting`) and an HTTP header as `http_header_<name>` (`Client.Builder#httpHeader`). With `ignore_unknown_config_key=true`, the client logs a warning and ignores the property. |
| A V1 property has no effect or fails after the move to V2. | Some names, defaults and units changed. See the migration tables in [client.mdx](clickhouse-docs/client.mdx) ("Configuration Parameters Match") and [jdbc.mdx](clickhouse-docs/jdbc.mdx) ("Configuration Changes"). For example, V2 sends `custom_http_headers` to the server as a custom setting (prefix `custom_`), not as headers: use one `http_header_<name>` property for each header. |
| The server does not stop a long query, although `max_execution_time` is set (V2). | In V2, `max_execution_time` (`Client.Builder#setExecutionTimeout`) is a client property in milliseconds. The client does not send it to the server. For the server limit (in seconds), set `clickhouse_setting_max_execution_time`, `QuerySettings#setMaxExecutionTime` or, in JDBC, `Statement#setQueryTimeout`. In V1, `max_execution_time` is the server limit in seconds. |
| A JDBC connection to port `8443` fails with `NoHttpResponseException` (`<host>:8443 failed to respond`). | `jdbc-v2` does not select HTTPS from the port: `jdbc:clickhouse://host:8443` uses HTTP. Use `jdbc:clickhouse:https://host:8443` or the property `ssl=true`. |
| A JDBC property in `Properties` has no effect. | A property in the URL overrides the same property in `Properties`. |
| `IllegalArgumentException: USE_TIME_ZONE option cannot be used when using server timezone` (`client-v2`). | `use_time_zone` needs `use_server_time_zone=false`. `Client.Builder#useTimeZone` sets both. The JDBC driver sets `use_server_time_zone=false` when the URL or `Properties` has `use_time_zone` and no `use_server_time_zone`. |
| `IllegalArgumentException: No enum constant ...ProxyType.http`. | Write `proxy_type` in upper case: `HTTP` or `SOCKS`. |
| `ServerException`: `Authentication failed: password is incorrect, or there is no user with such name` (code `516` or `194`). | The user name or the password is wrong or not set. Set `user` and `password` (`Client.Builder#setUsername`, `Client.Builder#setPassword`). In JDBC, the URL, `Properties` or the arguments of `DriverManager#getConnection` give them. |
| `ServerException` with code `164` (`READONLY`): `Cannot modify '<setting>' setting in readonly mode`. | The user has `readonly=1` and cannot change settings. For this user, remove the settings that the client sends, for example the `clickhouse_setting_<name>` properties and `Statement#setQueryTimeout` (it sends `max_execution_time`). |

## Network

| Symptom | Cause and fix |
|---------|---------------|
| `ConnectionInitiationException` caused by `UnknownHostException`, `HttpHostConnectException: ... Connection refused` or `ConnectTimeoutException`. | The host or the port is wrong, or a firewall blocks the connection. The default ports are `8123` (HTTP) and `8443` (HTTPS). From the application host, check the endpoint with `curl http://<host>:8123/ping`. `jdbc-v2` can show these errors at the first statement, not at `getConnection`. |
| `ConnectionInitiationException` caused by `ConnectionRequestTimeoutException`. | All connections of the pool are in use. The pool has `max_open_connections` connections (default `10`), and a request waits `connection_request_timeout` milliseconds (default `10000`) for one. Close each `QueryResponse`, `InsertResponse` and `ResultSet` (use try-with-resources), and set `max_open_connections` to the peak number of parallel operations. The client retries this error (`retry`, default `3`), so a request can wait four times `connection_request_timeout`. See [integration-ops.md](integration-ops.md#1-connection-pool-starvation). |
| `ConnectionInitiationException` caused by `NoHttpResponseException`. | The server, a load balancer or a proxy closed an idle connection of the pool. By default, the client keeps an idle connection for the time in the `Keep-Alive` header of the server (for example `timeout=30`). If a load balancer or a proxy closes idle connections earlier, set `http_keep_alive_timeout` (`Client.Builder#setKeepAliveTimeout`) to a shorter time. The client retries this error by default (`retry`, default `3`). If the first request fails, check for HTTP on an HTTPS port (see [Configuration](#configuration)). |
| `DataTransferException` caused by `SocketTimeoutException: Read timed out` (V2), or `Read timed out` in the error message (V1). | The server sent no data during `socket_timeout` milliseconds. The default is `0` (no timeout) in V2 and `30000` in V1. Set a value that is longer than the longest wait for data. With `wait_end_of_query=1`, the server sends no data until the query ends. In JDBC, `Connection#setNetworkTimeout` also sets it. The client does not retry this error by default. |
| A request waits and does not end. | The network dropped the connection and the client did not get a message. `client-v2` has no socket timeout by default: set `socket_timeout`. `client-v2` does not apply the property `socket_keepalive` ([#3092](https://github.com/ClickHouse/clickhouse-java/issues/3092)). |
| `TransportException: SSL Problem` caused by `SSLHandshakeException` (for example, `PKIX path building failed`). | The JVM does not trust the server certificate. Set `sslrootcert` (`Client.Builder#setRootCertificate`) to the CA certificate, or set a trust store (`trust_store`, `key_store_password`, `key_store_type`). `ssl_mode=VERIFY_CA` does not check the host name. V1 uses `ssl`, `sslmode` (`strict` or `none`) and `sslrootcert`. For SSL authentication, see the note in "Authentication" in [client.mdx](clickhouse-docs/client.mdx). |
| `TransportException: SSL Problem` caused by `SSLException: Unsupported or unrecognized SSL message`. | The client uses HTTPS on an HTTP port (for example `8123`). Use the HTTPS port (`8443`) or HTTP. |
| The connection through a proxy fails, for example with `Server returned '502 Bad gateway'`. | Set `proxy_type`, `proxy_host` and `proxy_port` (`Client.Builder#addProxy`): the client uses a proxy only when all three are set. For an HTTP proxy with authentication, also set `proxy_user` and `proxy_password` (`Client.Builder#setProxyCredentials`). |

## Data Transfer

| Symptom | Cause and fix |
|---------|---------------|
| A read fails in the middle of a result with a parse or connection error, for example `ClientException: Failed to read value for column ...` caused by `ConnectionClosedException: Premature end of chunk coded message body`. | The query failed on the server after the server sent some rows. The client cannot show the server error in this case ([#2702](https://github.com/ClickHouse/clickhouse-java/issues/2702)): find it in `system.query_log` with the query ID. With `wait_end_of_query=1`, the application gets a `ServerException` with the error code and no rows. See "Waiting for the End of a Query" in [jdbc.mdx](clickhouse-docs/jdbc.mdx). |
| `OutOfMemoryError` with a large result. | `Client#queryAll` keeps all rows in memory. For a large result, use `Client#query` and read the rows one at a time with `Client#newBinaryFormatReader`. |
| An insert from an `InputStream` fails on a retry, or the table has duplicate rows after a retry. | A retry sends the data again: the data source must be readable again. A retry after the server got the data can insert the rows two times. See "Retries and Input Streams" in [client.mdx](clickhouse-docs/client.mdx) and [Idempotency](integration-client.md#idempotency--deduplication-token) in the client integration guide. |
| Date and time values are different from the expected values by some hours. | By default (`use_server_time_zone=true`), the client decodes `Date` and `DateTime` values with the time zone of the server. To use another time zone, set `use_time_zone` (see [Configuration](#configuration)). See [date-time-guide.mdx](clickhouse-docs/date-time-guide.mdx). |
| `ResultSet#getObject()` returns a class that is different from V1. | The JDBC type mapping changed in V2. See "Data Types Changes" in [jdbc.mdx](clickhouse-docs/jdbc.mdx). To select a class, use `jdbc_type_mappings` (for example `UInt64=java.lang.String`). |

## Misc

| Symptom | Cause and fix |
|---------|---------------|
| No log messages from the client. | The classpath has no SLF4J provider. Add one, for example Logback. See "Logging" in [clickhouse-docs/index.mdx](clickhouse-docs/index.mdx). |
| `NoClassDefFoundError: io/opentelemetry/...` or `io/micrometer/...`. | Add the telemetry dependencies. See [integration-ops.md](integration-ops.md#3-missing-classpath-dependencies). |
| `SQLFeatureNotSupportedException`. | `jdbc-v2` does not support the method or the value. With `jdbc_ignore_unsupported_values=true`, the driver ignores many of these calls: such a call then has no effect. |

## Report a Problem

If this guide does not solve the problem, [open an issue](https://github.com/ClickHouse/clickhouse-java/issues/new/choose).
Give the client version, the server version, the full stack trace, the query ID and the smallest code that shows the
problem.
