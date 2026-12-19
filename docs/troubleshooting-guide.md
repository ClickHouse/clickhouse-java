# Troubleshooting Guide

Short answers to common problems with the Java Client (`client-v2`) and the JDBC driver (`jdbc-v2`). The JDBC driver
uses the Java Client to connect and to transfer data: the [Java Client](#java-client) sections also apply to JDBC, and
the [JDBC Driver](#jdbc-driver) section gives only what is different. Each row gives a symptom, its cause and the fix.

## Before You Start

- **Find the root cause.** The error can be the cause of another exception, for example of an `ExecutionException`
  (with `async=true`), of a `ClientException` (`Client#queryAll`) or of an `SQLException`: read the chain of causes. To
  find the module of a class in a stack trace, see [source-map.md](source-map.md).
- **Find the query on the server.** Get the query ID (`ServerException#getQueryId()`, `QueryResponse#getQueryId()` or
  `queryId` in the exception message) and read `system.query_log`. For an error that does not come from the server, the
  message has a query ID only when the application sets one (`QuerySettings#setQueryId` or
  `Client.Builder#setQueryIdGenerator`). See
  [integration-ops.md](integration-ops.md#2-query-correlation-with-server-logs-systemquery_log).
- **Read the logs.** Set the logger `com.clickhouse.client.api` (Java Client) or `com.clickhouse.jdbc` (JDBC) to
  `DEBUG`. In the same configuration, set the Apache HttpClient loggers to `INFO`: at `DEBUG`, they write the request
  headers with the credentials. Their names start with `org.apache.hc`, or in a jar with the classifier `all`, with
  `com.clickhouse.shaded.org.apache.hc` (`client-v2`) or `com.clickhouse.client.internal.org.apache.hc`
  (`clickhouse-jdbc`, also with the classifier `all-dependencies`), for example
  `<logger name="com.clickhouse.client.internal.org.apache.hc" level="INFO"/>` in Logback. See "Logging" in
  [clickhouse-docs/index.mdx](clickhouse-docs/index.mdx).

## Java Client

### Configuration

| Symptom | Cause and fix |
|---------|---------------|
| `ClientMisconfigurationException: Unknown and unmapped config properties: [<name>]`. | The client accepts the keys of `ClientConfigProperties`, and keys with the prefix `clickhouse_setting_`, `http_header_` or `custom_` (`custom_settings_prefix`). Send a server setting as `clickhouse_setting_<name>` (`Client.Builder#serverSetting`) and an HTTP header as `http_header_<name>` (`Client.Builder#httpHeader`). With `ignore_unknown_config_key=true`, the client logs a warning and ignores the property. |
| The server does not stop a long query, although `max_execution_time` is set. | `max_execution_time` (`Client.Builder#setExecutionTimeout`) is a client property in milliseconds. The client does not send it to the server. For the server limit (in seconds), set `clickhouse_setting_max_execution_time` or `QuerySettings#setMaxExecutionTime`. |
| `IllegalArgumentException: USE_TIME_ZONE option cannot be used when using server timezone`. | `use_time_zone` needs `use_server_time_zone=false`. `Client.Builder#useTimeZone` sets both. |
| `IllegalArgumentException: No enum constant ...ProxyType.http`. | Write `proxy_type` in upper case: `HTTP` or `SOCKS`. |
| `ServerException`: `Authentication failed: password is incorrect, or there is no user with such name` (code `516` or `194`). | The user name or the password is wrong or not set. Set `user` and `password` (`Client.Builder#setUsername`, `Client.Builder#setPassword`). |
| `ServerException` with code `164` (`READONLY`): `Cannot modify '<setting>' setting in readonly mode`. | The user has `readonly=1` and cannot change settings. For this user, remove the settings that the client sends, for example the `clickhouse_setting_<name>` properties (in JDBC, also `Statement#setQueryTimeout`, which sends `max_execution_time`: set `jdbc_ignore_query_timeout=true` and stop long queries with `Statement#cancel()` from your own timer). |

### Network

Check the connection first, from the host, container or pod of the application:

- `curl https://<host>:8443/ping` (HTTPS) or `curl http://<host>:8123/ping` (HTTP) returns `Ok.` and needs no
  credentials. If it fails, check the host name, the port, the firewalls and the route to the server.
- `curl --user <user> 'https://<host>:8443/?query=SELECT%201'` returns `1` (curl asks for the password). This also
  checks the credentials.
- ClickHouse Cloud accepts only TLS: use port `8443` and `https://`
  ([connection details](https://clickhouse.com/docs/get-started/quickstarts/obtain-your-cloud-connection-details)). A
  Cloud service rejects connections from addresses that are not in its
  [IP access list](https://clickhouse.com/docs/products/cloud/guides/security/connectivity/setting-ip-filters).
- If the application connects through a proxy, a load balancer or a VPN, check on the same path, for example with
  `curl --proxy http://<proxy-host>:<port>`. A check from another host or network can give another result.

Each timeout limits one part of an operation:

| Setting | What it limits | Default |
|---------|----------------|---------|
| `connection_request_timeout` | The wait for a free connection of the pool. | `10000` ms |
| `connection_timeout` | The opening of a connection to the server. | 3 minutes |
| `socket_timeout` | The wait for data from the server, on each read. It does not limit the time of the request. | `0` (no limit) |
| `clickhouse_setting_max_execution_time` | The time of the query on the server, in seconds. | `0` (no limit) |
| `http_keep_alive_timeout` | The time that an idle connection stays in the pool. | The `Keep-Alive` header of the server (for example `timeout=30`) |
| `connection_ttl` | The time that the pool reuses a connection, from when the connection opens. | `-1` (no limit) |
| `http_send_timeout`, `http_receive_timeout` (server) | The wait of the server to send data to the client, and to get data from the client, in seconds. A value that the client sends with the query does not change them. | `30` |

| Symptom | Cause and fix |
|---------|---------------|
| `ConnectionInitiationException` caused by `UnknownHostException`, `HttpHostConnectException: ... Connection refused` or `ConnectTimeoutException`. | The host or the port is wrong, or a firewall blocks the connection. The default ports are `8123` (HTTP) and `8443` (HTTPS). Check the connection as above. |
| `ConnectionInitiationException` caused by `ConnectionRequestTimeoutException`. | All connections of the pool are in use. The pool has `max_open_connections` connections (default `10`). Close each `QueryResponse` and `InsertResponse` (use try-with-resources), and set `max_open_connections` to the peak number of parallel operations. The client retries this error (`retry`, default `3`), so a request can wait four times `connection_request_timeout`. See [integration-ops.md](integration-ops.md#1-connection-pool-starvation). |
| `ConnectionInitiationException` caused by `NoHttpResponseException` on a connection that worked before. | A stale connection: the server, a load balancer or a proxy closed an idle connection of the pool. The client checks a connection that was idle for more than 5 seconds before it uses it again, and retries this error (`retry`, default `3`). The server can have run the request already, so a retry can run a write statement two times: to turn off the retries of an operation or a JDBC connection, see "Retry Policy" in [integration-client.md](integration-client.md#retry-policy) and "Retriable Operations" in [integration-jdbc.md](integration-jdbc.md#retriable-operations). If a load balancer or a proxy closes idle connections earlier than the server, set `http_keep_alive_timeout` (`Client.Builder#setKeepAliveTimeout`) to a shorter time. |
| The first request to an HTTPS port (for example `8443`) fails with `ConnectionInitiationException` caused by `NoHttpResponseException`. | The client uses HTTP on an HTTPS port. A ClickHouse server closes such a connection with no answer (`curl`: `Empty reply from server`). A proxy or a load balancer on the port can return another error. Use `https://` in the endpoint (`Client.Builder#addEndpoint`). |
| `TransportException: SSL Problem` caused by `SSLException: Unsupported or unrecognized SSL message`. | The client uses HTTPS on an HTTP port (for example `8123`). Use the HTTPS port (`8443`) or HTTP. |
| `TransportException: SSL Problem` caused by `SSLHandshakeException` (for example, `PKIX path building failed`). | The JVM does not trust the server certificate. Set `sslrootcert` (`Client.Builder#setRootCertificate`) to the CA certificate, or set a trust store (`trust_store`, `key_store_password`, `key_store_type`). `ssl_mode=VERIFY_CA` does not check the host name. For SSL authentication, see the note in "Authentication" in [client.mdx](clickhouse-docs/client.mdx). |
| `DataTransferException` caused by `SocketTimeoutException: Read timed out`. | The server sent no data during `socket_timeout` milliseconds. The server sends data when its output buffer is full or when the query ends: a query whose result is small (after compression) sends no data until it ends. Set `socket_timeout` to a time longer than the longest time with no data. The client does not retry this error by default. With `SocketTimeout` in `client_retry_on_failures`, a retry can run a write statement two times, as for `NoHttpResponseException`. |
| A request waits and does not end. | The network dropped the connection and the client did not get a message. The client has no socket timeout by default: set `socket_timeout`. The client does not apply the property `socket_keepalive` ([#3092](https://github.com/ClickHouse/clickhouse-java/issues/3092)). |
| The connection through a proxy fails, for example with `Server returned '502 Bad gateway'`. | Set `proxy_type`, `proxy_host` and `proxy_port` (`Client.Builder#addProxy`): the client uses a proxy only when all three are set. For an HTTP proxy with authentication, also set `proxy_user` and `proxy_password` (`Client.Builder#setProxyCredentials`). |

### Queries

By default, the server sends the result while the query runs, so an error after the first data comes in the middle of
the result. With `QuerySettings#waitEndOfQuery(true)` (`wait_end_of_query=1`), the server keeps the full result and
sends it after the query ends: the client gets the error before any data, and no data until the query ends.

| Symptom | Cause and fix |
|---------|---------------|
| A read fails in the middle of a result, for example `ClientException: Failed to read value for column ...` caused by `ConnectionClosedException: Premature end of chunk coded message body`. | The query failed on the server after the server sent some rows. The client cannot show the server error in this case ([#2702](https://github.com/ClickHouse/clickhouse-java/issues/2702)): find it in `system.query_log` with the query ID. With `wait_end_of_query=1`, the application gets a `ServerException` with the error code and no rows. |
| A read fails in the middle of a result, for example with `MalformedChunkCodingException: CRLF expected at end of chunk`, and `system.query_log` has `Timeout exceeded while writing to socket` (code `209`). | The application did not read the result for longer than `http_send_timeout` (30 seconds): the processing of the rows is slow, or the JVM had a long GC pause. Then the server stops the query. Read the rows without long pauses: move slow work out of the read loop, and look for long pauses in the GC log (`-Xlog:gc`). |
| `OutOfMemoryError` with a large result. | Usually the application keeps too much data in memory, for example all rows of the result (`Client#queryAll`, or a list of all rows). Read and process the rows one at a time with `Client#query` and `Client#newBinaryFormatReader`. A heap that is almost full also causes long GC pauses (see the previous row). |
| A query with a `JSON` column returns no rows or wrong values with no error, or fails, for example with `Failed to read value for column <name>`. | The server uses a value of `output_format_binary_write_json_as_string` that is different from the value of the client. The client reads `JSON` values in the layout that this setting of the client or of the operation gives ([#3585](https://github.com/ClickHouse/clickhouse-java/issues/3585)). When the settings of the user, of its roles or of its profile set it, set the same value with `Client.Builder#serverSetting` or `QuerySettings#serverSetting` (JDBC: the connection property `clickhouse_setting_output_format_binary_write_json_as_string`). When a `SETTINGS` clause or a `SET` statement sets it, remove it there and set it on the client. A user with `readonly=1` can send only the value that its settings give. |
| Date and time values are different from the expected values by some hours. | By default (`use_server_time_zone=true`), the client decodes `Date` and `DateTime` values with the time zone of the server. To use another time zone, set `use_time_zone` (see [Configuration](#configuration)). See [date-time-guide.mdx](clickhouse-docs/date-time-guide.mdx). |
| `ServerException` with code `373` (`SESSION_IS_LOCKED`): `Session <id> is locked by a concurrent client`. | The server runs one query at a time in a session (`session_id`), and another query of the session still runs: a query of another thread, or a query that the client stopped with a socket timeout or `Client#cancelTransportRequest`. The server continues such a query until it ends ([#3467](https://github.com/ClickHouse/clickhouse-java/issues/3467)). Do not run the queries of one session in parallel. After a timeout or a cancel, send `KILL QUERY ... SYNC` for the query ID in an operation without the session (`QuerySettings#clearSession()`), or set `QuerySettings#setMaxExecutionTime` shorter than the socket timeout. See "Sessions" in [client.mdx](clickhouse-docs/client.mdx). |
| `QueryResponse#close()` (or `close()` of the reader or of `Records`) takes a long time when the application did not read all rows. `system.query_log` shows the full result. | The client reads the rest of the response and discards it, so that the pool can use the connection again. The server sends the full result. Add `LIMIT` to the query, or set `max_result_rows` with `result_overflow_mode = 'break'`, or `QuerySettings#setMaxExecutionTime`. To stop a query that runs, call `Client#killQuery` with `QueryResponse#getQueryId()` from another thread while `close()` of the response or reader runs (not with `wait_end_of_query`, which `queryRecords` uses: then the server sends a result that it already made). A `killQuery` before `close()` can wait up to `http_send_timeout` (30 seconds). See [Closing a response before the end](integration-client.md#closing-a-response-before-the-end). |

### Inserts

Since ClickHouse 26.2, the server defaults are `async_insert=1` and `wait_for_async_insert=1`: the server puts the
data in a buffer and answers after it writes the buffer to the table, with the error if there is one. With
`wait_for_async_insert=0`, the server answers before it writes the data, and the client does not get the errors of
the data. Set these settings with `InsertSettings#serverSetting`. See
[asynchronous inserts](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts).

| Symptom | Cause and fix |
|---------|---------------|
| An insert from an `InputStream` fails on a retry, or the table has duplicate rows after a retry. | A retry sends the data again: the data source must be readable again. A retry after the server got the data can insert the rows two times. See "Retries and Input Streams" in [client.mdx](clickhouse-docs/client.mdx) and [Idempotency](integration-client.md#idempotency--deduplication-token) in the client integration guide. |
| An insert fails after a pause of the data source with `ConnectionInitiationException` caused by `NoHttpResponseException`, or with `ClientException: Failed to reset stream before next attempt`. | The application sent no data for longer than `http_receive_timeout` (30 seconds): the data source is slow, or the JVM had a long GC pause. Then the server closes the connection. The second message comes from a retry with a stream that cannot be read again. Have the data ready before the insert starts. The server can have stored the blocks that it got before the pause, and a retry sends all data again: use an `insert_deduplication_token` on a table with deduplication, or turn off the retries of the insert (see "Retry Policy" in [integration-client.md](integration-client.md#retry-policy)). |
| An insert ends with no error, but the rows are not in the table. | With `async_insert=1` and `wait_for_async_insert=0`, the server does not send the errors of the data to the client. Find them in `system.asynchronous_insert_log`. |

## JDBC Driver

- The artifact `com.clickhouse:clickhouse-jdbc` runs `jdbc-v2`. The system property or the URL parameter
  `clickhouse.jdbc.v1=true` selects the V1 driver, which this guide does not cover. For the logs of the V1 driver, set
  `com.clickhouse.client` to `DEBUG`. In a jar with the classifier `all`, the HttpClient loggers are under
  `com.clickhouse.client`: set them to `INFO` as [Before You Start](#before-you-start) shows.
- `jdbc-v2` puts the client exception in `SQLException#getCause()` and, for most server errors, the server error code
  in `SQLException#getErrorCode()`. It sets a query ID for each statement.
- `Statement#setQueryTimeout` sets the server setting `max_execution_time` (with `async=true`, the driver applies the
  timeout only on the client). With `jdbc_ignore_query_timeout=true` it only stores the value. `Connection#setNetworkTimeout` sets `socket_timeout`.
- Close each `ResultSet` and `Statement` (use try-with-resources): an open `ResultSet` keeps a connection of the pool
  (see `ConnectionRequestTimeoutException` in [Network](#network)).

### Configuration

| Symptom | Cause and fix |
|---------|---------------|
| `SQLException: Failed to create connection` caused by `ClientMisconfigurationException: Unknown and unmapped config properties: [<name>]`. | The driver accepts the keys of the Java Client (see [Configuration](#configuration)) and of `DriverProperties`. This error is usual after a move from V1. [`ConfigurationMigrationHelper`](../migration-helpers/src/main/java/com/clickhouse/migration/config/ConfigurationMigrationHelper.java) (`convertProperties`, `convertUrl`) converts V1 properties and URLs: it adds the prefixes and changes the renamed keys. [migrating_properties.md](../migration-helpers/migrating_properties.md) gives what replaces each V1 property. |
| A V1 property has another effect after the move to `jdbc-v2`. | Some names, defaults and units changed. See the migration tables in [jdbc.mdx](clickhouse-docs/jdbc.mdx) ("Configuration Changes") and [client.mdx](clickhouse-docs/client.mdx) ("Configuration Parameters Match"). For example, `max_execution_time` is the server limit in seconds in V1 and a client property in milliseconds in V2, and V2 sends `custom_http_headers` to the server as a custom setting (prefix `custom_`), not as headers. |
| A connection to port `8443` fails as in [Network](#network) (HTTP on an HTTPS port). | `jdbc-v2` does not select HTTPS from the port: `jdbc:clickhouse://host:8443` uses HTTP. Use `jdbc:clickhouse:https://host:8443` or the property `ssl=true`. |
| A network error comes at the first statement, not at `DriverManager#getConnection`. | `jdbc-v2` can show a network error only at the first statement. See [Network](#network). |
| A JDBC property in `Properties` has no effect. | A property in the URL overrides the same property in `Properties`. |

### Queries

| Symptom | Cause and fix |
|---------|---------------|
| `ResultSet#getObject()` returns a class that is different from V1. | The JDBC type mapping changed in V2. See "Data Types Changes" in [jdbc.mdx](clickhouse-docs/jdbc.mdx). To select a class, use `jdbc_type_mappings` (for example `UInt64=java.lang.String`). |
| `SQLException` with error code `373` (`SESSION_IS_LOCKED`) after a socket timeout. | With `clickhouse_setting_session_id`, a socket timeout (`socket_timeout`, `Connection#setNetworkTimeout`) does not stop the query on the server (see [Queries](#queries) of the Java Client). To free the session, call `Statement#cancel()` of the statement. When the driver closed the connection, send `KILL QUERY ... SYNC` for the query ID from a connection without the session. To stop a long query, use `Statement#setQueryTimeout` (with `async=false`, the default) or `Statement#cancel()`: they stop the query on the server. See "Sessions and Timeouts" in [jdbc.mdx](clickhouse-docs/jdbc.mdx). |
| `ResultSet#close()` or `Statement#close()` takes a long time when the application did not read all rows. | The driver reads the rest of the response and discards it, as the Java Client does (see the `QueryResponse#close()` row of [Java Client: Queries](#queries)). Call `Statement#cancel()` from another thread while `ResultSet#close()` runs: the driver sends `KILL QUERY`. Or add `LIMIT` to the query, use `Statement#setMaxRows` with `jdbc_use_max_result_rows=true`, or use `Statement#setQueryTimeout` (with `async=false`, the default). See [Closing a result set before the end](integration-jdbc.md#closing-a-result-set-before-the-end). |
