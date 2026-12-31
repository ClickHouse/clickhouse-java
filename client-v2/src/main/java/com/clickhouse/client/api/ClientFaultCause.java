package com.clickhouse.client.api;

public enum ClientFaultCause {

    /**
     * Turns off all retries. With more than one endpoint, it also stops the client from sending the request to the
     * next endpoint; a retry count of {@code 0} does not.
     */
    None,

    /**
     * The client sent the request and got no response, for example because the server or a proxy closed an idle
     * connection of the pool. In the default retry causes. The server can have run the request already, so a retry can
     * run a write (for example an {@code INSERT} or an {@code ALTER TABLE ... UPDATE}) two times. Other causes can also
     * come after the server got the request (see {@link #ConnectTimeout}, {@link #SocketTimeout},
     * {@link #ServerRetryable} and {@link #ServerTimeoutExceeded}), so for an operation that must not run two times,
     * turn off all its retries in its settings:
     * <pre>{@code
     * settings.setOption(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(),
     *         Collections.singletonList(ClientFaultCause.None));
     * }</pre>
     */
    NoHttpResponse,

    /**
     * The client could not connect to the server (a timeout or a refused connection). The client also reports a
     * {@code 502} or a {@code 503} response with no ClickHouse error as this cause: a proxy can send such a response
     * after the server got the request.
     */
    ConnectTimeout,
    ConnectionRequestTimeout,

    /**
     * The client got no data from the server during the socket timeout. Not retried by default. The server can still
     * run the request, so a retry can run a write two times (see {@link #NoHttpResponse}).
     */
    SocketTimeout,

    /**
     * A server error that a new attempt can fix ({@link ServerException#isRetryable()}). Some of these errors, for
     * example {@code 319} ({@code UNKNOWN_STATUS_OF_INSERT}), can come after the server stored the data.
     */
    ServerRetryable,

    /**
     * Server error {@code 159} ({@code TIMEOUT_EXCEEDED}). Not covered by {@link #ServerRetryable} and not retried
     * by default. The statement can have run partly or still run (for example a distributed DDL query), so a retry
     * can run a write two times (see {@link #NoHttpResponse}).
     */
    ServerTimeoutExceeded,

    /**
     * Authentication failure (ClickHouse error {@code 516} or HTTP {@code 401}/{@code 403}) when a
     * {@link com.clickhouse.client.api.auth.TokenProvider} is configured. Added to {@code client_retry_on_failures}
     * automatically when {@link Client.Builder#setTokenProvider} is used unless retry causes are configured
     * explicitly. Retried at most once on the same endpoint after the provider refreshes the token and permits
     * a retry; this retry counts toward the configured {@code retry} limit, so increase {@code retry} if you need
     * additional attempts for network errors. Remove this cause or set {@link #None} on client or operation
     * settings to disable authentication retries.
     */
    AuthFailed,
}
