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
     * run a write (for example an {@code INSERT} or an {@code ALTER TABLE ... UPDATE}) two times. For an operation that
     * must not run two times, turn off its retries in its settings:
     * <pre>{@code
     * settings.setOption(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(),
     *         Collections.singletonList(ClientFaultCause.None));
     * }</pre>
     */
    NoHttpResponse,
    ConnectTimeout,
    ConnectionRequestTimeout,

    /**
     * The client got no data from the server during the socket timeout. Not retried by default. The server can still
     * run the request, so a retry can run a write two times (see {@link #NoHttpResponse}).
     */
    SocketTimeout,
    ServerRetryable,

    /**
     * Server error {@code 159} ({@code TIMEOUT_EXCEEDED}). Not covered by {@link #ServerRetryable} and not retried
     * by default.
     */
    ServerTimeoutExceeded,
}
