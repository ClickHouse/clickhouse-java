package com.clickhouse.client.api;

public enum ClientFaultCause {

    None,

    NoHttpResponse,
    ConnectTimeout,
    /**
     * The endpoint host name cannot be resolved ({@code UnknownHostException}).
     */
    HostNameResolution,

    /**
     * There is no route to the endpoint host ({@code NoRouteToHostException}).
     */
    Routing,
    ConnectionRequestTimeout,
    SocketTimeout,
    ServerRetryable,

    /**
     * Server error {@code 159} ({@code TIMEOUT_EXCEEDED}). Not covered by {@link #ServerRetryable} and not retried
     * by default.
     */
    ServerTimeoutExceeded,
}
