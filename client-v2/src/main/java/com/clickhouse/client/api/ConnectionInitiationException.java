package com.clickhouse.client.api;

/**
 * Transport failure while acquiring or establishing a connection before request data is processed
 * (for example DNS lookup failure, connect timeout, connection refused, pool lease timeout, or an empty HTTP response).
 * <p>
 * Retryable by default. Created at the transport request-execution boundary ({@code HttpAPIClientHelper#wrapException}),
 * not inside stream codecs or format readers.
 */
public class ConnectionInitiationException extends ClickHouseException {

    public ConnectionInitiationException(String message) {
        super(message);
        this.isRetryable = true;
    }

    public ConnectionInitiationException(String message, Throwable cause) {
        super(message, cause);
        this.isRetryable = true;
    }
}
