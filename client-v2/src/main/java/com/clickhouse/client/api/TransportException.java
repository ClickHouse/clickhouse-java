package com.clickhouse.client.api;

/**
 * Transport-protocol failure during request execution that is neither connection initiation nor data transfer
 * (for example {@link javax.net.ssl.SSLException}).
 * <p>
 * Not retryable by default. Created at the transport request-execution boundary ({@code HttpAPIClientHelper#wrapException}),
 * not inside stream codecs or format readers.
 */
public class TransportException extends ClickHouseException {
    public TransportException(String message, Throwable cause, String queryId) {
        super(message, cause, queryId);
        this.isRetryable = false;
    }
}
