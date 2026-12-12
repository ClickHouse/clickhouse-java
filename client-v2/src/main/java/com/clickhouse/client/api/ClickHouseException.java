package com.clickhouse.client.api;

/**
 * Base unchecked exception for {@code client-v2} operations.
 * <p>
 * Subclasses classify failures by origin:
 * <ul>
 *     <li>{@link ServerException} — error response returned by ClickHouse or an HTTP intermediary.</li>
 *     <li>{@link ConnectionInitiationException}, {@link DataTransferException}, {@link TransportException} — transport
 *     failures classified when executing an HTTP request before response-body consumption starts.</li>
 *     <li>{@link ClientException} (and subclasses such as {@link ClientMisconfigurationException}) — client-side
 *     configuration, argument, serialization, or response-reading failures.</li>
 * </ul>
 * <p>
 * Low-level {@link java.io.InputStream} and {@link java.io.OutputStream} implementations (such as compression codecs)
 * must throw {@link java.io.IOException} rather than {@code ClickHouseException} so stream contracts stay intact and
 * higher layers can classify or wrap failures in one place.
 */
public class ClickHouseException extends RuntimeException {
    protected boolean isRetryable  = false;

    protected String queryId;

    public ClickHouseException(String message) {
        super(message);
    }

    public ClickHouseException(String message, Throwable cause) {
        super(message, cause);
    }

    public ClickHouseException(String message, Throwable cause, String queryId) {
        super(message, cause);
        this.queryId = queryId;
    }

    public ClickHouseException(Throwable cause) {
        super(cause);
    }
    public boolean isRetryable() { return isRetryable; }

    public void setQueryId(String queryId) {
        this.queryId = queryId;
    }

    public String getQueryId() {
        return queryId;
    }
}
