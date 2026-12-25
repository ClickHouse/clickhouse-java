package com.clickhouse.client.api;

/**
 * Client-side failure during request preparation, serialization, or response consumption.
 * <p>
 * Thrown by {@link Client} helper methods (such as {@code queryAll}, {@code queryRecords}, {@code getTableSchema}),
 * format readers and writers, and response wrappers when a client check fails or when reading/decoding a response
 * stream raises an {@link java.io.IOException}.
 * <p>
 * Do not throw {@code ClientException} from low-level {@link java.io.InputStream} or {@link java.io.OutputStream}
 * codecs; throw {@link java.io.IOException} there and let the reader or client operation wrap it.
 */
public class ClientException extends ClickHouseException {

    public ClientException(String message) {
        super(message);
    }

    public ClientException(String message, Throwable cause) {
        super(message, cause);
    }

    public ClientException(String message, Throwable cause, String queryId) {
        super(message, cause, queryId);
    }
}
