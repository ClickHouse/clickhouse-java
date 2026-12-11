package com.clickhouse.client.api;

/**
 * Transport I/O failure while sending a request body or receiving response headers during request execution
 * (for example a {@link java.net.SocketTimeoutException} or {@link java.io.IOException} wrapped by
 * {@code HttpAPIClientHelper#wrapException}).
 * <p>
 * Created at the transport request-execution boundary where the request {@code queryId} is known. Do not throw
 * {@code DataTransferException} from {@link java.io.InputStream} or {@link java.io.OutputStream} implementations
 * (such as compression streams) or format readers: streams throw {@link java.io.IOException}, request execution wraps
 * request-phase {@link java.io.IOException}s into {@code DataTransferException}, and response readers wrap stream
 * {@link java.io.IOException}s into {@link ClientException}.
 */
public class DataTransferException extends ClickHouseException {

    public DataTransferException(String message) {
        super(message);
    }

    public DataTransferException(String message, Throwable cause) {
        super(message, cause);
    }
}
