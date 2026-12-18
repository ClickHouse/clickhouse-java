package com.clickhouse.client.api;

import java.io.IOException;
import java.io.OutputStream;

public interface DataStreamWriter {

    /**
     * Called by client when output stream is ready for user data.
     * This method is called once for each request that the client sends. Write all data in this call.
     * A retry sends a new request, so the method is called again and must write all data again.
     * Output stream will be closed by client. A {@code close()} in this method does not end the request: the
     * client ends the request body after this method returns. After a {@code close()}, a write throws an
     * {@link IOException} and a flush does nothing. If this method throws, the client cancels the request, so the
     * server gets an incomplete body and fails the query. An insert is not atomic: the server stores each insert
     * block that it completed before the cancel (the insert block size settings, for example
     * {@code min_insert_block_size_rows} and {@code min_insert_block_size_bytes}, decide where a block ends), and
     * a retry can store those rows again.
     * When client compression is enabled, then output stream will be a compressing one.
     * If {@link ClientConfigProperties#APP_COMPRESSED_DATA} is set for an operation,
     * then {@param out} will be raw IO stream without compression.
     * @param out - output stream
     * @throws IOException - when any IO exceptions happens.
     */
    void onOutput(OutputStream out) throws IOException;

    /**
     * Is called when client is going to perform a retry.
     * The client calls this method before each retry, also when the failed attempt did not call
     * {@link #onOutput(OutputStream)}.
     * It is optional to implement this method because most cases there is nothing to reset.
     * Useful to reset wrapped stream or throw exception to indicate that retry is not supported for a data source.
     * If this method throws an {@link IOException}, the operation fails with a {@link ClientException} and the
     * client makes no more attempts.
     * @throws IOException - when any IO exception happens.
     */
    default void onRetry() throws IOException {}
}
