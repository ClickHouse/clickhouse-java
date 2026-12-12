package com.clickhouse.client.api;

/**
 * Thrown when client or operation settings are invalid or incompatible (for example during {@link Client.Builder#build()},
 * SSL setup, proxy authentication, or runtime credential updates).
 * <p>
 * Never retryable. Use only for configuration validation, not for runtime network, server, or stream-decoding errors.
 */
public class ClientMisconfigurationException extends ClientException {
    public ClientMisconfigurationException(String message) {
        super(message);
    }

    public ClientMisconfigurationException(String message, Throwable cause) {
        super(message, cause);
    }
}
