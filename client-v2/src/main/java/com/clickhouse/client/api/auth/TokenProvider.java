package com.clickhouse.client.api.auth;

import com.clickhouse.client.api.ServerException;

/**
 * Service Provider Interface (SPI) for supplying and refreshing bearer tokens used by
 * {@link com.clickhouse.client.api.Client}.
 *
 * <p>Implementations supplied directly via {@link com.clickhouse.client.api.Client.Builder#setTokenProvider(TokenProvider)}
 * are owned by the caller, may be shared across multiple clients, and must be thread-safe.
 * Implementations created through {@link TokenProviderFactory} are owned and closed by the client.</p>
 */
public interface TokenProvider extends AutoCloseable {

    /**
     * Returns a valid bearer token for an outgoing request.
     *
     * @return non-null bearer token
     */
    Token getToken();

    /**
     * Called by the client when the server rejects a request with an authentication error
     * (ClickHouse error {@code 516} or HTTP {@code 401}/{@code 403}).
     *
     * <p>The provider may refresh the token and return whether the client should retry the failed
     * operation (subject to the operation's {@link com.clickhouse.client.api.ClientFaultCause}
     * retry policy).</p>
     *
     * @param error         authentication error returned by the server or intermediary
     * @param rejectedToken token that was sent with the failed request (may be {@code null})
     * @return refresh outcome indicating the replacement token (if any) and whether to retry
     */
    default AuthRefreshResult onAuthError(ServerException error, Token rejectedToken) {
        Token refreshed = getToken();
        return refreshed != null ? AuthRefreshResult.retryWith(refreshed) : AuthRefreshResult.noRetry();
    }

    /**
     * Releases any resources held by this provider (for example HTTP clients or background timers).
     */
    @Override
    default void close() {
        // no-op by default
    }
}
