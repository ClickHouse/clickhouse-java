package com.clickhouse.client.api.auth;

import java.util.Objects;

/**
 * Outcome returned by {@link TokenProvider#onAuthError} after an authentication failure.
 *
 * <p>Carries an optional refreshed {@link Token} (cached for subsequent requests when non-null)
 * and a {@link #shouldRetry()} flag telling the client whether the failed operation may be retried
 * if its retry policy allows it.</p>
 */
public final class AuthRefreshResult {

    private static final AuthRefreshResult NO_RETRY = new AuthRefreshResult(null, false);

    private final Token token;
    private final boolean shouldRetry;

    private AuthRefreshResult(Token token, boolean shouldRetry) {
        this.token = token;
        this.shouldRetry = shouldRetry;
    }

    /**
     * Creates a result that supplies a refreshed token and permits retrying the failed operation.
     *
     * @param token refreshed token (must not be {@code null})
     * @return refresh result with {@code shouldRetry == true}
     */
    public static AuthRefreshResult retryWith(Token token) {
        Objects.requireNonNull(token, "token cannot be null");
        return new AuthRefreshResult(token, true);
    }

    /**
     * Creates a result that supplies a refreshed token for subsequent requests without retrying
     * the current operation.
     *
     * @param token refreshed token (must not be {@code null})
     * @return refresh result with {@code shouldRetry == false}
     */
    public static AuthRefreshResult refreshOnly(Token token) {
        Objects.requireNonNull(token, "token cannot be null");
        return new AuthRefreshResult(token, false);
    }

    /**
     * Creates a result that neither replaces the cached token nor retries the failed operation.
     *
     * @return refresh result with {@code token == null} and {@code shouldRetry == false}
     */
    public static AuthRefreshResult noRetry() {
        return NO_RETRY;
    }

    /**
     * Returns the refreshed token, or {@code null} if no new token was produced.
     *
     * @return refreshed token or {@code null}
     */
    public Token getToken() {
        return token;
    }

    /**
     * Returns {@code true} if the client may retry the failed operation when its retry policy allows it.
     *
     * @return {@code true} to allow retry
     */
    public boolean shouldRetry() {
        return shouldRetry;
    }

    @Override
    public String toString() {
        return "AuthRefreshResult{hasToken=" + (token != null) + ", shouldRetry=" + shouldRetry + "}";
    }
}
