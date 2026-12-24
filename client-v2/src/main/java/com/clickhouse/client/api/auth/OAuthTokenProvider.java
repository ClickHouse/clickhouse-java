package com.clickhouse.client.api.auth;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.internal.oauth.JwtUtils;
import com.clickhouse.client.api.internal.oauth.OAuthHttpClient;
import com.clickhouse.client.api.internal.oauth.OAuthJsonReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Built-in {@link TokenProvider} supporting:
 * <ul>
 *     <li>Standard OAuth 2.0 refresh-token grant ({@code grant_type=refresh_token}).</li>
 *     <li>ClickHouse Cloud token exchange ({@code POST /.api/auth/tokenExchange}).</li>
 *     <li>Composed IdP refresh followed by ClickHouse Cloud token exchange.</li>
 * </ul>
 *
 * <p>Calling {@link #getToken()} returns the cached token and refreshes it automatically if it is missing
 * or expires within {@link OAuthConfig#getRefreshLeadTime()} (30 seconds by default). An optional internal
 * daemon task ({@link OAuthConfig#getAutoRefreshInterval()}) or any external scheduler can call the same
 * {@link #getToken()} method periodically to keep the token fresh ahead of requests.</p>
 */
public class OAuthTokenProvider implements TokenProvider {

    private static final Logger LOG = LoggerFactory.getLogger(OAuthTokenProvider.class);

    private final OAuthConfig config;
    private final OAuthHttpClient httpClient;

    private final AtomicReference<Token> cachedToken = new AtomicReference<>();
    private final ReentrantLock refreshLock = new ReentrantLock();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    // Protected by refreshLock on writes; volatile for lock-free reads where needed.
    private volatile String currentRefreshToken;
    private volatile String currentIdpAccessToken;
    private volatile Instant currentIdpExpiresAt;

    private final ScheduledExecutorService backgroundScheduler;

    /**
     * Creates a standalone {@code OAuthTokenProvider} configured from {@link OAuthConfig}.
     *
     * @param config validated OAuth configuration
     */
    public OAuthTokenProvider(OAuthConfig config) {
        this.config = Objects.requireNonNull(config, "config cannot be null");
        this.httpClient = new OAuthHttpClient(config);
        this.currentRefreshToken = config.getRefreshToken();
        this.currentIdpAccessToken = config.getAccessToken();
        this.currentIdpExpiresAt = config.getAccessToken() != null
                ? JwtUtils.extractExpiry(config.getAccessToken()) : null;

        if (config.getAutoRefreshInterval() != null) {
            this.backgroundScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "chc-oauth-refresh");
                t.setDaemon(true);
                return t;
            });
            long intervalMs = Math.max(1L, config.getAutoRefreshInterval().toMillis());
            this.backgroundScheduler.scheduleWithFixedDelay(() -> {
                if (closed.get() || cachedToken.get() == null) {
                    return;
                }
                try {
                    getToken();
                } catch (RuntimeException e) {
                    LOG.warn("Background OAuth token refresh failed ({})", e.getClass().getSimpleName());
                }
            }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        } else {
            this.backgroundScheduler = null;
        }
    }

    /**
     * Returns a {@link TokenProviderFactory} that creates a client-owned {@code OAuthTokenProvider}.
     *
     * @param config validated OAuth configuration
     * @return factory for {@link com.clickhouse.client.api.Client.Builder#setTokenProvider(TokenProviderFactory)}
     */
    public static TokenProviderFactory factory(OAuthConfig config) {
        Objects.requireNonNull(config, "config cannot be null");
        return () -> new OAuthTokenProvider(config);
    }

    @Override
    public Token getToken() {
        ensureOpen();
        Token current = cachedToken.get();
        if (current != null && !needsRefresh(current, Instant.now())) {
            return current;
        }

        refreshLock.lock();
        try {
            ensureOpen();
            current = cachedToken.get();
            if (current != null && !needsRefresh(current, Instant.now())) {
                return current;
            }
            try {
                return fetchAndStoreToken();
            } catch (RuntimeException e) {
                if (current != null && !current.isExpired(Instant.now())) {
                    LOG.warn("Proactive OAuth token refresh failed ({}); continuing with still-valid token",
                            e.getClass().getSimpleName());
                    return current;
                }
                throw e;
            }
        } finally {
            refreshLock.unlock();
        }
    }

    @Override
    public AuthRefreshResult onAuthError(ServerException error, Token rejectedToken) {
        ensureOpen();

        Token current = cachedToken.get();
        if (rejectedToken != null && current != null && !rejectedToken.getValue().equals(current.getValue())) {
            return AuthRefreshResult.retryWith(current);
        }

        refreshLock.lock();
        try {
            ensureOpen();
            current = cachedToken.get();
            if (rejectedToken != null && current != null && !rejectedToken.getValue().equals(current.getValue())) {
                return AuthRefreshResult.retryWith(current);
            }
            Token fresh = fetchAndStoreToken();
            return AuthRefreshResult.retryWith(fresh);
        } finally {
            refreshLock.unlock();
        }
    }

    private boolean needsRefresh(Token token, Instant now) {
        return token.getExpiresAt() != null && token.isExpiringWithin(config.getRefreshLeadTime(), now);
    }

    private Token fetchAndStoreToken() {
        Token fresh;
        boolean hasRefreshFlow = config.getTokenUrl() != null;
        boolean hasExchangeFlow = config.getTokenExchangeUrl() != null;

        if (hasRefreshFlow && hasExchangeFlow) {
            fresh = executeComposedFlow();
        } else if (hasRefreshFlow) {
            fresh = executeRefreshTokenGrant();
        } else {
            fresh = executeTokenExchange(currentIdpAccessToken);
        }

        cachedToken.set(fresh);
        return fresh;
    }

    private Token executeComposedFlow() {
        Instant now = Instant.now();
        String idpToken = currentIdpAccessToken;
        Instant idpExp = currentIdpExpiresAt;

        boolean idpMissingOrExpiring = (idpToken == null || idpToken.trim().isEmpty())
                || (idpExp != null && !now.plus(config.getRefreshLeadTime()).isBefore(idpExp));

        if (idpMissingOrExpiring) {
            Token refreshedIdp = executeRefreshTokenGrant();
            idpToken = refreshedIdp.getValue();
            currentIdpAccessToken = idpToken;
            currentIdpExpiresAt = refreshedIdp.getExpiresAt();
        }

        try {
            return executeTokenExchange(idpToken);
        } catch (TokenExchangeUnauthorizedException e) {
            // Renew IdP access token once and retry token exchange once.
            Token refreshedIdp = executeRefreshTokenGrant();
            currentIdpAccessToken = refreshedIdp.getValue();
            currentIdpExpiresAt = refreshedIdp.getExpiresAt();
            return executeTokenExchange(refreshedIdp.getValue());
        }
    }

    private Token executeRefreshTokenGrant() {
        URI tokenUrl = config.getTokenUrl();
        Map<String, String> formParams = new LinkedHashMap<>();
        formParams.put("grant_type", "refresh_token");
        formParams.put("refresh_token", currentRefreshToken);
        if (config.getClientId() != null) {
            formParams.put("client_id", config.getClientId());
        }
        if (config.getClientSecret() != null) {
            formParams.put("client_secret", config.getClientSecret());
        }

        OAuthHttpClient.OAuthResponse response = httpClient.postForm(tokenUrl, formParams);
        if (response.getStatusCode() != 200) {
            throw buildEndpointFailure("OAuth token refresh", tokenUrl, response);
        }

        Map<String, Object> json = parseJsonOrThrow(tokenUrl, response.getBody());
        String accessToken = requireStringField(json, "access_token", tokenUrl);

        Object rotatedRefresh = json.get("refresh_token");
        if (rotatedRefresh instanceof String && !((String) rotatedRefresh).trim().isEmpty()) {
            String nextRefresh = (String) rotatedRefresh;
            if (!Token.containsControlChars(nextRefresh)) {
                currentRefreshToken = nextRefresh;
            }
        }

        Instant expiresAt = extractExpiresIn(json);
        if (expiresAt == null) {
            expiresAt = JwtUtils.extractExpiry(accessToken);
        }
        return createValidatedToken(accessToken, expiresAt, tokenUrl);
    }

    private Token executeTokenExchange(String idpAccessToken) {
        URI exchangeUrl = config.getTokenExchangeUrl();
        String jsonBody = OAuthHttpClient.encodeHostnameJson(config.getServiceHostname());
        OAuthHttpClient.OAuthResponse response = httpClient.postJson(exchangeUrl, idpAccessToken, jsonBody);

        if (response.getStatusCode() == 401 || response.getStatusCode() == 403) {
            throw new TokenExchangeUnauthorizedException(
                    buildEndpointFailureMessage("OAuth token exchange", exchangeUrl, response));
        }
        if (response.getStatusCode() != 200) {
            throw buildEndpointFailure("OAuth token exchange", exchangeUrl, response);
        }

        Map<String, Object> json = parseJsonOrThrow(exchangeUrl, response.getBody());
        String dbJwt = requireStringField(json, "token", exchangeUrl);
        Instant expiresAt = JwtUtils.extractExpiry(dbJwt);
        return createValidatedToken(dbJwt, expiresAt, exchangeUrl);
    }

    private static Map<String, Object> parseJsonOrThrow(URI endpoint, String body) {
        try {
            return OAuthJsonReader.parseTopLevelObject(body);
        } catch (IllegalArgumentException e) {
            throw new ClientException("OAuth endpoint " + OAuthHttpClient.safeOrigin(endpoint)
                    + " returned malformed JSON response");
        }
    }

    private static String requireStringField(Map<String, Object> json, String fieldName, URI endpoint) {
        Object val = json.get(fieldName);
        if (!(val instanceof String) || ((String) val).trim().isEmpty()) {
            throw new ClientException("OAuth endpoint " + OAuthHttpClient.safeOrigin(endpoint)
                    + " response missing required field '" + fieldName + "'");
        }
        return (String) val;
    }

    private static Instant extractExpiresIn(Map<String, Object> json) {
        Object val = json.get("expires_in");
        if (val instanceof Number) {
            long seconds = ((Number) val).longValue();
            if (seconds > 0) {
                return Instant.now().plusSeconds(seconds);
            }
        }
        return null;
    }

    private static Token createValidatedToken(String tokenValue, Instant expiresAt, URI endpoint) {
        try {
            return new Token(tokenValue, expiresAt);
        } catch (IllegalArgumentException e) {
            throw new ClientException("OAuth endpoint " + OAuthHttpClient.safeOrigin(endpoint)
                    + " returned an invalid token");
        }
    }

    private static ClientException buildEndpointFailure(String operation, URI endpoint,
                                                        OAuthHttpClient.OAuthResponse response) {
        return new ClientException(buildEndpointFailureMessage(operation, endpoint, response));
    }

    private static String buildEndpointFailureMessage(String operation, URI endpoint,
                                                      OAuthHttpClient.OAuthResponse response) {
        String knownError = OAuthHttpClient.extractKnownErrorCode(response.getBody());
        StringBuilder sb = new StringBuilder();
        sb.append(operation).append(" against ").append(OAuthHttpClient.safeOrigin(endpoint))
                .append(" failed with HTTP ").append(response.getStatusCode());
        if (knownError != null) {
            sb.append(" (error=").append(knownError).append(")");
        }
        return sb.toString();
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("OAuthTokenProvider is closed");
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        if (backgroundScheduler != null) {
            backgroundScheduler.shutdownNow();
        }
        httpClient.close();
    }

    private static final class TokenExchangeUnauthorizedException extends ClientException {
        TokenExchangeUnauthorizedException(String message) {
            super(message);
        }
    }
}
