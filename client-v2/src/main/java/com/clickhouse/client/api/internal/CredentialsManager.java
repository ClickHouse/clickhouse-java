package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.ClientMisconfigurationException;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.auth.AuthRefreshResult;
import com.clickhouse.client.api.auth.Token;
import com.clickhouse.client.api.auth.TokenProvider;
import org.apache.hc.core5.http.HttpHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Manages mutable authentication-related client settings and dynamic {@link TokenProvider} coordination.
 * This class uses atomic references for lock-free credential reads and single-flight locking for
 * concurrent authentication-error token refreshes.
 */
public class CredentialsManager {

    private static final Logger LOG = LoggerFactory.getLogger(CredentialsManager.class);

    public static final String AUTHORIZATION_HEADER_KEY =
            ClientConfigProperties.httpHeader(HttpHeaders.AUTHORIZATION);
    public static final String AUTH_HEADER_BEARER_PREFIX = "Bearer ";

    private final AtomicReference<Map<String, Object>> authConfig = new AtomicReference<>();

    private final boolean hasUserPassword;

    private final boolean hasAccessToken;

    private final boolean hasTokenProvider;

    private final TokenProvider tokenProvider;

    private final AtomicReference<Token> cachedToken = new AtomicReference<>();

    private volatile boolean lastAuthRefreshShouldRetry = true;

    private final ReentrantLock refreshLock = new ReentrantLock();

    public CredentialsManager(Map<String, String> config) {
        this(config, null);
    }

    public CredentialsManager(Map<String, String> config, TokenProvider tokenProvider) {
        this.tokenProvider = tokenProvider;
        this.hasTokenProvider = tokenProvider != null;
        this.hasUserPassword = isUserPassword(config);
        this.hasAccessToken = isAccessToken(config);

        boolean sslAuthEnabled = isSslAuth(config);
        boolean hasAuthHeader = isCustomAuthHeader(config);

        final long authMethodsCount = Arrays
                .stream(new Boolean[]{hasUserPassword, hasAccessToken, sslAuthEnabled, hasAuthHeader, hasTokenProvider})
                .filter(b -> b).count();

        String username = config.get(ClientConfigProperties.USER.getKey());
        if (hasTokenProvider && authMethodsCount > 1) {
            throw new ClientMisconfigurationException(TOKEN_PROVIDER_CONFLICT_ERR_MSG);
        } else if (hasTokenProvider) {
            updateBackedConfig(null, null, false, null);
        } else if (authMethodsCount == 1 && !hasAuthHeader) {
            // Auth header handled specially
            String password = config.getOrDefault(ClientConfigProperties.PASSWORD.getKey(), "");
            boolean useSslAuth = MapUtils.getFlag(config, ClientConfigProperties.SSL_AUTH.getKey(), false);
            String accessToken = config.get(ClientConfigProperties.ACCESS_TOKEN.getKey());
            updateBackedConfig(username, password, useSslAuth, accessToken);
        } else if (authMethodsCount == 0 && ClientUtils.isNotBlank(username)) {
            // password not set - it is still user, password case if no other auth
            String password = config.getOrDefault(ClientConfigProperties.PASSWORD.getKey(), "");
            updateBackedConfig(username, password, false, null);
        } else if (authMethodsCount == 0) {
            throw new ClientMisconfigurationException(NO_AUTH_ERR_MSG);
        } else if (hasAuthHeader) {
            if (hasUserPassword && MapUtils.getFlag(config, ClientConfigProperties.HTTP_USE_BASIC_AUTH.getKey(),
                    ClientConfigProperties.HTTP_USE_BASIC_AUTH.getDefObjVal())) {
                throw new ClientMisconfigurationException(PASSWORD_AND_AUTH_HEADER_BASIC_AUTH_ERR_MSG);
            }
            String password = config.getOrDefault(ClientConfigProperties.PASSWORD.getKey(), "");
            String authHeader = config.getOrDefault(AUTHORIZATION_HEADER_KEY, "");
            updateBackedConfig(username, password, false, authHeader);
        } else {
            throw new ClientMisconfigurationException(ONLY_ONE_METHOD_ERR_MSG);
        }
    }

    public boolean hasTokenProvider() {
        return hasTokenProvider;
    }

    public void applyCredentials(Map<String, Object> target) {
        Map<String, Object> properties = authConfig.get();
        target.putAll(properties);
    }

    /**
     * Resolves a bearer token from the configured {@link TokenProvider} and applies it to {@code target}.
     * Must be invoked inside the operation execution path (not on the caller thread before async submission).
     *
     * @param target request settings map for the attempt
     * @return the {@link Token} applied to the request
     */
    public Token applyDynamicToken(Map<String, Object> target) {
        if (!hasTokenProvider) {
            return null;
        }
        Token token = tokenProvider.getToken();
        if (token == null) {
            throw new ClientException("TokenProvider returned null token");
        }
        cachedToken.set(token);
        target.put(AUTHORIZATION_HEADER_KEY, AUTH_HEADER_BEARER_PREFIX + token.getValue());
        return token;
    }

    /**
     * Handles an eligible authentication error with single-flight deduplication and compare-and-swap
     * against the rejected token so concurrent failures trigger at most one provider refresh.
     *
     * @param error         server authentication error
     * @param rejectedToken token sent on the rejected attempt (may be {@code null})
     * @return refresh outcome from the provider (never {@code null})
     */
    public AuthRefreshResult handleAuthError(ServerException error, Token rejectedToken) {
        if (!hasTokenProvider) {
            return AuthRefreshResult.noRetry();
        }
        Token current = cachedToken.get();
        if (rejectedToken != null && current != null && !rejectedToken.getValue().equals(current.getValue())) {
            return lastAuthRefreshShouldRetry ? AuthRefreshResult.retryWith(current) : AuthRefreshResult.refreshOnly(current);
        }

        refreshLock.lock();
        try {
            current = cachedToken.get();
            if (rejectedToken != null && current != null && !rejectedToken.getValue().equals(current.getValue())) {
                return lastAuthRefreshShouldRetry ? AuthRefreshResult.retryWith(current) : AuthRefreshResult.refreshOnly(current);
            }
            AuthRefreshResult result = tokenProvider.onAuthError(error, rejectedToken);
            if (result == null) {
                return AuthRefreshResult.noRetry();
            }
            if (result.getToken() != null) {
                lastAuthRefreshShouldRetry = result.shouldRetry();
                cachedToken.set(result.getToken());
            }
            return result;
        } finally {
            refreshLock.unlock();
        }
    }

    public void close(boolean closeProvider) {
        if (closeProvider && tokenProvider != null) {
            try {
                tokenProvider.close();
            } catch (Exception e) {
                LOG.warn("Failed to close TokenProvider: {}", e.getClass().getSimpleName());
            }
        }
    }

    private static final String AUTH_CANNOT_BE_SWITCHED_ERR_MSG = "Authentication type cannot be switched at runtime";

    /**
     * Replaces the current username/password credentials.
     *
     * <p>Updates are applied atomically and take effect for newly initiated requests
     * without blocking or requiring external synchronization.</p>
     */
    public void setCredentials(String username, String password) {
        ValidationUtils.checkNonBlank(username, "username");
        ValidationUtils.checkNonBlank(password, "password");
        if (!hasUserPassword) {
            throw new ClientMisconfigurationException(AUTH_CANNOT_BE_SWITCHED_ERR_MSG);
        }
        updateBackedConfig(username, password, false, null);
    }

    /**
     * Replaces the current credentials with a bearer token.
     *
     * <p>Updates are applied atomically and take effect for newly initiated requests
     * without blocking or requiring external synchronization.</p>
     */
    public void setAccessToken(String accessToken) {
        if (!hasAccessToken) {
            throw new ClientMisconfigurationException(AUTH_CANNOT_BE_SWITCHED_ERR_MSG);
        }
        ValidationUtils.checkNonBlank(accessToken, "accessToken");
        updateBackedConfig(null, null, false, accessToken);
    }

    private void updateBackedConfig(String username, String password, boolean useSslAuth, String authHeader) {
        Map<String, Object> updated = new HashMap<>();
        updated.put(ClientConfigProperties.USER.getKey(), username);
        updated.put(ClientConfigProperties.PASSWORD.getKey(), password);
        updated.put(ClientConfigProperties.SSL_AUTH.getKey(), useSslAuth);
        updated.put(AUTHORIZATION_HEADER_KEY, authHeader);
        authConfig.set(updated);
    }

    private static final String NO_AUTH_ERR_MSG = "Auth configuration is missing. At least one the following should be provided: " +
            "user & password, access token, custom authentication headers";

    private static final String ONLY_ONE_METHOD_ERR_MSG = "Only one of password, access token or SSL authentication can be used per client.";

    private static final String TOKEN_PROVIDER_CONFLICT_ERR_MSG = "Token provider cannot be combined with another authentication method.";

    private static final String SSL_REQUIRES_CERT_ERR_MSG = "SSL authentication requires a client certificate";

    private static final String PASSWORD_AND_AUTH_HEADER_BASIC_AUTH_ERR_MSG = "When both password and authentication header is set then basic auth. should be disabled";

    private boolean isUserPassword(Map<String, ?> config) {
        String username = (String) config.get(ClientConfigProperties.USER.getKey());
        boolean hasUser = ClientUtils.isNotBlank(username);
        String password = (String) config.get(ClientConfigProperties.PASSWORD.getKey());
        return hasUser && password != null;
    }

    private boolean isSslAuth(Map<String, ?> config) {
        boolean useSslAuth = MapUtils.getFlag(config, ClientConfigProperties.SSL_AUTH.getKey(), false);
        if (useSslAuth && !config.containsKey(ClientConfigProperties.SSL_CERTIFICATE.getKey())) {
            throw new ClientMisconfigurationException(SSL_REQUIRES_CERT_ERR_MSG);
        }
        return useSslAuth;
    }

    private boolean isAccessToken(Map<String, ?> config) {
        String accessToken = (String) config.get(ClientConfigProperties.ACCESS_TOKEN.getKey());
        return ClientUtils.isNotBlank(accessToken);
    }

    private boolean isCustomAuthHeader(Map<String, ?> config) {
        String authHeader = (String) config.get(AUTHORIZATION_HEADER_KEY);
        return ClientUtils.isNotBlank(authHeader);
    }
}
