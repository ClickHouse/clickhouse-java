package com.clickhouse.client.api.auth;

import com.clickhouse.client.api.ClientMisconfigurationException;

import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.Locale;

/**
 * Standalone configuration for {@link OAuthTokenProvider}.
 *
 * <p>Supports three modes:</p>
 * <ul>
 *     <li>Standard OAuth 2.0 refresh-token grant ({@code tokenUrl} + {@code refreshToken}).</li>
 *     <li>ClickHouse Cloud token exchange ({@code accessToken} + {@code serviceHostname} and optional
 *     {@code tokenExchangeUrl}).</li>
 *     <li>Composed mode (both IdP refresh and ClickHouse Cloud token exchange).</li>
 * </ul>
 *
 * <p>{@link #toString()} never includes tokens or secrets.</p>
 */
public final class OAuthConfig {

    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30);
    public static final Duration DEFAULT_REFRESH_LEAD_TIME = Duration.ofSeconds(30);

    private final String accessToken;
    private final String refreshToken;
    private final URI tokenUrl;
    private final URI tokenExchangeUrl;
    private final String clientId;
    private final String clientSecret;
    private final String serviceHostname;
    private final Duration requestTimeout;
    private final Duration refreshLeadTime;
    private final Duration autoRefreshInterval;

    private OAuthConfig(Builder builder, URI tokenUrl, URI tokenExchangeUrl, String normalizedHostname) {
        this.accessToken = builder.accessToken;
        this.refreshToken = builder.refreshToken;
        this.tokenUrl = tokenUrl;
        this.tokenExchangeUrl = tokenExchangeUrl;
        this.clientId = builder.clientId;
        this.clientSecret = builder.clientSecret;
        this.serviceHostname = normalizedHostname;
        this.requestTimeout = builder.requestTimeout;
        this.refreshLeadTime = builder.refreshLeadTime != null ? builder.refreshLeadTime : DEFAULT_REFRESH_LEAD_TIME;
        this.autoRefreshInterval = builder.autoRefreshInterval;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getAccessToken() {
        return accessToken;
    }

    public String getRefreshToken() {
        return refreshToken;
    }

    public URI getTokenUrl() {
        return tokenUrl;
    }

    public URI getTokenExchangeUrl() {
        return tokenExchangeUrl;
    }

    public String getClientId() {
        return clientId;
    }

    public String getClientSecret() {
        return clientSecret;
    }

    public String getServiceHostname() {
        return serviceHostname;
    }

    public Duration getRequestTimeout() {
        return requestTimeout;
    }

    public Duration getRefreshLeadTime() {
        return refreshLeadTime;
    }

    public Duration getAutoRefreshInterval() {
        return autoRefreshInterval;
    }

    @Override
    public String toString() {
        return "OAuthConfig{"
                + "hasAccessToken=" + (accessToken != null)
                + ", hasRefreshToken=" + (refreshToken != null)
                + ", hasTokenUrl=" + (tokenUrl != null)
                + ", hasTokenExchangeUrl=" + (tokenExchangeUrl != null)
                + ", hasClientId=" + (clientId != null)
                + ", hasClientSecret=" + (clientSecret != null)
                + ", serviceHostname='" + serviceHostname + '\''
                + ", requestTimeout=" + requestTimeout
                + ", refreshLeadTime=" + refreshLeadTime
                + ", autoRefreshInterval=" + autoRefreshInterval
                + "}";
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static void checkNoControlChars(String value, String fieldName) {
        if (value != null && Token.containsControlChars(value)) {
            throw new ClientMisconfigurationException(
                    "OAuth configuration field '" + fieldName + "' must not contain ASCII control characters");
        }
    }

    private static URI parseAndValidateEndpointUrl(String rawUrl, String fieldName) {
        checkNoControlChars(rawUrl, fieldName);
        final URI uri;
        try {
            uri = new URI(rawUrl.trim());
        } catch (URISyntaxException e) {
            throw new ClientMisconfigurationException(
                    "Invalid URL for OAuth configuration field '" + fieldName + "'");
        }
        String scheme = uri.getScheme();
        String host = uri.getHost();
        if (scheme == null || host == null || host.isEmpty()) {
            throw new ClientMisconfigurationException(
                    "OAuth configuration field '" + fieldName + "' must be an absolute URL with a valid host");
        }
        if (uri.getRawUserInfo() != null) {
            throw new ClientMisconfigurationException(
                    "OAuth configuration field '" + fieldName + "' must not contain userinfo");
        }
        String lowerScheme = scheme.toLowerCase(Locale.ROOT);
        if ("https".equals(lowerScheme)) {
            return uri;
        }
        if ("http".equals(lowerScheme) && isLoopbackHost(host)) {
            return uri;
        }
        throw new ClientMisconfigurationException(
                "OAuth configuration field '" + fieldName + "' must use https:// (http:// is allowed only for loopback)");
    }

    private static boolean isLoopbackHost(String host) {
        String lower = host.toLowerCase(Locale.ROOT);
        if ("localhost".equals(lower) || "::1".equals(lower) || "[::1]".equals(lower)) {
            return true;
        }
        if (lower.startsWith("127.")) {
            String[] parts = lower.split("\\.", -1);
            if (parts.length == 4) {
                for (String part : parts) {
                    if (part.isEmpty() || part.length() > 3) {
                        return false;
                    }
                    for (int i = 0; i < part.length(); i++) {
                        if (!Character.isDigit(part.charAt(i))) {
                            return false;
                        }
                    }
                    int val = Integer.parseInt(part);
                    if (val < 0 || val > 255) {
                        return false;
                    }
                }
                return true;
            }
        }
        return false;
    }

    public static final class Builder {
        private String accessToken;
        private String refreshToken;
        private String tokenUrl;
        private String tokenExchangeUrl;
        private String clientId;
        private String clientSecret;
        private String serviceHostname;
        private Duration requestTimeout;
        private Duration refreshLeadTime = DEFAULT_REFRESH_LEAD_TIME;
        private Duration autoRefreshInterval;

        private Builder() {
        }

        public Builder accessToken(String accessToken) {
            this.accessToken = accessToken;
            return this;
        }

        public Builder refreshToken(String refreshToken) {
            this.refreshToken = refreshToken;
            return this;
        }

        public Builder tokenUrl(String tokenUrl) {
            this.tokenUrl = tokenUrl;
            return this;
        }

        public Builder tokenExchangeUrl(String tokenExchangeUrl) {
            this.tokenExchangeUrl = tokenExchangeUrl;
            return this;
        }

        public Builder clientId(String clientId) {
            this.clientId = clientId;
            return this;
        }

        public Builder clientSecret(String clientSecret) {
            this.clientSecret = clientSecret;
            return this;
        }

        public Builder serviceHostname(String serviceHostname) {
            this.serviceHostname = serviceHostname;
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
            return this;
        }

        /**
         * Time window before token expiration during which {@link OAuthTokenProvider#getToken()} refreshes the token.
         * Defaults to 30 seconds. Set to {@link Duration#ZERO} to refresh only after expiration or on auth failure.
         *
         * @param leadTime non-negative lead time before expiry
         * @return this builder
         */
        public Builder refreshLeadTime(Duration leadTime) {
            this.refreshLeadTime = leadTime;
            return this;
        }

        /**
         * Optional interval for an internal daemon task that periodically calls {@link OAuthTokenProvider#getToken()}
         * to refresh the token ahead of expiry. Leave unset ({@code null}) to refresh on demand or from an external
         * scheduler calling {@link OAuthTokenProvider#getToken()}.
         *
         * @param interval positive auto-refresh check interval, or {@code null} to disable the internal task
         * @return this builder
         */
        public Builder autoRefreshInterval(Duration interval) {
            this.autoRefreshInterval = interval;
            return this;
        }

        public OAuthConfig build() {
            checkNoControlChars(accessToken, "accessToken");
            checkNoControlChars(refreshToken, "refreshToken");
            checkNoControlChars(clientId, "clientId");
            checkNoControlChars(clientSecret, "clientSecret");
            checkNoControlChars(serviceHostname, "serviceHostname");

            if (refreshLeadTime != null && refreshLeadTime.isNegative()) {
                throw new ClientMisconfigurationException("refreshLeadTime must not be negative");
            }
            if (autoRefreshInterval != null && (autoRefreshInterval.isZero() || autoRefreshInterval.isNegative())) {
                throw new ClientMisconfigurationException("autoRefreshInterval must be positive");
            }
            if (requestTimeout != null && (requestTimeout.isZero() || requestTimeout.isNegative())) {
                throw new ClientMisconfigurationException("requestTimeout must be positive");
            }

            boolean hasTokenUrl = !isBlank(tokenUrl);
            boolean hasRefreshToken = !isBlank(refreshToken);
            if (hasTokenUrl != hasRefreshToken) {
                throw new ClientMisconfigurationException(
                        "tokenUrl and refreshToken must both be configured for OAuth 2.0 refresh-token grant");
            }

            URI parsedTokenUrl = hasTokenUrl ? parseAndValidateEndpointUrl(tokenUrl, "tokenUrl") : null;

            String normalizedHost = null;
            if (!isBlank(serviceHostname)) {
                normalizedHost = CloudOAuthEndpoints.normalizeHostname(serviceHostname);
                if (normalizedHost == null) {
                    throw new ClientMisconfigurationException(
                            "serviceHostname must be a bare hostname without scheme, port, or path");
                }
            }

            String effectiveExchangeUrlStr = !isBlank(tokenExchangeUrl)
                    ? tokenExchangeUrl
                    : (normalizedHost != null ? CloudOAuthEndpoints.resolveTokenExchangeUrl(normalizedHost) : null);

            URI parsedExchangeUrl = effectiveExchangeUrlStr != null
                    ? parseAndValidateEndpointUrl(effectiveExchangeUrlStr, "tokenExchangeUrl")
                    : null;

            boolean hasAccessToken = !isBlank(accessToken);

            if (parsedExchangeUrl != null) {
                if (normalizedHost == null) {
                    throw new ClientMisconfigurationException(
                            "serviceHostname is required when tokenExchangeUrl is configured");
                }
                if (!hasAccessToken && !hasRefreshToken) {
                    throw new ClientMisconfigurationException(
                            "Token exchange requires either accessToken or tokenUrl + refreshToken");
                }
            } else {
                if (hasAccessToken && !hasRefreshToken) {
                    throw new ClientMisconfigurationException(
                            "accessToken requires tokenExchangeUrl or a recognized ClickHouse Cloud serviceHostname");
                }
                if (!hasTokenUrl) {
                    throw new ClientMisconfigurationException(
                            "OAuthConfig requires either tokenUrl + refreshToken, or token exchange configuration");
                }
            }

            return new OAuthConfig(this, parsedTokenUrl, parsedExchangeUrl, normalizedHost);
        }
    }
}
