package com.clickhouse.client.api.auth;

import java.util.Locale;

/**
 * Resolves the default production ClickHouse Cloud OAuth token-exchange endpoint from a service hostname.
 *
 * <p>Only the production ClickHouse Cloud domain ({@code .clickhouse.cloud}) is built in. For non-production
 * or custom environments, configure {@link OAuthConfig.Builder#tokenExchangeUrl(String)} explicitly.</p>
 */
public final class CloudOAuthEndpoints {

    public static final String PRODUCTION_HOST_SUFFIX = ".clickhouse.cloud";
    public static final String PRODUCTION_TOKEN_EXCHANGE_URL =
            "https://console-api-internal.clickhouse.cloud/.api/auth/tokenExchange";

    private CloudOAuthEndpoints() {
    }

    /**
     * Resolves the production ClickHouse Cloud token-exchange URL for the given service hostname.
     *
     * @param hostname bare service hostname (optional trailing dot is normalized)
     * @return production token-exchange URL, or {@code null} if {@code hostname} is not under {@code .clickhouse.cloud}
     */
    public static String resolveTokenExchangeUrl(String hostname) {
        String normalized = normalizeHostname(hostname);
        if (normalized == null) {
            return null;
        }
        if (normalized.endsWith(PRODUCTION_HOST_SUFFIX) && normalized.length() > PRODUCTION_HOST_SUFFIX.length()) {
            return PRODUCTION_TOKEN_EXCHANGE_URL;
        }
        return null;
    }

    /**
     * Normalizes a bare hostname (trimmed, lowercased, trailing dot stripped).
     * Returns {@code null} if blank or if the input contains a scheme, port, path, whitespace, or control chars.
     */
    public static String normalizeHostname(String hostname) {
        if (hostname == null) {
            return null;
        }
        String trimmed = hostname.trim();
        if (trimmed.isEmpty() || Token.containsControlChars(trimmed)) {
            return null;
        }
        if (trimmed.endsWith(".")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        if (trimmed.isEmpty()) {
            return null;
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c == '/' || c == ':' || c == '?' || c == '#' || c == '@' || Character.isWhitespace(c)) {
                return null;
            }
        }
        return trimmed.toLowerCase(Locale.ROOT);
    }
}
