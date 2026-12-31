package com.clickhouse.client.api.auth;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Immutable bearer token value with an optional expiration timestamp.
 *
 * <p>The raw token value must not include the {@code "Bearer "} prefix and must not contain ASCII
 * control characters. {@link #toString()} never includes the token value.</p>
 */
public final class Token {

    private final String value;
    private final Instant expiresAt;

    /**
     * Creates a token with no known expiration time.
     *
     * @param value raw bearer token value without {@code "Bearer "} prefix
     */
    public Token(String value) {
        this(value, null);
    }

    /**
     * Creates a token with an optional expiration time.
     *
     * @param value     raw bearer token value without {@code "Bearer "} prefix
     * @param expiresAt expiration instant, or {@code null} if unknown
     */
    public Token(String value, Instant expiresAt) {
        this.value = validateTokenValue(value);
        this.expiresAt = expiresAt;
    }

    /**
     * Returns the raw bearer token value (without {@code "Bearer "} prefix).
     *
     * @return raw token string
     */
    public String getValue() {
        return value;
    }

    /**
     * Returns the expiration instant, or {@code null} if the token has no known expiry.
     *
     * @return expiration instant or {@code null}
     */
    public Instant getExpiresAt() {
        return expiresAt;
    }

    /**
     * Returns {@code true} if the token has a known expiration time that is at or before {@code now}.
     *
     * @param now current instant
     * @return {@code true} if expired
     */
    public boolean isExpired(Instant now) {
        Objects.requireNonNull(now, "now cannot be null");
        return expiresAt != null && !now.isBefore(expiresAt);
    }

    /**
     * Returns {@code true} if the token has a known expiration time within {@code leadTime} of {@code now}.
     *
     * @param leadTime positive lead time before expiration
     * @param now      current instant
     * @return {@code true} if the token expires at or before {@code now.plus(leadTime)}
     */
    public boolean isExpiringWithin(Duration leadTime, Instant now) {
        Objects.requireNonNull(leadTime, "leadTime cannot be null");
        Objects.requireNonNull(now, "now cannot be null");
        return expiresAt != null && !now.plus(leadTime).isBefore(expiresAt);
    }

    static String validateTokenValue(String value) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException("Token value must not be null or blank");
        }
        if (containsControlChars(value)) {
            throw new IllegalArgumentException("Token value must not contain ASCII control characters");
        }
        return value;
    }

    static boolean containsControlChars(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c <= 0x1F || c == 0x7F) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Token)) {
            return false;
        }
        Token other = (Token) o;
        return value.equals(other.value) && Objects.equals(expiresAt, other.expiresAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(value, expiresAt);
    }

    @Override
    public String toString() {
        return "Token{expiresAt=" + expiresAt + "}";
    }
}
