package com.clickhouse.client.api.internal.oauth;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;

/**
 * Extracts the {@code exp} claim from a compact JWT without verifying the signature.
 *
 * <p>Signature verification is performed by the ClickHouse server. This helper only inspects
 * the base64url-encoded payload to determine when proactive token refresh should run.</p>
 */
public final class JwtUtils {

    private JwtUtils() {
    }

    /**
     * Extracts the {@code exp} claim (epoch seconds) from a compact JWT ({@code header.payload.signature}).
     *
     * @param token compact JWT or opaque token
     * @return expiration {@link Instant}, or {@code null} if {@code token} is not a compact JWT
     *         or has no valid positive numeric {@code exp} claim
     */
    public static Instant extractExpiry(String token) {
        if (token == null || token.isEmpty()) {
            return null;
        }
        int firstDot = token.indexOf('.');
        if (firstDot <= 0) {
            return null;
        }
        int secondDot = token.indexOf('.', firstDot + 1);
        if (secondDot <= firstDot + 1 || token.indexOf('.', secondDot + 1) >= 0) {
            return null;
        }
        String payloadSegment = token.substring(firstDot + 1, secondDot);
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(payloadSegment);
            String payloadJson = new String(decoded, StandardCharsets.UTF_8);
            Map<String, Object> claims = OAuthJsonReader.parseTopLevelObject(payloadJson);
            Object expObj = claims.get("exp");
            if (!(expObj instanceof Number)) {
                return null;
            }
            if (expObj instanceof Long) {
                long epochSec = ((Long) expObj).longValue();
                return epochSec > 0 ? Instant.ofEpochSecond(epochSec) : null;
            }
            double expDouble = ((Number) expObj).doubleValue();
            if (!Double.isFinite(expDouble) || expDouble <= 0.0d || expDouble > Long.MAX_VALUE) {
                return null;
            }
            long epochSec = (long) Math.floor(expDouble);
            return epochSec > 0 ? Instant.ofEpochSecond(epochSec) : null;
        } catch (RuntimeException e) {
            return null;
        }
    }
}
