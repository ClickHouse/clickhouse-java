package com.clickhouse.client.api.internal.oauth;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.auth.OAuthConfig;
import com.clickhouse.client.api.internal.HttpAPIClientHelper;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Dedicated Apache HttpClient 5 wrapper for OAuth token and token-exchange HTTP calls.
 *
 * <p>Configured solely from {@link OAuthConfig}. Reuses only
 * {@link HttpAPIClientHelper.NoWireLoggingConnectionFactory} so OAuth request and response bytes
 * are never written to Apache HttpClient wire logs.</p>
 */
public final class OAuthHttpClient implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(OAuthHttpClient.class);

    public static final int MAX_RESPONSE_BYTES = 1024 * 1024; // 1 MiB

    private static final ContentType FORM_CONTENT_TYPE =
            ContentType.create("application/x-www-form-urlencoded", StandardCharsets.UTF_8);
    private static final ContentType JSON_CONTENT_TYPE =
            ContentType.create("application/json", StandardCharsets.UTF_8);

    private static final Set<String> KNOWN_OAUTH_ERRORS = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "invalid_request",
            "invalid_client",
            "invalid_grant",
            "unauthorized_client",
            "unsupported_grant_type",
            "invalid_scope",
            "invalid_token",
            "access_denied",
            "server_error",
            "temporarily_unavailable"
    )));

    private final CloseableHttpClient httpClient;
    private final Duration requestTimeout;

    public OAuthHttpClient(OAuthConfig config) {
        this.requestTimeout = config.getRequestTimeout() != null
                ? config.getRequestTimeout()
                : OAuthConfig.DEFAULT_REQUEST_TIMEOUT;

        SocketConfig socketConfig = SocketConfig.custom()
                .setSoTimeout(Timeout.ofMilliseconds(this.requestTimeout.toMillis()))
                .build();

        ConnectionConfig connectionConfig = ConnectionConfig.custom()
                .setConnectTimeout(this.requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .build();

        PoolingHttpClientConnectionManager connMgr = PoolingHttpClientConnectionManagerBuilder.create()
                .setDefaultSocketConfig(socketConfig)
                .setDefaultConnectionConfig(connectionConfig)
                .setConnectionFactory(new HttpAPIClientHelper.NoWireLoggingConnectionFactory(null, null, null))
                .setMaxConnTotal(4)
                .setMaxConnPerRoute(2)
                .build();

        this.httpClient = HttpClientBuilder.create()
                .disableCookieManagement()
                .disableRedirectHandling()
                .disableAutomaticRetries()
                .setConnectionManager(connMgr)
                .build();
    }

    public OAuthResponse postForm(URI endpoint, Map<String, String> formParams) {
        byte[] bodyBytes = encodeFormBody(formParams).getBytes(StandardCharsets.UTF_8);
        HttpPost post = new HttpPost(endpoint);
        post.setHeader(HttpHeaders.ACCEPT, "application/json");
        post.setHeader(HttpHeaders.ACCEPT_ENCODING, "identity");
        post.setEntity(new ByteArrayEntity(bodyBytes, FORM_CONTENT_TYPE));
        return execute(endpoint, post);
    }

    public OAuthResponse postJson(URI endpoint, String bearerToken, String jsonBody) {
        byte[] bodyBytes = jsonBody.getBytes(StandardCharsets.UTF_8);
        HttpPost post = new HttpPost(endpoint);
        post.setHeader(HttpHeaders.AUTHORIZATION, "Bearer " + bearerToken);
        post.setHeader(HttpHeaders.ACCEPT, "application/json");
        post.setHeader(HttpHeaders.ACCEPT_ENCODING, "identity");
        post.setEntity(new ByteArrayEntity(bodyBytes, JSON_CONTENT_TYPE));
        return execute(endpoint, post);
    }

    private OAuthResponse execute(URI endpoint, HttpPost post) {
        HttpClientContext context = HttpClientContext.create();
        Timeout timeout = Timeout.ofMilliseconds(requestTimeout.toMillis());
        context.setRequestConfig(RequestConfig.custom()
                .setConnectTimeout(timeout)
                .setResponseTimeout(timeout)
                .setConnectionRequestTimeout(timeout)
                .setRedirectsEnabled(false)
                .build());

        try (ClassicHttpResponse response = httpClient.executeOpen(null, post, context)) {
            int status = response.getCode();
            if (status >= 300 && status < 400) {
                Header locationHeader = response.getFirstHeader(HttpHeaders.LOCATION);
                if (locationHeader != null && isCrossOrigin(endpoint, locationHeader.getValue())) {
                    throw new ClientException("OAuth endpoint " + safeOrigin(endpoint)
                            + " returned a cross-origin redirect (HTTP " + status + "), which is rejected");
                }
                throw new ClientException("OAuth endpoint " + safeOrigin(endpoint)
                        + " returned an unsupported redirect (HTTP " + status + ")");
            }
            String body = readBoundedBody(response.getEntity(), endpoint);
            return new OAuthResponse(status, body);
        } catch (ClientException e) {
            throw e;
        } catch (IOException e) {
            throw new ClientException("OAuth request to " + safeOrigin(endpoint) + " failed: "
                    + e.getClass().getSimpleName(), e);
        }
    }

    private static boolean isCrossOrigin(URI requestUri, String location) {
        if (location == null || location.trim().isEmpty()) {
            return false;
        }
        try {
            URI target = requestUri.resolve(location.trim());
            String reqScheme = requestUri.getScheme() == null ? "" : requestUri.getScheme().toLowerCase(Locale.ROOT);
            String tgtScheme = target.getScheme() == null ? "" : target.getScheme().toLowerCase(Locale.ROOT);
            String reqHost = requestUri.getHost() == null ? "" : requestUri.getHost().toLowerCase(Locale.ROOT);
            String tgtHost = target.getHost() == null ? "" : target.getHost().toLowerCase(Locale.ROOT);
            int reqPort = effectivePort(reqScheme, requestUri.getPort());
            int tgtPort = effectivePort(tgtScheme, target.getPort());
            return !reqScheme.equals(tgtScheme) || !reqHost.equals(tgtHost) || reqPort != tgtPort;
        } catch (IllegalArgumentException e) {
            return true;
        }
    }

    private static int effectivePort(String scheme, int port) {
        if (port > 0) {
            return port;
        }
        if ("https".equals(scheme)) {
            return 443;
        }
        if ("http".equals(scheme)) {
            return 80;
        }
        return -1;
    }

    private static String readBoundedBody(HttpEntity entity, URI endpoint) throws IOException {
        if (entity == null) {
            return "";
        }
        long contentLength = entity.getContentLength();
        if (contentLength > MAX_RESPONSE_BYTES) {
            throw new ClientException("OAuth response from " + safeOrigin(endpoint)
                    + " exceeded maximum allowed size (" + MAX_RESPONSE_BYTES + " bytes)");
        }
        try (InputStream in = entity.getContent()) {
            if (in == null) {
                return "";
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[4096];
            int total = 0;
            int read;
            while ((read = in.read(buffer)) != -1) {
                total += read;
                if (total > MAX_RESPONSE_BYTES) {
                    throw new ClientException("OAuth response from " + safeOrigin(endpoint)
                            + " exceeded maximum allowed size (" + MAX_RESPONSE_BYTES + " bytes)");
                }
                out.write(buffer, 0, read);
            }
            return new String(out.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    /**
     * Extracts a known RFC 6749 §5.2 error code from an error response body, or returns {@code null}.
     * Never exposes raw response text.
     */
    public static String extractKnownErrorCode(String responseBody) {
        if (responseBody == null || responseBody.trim().isEmpty()) {
            return null;
        }
        try {
            Map<String, Object> json = OAuthJsonReader.parseTopLevelObject(responseBody);
            Object err = json.get("error");
            if (err instanceof String) {
                String code = ((String) err).trim().toLowerCase(Locale.ROOT);
                if (KNOWN_OAUTH_ERRORS.contains(code)) {
                    return code;
                }
            }
        } catch (RuntimeException ignored) {
            // Ignore unparseable error body; never echo it
        }
        return null;
    }

    /**
     * Returns only {@code scheme://host[:port]} with no path, query string, or userinfo.
     */
    public static String safeOrigin(URI uri) {
        if (uri == null) {
            return "<unknown>";
        }
        String scheme = uri.getScheme();
        String host = uri.getHost();
        int port = uri.getPort();
        StringBuilder sb = new StringBuilder();
        if (scheme != null) {
            sb.append(scheme).append("://");
        }
        if (host != null) {
            sb.append(host);
        }
        if (port > 0) {
            sb.append(':').append(port);
        }
        return sb.toString();
    }

    private static String encodeFormBody(Map<String, String> params) {
        StringBuilder sb = new StringBuilder();
        boolean first = true;
        for (Map.Entry<String, String> entry : params.entrySet()) {
            if (entry.getValue() == null) {
                continue;
            }
            if (!first) {
                sb.append('&');
            }
            first = false;
            sb.append(urlEncode(entry.getKey())).append('=').append(urlEncode(entry.getValue()));
        }
        return sb.toString();
    }

    private static String urlEncode(String value) {
        try {
            return URLEncoder.encode(value, StandardCharsets.UTF_8.name());
        } catch (UnsupportedEncodingException e) {
            throw new IllegalStateException("UTF-8 encoding not supported", e);
        }
    }

    /**
     * Encodes a single-key JSON payload {@code {"hostname":"..."}} safely without external JSON libraries.
     */
    public static String encodeHostnameJson(String hostname) {
        StringBuilder sb = new StringBuilder(hostname.length() + 20);
        sb.append("{\"hostname\":\"");
        for (int i = 0; i < hostname.length(); i++) {
            char c = hostname.charAt(i);
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                default:
                    sb.append(c);
                    break;
            }
        }
        sb.append("\"}");
        return sb.toString();
    }

    @Override
    public void close() {
        try {
            httpClient.close(CloseMode.GRACEFUL);
        } catch (Exception e) {
            LOG.debug("Failed to close OAuth HTTP client: {}", e.getClass().getSimpleName());
        }
    }

    public static final class OAuthResponse {
        private final int statusCode;
        private final String body;

        OAuthResponse(int statusCode, String body) {
            this.statusCode = statusCode;
            this.body = body;
        }

        public int getStatusCode() {
            return statusCode;
        }

        public String getBody() {
            return body;
        }
    }
}
