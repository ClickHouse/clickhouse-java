# OAuth and JWT token refresh for client-v2 and jdbc-v2

Issue: [#3145](https://github.com/ClickHouse/clickhouse-java/issues/3145).

## 1. Problem

With OAuth 2.0, a client authenticates with a bearer token: a string, often a JWT, that it sends in the
`Authorization` header. The token has an expiration time. A ClickHouse Cloud JWT is valid for about
5 minutes. After that, every request fails until the client has a new token.

Today the client cannot get a new token. It takes a fixed string, the `bearer_token` property. A Java
application can call `client.updateBearerToken()`. A tool that has only a JDBC URL and properties cannot
do anything.

This work adds the interface `TokenProvider`. The client asks it for a token before each request. The
provider gets the token, caches it and renews it. There are two built-in providers, and an application can
write its own. The minimum configuration:

| Case | Java | JDBC |
|---|---|---|
| ClickHouse Cloud | `TokenProviders.cloudExchange(serviceHost, source)` | `oauth_flow=token_exchange`, `oauth_access_token` |
| Identity provider of the customer | `TokenProviders.clientCredentials(tokenUrl, clientId, clientSecret, options)` | `oauth_flow=client_credentials`, `oauth_token_url`, `user`, `password` |
| Own code | A class that implements `TokenProvider` | The object as `token_provider` |

The two built-in flows:

```
token_exchange       OAuth access token ──POST tokenExchange──▶ ClickHouse JWT ──Bearer──▶ ClickHouse Cloud
client_credentials   client ID + secret ──POST token URL──────▶ access token ──Bearer──▶ ClickHouse
```

- `token_exchange`: each new JWT comes from the same OAuth token, never from the old JWT. The client does
  not renew the OAuth token. When it expires, the application must supply another one (section 7).
- `client_credentials` is the name of this grant in RFC 6749, and the client sends it as `grant_type`. The
  client ID and secret are not a ClickHouse user and password. They go only to the identity provider.
- A token that the application already has is not a flow. Use `bearer_token`, or an own `TokenProvider` if
  the token changes.

Not in this work: a built-in provider for the refresh token grant, and an interactive browser login. An
application can do both in its own `TokenProvider`.

## 2. Public API

Package `com.clickhouse.client.api.auth`:

| Class | Why it exists |
|---|---|
| `TokenProvider` | The client needs a token for each request, but must not know where the token comes from. Each flow, and the code of an application, is one implementation. |
| `Token` | The cache must know when to renew, so the value and its expiry stay together. `toString()` hides the value. |
| `TokenProviders` | The only public way to make the built-in providers. Their classes stay internal, so we can change them. |
| `OAuthProperties` | client-v2, jdbc-v2 and connectors use the same property names. |
| `AuthFailureCause` | The client must not retry an authentication failure. The application must know what to do about it (section 7). |
| `TokenRequestException` | "There is no token" is not an error of ClickHouse. The client must not retry it or mark the endpoint as failed. |

```java
/**
 * Gives the bearer token for requests to ClickHouse. Implementations must be thread-safe.
 *
 * <p>An implementation can have resources to close, for example an HTTP client. The application that
 * made the provider closes it, after the clients that use it. Client.close() does not close it, because
 * many clients can use one provider.
 */
public interface TokenProvider extends AutoCloseable {

    /**
     * Returns a token that is valid now. The client calls this method before each HTTP attempt, so
     * an implementation must cache its token.
     *
     * <p>The operation waits for this method, and the client has no timeout for it. An implementation
     * must use timeouts for its own requests. If not, it can block all operations of the client.
     *
     * @throws TokenRequestException if there is no valid token; the operation then fails with no retry
     *         (the client wraps any other RuntimeException in it)
     */
    Token getToken();

    /**
     * ClickHouse or a token endpoint refused this token. The next getToken() must not return it
     * again, if the implementation can get another one. This method must not wait for a new token.
     */
    default void onTokenRejected(Token rejected) {
    }

    /** Closes the resources of the provider. */
    @Override
    default void close() {
    }
}

/**
 * Refuses a null or blank value and control characters (0x00-0x1F, 0x7F). equals() and hashCode() use the
 * value and the expiry. toString() has no value.
 */
public final class Token {
    public Token(String value);
    public Token(String value, Instant expiresAt);      // null: the expiry is not known
    public String getValue();
    public Instant getExpiresAt();
    public boolean isExpired(Instant now);
    public boolean isExpiringWithin(Duration leadTime, Instant now);
}

public final class TokenProviders {
    /** Always returns the same token. onTokenRejected() does nothing. */
    public static TokenProvider fixedToken(String token);

    /**
     * Exchanges an OAuth access token for a JWT of one Cloud service. All endpoints of the client must
     * belong to that service.
     *
     * @param source gives the OAuth access token. The provider asks it each time it needs a new JWT, so an
     *        application can renew the OAuth token there, for example with a refresh token. The call is in
     *        the renewal thread, not in the thread of the operation. close() does not close source.
     * @param options the other properties of section 3.3
     */
    public static TokenProvider cloudExchange(String serviceHost, TokenProvider source);
    public static TokenProvider cloudExchange(String serviceHost, TokenProvider source, Map<String, String> options);

    /** The access token goes to ClickHouse as it is. */
    public static TokenProvider clientCredentials(String tokenUrl, String clientId, String clientSecret,
                                                  Map<String, String> options);

    /** Makes the provider that oauth_flow selects. Ignores keys that are not in 3.3, except oauth_* (4.4). */
    public static TokenProvider fromProperties(Map<String, String> properties, String serviceHost);
}

/** Why the authentication of an operation failed. The client never retries such an operation. */
public enum AuthFailureCause {
    /** ClickHouse, or a proxy before it, refused the token or the password. */
    REJECTED_BY_SERVER,
    /** The token endpoint refused the OAuth token or the client secret. The application must supply another one. */
    REJECTED_BY_TOKEN_ENDPOINT,
    /** The token endpoint denied access. A new token does not help. Check the host name and the permissions. */
    ACCESS_DENIED,
    /** Network error, timeout, HTTP 429 or 5xx. It can work later. */
    TOKEN_ENDPOINT_UNAVAILABLE,
    /** Another HTTP status, or a response with no usable token. Check the configuration. */
    INVALID_TOKEN_RESPONSE,
    /** A TokenProvider of the application threw another exception. See getCause(). */
    PROVIDER_FAILED
}

/** There is no valid token. The message never has a secret or a response body. */
public class TokenRequestException extends ClientException {
    /** A null failureCause becomes PROVIDER_FAILED, so the client never retries this exception. */
    public TokenRequestException(String message, Throwable cause, AuthFailureCause failureCause);
    @Override
    public AuthFailureCause getAuthFailureCause();      // never null
}
```

`getAuthFailureCause()` is a new method of `ClickHouseException` (5.4), so one `catch` block sees all
causes.

`OAuthProperties` has a `String` constant for each key of 3.3, `PREFIX = "oauth_"`, and
`Set<String> TRANSPORT_KEYS` with the TLS and proxy keys. jdbc-v2 uses the same constants.

No factory method sends a request or calls `source`. The first `getToken()` does.

## 3. Configuration

### 3.1 Java client

```java
// ClickHouse Cloud: OAuth token -> JWT
TokenProvider provider = TokenProviders.cloudExchange(
        "abc123.eu-west-1.aws.clickhouse.cloud", TokenProviders.fixedToken(oauthAccessToken));

// The same, but the application renews the OAuth token, for example with a refresh token
TokenProvider provider = TokenProviders.cloudExchange(
        "abc123.eu-west-1.aws.clickhouse.cloud", () -> new Token(session.currentAccessToken()));

// Identity provider of the customer
TokenProvider provider = TokenProviders.clientCredentials(
        "https://login.example.com/oauth2/token", clientId, clientSecret,
        Collections.singletonMap("oauth_scope", "clickhouse/.default"));

// Own code. The client calls getToken() before each request, so return a cached token.
TokenProvider provider = () -> tokenCache.current();

Client client = new Client.Builder()
        .addEndpoint("https://abc123.eu-west-1.aws.clickhouse.cloud:8443")
        .setTokenProvider(provider)
        .build();
// ...
client.close();
provider.close();   // the client does not close it
```

A connector that has a string configuration calls the factory:

```java
if (config.containsKey("oauth_flow")) {
    builder.setTokenProvider(TokenProviders.fromProperties(config, serviceHost));
}
```

### 3.2 JDBC

```java
Properties info = new Properties();
info.setProperty("oauth_flow", "token_exchange");
info.setProperty("oauth_access_token", oauthAccessToken);   // refused in the URL: tools show and log URLs
DriverManager.getConnection("jdbc:clickhouse:https://abc123.eu-west-1.aws.clickhouse.cloud:8443/default", info);
```

```properties
# Client credentials. A tool with only "user" and "password" fields puts the client ID and secret there.
oauth_flow=client_credentials
oauth_token_url=https://login.example.com/oauth2/token
oauth_scope=clickhouse/.default
user=my-client-id
password=my-client-secret
```

With `oauth_access_token`, the driver cannot renew the OAuth token. An application that can renew it, for
example with a refresh token, gives the driver an instance of the `TokenProvider` interface (section 2)
instead of the `oauth_*` properties:

```java
TokenProvider provider = TokenProviders.cloudExchange(serviceHost, () -> new Token(session.currentAccessToken()));

info.put("token_provider", provider);       // an object, not a string, as for "ssl_context"
dataSource.setTokenProvider(provider);      // the same for DataSourceImpl
```

### 3.3 Properties

| Property | Flow | Default | Meaning |
|---|---|---|---|
| `oauth_flow` | both | required | `token_exchange` or `client_credentials` |
| `oauth_access_token` | `token_exchange` | required | OAuth access token. Secret. |
| `oauth_token_exchange_url` | `token_exchange` | from the host (4.2) | Exchange endpoint. Required for a host that is not ClickHouse Cloud. |
| `oauth_token_url` | `client_credentials` | required | Token endpoint of the identity provider |
| `oauth_client_id`, `oauth_client_secret` | `client_credentials` | JDBC: `user`, `password` | Required in Java. The JDBC fallback applies only if both are missing. The second is a secret. |
| `oauth_scope` | `client_credentials` | not sent | Defined by the identity provider. Entra ID and Okta need it. |
| `oauth_audience` | `client_credentials` | not sent | Defined by the identity provider. Auth0 needs it. |
| `oauth_client_auth` | `client_credentials` | `basic` | `basic`: HTTP Basic. `post`: ID and secret in the form body. |
| `oauth_refresh_margin` | both | `30000` | Milliseconds. Renew the token this long before it expires. With 10000 or less, there is no background renewal (4.1). |
| `oauth_request_timeout` | both | `10000` | Milliseconds. Connect timeout, and also response timeout, of each token request (4.1). |

`oauth_scope` and `oauth_audience` are not a part of the Cloud exchange. They name the application that a
customer registered in its own identity provider, for example `api://<application ID>/.default` in Entra
ID. So the client cannot have a fixed value for them.

The factory methods also accept these client properties, for token requests: `trust_store`,
`key_store_type`, `key_store_password`, `sslrootcert`, `proxy_type`, `proxy_host`, `proxy_port`,
`proxy_user`, `proxy_password`. jdbc-v2 copies them. Java code sets them for the client and for the
provider, because a provider does not see the configuration of the client.

### 3.4 Own providers, tenants and single operations

- **What an own provider gets**: only the calls of the `TokenProvider` interface. The client gives it no
  configuration. The application gives it what it needs, in its constructor.
- **One operation**: the settings of an operation can have another token. The client then does not call
  the provider, and does not renew this token:

  ```java
  settings.httpHeader("Authorization", "Bearer " + otherToken);     // QuerySettings or InsertSettings
  ```
- **Tenants**: a client has one provider. An application with a provider for each tenant needs a client
  for each tenant.

## 4. Internal classes in client-v2

Package `com.clickhouse.client.api.internal.oauth`:

| Class | Why it exists |
|---|---|
| `CachingTokenProvider` | The client calls `getToken()` before each request, so the token must be cached. Both flows need the same rules for renewal and threads. This base class has them one time. |
| `CloudExchangeTokenProvider` | A Cloud service needs a ClickHouse JWT, not the OAuth access token. This class exchanges one for the other. |
| `ClientCredentialsTokenProvider` | A job or a tool has no user who can log in. This class gets a token with a client ID and a secret. |
| `OAuthSettings` | A wrong configuration must fail when the provider is made, not at the first query. All rules for the properties are here. |
| `TokenHttpClient` | Token requests go to another host and carry secrets. They need stricter rules than requests to ClickHouse: no redirects, the certificate is always checked, no headers in logs. |
| `CloudOAuthEndpoints` | It finds the exchange URL from the host of the service, so users do not configure it. For an unknown host it gives no URL, so the OAuth token does not go to a wrong server. |
| `OAuthJsonReader` | Token responses are JSON, and client-v2 cannot be sure that a JSON library is there at run time (section 10). |
| `JwtUtils` | The exchange response has no expiry. It is only in the JWT. |

### 4.1 `CachingTokenProvider`

The first operation inside the refresh margin starts a renewal in a background thread, and continues with
the current token. A token is valid until 10 s before it expires, so that it does not expire on the way to
the server. An operation waits only if there is no valid token:

- the first operation of the provider;
- the first operation after an idle time in which the token expired;
- after ClickHouse rejected the token, until the renewal ends;
- when the token is no longer valid before a renewal succeeds.

There is one renewal at a time. All threads that wait get its result, also a failure. A plain lock is not
enough: after a failure, each waiting thread would send its own request, one after the other.

```java
abstract class CachingTokenProvider implements TokenProvider {
    private static final long PAUSE_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final Duration MIN_TIME_LEFT = Duration.ofSeconds(10);

    private final Duration refreshMargin;
    private final ReentrantLock lock = new ReentrantLock();
    private volatile Token cached;              // written only with the lock
    private volatile boolean closed;
    private CompletableFuture<Token> renewal;   // guarded by lock; not null while a request runs
    private long nextRequest = System.nanoTime();   // guarded by lock

    CachingTokenProvider(Duration refreshMargin) {
        this.refreshMargin = refreshMargin;
    }

    /** Requests a new token, in the renewal thread. Never called by two threads at the same time. */
    protected abstract Token requestToken();

    @Override
    public final Token getToken() {
        Token token = cached;
        if (isFresh(token)) {
            return token;
        }
        CompletableFuture<Token> result;
        lock.lock();
        try {
            if (isFresh(cached)) {
                return cached;
            }
            boolean valid = isValid(cached);
            if (renewal == null && (!valid || System.nanoTime() - nextRequest >= 0)) {
                startRenewal();
            }
            if (valid) {
                return cached;                  // the renewal runs in the background
            }
            result = renewal;
        } finally {
            lock.unlock();
        }
        try {
            return result.join();
        } catch (CompletionException e) {
            throw forCaller(e.getCause());      // a new TokenRequestException for each thread
        }
    }

    @Override
    public final void onTokenRejected(Token rejected) {
        lock.lock();
        try {
            if (cached != null && cached.getValue().equals(rejected.getValue())) {
                cached = null;                      // a late rejection of an older token changes nothing
                if (renewal == null) {
                    startRenewal();                 // the next operation waits less, or not at all
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** Subclasses call this first, then close their HTTP client. */
    @Override
    public void close() {
        closed = true;
    }

    // The caller holds the lock. The thread ends with the request.
    private void startRenewal() {
        CompletableFuture<Token> result = new CompletableFuture<>();
        Thread thread = new Thread(() -> renew(result), "clickhouse-token-renewal");
        thread.setDaemon(true);
        thread.start();
        renewal = result;                       // after start(), which can throw; renew() needs the lock to end
    }

    private void renew(CompletableFuture<Token> result) {
        Token fresh = null;
        Throwable failure = null;
        try {
            fresh = requestToken();
        } catch (Throwable e) {
            failure = e;
        }
        boolean valid;
        lock.lock();
        try {
            if (fresh != null) {
                cached = fresh;
            }
            valid = isValid(cached);
            nextRequest = System.nanoTime() + PAUSE_NANOS;
            renewal = null;
        } finally {
            lock.unlock();
        }
        if (failure == null) {
            result.complete(fresh);
            return;
        }
        if (valid && !closed) {
            LOG.warn("Token renewal failed ({}), using the current token while it is valid",
                    forCaller(failure).getMessage());   // the message of another exception can have a secret
        }
        result.completeExceptionally(failure);
    }

    private static boolean isValid(Token token) {
        return token != null && !token.isExpiringWithin(MIN_TIME_LEFT, Instant.now());
    }

    private boolean isFresh(Token token) {
        return isValid(token) && !token.isExpiringWithin(refreshMargin, Instant.now());
    }
}
```

- **Thread**: a new daemon thread for each renewal, which ends with the token request. There is no timer
  and no thread pool, so an idle client sends nothing, and `close()` has no thread to stop.
- **Virtual threads**: `ReentrantLock`, not `synchronized`. In Java 21 to 23, a virtual thread that waits
  for a monitor, or blocks while it holds one, also blocks its carrier thread. No code sends a request, or
  waits for one, while it holds the lock.
- **Pause**: while the current token is valid, a new renewal starts at the earliest 1 s after the last
  one ended. Without the pause, each operation inside the margin would send a request, also when the
  endpoint answers 429. With no valid token there is no pause.
- **Rejection**: `onTokenRejected()` drops the token and starts the renewal at once. The operation that
  called it has already failed, and does not wait. The next one waits less, or not at all.
- **Failure**: `forCaller()` makes a new `TokenRequestException` with the same message and
  `getAuthFailureCause()`. Any other exception, for example from `source`, becomes `PROVIDER_FAILED`,
  and only its class name is in the message and in the log.
- **Longest wait**: one token request takes at most about 20 s (connect and response, with the default
  timeout). `client_credentials` sends one. `token_exchange` sends a second one only if `source` has
  another token after a rejection (4.2), so its longest renewal takes about 40 s, plus the time of
  `source`. This wait is not a part of the timeout of the operation.
- **Margin**: with the default of 30 s, the renewal has 20 s before operations must wait for it. That is about
  the time of one token request that times out. If the margin is longer than the lifetime of the token, the
  provider sends about one request each second while there are operations.
- **Last 10 s**: `MIN_TIME_LEFT` is a constant, not a property. The cost: if all renewals fail,
  operations start to fail 10 s before the token expires. A token with a lifetime of 10 s or less is used
  only by the operations that waited for it.
- **Clock**: `Instant.now()` is the local clock. If it is slow by more than the margin, some requests
  fail at each expiry. If it is fast by about the lifetime of the token or more, each operation waits for
  a new token. The user documentation must describe the margin and the clock.

### 4.2 `CloudExchangeTokenProvider`

```
POST https://console-api-internal.clickhouse.cloud/.api/auth/tokenExchange
Authorization: Bearer <OAuth access token>
Content-Type: application/json

{"hostname":"abc123.eu-west-1.aws.clickhouse.cloud"}

200 {"token":"<JWT>"}
```

```java
@Override
protected Token requestToken() {
    Token oauthToken = source.getToken();
    TokenHttpClient.Response response = http.postJson(exchangeUrl, oauthToken, requestBody);
    if (response.isUnauthorized()) {                                // 401
        source.onTokenRejected(oauthToken);
        Token other = source.getToken();
        if (!other.getValue().equals(oauthToken.getValue())) {      // always equal for fixedToken()
            response = http.postJson(exchangeUrl, other, requestBody);
            if (response.isUnauthorized()) {
                source.onTokenRejected(other);
            }
        }
    }
    response.requireOk(response.isUnauthorized(), "the OAuth access token", "the service " + serviceHost);  // 4.5
    String jwt = response.requireString("token");
    return new Token(jwt, JwtUtils.extractExpiry(jwt));
}
```

The exchange endpoint answers:

- 401 if the OAuth token is expired or not valid. So the provider asks `source` for another one.
- 403 if the OAuth token is valid, but its user has no access to the service, or the host name is not one of
  the services of the user. Another token of the same user does not help, so there is no second request.

`CloudOAuthEndpoints.resolveTokenExchangeUrl(host)` returns `https://<URL host>/.api/auth/tokenExchange`:

| Host ends with | URL host |
|---|---|
| `.clickhouse.cloud` | `console-api-internal.clickhouse.cloud` |
| `.clickhouse-staging.com` | `console-api-internal.clickhouse-staging.com` |
| `.clickhouse-dev.com` | `console-api-internal.clickhouse-dev.com` |

For another host it returns null. If there is also no `oauth_token_exchange_url`, throw
`ClientMisconfigurationException`.

`CloudOAuthEndpoints.normalizeHostname(host)` removes spaces around the host and the last dot, and makes it
lower case. It throws `ClientMisconfigurationException` for a blank host, and for a host with a space, a
control character or one of `/ : ? # @ " \`. So the JSON body needs no escaping, and
`evil.example/.clickhouse.cloud` is not a Cloud host.

jdbc-v2 sends the host of the JDBC URL. The endpoint accepts the public and the private host name of a
service, for example with AWS PrivateLink. For another name (own DNS name, reverse proxy) it answers 403. Use
`cloudExchange(serviceHost, ...)` and the `token_provider` object then.

### 4.3 `ClientCredentialsTokenProvider`

```
POST <oauth_token_url>
Authorization: Basic base64(urlencode(client_id) + ":" + urlencode(client_secret))
Content-Type: application/x-www-form-urlencoded

grant_type=client_credentials&scope=clickhouse%2F.default

200 {"access_token":"...","token_type":"Bearer","expires_in":3600}
```

```java
@Override
protected Token requestToken() {
    TokenHttpClient.Response response = http.postForm(tokenUrl, form, basicAuth);
    String error = response.getErrorCode();     // a refused client can also be a 400 (RFC 6749, 5.2)
    response.requireOk(response.isUnauthorized() || "invalid_client".equals(error)
            || "unauthorized_client".equals(error), "the client ID or secret", "a token");
    response.requireBearerTokenType();          // any case
    String token = response.requireString("access_token");
    Instant expiresAt = response.getExpiresIn();    // a number or a string of digits; else null
    return new Token(token, expiresAt != null ? expiresAt : JwtUtils.extractExpiry(token));
}
```

With `oauth_client_auth=post`, `basicAuth` is null and `form` also has `client_id` and `client_secret`.

### 4.4 `OAuthSettings`

`static OAuthSettings parse(Map<String, String>)`. `cloudExchange()` and `clientCredentials()` first add
`oauth_flow` and their arguments to a copy of `options`, so there is one set of rules. It throws
`ClientMisconfigurationException` for:

- a missing or unknown `oauth_flow`;
- a missing required property. Only `fromProperties()` checks `oauth_access_token`, because
  `cloudExchange()` has `source`;
- an unknown `oauth_*` key, or a key of the other flow, for example `oauth_scope` with `token_exchange`;
- an unknown `oauth_client_auth`, a negative margin, or a timeout that is not a positive number;
- a URL that is not HTTPS. HTTP is allowed only to `localhost`, `127.*` and `[::1]`, for tests.

The message has the property name, never the value.

`cloudExchange()` and `clientCredentials()` also refuse, before they add their arguments, an `options` map
that has `oauth_flow` or a key that an argument gives: `oauth_access_token` (it is `source`),
`oauth_token_url`, `oauth_client_id`, `oauth_client_secret`. `parse()` cannot see this after the merge.

### 4.5 `TokenHttpClient`

```java
final class TokenHttpClient implements AutoCloseable {
    TokenHttpClient(OAuthSettings settings);
    Response postJson(URI url, Token bearer, String json);
    Response postForm(URI url, Map<String, String> form, String authorization);     // skips null values
}
```

It has its own Apache HttpClient 5, with these rules:

- **Requests**: no redirects, no cookies, no automatic retry. The headers are `Accept: application/json`
  and `Accept-Encoding: identity`. `oauth_request_timeout` is the timeout to connect, to get a connection
  and to wait for data. A response can have at most 1 MiB.
- **Proxy**: `HttpClientBuilder.setProxy()` with a `BasicCredentialsProvider`, or
  `SocketConfig.setSocksProxyAddress()`.
- **TLS**: always check the certificate and the host name. `ssl_mode`, `ssl_context` and the client
  certificate do not apply. Trust the JVM CAs **and** the configured `trust_store` or `sslrootcert`:

  ```java
  SslContextProvider.Builder ssl = new SslContextProvider().builder().includeJvmTrust();
  if (trustStore != null) {
      ssl.trustStore(trustStore, keyStorePassword, keyStoreType);
  } else {
      ssl.rootCertificate(caCertificate);     // can be null: only the JVM CAs
  }
  SSLContext sslContext = ssl.build();
  ```

  `SslContextProvider` uses the configured CA *instead of* the JVM CAs today. With a private CA for
  ClickHouse, a public identity provider would then fail. `includeJvmTrust()` is new: it puts
  `getAcceptedIssuers()` of both trust managers in one `KeyStore`.
- **Logs**: `NoWireLoggingConnectionFactory` writes no bodies, but the header logger of Apache HttpClient
  still writes `Authorization` at `DEBUG`. For token requests, use a connection that overrides
  `onRequestSubmitted()` and `onResponseReceived()` with empty methods. Requests to ClickHouse still log
  the header at `DEBUG`, as `docs/features.md` says. This work does not change that.
- **Errors**: `requireOk(rejected, credential, resource)` and the other methods throw a
  `TokenRequestException`:

  | Result | `AuthFailureCause` | Message |
  |---|---|---|
  | `rejected` is `true` | `REJECTED_BY_TOKEN_ENDPOINT` | `Token endpoint https://login.example.com refused the client ID or secret (HTTP 401, invalid_client). The application must supply another one` |
  | HTTP 403 | `ACCESS_DENIED` | `Token endpoint https://console-api-internal.clickhouse.cloud denied access to the service abc123.eu-west-1.aws.clickhouse.cloud (HTTP 403). Check the host name and the permissions` |
  | I/O error or timeout | `TOKEN_ENDPOINT_UNAVAILABLE` | `Token request to https://login.example.com failed: SocketTimeoutException` |
  | HTTP 429 or 5xx | `TOKEN_ENDPOINT_UNAVAILABLE` | `Token endpoint https://login.example.com answered HTTP 503` |
  | Another HTTP status | `INVALID_TOKEN_RESPONSE` | `Token endpoint https://login.example.com answered HTTP 400, invalid_scope` |
  | 200, but no JSON or no usable token | `INVALID_TOKEN_RESPONSE` | `Token endpoint https://login.example.com sent no 'access_token'` |

  A message has only the scheme, host and port of the URL. `getErrorCode()` returns the `error` field only
  if it is a code of RFC 6749, 5.2. Another value can have anything in it, so no message shows it.

### 4.6 `OAuthJsonReader` and `JwtUtils`

`OAuthJsonReader` is a small parser for one JSON object, with no dependency:

```java
/** Returns the top-level strings, numbers, booleans and nulls. A nested object or array becomes null. */
static Map<String, Object> parseTopLevelObject(String json);    // IllegalArgumentException if not valid
```

- It follows RFC 8259, and also checks the syntax of the nested values that it skips. It does this with an
  explicit stack and at most 64 levels, so a response cannot cause a `StackOverflowError`.
- It refuses text after the object, and a duplicate top-level name.
- An exception message never has a part of the input, which can be a token.

`JwtUtils.extractExpiry(String token)` returns `exp` of a JWT as an `Instant`. It returns null if the token
does not have three parts with dots between them, if the second part is not base64url JSON, or if `exp` is
not a positive number. It does not check the signature: the server does.

`ClientUtils.containsControlChars(String)` is new. `Token` and `CloudOAuthEndpoints` use it.

## 5. Changes in client-v2

| Class | What it does today | Why it changes |
|---|---|---|
| `Client.Builder` | Makes the client | The application gives the provider here. It also refuses `oauth_*` strings, which the client would not use. |
| `CredentialsManager` | Checks that there is one authentication method. Keeps the user and password or the static token, which can change at run time. | It must refuse a provider together with another method. It does not keep the token of the provider. |
| `HttpAPIClientHelper` | Sends each HTTP request, and decides if a failure can be retried | Only this class sees each attempt. So it adds the token, and tells the provider if the server rejects it. It must never retry an authentication failure. |
| `ClickHouseException`, `ServerException` | Base class of all exceptions; error code of the server | The retry rule, jdbc-v2 and the application must see from the exception that authentication failed, and why. |
| `SslContextProvider` | Makes the `SSLContext` | Token requests must trust the JVM CAs and the configured CA together (4.5). |

### 5.1 `Client.Builder`

```java
/** Authenticates with tokens of this provider. The application closes the provider. */
public Builder setTokenProvider(TokenProvider tokenProvider)
```

- `setOption()` refuses a key that starts with `oauth_`, as it refuses `ssl_context` today. The message
  names `TokenProviders.fromProperties()`. If not, a connector that sets `oauth_flow` here would connect
  with its password when `ignore_unknown_config_key` is `true`.
- If there is a provider, `build()` refuses an endpoint that is not HTTPS, with the rule of 4.4.
- `build()` tells `CredentialsManager` that there is a provider (5.2), and gives the provider to
  `HttpAPIClientHelper` through the `Client` constructor.

### 5.2 `CredentialsManager`

The configuration of the client cannot combine a token provider with a password, an access token, SSL
authentication or an `Authorization` header. Without this check, a static token or header would silently
win over the provider, because `authorize()` (5.3) skips a request that already has the header. A password
would be silently ignored. A header in the settings of one operation is allowed, and it wins (3.4).

```java
public CredentialsManager(Map<String, String> config, boolean hasTokenProvider) {
    // ... the four existing checks
    if (hasTokenProvider) {
        if (hasUserPassword || hasAccessToken || sslAuthEnabled || hasAuthHeader) {
            throw new ClientMisconfigurationException(ONLY_ONE_METHOD_ERR_MSG);
        }
        updateBackedConfig(null, null, false, null);
        return;
    }
```

`updateBearerToken()` and `updateUserAndPassword()` then throw, as for any other authentication method.

### 5.3 `HttpAPIClientHelper`

The token is added when a request is sent, in `doExecuteRequest()`. All three retry loops in `Client`
call it for each attempt, so each attempt has a valid token. Two other places do not work:

- The request settings: `Client` makes them one time for an operation, so a retry sends the old token.
- `createRequest()`: the request is not registered yet, so `cancelTransportRequest()` during a wait for a
  token would do nothing, and the query would run later.

```java
private TransportResponse doExecuteRequest(TransportRequest transportRequest, Span requestSpan) throws Exception {
    final HttpPost req = transportRequest.getDelegate();
    final Token token = authorize(req);
    // ... unchanged
    } catch (Exception e) {                 // the last catch block
        reportRejectedToken(token, e);
        // ... unchanged
}

/** Adds the token to the request. Returns null if the request does not use the provider. */
private Token authorize(HttpPost req) {
    if (tokenProvider == null || req.containsHeader(HttpHeaders.AUTHORIZATION)) {
        return null;                        // the header in the settings of one operation wins
    }
    try {
        Token token = tokenProvider.getToken();
        req.setHeader(HttpHeaders.AUTHORIZATION, CredentialsManager.AUTH_HEADER_BEARER_PREFIX + token.getValue());
        return token;
    } catch (TokenRequestException e) {
        throw e;
    } catch (RuntimeException e) {
        throw new TokenRequestException("TokenProvider failed: " + e.getClass().getSimpleName(), e,
                AuthFailureCause.PROVIDER_FAILED);
    }
}

private void reportRejectedToken(Token token, Exception e) {
    if (token != null && authFailureCause(e) == AuthFailureCause.REJECTED_BY_SERVER) {
        tokenProvider.onTokenRejected(token);       // log a RuntimeException from here, do not throw it
    }
}

private static AuthFailureCause authFailureCause(Throwable e) {
    return e instanceof ClickHouseException ? ((ClickHouseException) e).getAuthFailureCause() : null;
}
```

`shouldRetry()` gets one new rule, before the others:

```java
if (authFailureCause(ex) != null || authFailureCause(ex.getCause()) != null) {
    return false;       // never, for any value of client_retry_on_failures
}
```

Without it, a `TokenRequestException` with a `ConnectException` as its cause would look like a failed
connection to ClickHouse. The client would retry, and mark the ClickHouse endpoint as failed.

- `addHeaders()`: if `tokenProvider != null`, skip the block that adds the user, password or Basic header.
- `readError()`: give `ServerException` the new argument `queryStarted` (5.4), which is
  `httpResponse.containsHeader("X-ClickHouse-Query-Id")`. Do not use `getQueryId()` for this: without the
  header, it returns the query ID that the client sent.
- `readError()`: replace the token in the server message.
  `Pattern.compile("(?i)(bearer\\s+)[^\\s\"',]+")`, replaced by `$1***`.
- Redirects need no code, only a test. For another scheme, host or port, HttpClient 5.6.4 refuses to
  follow 307 and 308 when the request has `Authorization`. It follows 301, 302 and 303 with a new `GET`
  that does not have the header. In both cases the other host does not get the token. (Such a `GET` can
  make a redirected insert look successful. The client does this today with any authentication, so it is
  not part of this work.)

### 5.4 `ClickHouseException` and `ServerException`

```java
public class ClickHouseException extends RuntimeException {
    /** Why the authentication failed. Null if this is another failure. */
    public AuthFailureCause getAuthFailureCause() {
        return null;
    }
}

public class ServerException extends ClickHouseException {
    // The constructor that exists stays, with queryStarted = false
    public ServerException(int code, String message, int transportProtocolCode, String queryId, boolean queryStarted);

    @Override
    public AuthFailureCause getAuthFailureCause() {
        if (queryStarted) {
            return null;    // the server accepted the credentials, and a later step failed
        }
        switch (code) {
            case 192: // UNKNOWN_USER
            case 193: // WRONG_PASSWORD
            case 194: // REQUIRED_PASSWORD
            case 516: // AUTHENTICATION_FAILED
            case 720: // USER_EXPIRED
                return AuthFailureCause.REJECTED_BY_SERVER;
            case CODE_UNKNOWN: // the response has no ClickHouse error code
                return transportProtocolCode == 401 || transportProtocolCode == 403
                        ? AuthFailureCause.REJECTED_BY_SERVER : null;
            default:
                return null;
        }
    }
}
```

**Error 516 does not always mean that ClickHouse refused the token.** A query gets it also when another server
refuses a login that the query uses: `remote()`, a `Distributed` table, a dictionary, or a materialized view
that reads one of them. The header `X-ClickHouse-Query-Id` shows the difference. ClickHouse sends it only for
a query that it started, so after it accepted the token (checked with 26.11). With the header, the error is a
usual server error: the provider keeps the token, and `getAuthFailureCause()` is null. If a proxy removes the
header, the client cannot see the difference, and handles the error as a refused token.

`AuthFailureCause` is not a part of `ClientFaultCause`. That enum lists the failures that
`client_retry_on_failures` can select for a retry, and an authentication failure must not be one of them.

**The client never sends an operation again after an authentication failure**, read or insert. The
operation fails, and the next one gets a new token if there is one.

## 6. Changes in jdbc-v2

| Class | What it does today | Why it changes |
|---|---|---|
| `DriverProperties` | Lists the properties of the driver | The `oauth_*` keys must stay in the driver, because `Client.Builder` refuses them. Tools must see them in `getPropertyInfo()`. |
| `JdbcConfiguration` | Reads the URL and the properties, and separates driver and client properties | A tool gives only strings, often with a user and a password. This class decides which of them authenticate the connection. |
| `SharedTokenProviders` | New | Each connection has its own `Client`. Without this class, each connection of a pool would request its own token. |
| `ConnectionImpl` | Makes the `Client` of one connection | It gives the provider to the client, and closes its handle with the connection. Wrong credentials must fail when the connection opens. |
| `DataSourceImpl` | Makes connections from a URL and properties | An application with its own provider needs a setter for an object. |
| `ExceptionUtils` | Makes a `SQLException` with a SQLState | Pools and applications must see from the SQLState that the credentials were rejected. |

### 6.1 `DriverProperties` and `JdbcConfiguration`

Add the `oauth_*` keys and `token_provider` to `DriverProperties`. Then they do not go to
`Client.Builder`, and `getPropertyInfo()` shows them. Their default value must be null, with the real
default in the description: `buildFinalProperties()` copies each default, so every connection would look
as if it had OAuth properties.

```java
@ConfigDescription("Gets the token for the connection: token_exchange or client_credentials.")
OAUTH_FLOW(OAuthProperties.FLOW, null, Arrays.asList("token_exchange", "client_credentials")),
```

`buildFinalProperties()` accepts a `TokenProvider` object for `token_provider`, next to the `SSLContext`
case, and then calls:

```java
private void resolveOAuth(Map<String, String> urlProperties) throws SQLException {
    // 1. SQLException if urlProperties has a secret: oauth_access_token, oauth_client_secret, or a password
    //    that is the client secret. Tools show and log URLs.
    // 2. SQLException if token_provider is a string
    // 3. copy the oauth_* entries of driverProperties to oauthProperties
    // 4. SQLException if there is more than one of: oauth_*, token_provider, bearer_token, access_token
    if (no token of any kind) {
        return;
    }
    // Many tools always send user and password. The client refuses a password together with a token.
    // It accepts "user", which is then only the result of DatabaseMetaData.getUserName().
    String user = clientProperties.get("user");
    String password = clientProperties.remove("password");
    if (flow is client_credentials && neither oauth_client_id nor oauth_client_secret is set) {
        // use user and password as the client ID and secret
    } else if (password != null) {
        LOG.info("A token authenticates the connection: 'password' is not used");
    }
    if (!oauthProperties.isEmpty()) {
        // 5. copy the TRANSPORT_KEYS entries of clientProperties to oauthProperties
    }
}

/** Returns the token provider of one connection, or null. The connection must close it. */
public TokenProvider acquireTokenProvider() {
    if (tokenProvider != null) {
        return SharedTokenProviders.notOwned(tokenProvider);
    }
    return oauthProperties.isEmpty() ? null
            : SharedTokenProviders.acquire(URI.create(connectionUrl).getHost(), oauthProperties);
}
```

This also fixes `bearer_token` for tools that always send `user` and `password`. Today the client refuses
that combination, so it needs a release note.

### 6.2 `SharedTokenProviders`

jdbc-v2 makes one `Client` for each connection. Without sharing, a pool of 50 connections sends 50 token
requests every 5 minutes.

The host and the OAuth settings identify a provider, so `TokenProvider` needs no ID.

```java
/** One provider for all open connections with the same host and the same OAuth settings. */
final class SharedTokenProviders {
    private static final ReentrantLock LOCK = new ReentrantLock();      // guards SHARED and Shared.connections
    // The key is the settings themselves: no hash of a secret, and no false match.
    private static final Map<Map.Entry<String, Map<String, String>>, Shared> SHARED = new HashMap<>();

    /** Returns a handle for one connection. The last close() closes the provider. */
    static TokenProvider acquire(String host, Map<String, String> properties) {
        Map.Entry<String, Map<String, String>> key = new SimpleImmutableEntry<>(host, new HashMap<>(properties));
        LOCK.lock();
        try {
            Shared shared = SHARED.computeIfAbsent(key,
                    k -> new Shared(TokenProviders.fromProperties(properties, host)));  // sends no request
            shared.connections++;
            return new Handle(shared.provider, () -> release(key, shared));
        } finally {
            LOCK.unlock();
        }
    }

    private static void release(Map.Entry<String, Map<String, String>> key, Shared shared) {
        LOCK.lock();
        try {
            if (--shared.connections > 0) {
                return;
            }
            SHARED.remove(key);
        } finally {
            LOCK.unlock();
        }
        shared.provider.close();                // can block, so not with the lock
    }

    /** A handle for a provider that the application made and closes. */
    static TokenProvider notOwned(TokenProvider provider) {
        return new Handle(provider, () -> { });
    }
}
```

`Handle` calls the provider for `getToken()` and `onTokenRejected()`. Its `close()` runs the action one
time, also if it is called again.

### 6.3 `ConnectionImpl`

```java
acquired = config.acquireTokenProvider();       // local variable, also assigned to the field
if (acquired != null) {
    clientBuilder.setTokenProvider(acquired);
    acquired.getToken();                        // wrong credentials fail here, with the reason
}
```

- By default the constructor sends no request, so a wrong secret would only show in the first statement.
  `isValid()` returns `false` and hides the reason. With a shared provider, this call costs one token
  request for the whole pool.
- If the constructor fails after `acquireTokenProvider()`, close the client and `acquired`.
- `close()`: close the client, then the handle.
- `DataSourceImpl.setTokenProvider()` keeps the provider in a field, and `getProperties()` adds it to the
  copy. `getConnection()` must use this copy too: today it gives the `Properties` of the application to
  the driver.

### 6.4 `ExceptionUtils.toSqlState()`

| Exception | `getAuthFailureCause()` | SQLState | Vendor code |
|---|---|---|---|
| `TokenRequestException` | `REJECTED_BY_TOKEN_ENDPOINT` or `ACCESS_DENIED` | `28000` | 0 |
| `TokenRequestException` | any other cause | `08000` | 0 |
| `ServerException` | `REJECTED_BY_SERVER` | `28000` (today `22000`) | code of the server, for example 516 |
| `ServerException`, also 516 from another server (5.4) | null | no change (`22000` for 516) | code of the server |

- Put the `TokenRequestException` branch before the `ClientException` branch, its parent.
- The `catch` block of the `ConnectionImpl` constructor gives `08000` for every exception. It must call
  `toSqlState()` for a `TokenRequestException`.
- The `REJECTED_BY_SERVER` row also changes the SQLState for users with a password. It needs a release note.

## 7. Errors: what the application sees and does

The user documentation must have this table. In all rows the client does not retry the operation.

| What happened | Exception and `AuthFailureCause` | What the client did | What the application does |
|---|---|---|---|
| The OAuth token expired or was revoked, or the client secret is wrong | `TokenRequestException`, `REJECTED_BY_TOKEN_ENDPOINT` | Asked `source` for another token. There was none, or it was refused too. | **Must act**: supply a new OAuth token or secret (see below). If the current one has not expired, run the operation again later first: a 401 can also be a temporary failure. |
| The user of the OAuth token has no access to the service, or the host name is wrong | `TokenRequestException`, `ACCESS_DENIED` | Did not ask `source` for another token | **Must act**: check the host name of the service and the permissions of the user. A new login of the same user does not help. |
| The token endpoint does not answer, or answers 429 or 5xx | `TokenRequestException`, `TOKEN_ENDPOINT_UNAVAILABLE` | Used the current token while it was valid | Run the operation again later. If the failure stays, check the URL, the proxy and the certificate: `getCause()` has the reason. |
| The token endpoint sent another answer | `TokenRequestException`, `INVALID_TOKEN_RESPONSE` | The same | Check the configuration, for example `oauth_scope` |
| An own provider or `source` threw another exception | `TokenRequestException`, `PROVIDER_FAILED` | The same | See `getCause()` |
| ClickHouse refused the token or the password | `ServerException`, `REJECTED_BY_SERVER` | With a provider: dropped the token and started a renewal | With a provider: run the operation again one time, but for an insert, check the data first (see below). If it fails again, the token is not valid for this service or user. With a password: supply the correct one. |
| Another server refused a login that the query uses (5.4) | `ServerException` with code 516, cause null | Nothing. The token stays. | Correct the login in the query, table or dictionary. An insert can have stored its rows: check the data before you run it again. |

With a `TokenRequestException`, this attempt did not reach ClickHouse. With `REJECTED_BY_SERVER`, ClickHouse
did not start it, unless a proxy removed the header (5.4). In both cases, an earlier attempt can have run if
the client retried the operation after a connection failure. So check the data before you run an insert again.

**An expired OAuth token** does not fail the operations at once. While the current JWT is valid, up to
about 5 minutes, they succeed. Inside the refresh margin, the client writes a warning with the reason. When
the JWT is no longer valid (4.1), each operation fails with `REJECTED_BY_TOKEN_ENDPOINT` until there is a new
OAuth token:

- Java, and JDBC with `token_provider`: `source` returns the new token at its next call. The client and
  its connections stay open.
- JDBC with `oauth_access_token`: open new connections with the new value. A connection pool needs a new
  configuration. The connections that are open cannot get the new token.

```java
try (QueryResponse response = client.query(sql).get()) {
    // read the response
} catch (ClickHouseException e) {           // with useAsyncRequests(true): the cause of the ExecutionException
    if (e.getAuthFailureCause() == AuthFailureCause.REJECTED_BY_TOKEN_ENDPOINT) {
        session.login();                    // code of the application: source returns the new token
    }
    throw e;
}
```

```java
} catch (SQLException e) {                  // SQLState 28000 or 08000 (6.4)
    if (e.getCause() instanceof ClickHouseException && ((ClickHouseException) e.getCause())
            .getAuthFailureCause() == AuthFailureCause.REJECTED_BY_TOKEN_ENDPOINT) {
        // get a new OAuth token, then make a new connection pool with it
    }
    throw e;
}
```

## 8. Tests

Use WireMock for the token endpoint and for ClickHouse: the open-source server does not accept
`Authorization: Bearer`.

| Class | Cases |
|---|---|
| `Token` | Null, blank and control characters refused; `equals()` and `hashCode()`; no value in `toString()` |
| `CachingTokenProvider` | 20 threads with no token: one request, and one failure for all; inside the margin: no operation waits, and a later one gets the new token; failed renewal with a valid and with an expired token; a token with less than 10 s left: not used, also with a margin of 5 s; lifetime of 5 s: no error; while the token is valid, at most one request each second, also with a margin longer than the lifetime; no pause with no valid token; no known expiry; rejection starts a renewal; rejection of an older token, and during a renewal; `close()` during a renewal; no thread left after a renewal; on Java 21, a virtual thread that waits for the lock does not stop other virtual threads; each cause reaches each waiting thread |
| `CloudExchangeTokenProvider` | Body and headers; URL for each suffix; `evil.example/.clickhouse.cloud` refused; 401 with `fixedToken` (one request) and with a source that has a new token (two requests, both rejections reported); 403 (one request, no rejection reported); 200 with no `token` |
| `ClientCredentialsTokenProvider` | Basic encoding of `:`, `%` and `+`; `post`; `scope` and `audience` only if set; `expires_in` as a string; one request for each failure |
| `OAuthSettings` | Each rule of 4.4; HTTP to `localhost` accepted; no property value in a message |
| `OAuthJsonReader`, `JwtUtils` | Each rule of 4.6 |
| `TokenHttpClient` | Each row of the error table in 4.5; 400 with `invalid_client` and with an unknown `error`; redirect; more than 1 MiB; timeout; proxy with a password; private CA as `sslrootcert` and as `trust_store`; public CA with a configured private CA; wrong certificate with `ssl_mode=trust` fails; no token or secret in logs at `TRACE` and in messages |
| `Client` | Query and both inserts after 516: one request each, and the next one has a new token; the same 516 with `X-ClickHouse-Query-Id`: one request, null cause, the token stays; 516 with a query ID from the client and no header: a rejection; `remote()` with a wrong password, and a rejected login, on each server version in CI: only the first has the header; 401 with no code; no retry of an authentication failure for any `client_retry_on_failures`, also if an own provider gives no cause; 503 and retry with a new token; `getToken()` fails with a `ConnectException`: one call, no request to ClickHouse; cancel during a wait for a token; `Authorization` header of one operation; 302 and 307 to another port; each combination of 5.2 refused, `user` alone accepted; `updateBearerToken()` and `updateUserAndPassword()` throw; HTTP endpoint refused; `oauth_*` option refused; no user, password or Basic header in the request; token masked in a server message |
| jdbc-v2 | Two connections and one token request; map is empty after the last `close()` and after a failed open; a different secret gives a different provider; each row of 6.4 for an open and for a statement, and the cause of the `SQLException`; `user` and `password` as client ID and secret; `bearer_token` with `user` and `password`, and with `sslrootcert`; `getUserName()`; secret in the URL refused; string as `token_provider` refused; two token sources refused; `DataSourceImpl.setTokenProvider()`; provider of the application stays open |

## 9. Order of work

1. `TokenProvider`, `Token`, `AuthFailureCause`, `TokenRequestException`, `TokenProviders.fixedToken()`, and
   section 5 without the `oauth_*` rule of 5.1. This alone lets an application use its own provider.
2. `OAuthProperties`, `OAuthSettings`, `TokenHttpClient`, `includeJvmTrust()`, `OAuthJsonReader`,
   `JwtUtils` and `CloudOAuthEndpoints`.
3. `CachingTokenProvider`, `CloudExchangeTokenProvider`, `cloudExchange()`, `fromProperties()`, and the
   `oauth_*` rule of 5.1.
4. jdbc-v2 (section 6) for `token_exchange`.
5. `ClientCredentialsTokenProvider` and `clientCredentials()`, with the JDBC properties and the `user` and
   `password` fallback. Before this step, `oauth_flow` accepts only `token_exchange`.
6. Tests with ClickHouse Cloud, and the user documentation with the table of section 7.

Each PR updates `docs/features.md` and adds a `history/latest` record.

## 10. Decisions

| Decision | Alternative | Reason |
|---|---|---|
| A factory makes the provider. `Client.Builder` takes only the object. | The builder reads `oauth_*` strings | The configuration belongs to the provider. The client has no settings that it does not use. |
| Never send an operation again after an authentication failure | Send reads again | If only some operations recover, users make wrong assumptions. An insert cannot run twice, and no SQL check is necessary. |
| A new enum `AuthFailureCause` in the exception | A new value of `ClientFaultCause`, or a boolean | `ClientFaultCause` lists what the client can retry. A boolean does not tell the application what to do. |
| Renew in the background, in a thread that an operation starts | A timer, or a renewal in the thread of the operation | No operation waits while the token is valid. No thread to manage, and no requests from an idle client. The cost: after an idle time longer than the token lifetime, one operation waits. |
| `ReentrantLock` in all new classes | `synchronized` | In Java 21 to 23, `synchronized` pins virtual threads to their carrier threads (4.1). |
| jdbc-v2 shares providers | One for each connection | One token request for a pool (6.2) |
| A pause of 1 s after each renewal | Block a rejected OAuth token | One temporary 401 would break a shared provider until all its connections are closed. |
| Never repeat a failed token request (4.2 sends a second one only with another token) | Send it again one time, or use the retries of the client | With a valid token, a failed renewal does not fail the operation. Without one, the operation fails, and applications need their own retry anyway. The retries of the client do not fit: they have no wait, and they mark the ClickHouse endpoint as failed. The cost: with no valid token, for example after an idle time, one short failure of the token endpoint fails an operation or a new connection. A retry can come later with no API change. |
| No OAuth library (Nimbus) | Add it | The exchange is not standard OAuth, and the other flow is one form request. Spring Security needs a specific Nimbus version: 6.5 and 7.2 use different major versions with different APIs. |
| Own JSON reader | Gson or Jackson | Both have `provided` scope, so they can be missing at run time. |
| No property with the class name of a provider | Add one | It lets a JDBC URL load a class, which is a known attack. |
| The flow name is `client_credentials` | Another name, for example `token_provided` | It is the standard name of the grant (RFC 6749), the value of `grant_type`, and the name in the documentation of each identity provider. |
| `Token` is a class | An interface | There is only one implementation, and `equals()` must be the same for all tokens. |

## 11. Open questions

1. #3145 says that a read is sent again one time after a rejected token. This design does not do that.
   The maintainers must agree before step 1.
2. What does a ClickHouse Cloud service answer to an expired JWT? The Cloud test of the C# client
   ([clickhouse-cs#756](https://github.com/ClickHouse/clickhouse-cs/pull/756)) gets error 516 with no
   `X-ClickHouse-Query-Id`, which 5.4 handles. Check it with this client before step 1.
3. How long is a Cloud OAuth access token valid: 1 hour or 24 hours? The behavior after that time is in
   section 7. The question is only if `oauth_access_token` is enough for a tool that has a connection pool
   and no code. Decide before step 4.
4. Tests with ClickHouse Cloud need secrets in CI.
5. Which ClickHouse servers accept the token of an external identity provider? `client_credentials` needs
   one. Check before step 5.
