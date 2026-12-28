# OAuth and JWT token refresh for client-v2 and jdbc-v2

Issue: [#3145](https://github.com/ClickHouse/clickhouse-java/issues/3145). Related draft: PR #3845.

## 1. Problem

`bearer_token` is a fixed string. A ClickHouse Cloud JWT expires after about 5 minutes, and then every
request fails. A Java application can call `client.updateBearerToken()`. A tool that has only a JDBC
URL and properties cannot do anything.

The client must get and renew the token itself. There are two flows:

```
token_exchange       OAuth access token ──POST tokenExchange──▶ ClickHouse JWT ──Bearer──▶ ClickHouse Cloud
client_credentials   client ID + secret ──POST token URL──────▶ access token ──Bearer──▶ ClickHouse
```

In `token_exchange`, each new JWT comes from the same OAuth token, never from the old JWT. The client
does not renew the OAuth token. When it expires, the application must supply another one (section 3.1,
`source`). A tool that has only JDBC properties must then connect with a new `oauth_access_token`.

Not in this work: the refresh token grant, and an interactive browser login.

## 2. Configuration

### 2.1 Java client

```java
// ClickHouse Cloud: OAuth token -> JWT
TokenProvider provider = TokenProviders.cloudExchange(
        "abc123.eu-west-1.aws.clickhouse.cloud", TokenProviders.fixedToken(oauthAccessToken));

// Own identity provider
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
provider.close();   // the client does not close it, so many clients can use one provider
```

A connector that has a string configuration calls the factory:

```java
if (config.containsKey("oauth_flow")) {
    builder.setTokenProvider(TokenProviders.fromProperties(config, serviceHost));
}
```

### 2.2 JDBC

```java
Properties info = new Properties();
info.setProperty("oauth_flow", "token_exchange");
info.setProperty("oauth_access_token", oauthAccessToken);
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

```java
info.put("token_provider", provider);       // an object, as for "ssl_context"
dataSource.setTokenProvider(provider);      // the same for DataSourceImpl
```

### 2.3 Properties

| Property | Flow | Default | Meaning |
|---|---|---|---|
| `oauth_flow` | | none, mandatory | `token_exchange` or `client_credentials` |
| `oauth_access_token` | exchange | none, mandatory | OAuth access token. Secret. |
| `oauth_token_exchange_url` | exchange | from the host (3.3) | Exchange endpoint. Mandatory for a host that is not ClickHouse Cloud. |
| `oauth_token_url` | credentials | none, mandatory | Token endpoint of the identity provider |
| `oauth_client_id`, `oauth_client_secret` | credentials | JDBC: `user`, `password` | The JDBC fallback applies only if both are missing. The second is a secret. |
| `oauth_scope` | credentials | not sent | Entra ID and Okta need it |
| `oauth_audience` | credentials | not sent | Auth0 needs it |
| `oauth_client_auth` | credentials | `basic` | `basic`: HTTP Basic. `post`: ID and secret in the form body. |
| `oauth_refresh_margin` | both | `30000` | Milliseconds. Renew the token this long before it expires. |
| `oauth_request_timeout` | both | `10000` | Milliseconds. Connect timeout, and also response timeout, of each token request (3.1). |

The factory methods also accept these client properties, for token requests: `trust_store`,
`key_store_type`, `key_store_password`, `sslrootcert`, `proxy_type`, `proxy_host`, `proxy_port`,
`proxy_user`, `proxy_password`. A provider does not see the configuration of the client, so Java code
sets them in both places. jdbc-v2 copies them.

## 3. New classes in client-v2

Public API, package `com.clickhouse.client.api.auth`:

| Class | Why it exists |
|---|---|
| `TokenProvider` | The client needs a token for each request, but must not know where the token comes from. Each flow, and the code of an application, is one implementation. |
| `Token` | The cache must know when to renew, so the value and its expiry stay together. `toString()` hides the value. |
| `TokenProviders` | The only public way to make the built-in providers. Their classes stay internal, so we can change them. |
| `OAuthProperties` | client-v2, jdbc-v2 and connectors use the same property names. |
| `TokenRequestException` | "No token" is not an error of ClickHouse: the client must not retry it or mark the endpoint as failed. It also says if the credentials were rejected. |

Internal, package `com.clickhouse.client.api.internal.oauth`:

| Class | Why it exists |
|---|---|
| `CachingTokenProvider` | The client calls `getToken()` before each request, so the token must be cached. Both flows need the same rules for renewal and threads. This base class has them one time. |
| `CloudExchangeTokenProvider` | A Cloud service needs a ClickHouse JWT, not the OAuth access token. This class exchanges one for the other. |
| `ClientCredentialsTokenProvider` | A job or a tool has no user who can log in. This class gets a token with a client ID and a secret. |
| `OAuthSettings` | A wrong configuration must fail when the provider is made, not at the first query. All rules for the properties are here. |
| `TokenHttpClient` | Token requests go to another host and carry secrets. They need stricter rules than requests to ClickHouse: no redirects, the certificate is always checked, no headers in logs. |
| `CloudOAuthEndpoints` | It finds the exchange URL from the host of the service, so users do not configure it. For an unknown host it gives no URL, so the OAuth token does not go to a wrong server. |
| `OAuthJsonReader` | Token responses are JSON, and client-v2 cannot be sure that a JSON library is there at run time (section 8). |
| `JwtUtils` | The exchange response has no expiry. It is only in the JWT. |

The last three come from PR #3845. `CloudOAuthEndpoints` is in `api.auth` there.

### 3.1 Public API

```java
/** Gives the bearer token for requests to ClickHouse. Implementations must be thread-safe. */
public interface TokenProvider extends AutoCloseable {

    /**
     * Returns a token that is valid now. The client calls this method before each HTTP attempt, so
     * an implementation must cache its token. The call can block while a new token is requested.
     *
     * @throws TokenRequestException if there is no valid token; the operation then fails with no retry
     *         (the client wraps any other RuntimeException in it)
     */
    Token getToken();

    /**
     * ClickHouse or a token endpoint refused this token. The next getToken() must not return it
     * again, if the implementation can get another one.
     */
    default void onTokenRejected(Token rejected) {
    }

    /** The code that made the provider closes it. Client.close() does not. */
    @Override
    default void close() {
    }
}

/** Refuses a blank value and control characters. toString() has no value. As in PR #3845. */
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
     * Exchanges the OAuth token of source for a JWT of one Cloud service. All endpoints of the
     * client must belong to that service. close() does not close source. options: the other keys of 2.3.
     */
    public static TokenProvider cloudExchange(String serviceHost, TokenProvider source);
    public static TokenProvider cloudExchange(String serviceHost, TokenProvider source, Map<String, String> options);

    /** The access token goes to ClickHouse as it is. */
    public static TokenProvider clientCredentials(String tokenUrl, String clientId, String clientSecret,
                                                  Map<String, String> options);

    /** Makes the provider that oauth_flow selects. Ignores keys that are not in 2.3, except oauth_* (3.5). */
    public static TokenProvider fromProperties(Map<String, String> properties, String serviceHost);
}

/** There is no valid token. The message never has a secret or a response body. */
public class TokenRequestException extends ClientException {
    public TokenRequestException(String message, Throwable cause, boolean credentialsRejected);
    public boolean isCredentialsRejected();     // false: network, timeout, other HTTP status, bad response
}
```

`source` is a `TokenProvider` so that an application can renew the OAuth token itself. A refresh token
provider can also come later with no API change.

`OAuthProperties` has a `String` constant for each key of 2.3, `PREFIX = "oauth_"`, and
`Set<String> TRANSPORT_KEYS` with the TLS and proxy keys. jdbc-v2 uses the same constants.

No factory method sends a request or calls `source`. The first `getToken()` does.

A renewal is not a part of the timeout of the operation. One token request takes at most about 20 s
(connect and response, with the default timeout). `client_credentials` sends one. `token_exchange` sends a
second one only if `source` has another token after a rejection (3.3), so its longest renewal takes about
40 s.

The first operation inside the margin makes the renewal and waits for it. An application that cannot wait
renews from its own timer, with a period shorter than the margin, and gives the client a provider that
never waits:

```java
TokenProvider cloud = TokenProviders.cloudExchange(serviceHost, source);
AtomicReference<Token> current = new AtomicReference<>(cloud.getToken());
timer.scheduleWithFixedDelay(() -> current.set(cloud.getToken()), 10, 10, TimeUnit.SECONDS);  // catch exceptions
builder.setTokenProvider(current::get);
```

This short form does not see a rejected token. A class that implements `TokenProvider` can pass
`onTokenRejected()` on to `cloud`.

### 3.2 `CachingTokenProvider`

One renewal at a time. While it runs, other threads use the current token if it is still valid. If not,
they wait, and all of them get the result, also a failure. A plain lock is not enough: after a failure,
each waiting thread would send its own request, one after the other.

```java
abstract class CachingTokenProvider implements TokenProvider {
    private static final long FAILURE_PAUSE_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final Duration refreshMargin;
    private volatile Token cached;              // written only under "this"
    private CompletableFuture<Token> renewal;   // guarded by "this"; not null while a request runs
    private long nextRequest = System.nanoTime();   // guarded by "this"; later than now after a failure

    /** Requests a new token. Never called by two threads at the same time. */
    protected abstract Token requestToken();

    @Override
    public final Token getToken() {
        Token token = cached;
        if (isFresh(token)) {
            return token;
        }
        CompletableFuture<Token> result;
        boolean owner = false;
        synchronized (this) {
            if (isFresh(cached)) {
                return cached;
            }
            if (isValid(cached) && (renewal != null || System.nanoTime() - nextRequest < 0)) {
                return cached;                  // another thread renews it, or a renewal failed just now
            }
            if (renewal == null) {
                renewal = new CompletableFuture<>();
                owner = true;
            }
            result = renewal;
        }
        if (owner) {
            renew(result);                      // in the thread of the caller, no background thread
        }
        try {
            return result.join();
        } catch (CompletionException e) {
            throw forCaller(e.getCause());      // a new TokenRequestException for each thread
        }
    }

    private void renew(CompletableFuture<Token> result) {
        Token fresh = null;
        Throwable failure = null;
        try {
            fresh = requestToken();
        } catch (Throwable e) {
            failure = e;
        }
        Token usable;
        synchronized (this) {
            if (fresh != null) {
                cached = fresh;
            } else {
                nextRequest = System.nanoTime() + FAILURE_PAUSE_NANOS;
            }
            usable = cached;                    // null if the old token was rejected during the request
            renewal = null;
        }
        if (failure == null) {
            result.complete(fresh);             // also if it is already inside the margin
        } else if (isValid(usable)) {
            LOG.warn("Token renewal failed ({}), using the current token until it expires",
                    failure.getClass().getSimpleName());
            result.complete(usable);
        } else {
            result.completeExceptionally(failure);
        }
    }

    @Override
    public final synchronized void onTokenRejected(Token rejected) {
        if (cached != null && cached.getValue().equals(rejected.getValue())) {
            cached = null;                      // a late rejection of an older token changes nothing
        }
    }

    private static boolean isValid(Token token) {
        return token != null && !token.isExpired(Instant.now());
    }

    private boolean isFresh(Token token) {
        return token != null && !token.isExpiringWithin(refreshMargin, Instant.now());
    }
}
```

- After a failed renewal, the provider sends no new request for 1 s if the current token is still valid.
  Without this pause, each operation inside the margin would send one, also when the endpoint answers 429.
  If there is no valid token, there is no pause: the next operation sends a request at once.
- `forCaller()` keeps `isCredentialsRejected()` of a `TokenRequestException`. It wraps any other
  exception, for example from an application `source`.
- The default margin (30 s) is longer than one request that times out (about 20 s). So, if the renewal
  starts at the start of the margin, such a request ends before the current token expires, and no other
  thread waits. If it starts later, or needs two slow requests, the other threads wait from the moment
  the token expires.
- If the margin is not shorter than the lifetime of a token, each operation requests a new token. The
  same happens if the local clock is fast by more than the lifetime minus the margin.
- `Instant.now()` is the local clock. If it is slow by more than the margin, some requests fail at each
  expiry. The user documentation must describe this point and the one before it.

### 3.3 `CloudExchangeTokenProvider`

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
    if (response.isUnauthorized()) {                                // 401 or 403
        source.onTokenRejected(oauthToken);
        Token other = source.getToken();
        if (!other.getValue().equals(oauthToken.getValue())) {      // always equal for fixedToken()
            response = http.postJson(exchangeUrl, other, requestBody);
            if (response.isUnauthorized()) {
                source.onTokenRejected(other);
            }
        }
    }
    response.requireOk(response.isUnauthorized());                  // throws if the status is not 200
    String jwt = response.requireString("token");
    return new Token(jwt, JwtUtils.extractExpiry(jwt));
}
```

`CloudOAuthEndpoints.resolveTokenExchangeUrl(host)` uses the first suffix that matches. The PR #3845
version knows only the first one.

| Host ends with | URL host |
|---|---|
| `.clickhouse.cloud` | `console-api-internal.clickhouse.cloud` |
| `.clickhouse-staging.com` | `console-api-internal.clickhouse-staging.com` |
| `.clickhouse-dev.com` | `console-api-internal.clickhouse-dev.com` |

For another host with no `oauth_token_exchange_url`, throw `ClientMisconfigurationException`.
`normalizeHostname()` (PR #3845) makes the host lower case and removes the last dot. It returns null for
a host with `/ : ? # @`, spaces or control characters: throw then. Add `"` and `\` to that list, so the
JSON body needs no escaping. The class uses `Token.containsControlChars()`, which is package-private. The
class is now in another package, so move this method to `ClientUtils`.

jdbc-v2 sends the host of the JDBC URL. If that is not the host of the service (own DNS name, reverse
proxy), use `cloudExchange(serviceHost, ...)` and the `token_provider` object. See question 3 in section 9.

### 3.4 `ClientCredentialsTokenProvider`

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
    // RFC 6749, 5.2: invalid_client can be a 400
    response.requireOk(response.isUnauthorized() || response.getStatus() == 400);
    response.requireBearerTokenType();          // any case
    String token = response.requireString("access_token");
    Instant expiresAt = response.getExpiresIn();    // a number or a string of digits; else null
    return new Token(token, expiresAt != null ? expiresAt : JwtUtils.extractExpiry(token));
}
```

With `oauth_client_auth=post`, `basicAuth` is null and `form` also has `client_id` and `client_secret`.

### 3.5 `OAuthSettings`

`static OAuthSettings parse(Map<String, String>)`. `cloudExchange()` and `clientCredentials()` first add
`oauth_flow` and their arguments to a copy of `options`, so there is one set of rules. It throws
`ClientMisconfigurationException` for:

- a missing or unknown `oauth_flow`;
- a missing mandatory property. Only `fromProperties()` checks `oauth_access_token`, because
  `cloudExchange()` has `source`;
- an unknown `oauth_*` key, or a key of the other flow, for example `oauth_scope` with `token_exchange`;
- an unknown `oauth_client_auth`, a negative margin, or a timeout that is not a positive number;
- a URL that is not HTTPS. HTTP is allowed only to `localhost`, `127.*` and `[::1]`, for tests.

The message has the property name, never the value.

`cloudExchange()` and `clientCredentials()` also refuse, before they add their arguments, an `options` map
that has `oauth_flow` or a key that an argument gives: `oauth_access_token` (it is `source`),
`oauth_token_url`, `oauth_client_id`, `oauth_client_secret`. `parse()` cannot see this after the merge.

### 3.6 `TokenHttpClient`

```java
final class TokenHttpClient implements AutoCloseable {
    TokenHttpClient(OAuthSettings settings);
    Response postJson(URI url, Token bearer, String json);
    Response postForm(URI url, Map<String, String> form, String authorization);     // skips null values
}
```

Start from `OAuthHttpClient` of PR #3845. It already has no redirects, no cookies, no automatic retry,
`Accept-Encoding: identity`, timeouts and a 1 MiB response limit. Changes:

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
- **Errors**: `TokenRequestException` with the HTTP status, the origin of the URL and a known OAuth error
  code: `Token endpoint https://login.example.com answered HTTP 401 (invalid_client)`.

### 3.7 `OAuthJsonReader` and `JwtUtils`

Use them from PR #3845. One change: `OAuthJsonReader` must refuse a duplicate top-level name.
`JwtUtils.extractExpiry()` reads `exp` and returns null if the token is not a JWT. It does not check the
signature: the server does.

## 4. Changes in client-v2

| Class | What it does today | Why it changes |
|---|---|---|
| `Client.Builder` | Makes the client | The application gives the provider here. It also refuses `oauth_*` strings, which the client would not use. |
| `CredentialsManager` | Checks that there is one authentication method. Keeps the user and password or the static token, which can change at run time. | It must refuse a provider together with another method. It does not keep the token of the provider. |
| `HttpAPIClientHelper` | Sends each HTTP request | Only this class sees each attempt. So it adds the token, and tells the provider if the server rejects it. |
| `ServerException` | Has the error code of the server | One rule must say which errors mean "credentials rejected". client-v2 and jdbc-v2 both use it. |
| `SslContextProvider` | Makes the `SSLContext` | Token requests must trust the JVM CAs and the configured CA together (3.6). |

### 4.1 `Client.Builder`

```java
/** Authenticates with tokens of this provider. The application closes the provider. */
public Builder setTokenProvider(TokenProvider tokenProvider)
```

- `setOption()` refuses a key that starts with `oauth_`, as it refuses `ssl_context` today. The message
  names `TokenProviders.fromProperties()`. If not, a connector that sets `oauth_flow` here would connect
  with its password when `ignore_unknown_config_key` is `true`.
- If there is a provider, `build()` refuses an endpoint that is not HTTPS, with the rule of 3.5.
- `build()` tells `CredentialsManager` that there is a provider (4.2), and gives the provider to
  `HttpAPIClientHelper` through the `Client` constructor.

### 4.2 `CredentialsManager`

The configuration of the client cannot combine a token provider with a password, an access token, SSL
authentication or an `Authorization` header. Without this check, a static token or header would silently
win over the provider, because `authorize()` (4.3) skips a request that already has the header. A password
would be silently ignored. A header in the settings of one operation is allowed, and it wins.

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

### 4.3 `HttpAPIClientHelper`

The token is added when a request is sent, in `doExecuteRequest()`. All three retry loops in `Client`
call it for each attempt, so each attempt has a valid token. Two other places do not work:

- The request settings: `Client` makes them one time for an operation, so a retry sends the old token.
- `createRequest()`: the request is not registered yet, so `cancelTransportRequest()` during a renewal
  would do nothing, and the query would run later.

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
        throw new TokenRequestException("TokenProvider failed: " + e.getClass().getSimpleName(), e, false);
    }
}

private void reportRejectedToken(Token token, Exception e) {
    if (token != null && e instanceof ServerException && ((ServerException) e).isAuthenticationError()) {
        tokenProvider.onTokenRejected(token);       // log a RuntimeException from here, do not throw it
    }
}
```

- `shouldRetry()`: return `false` for a `TokenRequestException`, before the other rules. Its cause can be
  a `ConnectException`, and the client would then retry and mark the ClickHouse endpoint as failed.
- `addHeaders()`: if `tokenProvider != null`, skip the block that adds the user, password or Basic header.
- `readError()`: replace the token in the server message.
  `Pattern.compile("(?i)(bearer\\s+)[^\\s\"',]+")`, replaced by `$1***`.
- Redirects need no code, only a test. For another scheme, host or port, HttpClient 5.6.4 refuses to
  follow 307 and 308 when the request has `Authorization`. It follows 301, 302 and 303 with a new `GET`
  that does not have the header. In both cases the other host does not get the token. (Such a `GET` can
  make a redirected insert look successful. The client does this today with any authentication, so it is
  not part of this work.)

### 4.4 `ServerException`

```java
/** The server, or a proxy before it, refused the credentials of the request. */
public boolean isAuthenticationError() {
    switch (code) {
        case 192: // UNKNOWN_USER
        case 193: // WRONG_PASSWORD
        case 194: // REQUIRED_PASSWORD
        case 516: // AUTHENTICATION_FAILED
        case 720: // USER_EXPIRED
            return true;
        case CODE_UNKNOWN: // the response has no ClickHouse error code
            return transportProtocolCode == 401 || transportProtocolCode == 403;
        default:
            return false;
    }
}
```

These errors are not retryable today, and this does not change. **The client never sends an operation
again after a rejected token**, read or insert. The operation fails with the error of the server, and the
next one gets a new token.

## 5. Changes in jdbc-v2

| Class | What it does today | Why it changes |
|---|---|---|
| `DriverProperties` | Lists the properties of the driver | The `oauth_*` keys must stay in the driver, because `Client.Builder` refuses them. Tools must see them in `getPropertyInfo()`. |
| `JdbcConfiguration` | Reads the URL and the properties, and separates driver and client properties | A tool gives only strings, often with a user and a password. This class decides which of them authenticate the connection. |
| `SharedTokenProviders` | New | Each connection has its own `Client`. Without this class, each connection of a pool would request its own token. |
| `ConnectionImpl` | Makes the `Client` of one connection | It gives the provider to the client, and closes its handle with the connection. Wrong credentials must fail when the connection opens. |
| `DataSourceImpl` | Makes connections from a URL and properties | An application with its own provider needs a setter for an object. |
| `ExceptionUtils` | Makes a `SQLException` with a SQLState | Pools and applications must see from the SQLState that the credentials were rejected. |

### 5.1 `DriverProperties` and `JdbcConfiguration`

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

### 5.2 `SharedTokenProviders`

jdbc-v2 makes one `Client` for each connection. Without sharing, a pool of 50 connections sends 50 token
requests every 5 minutes.

```java
/** One provider for all open connections with the same host and the same OAuth settings. */
final class SharedTokenProviders {
    // The key is the settings themselves: no hash of a secret, and no false match.
    private static final Map<Map.Entry<String, Map<String, String>>, Shared> SHARED = new HashMap<>();

    /** Returns a handle for one connection. The last close() closes the provider. */
    static TokenProvider acquire(String host, Map<String, String> properties) {
        Map.Entry<String, Map<String, String>> key = new SimpleImmutableEntry<>(host, new HashMap<>(properties));
        synchronized (SHARED) {
            Shared shared = SHARED.computeIfAbsent(key,
                    k -> new Shared(TokenProviders.fromProperties(properties, host)));  // sends no request
            shared.connections++;
            return new Handle(shared.provider, () -> {
                synchronized (SHARED) {
                    if (--shared.connections == 0) {
                        SHARED.remove(key);
                        shared.provider.close();
                    }
                }
            });
        }
    }

    /** A handle for a provider that the application made and closes. */
    static TokenProvider notOwned(TokenProvider provider) {
        return new Handle(provider, () -> { });
    }
}
```

`Handle` calls the provider for `getToken()` and `onTokenRejected()`. Its `close()` runs the action one
time, also if it is called again.

### 5.3 `ConnectionImpl`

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

### 5.4 `ExceptionUtils.toSqlState()`

| Exception | SQLState |
|---|---|
| `TokenRequestException`, `isCredentialsRejected()` is `true` | `28000` |
| `TokenRequestException`, `isCredentialsRejected()` is `false` | `08000` |
| `ServerException`, `isAuthenticationError()` is `true` | `28000` (today `22000`) |

- Put the `TokenRequestException` branch before the `ClientException` branch, its parent.
- The `catch` block of the `ConnectionImpl` constructor gives `08000` for every exception. It must call
  `toSqlState()` for a `TokenRequestException`.
- The last row also changes the SQLState for users with a password. It needs a release note.

An application that wants to run a statement again does it one time after `28000`.

## 6. Tests

Use WireMock for the token endpoint and for ClickHouse: the open-source server does not accept
`Authorization: Bearer`.

| Class | Cases |
|---|---|
| `CachingTokenProvider` | 20 threads and one request; 20 threads get one failure; failed renewal with a valid and with an expired token; after a failure, at most one request each second with a valid token, and no pause with no valid token; no wait while another thread renews a valid token; token already inside the margin; margin longer than the lifetime; no known expiry; rejection of the current and of an older token; rejection during a renewal |
| `CloudExchangeTokenProvider` | Body and headers; URL for each suffix; `evil.example/.clickhouse.cloud` refused; 401 with `fixedToken` (one request) and with a source that has a new token (two requests, both rejections reported); 200 with no `token` |
| `ClientCredentialsTokenProvider` | Basic encoding of `:`, `%` and `+`; `post`; `scope` and `audience` only if set; `expires_in` as a string; 400 is a rejection; 429 and 503 are not, and there is one request |
| `OAuthSettings` | Each rule of 3.5; HTTP to `localhost` accepted; no property value in a message |
| `OAuthJsonReader` | Duplicate top-level name refused |
| `TokenHttpClient` | Redirect; more than 1 MiB; timeout; proxy with a password; private CA as `sslrootcert` and as `trust_store`; public CA with a configured private CA; wrong certificate with `ssl_mode=trust` fails; no token or secret in logs at `TRACE` and in messages |
| `Client` | Query and both inserts after 516: one request each, and the next one has a new token; 401 with no code; 503 and retry with a new token; `getToken()` fails with a `ConnectException`: one call, no request to ClickHouse; cancel during a renewal; `Authorization` header of one operation; 302 and 307 to another port; each combination of 4.2 refused, `user` alone accepted; `updateBearerToken()` and `updateUserAndPassword()` throw; HTTP endpoint refused; `oauth_*` option refused; no user, password or Basic header in the request; token masked in a server message |
| jdbc-v2 | Two connections and one token request; map is empty after the last `close()` and after a failed open; a different secret gives a different provider; each row of 5.4; `user` and `password` as client ID and secret; `bearer_token` with `user` and `password`, and with `sslrootcert`; `getUserName()`; secret in the URL refused; string as `token_provider` refused; two token sources refused; `DataSourceImpl.setTokenProvider()`; provider of the application stays open |

## 7. Order of work

1. `TokenProvider`, `Token`, `TokenRequestException`, `TokenProviders.fixedToken()`, and section 4 without
   the `oauth_*` rule of 4.1. This alone lets an application use its own provider.
2. `OAuthProperties`, `OAuthSettings`, `TokenHttpClient`, `includeJvmTrust()`, and the classes from
   PR #3845: `OAuthJsonReader`, `JwtUtils`, `CloudOAuthEndpoints` (question 7 in section 9).
3. `CachingTokenProvider`, `CloudExchangeTokenProvider`, `cloudExchange()`, `fromProperties()`, and the
   `oauth_*` rule of 4.1.
4. jdbc-v2 (section 5) for `token_exchange`.
5. `ClientCredentialsTokenProvider` and `clientCredentials()`, with the JDBC properties and the `user` and
   `password` fallback. Before this step, `oauth_flow` accepts only `token_exchange`.
6. Tests with ClickHouse Cloud, and the user documentation.

Each PR updates `docs/features.md` and adds a `history/latest` record.

## 8. Decisions

| Decision | Alternative | Reason |
|---|---|---|
| A factory makes the provider. `Client.Builder` takes only the object. | The builder reads `oauth_*` strings | The configuration belongs to the provider. The client has no settings that it does not use. |
| Never send an operation again after a rejection | Send reads again | If only some operations recover, users make wrong assumptions. An insert cannot run twice, and no SQL check is necessary. |
| jdbc-v2 shares providers | One for each connection | One token request for a pool (5.2) |
| No timer | Renew in the background | No thread to manage. The cost: one operation waits for each renewal. An application can use its own timer (3.1). |
| A failed renewal causes only a pause of 1 s | Block a rejected OAuth token | One temporary 403 would break a shared provider until all its connections are closed. |
| Never repeat a failed token request (3.3 sends a second one only with another token) | Send it again one time, or use the retries of the client | With a valid token, a failed renewal does not fail the operation. Without one, the operation fails, and applications need their own retry anyway. The retries of the client do not fit: they have no wait, and they mark the ClickHouse endpoint as failed. The cost: with no valid token, for example after an idle time, one short failure of the token endpoint fails an operation or a new connection. A retry can come later with no API change. |
| No OAuth library (Nimbus) | Add it | The exchange is not standard OAuth, and the other flow is one form request. Spring Security needs a specific Nimbus version: 6.5 and 7.2 use different major versions with different APIs. |
| Own JSON reader | Gson or Jackson | Both have `provided` scope, so they can be missing at run time. |
| No property with the class name of a provider | Add one | It lets a JDBC URL load a class, which is a known attack. |

## 9. Open questions

1. #3145 says that a read is sent again one time after a rejected token. This design does not do that.
   The maintainers must agree before step 1.
2. What does ClickHouse Cloud answer to an expired JWT? Capture one real response before step 1, and
   check `isAuthenticationError()` against it.
3. Does the exchange accept the host name of a private endpoint, or only the public one of the service? If
   only the public one, JDBC needs one more property for it. Check before step 4.
4. How long is a Cloud OAuth access token valid: 1 hour or 24 hours? After that time, a connection pool that
   has only properties fails until someone changes `oauth_access_token`. Decide before step 4 if this is
   enough for JDBC.
5. Tests with ClickHouse Cloud need secrets in CI.
6. Which ClickHouse servers accept the token of an external identity provider? `client_credentials` needs
   one. Check before step 5.
7. What happens to draft PR #3845? This design takes classes from it, but both define `TokenProvider` in
   the same package with different methods. Agree before step 1.
