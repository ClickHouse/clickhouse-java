# OAuth and JWT token refresh in client-v2 and jdbc-v2: design

- Status: draft for review. Not approved.
- Date: 2026-12-24. Updated 2026-12-28 after the first review.
- Scope: `client-v2` and `jdbc-v2`. The legacy modules do not change.
- Issues: #3145 (refresh tokens for OAuth), #3512 (interactive login).
- Related work: draft PR #3845 (appendix B), clickhouse-odbc PR #756, clickhouse-connect
  `token_provider`.

## 1. Abstract

client-v2 and jdbc-v2 send a static bearer token, and only the application can renew it
(`updateBearerToken()`). A ClickHouse Cloud JWT expires after about 5 minutes. BI tools configure a
driver only with properties, connection pools hide the connections, and connectors (Kafka Sink)
keep a client open for days. Thus these connections fail when the token expires. The ODBC driver
and the Python client renew tokens now.

This design adds to client-v2 a token provider SPI and two default providers: the Cloud token
exchange and the OAuth client credentials grant. jdbc-v2 uses them through properties.

## 2. Components

| # | Component | Module | Purpose |
|---|---|---|---|
| 1 | `TokenProvider` SPI and `Token` | client-v2, public | Gives the client a token (section 4.1). |
| 2 | Cloud exchange provider | client-v2, public | Exchanges an OAuth access token for a ClickHouse JWT (request A). |
| 3 | Client credentials provider | client-v2, public | Gets a token from the IdP (request B), optionally followed by request A. |
| 4 | Provider registry | client-v2, internal | Shares one default provider among clients with the same configuration (section 4.3). |
| 5 | Token HTTP client | client-v2, internal | Sends requests A and B (section 3.4). |
| 6 | JSON reader and JWT `exp` helper | client-v2, internal | Read token responses and the JWT expiry (section 4.5). |
| 7 | Token handling in `Client` | client-v2 | Adds the token to request C and handles a rejection (sections 3.3, 4.4). |
| 8 | Property mapping | jdbc-v2 | Gives JDBC properties to `Client.Builder` (section 5). |
| 9 | Provider object and class | jdbc-v2 | Gives an application `TokenProvider` to the client (section 5). |
| 10 | Read classification and SQLState | jdbc-v2 | Marks statements that are safe to resend, and maps auth errors to `28000` (section 5). |

```
client-v2
  Client --- getToken() before each attempt --> TokenProvider (SPI)
    |                                          |-- application provider
    |                                          |-- Cloud exchange provider ------> request A
    |                                          '-- client credentials provider --> request B (+ A)
    '--- request C: Authorization: Bearer <token> ---> ClickHouse
  Registry: one shared default provider for each configuration

jdbc-v2 (a consumer of client-v2)
  string properties -> Client.Builder -> default provider from the registry
  provider object   -> Client.Builder -> given to the client as it is
```

Names follow PR #3845 where it has them. Names are a builder's call. The rules are the requirement.

## 3. Requests

### 3.1 Request A: Cloud token exchange

```
POST https://console-api-internal.clickhouse.cloud/.api/auth/tokenExchange
Authorization: Bearer <OAuth access token>
Content-Type: application/json; charset=utf-8
Accept: application/json

{"hostname": "<service host name>"}
```

- This is not standard OAuth. The driver uses the endpoint as it is (C1).
- Host: from the parsed endpoint URI, without a trailing dot, in lower case, escaped in the JSON
  body. A JWT is for one service, so each endpoint host gets its own exchange provider.
- URL: `oauth_token_exchange_url`, else the URL above for a host that ends with `.clickhouse.cloud`
  and is longer than it. Else `Client.Builder.build()` throws `ClientMisconfigurationException`.
- Success: HTTP 200 only, a body of at most 1 MiB, a JSON object with a non-empty string `token`
  without control characters. The JWT is valid for about 5 minutes. A call can be slow, because
  the endpoint can wait for an idle service to start.
- Errors give the HTTP status, and the JSON `error` member only if it is a known RFC 6749 or 6750
  code. For 401 and 403, a hint: OAuth apps must be enabled for the organization, and the token
  must be for this service.
- On 401 or 403, the provider gets a new OAuth token one time, if its source can, and sends request
  A again. A static OAuth token cannot renew, so the error tells the caller to use
  `updateOAuthAccessToken()`.
- A JWT from the customer's IdP (the Cloud "JWT authentication" function) goes to ClickHouse
  without request A. The configuration turns the exchange on. The driver does not guess it.

### 3.2 Request B: client credentials grant (R1)

```
POST <oauth_token_url>
Content-Type: application/x-www-form-urlencoded
Authorization: Basic base64(urlencode(client_id) ":" urlencode(client_secret))

grant_type=client_credentials&scope=<oauth_scope>&audience=<oauth_audience>
```

- `oauth_flow=client_credentials` selects this flow (D2). `oauth_token_url` is mandatory. OIDC
  discovery can come later.
- Client authentication: `basic` (default, RFC 6749 section 2.3.1) or `post` (in the form body).
- `scope` and `audience` are sent only if set. Some IdPs need them: Entra ID needs
  `scope=<application ID URI>/.default`, Okta custom authorization servers need a custom scope, and
  Auth0 needs `audience`. clickhouse-client has the same two options (`--oauth-scope`,
  `--oauth-audience`) for its device code login.
- After HTTP 429 or 503, one more request. It waits for `Retry-After` if that is shorter than the
  timeout, else for 1 s.
- Success: `access_token` (mandatory), `token_type` `Bearer` (any case), and `expires_in`
  (optional, a number or a string of digits).
- With `oauth_token_exchange=true`, the token then goes to request A.

### 3.3 Request C: requests to ClickHouse

- The client adds `Authorization: Bearer <token>` when it builds each request, not through the
  request settings map, so metrics and span recorders do not see it. It sends no
  `X-ClickHouse-User`, `X-ClickHouse-Key` or Basic header.
- An `Authorization` header that the caller sets for one operation keeps priority.
- HTTPS only (HTTP only to loopback, for tests). No redirect to another host or port with the token.
- Rejection: `X-ClickHouse-Exception-Code` 516 (`AUTHENTICATION_FAILED`) or 192, 193, 194, 720 (as
  in ODBC), or HTTP 401 or 403 with no code (for example, from a proxy). The open-source server
  sends HTTP 403 with 516. A malformed JWT gives 36. Not verified: the Cloud response for an
  expired exchanged JWT.
- The server sets `X-ClickHouse-Query-Id` only after authentication. A rejected response with this
  header means that the query started and can have changed data (clickhouse-connect issue #1239).

### 3.4 Token HTTP client (requests A and B)

A separate instance, because the ClickHouse client has TLS settings for ClickHouse only. The
library is a builder's call (PR #3845 uses Apache HttpClient 5, which client-v2 has). Rules:

- HTTPS only (HTTP only to loopback, for tests). Always verify the host name and the certificate.
  Never use `ssl_mode=trust`, the custom `SSLContext` or the client certificate. Trust store: D12.
- No redirects, no cookies, no automatic retries (section 3.2 has the only retry). No wire, header
  or body logs (D10). Response limit: 1 MiB.
- Timeout: `oauth_request_timeout`, default 30 s of inactivity, enough for an idle Cloud service to
  start. Proxy: the HTTP proxy of the client.
- The provider makes the instance when it first needs it, and closes it in `close()`.

## 4. client-v2

### 4.1 TokenProvider SPI

- A dedicated interface, not `Supplier<String>`, so that it can get more methods later:
  `getToken()`, `onAuthError(error, rejectedToken)` and `close()`, as in PR #3845.
- `Token` holds the value and, if known, the expiry. It refuses a blank value or control
  characters. `toString()` and messages do not show the value.
- The client calls `getToken()` before each request attempt, also before each retry.
- An application provider must be thread-safe and caches its own token. To share a token, the
  application gives the same provider object to many clients.

### 4.2 Default providers and their cache

Each default provider caches its own token. No cache library is needed: one reference and one lock
for each provider.

- A token is valid if its expiry is not known, or if `now < expiresAt - margin`
  (`oauth_refresh_margin`, default 30 s).
- If the response gives no expiry, the provider reads `exp` from the JWT payload (base64url, then
  the reader of section 4.5). A failure means that the expiry is not known. It is only a hint (C7).
- A fresh token that is already inside the margin is used one time, not fetched again in a loop.
- Single flight: one refresh at a time. Other threads wait, at most for the request timeout.
- After a rejection, the provider replaces the token only if it is still the rejected one. A late
  refresh cannot remove a newer token.
- If a refresh fails, the provider uses the cached token if it has not expired (as PR #3845 does).
  Else the error goes to the caller. No failure is cached.
- The Cloud exchange provider caches the OAuth token and the JWT separately.
- Background refresh: D14.

### 4.3 Registry

For string configuration, one default provider serves all clients with the same configuration (C3).

- Key: the mode, the URLs, the host, the client ID, the scope, the audience, and a SHA-256 hash of
  the secret or the OAuth access token.
- A provider closes with the last client that uses it. The registry does not grow without limit.
- Application provider objects are not in the registry.
- `updateOAuthAccessToken()` moves only the calling client to the provider for its new key.

### 4.4 Rejected token

The transport reads `X-ClickHouse-Query-Id` from the response headers only.
`ServerException.getQueryId()` cannot tell, because it falls back to the request query ID.

| Condition | Action |
|---|---|
| The response has `X-ClickHouse-Query-Id` | Keep the token. Throw the error. |
| No query ID, the operation is safe to resend, the body can be sent again, first auth retry | Call `onAuthError()`. Send the request again one time with the new token, to the same endpoint. |
| No query ID, a write or an unknown operation | Call `onAuthError()`, so that the next request gets a new token. Throw the error. |
| HTTP 401 or 403 with no exception code | Call `onAuthError()`. Throw the error. Do not resend (as ODBC). |
| A second rejection | Throw the error. |

- The table applies to the three retry loops of `Client`: `insert(List)`,
  `insert(..., DataStreamWriter)` and `queryInternal()`.
- The auth retry does not use the `client_retry_on_failures` budget, and it stays on the same
  endpoint. The general retry policy does not change.
- An insert is never sent again after a rejection (C2). An I/O error on a streamed insert goes to
  the general retry, with the same token.
- The client masks the value after `Bearer ` in error text.
- Safe to resend (D8, option (a)): a per-operation flag, for example
  `QuerySettings.setIdempotent(boolean)`, default `false`. Internal reads (`ping()`,
  `loadServerInfo()`, `getTableSchema()`) set it. client-v2 does not parse SQL (#3455).
- The documentation must warn: a read with side effects can run two times if a proxy removes
  `X-ClickHouse-Query-Id`.

### 4.5 JSON reader and JWT expiry

An internal reader with no dependency, based on `OAuthJsonReader` in PR #3845. It parses one RFC
8259 object and returns its top-level scalar members. It skips nested values without recursion
(depth limit 64). It refuses a non-object, bad escapes, control characters in strings and trailing
data. Its messages never contain the input.

Two changes to it:

- Refuse a top-level name that occurs two times. Today the last one wins, so two `token` members
  pass.
- Accept `expires_in` as a string of digits (some IdPs send one; not verified).

The body of request A is written with an escape function, not by joining raw strings.

### 4.6 Configuration

| Property | Secret | ODBC name | Meaning |
|---|---|---|---|
| `bearer_token` | yes | `AccessToken` | Exists now. Static token. No change. |
| `oauth_access_token` | yes | `OAuthAccessToken` | Cloud OAuth access token. Always goes to request A. |
| `oauth_token_exchange_url` | no | `OAuthTokenExchangeUrl` | URL of request A. Default: from the host. |
| `oauth_token_exchange` | no | - | Send a provider or request B token to request A. Default `false`. |
| `oauth_flow` | no | - | Flow that the driver runs: `client_credentials` (later `refresh_token`, `device_code`). |
| `oauth_client_id` | no | `OAuthClientId` (planned) | Client ID. JDBC fallback: `user` (section 5). |
| `oauth_client_secret` | yes | `OAuthClientSecret` (planned) | Client secret. JDBC fallback: `password` (section 5). |
| `oauth_token_url` | no | `OAuthTokenUrl` (planned) | IdP token URL of request B. |
| `oauth_scope` | no | - | Scope for request B. Entra ID and Okta need one. |
| `oauth_audience` | no | - | Audience for request B. Auth0 needs it. |
| `oauth_client_auth` | no | - | `basic` (default) or `post`. |
| `oauth_request_timeout` | no | (`Timeout`) | Inactivity timeout of requests A and B, in ms. Default 30000. |
| `oauth_refresh_margin` | no | - | Renewal margin before expiry, in ms. Default 30000. |
| `token_provider` | - | - | `TokenProvider` object. Builder method or JDBC `Properties`. |

- Builder methods: `setTokenProvider(TokenProvider)`, `setOAuthAccessToken(String)`,
  `useOAuthTokenExchange(boolean)`, `setOAuthTokenExchangeUrl(String)` and
  `useOAuthClientCredentials(clientId, clientSecret, tokenUrl)`.
- Runtime method: `Client.updateOAuthAccessToken(String)` gives the client a new OAuth token for
  request A (section 4.3).
- One token mode for each client, as `CredentialsManager` permits one auth method now. Two modes, or
  a part of the client credentials, cause `ClientMisconfigurationException` at build time.
- Secret properties go into `ClientConfigProperties.SENSITIVE`.
- Compatibility: additions only. `bearer_token` and `access_token` keep their behavior. If section
  3.3 also applies to `bearer_token`, a custom recorder does not see `Authorization` in the request
  settings.

## 5. jdbc-v2

jdbc-v2 is a consumer of client-v2. It does not implement token flows. It makes one `Client` for
each connection.

| Property | Secret | Meaning |
|---|---|---|
| The properties of section 4.6 | as there | Given to `Client.Builder`. |
| `jdbc_token_provider_class` | no | Class name of a `TokenProvider`. |
| `jdbc_token_provider.<name>` | no | Provider configuration. No secrets, because the URL can contain it. |

- String properties go to `Client.Builder`, which takes a default provider from the registry. Thus
  connections with the same configuration share it.
- `oauth_access_token` and `oauth_client_secret` are refused in the URL, with an `SQLException`
  that names the property but not the value.
- `user` and `password` (R3): with a token mode, jdbc-v2 removes them from the client configuration
  and logs one INFO line without values.
- Exception (D4, decided): with `oauth_flow=client_credentials`, `oauth_client_id` and
  `oauth_client_secret` have priority. Else jdbc-v2 uses `user` and `password`, as Databricks JDBC
  and mssql-jdbc do. A BI tool keeps the secret in its stored user ID and password.
- Provider object (R4): `DataSourceImpl.setTokenProvider(TokenProvider)`, or a `TokenProvider` in
  `Properties` under `token_provider` (an object only, as for `ssl_context`). It goes to the client
  as it is, and it stays in the caller's `Properties`.
- Provider class (C6): `ConnectionImpl.instantiateUserClass` loads `jdbc_token_provider_class`
  without initialization and checks its type before the constructor (the safe pattern of
  GHSA-v7wg-cpwc-24m4). The `jdbc_token_provider.` properties go to a `Map<String, String>`
  constructor, else the constructor with no arguments is used. There is one shared instance for
  each class, class loader and set of properties.
- Read classification (D8): jdbc-v2 sets the flag of section 4.4 only for one parsed statement of
  type `SELECT` (also with `WITH`), `SHOW`, `DESCRIBE`, `EXISTS` or `EXPLAIN`, without
  `INTO OUTFILE`.
- SQLState `28000` (today `22000`) for an auth rejection with an exception code, and for a failure
  of request A or B.
- Compatibility (release note): a token mode with `user` and `password` works instead of failing.
  Auth errors change from SQLState `22000` to `28000`.

## 6. Decisions

### 6.1 Approach

client-v2 has the token flows, and jdbc-v2 and connectors use them. Tools need only properties,
Kafka Sink gets the same code, and one place has the security rules (R1 to R6). Rejected options:

- A callback only (as in clickhouse-go). Tools without code cannot use it, and the application must
  run request A. It does not satisfy R1, R2 and R5.
- An OAuth library (section 6.2).
- A separate module. The administrator of a tool must then add a jar, against R1 and R2.

### 6.2 No new dependency (decided 2026-12-24)

The token code uses its own JSON reader (section 4.5) and an HTTP client that client-v2 has
(section 3.4).

It does not use Nimbus (`oauth2-oidc-sdk`, `nimbus-jose-jwt`). The main reason is version
conflicts with Spring Security:

- Each Spring Security line pins one Nimbus line. 6.5.11 uses `oauth2-oidc-sdk` 9.43.6 and
  `nimbus-jose-jwt` 9.37.4, and 7.2.1 uses 11.38.2 and 10.9.1. Spring Boot 3.5.16 and 4.2.1 do not
  manage these versions, so Maven or Gradle selects one version for the application and the driver.
- The APIs of 9.x and 11.x are different. Thus the driver or Spring Security runs on a version that
  it was not built for, also when the application uses no token mode.
- Relocation makes the thin client-v2 jar grow from about 355 KB to about 2.3 MB. An optional
  dependency makes the user add a library (an anti-goal, appendix A).

Other reasons: the SDK adds 7 jars (about 1.9 MB) and json-smart, which has had several DoS CVEs
since 2021. Request A is not standard OAuth, so the SDK saves little code. Snowflake JDBC,
Databricks JDBC and msal4j send their token requests with their own code.

It does not use Gson. Jackson and Gson have `provided` scope, so client-v2 has no JSON library at
run time for certain. A relocated Gson in the `all` jars brings back #3571 for
`GsonJsonParserFactory`.

## 7. Open decisions

| ID | Question | Recommendation |
|---|---|---|
| D1 | Order of work. The meeting accepted provider API, exchange, client credentials. The project proposal puts client credentials first. | Provider API and exchange first, if the date for R1 permits. |
| D2 | Property names. | The ODBC names where they exist, plus `oauth_flow`. |
| D3 | For the BI tool: a token from the customer's IdP, or a ClickHouse token endpoint? | The customer's IdP first (`oauth_token_exchange=false`). |
| D4 | `user` and `password` as client ID and secret in client credentials mode. | Decided 2026-12-24: yes, as a fallback (section 5). |
| D5 | HTTPS also for the static `bearer_token`? | No. Log a warning for HTTP to a host that is not loopback. |
| D6 | Which mode does Kafka Sink need? | Confirm before PR 6. |
| D7 | Lifetime of the Cloud OAuth access token: 1 hour or 24 hours? | Ask the Cloud team. With 1 hour, R7 is more important. |
| D8 | How does client-v2 know that a resend is safe? (a) A per-operation flag. (b) A fail-closed SQL classifier, as in clickhouse-connect and ODBC. (c) Both. | (a) now. (b) can come later with no break. |
| D9 | Does client-v2 also ignore `user` and `password` with a token mode? | Ignore only an empty password. Keep the error for a non-empty one. |
| D10 | The Apache header logger writes `Authorization` at DEBUG (`docs/features.md`). With token modes, each request has a JWT. | Stop or mask these logs in a PR before the token modes. |
| D11 | Real Cloud tests need secrets and a workflow change. | Ask for approval now. Use WireMock until then. |
| D12 | Trust store for requests A and B. | The JVM default for A. For B, also `trust_store` and `sslrootcert` of the client, never `ssl_mode=trust`. |
| D13 | New dependencies. | Decided 2026-12-24: none (section 6.2). |
| D14 | Background refresh. The requirements want it on by default every 5 minutes, and an opt-in exchange refresh with a 1-hour default. PR #3845 has it off by default. What does 1 hour mean for a 5-minute JWT? | Renew on demand at the margin. Keep background refresh opt-in until this is clear. |
| D15 | Use PR #3845 as the base, split into the PRs of section 8? | Yes. Appendix B lists the changes. |

## 8. Delivery plan

Each PR ships its documentation (`docs/authentication.md`, `docs/integration-client.md`,
`docs/integration-jdbc.md`), its `docs/features.md` change and `history/latest/<issue>.md`.

| PR | Content | Component | Module |
|---|---|---|---|
| 1 | JSON reader and JWT `exp` helper (internal). | 6 | client-v2 |
| 2 | `TokenProvider` SPI and `Token`. | 1 | client-v2 |
| 3 | Wiring: `setTokenProvider`, mode rules, token added at send time. | 7 | client-v2 |
| 4 | Rejection handling (section 4.4), the D8 flag, masking. | 7 | client-v2 |
| 5 | Token HTTP client (section 3.4). | 5 | client-v2 |
| 6 | Cloud exchange provider and `updateOAuthAccessToken` (R5, R6). | 2 | client-v2 |
| 7 | Registry of default providers (C3). | 4 | client-v2 |
| 8 | JDBC properties, URL refusal, `user` and `password` (R2, R3). | 8 | jdbc-v2 |
| 9 | JDBC read classification. | 10 | jdbc-v2 |
| 10 | JDBC provider object and class (R4). | 9 | jdbc-v2 |
| 11 | Client credentials provider (R1). | 3 | client-v2 |
| 12 | SQLState `28000`. | 10 | jdbc-v2 |
| 13 | Cloud CI tests (D11), partner and public documentation. | - | all |

- PRs 1 to 5 come first. D1 sets the order after them. The registry (PR 7) comes after the first
  default provider (PR 6 or PR 11) and before PR 8.
- PR #3845 has most of PRs 1 to 6, part of PR 10, PR 12, and the refresh token grant of R7, in one
  PR of about 2,200 lines of main code and 1,500 lines of tests. AGENTS.md asks to split a change
  of 800 lines or more (D15).
- PRs 2, 3, 4, 6, 8, 10 and 11 change public API or configuration. They need an approved issue
  first (C10).
- Later: a refresh token provider (R7, PR #3845 has one), device code or browser login (R8, PKCE
  needs only the JDK), and a pool example (R9). Signed JWTs (`private_key_jwt`, DPoP) need a new
  decision, because `nimbus-jose-jwt` has the same Spring conflict.

## 9. Tests

- Unit, client-v2:
  - JWT `exp`: valid, missing, string, fractional, negative, too large, 2 parts, bad base64, bad
    JSON, deep nesting.
  - JSON reader: duplicate names, trailing data, top-level array, deep nesting, no input in
    messages, `expires_in` as a number and as a string.
  - Requests A and B: escapes in the body of A, Basic header encoding (a secret with `:`, `%`,
    `+`), host parsing (`attacker.example/.clickhouse.cloud` fails).
  - Cache: renewal at the margin, unknown expiry, single flight, replace only the rejected token,
    no cached failure.
  - Registry: same configuration, different secret, close with the last client,
    `updateOAuthAccessToken()` moves only one client.
  - No secret in `toString()`, messages or logs. Extend
    `HttpAPIClientHelperTest.testNoWireOrSensitiveLoggingAtTrace`.
- WireMock, client-v2:
  - Request A: headers, body, non-200, no `token`, more than 1 MiB, redirect, HTTP to a host that
    is not loopback.
  - Request B: `basic`, `post`, `scope`, `audience`, errors, 429.
  - The table of section 4.4: a read with and without the query ID, a write, 401 without a code, a
    second rejection, a streamed body.
  - Renewal with a short `exp`.
- jdbc-v2: read classification with negative cases (`INSERT ... SELECT`, two statements,
  `INTO OUTFILE`, parse error); `user` and `password` ignored; secrets refused in the URL; two
  connections share one exchange; `DataSourceImpl` keeps the provider; the class property loads
  only a `TokenProvider`.
- Cloud: the open-source server does not accept `Bearer` over HTTP. Real tests need a Cloud
  service, CI secrets and a workflow change (D11).

## 10. Summary

- client-v2 gets a `TokenProvider` SPI, default providers for requests A and B that cache their
  token and renew it 30 s before it expires, and a registry that shares them.
- After a rejected token, the client sends a read again one time only if the query did not start.
  It never sends a write again.
- jdbc-v2 maps properties to a default provider, or it gives the application's provider to the
  client.
- The token code adds no dependency.

## Appendix A. Requirements and constraints

| ID | Outcome | Phase |
|---|---|---|
| R1 | A BI tool that stores only properties and a user ID and password connects with an IdP client ID and secret (client credentials grant), and stays connected after the token expires. | First |
| R2 | All configuration is possible with JDBC properties. | First |
| R3 | With token authentication, `user` and `password` are ignored. | First |
| R4 | An application gives a provider one time. It does not call `updateBearerToken()`. | First |
| R5 | A Cloud connection works after the 5-minute JWT expires, with no failed query. | Next |
| R6 | Connectors on the Java client (Kafka Sink) get the same renewal. | Next |
| R7 | The driver uses an IdP refresh token. | Later |
| R8 | Interactive login (#3512). | Later |
| R9 | A Spring example and pool integration. | Later |

Renewal rules from the project requirements: renew a token that is requested less than 30 s before
it expires (configurable). Read the expiry from the token if none is configured, without JWT
validation (C7). With a provider, refresh in the background every 5 minutes by default (the user
can turn it off or change it). The exchange refresh is opt-in, with a 1-hour default interval
(D14).

| ID | Constraint |
|---|---|
| C1 | Use the Cloud exchange endpoint as it is. |
| C2 | Never send a write two times, also after a rejected token. |
| C3 | Connections in one process share the refresh. One refresh serves all. |
| C4 | Property names match ODBC and Python where possible. |
| C5 | The same security level as ODBC: tokens only over HTTPS, never in logs or errors. |
| C6 | A class named in a JDBC property cannot load arbitrary code (GHSA-v7wg-cpwc-24m4). |
| C7 | The client does not validate the JWT. |
| C8 | Each item ships with its documentation and tests. |
| C9 | Java 8 is the minimum. `java.net.http` is not available. |
| C10 | AGENTS.md: one logical change for each PR, split at 800 lines, approval before a change to public API or configuration and to `.github/workflows/**`. |

Non-goals: R7 to R9 (later work, section 8), JWT validation, the legacy modules, and a change to
`client_retry_on_failures`.

Anti-goals. The work fails if one of these occurs:

- The driver sends a write two times.
- A token or a secret appears in a log, an exception message, or a URL.
- A configuration that works today stops working without a release note.
- The driver accepts a certificate that it cannot verify for a token endpoint.
- Two connections with different credentials share one token.
- An application must add a JSON or OAuth library to use the feature.

## Appendix B. Draft PR #3845 and this design

PR #3845 (commit `cbe79fe08`) has these parts, and this design keeps them: `OAuthJsonReader`,
`JwtUtils.extractExpiry`, `OAuthHttpClient` (a separate client, no redirects, a 1 MiB limit, no
wire logs, only known OAuth error codes and the URL origin in messages, a 30 s timeout), `Token`,
`CloudOAuthEndpoints` (host normalization, a default URL for production only), `TokenProvider`,
`TokenProviderFactory`, and `token_provider` as a JDBC object property. The provider caches its
own token, the client asks it before each attempt, and `onAuthError()` gives the new token after a
rejection. The renewal margin is configurable (default 30 s). A still valid token is used when a
refresh fails. jdbc-v2 maps 516, 192, 193, 194 and 720 to SQLState `28000`.

These parts are different:

| Item | PR #3845 | This design |
|---|---|---|
| Grants | Refresh token, Cloud exchange, or both | Client credentials first (R1), refresh token later (R7) |
| JDBC configuration | `token_provider` object only | Also string properties (R2, section 5) |
| `user` and `password` with a provider | `ClientMisconfigurationException` if a password (also an empty one) is set, also in JDBC | Ignored in JDBC (R3). D9 for client-v2. |
| Resend after a rejection | All three loops, also both insert loops, resend one time. No check of `X-ClickHouse-Query-Id`. | Reads only, and only with no query ID. Never a write (C2). |
| Retry budget | The resend counts toward `retry` | Separate |
| Rejection codes | 516, HTTP 401, 403 | Also 192, 193, 194, 720. A 401 or 403 without a code is not resent. |
| Token location | Request settings map (`Authorization`) | Added at send time, so recorders do not see it |
| Sharing | One provider object in many clients | Also a registry for string configuration (C3) |
| Exchange host | One `serviceHostname` for each provider | One exchange provider for each endpoint host |
| Proxy for token requests | Not used | The proxy of the client |
| Header logs of token requests | Same connection factory as the ClickHouse client (D10) | No header logs |
| JSON reader | Duplicate names: the last wins. `expires_in`: a number only. | Refuse duplicates. Also accept a string of digits. |
| Background refresh | Optional, off by default | D14 |

## Appendix C. References

- This repository: issues #3145, #3512, #3455 (no SQL parsing for retries), #3571 (Gson
  relocation); draft PR #3845; `docs/authentication.md`; `docs/features.md`.
- clickhouse-odbc: PR #756 (`OAuthAccessToken`, `OAuthTokenExchangeUrl`).
- clickhouse-connect: PR #775 (`token_provider`), issue #1239 and PR #1240 (no write replay),
  PR #1451 (Cloud JWT tests).
- ClickHouse: `src/Client/JWTProvider.cpp`, `src/Client/CloudJWTProvider.cpp`,
  `src/Server/HTTPHandler.cpp` (query ID header after authentication).
- Other drivers: snowflake-jdbc `oauth_client_credentials`; databricks-jdbc (`user` and `password`
  fallback, issue #1132); mssql-jdbc `accessTokenCallback`; pgjdbc GHSA-v7wg-cpwc-24m4.
- IdP documentation for the client credentials grant: Microsoft identity platform, Okta, Auth0.
- Maven Central POMs: `spring-security-oauth2-client` and `spring-security-oauth2-jose` 6.5.11 and
  7.2.1; `spring-boot-dependencies` 3.5.16 and 4.2.1.
