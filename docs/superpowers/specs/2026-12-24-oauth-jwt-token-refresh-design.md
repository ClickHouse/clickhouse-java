# OAuth and JWT token refresh in client-v2 and jdbc-v2: design

- Status: draft for review. Not approved.
- Date: 2026-12-24.
- Scope: `client-v2` and `jdbc-v2`. The legacy modules do not change.
- Issues: #3145 (refresh tokens for OAuth), #3512 (interactive login).
- Related work: draft PR #3845 (an implementation, see section 13), clickhouse-odbc PR #756 (Cloud
  token exchange), clickhouse-connect `token_provider`.

## 1. Summary

- client-v2 gets a token provider SPI and a token cache. Before each request attempt, the client
  gets a token from the cache. The cache gets a new token when the cached token expires in less
  than 30 seconds.
- For ClickHouse Cloud, the driver sends the OAuth access token to the Cloud token exchange
  endpoint. The endpoint returns a ClickHouse JWT that is valid for about 5 minutes. The driver
  renews the JWT before it expires.
- For a client ID and secret from an identity provider (IdP), the driver runs the OAuth client
  credentials grant.
- When the server rejects a token, the client removes the token from the cache. The client sends
  the request again one time only if the request is a read and the query did not start. The client
  never sends a write again.
- jdbc-v2 maps string connection properties to these parts. Connections with the same credentials
  share one token cache in the JVM.
- The token code uses no OAuth library and no JSON library. It uses Apache HttpClient 5, which
  client-v2 has now, and a small JSON reader of its own (section 7.9).

## 2. Problem

- BI and GUI tools (for example, Tableau) connect only with a JDBC URL and properties. They cannot
  run code to renew a token.
- A ClickHouse Cloud JWT is valid for about 5 minutes. A connection with a static `bearer_token`
  fails after that time. Today only an application that calls `updateBearerToken()` on a timer can
  keep a connection open.
- JDBC has no standard way to change the token of an open connection. Connection pools hide the
  connection objects from the application.
- Connectors on the Java client (Kafka Sink) keep a client open for days.
- The ODBC driver and the Python client support this now. The Java drivers must use the same
  behavior and the same names where possible.

## 3. Background

### 3.1 ClickHouse Cloud uses two tokens

This flow is not standard OAuth.

1. The application gets an OAuth access token for ClickHouse Cloud. Its lifetime is open (D7).
2. The driver exchanges this token for a ClickHouse JWT:

   ```
   POST https://console-api-internal.clickhouse.cloud/.api/auth/tokenExchange
   Authorization: Bearer <OAuth access token>
   Content-Type: application/json; charset=utf-8
   Accept: application/json

   {"hostname": "<service host name>"}
   ```

   Only HTTP 200 is a success. The string member `token` of the JSON body is the JWT. The JWT is
   valid for about 5 minutes. The endpoint can wait for an idle service to start, so a call can
   take a long time.
3. The driver sends `Authorization: Bearer <JWT>` on each request to the service.

The driver uses this endpoint as it is (C1). The default URL applies to hosts that end with
`.clickhouse.cloud`. For other environments, the user sets the URL.

### 3.2 Tokens from the customer's IdP do not use the exchange

A JWT from the customer's IdP (for example, Entra ID or Okta) goes to the service as it is. This is
the Cloud "JWT authentication" function. Thus the configuration turns the exchange on. The driver
does not decide it from the token.

### 3.3 How the server rejects a token

- The server sends `X-ClickHouse-Exception-Code`. The usual code is 516 (`AUTHENTICATION_FAILED`).
  ODBC also uses 192, 193, 194 and 720.
- The open-source server sends HTTP 403 with code 516. A malformed JWT gives code 36, not 516.
- The server sets the response header `X-ClickHouse-Query-Id` only after authentication. If the
  response has this header, the query started and can have changed data (clickhouse-connect issue
  #1239).
- Not verified: the response of Cloud for an expired exchanged JWT. The Cloud tests must confirm
  it.

### 3.4 Current code

- `CredentialsManager` permits one auth method: user and password, access token, SSL
  authentication, or a custom `Authorization` header.
- `Client` has three retry loops: `insert(List)`, `insert(..., DataStreamWriter)`, and
  `queryInternal()`. No loop handles auth error codes.
- `ServerException.getQueryId()` uses the request query ID when the response has none. Thus it
  cannot show if the query started.
- client-v2 does not parse SQL to decide on a resend (issue #3455). jdbc-v2 parses each statement.
- Jackson and Gson have `provided` scope. client-v2 has no JSON library at run time for certain.
- jdbc-v2 makes one `Client` for each connection.
- `ConnectionImpl.instantiateUserClass` loads a class without initialization and checks its type
  before it calls the constructor. This is the safe pattern of GHSA-v7wg-cpwc-24m4.

## 4. Requirements

### 4.1 Outcomes, in priority order

| ID | Outcome | Phase |
|---|---|---|
| R1 | A BI tool that stores only connection properties and a user ID and password connects with an IdP client ID and secret (client credentials grant). The connection works after the token expires, with no application code. | First |
| R2 | All configuration is possible with JDBC properties. | First |
| R3 | When token authentication is set, `user` and `password` are ignored. | First |
| R4 | An application that gets its own tokens gives a provider one time. It does not call `updateBearerToken()`. | First |
| R5 | A Cloud connection works after the 5-minute JWT expires, with no failed query. Renewal before expiry is mandatory. | Next |
| R6 | Connectors on the Java client (Kafka Sink) get the same renewal. | Next |
| R7 | The driver uses an IdP refresh token. | Later |
| R8 | Interactive login (#3512). | Later |
| R9 | A Spring example and pool integration. | Later |

Renewal rules from the project requirements:

- Renew a token that is requested less than 30 seconds before it expires. The margin is
  configurable.
- Read the expiry from the token when no expiry is configured. Do not validate the JWT (C7).
- With a provider, a background refresh runs every 5 minutes by default. The user can turn it off
  and change the interval.
- The token exchange refresh is opt-in, with a configurable interval (default 1 hour). Decision D14
  asks what this means.

### 4.2 Constraints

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
| C10 | AGENTS.md: one logical change for each PR, split at 800 lines, approval before a change to public API or configuration, no change to `.github/workflows/**` without approval. |

## 5. Goals, non-goals, anti-goals

Goals: one token mechanism in client-v2 that JDBC and connectors use; renewal before expiry; a
safe response to a rejected token; configuration with strings only.

Non-goals: R7 to R9 (section 7.10 keeps space for them), JWT validation, the legacy modules, and a
change to `client_retry_on_failures`.

Anti-goals. The work fails if one of these occurs:

- The driver sends a write two times.
- A token or a secret appears in a log, an exception message, or a URL.
- A configuration that works today stops working without a release note.
- The driver accepts a certificate that it cannot verify for a token endpoint.
- Two connections with different credentials share one token.
- An application must add a JSON or OAuth library to use the feature.

## 6. Approach

### 6.1 Approaches

- A. A callback only (`Supplier<String>`, as in clickhouse-go). It is small, but it does not
  satisfy R1, R2 and R5. Tools without code cannot use it, and the application must run the
  exchange.
- B. Token sources in layers inside client-v2 (chosen): an SPI, a cache, the exchange, and the
  client credentials grant. jdbc-v2 maps properties to them. It satisfies the first and next
  outcomes, and it adds no dependency.
- C. An OAuth library, or the token code in a separate module. Rejected (section 6.2). A separate
  module also makes the administrator of a tool add a jar, against R1 and R2.

### 6.2 No OAuth library, and our own JSON reader (decided 2026-12-24)

The token code does not use Nimbus (`oauth2-oidc-sdk`, `nimbus-jose-jwt`). The main reason is
version conflicts with Spring Security:

- Each Spring Security line pins one Nimbus line. `spring-security-oauth2-client` and
  `spring-security-oauth2-jose` 6.5.11 use `oauth2-oidc-sdk` 9.43.6 and `nimbus-jose-jwt` 9.37.4.
  Version 7.2.1 uses 11.38.2 and 10.9.1.
- Spring Boot 3.5.16 and 4.2.1 do not manage these versions. Thus Maven or Gradle selects one
  version for both the application and the driver.
- The APIs of 9.x and 11.x are different. Thus our code or Spring Security runs on a version that
  it was not built for. This occurs also when the application uses no token mode.
- Relocation inside the thin jars makes them large (client-v2 grows from about 355 KB to about
  2.3 MB). An optional dependency makes the user add a library (an anti-goal).

Other reasons: the SDK adds 7 jars (about 1.9 MB) and json-smart, which has had several DoS CVEs
since 2021. The Cloud exchange is not standard OAuth, so the SDK saves little code. Snowflake JDBC,
Databricks JDBC and msal4j send their token requests with their own code.

The token code also does not use Gson. Gson has `provided` scope now, and a relocated copy in the
`all` jars brings back the problem of #3571 for `GsonJsonParserFactory`. A JSON reader with no
dependency is small. PR #3845 has one (`OAuthJsonReader`, section 7.9).

## 7. Design

### 7.1 Parts

```
JDBC properties --> JdbcConfiguration --+
Client.Builder  ------------------------+--> token cache (one for each key, shared in the JVM)
                                                   |
                                                   v
                             Cloud exchange (optional) --> base source:
                                                            - static OAuth access token
                                                            - application provider
                                                            - client credentials grant
```

Class names follow PR #3845 where it has them (`TokenProvider`, `Token`, `TokenProviderFactory`).
The behavior rules below are the requirements. The names are a builder's call.

### 7.2 Token SPI and cache

- The provider gives a token and, if it is known, the expiry. A null or empty value, or a value with
  a control character (below 0x20, or 0x7F), causes a `ClientException`. The message does not show
  the value. `toString()` never shows the value.
- Before each request attempt, also each retry, the client asks the cache for a valid token.
- A token is valid if its expiry is not known, or if `now < expiresAt - margin`. The margin is
  30 s by default, and it is configurable.
- If the provider gives no expiry, the cache reads `exp` from the JWT payload (base64url, then the
  reader of section 7.9). A failure means that the expiry is not known. The value is only a hint
  (C7).
- The cache uses a fresh token that is already inside the margin one time. It does not ask again in
  a loop.
- Single flight: one refresh at a time for each key. Other threads wait, with the token request
  timeout as the limit.
- Replace only if unchanged: a refresh or an invalidation changes the cached token only if it is
  still the token that the caller saw.
- If a refresh fails and the cached token is not expired yet, the client can use that token (PR
  #3845 does this). Else the error goes to the caller. The cache keeps no failure.
- Background refresh: decision D14.
- The key includes the service host, because each exchanged JWT is for one service.

### 7.3 Cloud token exchange

1. Host: take the host from the parsed endpoint URI. Remove one trailing dot and change it to lower
   case. Do not use string operations on the URL.
2. URL: `oauth_token_exchange_url` if it is set. Else the production URL, if the host ends with
   `.clickhouse.cloud` and is longer than this suffix. Else `Client.Builder.build()` throws
   `ClientMisconfigurationException`.
3. Request: as in section 3.1. Escape the host in the JSON body.
4. Response: only HTTP 200. The body is at most 1 MiB. It is a JSON object with a non-empty string
   `token` that has no control characters.
5. Errors show the HTTP status. They show the JSON `error` member only if it is a known RFC 6749 or
   RFC 6750 code. They never show other parts of the body. For 401 and 403, the message adds a
   hint: OAuth apps must be enabled for the organization, and the token must be for this service.
6. On 401 or 403, ask the base source for a new OAuth token one time, and exchange again. A static
   OAuth token cannot renew, so the error goes to the caller with a hint to call
   `updateOAuthAccessToken()`.
7. The OAuth token has its own cache entry, with its own expiry.

### 7.4 Client credentials grant (R1)

```
POST <oauth_token_url>
Content-Type: application/x-www-form-urlencoded
Authorization: Basic base64(urlencode(client_id) ":" urlencode(client_secret))

grant_type=client_credentials&scope=<oauth_scope>&audience=<oauth_audience>
```

- An explicit property selects the mode: `oauth_flow=client_credentials` (D2). The driver does not
  infer the mode from other properties.
- `oauth_token_url` is mandatory. OIDC discovery can come later.
- Client ID and secret (D4, decided): `oauth_client_id` and `oauth_client_secret` have priority. If
  one is not set, jdbc-v2 uses `user` and `password`, as Databricks JDBC and mssql-jdbc do. This
  rule applies only in this mode. A BI tool keeps its secret in the stored user ID and password.
- Client authentication: `basic` (default, RFC 6749 section 2.3.1) or `post` (in the form body).
- The client sends `scope` and `audience` only if they are set. Entra ID needs the scope
  `api://<application ID>/.default`.
- After HTTP 429 or 503, the client sends the request again one time. It waits for `Retry-After`
  if that is shorter than the timeout, else for 1 s.
- Response: `access_token` (mandatory), `token_type` (`Bearer`, any case), and `expires_in`
  (optional, a number or a string of digits). Without `expires_in`, the cache reads `exp` from the
  token.
- With `oauth_token_exchange=true`, the token goes to the Cloud exchange. Else it goes to the server
  as it is (section 3.2).

### 7.5 Token on the request

- The client adds `Authorization: Bearer <token>` when it builds each request. The token does not
  go into the request settings map, so metrics and span recorders do not see it.
- In a token mode, the client sends no `X-ClickHouse-User`, `X-ClickHouse-Key` or Basic header.
- An `Authorization` header that the caller sets for one operation keeps priority. The cache is
  then not used for that operation.
- A token mode needs HTTPS. HTTP is permitted only to a loopback address, for tests.
- The client does not follow a redirect to another host or port with the token.

### 7.6 When the server rejects a token

A rejection is a response with exception code 516, 192, 193, 194 or 720, or HTTP 401 or 403 with no
exception code (for example, from a proxy). The transport records if the response has
`X-ClickHouse-Query-Id`. It uses the response header only.

| Condition | Action |
|---|---|
| The response has `X-ClickHouse-Query-Id` | Keep the token. Throw the error. |
| No query ID, the operation is safe to resend, the body can be sent again, first auth retry | Remove the token. Get a new token. Send the request again one time, to the same endpoint. |
| No query ID, a write or an unknown operation | Remove the token. Throw the error. Do not resend. |
| HTTP 401 or 403 with no exception code | Remove the token. Throw the error. Do not resend (as ODBC). |
| A second rejection | Throw the error. |

- The auth retry does not use the `client_retry_on_failures` budget. It does not go to another
  endpoint.
- The client never sends an insert again after a rejection (C2). The general retry policy does not
  change.
- An I/O error on a streamed insert goes to the general retry. The client keeps the token.
- Before error text goes into a message, the client masks the value after `Bearer `.
- The documentation must warn: a read with side effects (for example, a table function that calls
  another system) can run two times if a proxy removes `X-ClickHouse-Query-Id`.

Safe to resend (D8, option (a)):

- A per-operation flag, for example `QuerySettings.setIdempotent(boolean)`, default `false`.
  Internal reads (`ping()`, `loadServerInfo()`, `getTableSchema()`) are safe.
- jdbc-v2 sets the flag only for one parsed statement of type `SELECT` (also with `WITH`), `SHOW`,
  `DESCRIBE`, `EXISTS` or `EXPLAIN`, without `INTO OUTFILE`.

### 7.7 JDBC wiring

- jdbc-v2 gives the token properties (section 8) to the client builder.
- `oauth_access_token` and `oauth_client_secret` are not permitted in the URL. The driver throws an
  `SQLException` that names the property, but not the value.
- User and password (R3): with a token mode, jdbc-v2 removes `user` and `password` from the client
  configuration. It writes one INFO line without values. The client credentials fallback (D4) is
  the only exception.
- Provider object (R4): `DataSourceImpl.setTokenProvider(TokenProvider)`, or a `TokenProvider`
  object in `Properties` under the key `token_provider` (an object only, as for `ssl_context`). The
  driver must not remove the object from the caller's `Properties`.
- Provider class: `jdbc_token_provider_class`, loaded with `instantiateUserClass` (C6). Properties
  with the prefix `jdbc_token_provider.` go to a `Map<String, String>` constructor. If there is no
  such constructor, the driver uses the constructor with no arguments. There is one instance for
  each class, class loader and set of properties.
- JVM-wide sharing (C3): a registry in client-v2 keeps one cache for each key. The key has all
  inputs that change the token: the mode, the URLs, the host, the client ID, the scope, the
  audience, and a SHA-256 hash of the secret. For a provider object, the key is the identity of the
  object. The registry releases an entry when the last client that uses it closes. It does not grow
  without limit.
- Errors: an auth rejection with an exception code, and a token request failure, map to SQLState
  `28000`. Today they map to `22000`.

### 7.8 HTTP client for token endpoints

The token code uses a separate Apache HttpClient 5 instance, because the ClickHouse client has TLS
settings for ClickHouse only.

- HTTPS only. HTTP only to a loopback address, for tests.
- TLS: always verify the host name and the certificate. Never use `ssl_mode=trust`, the custom
  `SSLContext`, or the client certificate. The trust store is decision D12.
- No redirects, no cookies, no automatic retries.
- No wire, header or body logs (D10).
- Response limit: 1 MiB.
- Timeout: `oauth_request_timeout`, default 30 s of inactivity. It must be long enough for an idle
  Cloud service to start.
- Proxy: the configured HTTP proxy of the client.
- The client makes the instance only when a token mode needs it. It closes the instance with the
  client or with the registry entry.

### 7.9 JSON reader

The token code reads JSON with a small internal reader that has no dependency. `OAuthJsonReader` in
PR #3845 is the base:

- It parses one RFC 8259 object and returns its top-level scalar members.
- It skips nested values without recursion, with a depth limit (64).
- It refuses a top-level value that is not an object, bad escapes, control characters in strings,
  and data after the object.
- Its error messages never contain the input.

Two rules need a change to it:

- Refuse a top-level name that occurs two times. Today the last value wins, so a body with two
  `token` members is accepted.
- Accept `expires_in` as a string of digits (some IdPs send a string; not verified). Today only a
  JSON number is used.

The exchange request body has one member. The client writes it with an escape function, not with a
join of raw strings.

### 7.10 Later work

- R7: a refresh token source (`grant_type=refresh_token`) under the same cache. PR #3845 has one.
- R8: a device code or browser source. PKCE needs only the JDK.
- R9: with JVM-wide sharing, a pool needs no special code. An example is enough.
- A later mode that signs JWTs (`private_key_jwt`, DPoP) needs a new decision, because
  `nimbus-jose-jwt` has the same Spring conflict.

## 8. Configuration (proposal)

| Property | Secret | ODBC name | Meaning |
|---|---|---|---|
| `bearer_token` | yes | `AccessToken` | Exists now. Static token. No change. |
| `oauth_access_token` | yes | `OAuthAccessToken` | Cloud OAuth access token. Always exchanged. |
| `oauth_token_exchange_url` | no | `OAuthTokenExchangeUrl` | Exchange URL. Default: from the host. |
| `oauth_token_exchange` | no | - | Send a provider or client credentials token to the exchange. Default `false`. |
| `oauth_flow` | no | - | Flow that the driver runs: `client_credentials` (later `refresh_token`, `device_code`). |
| `oauth_client_id` | no | `OAuthClientId` (planned) | Client ID. JDBC fallback: `user` (D4). |
| `oauth_client_secret` | yes | `OAuthClientSecret` (planned) | Client secret. Not in the JDBC URL. JDBC fallback: `password` (D4). |
| `oauth_token_url` | no | `OAuthTokenUrl` (planned) | IdP token URL. |
| `oauth_scope`, `oauth_audience` | no | - | Optional. |
| `oauth_client_auth` | no | - | `basic` (default) or `post`. |
| `oauth_request_timeout` | no | (`Timeout`) | Inactivity timeout of token requests, in ms. Default 30000. |
| `oauth_refresh_margin` | no | - | Renewal margin before expiry, in ms. Default 30000. |
| `token_provider` | - | - | `TokenProvider` object. Builder method or JDBC `Properties`. |
| `jdbc_token_provider_class` | no | - | JDBC only. Class name of a `TokenProvider`. |
| `jdbc_token_provider.<name>` | no | - | JDBC only. Provider configuration. No secrets, because the URL can contain it. |

- Builder methods: `setTokenProvider(TokenProvider)`, `setOAuthAccessToken(String)`,
  `useOAuthTokenExchange(boolean)`, `setOAuthTokenExchangeUrl(String)`, and
  `useOAuthClientCredentials(clientId, clientSecret, tokenUrl)`.
- Runtime method: `Client.updateOAuthAccessToken(String)`. It replaces the OAuth token that the
  exchange uses.
- One token mode for each client. Two modes, or a partial client credentials set, cause
  `ClientMisconfigurationException` at build time.
- Secret properties go into `ClientConfigProperties.SENSITIVE`.

## 9. Compatibility impact

| Change | Impact |
|---|---|
| JDBC ignores `user` and `password` with a token mode | A configuration that fails today works. Release note. |
| An auth rejection maps to SQLState `28000`, not `22000` | Small. Release note. |
| The static `bearer_token` leaves the request settings map (if section 7.5 applies to it) | A custom recorder that reads `Authorization` does not see it. |
| New types, methods and properties | Additions only. |

The static `bearer_token` and `access_token` modes keep their behavior.

## 10. Tests

- Unit:
  - JWT `exp`: valid, missing, string, fractional, negative, too large, 2 parts, bad base64, bad
    JSON, deep nesting.
  - JSON reader: duplicate names, trailing data, top-level array, deep nesting, no input in
    messages, `expires_in` as a number and as a string.
  - Requests: escapes in the exchange body, Basic header encoding (a secret with `:`, `%`, `+`).
  - Cache: renewal at the margin, unknown expiry, single flight, replace only if unchanged, no
    cached failure.
  - Host parsing: `attacker.example/.clickhouse.cloud` fails.
  - JDBC read classification, with negative cases: `INSERT ... SELECT`, two statements,
    `INTO OUTFILE`, parse error.
  - No secret in `toString()`, messages or logs. Extend
    `HttpAPIClientHelperTest.testNoWireOrSensitiveLoggingAtTrace`.
- WireMock:
  - Exchange: headers, body, non-200, no `token`, more than 1 MiB, redirect, HTTP to a host that is
    not loopback.
  - Client credentials: `basic`, `post`, errors, 429.
  - The table of section 7.6: a read with and without the query ID, a write, 401 without a code, a
    second rejection, a streamed body.
  - Renewal with a short `exp`.
  - JDBC: `user` and `password` ignored, secrets refused in the URL, two connections share one
    exchange, `DataSourceImpl` keeps the provider, the class property loads only a `TokenProvider`.
- Cloud: the open-source server does not accept `Bearer` over HTTP. Real tests need a Cloud
  service, CI secrets and a workflow change (D11).

## 11. Delivery plan

Each PR ships its documentation (`docs/authentication.md`, `docs/integration-client.md`,
`docs/integration-jdbc.md`), its `docs/features.md` change, and `history/latest/<issue>.md`.

| PR | Content | Module |
|---|---|---|
| 1 | JSON reader and JWT `exp` helper (internal). | client-v2 |
| 2 | Token SPI, `Token`, cache. | client-v2 |
| 3 | Wiring: `setTokenProvider`, mode rules, token added at send time. | client-v2 |
| 4 | JVM-wide registry (C3). | client-v2 |
| 5 | Rejection handling (section 7.6), the D8 flag, masking. | client-v2 |
| 6 | HTTP client for token endpoints (section 7.8). | client-v2 |
| 7 | Cloud exchange and `updateOAuthAccessToken` (R5, R6). | client-v2 |
| 8 | JDBC properties, URL refusal, `user` and `password` (R2, R3). | jdbc-v2 |
| 9 | JDBC read classification. | jdbc-v2 |
| 10 | JDBC provider object and class (R4). | jdbc-v2 |
| 11 | Client credentials grant (R1). | client-v2 |
| 12 | SQLState `28000`. | jdbc-v2 |
| 13 | Cloud CI tests (D11), partner and public documentation. | all |

- PRs 1 to 5 come first. D1 sets the order after them.
- PR #3845 has most of PRs 1 to 3 and 5 to 7, part of PR 10, PR 12, and the refresh token grant of
  R7. It is one PR with about 2,200 lines of main code and 1,500 lines of tests. AGENTS.md asks to split a
  change of 800 lines or more (D15).
- PRs 2, 3, 5, 7, 8, 10 and 11 change public API or configuration. They need an approved issue
  first (C10).

## 12. Open decisions

| ID | Question | Recommendation |
|---|---|---|
| D1 | Order of work. The meeting accepted: provider API, then exchange, then client credentials. The project proposal puts client credentials first. | Provider API and exchange first, if the date for R1 permits. |
| D2 | Property names. | The ODBC names where they exist, plus `oauth_flow` to select a flow that the driver runs. |
| D3 | For the BI tool: a token from the customer's IdP, or a ClickHouse token endpoint? | The customer's IdP first (`oauth_token_exchange=false`). |
| D4 | Client ID and secret from `user` and `password` in client credentials mode. | Decided 2026-12-24: yes, as a fallback. |
| D5 | Is HTTPS also required for the static `bearer_token`? | No, only for the new modes. Log a warning for `bearer_token` over HTTP to a host that is not loopback. |
| D6 | Which mode does Kafka Sink need? | Confirm before PR 7. |
| D7 | Lifetime of the Cloud OAuth access token: 1 hour or 24 hours? | Ask the Cloud team. With 1 hour, R7 is more important. |
| D8 | How does client-v2 know that a resend is safe? (a) A per-operation flag. (b) A fail-closed SQL classifier, as in clickhouse-connect and ODBC. (c) Both. | (a) now. (b) can come later with no break. |
| D9 | Does client-v2 also ignore `user` and `password` with a token mode? | Ignore only an empty password. Keep the error for a non-empty one. |
| D10 | The Apache header logger writes `Authorization` at DEBUG (`docs/features.md`). With token modes, each request has a JWT. | Stop or mask these header logs in a PR before the token modes. |
| D11 | Real Cloud tests need a workflow change and secrets. | Ask for approval now. Use WireMock until then. |
| D12 | Trust store for token endpoints. | The JVM default for the Cloud exchange. For a customer token URL, also `trust_store` and `sslrootcert` of the client, never `ssl_mode=trust`. |
| D13 | OAuth and JSON libraries. | Decided 2026-12-24: none (section 6.2). |
| D14 | Background refresh. The requirements say: on by default, every 5 minutes, with a provider; exchange refresh opt-in, default 1 hour. PR #3845 has it off by default. What does a 1-hour exchange interval mean when the JWT is valid for 5 minutes? | Always renew on demand at the margin. Keep background refresh opt-in until this is clear. |
| D15 | Use PR #3845 as the base, split into the PRs of section 11? | Yes. Its reader, JWT helper, HTTP client and SPI match this design. Section 13 lists the changes. |

## 13. Draft PR #3845 and this design

PR #3845 (commit `cbe79fe08`) has these parts that this design uses:

- `OAuthJsonReader` and `JwtUtils.extractExpiry`.
- `OAuthHttpClient`: a separate client, no redirects, a 1 MiB limit, no wire logs, only known OAuth
  error codes and the URL origin in messages, a 30 s default timeout.
- `Token`: it refuses control characters, and `toString()` does not show the value.
- `CloudOAuthEndpoints`: host normalization, and a default URL for production only.
- `TokenProvider`, `TokenProviderFactory`, and `token_provider` as a JDBC property for objects only.
- A configurable renewal margin with a default of 30 s. A still valid token is used when a refresh
  fails.
- In jdbc-v2, SQLState `28000` for the codes 516, 192, 193, 194 and 720.

These parts are different:

| Item | PR #3845 | This design |
|---|---|---|
| Grants | Refresh token, Cloud exchange, or both | Client credentials first (R1), refresh token later (R7) |
| JDBC configuration | `token_provider` object only | Also string properties (R2, section 8) |
| `user` and `password` with a provider | `ClientMisconfigurationException` if a password (also an empty one) is set, also in JDBC | Ignored in JDBC (R3). D9 for client-v2. |
| Resend after a rejection | All three loops, also both insert loops, resend one time. No check of `X-ClickHouse-Query-Id`. | Reads only, and only with no query ID. Never a write (C2). |
| Retry budget | The resend counts toward `retry` | Separate |
| Rejection codes | 516, HTTP 401, 403 | Also 192, 193, 194, 720. A 401 or 403 without a code is not resent. |
| Token location | Request settings map (`Authorization`) | Added at send time, so recorders do not see it |
| Sharing | One provider object in many clients | Also a JVM-wide registry for string configuration (C3) |
| Exchange host | One `serviceHostname` for each provider | The host of each endpoint |
| Proxy for token requests | Not used | The proxy settings of the client |
| Header logs of token requests | Same connection factory as the ClickHouse client (D10) | No header logs |
| JSON reader | Duplicate names: the last wins. `expires_in`: a number only. | Refuse duplicates. Also accept a string of digits. |
| Background refresh | Optional, off by default | D14 |

## 14. References

- This repository: issues #3145, #3512, #3455 (no SQL parsing for retries), #3571 (Gson
  relocation); draft PR #3845; `docs/authentication.md`; `docs/features.md`.
- clickhouse-odbc: PR #756 (`OAuthAccessToken`, `OAuthTokenExchangeUrl`).
- clickhouse-connect: PR #775 (`token_provider`), issue #1239 and PR #1240 (no write replay),
  PR #1451 (Cloud JWT tests).
- ClickHouse: `src/Client/JWTProvider.cpp`, `src/Client/CloudJWTProvider.cpp`,
  `src/Server/HTTPHandler.cpp` (query ID header after authentication).
- Other drivers: snowflake-jdbc `oauth_client_credentials`; databricks-jdbc (`user` and `password`
  fallback, issue #1132); mssql-jdbc `accessTokenCallback`; pgjdbc GHSA-v7wg-cpwc-24m4.
- Maven Central POMs: `spring-security-oauth2-client` and `spring-security-oauth2-jose` 6.5.11 and
  7.2.1; `spring-boot-dependencies` 3.5.16 and 4.2.1.
