# OAuth and JWT token refresh in client-v2 and jdbc-v2: design

- Status: draft for review. Not approved.
- Date: 2026-12-24. Updated 2026-12-28 after the first review.
- Scope: `client-v2` and `jdbc-v2`. The legacy modules do not change.
- Issues: #3145 (refresh tokens for OAuth), #3512 (interactive login).
- Related work: draft PR #3845 (appendix B), clickhouse-odbc PR #756, clickhouse-connect
  `token_provider`.

## 1. Abstract

client-v2 and jdbc-v2 send a static bearer token, and only the application can renew it. A
ClickHouse Cloud JWT expires after about 5 minutes. BI tools configure a driver only with
properties, pools hide the connections, and connectors (Kafka Sink) keep a client open for days.
Thus these connections fail when the token expires.

This design adds to client-v2 a token provider SPI and two default providers: the Cloud token
exchange and the OAuth client credentials grant. jdbc-v2 uses them through properties.

## 2. Components

| # | Component | Module | Purpose |
|---|---|---|---|
| 1 | `TokenProvider` SPI and `Token` | client-v2, public | Give the client a token (section 4.1). |
| 2 | Cloud exchange provider | client-v2, public | Exchanges an OAuth access token for a JWT (request A). |
| 3 | Client credentials provider | client-v2, public | Gets a token from the IdP (request B), then optionally request A. |
| 4 | Provider registry | client-v2, internal | Shares default providers between clients (section 4.3). |
| 5 | Token HTTP client | client-v2, internal | Sends requests A and B (section 3.4). |
| 6 | JSON reader, JWT `exp` helper | client-v2, internal | Read token responses and the JWT expiry (section 4.5). |
| 7 | Token handling in `Client` | client-v2 | Adds the token to request C, handles a rejection (section 4.4). |
| 8 | Property mapping | jdbc-v2 | Gives JDBC properties to `Client.Builder` (section 5). |
| 9 | Provider object and class | jdbc-v2 | Gives an application provider to the client (section 5). |
| 10 | Read classification, SQLState | jdbc-v2 | Marks safe reads, maps auth errors to `28000` (section 5). |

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

Names follow PR #3845 where it has them. The rules, not the names, are the requirement.

## 3. Requests

### 3.1 Request A: Cloud token exchange

```
POST https://console-api-internal.clickhouse.cloud/.api/auth/tokenExchange
Authorization: Bearer <OAuth access token>
Content-Type: application/json; charset=utf-8
Accept: application/json

{"hostname": "<service host name>"}
```

- Not standard OAuth. The driver uses the endpoint as it is (C1).
- Host: from the parsed endpoint URI, without a trailing dot, in lower case, escaped in the body.
  A JWT is for one service, so each endpoint host gets its own exchange provider.
- URL: `oauth_token_exchange_url`, else the URL above for a host that ends with `.clickhouse.cloud`.
  Else `Client.Builder.build()` throws `ClientMisconfigurationException`.
- Success: HTTP 200 only, at most 1 MiB, a JSON object with a non-empty string `token` without
  control characters. The JWT is valid for about 5 minutes. A call can wait for an idle service to
  start.
- Errors give the HTTP status, and `error` only if it is a known RFC 6749 or 6750 code. For 401 and
  403, add a hint: OAuth apps must be enabled, and the token must be for this service.
- On 401 or 403, get a new OAuth token one time, if the source can, and try again. A static OAuth
  token cannot renew: the error tells the caller to use `updateOAuthAccessToken()`.
- A JWT from the customer's IdP goes to ClickHouse without request A. The configuration turns the
  exchange on.

### 3.2 Request B: client credentials grant (R1)

```
POST <oauth_token_url>
Content-Type: application/x-www-form-urlencoded
Authorization: Basic base64(urlencode(client_id) ":" urlencode(client_secret))

grant_type=client_credentials&scope=<oauth_scope>&audience=<oauth_audience>
```

- `oauth_flow=client_credentials` selects this flow (D2). `oauth_token_url` is mandatory.
- Client authentication: `basic` (default) or `post` (in the form body).
- `scope` and `audience` are sent only if set. Entra ID needs `scope=<application ID URI>/.default`,
  Okta custom authorization servers need a custom scope, and Auth0 needs `audience`.
  clickhouse-client has the same options (`--oauth-scope`, `--oauth-audience`) for device code
  login.
- After HTTP 429 or 503, one more request, after `Retry-After` (if shorter than the timeout) or 1 s.
- Success: `access_token`, `token_type` `Bearer` (any case), optional `expires_in` (a number or a
  string of digits).
- With `oauth_token_exchange=true`, the token then goes to request A.

### 3.3 Request C: requests to ClickHouse

- The client adds `Authorization: Bearer <token>` when it builds each request, outside the request
  settings map, so recorders do not see it. No `X-ClickHouse-User`, `X-ClickHouse-Key` or Basic.
- An `Authorization` header that the caller sets for one operation keeps priority.
- HTTPS only (HTTP only to loopback, for tests). No redirect to another host or port with a token.
- Rejection: `X-ClickHouse-Exception-Code` 516, 192, 193, 194 or 720 (as in ODBC), or HTTP 401 or
  403 with no code (for example, from a proxy). A malformed JWT gives code 36, not a rejection.
  Not verified: the Cloud response for an expired exchanged JWT.
- The server sets `X-ClickHouse-Query-Id` only after authentication. With this header, the query
  started and can have changed data (clickhouse-connect issue #1239).

### 3.4 Token HTTP client

Requests A and B use a separate instance, because the ClickHouse client has TLS settings for
ClickHouse only. The library is a builder's call (PR #3845 uses Apache HttpClient 5). Rules:

- HTTPS only (HTTP only to loopback). Always verify the host name and the certificate. Never use
  `ssl_mode=trust`, the custom `SSLContext` or the client certificate. Trust store: D12.
- No redirects, cookies, automatic retries (except section 3.2), or wire, header and body logs
  (D10).
- Response limit 1 MiB. Timeout `oauth_request_timeout` (30 s of inactivity). The client's proxy.
- Made when first needed, closed by the provider's `close()`.

## 4. client-v2

### 4.1 TokenProvider SPI

- A dedicated interface, not `Supplier<String>`, so that it can grow: `getToken()`,
  `onAuthError(error, rejectedToken)`, `close()`.
- `Token` holds the value and the expiry, if known. It refuses a blank value or control
  characters. `toString()` and messages hide the value.
- The client calls `getToken()` before each attempt, also before each retry.
- An application provider is thread-safe and caches its own token. Give the same object to many
  clients to share it.

### 4.2 Default providers and their cache

Each default provider caches its token with one reference and one lock. No cache library.

- Valid: expiry not known, or `now < expiresAt - oauth_refresh_margin` (default 30 s).
- No expiry in the response: read `exp` from the JWT (section 4.5). It is only a hint (C7).
- A fresh token already inside the margin is used one time, not fetched again in a loop.
- Single flight: one refresh at a time. Others wait, at most for the request timeout.
- After a rejection, replace the token only if it is still the rejected one.
- A failed refresh uses the cached token while it is not expired, else gives the error. No failure
  is cached.
- The exchange provider caches the OAuth token and the JWT separately.
- Background refresh: D14.

### 4.3 Registry

One default provider serves all clients with the same string configuration (C3).

- Key: mode, URLs, host, client ID, scope, audience, and a SHA-256 hash of the secret or the OAuth
  access token.
- A provider closes with its last client. Application provider objects are not in the registry.
- `updateOAuthAccessToken()` moves only the calling client to the provider for its new key.

### 4.4 Rejected token

The transport reads `X-ClickHouse-Query-Id` from the response headers, not from
`ServerException.getQueryId()`, which falls back to the request query ID.

| Condition | Action |
|---|---|
| The response has `X-ClickHouse-Query-Id` | Keep the token. Throw the error. |
| No query ID, safe to resend, body can be sent again, first auth retry | Call `onAuthError()`. Resend one time with the new token to the same endpoint. |
| No query ID, a write or an unknown operation | Call `onAuthError()`. Throw the error. |
| HTTP 401 or 403 with no exception code | Call `onAuthError()`. Throw the error (as ODBC). |
| A second rejection | Throw the error. |

- This applies to all three retry loops of `Client` (both `insert` methods and `queryInternal()`).
  The auth retry has its own budget, not `client_retry_on_failures`.
- Never send an insert again after a rejection (C2). An I/O error on a streamed insert goes to the
  general retry with the same token. The client masks the value after `Bearer ` in error text.
- Safe to resend (D8): a per-operation flag, for example `QuerySettings.setIdempotent(boolean)`,
  default `false`. Internal reads (`ping()`, `getTableSchema()`) set it. client-v2 does not parse
  SQL (#3455).
- The documentation warns: a read with side effects can run two times if a proxy removes
  `X-ClickHouse-Query-Id`.

### 4.5 JSON reader and JWT expiry

An internal reader with no dependency, based on `OAuthJsonReader` in PR #3845. It returns the
top-level scalar members of one RFC 8259 object, skips nested values without recursion (depth
limit 64), refuses bad input, and never puts the input in a message. Two changes:

- Refuse a duplicate top-level name. Today the last one wins.
- Accept `expires_in` as a string of digits (some IdPs send one; not verified).

### 4.6 Configuration

| Property | ODBC name | Meaning |
|---|---|---|
| `bearer_token` (secret) | `AccessToken` | Exists. Static token. No change. |
| `oauth_access_token` (secret) | `OAuthAccessToken` | Cloud OAuth access token for request A. |
| `oauth_token_exchange_url` | `OAuthTokenExchangeUrl` | URL of request A. Default: from the host. |
| `oauth_token_exchange` | - | Send a provider or request B token to request A. Default `false`. |
| `oauth_flow` | - | `client_credentials` (later `refresh_token`, `device_code`). |
| `oauth_client_id` | `OAuthClientId` (planned) | Client ID. JDBC fallback: `user`. |
| `oauth_client_secret` (secret) | `OAuthClientSecret` (planned) | Client secret. JDBC fallback: `password`. |
| `oauth_token_url` | `OAuthTokenUrl` (planned) | IdP token URL of request B. |
| `oauth_scope`, `oauth_audience` | - | For request B (section 3.2). |
| `oauth_client_auth` | - | `basic` (default) or `post`. |
| `oauth_request_timeout` | (`Timeout`) | Requests A and B, in ms. Default 30000. |
| `oauth_refresh_margin` | - | Renewal margin, in ms. Default 30000. |
| `token_provider` | - | `TokenProvider` object (builder or JDBC `Properties`). |

- Builder: `setTokenProvider(TokenProvider)`, `setOAuthAccessToken(String)`,
  `useOAuthTokenExchange(boolean)`, `setOAuthTokenExchangeUrl(String)`,
  `useOAuthClientCredentials(clientId, clientSecret, tokenUrl)`. Runtime:
  `Client.updateOAuthAccessToken(String)` (section 4.3).
- One token mode for each client. Two modes, or part of the client credentials, throw
  `ClientMisconfigurationException`. Secrets go into `ClientConfigProperties.SENSITIVE`.
- Compatibility: additions only. If section 3.3 also applies to `bearer_token`, recorders no longer
  see `Authorization` in the request settings.

## 5. jdbc-v2

jdbc-v2 is a consumer of client-v2 and does not implement token flows. It has one `Client` for
each connection.

| Property | Meaning |
|---|---|
| The properties of section 4.6 | Given to `Client.Builder`. |
| `jdbc_token_provider_class` | Class name of a `TokenProvider`. |
| `jdbc_token_provider.<name>` | Provider configuration. No secrets, because the URL can contain it. |

- String properties go to `Client.Builder`, which takes a default provider from the registry.
  Connections with the same configuration share it.
- The URL cannot contain `oauth_access_token` or `oauth_client_secret`. The `SQLException` names the
  property, not the value.
- `user` and `password` (R3): with a token mode, jdbc-v2 removes them and logs one INFO line without
  values.
- Exception (D4, decided): for `oauth_flow=client_credentials`, if `oauth_client_id` or
  `oauth_client_secret` is not set, jdbc-v2 uses `user` and `password`, as Databricks JDBC does.
  A BI tool keeps the secret in its stored user ID and password.
- Provider object (R4): `DataSourceImpl.setTokenProvider(TokenProvider)`, or a `token_provider`
  object in `Properties` (as for `ssl_context`). It goes to the client as it is, and it stays in
  the caller's `Properties`.
- Provider class (C6): loaded with `ConnectionImpl.instantiateUserClass` (no initialization, type
  check first; GHSA-v7wg-cpwc-24m4). It gets the `jdbc_token_provider.` properties in a
  `Map<String, String>` constructor, else no arguments. One shared instance for each class, class
  loader and set of properties.
- Read classification (D8): the flag of section 4.4 is set only for one parsed `SELECT` (also
  `WITH`), `SHOW`, `DESCRIBE`, `EXISTS` or `EXPLAIN` statement, without `INTO OUTFILE`.
- SQLState `28000` (today `22000`) for an auth rejection with an exception code, and for a failure
  of request A or B.
- Release note: a token mode with `user` and `password` now works, and auth errors give `28000`.

## 6. Decisions

### 6.1 Approach

client-v2 has the token flows, and jdbc-v2 and connectors use them: tools need only properties,
and one place has the security rules (R1 to R6). Rejected:

- A callback only (as in clickhouse-go): tools without code cannot use it (R1, R2, R5).
- An OAuth library (section 6.2).
- A separate module: the administrator of a tool must add a jar (R1, R2).

### 6.2 No new dependency (decided 2026-12-24)

The token code uses its own JSON reader (section 4.5) and an HTTP client that client-v2 has
(section 3.4).

No Nimbus (`oauth2-oidc-sdk`, `nimbus-jose-jwt`), mainly because of version conflicts with Spring
Security:

- Spring Security 6.5.11 pins `oauth2-oidc-sdk` 9.43.6 and `nimbus-jose-jwt` 9.37.4, and 7.2.1 pins
  11.38.2 and 10.9.1. Spring Boot 3.5.16 and 4.2.1 do not manage them, so the build selects one
  version for the application and the driver.
- The 9.x and 11.x APIs differ. Thus the driver or Spring Security runs on a version that it was
  not built for, also with no token mode.
- Relocation grows the thin client-v2 jar from about 355 KB to about 2.3 MB. An optional
  dependency makes the user add a library.

Also, the SDK adds 7 jars and json-smart (several DoS CVEs since 2021), and request A is not
standard OAuth.

No Gson: Jackson and Gson have `provided` scope, and a relocated Gson brings back #3571.

## 7. Open decisions

| ID | Question | Recommendation |
|---|---|---|
| D1 | Order: provider API and exchange first (meeting), or client credentials first (project proposal)? | Provider API and exchange first, if the date for R1 permits. |
| D2 | Property names. | ODBC names where they exist, plus `oauth_flow`. |
| D3 | BI tool: a token from the customer's IdP, or a ClickHouse token endpoint? | The customer's IdP first. |
| D4 | `user` and `password` as client credentials. | Decided 2026-12-24: yes, as a fallback. |
| D5 | HTTPS also for the static `bearer_token`? | No. Warn for HTTP to a host that is not loopback. |
| D6 | Which mode does Kafka Sink need? | Confirm before PR 6. |
| D7 | Cloud OAuth access token lifetime: 1 hour or 24 hours? | Ask the Cloud team. With 1 hour, R7 is more important. |
| D8 | Safe resend: (a) a per-operation flag, (b) a fail-closed SQL classifier, or (c) both? | (a) now, (b) later with no break. |
| D9 | Does client-v2 also ignore `user` and `password` with a token mode? | Only an empty password. |
| D10 | The Apache header logger writes `Authorization` at DEBUG. | Stop or mask it before the token modes. |
| D11 | Real Cloud tests need secrets and a workflow change. | Ask for approval now. WireMock until then. |
| D12 | Trust store for requests A and B. | JVM default for A. For B, also the client's `trust_store` and `sslrootcert`. |
| D13 | New dependencies. | Decided 2026-12-24: none (section 6.2). |
| D14 | Background refresh: the requirements want it every 5 minutes by default, and an opt-in exchange refresh (default 1 hour). What does 1 hour mean for a 5-minute JWT? | Renew on demand at the margin. Background refresh opt-in until clear. |
| D15 | Use PR #3845 as the base, split into the PRs of section 8? | Yes (appendix B). |

## 8. Delivery plan

Each PR ships its documentation, its `docs/features.md` change and `history/latest/<issue>.md`.

| PR | Content | Component |
|---|---|---|
| 1 | JSON reader and JWT `exp` helper. | 6 |
| 2 | `TokenProvider` SPI and `Token`. | 1 |
| 3 | Wiring: `setTokenProvider`, mode rules, token added at send time. | 7 |
| 4 | Rejection handling, the D8 flag, masking. | 7 |
| 5 | Token HTTP client. | 5 |
| 6 | Cloud exchange provider, `updateOAuthAccessToken` (R5, R6). | 2 |
| 7 | Registry (C3). | 4 |
| 8 | JDBC properties, URL refusal, `user` and `password` (R2, R3). | 8 |
| 9 | JDBC read classification. | 10 |
| 10 | JDBC provider object and class (R4). | 9 |
| 11 | Client credentials provider (R1). | 3 |
| 12 | SQLState `28000`. | 10 |
| 13 | Cloud CI tests (D11), public documentation. | - |

- PRs 1 to 5 first, then the order of D1. PR 7 comes after the first default provider and before
  PR 8.
- PR #3845 has most of PRs 1 to 6, part of PR 10, PR 12 and R7, in about 3,700 lines. AGENTS.md
  asks to split at 800 lines (D15).
- PRs 2, 3, 4, 6, 8, 10 and 11 change public API and need an approved issue first (C10).
- Later: refresh token (R7), device code login (R8), a pool example (R9). Signed JWTs
  (`private_key_jwt`) need a new decision, because `nimbus-jose-jwt` has the same Spring conflict.

## 9. Tests

- Unit, client-v2: JWT `exp` edge cases; the JSON reader (duplicates, trailing data, depth, no
  input in messages, `expires_in` forms); request bodies and Basic encoding (`:`, `%`, `+`); host
  parsing (`attacker.example/.clickhouse.cloud` fails); the rules of sections 4.2 and 4.3; no secret
  in `toString()`, messages or logs (extend `HttpAPIClientHelperTest`).
- WireMock, client-v2: the success and error rules of requests A and B, each row of the table in
  section 4.4, a streamed body, renewal with a short `exp`.
- jdbc-v2: each rule of section 5, with negative cases for read classification
  (`INSERT ... SELECT`, two statements, `INTO OUTFILE`).
- Cloud: needs a Cloud service, CI secrets and a workflow change (D11). The open-source server does
  not accept `Bearer` over HTTP.

## 10. Summary

- client-v2: a `TokenProvider` SPI, default providers for requests A and B that renew their token
  30 s before it expires, and a registry that shares them.
- A rejected token causes one resend only for a read that did not start, never for a write.
- jdbc-v2 maps properties to a default provider, or gives the application's provider to the client.
- No new dependency.

## Appendix A. Requirements and constraints

| ID | Outcome | Phase |
|---|---|---|
| R1 | A BI tool that stores only properties, a user ID and a password connects with a client ID and secret (client credentials), and stays connected after the token expires. | First |
| R2 | All configuration with JDBC properties. | First |
| R3 | With token authentication, `user` and `password` are ignored. | First |
| R4 | An application gives a provider one time, instead of `updateBearerToken()`. | First |
| R5 | A Cloud connection works after the 5-minute JWT expires, with no failed query. | Next |
| R6 | Connectors (Kafka Sink) get the same renewal. | Next |
| R7 | IdP refresh token. | Later |
| R8 | Interactive login (#3512). | Later |
| R9 | A Spring example and pool integration. | Later |

Renewal rules from the project: renew 30 s before expiry (configurable), read the expiry from the
token (C7), refresh in the background every 5 minutes by default, and an opt-in exchange refresh
(D14).

| ID | Constraint |
|---|---|
| C1 | Use the Cloud exchange endpoint as it is. |
| C2 | Never send a write two times. |
| C3 | Connections in one process share one refresh. |
| C4 | Property names match ODBC and Python where possible. |
| C5 | Tokens only over HTTPS, never in logs or errors. |
| C6 | A class named in a JDBC property cannot load arbitrary code. |
| C7 | The client does not validate the JWT. |
| C8 | Each item ships with documentation and tests. |
| C9 | Java 8. No `java.net.http`. |
| C10 | AGENTS.md: one change for each PR, split at 800 lines, approval for public API and workflow changes. |

Non-goals: R7 to R9, JWT validation, the legacy modules, `client_retry_on_failures`.

Anti-goals: a write sent two times; a token or secret in a log, a message or a URL; a working
configuration that breaks without a release note; an unverified certificate for a token endpoint;
one token for different credentials; a JSON or OAuth library that the application must add.

## Appendix B. Draft PR #3845 and this design

PR #3845 (commit `cbe79fe08`) has most of components 1, 2, 5, 6 and 7, and part of 9 and 10. This
design keeps its `OAuthJsonReader`, `JwtUtils`, `OAuthHttpClient`, `Token`, `CloudOAuthEndpoints`,
`TokenProvider` and `TokenProviderFactory`, the cache in the provider, the 30 s margin, the use of a
still valid token when a refresh fails, and SQLState `28000`. Differences:

| Item | PR #3845 | This design |
|---|---|---|
| Grants | Refresh token, Cloud exchange | Client credentials first (R1), refresh token later |
| JDBC configuration | `token_provider` object only | Also string properties (R2) |
| `user` and `password` with a provider | Error if any password is set | Ignored in JDBC (R3), D9 for client-v2 |
| Resend after a rejection | All loops, also inserts, no query ID check | Reads only, with no query ID (C2) |
| Retry budget | Counts toward `retry` | Separate |
| Rejection codes | 516, HTTP 401, 403 | Also 192, 193, 194, 720. No resend for 401 or 403 without a code. |
| Token location | Request settings map | Added at send time |
| Sharing | One provider object | Also a registry (C3) |
| Exchange host | One `serviceHostname` | One provider for each endpoint host |
| Token requests | No proxy, ClickHouse connection factory (D10) | The client's proxy, no header logs |
| JSON reader | Duplicates: the last wins. `expires_in`: number only. | Refuse duplicates. Also a string of digits. |
| Background refresh | Optional, off by default | D14 |

## Appendix C. References

- This repository: #3145, #3512, #3455, #3571, draft PR #3845, `docs/authentication.md`,
  `docs/features.md`.
- clickhouse-odbc PR #756. clickhouse-connect PR #775, issue #1239, PR #1240, PR #1451.
- ClickHouse: `src/Client/JWTProvider.cpp`, `src/Client/CloudJWTProvider.cpp`,
  `src/Server/HTTPHandler.cpp`.
- snowflake-jdbc `oauth_client_credentials`, databricks-jdbc issue #1132, mssql-jdbc
  `accessTokenCallback`, pgjdbc GHSA-v7wg-cpwc-24m4.
- IdP documentation for the client credentials grant: Microsoft identity platform, Okta, Auth0.
- Maven Central POMs: Spring Security 6.5.11 and 7.2.1, `spring-boot-dependencies` 3.5.16 and 4.2.1.
