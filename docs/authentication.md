# ClickHouse Authentication Mechanisms

ClickHouse supports several authentication mechanisms to ensure secure access to the database. The ClickHouse Java Client (`client-v2`) provides built-in support for the most common authentication methods, as well as the flexibility to use custom approaches.

This document describes the available authentication mechanisms and how to configure them in the Java client.

> Use an `https://` endpoint with every authentication method in this document. With an `http://` endpoint,
> the password or the token goes over the network as plain text.
>
> The JVM selects the TLS key exchange. For the hybrid post-quantum key exchange `X25519MLKEM768`, see
> [TLS Key Exchange and Post-Quantum Protection](clickhouse-docs/client.mdx#tls-key-exchange).

---

## 1. Basic Authentication (Username and Password)

### Overview
Basic authentication is the standard and most commonly used method in ClickHouse. It involves providing a valid username and a password. By default, ClickHouse installations come with a `default` user and no password, though administrators typically configure additional users with strong passwords.

### Client Configuration
You can configure the username and password during the initialization of the client using `Client.Builder`:

```java
Client client = new Client.Builder()
    .addEndpoint("https://localhost:8443")
    .setUsername("my_user")
    .setPassword("my_password")
    .build();
```

If you need to update the credentials dynamically at runtime (for subsequent requests), you can use the client instance. The runtime update methods are thread-safe and non-blocking, so new credentials take effect immediately for newly initiated requests without affecting ongoing queries or requiring external locks:

```java
client.updateUserAndPassword("new_user", "new_password");
```

> Note: the runtime updaters do not switch the authentication method.
> A client built with username/password can only be updated with
> `updateUserAndPassword(...)`; calling a token-based updater on it throws
> `ClientMisconfigurationException`.

---

## 2. Token-based Authentication (Access / Bearer Token)

### Overview
Token-based authentication allows clients to authenticate using a pre-generated access token (such as an API key) instead of a traditional username and password. In HTTP interactions, this token is typically sent in the `Authorization: Bearer <token>` header.

### Client Configuration
For the standard `Authorization: Bearer <token>` scheme use `useBearerTokenAuth(...)` on the builder. The client will prepend the `Bearer ` prefix for you:

```java
Client client = new Client.Builder()
    .addEndpoint("https://localhost:8443")
    .useBearerTokenAuth("my_access_token")
    .build();
```

If you need to send a non-`Bearer` scheme (or you already have the full header value), use `setAccessToken(...)`. The value is sent verbatim as the `Authorization` header, so include the scheme prefix yourself:

```java
Client client = new Client.Builder()
    .addEndpoint("https://localhost:8443")
    .setAccessToken("Bearer my_access_token") // value used as-is
    .build();
```

You can also update the token dynamically at runtime. Like password updates, these methods are thread-safe, apply to newly started requests, and require no external synchronization. `updateBearerToken(...)` adds the `Bearer ` prefix; `updateAccessToken(...)` writes the value as-is:

```java
client.updateBearerToken("new_access_token");      // -> Authorization: Bearer new_access_token
client.updateAccessToken("Bearer new_access_token"); // -> Authorization: Bearer new_access_token
```

> Note: as with username/password, a client built without an access token cannot
> be promoted to token-based authentication at runtime.

### JWT Authentication (ClickHouse Cloud)

> **Main Documentation:** See [JWT Authentication in ClickHouse Cloud](https://clickhouse.com/docs/concepts/features/security/external-authenticators/jwt) and [clickhouse-docs/client.mdx#jwt-authentication](clickhouse-docs/client.mdx#jwt-authentication).

- **Cloud-Only Feature:** JWT authentication is exclusive to **ClickHouse Cloud**. ClickHouse Cloud dynamically creates **ephemeral users** derived from claims embedded in each token.
- **User-to-Service Authentication:** JWT authentication is designed for **user-to-service** authentication mainly.
- **Service-to-Service Recommendation:** Using JWT for **service-to-service** communication is **not recommended** because JWT tokens have a short lifespan and require frequent refreshing.
- **Runtime Refresh:** In Java Client V2, tokens can be updated at runtime on an existing `Client` instance using `client.updateBearerToken(newJwtToken)`. In JDBC, there is no standard JDBC mechanism to update tokens on active connections.

---

## 3. Mutual TLS (mTLS) and SSL Authentication

### Overview
With mutual TLS (mTLS), the server and the client both present a certificate during the TLS handshake. The client sends its certificate (`setClientCertificate`) and uses its private key (`setClientKey`). There are two ways to use the client certificate:

- **mTLS only:** the client certificate secures the connection. The server authenticates the user with another method, for example a username and a password.
- **SSL authentication:** the server authenticates the user with the client certificate. The client sends no password. Set the username of the ClickHouse user that accepts this certificate.

### mTLS with a username and a password

```java
Client client = new Client.Builder()
    .addEndpoint("https://localhost:8443")
    .setUsername("my_user")
    .setPassword("my_password")
    .setClientCertificate("/path/to/client.crt")
    .setClientKey("/path/to/client.key")
    // Optionally provide the root CA certificate if the server uses a self-signed cert
    .setRootCertificate("/path/to/ca.crt")
    .build();
```

### SSL authentication

```java
Client client = new Client.Builder()
    .addEndpoint("https://localhost:8443")
    .useSSLAuthentication(true)
    .setUsername("my_user") // the ClickHouse user that accepts the client certificate
    .setClientCertificate("/path/to/client.crt")
    .setClientKey("/path/to/client.key")
    // Optionally provide the root CA certificate if the server uses a self-signed cert
    .setRootCertificate("/path/to/ca.crt")
    .build();
```

With SSL authentication, the client sends the username in the `X-ClickHouse-User` header. Always set the username. SSL authentication needs a client certificate, and you cannot set a password together with it.

### Server certificate verification
*Note: a trust store (`setSSLTrustStore`, `setSSLTrustStorePassword`, `setSSLTrustStoreType`) replaces `setRootCertificate`: the client uses it only to verify the server certificate. It does not hold the client certificate or key. You cannot set a trust store together with `setClientCertificate`. To use a trust store and a client certificate together, build your own `SSLContext` and set it with `setSSLContext`.*

---

## 4. Custom HTTP Headers

### Overview
For advanced or custom authentication proxies (such as OAuth gateways, custom API gateways, or specific ClickHouse HTTP handler configurations), you may need to pass custom authentication headers (e.g., `X-ClickHouse-Key`, or a custom `Authorization` scheme).

### Client Configuration
You can inject arbitrary HTTP headers into all requests made by the client using the builder's `httpHeader` method:

```java
Client client = new Client.Builder()
    .addEndpoint("https://localhost:8443")
    // Example: Passing a custom API key header
    .httpHeader("X-API-Key", "my_custom_api_key")
    // Example: Passing a custom Authorization header
    .httpHeader("Authorization", "CustomScheme my_token")
    .build();
```

--- 
## Migration from Client V1

When migrating from Client V1 (`clickhouse-client`) to Client V2 (`client-v2`), the configuration properties related to authentication have been unified under `ClientConfigProperties` and exposed directly on `Client.Builder`. You no longer need to use `ClickHouseCredentials` objects.

| Client V1 (`ClickHouseClientOption` / `ClickHouseCredentials`) | Client V2 (`ClientConfigProperties` / Builder methods) | Description |
|----------------------------------------------------------------|--------------------------------------------------------|-------------|
| `ClickHouseCredentials(user, password)`                        | `user`, `password` / `setUsername()`, `setPassword()`  | Basic auth. |
| `ClickHouseCredentials.fromAccessToken(token)`                 | `access_token` / `setAccessToken()`                    | Token auth. |
| `SSL` (`ssl`)                                                  | `https://` endpoint scheme                             | Enable TLS. In V2, the endpoint scheme selects TLS. For SSL (client certificate) authentication, use `ssl_authentication` / `useSSLAuthentication()` with `sslcert` and `ssl_key`. |
| `SSL_CERTIFICATE` (`sslcert`)                                  | `sslcert` / `setClientCertificate()`                   | Path to the client certificate. |
| `SSL_KEY` (`sslkey`)                                           | `ssl_key` / `setClientKey()`                           | Path to the client private key. |
| `SSL_ROOT_CERTIFICATE` (`sslrootcert`)                         | `sslrootcert` / `setRootCertificate()`                 | Path to the CA/Root certificate. |
| `TRUST_STORE` (`trust_store`)                                  | `trust_store` / `setSSLTrustStore()`                   | Path to the Trust Store. |
| `KEY_STORE_PASSWORD` (`key_store_password`)                    | `key_store_password` / `setSSLTrustStorePassword()`    | Password for the Trust/Key Store. |
| `KEY_STORE_TYPE` (`key_store_type`)                            | `key_store_type` / `setSSLTrustStoreType()`            | Type of the Trust/Key Store (e.g. JKS). |



---

## Summary

When configuring the client, ensure that you only provide the necessary credentials for a single authentication mechanism to avoid misconfiguration errors. The `CredentialsManager` inside `client-v2` validates that only one primary form of authentication (e.g. SSL Auth, Password, or Token) is actively used per client setup.