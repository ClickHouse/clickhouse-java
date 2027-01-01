# TLS test certificates

The tests of `clickhouse-client`, `clickhouse-http-client`, `clickhouse-jdbc` and `clickhouse-r2dbc` use
these files from the test jar of `clickhouse-client`. The tests of `client-v2` and `jdbc-v2` use copies in
`clickhouse-test-support/src/main/resources`. The private keys are test material only: they are public in
this repository. Never use them outside the tests.

All certificates are valid until December 2036. To make all of them again, and the copies in
`clickhouse-test-support`, run this from the root of the repository (it needs OpenSSL 3 and `keytool`):

```bash
clickhouse-client/scripts/generate-test-certs.sh
```

| File | What it is | Used by |
|---|---|---|
| `containers/clickhouse-server/certs/marsnet_ca.key`, `marsnet_ca.crt` | CA, EC P-384, `CN=localhost CA` | The test server: `caConfig` verifies client certificates. It signs all the certificates below. |
| `containers/clickhouse-server/certs/localhost.key`, `localhost.crt` | Server certificate, EC P-384, `CN=localhost`, SAN `DNS:localhost` | The test server (`certificateFile`, `privateKeyFile`). The tests use `localhost.crt` as the root certificate. |
| `containers/clickhouse-server/certs/KeyStore.jks` | PKCS12 trust store (password `iloveclickhouse`), alias `carrootalias` with `localhost.crt` | The trust store tests |
| `some_user.key`, `some_user.crt` | Client certificate, RSA 3072, `CN=some_user` | mTLS and SSL authentication tests (`IDENTIFIED WITH ssl_certificate CN 'some_user'`) |
| `client.key`, `client.crt` | Client certificate, RSA 3072, `CN=me` | Certificate parsing tests. Its name matches the `ssl_certificates` of the user `me` in `containers/clickhouse-server/users.d/users.xml`. |
| `pkey4test.pem` | RSA 3072 private key | The PEM key parsing test |

Rules for the files:
- The server certificate has no `IP:127.0.0.1` in its SAN: tests connect to `127.0.0.1` to get a host
  name mismatch.
- The client keys are RSA, in unencrypted PKCS#8 (`-----BEGIN PRIVATE KEY-----`), because the PEM key
  loaders of the client read only RSA keys.
- The test server does not accept SSL 3, TLS 1.0 and TLS 1.1 (`disableProtocols` in
  `containers/clickhouse-server/config.d/custom_config.xml` and
  `containers/clickhouse-cluster/config.d/custom_config.xml`).
