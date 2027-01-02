- **[client-v1, jdbc-v1]** Fixed a client key (`sslkey`) that is not an RSA key: an EC, Ed25519 or other PKCS#8 key
  under `BEGIN PRIVATE KEY` failed with `Invalid RSA private key`, because the client took the key algorithm from the
  PEM label and used the default algorithm (`sslkeyalg`, RSA) for this label. The client now takes the algorithm from
  the algorithm identifier in the PKCS#8 key: RSA, RSASSA-PSS, EC, DSA, Ed25519, Ed448 and ML-DSA keys load if the
  JVM supports the algorithm (Java 8 and 11 do not support Ed25519, Ed448 and ML-DSA). A PKCS#8 key under another
  label, for example `BEGIN EC PRIVATE KEY`, still loads. The description of `sslkey` no longer says RSA.
  (https://github.com/ClickHouse/clickhouse-java/issues/1589)
