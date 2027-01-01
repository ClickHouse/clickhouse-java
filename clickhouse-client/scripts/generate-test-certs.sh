#!/usr/bin/env bash
# Makes the TLS test certificates and keys in clickhouse-client/src/test/resources again, and copies
# the files that the client-v2 and jdbc-v2 tests use to clickhouse-test-support/src/main/resources.
# See README.md in clickhouse-client/src/test/resources. It needs OpenSSL 3 and keytool.
# The private keys are test material only: they are public in this repository.
set -euo pipefail
cd "$(dirname "$0")/../src/test/resources"

DAYS=3650
CERTS=containers/clickhouse-server/certs
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

# Signs a certificate request with the CA. Arguments: request, certificate, extensions.
sign() {
    printf '%b' "$3" > "$TMP/ext.cnf"
    openssl x509 -req -in "$1" -out "$2" -days "$DAYS" -sha384 \
        -CA "$CERTS/marsnet_ca.crt" -CAkey "$CERTS/marsnet_ca.key" -CAserial "$TMP/ca.srl" -CAcreateserial \
        -extfile "$TMP/ext.cnf"
}

# CA: EC P-384. The server uses it to verify client certificates (caConfig).
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -out "$CERTS/marsnet_ca.key"
openssl req -new -key "$CERTS/marsnet_ca.key" -subj "/CN=localhost CA" -out "$TMP/ca.csr"
printf '%b' 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n' \
    > "$TMP/ca.cnf"
openssl x509 -req -in "$TMP/ca.csr" -out "$CERTS/marsnet_ca.crt" -days "$DAYS" -sha384 \
    -key "$CERTS/marsnet_ca.key" -extfile "$TMP/ca.cnf"

# Server: EC P-384, CN=localhost, SAN DNS:localhost only.
# Do not add IP:127.0.0.1: tests connect to 127.0.0.1 to get a host name mismatch.
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -out "$CERTS/localhost.key"
openssl req -new -key "$CERTS/localhost.key" -subj "/CN=localhost" -out "$TMP/localhost.csr"
sign "$TMP/localhost.csr" "$CERTS/localhost.crt" \
    'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost\nauthorityKeyIdentifier=keyid\n'

# Trust store (PKCS12, password iloveclickhouse) with the server certificate.
rm -f "$CERTS/KeyStore.jks"
keytool -importcert -noprompt -alias carrootalias -file "$CERTS/localhost.crt" \
    -keystore "$CERTS/KeyStore.jks" -storetype PKCS12 -storepass iloveclickhouse

# Client certificates: RSA 3072, unencrypted PKCS#8 ("BEGIN PRIVATE KEY"), because the PEM key
# loaders of the client read only RSA keys. CN=some_user and CN=me are the names that the server
# users match (users.d/users.xml, CREATE USER ... IDENTIFIED WITH ssl_certificate CN '...').
for name in some_user:some_user client:me; do
    file=${name%%:*}
    cn=${name##*:}
    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out "$file.key"
    openssl req -new -key "$file.key" -subj "/CN=$cn" -out "$TMP/$file.csr"
    sign "$TMP/$file.csr" "$file.crt" \
        'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\nauthorityKeyIdentifier=keyid\n'
done

# A separate RSA key for the PEM parser test (ClickHouseDefaultSslContextProviderTest).
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out pkey4test.pem

# The test server in Docker reads the files as another user: make them readable, as git checks them out.
chmod 644 "$CERTS"/marsnet_ca.* "$CERTS"/localhost.* "$CERTS/KeyStore.jks" some_user.* client.* pkey4test.pem

openssl verify -CAfile "$CERTS/marsnet_ca.crt" "$CERTS/localhost.crt" some_user.crt client.crt

# clickhouse-test-support has copies of the files that the client-v2 and jdbc-v2 tests use.
SUPPORT=../../../../clickhouse-test-support/src/main/resources
cp -p "$CERTS"/marsnet_ca.* "$CERTS"/localhost.* "$CERTS/KeyStore.jks" "$SUPPORT/$CERTS/"
cp -p some_user.* client.* "$SUPPORT/"
echo "Valid until: $(openssl x509 -in "$CERTS/marsnet_ca.crt" -noout -enddate)"
