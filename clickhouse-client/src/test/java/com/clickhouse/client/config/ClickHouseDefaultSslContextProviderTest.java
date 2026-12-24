package com.clickhouse.client.config;

import com.clickhouse.data.ClickHouseUtils;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import java.io.FileNotFoundException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.Callable;

public class ClickHouseDefaultSslContextProviderTest {
    static String readTestResource(String name) throws Exception {
        try (InputStream in = ClickHouseUtils.getFileInputStream(name)) {
            return new String(in.readAllBytes(), StandardCharsets.US_ASCII);
        }
    }

    @Test(groups = { "unit" })
    public void testGetAlgorithm() {
        Assert.assertEquals(ClickHouseDefaultSslContextProvider.getAlgorithm("", null), null);
        Assert.assertEquals(ClickHouseDefaultSslContextProvider.getAlgorithm("---BEGIN ", "x"), "x");
        Assert.assertEquals(ClickHouseDefaultSslContextProvider.getAlgorithm("---BEGIN PRIVATE KEY---", "x"), "x");
        Assert.assertEquals(ClickHouseDefaultSslContextProvider.getAlgorithm("---BEGIN  PRIVATE KEY---", "x"), "x");
        Assert.assertEquals(ClickHouseDefaultSslContextProvider.getAlgorithm("-----BEGIN RSA PRIVATE KEY-----", ""),
                "RSA");
    }

    @Test(groups = { "unit" })
    public void testGetPrivateKey() throws Exception {
        // openssl genpkey -out pkey4test.pem -algorithm RSA -pkeyopt rsa_keygen_bits:2048
        Assert.assertNotNull(ClickHouseDefaultSslContextProvider.getPrivateKey("pkey4test.pem"));
    }

    @Test(groups = { "unit" })
    public void testGetCertificateInputStream() throws Exception {
        String pemContent = readTestResource("client.crt");
        try (InputStream in = ClickHouseDefaultSslContextProvider.getCertificateInputStream(pemContent)) {
            byte[] buffer = new byte[pemContent.length()];
            int read = in.read(buffer);
            Assert.assertEquals(new String(buffer, 0, read, StandardCharsets.US_ASCII), pemContent);
        }

        try (InputStream in = ClickHouseDefaultSslContextProvider.getCertificateInputStream("client.crt")) {
            Assert.assertTrue(in.read() != -1);
        }

        Assert.assertThrows(FileNotFoundException.class,
                () -> ClickHouseDefaultSslContextProvider.getCertificateInputStream("non-existent.crt"));
    }

    @Test(groups = { "unit" })
    public void testGetPrivateKeyFromPemContent() throws Exception {
        PrivateKey fromFile = ClickHouseDefaultSslContextProvider.getPrivateKey("pkey4test.pem");
        PrivateKey fromContent = ClickHouseDefaultSslContextProvider
                .getPrivateKey(readTestResource("pkey4test.pem"));
        Assert.assertEquals(fromContent, fromFile);
        Assert.assertEquals(fromContent.getAlgorithm(), fromFile.getAlgorithm());
        Assert.assertEquals(fromContent.getFormat(), fromFile.getFormat());
        Assert.assertEquals(fromContent.getEncoded(), fromFile.getEncoded());
    }

    static String pem(String label, byte[] der) {
        return "-----BEGIN " + label + "-----\n"
                + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der)
                + "\n-----END " + label + "-----\n";
    }

    static KeyPair generateKeyPair(String algorithm, int keySize) {
        KeyPairGenerator generator;
        try {
            generator = KeyPairGenerator.getInstance(algorithm);
        } catch (NoSuchAlgorithmException e) {
            throw new SkipException("The JVM cannot generate " + algorithm + " keys");
        }
        if (keySize > 0) {
            generator.initialize(keySize);
        }
        return generator.generateKeyPair();
    }

    /** The privateKey field of a PKCS#8 key: a PKCS#1 key for RSA, a SEC1 key for EC. */
    static byte[] innerKey(PrivateKey key) {
        byte[] der = key.getEncoded();
        int[] pos = { 0 };
        derElement(der, pos, true); // PrivateKeyInfo
        derElement(der, pos, false); // version
        derElement(der, pos, false); // privateKeyAlgorithm
        int end = derElement(der, pos, true); // privateKey
        return Arrays.copyOfRange(der, pos[0], end);
    }

    /** Moves {@code pos[0]} to the content of the DER element (enter) or after it, and returns the content end. */
    static int derElement(byte[] der, int[] pos, boolean enter) {
        int p = pos[0] + 1;
        int length = der[p++] & 0xff;
        if (length > 0x7f) {
            int count = length & 0x7f;
            length = 0;
            while (count-- > 0) {
                length = (length << 8) | (der[p++] & 0xff);
            }
        }
        pos[0] = enter ? p : p + length;
        return p + length;
    }

    @DataProvider
    public static Object[][] pkcs8Keys() {
        return new Object[][] {
                // key algorithm, key size (0: no size), PEM label
                { "RSA", 2048, "PRIVATE KEY" },
                { "RSA", 2048, "RSA PRIVATE KEY" },
                { "EC", 384, "PRIVATE KEY" },
                // the workaround of #1589 keeps working
                { "EC", 384, "EC PRIVATE KEY" },
                // the algorithm comes from the key, not from the label
                { "EC", 384, "RSA PRIVATE KEY" },
                { "RSASSA-PSS", 2048, "PRIVATE KEY" },
                { "DSA", 2048, "PRIVATE KEY" },
                { "Ed25519", 0, "PRIVATE KEY" },
                { "Ed448", 0, "PRIVATE KEY" },
                { "ML-DSA-65", 0, "PRIVATE KEY" },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "pkcs8Keys")
    public void testGetPrivateKeyTakesTheAlgorithmFromTheKey(String algorithm, int keySize, String label)
            throws Exception {
        PrivateKey expected = generateKeyPair(algorithm, keySize).getPrivate();

        PrivateKey key = ClickHouseDefaultSslContextProvider.getPrivateKey(pem(label, expected.getEncoded()));

        Assert.assertEquals(key.getAlgorithm(), expected.getAlgorithm());
        Assert.assertEquals(key.getEncoded(), expected.getEncoded());
    }

    /**
     * The result of reading a key: its algorithm and encoding, or the class of the exception.
     */
    private static String outcome(Callable<PrivateKey> read) {
        try {
            PrivateKey key = read.call();
            return key.getAlgorithm() + ":" + Base64.getEncoder().encodeToString(key.getEncoded());
        } catch (Exception e) {
            return e.getClass().getName();
        }
    }

    private static void assertReadWithTheLabelAlgorithm(String label, String algorithm, byte[] der) {
        Assert.assertEquals(outcome(() -> ClickHouseDefaultSslContextProvider.getPrivateKey(pem(label, der))),
                outcome(() -> KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(der))),
                label);
    }

    @Test(groups = { "unit" })
    public void testGetPrivateKeyUsesTheLabelForKeysThatAreNotPkcs8() throws Exception {
        // a PKCS#1 or SEC1 key ("traditional" OpenSSL format) goes to the KeyFactory of the label, as before:
        // the JDK providers reject it, another provider (for example Bouncy Castle) can read it
        assertReadWithTheLabelAlgorithm("RSA PRIVATE KEY", "RSA",
                innerKey(generateKeyPair("RSA", 2048).getPrivate()));
        assertReadWithTheLabelAlgorithm("EC PRIVATE KEY", "EC",
                innerKey(generateKeyPair("EC", 384).getPrivate()));

        // an encrypted PKCS#8 key (EncryptedPrivateKeyInfo, PBES2) fails as before
        byte[] encrypted = { 0x30, 0x11, 0x30, 0x0b, 0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7,
                0x0d, 0x01, 0x05, 0x0d, 0x04, 0x02, 0x00, 0x00 };
        Assert.assertThrows(NoSuchAlgorithmException.class,
                () -> ClickHouseDefaultSslContextProvider.getPrivateKey(pem("ENCRYPTED PRIVATE KEY", encrypted)));
    }

    @DataProvider
    public static Object[][] malformedKeys() {
        return new Object[][] {
                // the first bytes of an RSA key
                { Arrays.copyOf(generateKeyPair("RSA", 2048).getPrivate().getEncoded(), 40) },
                // a length longer than the data
                { new byte[] { 0x30, (byte) 0x84, 0x7f, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x02, 0x01, 0x00 } },
                // an object identifier that does not end
                { new byte[] { 0x30, 0x0c, 0x02, 0x01, 0x00, 0x30, 0x03, 0x06, 0x01, (byte) 0x81, 0x04, 0x02, 0x00,
                        0x00 } },
                // an empty object identifier
                { new byte[] { 0x30, 0x0b, 0x02, 0x01, 0x00, 0x30, 0x02, 0x06, 0x00, 0x04, 0x02, 0x00, 0x00 } },
                { new byte[0] },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "malformedKeys")
    public void testGetPrivateKeyRejectsMalformedKeys(byte[] der) {
        Assert.assertThrows(InvalidKeySpecException.class,
                () -> ClickHouseDefaultSslContextProvider.getPrivateKey(pem("PRIVATE KEY", der)));
    }

    @Test(groups = { "unit" })
    public void testGetPrivateKeyNamesAnUnknownAlgorithm() {
        // PKCS#8 with the algorithm 1.2.3.4, which no JVM provider has
        byte[] der = { 0x30, 0x0e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2a, 0x03, 0x04, 0x04, 0x02, 0x00,
                0x00 };

        NoSuchAlgorithmException e = Assert.expectThrows(NoSuchAlgorithmException.class,
                () -> ClickHouseDefaultSslContextProvider.getPrivateKey(pem("PRIVATE KEY", der)));
        Assert.assertTrue(e.getMessage().contains("1.2.3.4"), e.getMessage());
    }

    @Test(groups = { "unit" })
    public void testGetKeyStoreWithEcKey() throws Exception {
        // an EC key and a self-signed certificate from keytool
        Path dir = Files.createTempDirectory("ec-key");
        Path p12 = dir.resolve("ec.p12");
        char[] password = "changeit".toCharArray();
        try {
            Process keytool = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "keytool")
                    .toString(), "-genkeypair", "-alias", "k", "-keyalg", "EC", "-keysize", "384", "-dname", "CN=test",
                    "-validity", "1", "-storetype", "PKCS12", "-keystore", p12.toString(), "-storepass", "changeit",
                    "-keypass", "changeit").redirectErrorStream(true).start();
            Assert.assertEquals(keytool.waitFor(), 0, new String(keytool.getInputStream().readAllBytes(),
                    StandardCharsets.US_ASCII));
            KeyStore source = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(p12)) {
                source.load(in, password);
            }
            String cert = pem("CERTIFICATE", source.getCertificate("k").getEncoded());
            String key = pem("PRIVATE KEY", source.getKey("k", password).getEncoded());

            KeyStore keyStore = new ClickHouseDefaultSslContextProvider().getKeyStore(cert, key);
            Assert.assertEquals(keyStore.getKey("key", null).getAlgorithm(), "EC");
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keyStore, null);
            SSLContext.getInstance("TLS").init(kmf.getKeyManagers(), null, null);
        } finally {
            Files.deleteIfExists(p12);
            Files.deleteIfExists(dir);
        }
    }

    @Test(groups = { "unit" })
    public void testGetKeyStoreFromPemContent() throws Exception {
        ClickHouseDefaultSslContextProvider provider = new ClickHouseDefaultSslContextProvider();

        KeyStore trustStore = provider.getKeyStore(readTestResource("client.crt"), null);
        Assert.assertNotNull(trustStore.getCertificate("cert1"));

        KeyStore keyStore = provider.getKeyStore(readTestResource("some_user.crt"),
                readTestResource("some_user.key"));
        Assert.assertNotNull(keyStore.getKey("key", null));
    }
}