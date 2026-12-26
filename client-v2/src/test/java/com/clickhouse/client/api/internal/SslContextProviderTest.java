package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.Client;
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.concurrent.Callable;

public class SslContextProviderTest {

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
    static byte[] innerKey(PrivateKey key) throws Exception {
        return PrivateKeyInfo.getInstance(key.getEncoded()).parsePrivateKey().toASN1Primitive().getEncoded();
    }

    @DataProvider
    public static Object[][] pkcs8Keys() {
        return new Object[][]{
                // key algorithm, key size (0: no size), PEM label
                {"RSA", 2048, "PRIVATE KEY"},
                {"RSA", 2048, "RSA PRIVATE KEY"},
                {"EC", 384, "PRIVATE KEY"},
                // the workaround of #1589 keeps working
                {"EC", 384, "EC PRIVATE KEY"},
                // the algorithm comes from the key, not from the label
                {"EC", 384, "RSA PRIVATE KEY"},
                {"RSASSA-PSS", 2048, "PRIVATE KEY"},
                {"DSA", 2048, "PRIVATE KEY"},
                {"Ed25519", 0, "PRIVATE KEY"},
                {"Ed448", 0, "PRIVATE KEY"},
                {"ML-DSA-65", 0, "PRIVATE KEY"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "pkcs8Keys")
    public void testGetPrivateKeyTakesTheAlgorithmFromTheKey(String algorithm, int keySize, String label)
            throws Exception {
        PrivateKey expected = generateKeyPair(algorithm, keySize).getPrivate();

        PrivateKey key = SslContextProvider.getPrivateKey(pem(label, expected.getEncoded()));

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
        Assert.assertEquals(outcome(() -> SslContextProvider.getPrivateKey(pem(label, der))),
                outcome(() -> KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(der))),
                label);
    }

    @Test(groups = {"unit"})
    public void testGetPrivateKeyUsesTheLabelForKeysThatAreNotPkcs8() throws Exception {
        // a PKCS#1 or SEC1 key ("traditional" OpenSSL format) goes to the KeyFactory of the label, as before:
        // the JDK providers reject it, another provider (for example Bouncy Castle) can read it
        assertReadWithTheLabelAlgorithm("RSA PRIVATE KEY", "RSA",
                innerKey(generateKeyPair("RSA", 2048).getPrivate()));
        assertReadWithTheLabelAlgorithm("EC PRIVATE KEY", "EC",
                innerKey(generateKeyPair("EC", 384).getPrivate()));

        // an encrypted PKCS#8 key (EncryptedPrivateKeyInfo, PBES2) fails as before: see #3834
        byte[] encrypted = {0x30, 0x11, 0x30, 0x0b, 0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7,
                0x0d, 0x01, 0x05, 0x0d, 0x04, 0x02, 0x00, 0x00};
        Assert.assertThrows(NoSuchAlgorithmException.class,
                () -> SslContextProvider.getPrivateKey(pem("ENCRYPTED PRIVATE KEY", encrypted)));
    }

    @DataProvider
    public static Object[][] malformedKeys() {
        return new Object[][]{
                // the first bytes of an RSA key
                {Arrays.copyOf(generateKeyPair("RSA", 2048).getPrivate().getEncoded(), 40)},
                // a length longer than the data
                {new byte[]{0x30, (byte) 0x84, 0x7f, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0x02, 0x01, 0x00}},
                // an object identifier that does not end
                {new byte[]{0x30, 0x0c, 0x02, 0x01, 0x00, 0x30, 0x03, 0x06, 0x01, (byte) 0x81, 0x04, 0x02, 0x00, 0x00}},
                // an empty object identifier
                {new byte[]{0x30, 0x0b, 0x02, 0x01, 0x00, 0x30, 0x02, 0x06, 0x00, 0x04, 0x02, 0x00, 0x00}},
                {new byte[0]},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "malformedKeys")
    public void testGetPrivateKeyRejectsMalformedKeys(byte[] der) {
        Assert.assertThrows(InvalidKeySpecException.class,
                () -> SslContextProvider.getPrivateKey(pem("PRIVATE KEY", der)));
    }

    @Test(groups = {"unit"})
    public void testGetPrivateKeyNamesAnUnknownAlgorithm() {
        // PKCS#8 with the algorithm 1.2.3.4, which no JVM provider has
        byte[] der = {0x30, 0x0e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2a, 0x03, 0x04, 0x04, 0x02, 0x00, 0x00};

        NoSuchAlgorithmException e = Assert.expectThrows(NoSuchAlgorithmException.class,
                () -> SslContextProvider.getPrivateKey(pem("PRIVATE KEY", der)));
        Assert.assertTrue(e.getMessage().contains("1.2.3.4"), e.getMessage());
    }

    static X509Certificate selfSignedCertificate(KeyPair keyPair, String signatureAlgorithm) throws Exception {
        X500Name name = new X500Name("CN=test");
        Date now = new Date();
        return new JcaX509CertificateConverter().getCertificate(new JcaX509v3CertificateBuilder(name,
                BigInteger.ONE, new Date(now.getTime() - 60_000L), new Date(now.getTime() + 86_400_000L), name,
                keyPair.getPublic())
                .build(new JcaContentSignerBuilder(signatureAlgorithm).build(keyPair.getPrivate())));
    }

    @Test(groups = {"unit"})
    public void testSslContextWithEcClientKey() throws Exception {
        KeyPair keyPair = generateKeyPair("EC", 384);
        String cert = pem("CERTIFICATE", selfSignedCertificate(keyPair, "SHA384withECDSA").getEncoded());
        String key = pem("PRIVATE KEY", keyPair.getPrivate().getEncoded());

        SslContextProvider provider = new SslContextProvider();
        KeyStore keyStore = provider.getKeyStore(cert, key);
        Assert.assertEquals(keyStore.getKey("key", null).getAlgorithm(), "EC");
        Assert.assertNotNull(provider.builder().clientCertificate(cert, key).build());

        try (Client client = new Client.Builder().addEndpoint("https://localhost:8443").setUsername("default")
                .setClientCertificate(cert).setClientKey(key).build()) {
            Assert.assertNotNull(client);
        }
    }
}
