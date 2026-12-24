package com.clickhouse.client.api.internal.oauth;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;

public class JwtUtilsTest {

    private static String buildJwt(String payloadJson, boolean padded) {
        Base64.Encoder encoder = padded ? Base64.getUrlEncoder() : Base64.getUrlEncoder().withoutPadding();
        String header = encoder.encodeToString("{\"alg\":\"RS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        String payload = encoder.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        return header + "." + payload + ".sig";
    }

    @DataProvider(name = "validJwtCases")
    public static Object[][] validJwtCases() {
        return new Object[][] {
                {buildJwt("{\"sub\":\"u\",\"exp\":1800000000}", false), Instant.ofEpochSecond(1800000000L)},
                {buildJwt("{\"sub\":\"u\",\"exp\":1800000000}", true), Instant.ofEpochSecond(1800000000L)},
                {buildJwt("{\"exp\":1800000000.75}", false), Instant.ofEpochSecond(1800000000L)},
                {buildJwt("{\"exp\":1.8e9}", false), Instant.ofEpochSecond(1800000000L)},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "validJwtCases")
    public void testExtractValidExpiry(String jwt, Instant expected) {
        Assert.assertEquals(JwtUtils.extractExpiry(jwt), expected);
    }

    @DataProvider(name = "nonExpiryCases")
    public static Object[][] nonExpiryCases() {
        return new Object[][] {
                {null},
                {""},
                {"opaque-token-without-dots"},
                {"only.one-dot"},
                {"a.b.c.d"},
                {".payload.sig"},
                {"hdr.!!!not-base64!!!.sig"},
                {buildJwt("{\"sub\":\"no-exp\"}", false)},
                {buildJwt("{\"exp\":\"1800000000\"}", false)},
                {buildJwt("{\"exp\":0}", false)},
                {buildJwt("{\"exp\":-100}", false)},
                {buildJwt("not-json", false)},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "nonExpiryCases")
    public void testOpaqueOrInvalidExpReturnsNull(String token) {
        Assert.assertNull(JwtUtils.extractExpiry(token));
    }
}
