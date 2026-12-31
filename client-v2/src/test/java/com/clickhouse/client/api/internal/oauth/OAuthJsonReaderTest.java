package com.clickhouse.client.api.internal.oauth;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.Map;

public class OAuthJsonReaderTest {

    @Test(groups = {"unit"})
    public void testParsesValidOAuthObject() {
        String json = "{\"access_token\":\"tok_1\\/a\\\"b\\u0041\",\"refresh_token\":\"rt_2\","
                + "\"expires_in\":3600,\"active\":true,\"revoked\":false,\"extra\":null,"
                + "\"nested_obj\":{\"a\":[1,{\"b\":\"c\"},true,null]},\"nested_arr\":[[],{\"x\":1.5e2}]}";
        Map<String, Object> parsed = OAuthJsonReader.parseTopLevelObject(json);
        Assert.assertEquals(parsed.get("access_token"), "tok_1/a\"bA");
        Assert.assertEquals(parsed.get("refresh_token"), "rt_2");
        Assert.assertEquals(parsed.get("expires_in"), Long.valueOf(3600L));
        Assert.assertEquals(parsed.get("active"), Boolean.TRUE);
        Assert.assertEquals(parsed.get("revoked"), Boolean.FALSE);
        Assert.assertNull(parsed.get("extra"));
        Assert.assertNull(parsed.get("nested_obj"));
        Assert.assertNull(parsed.get("nested_arr"));
    }

    @Test(groups = {"unit"})
    public void testEmptyObjectAndNumbers() {
        Assert.assertTrue(OAuthJsonReader.parseTopLevelObject(" { } ").isEmpty());
        Map<String, Object> nums = OAuthJsonReader.parseTopLevelObject(
                "{\"int\":0,\"neg\":-42,\"flt\":1.5,\"sci\":1.7e9}");
        Assert.assertEquals(nums.get("int"), Long.valueOf(0L));
        Assert.assertEquals(nums.get("neg"), Long.valueOf(-42L));
        Assert.assertEquals(((Number) nums.get("flt")).doubleValue(), 1.5d);
        Assert.assertEquals(((Number) nums.get("sci")).doubleValue(), 1.7e9d);
    }

    @DataProvider(name = "malformedJson")
    public static Object[][] malformedJson() {
        String secret = "super-secret-token-value-999";
        return new Object[][] {
                {null, secret},
                {"", secret},
                {"[]", secret},
                {"{\"access_token\":\"" + secret + "\"", secret},
                {"{\"access_token\":\"" + secret + "\",}", secret},
                {"{\"access_token\":\"" + secret + "\"} trailing", secret},
                {"{\"access_token\":\"bad\\xescape-" + secret + "\"}", secret},
                {"{\"access_token\":\"raw\nnewline-" + secret + "\"}", secret},
                {"{\"n\":01,\"s\":\"" + secret + "\"}", secret},
                {"{\"n\":1.,\"s\":\"" + secret + "\"}", secret},
                {"{\"a\":[1,2,\"unclosed-" + secret + "\"}", secret},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "malformedJson")
    public void testMalformedJsonRejectedWithoutLeakingBody(String json, String secret) {
        IllegalArgumentException ex = Assert.expectThrows(IllegalArgumentException.class,
                () -> OAuthJsonReader.parseTopLevelObject(json));
        Assert.assertFalse(ex.getMessage().contains(secret),
                "Malformed JSON error must not echo input body: " + ex.getMessage());
    }
}
