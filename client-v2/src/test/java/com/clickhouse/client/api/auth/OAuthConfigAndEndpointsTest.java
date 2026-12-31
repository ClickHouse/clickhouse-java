package com.clickhouse.client.api.auth;

import com.clickhouse.client.api.ClientMisconfigurationException;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.time.Duration;

public class OAuthConfigAndEndpointsTest {

    @DataProvider(name = "cloudHosts")
    public static Object[][] cloudHosts() {
        return new Object[][] {
                {"abc.us-east-1.aws.clickhouse.cloud",
                        CloudOAuthEndpoints.PRODUCTION_TOKEN_EXCHANGE_URL},
                {"ABC.EU-WEST-1.AWS.CLICKHOUSE.CLOUD.",
                        CloudOAuthEndpoints.PRODUCTION_TOKEN_EXCHANGE_URL},
                {"svc.clickhouse-staging.com", null},
                {"svc.clickhouse-dev.com.", null},
                {"clickhouse.cloud", null},
                {"my-host.internal.example.com", null},
                {"https://abc.clickhouse.cloud:8443", null},
                {"", null},
                {null, null},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "cloudHosts")
    public void testCloudOAuthEndpointResolution(String hostname, String expectedUrl) {
        Assert.assertEquals(CloudOAuthEndpoints.resolveTokenExchangeUrl(hostname), expectedUrl);
    }

    @Test(groups = {"unit"})
    public void testValidConfigurationsAndRedactedToString() {
        OAuthConfig modeA = OAuthConfig.builder()
                .tokenUrl("https://idp.example.com/oauth/token")
                .refreshToken("rt-secret-1")
                .clientId("cid")
                .clientSecret("csec-secret-2")
                .refreshLeadTime(Duration.ofSeconds(30))
                .autoRefreshInterval(Duration.ofSeconds(15))
                .build();
        Assert.assertNotNull(modeA.getTokenUrl());
        Assert.assertNull(modeA.getTokenExchangeUrl());
        Assert.assertEquals(modeA.getRefreshLeadTime(), Duration.ofSeconds(30));
        Assert.assertEquals(modeA.getAutoRefreshInterval(), Duration.ofSeconds(15));
        Assert.assertFalse(modeA.toString().contains("rt-secret-1"));
        Assert.assertFalse(modeA.toString().contains("csec-secret-2"));

        OAuthConfig modeBCloud = OAuthConfig.builder()
                .accessToken("at-secret-3")
                .serviceHostname("MySvc.us-east-1.aws.clickhouse.cloud.")
                .build();
        Assert.assertEquals(modeBCloud.getServiceHostname(), "mysvc.us-east-1.aws.clickhouse.cloud");
        Assert.assertEquals(modeBCloud.getTokenExchangeUrl().toString(),
                "https://console-api-internal.clickhouse.cloud/.api/auth/tokenExchange");
        Assert.assertFalse(modeBCloud.toString().contains("at-secret-3"));

        OAuthConfig modeBCustom = OAuthConfig.builder()
                .accessToken("at-secret-4")
                .serviceHostname("svc.clickhouse-staging.com")
                .tokenExchangeUrl("https://console-api-internal.clickhouse-staging.com/.api/auth/tokenExchange")
                .build();
        Assert.assertEquals(modeBCustom.getTokenExchangeUrl().toString(),
                "https://console-api-internal.clickhouse-staging.com/.api/auth/tokenExchange");

        // Loopback HTTP allowed for local tests
        OAuthConfig loopback = OAuthConfig.builder()
                .tokenUrl("http://127.0.0.1:8080/token")
                .refreshToken("rt")
                .build();
        Assert.assertEquals(loopback.getTokenUrl().toString(), "http://127.0.0.1:8080/token");

        Token tok = new Token("raw-secret-token");
        Assert.assertFalse(tok.toString().contains("raw-secret-token"));
    }

    @DataProvider(name = "invalidConfigs")
    public static Object[][] invalidConfigs() {
        return new Object[][] {
                // Nothing set
                {(Runnable) () -> OAuthConfig.builder().build()},
                // Negative refreshLeadTime
                {(Runnable) () -> OAuthConfig.builder()
                        .tokenUrl("https://idp.example.com/token").refreshToken("rt")
                        .refreshLeadTime(Duration.ofSeconds(-5)).build()},
                // Non-HTTPS non-loopback URL
                {(Runnable) () -> OAuthConfig.builder()
                        .tokenUrl("http://idp.example.com/token").refreshToken("rt").build()},
                {(Runnable) () -> OAuthConfig.builder()
                        .accessToken("at").serviceHostname("svc.example.com")
                        .tokenExchangeUrl("http://exchange.example.com/tokenExchange").build()},
                // URL with embedded userinfo
                {(Runnable) () -> OAuthConfig.builder()
                        .tokenUrl("https://user:pass@idp.example.com/token").refreshToken("rt").build()},
                // Refresh token without tokenUrl and vice versa
                {(Runnable) () -> OAuthConfig.builder().refreshToken("rt").build()},
                {(Runnable) () -> OAuthConfig.builder().tokenUrl("https://idp.example.com/token").build()},
                // Access token on non-Cloud host without explicit exchange URL
                {(Runnable) () -> OAuthConfig.builder()
                        .accessToken("at").serviceHostname("db.internal.corp").build()},
                // Exchange URL without serviceHostname
                {(Runnable) () -> OAuthConfig.builder()
                        .accessToken("at").tokenExchangeUrl("https://ex.example.com/tokenExchange").build()},
                // serviceHostname with scheme/port
                {(Runnable) () -> OAuthConfig.builder()
                        .accessToken("at").serviceHostname("https://svc.clickhouse.cloud:8443").build()},
                // Control characters in tokens
                {(Runnable) () -> OAuthConfig.builder()
                        .tokenUrl("https://idp.example.com/token").refreshToken("bad\r\ntoken").build()},
                {(Runnable) () -> OAuthConfig.builder()
                        .accessToken("bad\u0000token").serviceHostname("svc.clickhouse.cloud").build()},
                // Non-positive autoRefreshInterval
                {(Runnable) () -> OAuthConfig.builder()
                        .tokenUrl("https://idp.example.com/token").refreshToken("rt")
                        .autoRefreshInterval(Duration.ZERO).build()},
                {(Runnable) () -> OAuthConfig.builder()
                        .tokenUrl("https://idp.example.com/token").refreshToken("rt")
                        .autoRefreshInterval(Duration.ofSeconds(-1)).build()},
                // Non-positive request timeout
                {(Runnable) () -> OAuthConfig.builder()
                        .tokenUrl("https://idp.example.com/token").refreshToken("rt")
                        .requestTimeout(Duration.ZERO).build()},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "invalidConfigs")
    public void testInvalidOAuthConfigRejected(Runnable builderCall) {
        Assert.expectThrows(ClientMisconfigurationException.class, builderCall::run);
    }

    @Test(groups = {"unit"})
    public void testInvalidTokenValueRejected() {
        Assert.expectThrows(IllegalArgumentException.class, () -> new Token(null));
        Assert.expectThrows(IllegalArgumentException.class, () -> new Token("   "));
        Assert.expectThrows(IllegalArgumentException.class, () -> new Token("abc\ndef"));
        Assert.expectThrows(IllegalArgumentException.class, () -> new Token("abc\u007fdef"));
    }
}
