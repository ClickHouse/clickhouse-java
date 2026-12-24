package com.clickhouse.client.api.auth;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.ClientFaultCause;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.http.ClickHouseHttpProto;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.containing;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;

public class OAuthTokenProviderTest {

    private WireMockServer oauthServer;
    private WireMockServer chServer;

    @BeforeMethod(groups = {"unit"})
    public void setUp() {
        oauthServer = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        chServer = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        oauthServer.start();
        chServer.start();
    }

    @AfterMethod(groups = {"unit"})
    public void tearDown() {
        if (oauthServer != null) {
            oauthServer.stop();
        }
        if (chServer != null) {
            chServer.stop();
        }
    }

    private static String jwtWithExp(long epochSeconds) {
        Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        String hdr = enc.encodeToString("{\"alg\":\"RS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        String pay = enc.encodeToString(("{\"exp\":" + epochSeconds + "}").getBytes(StandardCharsets.UTF_8));
        return hdr + "." + pay + ".sig";
    }

    private String oauthUrl(String path) {
        return "http://127.0.0.1:" + oauthServer.port() + path;
    }

    private String chUrl() {
        return "http://127.0.0.1:" + chServer.port();
    }

    @Test(groups = {"unit"})
    public void testModeARefreshTokenGrantAndRotation() {
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("rotate")
                .whenScenarioStateIs(Scenario.STARTED)
                .withRequestBody(containing("grant_type=refresh_token"))
                .withRequestBody(containing("refresh_token=rt-1"))
                .withRequestBody(containing("client_id=cid-1"))
                .withRequestBody(containing("client_secret=csec-1"))
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"at-1\",\"refresh_token\":\"rt-2\",\"expires_in\":3600}"))
                .willSetStateTo("rotated"));

        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("rotate")
                .whenScenarioStateIs("rotated")
                .withRequestBody(containing("refresh_token=rt-2"))
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"at-2\",\"expires_in\":3600}")));

        OAuthConfig config = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt-1")
                .clientId("cid-1")
                .clientSecret("csec-1")
                .build();

        try (OAuthTokenProvider provider = new OAuthTokenProvider(config)) {
            Token t1 = provider.getToken();
            Assert.assertEquals(t1.getValue(), "at-1");
            Assert.assertNotNull(t1.getExpiresAt());
            Assert.assertEquals(provider.getToken().getValue(), "at-1");
            oauthServer.verify(1, postRequestedFor(urlEqualTo("/oauth/token")));

            AuthRefreshResult refreshed = provider.onAuthError(
                    new ServerException(ServerException.AUTHENTICATION_FAILED, "expired", 403, ""), t1);
            Assert.assertTrue(refreshed.shouldRetry());
            Assert.assertEquals(refreshed.getToken().getValue(), "at-2");
            oauthServer.verify(2, postRequestedFor(urlEqualTo("/oauth/token")));
        }
    }

    @Test(groups = {"unit"})
    public void testModeBCloudTokenExchange() {
        long exp = Instant.now().plusSeconds(600).getEpochSecond();
        String dbJwt = jwtWithExp(exp);

        oauthServer.stubFor(post(urlEqualTo("/.api/auth/tokenExchange"))
                .withHeader("Authorization", equalTo("Bearer idp-at-1"))
                .withRequestBody(equalTo("{\"hostname\":\"svc.us-east-1.aws.clickhouse.cloud\"}"))
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"token\":\"" + dbJwt + "\"}")));

        OAuthConfig config = OAuthConfig.builder()
                .accessToken("idp-at-1")
                .serviceHostname("SVC.us-east-1.aws.clickhouse.cloud.")
                .tokenExchangeUrl(oauthUrl("/.api/auth/tokenExchange"))
                .build();

        try (OAuthTokenProvider provider = new OAuthTokenProvider(config)) {
            Token token = provider.getToken();
            Assert.assertEquals(token.getValue(), dbJwt);
            Assert.assertEquals(token.getExpiresAt(), Instant.ofEpochSecond(exp));
        }
    }

    @Test(groups = {"unit"})
    public void testModeCComposedRefreshAndExchangeWith401Recovery() {
        long exp = Instant.now().plusSeconds(600).getEpochSecond();
        String dbJwt = jwtWithExp(exp);

        // First exchange with initial IdP token fails with 401 -> triggers Mode A refresh -> retry exchange succeeds
        oauthServer.stubFor(post(urlEqualTo("/.api/auth/tokenExchange"))
                .withHeader("Authorization", equalTo("Bearer stale-idp-at"))
                .willReturn(aResponse().withStatus(401).withBody("{\"error\":\"invalid_token\"}")));

        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .withRequestBody(containing("refresh_token=rt-composed"))
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"fresh-idp-at\",\"expires_in\":3600}")));

        oauthServer.stubFor(post(urlEqualTo("/.api/auth/tokenExchange"))
                .withHeader("Authorization", equalTo("Bearer fresh-idp-at"))
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"token\":\"" + dbJwt + "\"}")));

        OAuthConfig config = OAuthConfig.builder()
                .accessToken("stale-idp-at")
                .refreshToken("rt-composed")
                .tokenUrl(oauthUrl("/oauth/token"))
                .tokenExchangeUrl(oauthUrl("/.api/auth/tokenExchange"))
                .serviceHostname("svc.clickhouse.cloud")
                .build();

        try (OAuthTokenProvider provider = new OAuthTokenProvider(config)) {
            Token token = provider.getToken();
            Assert.assertEquals(token.getValue(), dbJwt);
            oauthServer.verify(1, postRequestedFor(urlEqualTo("/oauth/token")));
            oauthServer.verify(2, postRequestedFor(urlEqualTo("/.api/auth/tokenExchange")));
        }
    }

    @Test(groups = {"unit"})
    public void testRefreshWithinDefault30sLeadTimeAndGracefulFailureBeforeExpiry() {
        // First token expires in 20s (inside default 30s lead time), second token expires in 3600s
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("proactive")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"short-tok\",\"expires_in\":20}"))
                .willSetStateTo("fail-once"));

        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("proactive")
                .whenScenarioStateIs("fail-once")
                .willReturn(aResponse().withStatus(503).withBody("{\"error\":\"temporarily_unavailable\"}"))
                .willSetStateTo("recover"));

        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("proactive")
                .whenScenarioStateIs("recover")
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"long-tok\",\"expires_in\":3600}")));

        OAuthConfig config = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt")
                .build();

        try (OAuthTokenProvider provider = new OAuthTokenProvider(config)) {
            Assert.assertEquals(provider.getToken().getValue(), "short-tok");
            // Within 30s lead time: refresh fails with 503, but token is not expired yet -> returns short-tok
            Assert.assertEquals(provider.getToken().getValue(), "short-tok");
            // Next call succeeds with long-tok
            Assert.assertEquals(provider.getToken().getValue(), "long-tok");
            // Outside 30s lead time -> cached
            Assert.assertEquals(provider.getToken().getValue(), "long-tok");
            oauthServer.verify(3, postRequestedFor(urlEqualTo("/oauth/token")));
        }
    }

    @Test(groups = {"unit"})
    public void testAutoRefreshTaskCallsGetTokenAndRecoversAfterTransientFailure() throws Exception {
        // Token expires in 20s (within default 30s lead time): background task calls getToken(),
        // survives a transient 503, refreshes to long-lived bg-tok-2, and stops cleanly on close().
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("bg")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"bg-tok-1\",\"expires_in\":20}"))
                .willSetStateTo("transient-fail"));

        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("bg")
                .whenScenarioStateIs("transient-fail")
                .willReturn(aResponse().withStatus(503).withBody("{\"error\":\"temporarily_unavailable\"}"))
                .willSetStateTo("second"));

        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("bg")
                .whenScenarioStateIs("second")
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"bg-tok-2\",\"expires_in\":3600}")));

        OAuthConfig config = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt")
                .autoRefreshInterval(Duration.ofMillis(100))
                .build();

        OAuthTokenProvider provider = new OAuthTokenProvider(config);
        try {
            Assert.assertEquals(provider.getToken().getValue(), "bg-tok-1");
            long deadline = System.currentTimeMillis() + 5000L;
            while (System.currentTimeMillis() < deadline && !"bg-tok-2".equals(provider.getToken().getValue())) {
                Thread.sleep(50L);
            }
            Assert.assertEquals(provider.getToken().getValue(), "bg-tok-2");
        } finally {
            provider.close();
        }
        Assert.expectThrows(IllegalStateException.class, provider::getToken);
    }

    @Test(groups = {"unit"})
    public void testReactiveRefreshOn516WithClientQueryIdAndNoSecondRetry() throws Exception {
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("reactive")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-expired\",\"expires_in\":3600}"))
                .willSetStateTo("refreshed"));

        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("reactive")
                .whenScenarioStateIs("refreshed")
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-fresh\",\"expires_in\":3600}")));

        // ClickHouse rejects tok-expired with 516 and NO X-ClickHouse-Query-Id header, even though client sent query_id
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-expired"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: Authentication failed. (AUTHENTICATION_FAILED)")));

        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-fresh"))
                .willReturn(aResponse().withStatus(200)
                        .withHeader(ClickHouseHttpProto.HEADER_QUERY_ID, "srv-qid-ok")
                        .withBody("1\n")));

        OAuthConfig config = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt")
                .build();

        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .setTokenProvider(OAuthTokenProvider.factory(config))
                .build()) {
            QuerySettings settings = new QuerySettings()
                    .setQueryId("client-generated-qid-1")
                    .setFormat(ClickHouseFormat.TabSeparated);
            try (QueryResponse resp = client.query("SELECT 1", settings).get(10, TimeUnit.SECONDS)) {
                Assert.assertEquals(resp.getQueryId(), "srv-qid-ok");
            }
            oauthServer.verify(2, postRequestedFor(urlEqualTo("/oauth/token")));
            chServer.verify(2, postRequestedFor(urlPathEqualTo("/")));
        }

        // Verify a second 516 on retry stops and throws ServerException (no infinite loop)
        chServer.resetAll();
        oauthServer.resetAll();
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"always-bad\",\"expires_in\":3600}")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: Authentication failed.")));

        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .setTokenProvider(OAuthTokenProvider.factory(config))
                .build()) {
            ServerException thrown = Assert.expectThrows(ServerException.class,
                    () -> client.query("SELECT 1", new QuerySettings().setFormat(ClickHouseFormat.TabSeparated))
                            .get(10, TimeUnit.SECONDS));
            Assert.assertEquals(thrown.getCode(), ServerException.AUTHENTICATION_FAILED);
            // Initial attempt + 1 auth retry = 2 ClickHouse requests
            chServer.verify(2, postRequestedFor(urlPathEqualTo("/")));
        }
    }

    @Test(groups = {"unit"})
    public void testOperationLevelRetryPolicyAndCustomSpiRefreshOnly() throws Exception {
        AtomicReference<String> current = new AtomicReference<>("tok-1");
        AtomicInteger authErrors = new AtomicInteger();
        TokenProvider refreshOnlyProvider = new TokenProvider() {
            @Override
            public Token getToken() {
                return new Token(current.get());
            }

            @Override
            public AuthRefreshResult onAuthError(ServerException error, Token rejectedToken) {
                authErrors.incrementAndGet();
                current.set("tok-2");
                return AuthRefreshResult.refreshOnly(new Token("tok-2"));
            }
        };

        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-1"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: expired.")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-2"))
                .willReturn(aResponse().withStatus(200).withBody("1\n")));

        // SPI returns refreshOnly -> first query does NOT retry, second query uses refreshed tok-2
        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .setTokenProvider(refreshOnlyProvider)
                .build()) {
            Assert.expectThrows(ServerException.class,
                    () -> client.query("SELECT 1", new QuerySettings().setFormat(ClickHouseFormat.TabSeparated))
                            .get(10, TimeUnit.SECONDS));
            Assert.assertEquals(authErrors.get(), 1);
            chServer.verify(1, postRequestedFor(urlPathEqualTo("/")));

            try (QueryResponse resp = client.query("SELECT 1",
                    new QuerySettings().setFormat(ClickHouseFormat.TabSeparated)).get(10, TimeUnit.SECONDS)) {
                Assert.assertNotNull(resp);
            }
            chServer.verify(2, postRequestedFor(urlPathEqualTo("/")));
        }

        // Operation-level ClientFaultCause.None disables retry even when SPI returns retryWith
        chServer.resetAll();
        current.set("tok-1");
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-1"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: expired.")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-2"))
                .willReturn(aResponse().withStatus(200).withBody("1\n")));

        TokenProvider retryProvider = new TokenProvider() {
            @Override
            public Token getToken() {
                return new Token(current.get());
            }

            @Override
            public AuthRefreshResult onAuthError(ServerException error, Token rejectedToken) {
                current.set("tok-2");
                return AuthRefreshResult.retryWith(new Token("tok-2"));
            }
        };

        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .setTokenProvider(retryProvider)
                .build()) {
            QuerySettings noRetrySettings = new QuerySettings()
                    .setFormat(ClickHouseFormat.TabSeparated);
            noRetrySettings.setOption(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(),
                    Collections.singletonList(ClientFaultCause.None));

            Assert.expectThrows(ServerException.class,
                    () -> client.query("SELECT 1", noRetrySettings).get(10, TimeUnit.SECONDS));
            chServer.verify(1, postRequestedFor(urlPathEqualTo("/")));

            // Subsequent request uses tok-2
            try (QueryResponse resp = client.query("SELECT 1",
                    new QuerySettings().setFormat(ClickHouseFormat.TabSeparated)).get(10, TimeUnit.SECONDS)) {
                Assert.assertNotNull(resp);
            }
            chServer.verify(2, postRequestedFor(urlPathEqualTo("/")));
        }
    }

    @Test(groups = {"unit"})
    public void testHttp401And403RefreshAndRetryAndRespectMaxRetries() throws Exception {
        // HTTP 401 and HTTP 403 (without X-ClickHouse-Exception-Code) both refresh and retry once when AuthFailed is configured
        for (int status : new int[] {401, 403}) {
            oauthServer.resetAll();
            chServer.resetAll();
            oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                    .inScenario("http" + status)
                    .whenScenarioStateIs(Scenario.STARTED)
                    .willReturn(aResponse().withStatus(200)
                            .withBody("{\"access_token\":\"tok-old\",\"expires_in\":3600}"))
                    .willSetStateTo("next"));
            oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                    .inScenario("http" + status)
                    .whenScenarioStateIs("next")
                    .willReturn(aResponse().withStatus(200)
                            .withBody("{\"access_token\":\"tok-new\",\"expires_in\":3600}")));

            chServer.stubFor(post(urlPathEqualTo("/"))
                    .withHeader("Authorization", equalTo("Bearer tok-old"))
                    .willReturn(aResponse().withStatus(status).withBody("Rejected by gateway")));
            chServer.stubFor(post(urlPathEqualTo("/"))
                    .withHeader("Authorization", equalTo("Bearer tok-new"))
                    .willReturn(aResponse().withStatus(200).withBody("1\n")));

            OAuthConfig config = OAuthConfig.builder()
                    .tokenUrl(oauthUrl("/oauth/token"))
                    .refreshToken("rt")
                    .build();

            try (Client client = new Client.Builder()
                    .addEndpoint(chUrl())
                    .setTokenProvider(OAuthTokenProvider.factory(config))
                    .build()) {
                try (QueryResponse resp = client.query("SELECT 1",
                        new QuerySettings().setFormat(ClickHouseFormat.TabSeparated)).get(10, TimeUnit.SECONDS)) {
                    Assert.assertNotNull(resp);
                }
                chServer.verify(2, postRequestedFor(urlPathEqualTo("/")));
                oauthServer.verify(2, postRequestedFor(urlEqualTo("/oauth/token")));
            }
        }

        // Auth retry counts toward configured maxRetries: with maxRetries=0 it refreshes for next request but does not retry
        oauthServer.resetAll();
        chServer.resetAll();
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("zero-retry")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-old\",\"expires_in\":3600}"))
                .willSetStateTo("next"));
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("zero-retry")
                .whenScenarioStateIs("next")
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-new\",\"expires_in\":3600}")));

        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-old"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: expired.")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-new"))
                .willReturn(aResponse().withStatus(200).withBody("1\n")));

        OAuthConfig config = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt")
                .build();

        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .setMaxRetries(0)
                .setTokenProvider(OAuthTokenProvider.factory(config))
                .build()) {
            Assert.expectThrows(ServerException.class,
                    () -> client.query("SELECT 1", new QuerySettings().setFormat(ClickHouseFormat.TabSeparated))
                            .get(10, TimeUnit.SECONDS));
            chServer.verify(1, postRequestedFor(urlPathEqualTo("/")));
            oauthServer.verify(2, postRequestedFor(urlEqualTo("/oauth/token")));

            // Next request uses tok-new
            try (QueryResponse resp = client.query("SELECT 1",
                    new QuerySettings().setFormat(ClickHouseFormat.TabSeparated)).get(10, TimeUnit.SECONDS)) {
                Assert.assertNotNull(resp);
            }
            chServer.verify(2, postRequestedFor(urlPathEqualTo("/")));
        }

        // Explicit retryOnFailures without AuthFailed does not retry on 516 (regardless of builder call order)
        chServer.resetAll();
        oauthServer.resetAll();
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("no-auth-cause")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-old\",\"expires_in\":3600}"))
                .willSetStateTo("next"));
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("no-auth-cause")
                .whenScenarioStateIs("next")
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-new\",\"expires_in\":3600}")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-old"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: expired.")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-new"))
                .willReturn(aResponse().withStatus(200).withBody("1\n")));

        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .retryOnFailures(ClientFaultCause.NoHttpResponse)
                .setTokenProvider(OAuthTokenProvider.factory(config))
                .build()) {
            Assert.expectThrows(ServerException.class,
                    () -> client.query("SELECT 1", new QuerySettings().setFormat(ClickHouseFormat.TabSeparated))
                            .get(10, TimeUnit.SECONDS));
            chServer.verify(1, postRequestedFor(urlPathEqualTo("/")));
        }
    }

    @Test(groups = {"unit"})
    public void testInsertFollowsOperationPolicyAndPerOperationAuthHeaderOverride() throws Exception {
        AtomicReference<String> current = new AtomicReference<>("tok-1");
        AtomicInteger authErrors = new AtomicInteger();
        TokenProvider provider = new TokenProvider() {
            @Override
            public Token getToken() {
                return new Token(current.get());
            }

            @Override
            public AuthRefreshResult onAuthError(ServerException error, Token rejectedToken) {
                authErrors.incrementAndGet();
                current.set("tok-2");
                return AuthRefreshResult.retryWith(new Token("tok-2"));
            }
        };

        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-1"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: expired.")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-2"))
                .willReturn(aResponse().withStatus(200).withBody("")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer custom-override"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: custom header rejected.")));

        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .setTokenProvider(provider)
                .build()) {
            // Per-operation Authorization override does NOT invoke TokenProvider.onAuthError
            QuerySettings overrideSettings = new QuerySettings().setFormat(ClickHouseFormat.TabSeparated);
            overrideSettings.httpHeader("Authorization", "Bearer custom-override");
            Assert.expectThrows(ServerException.class,
                    () -> client.query("SELECT 1", overrideSettings).get(10, TimeUnit.SECONDS));
            Assert.assertEquals(authErrors.get(), 0);

            // Insert with default policy (includes AuthFailed) retries once with resettable ByteArrayInputStream
            ByteArrayInputStream data = new ByteArrayInputStream("1\n".getBytes(StandardCharsets.UTF_8));
            try (InsertResponse resp = client.insert("t", data, ClickHouseFormat.TabSeparated,
                    new InsertSettings()).get(10, TimeUnit.SECONDS)) {
                Assert.assertNotNull(resp);
            }
            Assert.assertEquals(authErrors.get(), 1);
        }
    }

    @Test(groups = {"unit"})
    public void testAsyncOperationsDoesNotBlockCallerThreadOnFirstTokenFetch() throws Exception {
        CountDownLatch insideGetToken = new CountDownLatch(1);
        CountDownLatch releaseGetToken = new CountDownLatch(1);

        TokenProvider slowProvider = () -> {
            insideGetToken.countDown();
            try {
                releaseGetToken.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new Token("async-tok");
        };

        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer async-tok"))
                .willReturn(aResponse().withStatus(200).withBody("1\n")));

        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .setTokenProvider(slowProvider)
                .useAsyncRequests(true)
                .build()) {
            // Must return immediately without blocking on slowProvider.getToken()
            CompletableFuture<QueryResponse> future = client.query("SELECT 1",
                    new QuerySettings().setFormat(ClickHouseFormat.TabSeparated));
            Assert.assertTrue(insideGetToken.await(5, TimeUnit.SECONDS),
                    "getToken() should execute on async executor thread");
            Assert.assertFalse(future.isDone());
            releaseGetToken.countDown();
            try (QueryResponse resp = future.get(5, TimeUnit.SECONDS)) {
                Assert.assertNotNull(resp);
            }
        }
    }

    @Test(groups = {"unit"})
    public void testConcurrent516StormTriggersSingleOAuthRefresh() throws Exception {
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("storm")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-old\",\"expires_in\":3600}"))
                .willSetStateTo("refreshing"));

        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("storm")
                .whenScenarioStateIs("refreshing")
                .willReturn(aResponse().withStatus(200)
                        .withFixedDelay(150)
                        .withBody("{\"access_token\":\"tok-new\",\"expires_in\":3600}")));

        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-old"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: expired.")));
        chServer.stubFor(post(urlPathEqualTo("/"))
                .withHeader("Authorization", equalTo("Bearer tok-new"))
                .willReturn(aResponse().withStatus(200).withBody("1\n")));

        OAuthConfig config = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt")
                .build();

        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try (Client client = new Client.Builder()
                .addEndpoint(chUrl())
                .setTokenProvider(OAuthTokenProvider.factory(config))
                .build()) {
            // Prime initial token so all threads start with tok-old
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await(5, TimeUnit.SECONDS);
                    try (QueryResponse resp = client.query("SELECT 1",
                            new QuerySettings().setFormat(ClickHouseFormat.TabSeparated)).get(10, TimeUnit.SECONDS)) {
                        Assert.assertNotNull(resp);
                    }
                    return null;
                }));
            }
            Assert.assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }
            // Exactly 1 initial fetch + 1 deduplicated refresh = 2 total OAuth calls
            oauthServer.verify(2, postRequestedFor(urlEqualTo("/oauth/token")));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test(groups = {"unit"})
    public void testSecurityCrossOriginRedirectOversizedBodyAndErrorSanitization() {
        String secretBody = "secret-internal-payload-xyz-987";

        // 1. Cross-origin redirect rejected
        oauthServer.stubFor(post(urlEqualTo("/redirect"))
                .willReturn(aResponse().withStatus(302)
                        .withHeader("Location", "https://evil.example.com/steal?token=leak")));

        OAuthConfig redirectCfg = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/redirect"))
                .refreshToken("rt-secret-val")
                .build();
        try (OAuthTokenProvider provider = new OAuthTokenProvider(redirectCfg)) {
            ClientException ex = Assert.expectThrows(ClientException.class, provider::getToken);
            Assert.assertTrue(ex.getMessage().contains("cross-origin redirect"), ex.getMessage());
            Assert.assertFalse(ex.getMessage().contains("evil.example.com"));
            Assert.assertFalse(ex.getMessage().contains("rt-secret-val"));
        }

        // 2. HTTP 400 extracts only known RFC 6749 error code, never raw body or secrets
        oauthServer.stubFor(post(urlEqualTo("/error400"))
                .willReturn(aResponse().withStatus(400)
                        .withBody("{\"error\":\"invalid_grant\",\"error_description\":\"" + secretBody + "\"}")));
        OAuthConfig errCfg = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/error400"))
                .refreshToken("rt-secret-val")
                .build();
        try (OAuthTokenProvider provider = new OAuthTokenProvider(errCfg)) {
            ClientException ex = Assert.expectThrows(ClientException.class, provider::getToken);
            Assert.assertTrue(ex.getMessage().contains("invalid_grant"), ex.getMessage());
            Assert.assertFalse(ex.getMessage().contains(secretBody), ex.getMessage());
            Assert.assertFalse(ex.getMessage().contains("rt-secret-val"), ex.getMessage());
            Assert.assertFalse(ex.getMessage().contains("/error400"), ex.getMessage());
        }

        // 3. Oversized response (> 1 MiB) rejected cleanly
        byte[] huge = new byte[1024 * 1024 + 64];
        java.util.Arrays.fill(huge, (byte) 'a');
        oauthServer.stubFor(post(urlEqualTo("/huge"))
                .willReturn(aResponse().withStatus(200).withBody(huge)));
        OAuthConfig hugeCfg = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/huge"))
                .refreshToken("rt-secret-val")
                .build();
        try (OAuthTokenProvider provider = new OAuthTokenProvider(hugeCfg)) {
            ClientException ex = Assert.expectThrows(ClientException.class, provider::getToken);
            Assert.assertTrue(ex.getMessage().contains("maximum allowed size"), ex.getMessage());
        }
    }

    @Test(groups = {"unit"})
    public void testOAuthHttpClientDoesNotEmitWireLogsAtDebug() throws Exception {
        String canaryRefresh = "canary-refresh-secret-777";
        String canaryAccess = "canary-access-secret-888";
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"" + canaryAccess + "\",\"expires_in\":3600}")));

        org.slf4j.Logger wireLogger = org.slf4j.LoggerFactory.getLogger("org.apache.hc.client5.http.wire");
        java.lang.reflect.Field levelField = wireLogger.getClass().getDeclaredField("currentLogLevel");
        levelField.setAccessible(true);
        int previousLevel = levelField.getInt(wireLogger);
        levelField.setInt(wireLogger, org.slf4j.spi.LocationAwareLogger.DEBUG_INT);

        java.io.PrintStream originalErr = System.err;
        java.io.ByteArrayOutputStream captured = new java.io.ByteArrayOutputStream();
        try {
            System.setErr(new java.io.PrintStream(captured, true, StandardCharsets.UTF_8.name()));
            OAuthConfig cfg = OAuthConfig.builder()
                    .tokenUrl(oauthUrl("/oauth/token"))
                    .refreshToken(canaryRefresh)
                    .build();
            try (OAuthTokenProvider provider = new OAuthTokenProvider(cfg)) {
                Assert.assertEquals(provider.getToken().getValue(), canaryAccess);
            }
        } finally {
            System.setErr(originalErr);
            levelField.setInt(wireLogger, previousLevel);
        }
        String stderr = new String(captured.toByteArray(), StandardCharsets.UTF_8);
        Assert.assertFalse(stderr.contains(canaryRefresh), "OAuth refresh token leaked to logs");
        Assert.assertFalse(stderr.contains(canaryAccess), "OAuth access token leaked to logs");
        Assert.assertFalse(stderr.contains("org.apache.hc.client5.http.wire"), "Wire logger must remain silent");
    }
}
