package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientFaultCause;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.auth.OAuthConfig;
import com.clickhouse.client.api.auth.OAuthTokenProvider;
import com.clickhouse.client.api.auth.Token;
import com.clickhouse.client.api.auth.TokenProvider;
import com.clickhouse.client.api.auth.TokenProviderFactory;
import com.clickhouse.client.api.http.ClickHouseHttpProto;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.DriverPropertyInfo;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.containing;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

public class OAuthTokenProviderJdbcTest {

    // RowBinaryWithNamesAndTypes response for: SELECT 1 (column "1", UInt8, value 1)
    private static final byte[] SELECT_ONE_ROW_BINARY = new byte[] {
            0x01, 0x01, 0x31, 0x05, 0x55, 0x49, 0x6e, 0x74, 0x38, 0x01
    };

    private WireMockServer oauthServer;
    private WireMockServer chServer;

    @BeforeMethod(groups = {"unit"})
    public void setUp() {
        oauthServer = new WireMockServer(WireMockConfiguration.options()
                .dynamicPort().notifier(new ConsoleNotifier(false)));
        chServer = new WireMockServer(WireMockConfiguration.options()
                .dynamicPort().notifier(new ConsoleNotifier(false)));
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

    private String jdbcUrl() {
        return "jdbc:clickhouse://127.0.0.1:" + chServer.port() + "/default";
    }

    private String oauthUrl(String path) {
        return "http://127.0.0.1:" + oauthServer.port() + path;
    }

    private Properties baseProps() {
        Properties props = new Properties();
        props.setProperty(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), "false");
        return props;
    }

    @Test(groups = {"unit"})
    public void testDriverConnectAndReactiveRefreshOn516() throws Exception {
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("jdbc-refresh")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"jdbc-tok-1\",\"expires_in\":3600}"))
                .willSetStateTo("refreshed"));
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("jdbc-refresh")
                .whenScenarioStateIs("refreshed")
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"jdbc-tok-2\",\"expires_in\":3600}")));

        // SELECT 1 fails with 516 on jdbc-tok-1, then succeeds on jdbc-tok-2 after refresh
        chServer.stubFor(post(anyUrl())
                .withHeader("Authorization", equalTo("Bearer jdbc-tok-1"))
                .withRequestBody(containing("SELECT 1"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: Authentication failed.")));
        chServer.stubFor(post(anyUrl())
                .withHeader("Authorization", equalTo("Bearer jdbc-tok-2"))
                .withRequestBody(containing("SELECT 1"))
                .willReturn(aResponse().withStatus(200).withBody(SELECT_ONE_ROW_BINARY)));

        OAuthConfig oauthConfig = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt-jdbc")
                .build();

        AtomicInteger closedCount = new AtomicInteger();
        TokenProviderFactory trackingFactory = () -> {
            OAuthTokenProvider delegate = new OAuthTokenProvider(oauthConfig);
            return new TokenProvider() {
                @Override
                public Token getToken() {
                    return delegate.getToken();
                }

                @Override
                public com.clickhouse.client.api.auth.AuthRefreshResult onAuthError(ServerException error, Token rejectedToken) {
                    return delegate.onAuthError(error, rejectedToken);
                }

                @Override
                public void close() {
                    closedCount.incrementAndGet();
                    delegate.close();
                }
            };
        };

        Properties props = baseProps();
        props.put(ClientConfigProperties.TOKEN_PROVIDER.getKey(), trackingFactory);

        Driver driver = new Driver();
        try (Connection conn = driver.connect(jdbcUrl(), props);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 1")) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(rs.getInt(1), 1);
            Assert.assertEquals(closedCount.get(), 0);
        }
        Assert.assertEquals(closedCount.get(), 1, "Connection.close() must close factory-created TokenProvider");
        oauthServer.verify(2, postRequestedFor(urlEqualTo("/oauth/token")));
    }

    @Test(groups = {"unit"})
    public void testSharedTokenProviderAcrossMultipleDataSourceConnections() throws Exception {
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("shared")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"shared-tok-1\",\"expires_in\":3600}"))
                .willSetStateTo("refreshed"));
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("shared")
                .whenScenarioStateIs("refreshed")
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"shared-tok-2\",\"expires_in\":3600}")));

        chServer.stubFor(post(anyUrl())
                .withHeader("Authorization", equalTo("Bearer shared-tok-1"))
                .withRequestBody(containing("SELECT 1"))
                .willReturn(aResponse().withStatus(401).withBody("Token expired at proxy")));
        chServer.stubFor(post(anyUrl())
                .withHeader("Authorization", equalTo("Bearer shared-tok-2"))
                .withRequestBody(containing("SELECT 1"))
                .willReturn(aResponse().withStatus(200).withBody(SELECT_ONE_ROW_BINARY)));

        OAuthConfig oauthConfig = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt-shared")
                .build();

        try (OAuthTokenProvider sharedProvider = new OAuthTokenProvider(oauthConfig)) {
            Properties props = baseProps();
            props.setProperty(ClientConfigProperties.SERVER_TIMEZONE.getKey(), "UTC");
            props.put(ClientConfigProperties.TOKEN_PROVIDER.getKey(), sharedProvider);

            DataSourceImpl ds = new DataSourceImpl(jdbcUrl(), props);

            // Connection 1 triggers HTTP 401 refresh and then closes; sharedProvider must remain open
            try (Connection c1 = ds.getConnection();
                 Statement s1 = c1.createStatement();
                 ResultSet rs1 = s1.executeQuery("SELECT 1")) {
                Assert.assertTrue(rs1.next());
                Assert.assertEquals(rs1.getInt(1), 1);
            }

            // Connection 2 immediately reuses the refreshed shared-tok-2 with no extra OAuth calls
            try (Connection c2 = ds.getConnection();
                 Statement s2 = c2.createStatement();
                 ResultSet rs2 = s2.executeQuery("SELECT 1")) {
                Assert.assertTrue(rs2.next());
                Assert.assertEquals(rs2.getInt(1), 1);
            }

            oauthServer.verify(2, postRequestedFor(urlEqualTo("/oauth/token")));
        }
    }

    @Test(groups = {"unit"})
    public void testSqlState28000OnAuthFailureAndNoRetryPolicy() throws Exception {
        // 1. Unrecoverable 516 (fails initial attempt + 1 auth retry) surfaces SQLSTATE 28000
        chServer.stubFor(post(anyUrl())
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: Authentication failed.")));

        TokenProvider alwaysBad = () -> new Token("bad-tok");
        Properties props = baseProps();
        props.put(ClientConfigProperties.TOKEN_PROVIDER.getKey(), alwaysBad);

        try (Connection conn = new ConnectionImpl(jdbcUrl(), props);
             Statement stmt = conn.createStatement()) {
            SQLException ex = Assert.expectThrows(SQLException.class, () -> stmt.executeQuery("SELECT 1"));
            Assert.assertEquals(ex.getSQLState(), ExceptionUtils.SQL_STATE_INVALID_AUTHORIZATION);
            Assert.assertEquals(ex.getErrorCode(), ServerException.AUTHENTICATION_FAILED);
        }
        chServer.verify(2, postRequestedFor(anyUrl()));

        // 2. With client_retry_on_failures=None, first statement fails with SQLSTATE 28000 while refreshing for next
        chServer.resetAll();
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("no-retry")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-a\",\"expires_in\":3600}"))
                .willSetStateTo("next"));
        oauthServer.stubFor(post(urlEqualTo("/oauth/token"))
                .inScenario("no-retry")
                .whenScenarioStateIs("next")
                .willReturn(aResponse().withStatus(200)
                        .withBody("{\"access_token\":\"tok-b\",\"expires_in\":3600}")));

        chServer.stubFor(post(anyUrl())
                .withHeader("Authorization", equalTo("Bearer tok-a"))
                .willReturn(aResponse().withStatus(403)
                        .withHeader(ClickHouseHttpProto.HEADER_EXCEPTION_CODE, "516")
                        .withBody("Code: 516. DB::Exception: Authentication failed.")));
        chServer.stubFor(post(anyUrl())
                .withHeader("Authorization", equalTo("Bearer tok-b"))
                .willReturn(aResponse().withStatus(200).withBody(SELECT_ONE_ROW_BINARY)));

        OAuthConfig cfg = OAuthConfig.builder()
                .tokenUrl(oauthUrl("/oauth/token"))
                .refreshToken("rt")
                .build();

        Properties stmtProps = baseProps();
        stmtProps.setProperty(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(), ClientFaultCause.None.name());
        stmtProps.put(ClientConfigProperties.TOKEN_PROVIDER.getKey(), OAuthTokenProvider.factory(cfg));

        try (Connection conn = new ConnectionImpl(jdbcUrl(), stmtProps);
             Statement stmt = conn.createStatement()) {
            SQLException queryEx = Assert.expectThrows(SQLException.class, () -> stmt.executeQuery("SELECT 1"));
            Assert.assertEquals(queryEx.getSQLState(), ExceptionUtils.SQL_STATE_INVALID_AUTHORIZATION);
            Assert.assertEquals(queryEx.getErrorCode(), ServerException.AUTHENTICATION_FAILED);

            // Subsequent query uses refreshed tok-b
            try (ResultSet rs = stmt.executeQuery("SELECT 1")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt(1), 1);
            }
        }
    }

    @Test(groups = {"unit"})
    public void testDriverPropertyInfoIncludesTokenProviderAndRejectsStringValue() throws Exception {
        Driver driver = new Driver();
        DriverPropertyInfo[] infos = driver.getPropertyInfo(jdbcUrl(), new Properties());
        boolean found = false;
        for (DriverPropertyInfo info : infos) {
            if (ClientConfigProperties.TOKEN_PROVIDER.getKey().equals(info.name)) {
                found = true;
                Assert.assertNotNull(info.description);
                Assert.assertFalse(info.description.trim().isEmpty());
                break;
            }
        }
        Assert.assertTrue(found, "Driver.getPropertyInfo() must include token_provider");

        Properties badProps = new Properties();
        badProps.setProperty(ClientConfigProperties.TOKEN_PROVIDER.getKey(), "not-a-provider");
        Assert.expectThrows(SQLException.class, () -> driver.connect(jdbcUrl(), badProps));
        Assert.expectThrows(SQLException.class,
                () -> driver.connect(jdbcUrl() + "?token_provider=not-a-provider", new Properties()));
    }
}
