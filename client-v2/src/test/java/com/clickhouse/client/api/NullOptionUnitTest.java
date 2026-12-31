package com.clickhouse.client.api;

import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.query.QueryResponse;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import org.apache.hc.core5.http.HttpHeaders;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * A {@code null} value in {@link Client.Builder#setOption(String, String)} means that the option is not set.
 */
public class NullOptionUnitTest {

    private WireMockServer mockServer;

    @BeforeMethod
    public void setUp() {
        mockServer = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        mockServer.start();
        mockServer.stubFor(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse().withStatus(200)));
    }

    @AfterMethod
    public void tearDown() {
        if (mockServer != null) {
            mockServer.stop();
        }
    }

    @Test(dataProvider = "optionsWithDefault")
    public void testNullOptionUsesDefault(ClientConfigProperties property) throws Exception {
        try (Client client = newClientBuilder().setPassword("secret").setOption(property.getKey(), null).build()) {
            Assert.assertEquals(client.getConfiguration().get(property.getKey()), property.getDefaultValue());
            executeQuery(client);
        }
    }

    @DataProvider(name = "optionsWithDefault")
    public static Object[][] optionsWithDefault() {
        return new Object[][]{
                {ClientConfigProperties.USE_SERVER_TIMEZONE},
                {ClientConfigProperties.ASYNC_OPERATIONS},
        };
    }

    @Test(dataProvider = "removedBearerToken")
    public void testNullBearerTokenIsNotSent(Consumer<Client.Builder> configure) throws Exception {
        Client.Builder builder = newClientBuilder().setPassword("secret");
        configure.accept(builder);
        try (Client client = builder.build()) {
            Assert.assertEquals(executeQuery(client).header(HttpHeaders.AUTHORIZATION).firstValue(),
                    "Basic ZGVmYXVsdDpzZWNyZXQ=");
        }
    }

    @DataProvider(name = "removedBearerToken")
    public static Object[][] removedBearerToken() {
        String bearerToken = ClientConfigProperties.BEARERTOKEN_AUTH.getKey();
        return new Object[][]{
                {(Consumer<Client.Builder>) b -> b.setOption(bearerToken, null)},
                {(Consumer<Client.Builder>) b -> b.setOption(bearerToken, "token").setOption(bearerToken, null)},
                {(Consumer<Client.Builder>) b -> b.useBearerTokenAuth(null)},
        };
    }

    @Test
    public void testNullBearerTokenKeepsOtherAccessToken() throws Exception {
        try (Client client = newClientBuilder().setAccessToken("Custom token")
                .setOption(ClientConfigProperties.BEARERTOKEN_AUTH.getKey(), null).build()) {
            Assert.assertEquals(executeQuery(client).header(HttpHeaders.AUTHORIZATION).firstValue(), "Custom token");
        }
    }

    private Client.Builder newClientBuilder() {
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default");
    }

    private LoggedRequest executeQuery(Client client) throws Exception {
        try (QueryResponse ignored = client.query("SELECT 1").get(10, TimeUnit.SECONDS)) {
            // only the request is checked
        }
        List<LoggedRequest> requests = mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl()));
        Assert.assertEquals(requests.size(), 1);
        return requests.get(0);
    }
}
