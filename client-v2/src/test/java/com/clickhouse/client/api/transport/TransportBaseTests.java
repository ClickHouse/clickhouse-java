package com.clickhouse.client.api.transport;


import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientFaultCause;
import com.clickhouse.client.api.ConnectionInitiationException;
import com.clickhouse.client.api.DataStreamWriter;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.TransportException;
import com.clickhouse.client.api.command.CommandResponse;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.observability.DefaultSpanRecorder;
import com.clickhouse.client.api.observability.Span;
import com.clickhouse.client.api.observability.SpanRecorder;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.http.Fault;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseFormat;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.NoHttpResponseException;
import org.testcontainers.utility.ThrowingFunction;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;

@Test(groups = {"integration"})
public class TransportBaseTests extends BaseIntegrationTest {

    private static final String RETRYABLE_BODY =
            "Code: 202. DB::Exception: Too many simultaneous queries. (TOO_MANY_SIMULTANEOUS_QUERIES)";
    private static final int RETRYABLE_CODE = 202;

    private static final String NON_RETRYABLE_BODY =
            "Code: 62. DB::Exception: Syntax error. (SYNTAX_ERROR)";
    private static final int NON_RETRYABLE_CODE = 62;

    private WireMockServer startMockServer() {
        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();
        return mockServer;
    }

    private Client mockServerClient(WireMockServer mockServer, int maxRetries, ClientFaultCause... retryOn) {
        Client.Builder builder = new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressClientRequest(false)
                .compressServerResponse(false)
                .setMaxRetries(maxRetries);
        if (retryOn.length > 0) {
            builder.retryOnFailures(retryOn);
        }
        return builder.build();
    }

    /**
     * A retryable server error on the first attempt should be retried and the following successful
     * response should be returned. Covers the retry branch of the operation loop
     * ({@code shouldRetry(...)} == true) and recovery on the next node.
     */
    @Test(groups = {"integration"}, dataProvider = "operationProvider")
    public void testRetriesAndSucceedsAfterRetryableServerError(String operation,
                                                                ThrowingFunction<Client, Void> function) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();

        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("Retry")
                .whenScenarioStateIs(STARTED)
                .willSetStateTo("Recovered")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_SERVICE_UNAVAILABLE)
                        .withHeader("X-ClickHouse-Exception-Code", String.valueOf(RETRYABLE_CODE))
                        .withBody(RETRYABLE_BODY)).build());

        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("Retry")
                .whenScenarioStateIs("Recovered")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        try (Client client = mockServerClient(mockServer, 1)) {
            function.apply(client);
        } catch (Exception e) {
            Assert.fail("[" + operation + "] should have recovered after a retry", e);
        } finally {
            mockServer.stop();
        }

        Assert.assertEquals(mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(), 2,
                "[" + operation + "] expected one failed attempt followed by a successful retry");
    }

    /**
     * When the server keeps returning a retryable error the operation should be retried
     * {@code maxRetries} times and then fail by re-throwing the last captured exception.
     * Covers the final throw of the operation loop ({@code throw lastException}).
     */
    @Test(groups = {"integration"}, dataProvider = "operationProvider")
    public void testThrowsAfterExhaustingRetries(String operation,
                                                 ThrowingFunction<Client, Void> function) {
        if (isCloud()) {
            return; // mocked server
        }

        int maxRetries = 2;
        WireMockServer mockServer = startMockServer();

        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_SERVICE_UNAVAILABLE)
                        .withHeader("X-ClickHouse-Exception-Code", String.valueOf(RETRYABLE_CODE))
                        .withBody(RETRYABLE_BODY)).build());

        try (Client client = mockServerClient(mockServer, maxRetries)) {
            function.apply(client);
            Assert.fail("[" + operation + "] expected exception after exhausting retries");
        } catch (ServerException e) {
            Assert.assertEquals(e.getCode(), RETRYABLE_CODE);
        } catch (Exception e) {
            Assert.fail("[" + operation + "] unexpected exception type", e);
        } finally {
            mockServer.stop();
        }

        Assert.assertEquals(mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(), maxRetries + 1,
                "[" + operation + "] expected initial attempt plus " + maxRetries + " retries");
    }

    /**
     * A non-retryable server error should be re-thrown immediately without consuming any of the
     * configured retries. Covers the {@code else { throw lastException; }} branch.
     */
    @Test(groups = {"integration"}, dataProvider = "operationProvider")
    public void testThrowsImmediatelyWhenNotRetryable(String operation,
                                                      ThrowingFunction<Client, Void> function) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();

        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_BAD_REQUEST)
                        .withHeader("X-ClickHouse-Exception-Code", String.valueOf(NON_RETRYABLE_CODE))
                        .withBody(NON_RETRYABLE_BODY)).build());

        try (Client client = mockServerClient(mockServer, 3)) {
            function.apply(client);
            Assert.fail("[" + operation + "] expected exception for non-retryable error");
        } catch (ServerException e) {
            Assert.assertEquals(e.getCode(), NON_RETRYABLE_CODE);
        } catch (Exception e) {
            Assert.fail("[" + operation + "] unexpected exception type", e);
        } finally {
            mockServer.stop();
        }

        Assert.assertEquals(mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(), 1,
                "[" + operation + "] a non-retryable error must not be retried");
    }

    /**
     * When retries are disabled ({@link ClientFaultCause#None}) even an otherwise retryable error
     * must be re-thrown on the first attempt. Covers the {@code else { throw lastException; }}
     * branch when {@code shouldRetry(...)} returns {@code false} because of the configuration.
     */
    @Test(groups = {"integration"}, dataProvider = "operationProvider")
    public void testRetriesDisabledThrowsImmediately(String operation,
                                                     ThrowingFunction<Client, Void> function) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();

        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_SERVICE_UNAVAILABLE)
                        .withHeader("X-ClickHouse-Exception-Code", String.valueOf(RETRYABLE_CODE))
                        .withBody(RETRYABLE_BODY)).build());

        try (Client client = mockServerClient(mockServer, 3, ClientFaultCause.None)) {
            function.apply(client);
            Assert.fail("[" + operation + "] expected exception when retries are disabled");
        } catch (ServerException e) {
            Assert.assertEquals(e.getCode(), RETRYABLE_CODE);
        } catch (Exception e) {
            Assert.fail("[" + operation + "] unexpected exception type", e);
        } finally {
            mockServer.stop();
        }

        Assert.assertEquals(mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(), 1,
                "[" + operation + "] retries are disabled, no retry expected");
    }

    @DataProvider(name = "timeoutExceededRetryProvider")
    public static Object[][] timeoutExceededRetryProvider() {
        List<Object[]> cases = new ArrayList<>();
        for (Object[] op : operationProvider()) {
            cases.add(new Object[]{op[0], op[1], new ClientFaultCause[0], false});
            cases.add(new Object[]{op[0], op[1], new ClientFaultCause[]{ClientFaultCause.ServerTimeoutExceeded}, true});
            cases.add(new Object[]{op[0], op[1], new ClientFaultCause[]{ClientFaultCause.ServerRetryable}, false});
        }
        return cases.toArray(new Object[0][]);
    }

    /**
     * Server error {@code TIMEOUT_EXCEEDED} is retried only when {@link ClientFaultCause#ServerTimeoutExceeded}
     * is among the retry causes. It is not in the default list and {@link ClientFaultCause#ServerRetryable}
     * does not cover it.
     */
    @Test(groups = {"integration"}, dataProvider = "timeoutExceededRetryProvider")
    public void testTimeoutExceededRetriedOnlyForItsFaultCause(String operation,
                                                               ThrowingFunction<Client, Void> function,
                                                               ClientFaultCause[] retryOn, boolean expectRetry) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("Timeout")
                .whenScenarioStateIs(STARTED)
                .willSetStateTo("Recovered")
                .willReturn(timeoutExceededResponse()).build());
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("Timeout")
                .whenScenarioStateIs("Recovered")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        Integer errorCode = null;
        try (Client client = mockServerClient(mockServer, 1, retryOn)) {
            function.apply(client);
        } catch (ServerException e) {
            errorCode = e.getCode();
        } catch (Exception e) {
            Assert.fail("[" + operation + "] unexpected exception type", e);
        } finally {
            mockServer.stop();
        }

        Assert.assertEquals(mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(),
                expectRetry ? 2 : 1, "[" + operation + "] unexpected number of attempts");
        Assert.assertEquals(errorCode, expectRetry ? null : ServerException.EXECUTION_TIMEOUT,
                "[" + operation + "] unexpected outcome");
    }

    @DataProvider(name = "perOperationTimeoutRetryProvider")
    public static Object[][] perOperationTimeoutRetryProvider() {
        ClientFaultCause[] clientDefault = new ClientFaultCause[0];
        ClientFaultCause[] clientWithTimeout = {ClientFaultCause.ServerRetryable, ClientFaultCause.ServerTimeoutExceeded};
        List<Object[]> cases = new ArrayList<>();
        for (Object[] op : operationsWithRetryCauses(Collections.singletonList(ClientFaultCause.ServerTimeoutExceeded))) {
            cases.add(new Object[]{op[0], op[1], clientDefault, true});
        }
        for (Object[] op : operationsWithRetryCauses(Collections.singletonList(ClientFaultCause.ServerRetryable))) {
            cases.add(new Object[]{op[0], op[1], clientWithTimeout, false});
        }
        return cases.toArray(new Object[0][]);
    }

    private static Object[][] operationsWithRetryCauses(List<ClientFaultCause> retryCauses) {
        String key = ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey();
        ThrowingFunction<Client, Void> query = (client) -> {
            try (QueryResponse response = client.query("SELECT 1",
                    new QuerySettings().setOption(key, retryCauses)).get(30, TimeUnit.SECONDS)) {
                return null;
            }
        };
        ThrowingFunction<Client, Void> streamInsert = (client) -> {
            try (InsertResponse response = client.insert("table01",
                    new ByteArrayInputStream("1\t2\t3\n".getBytes()), ClickHouseFormat.TSV,
                    new InsertSettings().setOption(key, retryCauses)).get(30, TimeUnit.SECONDS)) {
                return null;
            }
        };
        ThrowingFunction<Client, Void> pojoInsert = (client) -> {
            client.register(InsertablePojo.class, new TableSchema("table01", null, "default",
                    Collections.singletonList(ClickHouseColumn.of("id", "Int32"))));
            try (InsertResponse response = client.insert("table01",
                    Collections.singletonList(new InsertablePojo(1)),
                    new InsertSettings().setOption(key, retryCauses)).get(30, TimeUnit.SECONDS)) {
                return null;
            }
        };
        return new Object[][]{
                {"query", query},
                {"insert-stream", streamInsert},
                {"insert-pojo", pojoInsert}
        };
    }

    /**
     * Retry causes in operation settings replace the client ones, so one operation can enable or disable the retry
     * of {@code TIMEOUT_EXCEEDED} independently of the client configuration.
     */
    @Test(groups = {"integration"}, dataProvider = "perOperationTimeoutRetryProvider")
    public void testTimeoutExceededRetryCausesPerOperation(String operation,
                                                           ThrowingFunction<Client, Void> function,
                                                           ClientFaultCause[] clientRetryOn, boolean expectRetry) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(timeoutExceededResponse()).build());

        int maxRetries = 2;
        try (Client client = mockServerClient(mockServer, maxRetries, clientRetryOn)) {
            function.apply(client);
            Assert.fail("[" + operation + "] expected TIMEOUT_EXCEEDED error");
        } catch (ServerException e) {
            Assert.assertEquals(e.getCode(), ServerException.EXECUTION_TIMEOUT);
        } catch (Exception e) {
            Assert.fail("[" + operation + "] unexpected exception type", e);
        } finally {
            mockServer.stop();
        }

        Assert.assertEquals(mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(),
                expectRetry ? maxRetries + 1 : 1, "[" + operation + "] unexpected number of attempts");
    }

    @DataProvider(name = "noResponseRetryPerOperationProvider")
    public static Object[][] noResponseRetryPerOperationProvider() {
        List<ClientFaultCause> retriesOff = Collections.singletonList(ClientFaultCause.None);
        List<Object[]> cases = new ArrayList<>();
        for (Object[] op : operationsWithRetryCauses(retriesOff)) {
            cases.add(new Object[]{op[0], op[1], false});
        }
        cases.add(new Object[]{"execute", executeInsert(retriesOff), false});
        for (Object[] op : operationProvider()) {
            cases.add(new Object[]{op[0], op[1], true});
        }
        cases.add(new Object[]{"execute", executeInsert(null), true});
        return cases.toArray(new Object[0][]);
    }

    private static ThrowingFunction<Client, Void> executeInsert(List<ClientFaultCause> retryCauses) {
        return (client) -> {
            CommandSettings settings = new CommandSettings();
            if (retryCauses != null) {
                settings.setOption(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(), retryCauses);
            }
            try (CommandResponse response = client.execute("INSERT INTO table01 VALUES (1)", settings)
                    .get(30, TimeUnit.SECONDS)) {
                return null;
            }
        };
    }

    /**
     * A request with no response ({@code NoHttpResponse}, in the default retry causes) can have run on the server,
     * so a retry can run a write twice. {@link ClientFaultCause#None} in the operation settings turns off all
     * retries of that operation: the caller gets the failure after one attempt. Without it, the client sends the
     * request again.
     */
    @Test(groups = {"integration"}, dataProvider = "noResponseRetryPerOperationProvider")
    public void testRetriesDisabledPerOperationAfterNoResponse(String operation,
                                                               ThrowingFunction<Client, Void> function,
                                                               boolean expectRetry) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("NoResponse")
                .whenScenarioStateIs(STARTED)
                .willSetStateTo("Recovered")
                .willReturn(WireMock.aResponse().withFault(Fault.EMPTY_RESPONSE)).build());
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("NoResponse")
                .whenScenarioStateIs("Recovered")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        ConnectionInitiationException failure = null;
        try (Client client = mockServerClient(mockServer, 3)) {
            function.apply(client);
        } catch (ConnectionInitiationException e) {
            failure = e;
        } catch (Exception e) {
            Assert.fail("[" + operation + "] unexpected exception type", e);
        } finally {
            mockServer.stop();
        }

        Assert.assertEquals(mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(),
                expectRetry ? 2 : 1, "[" + operation + "] unexpected number of attempts");
        if (expectRetry) {
            Assert.assertNull(failure, "[" + operation + "] expected success after a retry");
        } else {
            Assert.assertNotNull(failure, "[" + operation + "] expected the failure of the first attempt");
            Assert.assertTrue(failure.getCause() instanceof NoHttpResponseException,
                    "[" + operation + "] unexpected cause: " + failure.getCause());
        }
    }

    /**
     * With two endpoints, a retry count of {@code 0} still sends the request to the next endpoint after a request with
     * no response. {@link ClientFaultCause#None} in the operation settings also stops that resend.
     */
    @Test(groups = {"integration"}, dataProvider = "noResponseRetryPerOperationProvider")
    public void testRetriesDisabledPerOperationStopsFailover(String operation,
                                                             ThrowingFunction<Client, Void> function,
                                                             boolean expectResend) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer first = startMockServer();
        WireMockServer second = startMockServer();
        for (WireMockServer server : new WireMockServer[]{first, second}) {
            server.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse().withFault(Fault.EMPTY_RESPONSE)).build());
        }

        try (Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", first.port(), false)
                .addEndpoint(Protocol.HTTP, "localhost", second.port(), false)
                .setUsername("default")
                .setPassword("mock-password")
                .compressClientRequest(false)
                .compressServerResponse(false)
                .setMaxRetries(0)
                .build()) {
            function.apply(client);
            Assert.fail("[" + operation + "] expected the failure of a request with no response");
        } catch (ConnectionInitiationException e) {
            Assert.assertTrue(e.getCause() instanceof NoHttpResponseException,
                    "[" + operation + "] unexpected cause: " + e.getCause());
        } catch (Exception e) {
            Assert.fail("[" + operation + "] unexpected exception type", e);
        } finally {
            first.stop();
            second.stop();
        }

        Assert.assertEquals(first.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(), 1,
                "[" + operation + "] unexpected number of attempts on the first endpoint");
        Assert.assertEquals(second.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size(),
                expectResend ? 1 : 0, "[" + operation + "] unexpected number of attempts on the second endpoint");
    }

    private static ResponseDefinitionBuilder timeoutExceededResponse() {
        return WireMock.aResponse()
                .withStatus(HttpStatus.SC_INTERNAL_SERVER_ERROR)
                .withHeader("X-ClickHouse-Exception-Code", String.valueOf(ServerException.EXECUTION_TIMEOUT))
                .withBody("Code: 159. DB::Exception: Timeout exceeded: elapsed 1.000 sec., maximum: 0.001 sec. "
                        + "(TIMEOUT_EXCEEDED)");
    }

    /**
     * When no query id is supplied by the caller but a generator is configured, the operation must
     * use the generated id. Covers the
     * {@code if (requestSettings.getQueryId() == null && queryIdGenerator != null)} block that is
     * present in every operation path.
     */
    @Test(groups = {"integration"}, dataProvider = "operationProvider")
    public void testGeneratedQueryIdIsUsedWhenNotSet(String operation,
                                                     ThrowingFunction<Client, Void> function) {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        String generatedId = "generated-" + UUID.randomUUID();
        AtomicInteger generatorCalls = new AtomicInteger();
        Supplier<String> idGenerator = () -> {
            generatorCalls.incrementAndGet();
            return generatedId;
        };

        try (Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false) 
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressClientRequest(false)
                .compressServerResponse(false)
                .setQueryIdGenerator(idGenerator)
                .build()) {
            function.apply(client);
        } catch (Exception e) {
            mockServer.stop();
            Assert.fail("[" + operation + "] operation should succeed", e);
            return;
        }

        try {
            Assert.assertTrue(generatorCalls.get() >= 1,
                    "[" + operation + "] query id generator should have been invoked");
            mockServer.verify(WireMock.postRequestedFor(WireMock.anyUrl())
                    .withQueryParam("query_id", WireMock.equalTo(generatedId)));
        } finally {
            mockServer.stop();
        }
    }

    /**
     * Provides one {@link ThrowingFunction} per retry-loop code path in {@link Client}, so every
     * failure-handling test exercises all of them:
     * <ul>
     *     <li>{@code query} - {@link Client#query(String)}</li>
     *     <li>{@code insert-stream} - {@link Client#insert(String, java.io.InputStream, ClickHouseFormat)}</li>
     *     <li>{@code insert-pojo} - {@link Client#insert(String, java.util.List)}</li>
     * </ul>
     */
    @DataProvider(name = "operationProvider")
    public static Object[][] operationProvider() {
        ThrowingFunction<Client, Void> queryFunction = (client) -> {
            try (QueryResponse response = client.query("SELECT timezone()").get(30, TimeUnit.SECONDS)) {
                return null;
            }
        };

        ThrowingFunction<Client, Void> streamInsertFunction = (client) -> {
            try (InsertResponse response = client.insert("table01",
                    new ByteArrayInputStream("1\t2\t3\n".getBytes()), ClickHouseFormat.TSV)
                    .get(30, TimeUnit.SECONDS)) {
                return null;
            }
        };

        ThrowingFunction<Client, Void> pojoInsertFunction = (client) -> {
            client.register(InsertablePojo.class, new TableSchema("table01", null, "default",
                    Collections.singletonList(ClickHouseColumn.of("id", "Int32"))));
            try (InsertResponse response = client.insert("table01",
                    Collections.singletonList(new InsertablePojo(1)))
                    .get(30, TimeUnit.SECONDS)) {
                return null;
            }
        };

        return new Object[][]{
                {"query", queryFunction},
                {"insert-stream", streamInsertFunction},
                {"insert-pojo", pojoInsertFunction}
        };
    }

    /**
     * Exercises {@link Client#cancelTransportRequest(String)} for every combination of
     * {@code {query, insert} x {sync, async}} operations. A long-running operation is started against the
     * real server with a known {@code query_id} and is interrupted from the test thread while it is still
     * in progress. The whole life cycle is verified:
     * <ol>
     *     <li>the operation is observed running on the server ({@code system.processes});</li>
     *     <li>{@link Client#cancelTransportRequest(String)} aborts the in-flight request and the operation fails;</li>
     *     <li>the query is no longer running on the server.</li>
     * </ol>
     */
    @Test(groups = {"integration"}, dataProvider = "cancelRequestProvider")
    @SuppressWarnings("java:S2925")
    public void testCancelRequest(String name, boolean async, boolean isInsert) throws Exception {
        if (isCloud()) {
            return; // relies on local system tables (processes / query_log)
        }

        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        String queryId = "client-cancel-" + UUID.randomUUID();
        // Fully qualified so the table created via runQuery (default database) matches the one the client
        // inserts into (client default database is the test database).
        String table = ClickHouseServerForTest.getDatabase() + ".client_cancel_"
                + UUID.randomUUID().toString().replace('-', '_');

        try (Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, server.getHost(), server.getPort(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .compressClientRequest(false)
                .compressServerResponse(false)
                .useAsyncRequests(async)
                .build()) {

            AtomicReference<Throwable> opError = new AtomicReference<>();
            AtomicBoolean opFinished = new AtomicBoolean(false);

            Runnable operation;
            if (isInsert) {
                Assert.assertTrue(runQuery("CREATE TABLE " + table +
                        " (number UInt64) ORDER BY number"), "[" + name + "] failed to create table");
                operation = () -> {
                    // Endless input stream so the insert stays active on the server until the request is cancelled.
                    try (InsertResponse response = client.insert(table, endlessTsvStream(), ClickHouseFormat.TSV,
                            new InsertSettings().setQueryId(queryId)).get(35, TimeUnit.SECONDS)) {
                        opFinished.set(true);
                    } catch (Throwable t) {
                        opError.set(t);
                    }
                };
            } else {
                operation = () -> {
                    // A long-running aggregation that produces no output until it finishes: the server sends no
                    // response while it runs, so the worker stays blocked in query().get() waiting for the
                    // response. That IO wait is exactly what cancelTransportRequest is meant to unblock (once the
                    // response has been received the request is no longer registered / cancellable).
                    try (QueryResponse response = client.query(
                            "SELECT sum(sleepEachRow(1)) FROM numbers(3600) SETTINGS max_block_size = 1",
                            new QuerySettings().setQueryId(queryId)).get(35, TimeUnit.SECONDS)) {
                        opFinished.set(true);
                    } catch (Throwable t) {
                        opError.set(t);
                    }
                };
            }

            Thread worker = new Thread(operation, "client-cancel-" + name);
            worker.start();

            // 1. The operation must actually be running on the server.
            Assert.assertTrue(waitForCondition(() -> isQueryRunning(client, queryId), 20_000),
                    "[" + name + "] operation was not observed running on the server (query_id=" + queryId
                            + ", opError=" + opError.get() + ")");
            Assert.assertNull(opError.get(), "[" + name + "] operation should still be in progress while it runs");

            // 2. Cancel the in-flight request through the high-level Client API. Cancellation is reissued in a
            // short loop so it reliably lands while the operation is still in progress, independent of thread
            // scheduling races between the worker and the canceller.
            cancelUntilStopped(client, queryId, worker, 20_000);
            Assert.assertFalse(worker.isAlive(), "[" + name + "] operation must stop after the request was cancelled");
            Assert.assertFalse(opFinished.get(), "[" + name + "] a cancelled operation must not complete successfully");
            Assert.assertNotNull(opError.get(), "[" + name + "] a cancelled operation must fail with an error");
            if (isInsert) {
                Throwable cancelError = opError.get();
                while (cancelError != null && !(cancelError instanceof TransportException)) {
                    cancelError = cancelError.getCause();
                }
                Assert.assertNotNull(cancelError, "[" + name + "] a cancelled insert must fail with a TransportException: "
                        + opError.get());
                Assert.assertTrue(cancelError.getMessage().contains("cancelled on client side"),
                        "[" + name + "] unexpected error of a cancelled insert: " + cancelError);
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    @DataProvider(name = "cancelRequestProvider")
    public static Object[][] cancelRequestProvider() {
        return new Object[][]{
                {"query-sync", false, false},
                {"query-async", true, false},
                {"insert-sync", false, true},
                {"insert-async", true, true}
        };
    }

    /**
     * A retryable transport failure - here a socket read timeout produced by a mocked server that delays its
     * response well beyond the client socket timeout - is normally retried up to {@code maxRetries} times.
     * When the caller cancels the in-flight request through {@link Client#cancelTransportRequest(String)} while
     * the operation is inside that retry loop, the loop must stop early instead of exhausting the configured
     * retries. Covers the {@code requestIsNotCancelled(queryId)} guard of the operation retry loop: the
     * operation fails and the mocked server observes fewer than {@code maxRetries + 1} attempts.
     */
    @Test(groups = {"integration"}, dataProvider = "cancelDuringRetryProvider")
    @SuppressWarnings("java:S2925")
    public void testCancelStopsRetriesOnRetryableDelay(String operation, boolean isInsert, boolean isPojo)
            throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        int maxRetries = 50;
        WireMockServer mockServer = startMockServer();
        // The response is delayed far beyond the client socket timeout, so every attempt fails with a
        // retryable SocketTimeoutException and the operation stays in the retry loop until it is cancelled.
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withFixedDelay(5_000)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        String queryId = "cancel-retry-" + UUID.randomUUID();
        AtomicReference<Throwable> opError = new AtomicReference<>();
        AtomicBoolean opFinished = new AtomicBoolean(false);

        try (Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressClientRequest(false)
                .compressServerResponse(false)
                .setSocketTimeout(500)
                .setMaxRetries(maxRetries)
                .retryOnFailures(ClientFaultCause.SocketTimeout)
                .build()) {

            Runnable op;
            if (isInsert && isPojo) {
                client.register(InsertablePojo.class, new TableSchema("table01", null, "default",
                        Collections.singletonList(ClickHouseColumn.of("id", "Int32"))));
                op = () -> {
                    try (InsertResponse response = client.insert("table01",
                            Collections.singletonList(new InsertablePojo(1)),
                            new InsertSettings().setQueryId(queryId)).get(60, TimeUnit.SECONDS)) {
                        opFinished.set(true);
                    } catch (Throwable t) {
                        opError.set(t);
                    }
                };
            } else if (isInsert) {
                op = () -> {
                    try (InsertResponse response = client.insert("table01",
                            new ByteArrayInputStream("1\t2\t3\n".getBytes()), ClickHouseFormat.TSV,
                            new InsertSettings().setQueryId(queryId)).get(60, TimeUnit.SECONDS)) {
                        opFinished.set(true);
                    } catch (Throwable t) {
                        opError.set(t);
                    }
                };
            } else {
                op = () -> {
                    try (QueryResponse response = client.query("SELECT timezone()",
                            new QuerySettings().setQueryId(queryId)).get(60, TimeUnit.SECONDS)) {
                        opFinished.set(true);
                    } catch (Throwable t) {
                        opError.set(t);
                    }
                };
            }

            Thread worker = new Thread(op, "cancel-retry-" + operation);
            worker.start();

            // Cancellation is reissued until the worker stops so it reliably lands while a request is in flight,
            // independent of scheduling races between the worker and the canceller.
            cancelUntilStopped(client, queryId, worker, 30_000);

            Assert.assertFalse(worker.isAlive(),
                    "[" + operation + "] operation must stop once the request is cancelled");
            Assert.assertFalse(opFinished.get(),
                    "[" + operation + "] a cancelled operation must not complete successfully");
            Assert.assertNotNull(opError.get(),
                    "[" + operation + "] a cancelled operation must fail with an error");

            int attempts = mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size();
            Assert.assertTrue(attempts < maxRetries + 1,
                    "[" + operation + "] cancellation must stop the retry loop early, but observed " + attempts
                            + " attempts (maxRetries=" + maxRetries + ")");
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider(name = "cancelDuringRetryProvider")
    public static Object[][] cancelDuringRetryProvider() {
        return new Object[][]{
                {"query", false, false},
                {"insert-stream", true, false},
                {"insert-pojo", true, true}
        };
    }

    /**
     * Cancellation belongs to the operation, not to a single transport request: a cancel that lands
     * between two attempts of a retried operation must stop it, even though the request of the failed
     * attempt is already completed. {@link DataStreamWriter#onRetry()} is called by the client exactly
     * in that window, so it cancels deterministically. Cancellation does not outlive the operation, so the
     * same query id still works afterwards. A cancel for an unrelated query id must leave the operation
     * alone and let it recover on the retry.
     */
    @Test(groups = {"integration"}, dataProvider = "cancelBetweenAttemptsProvider")
    public void testCancelBetweenRetryAttempts(String name, boolean cancelOwnQueryId) throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("CancelBetweenAttempts")
                .whenScenarioStateIs(STARTED)
                .willSetStateTo("Recovered")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_SERVICE_UNAVAILABLE)
                        .withHeader("X-ClickHouse-Exception-Code", String.valueOf(RETRYABLE_CODE))
                        .withBody(RETRYABLE_BODY)).build());
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("CancelBetweenAttempts")
                .whenScenarioStateIs("Recovered")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        String queryId = "cancel-between-attempts-" + UUID.randomUUID();
        String cancelledQueryId = cancelOwnQueryId ? queryId : queryId + "-other";
        AtomicInteger retryCallbacks = new AtomicInteger();

        try (Client client = mockServerClient(mockServer, 3)) {
            DataStreamWriter writer = new DataStreamWriter() {
                @Override
                public void onOutput(OutputStream out) throws IOException {
                    out.write("1\n".getBytes(StandardCharsets.US_ASCII));
                }

                @Override
                public void onRetry() {
                    retryCallbacks.incrementAndGet();
                    client.cancelTransportRequest(cancelledQueryId);
                }
            };

            Throwable opError = null;
            try (InsertResponse response = client.insert("table01", writer, ClickHouseFormat.TSV,
                    new InsertSettings().setQueryId(queryId)).get(30, TimeUnit.SECONDS)) {
                Assert.assertNotNull(response);
            } catch (Exception e) {
                opError = e;
            }

            Assert.assertEquals(retryCallbacks.get(), 1,
                    "[" + name + "] the first attempt must fail with a retryable error");
            int attempts = mockServer.findAll(WireMock.postRequestedFor(WireMock.anyUrl())).size();
            if (cancelOwnQueryId) {
                Assert.assertNotNull(opError, "[" + name + "] a cancelled operation must fail");
                Throwable cancellation = opError instanceof TransportException ? opError : opError.getCause();
                Assert.assertTrue(cancellation instanceof TransportException,
                        "[" + name + "] a cancelled operation must fail as cancelled, was: " + opError);
                Assert.assertEquals(cancellation.getMessage(), "Request was cancelled on client side",
                        "[" + name + "] a cancelled operation must report the cancellation");
                Assert.assertNotNull(cancellation.getCause(),
                        "[" + name + "] the failure of the last attempt must be kept as cause");
                Assert.assertEquals(attempts, 1,
                        "[" + name + "] a cancelled operation must not issue another attempt");

                // Cancellation is bound to the operation and does not outlive it: the same query id can be
                // used again by the next operation.
                try (InsertResponse response = client.insert("table01", writer, ClickHouseFormat.TSV,
                        new InsertSettings().setQueryId(queryId)).get(30, TimeUnit.SECONDS)) {
                    Assert.assertNotNull(response);
                }
            } else {
                Assert.assertNull(opError, "[" + name + "] an operation that was not cancelled must recover: " + opError);
                Assert.assertEquals(attempts, 2,
                        "[" + name + "] an operation that was not cancelled must be retried");
            }
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider(name = "cancelBetweenAttemptsProvider")
    public static Object[][] cancelBetweenAttemptsProvider() {
        return new Object[][]{
                {"cancelled", true},
                {"other-query-id", false}
        };
    }

    /**
     * The cancellation of a retried operation is looked up by query id, so it must not be evaluated before the
     * first attempt: nothing of the starting operation is registered yet and a request found under the same query
     * id belongs to another operation that is still running. Cancelling that other operation must not make the
     * new one fail before it ever reaches the server.
     */
    @Test(groups = {"integration"})
    public void testFirstAttemptNotStoppedByAnotherCancelledOperation() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

        String queryId = "shared-query-id-" + UUID.randomUUID();
        CountDownLatch firstOperationStarted = new CountDownLatch(1);
        CountDownLatch secondOperationDone = new CountDownLatch(1);

        try (Client client = mockServerClient(mockServer, 3)) {
            // Holds the first operation in flight, and so registered, until the second one is over.
            DataStreamWriter blockedWriter = out -> {
                out.write("1\n".getBytes(StandardCharsets.US_ASCII));
                firstOperationStarted.countDown();
                try {
                    secondOperationDone.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            };
            DataStreamWriter plainWriter = out -> out.write("2\n".getBytes(StandardCharsets.US_ASCII));

            Thread blockedOperation = new Thread(() -> {
                try (InsertResponse ignored = client.insert("table01", blockedWriter, ClickHouseFormat.TSV,
                        new InsertSettings().setQueryId(queryId)).get(60, TimeUnit.SECONDS)) {
                    // the outcome of the cancelled operation is not what this test is about
                } catch (Exception expected) {
                    // cancelled or failed - either way the second operation is the subject here
                }
            });
            blockedOperation.setDaemon(true);
            blockedOperation.start();
            Assert.assertTrue(firstOperationStarted.await(30, TimeUnit.SECONDS),
                    "the first operation should have reached the transport");
            client.cancelTransportRequest(queryId);

            Throwable error = null;
            try (InsertResponse response = client.insert("table01", plainWriter, ClickHouseFormat.TSV,
                    new InsertSettings().setQueryId(queryId)).get(30, TimeUnit.SECONDS)) {
                Assert.assertNotNull(response);
            } catch (Exception e) {
                error = e.getCause() == null ? e : e.getCause();
            } finally {
                secondOperationDone.countDown();
                blockedOperation.join(30_000);
            }

            Assert.assertNull(error, "an operation must not be stopped before its first attempt by the "
                    + "cancellation of another operation using the same query id, but failed with: " + error);
        } finally {
            mockServer.stop();
        }
    }

    /**
     * The transport request of an operation must stay registered for the whole retry loop: the registration is
     * what {@link Client#cancelTransportRequest(String)} resolves a query id against, so unregistering after
     * every attempt left the query id resolving to nothing at all between two attempts. Probed deterministically
     * through {@link DataStreamWriter#onRetry()}, which the client calls between two attempts of a stream insert -
     * exactly that window.
     */
    @Test(groups = {"integration"})
    public void testTransportRequestStaysRegisteredBetweenRetries() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();
        stubRetryableThenSuccess(mockServer);

        final String queryId = "retry-registry-" + UUID.randomUUID();
        AtomicInteger retries = new AtomicInteger();
        AtomicBoolean registeredOnRetry = new AtomicBoolean();

        try (Client client = mockServerClient(mockServer, 1)) {
            DataStreamWriter writer = new DataStreamWriter() {
                @Override
                public void onOutput(OutputStream out) throws IOException {
                    out.write("1\t2\t3\n".getBytes(StandardCharsets.US_ASCII));
                }

                @Override
                public void onRetry() {
                    retries.incrementAndGet();
                    registeredOnRetry.set(ongoingRequests(client).containsKey(queryId));
                }
            };

            try (InsertResponse response = client.insert("table01", writer, ClickHouseFormat.TSV,
                    new InsertSettings().setQueryId(queryId)).get(30, TimeUnit.SECONDS)) {
                Assert.assertNotNull(response, "the insert should have recovered after a retry");
            }

            Assert.assertEquals(retries.get(), 1, "expected exactly one retry between the two attempts");
            Assert.assertTrue(registeredOnRetry.get(),
                    "the transport request must still be registered between two attempts so that "
                            + "cancelTransportRequest() keeps working while the operation retries");
        } finally {
            mockServer.stop();
        }
    }

    /**
     * Counterpart of {@link #testTransportRequestStaysRegisteredBetweenRetries()}: keeping the registration for
     * the whole retry loop must not leak it. Every operation has to unregister its transport request once it
     * finished, whether it succeeded on a retry or failed after exhausting the retries. A span recorder is used
     * to assert that the request really was registered while the operation ran, so that the cleanup assertion
     * cannot pass just because nothing was ever registered.
     */
    @Test(groups = {"integration"}, dataProvider = "registryCleanupProvider")
    public void testTransportRequestUnregisteredWhenOperationEnds(String operation, boolean succeeds)
            throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = startMockServer();
        if (succeeds) {
            stubRetryableThenSuccess(mockServer);
        } else {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse()
                            .withStatus(HttpStatus.SC_SERVICE_UNAVAILABLE)
                            .withHeader("X-ClickHouse-Exception-Code", String.valueOf(RETRYABLE_CODE))
                            .withBody(RETRYABLE_BODY)).build());
        }

        String queryId = "registry-cleanup-" + UUID.randomUUID();
        AtomicReference<Client> clientRef = new AtomicReference<>();
        AtomicBoolean registeredWhileRunning = new AtomicBoolean();
        // A request span is started for every attempt, right after the transport request was registered.
        SpanRecorder registryProbe = new DefaultSpanRecorder() {
            @Override
            public Span startRequestSpan(Span operationSpan, String host, int port) {
                if (ongoingRequests(clientRef.get()).containsKey(queryId)) {
                    registeredWhileRunning.set(true);
                }
                return super.startRequestSpan(operationSpan, host, port);
            }
        };

        try (Client client = mockServerClientWithRecorder(mockServer, 1, registryProbe)) {
            clientRef.set(client);
            try {
                runOperationWithQueryId(client, operation, queryId);
                Assert.assertTrue(succeeds, "[" + operation + "] expected the operation to fail");
            } catch (Exception e) {
                Assert.assertFalse(succeeds, "[" + operation + "] operation should have recovered after a retry");
                Assert.assertEquals(serverErrorCode(e), RETRYABLE_CODE,
                        "[" + operation + "] the operation must fail with the retryable server error, but failed with "
                                + e);
            }

            Assert.assertTrue(registeredWhileRunning.get(),
                    "[" + operation + "] the transport request must be registered while the operation runs "
                            + "(otherwise the cleanup assertion below is vacuous)");
            Assert.assertFalse(ongoingRequests(client).containsKey(queryId),
                    "[" + operation + "] the transport request must be unregistered once the operation ended");
        } finally {
            mockServer.stop();
        }
    }

    /**
     * Resolves the ClickHouse error code of a failed operation, unwrapping the {@code ExecutionException} the
     * operation future may have wrapped it in.
     */
    private static int serverErrorCode(Throwable t) {
        for (Throwable cause = t; cause != null; cause = cause.getCause()) {
            if (cause instanceof ServerException) {
                return ((ServerException) cause).getCode();
            }
        }
        throw new AssertionError("expected a ServerException in the cause chain", t);
    }

    @DataProvider(name = "registryCleanupProvider")
    public static Object[][] registryCleanupProvider() {
        return new Object[][]{
                {"query", true},
                {"query", false},
                {"insert-stream", true},
                {"insert-stream", false},
                {"insert-pojo", true},
                {"insert-pojo", false}
        };
    }

    /**
     * Builds a client against the mocked server that reports its spans to the given recorder - used to observe
     * the client's own state at a known point of an operation.
     */
    private Client mockServerClientWithRecorder(WireMockServer mockServer, int maxRetries, SpanRecorder recorder) {
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, "localhost", mockServer.port(), false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressClientRequest(false)
                .compressServerResponse(false)
                .setMaxRetries(maxRetries)
                .setSpanRecorder(recorder)
                .build();
    }

    /**
     * Stubs a retryable server error on the first attempt followed by a successful response, so an operation
     * with at least one retry configured goes through the retry branch of the operation loop and then succeeds.
     */
    private static void stubRetryableThenSuccess(WireMockServer mockServer) {
        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("Retry")
                .whenScenarioStateIs(STARTED)
                .willSetStateTo("Recovered")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_SERVICE_UNAVAILABLE)
                        .withHeader("X-ClickHouse-Exception-Code", String.valueOf(RETRYABLE_CODE))
                        .withBody(RETRYABLE_BODY)).build());

        mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                .inScenario("Retry")
                .whenScenarioStateIs("Recovered")
                .willReturn(WireMock.aResponse()
                        .withStatus(HttpStatus.SC_OK)
                        .withHeader("X-ClickHouse-Summary",
                                "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());
    }

    /**
     * Runs the named operation with an explicit {@code queryId} - required for the transport request to be
     * registered at all - and waits for it to complete.
     */
    private static void runOperationWithQueryId(Client client, String operation, String queryId) throws Exception {
        switch (operation) {
            case "query":
                try (QueryResponse response = client.query("SELECT timezone()",
                        new QuerySettings().setQueryId(queryId)).get(30, TimeUnit.SECONDS)) {
                    return;
                }
            case "insert-stream":
                try (InsertResponse response = client.insert("table01",
                        new ByteArrayInputStream("1\t2\t3\n".getBytes(StandardCharsets.US_ASCII)),
                        ClickHouseFormat.TSV, new InsertSettings().setQueryId(queryId)).get(30, TimeUnit.SECONDS)) {
                    return;
                }
            case "insert-pojo":
                client.register(InsertablePojo.class, new TableSchema("table01", null, "default",
                        Collections.singletonList(ClickHouseColumn.of("id", "Int32"))));
                try (InsertResponse response = client.insert("table01",
                        Collections.singletonList(new InsertablePojo(1)),
                        new InsertSettings().setQueryId(queryId)).get(30, TimeUnit.SECONDS)) {
                    return;
                }
            default:
                throw new IllegalArgumentException("unknown operation: " + operation);
        }
    }

    /**
     * Reads the client's registry of in-flight transport requests - the map {@link
     * Client#cancelTransportRequest(String)} resolves a query id against. It has no public accessor, so the
     * registry is read reflectively.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, ?> ongoingRequests(Client client) {
        try {
            Field field = Client.class.getDeclaredField("ongoingRequests");
            field.setAccessible(true);
            return (Map<String, ?>) field.get(client);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("failed to read the client's registry of ongoing requests", e);
        }
    }

    /**
     * Reissues {@link Client#cancelTransportRequest(String)} until the worker stops or the timeout elapses.
     * Retrying makes the test robust against thread-scheduling races where a single cancel could land before
     * the worker has actually started blocking on the request.
     */
    private static void cancelUntilStopped(Client client, String queryId, Thread worker, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        do {
            client.cancelTransportRequest(queryId);
            worker.join(200);
        } while (worker.isAlive() && System.currentTimeMillis() < deadline);
    }

    /**
     * Produces an effectively endless stream of well-formed single-column TSV rows in 64 KiB chunks. The chunk
     * size is large enough to flush through the client's network buffer so the insert is actually observed
     * running on the server, while the short sleep keeps the request in progress without flooding it.
     */
    private static InputStream endlessTsvStream() {
        final byte[] row = "1\n".getBytes(StandardCharsets.US_ASCII);
        final byte[] chunk = new byte[64 * 1024];
        for (int i = 0; i < chunk.length; i++) {
            chunk[i] = row[i % row.length];
        }
        return new InputStream() {
            @Override
            public int read() {
                byte[] single = new byte[1];
                return read(single, 0, 1) == -1 ? -1 : (single[0] & 0xFF);
            }

            @Override
            public int read(byte[] b, int off, int len) {
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return -1;
                }
                int n = Math.min(len, chunk.length);
                System.arraycopy(chunk, 0, b, off, n);
                return n;
            }
        };
    }

    private static boolean isQueryRunning(Client client, String queryId) {
        List<GenericRecord> rows = client.queryAll(
                "SELECT count() AS c FROM system.processes WHERE query_id = '" + queryId + "'");
        return !rows.isEmpty() && rows.get(0).getLong("c") > 0;
    }

    private static boolean waitForCondition(Supplier<Boolean> condition, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            try {
                if (Boolean.TRUE.equals(condition.get())) {
                    return true;
                }
            } catch (Exception ignore) {
                // transient query failures (e.g. server busy) are retried until the timeout elapses
            }
            Thread.sleep(100);
        }
        return false;
    }

    public static class InsertablePojo {
        private int id;

        public InsertablePojo() {
        }

        public InsertablePojo(int id) {
            this.id = id;
        }

        public int getId() {
            return id;
        }

        public void setId(int id) {
            this.id = id;
        }
    }
}
