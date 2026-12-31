package com.clickhouse.client.api;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseFormat;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.SequenceInputStream;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;

public class ClientFailoverUnitTest {

    @Test
    public void testWireMockFailoverOnly() throws Exception {
        WireMockServer mockServer = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        mockServer.start();
        try {
            mockServer.stubFor(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse().withStatus(200)
                            .withHeader("Content-Type", "text/plain")
                            .withBody("")));

            try (Client client = new Client.Builder()
                    .addEndpoint("http://127.0.0.1:1") // dead endpoint
                    .addEndpoint("http://localhost:" + mockServer.port()) // healthy mock endpoint
                    .setUsername("default")
                    .setPassword("password")
                    .setDefaultDatabase("default")
                    .setMaxRetries(3)
                    .build()) {

                try (QueryResponse response = client.query("SELECT 1").get(10, TimeUnit.SECONDS)) {
                    Assert.assertNotNull(response);
                }
            }
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider(name = "retryLogging")
    public static Object[][] retryLogging() {
        return new Object[][] {
                // healthy endpoint after the dead one, maxRetries
                {true, 3},
                {false, 2},
        };
    }

    /**
     * A retried query logs no WARN per attempt: a query that recovers logs one summary naming the type of the
     * last failure, and a query that fails after all attempts logs no summary, because its exception reaches the
     * caller. Besides that, only the endpoint quarantine and the all-endpoints-down fallback are logged. Neither logs the endpoint address or the query ID.
     */
    @Test(dataProvider = "retryLogging")
    public void testRetryLoggedOncePerOperation(boolean recovers, int maxRetries) throws Exception {
        String queryId = "retry-log-query-id-" + System.nanoTime();
        WireMockServer mockServer = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        mockServer.start();
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        PrintStream originalErr = System.err;
        System.setErr(new PrintStream(captured, true, "UTF-8"));
        try {
            mockServer.stubFor(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse().withStatus(200).withBody("")));
            Client.Builder builder = new Client.Builder()
                    .addEndpoint("http://127.0.0.1:1") // nothing listens here -> connection refused
                    .setUsername("default")
                    .setPassword("")
                    .setDefaultDatabase("default")
                    .setMaxRetries(maxRetries);
            if (recovers) {
                builder.addEndpoint("http://localhost:" + mockServer.port());
            }
            try (Client client = builder.build()) {
                client.query("SELECT 1", new QuerySettings().setQueryId(queryId)).get(30, TimeUnit.SECONDS).close();
                Assert.assertTrue(recovers, "a query against a dead endpoint must fail after exhausting retries");
            } catch (Exception e) {
                Assert.assertFalse(recovers, "the query must recover on the healthy endpoint: " + e);
            }
        } finally {
            System.err.flush();
            System.setErr(originalErr);
            mockServer.stop();
        }

        String logged = captured.toString("UTF-8");
        List<String> warns = new ArrayList<>();
        for (String line : logged.split("\\R")) {
            if (line.contains(" WARN ")) {
                warns.add(line);
            }
        }
        List<String> summaries = new ArrayList<>();
        int quarantines = 0;
        int fallbacks = 0;
        for (String warn : warns) {
            if (warn.contains("succeeded after")) {
                summaries.add(warn);
            } else if (warn.contains("quarantined")) {
                quarantines++;
            } else if (warn.contains("All endpoints are non-responsive")) {
                fallbacks++;
            } else {
                Assert.fail("unexpected WARN for a retried query: " + warn + "\n" + logged);
            }
        }
        Assert.assertEquals(summaries.size(), recovers ? 1 : 0, "retry summaries:\n" + logged);
        if (recovers) {
            Assert.assertTrue(Pattern.compile("Query succeeded after 1 retry; last retried failure: [\\w$.]+(Exception|Error)")
                    .matcher(summaries.get(0)).find(), "the summary must name the failure type: " + summaries.get(0));
        }
        // Every failed attempt on the dead endpoint quarantines it and logs one WARN with its host name only.
        Assert.assertEquals(quarantines, recovers ? 1 : maxRetries + 1, "quarantine WARNs:\n" + logged);
        Assert.assertTrue(fallbacks <= 1, "the all-endpoints-down fallback must be logged once:\n" + logged);
        Assert.assertFalse(logged.contains("Retrying"), "per-attempt retry messages must not be logged:\n" + logged);
        Assert.assertFalse(logged.contains(queryId), "the query ID must not be logged:\n" + logged);
        Assert.assertFalse(logged.contains("127.0.0.1:1"), "the endpoint address must not be logged:\n" + logged);
    }

    private static final String INSERT_DATA = "1\n2\n3\n";

    private static final Consumer<Client.Builder> DEFAULT_RETRIES = builder -> { };
    private static final Consumer<Client.Builder> NO_RETRIES = builder -> builder.retryOnFailures(ClientFaultCause.None);

    private interface Operation {
        CompletableFuture<? extends AutoCloseable> start(Client client);
    }

    private static final Operation STREAM_INSERT = client ->
            client.insert("t", new ByteArrayInputStream(INSERT_DATA.getBytes(StandardCharsets.UTF_8)), ClickHouseFormat.TSV);

    private static final Operation STREAM_WITHOUT_RESET_INSERT = client ->
            client.insert("t", new SequenceInputStream(
                    new ByteArrayInputStream(INSERT_DATA.getBytes(StandardCharsets.UTF_8)),
                    new ByteArrayInputStream(new byte[0])), ClickHouseFormat.TSV);

    private static final Operation WRITER_INSERT = client -> {
        InputStream source = new ByteArrayInputStream(INSERT_DATA.getBytes(StandardCharsets.UTF_8));
        return client.insert("t", new DataStreamWriter() {
            @Override
            public void onOutput(OutputStream out) throws IOException {
                for (int b = source.read(); b != -1; b = source.read()) {
                    out.write(b);
                }
            }

            @Override
            public void onRetry() throws IOException {
                source.reset();
            }
        }, ClickHouseFormat.TSV, new InsertSettings());
    };

    private static final Operation POJO_INSERT = client -> {
        client.register(Row.class, new TableSchema("t", null, "default",
                Collections.singletonList(ClickHouseColumn.of("id", "Int32"))));
        return client.insert("t", Collections.singletonList(new Row()));
    };

    private static final Operation QUERY = client -> client.query("SELECT 1");

    public static class Row {
        public int getId() {
            return 1;
        }
    }

    @DataProvider(name = "httpErrors")
    public static Object[][] httpErrors() {
        final String error503 = "503 Service Unavailable";
        final String error429 = "Unexpected result status 429";
        List<Object[]> cases = new ArrayList<>();
        Object[][] operations = {
                {"stream", STREAM_INSERT}, {"writer", WRITER_INSERT}, {"pojo", POJO_INSERT}, {"query", QUERY}};
        for (Object[] op : operations) {
            // name, operation, HTTP status, failures of the first endpoint, retries, requests per endpoint, error
            cases.add(new Object[]{op[0] + ": next endpoint", op[1], 503, 1, DEFAULT_RETRIES, new int[]{1, 1}, null});
            cases.add(new Object[]{op[0] + ": retries off", op[1], 503, 1, NO_RETRIES, new int[]{1, 0}, error503});
            cases.add(new Object[]{op[0] + ": 429", op[1], 429, 1, DEFAULT_RETRIES, new int[]{1, 0}, error429});
        }
        cases.add(new Object[]{"stream: same endpoint", STREAM_INSERT, 503, 1, DEFAULT_RETRIES, new int[]{2}, null});
        cases.add(new Object[]{"writer: same endpoint", WRITER_INSERT, 503, 1, DEFAULT_RETRIES, new int[]{2}, null});
        cases.add(new Object[]{"stream without reset", STREAM_WITHOUT_RESET_INSERT, 503, 1, DEFAULT_RETRIES,
                new int[]{1}, "Failed to reset stream before next attempt"});
        cases.add(new Object[]{"0 retries", STREAM_INSERT, 503, 1,
                (Consumer<Client.Builder>) builder -> builder.setMaxRetries(0), new int[]{1}, error503});
        cases.add(new Object[]{"1 retry", STREAM_INSERT, 503, 2,
                (Consumer<Client.Builder>) builder -> builder.setMaxRetries(1), new int[]{2}, error503});
        return cases.toArray(new Object[0][]);
    }

    /**
     * After an HTTP error, only the retry loop of the client repeats a request, also with a socket timeout of 1 s or
     * more, and each request has the full body.
     */
    @Test(dataProvider = "httpErrors")
    public void testOnlyClientRepeatsRequestAfterHttpError(String name, Operation operation, int status, int failures,
                                                           Consumer<Client.Builder> retries, int[] requests,
                                                           String expectedError) throws Exception {
        List<WireMockServer> servers = new ArrayList<>();
        try {
            Client.Builder builder = new Client.Builder()
                    .setUsername("default")
                    .setPassword("")
                    .compressClientRequest(false)
                    .setSocketTimeout(30_000);
            retries.accept(builder);
            for (int i = 0; i < requests.length; i++) {
                WireMockServer server = new WireMockServer(WireMockConfiguration.options().dynamicPort());
                servers.add(server);
                server.start();
                server.stubFor(WireMock.post(WireMock.anyUrl()).willReturn(WireMock.ok()));
                builder.addEndpoint("http://localhost:" + server.port());
            }
            String state = Scenario.STARTED;
            for (int i = 1; i <= failures; i++) {
                String nextState = "failed " + i;
                servers.get(0).stubFor(WireMock.post(WireMock.anyUrl()).inScenario("failures")
                        .whenScenarioStateIs(state).willSetStateTo(nextState)
                        .willReturn(WireMock.aResponse().withStatus(status)));
                state = nextState;
            }

            String error = null;
            try (Client client = builder.build();
                 AutoCloseable response = operation.start(client).get(30, TimeUnit.SECONDS)) {
                Assert.assertNotNull(response);
            } catch (Exception e) {
                StringWriter trace = new StringWriter();
                e.printStackTrace(new PrintWriter(trace));
                error = trace.toString();
            }

            Set<String> bodies = new HashSet<>();
            int[] actualRequests = new int[requests.length];
            for (int i = 0; i < requests.length; i++) {
                for (LoggedRequest request : servers.get(i).findAll(WireMock.postRequestedFor(WireMock.anyUrl()))) {
                    actualRequests[i]++;
                    bodies.add(request.getBodyAsString());
                }
            }
            Assert.assertEquals(bodies.size(), 1, "each request must have the same body: " + bodies);
            Assert.assertFalse(bodies.contains(""), "a request must not have an empty body");
            Assert.assertEquals(actualRequests, requests, "requests per endpoint");
            if (expectedError == null) {
                Assert.assertNull(error, "the operation must succeed");
            } else {
                Assert.assertNotNull(error, "the operation must fail");
                Assert.assertTrue(error.contains(expectedError), error);
            }
        } finally {
            servers.forEach(WireMockServer::stop);
        }
    }

    /**
     * An operation that waits for the response reports the cancellation, not the error of the closed socket.
     */
    @Test
    public void testCancelledRequestReportsCancellation() throws Exception {
        String queryId = "cancelled-in-flight";
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             Client client = new Client.Builder()
                     .addEndpoint("http://localhost:" + server.getLocalPort())
                     .setUsername("default")
                     .setPassword("")
                     .setSocketTimeout(30_000)
                     .useAsyncRequests(true)
                     .build()) {
            CompletableFuture<QueryResponse> query =
                    client.query("SELECT 1", new QuerySettings().setQueryId(queryId));
            try (Socket connection = server.accept()) {
                Assert.assertNotEquals(connection.getInputStream().read(), -1);
                client.cancelTransportRequest(queryId);
                ExecutionException e = Assert.expectThrows(ExecutionException.class,
                        () -> query.get(10, TimeUnit.SECONDS));
                Assert.assertEquals(e.getCause().getClass(), TransportException.class);
                Assert.assertEquals(e.getCause().getMessage(), "Request was cancelled on client side");
            }
        }
    }
}
