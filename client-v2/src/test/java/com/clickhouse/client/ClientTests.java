package com.clickhouse.client;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.ClientFaultCause;
import com.clickhouse.client.api.ClientMisconfigurationException;
import com.clickhouse.client.api.CompressionMethod;
import com.clickhouse.client.api.ConnectionInitiationException;
import com.clickhouse.client.api.ConnectionReuseStrategy;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.command.CommandResponse;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.internal.CompressedBlockOutputStream;
import com.clickhouse.client.api.internal.CredentialsManager;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.internal.ValidationUtils;
import com.clickhouse.client.api.metadata.DefaultColumnToMethodMatchingStrategy;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.api.query.Records;
import com.clickhouse.client.config.ClickHouseClientOption;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.ClickHouseVersion;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import org.apache.commons.lang3.RandomStringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import org.testng.util.Strings;

import java.io.ByteArrayInputStream;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.clickhouse.client.ClusterTestUtils.waitForTableOnAllReplicas;
import static java.time.temporal.ChronoUnit.MILLIS;
import static java.time.temporal.ChronoUnit.SECONDS;
import static org.testng.AssertJUnit.fail;

public class ClientTests extends BaseIntegrationTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(ClientTests.class);

    @Test(groups = {"integration"}, dataProvider = "secureClientProvider")
    public void testAddSecureEndpoint(Client client) {
        if (isCloud()) {
            return; // will fail in other tests
        }
        try {
            Optional<GenericRecord> genericRecord = client
                    .queryAll("SELECT hostname()").stream().findFirst();
            Assert.assertTrue(genericRecord.isPresent());
        } catch (ClientException e) {
            e.printStackTrace();
            if (e.getCause().getCause() instanceof ClickHouseException) {
                Exception cause = (Exception) e.getCause().getCause().getCause();
                Assert.assertTrue(cause instanceof ConnectException);
                // TODO: correct when SSL support is fully implemented.
                Assert.assertTrue(cause.getMessage()
                        .startsWith("HTTP request failed: PKIX path building failed"));
                return;
            }
            Assert.fail(e.getMessage());
        } finally {
            client.close();
        }
    }

    @DataProvider(name = "secureClientProvider")
    public static Object[][] secureClientProvider() throws Exception {
        ClickHouseNode node = ClickHouseServerForTest.getClickHouseNode(ClickHouseProtocol.HTTP,
                true, ClickHouseNode.builder()
                                .addOption(ClickHouseClientOption.SSL_MODE.getKey(), "none")
                        .addOption(ClickHouseClientOption.SSL.getKey(), "true").build());

        Client client1;
        Client client2;
        try {
            client1 = new Client.Builder()
                    .addEndpoint("https://" + node.getHost() + ":" + node.getPort())
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .setRootCertificate("containers/clickhouse-server/certs/localhost.crt")
                    .build();

            client2 =                         new Client.Builder()
                    .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), true)
                    .setUsername("default")
                    .setPassword(ClickHouseServerForTest.getPassword())
                    .setRootCertificate("containers/clickhouse-server/certs/localhost.crt")
                    .setClientKey("some_user.key")
                    .setClientCertificate("some_user.crt")
                    .build();

        } catch (Exception e) {
            e.printStackTrace();
            throw new RuntimeException(e);
        }


        return new Client[][]{
                {
                     client1
                },
                {
                    client2
                }
        };
    }

    @Test(groups = {"integration"})
    public void testRawSettings() {
        try (Client client = newClient().build()) {

            client.execute("SELECT 1");

            QuerySettings querySettings = new QuerySettings();
            querySettings.serverSetting("session_timezone", "Europe/Zurich");

            try (Records response =
                         client.queryRecords("SELECT timeZone(), serverTimeZone()", querySettings).get(10, TimeUnit.SECONDS)) {

                response.forEach(record -> {
                    Assert.assertEquals("Europe/Zurich", record.getString(1));
                    Assert.assertEquals("UTC", record.getString(2));
                });
            } catch (Exception e) {
                Assert.fail(e.getMessage());
            }
        }
    }

    private String generateSessionId(String prefix) {
        return prefix + UUID.randomUUID().toString().replace("-", "");
    }

    @Test(groups = {"integration"})
    public void testTemporaryTablesAreBoundToSession() throws Exception {
        if (isCloud() || ClickHouseServerForTest.isCluster()) {
            return; // HTTP sessions require server affinity
        }

        String session1 = generateSessionId("session_1_");
        String session2 = generateSessionId("session_2_");
        String table1 = generateSessionId("tmp_session_1_");
        String table2 = generateSessionId("tmp_session_2_");

        CommandSettings session1CommandSettings = new CommandSettings()
                .setSessionId(session1)
                .setSessionTimeout(60);
        CommandSettings session2CommandSettings = new CommandSettings()
                .setSessionId(session2)
                .setSessionTimeout(60);
        QuerySettings session1QuerySettings = new QuerySettings()
                .setSessionId(session1)
                .setSessionTimeout(60);
        QuerySettings session2QuerySettings = new QuerySettings()
                .setSessionId(session2)
                .setSessionTimeout(60);

        try (Client client = newClient().build()) {
            client.execute("CREATE TEMPORARY TABLE " + table1 + " (value UInt8)", session1CommandSettings).get().close();
            client.execute("INSERT INTO " + table1 + " VALUES (1)", session1CommandSettings).get().close();
            client.execute("CREATE TEMPORARY TABLE " + table2 + " (value UInt8)", session2CommandSettings).get().close();
            client.execute("INSERT INTO " + table2 + " VALUES (2)", session2CommandSettings).get().close();

            Assert.assertEquals(client.queryAll("SELECT value FROM " + table1, session1QuerySettings).get(0).getInteger(1),
                    Integer.valueOf(1));
            Assert.assertEquals(client.queryAll("SELECT value FROM " + table2, session2QuerySettings).get(0).getInteger(1),
                    Integer.valueOf(2));

            assertTableNotFoundInSession(client, table2, session1QuerySettings);
            assertTableNotFoundInSession(client, table1, session2QuerySettings);
        }
    }

    @Test(groups = {"integration"})
    public void testSessionCheckFailsForUnknownSession() {
        if (isCloud() || ClickHouseServerForTest.isCluster()) {
            return; // HTTP sessions require server affinity
        }

        QuerySettings settings = new QuerySettings()
                .setSessionId("missing_session_" + UUID.randomUUID().toString().replace("-", ""))
                .setSessionCheck(true)
                .setSessionTimeout(60);

        try (Client client = newClient().build()) {
            client.queryAll("SELECT 1", settings);
            Assert.fail("Expected session check to fail for an unknown session");
        } catch (ClientException e) {
            Assert.assertTrue(e.getCause() instanceof ServerException, "Expected ServerException but got " + e.getCause());
            ServerException serverException = (ServerException) e.getCause();
            Assert.assertEquals(serverException.getCode(), 372);
            Assert.assertTrue(serverException.getMessage().toLowerCase().contains("session"));
        }
    }

    @Test(groups = {"integration"})
    public void testCustomSettings() {
        if (isCloud()) {
            return; // no custom parameters on cloud instance
        }
        final String CLIENT_OPTION = "custom_client_option"; // prefix should be known from server config
        try (Client client = newClient().serverSetting(CLIENT_OPTION, "opt1").build()) {

            final List<GenericRecord> clientOption = client.queryAll("SELECT getSetting({option_name:String})",
                    Collections.singletonMap("option_name", CLIENT_OPTION));

            Assert.assertEquals(clientOption.get(0).getString(1), "opt1");

            QuerySettings querySettings = new QuerySettings();
            querySettings.serverSetting(CLIENT_OPTION, "opt2");

            final List<GenericRecord> requestOption = client.queryAll("SELECT getSetting({option_name:String})",
                    Collections.singletonMap("option_name", CLIENT_OPTION), querySettings);

            Assert.assertEquals(requestOption.get(0).getString(1), "opt2");
        }
    }

    @Test(groups = {"integration"})
    public void testPing() {
        try (Client client = newClient().build()) {
            Assert.assertTrue(client.ping());
        }
    }

    @Test(groups = {"integration"})
    public void testPingUnpooled() {
        try (Client client = newClient().enableConnectionPool(false).build()) {
            Assert.assertTrue(client.ping());
        }
    }

    @Test(groups = {"integration"})
    public void testPingFailure() {
        try (Client client = new Client.Builder()
                .addEndpoint("http://localhost:12345")
                .setUsername("default")
                .setPassword("")
                .build()) {
            Assert.assertFalse(client.ping(TimeUnit.SECONDS.toMillis(20)));
        }
    }

    @Test(groups = {"integration"})
    public void testPingAsync() {
        try (Client client = newClient().useAsyncRequests(true).build()) {
            Assert.assertTrue(client.ping());
        }
    }

    @Test(groups = {"integration"})
    public void testSetOptions() {
        Map<String, String> options = new HashMap<>();
        String productName = "my product_name (version 1.0)";
        options.put(ClickHouseClientOption.PRODUCT_NAME.getKey(), productName);
        try (Client client = newClient()
                .setOptions(options).build()) {

            Assert.assertEquals(client.getConfiguration().get(ClickHouseClientOption.PRODUCT_NAME.getKey()), productName);
        }
    }

    @Test(groups = {"integration"})
    public void testProvidedExecutor() throws Exception {

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try (Client client = newClient().useAsyncRequests(true).setSharedOperationExecutor(executorService).build()) {
            QueryResponse response = client.query("SELECT 1").get();
            response.getMetrics();
        } catch (Exception e) {
            Assert.fail("unexpected exception", e);
        }

        AtomicBoolean flag = new AtomicBoolean(true);
        executorService.submit(() -> flag.compareAndSet(true, false));
        executorService.shutdown();
        executorService.awaitTermination(10, TimeUnit.SECONDS);

        Assert.assertFalse(flag.get());
    }

    @Test(groups = {"integration"})
    public void testLoadingServerContext() throws Exception {
        long start = System.nanoTime();
        try (Client client = newClient().build()) {
            long initTime = (System.nanoTime() - start) / 1_000_000;
            Assert.assertTrue(initTime < 100);
            Assert.assertEquals(client.getServerVersion(), "unknown");
            client.loadServerInfo();
            Assert.assertNotNull(client.getServerVersion());
        }
    }

    @Test(groups = {"integration"})
    public void testServerTimeZoneAfterLoadingServerInfo() throws Exception {
        try (Client client = newClient().build()) {
            // Before loadServerInfo() the client returns the configured value.
            Assert.assertEquals(client.getServerTimeZone(), "UTC");

            String expected = client.queryAll("SELECT timezone()").get(0).getString(1);
            client.loadServerInfo();
            Assert.assertEquals(client.getServerTimeZone(), expected);
        }

        try (Client client = newClient().setServerTimeZone("Europe/Berlin").build()) {
            Assert.assertEquals(client.getServerTimeZone(), "Europe/Berlin");
        }
    }

    @Test(groups = {"integration"})
    public void testDisableNative() {
        try (Client client = newClient().disableNativeCompression(true).build()) {
            Assert.assertTrue(client.toString().contains("JavaSafe") || client.toString().contains("JavaUnsafe"));
        }
    }

    @Test(groups = {"integration"})
    public void testDefaultSettings() {
        try (Client client = new Client.Builder().setUsername("default").setPassword("secret")
                .addEndpoint("http://localhost:8123").build()) {
            Map<String, String> config = client.getConfiguration();
            for (ClientConfigProperties p : ClientConfigProperties.values()) {
                if (p.getDefaultValue() != null) {
                    Assert.assertTrue(config.containsKey(p.getKey()), "Default value should be set for " + p.getKey());
                    Assert.assertEquals(config.get(p.getKey()), p.getDefaultValue(), "Default value doesn't match");
                }
            }
            Assert.assertEquals(config.size(), 38); // to check everything is set. Increment when new added.
        }

        try (Client client = new Client.Builder()
                .setUsername("default")
                .setPassword("secret")
                .addEndpoint("http://localhost:8123")
                .setDefaultDatabase("mydb")
                .setExecutionTimeout(10, MILLIS)
                .setLZ4UncompressedBufferSize(300_000)
                .disableNativeCompression(true)
                .useServerTimeZone(false)
                .setServerTimeZone("America/Los_Angeles")
                .useTimeZone("America/Los_Angeles")
                .useAsyncRequests(true)
                .setMaxConnections(330)
                .setConnectionRequestTimeout(20, SECONDS)
                .setConnectionReuseStrategy(ConnectionReuseStrategy.LIFO)
                .enableConnectionPool(false)
                .setConnectionTTL(30, SECONDS)
                .retryOnFailures(ClientFaultCause.NoHttpResponse)
                .setClientNetworkBufferSize(500_000)
                .setMaxRetries(10)
                .useHTTPBasicAuth(false)
                .compressClientRequest(true)
                .compressServerResponse(false)
                .useHttpCompression(true)
                .appCompressedData(true)
                .setSocketTimeout(20, SECONDS)
                .setSocketRcvbuf(100000)
                .setSocketSndbuf(100000)
                .binaryStringSupport(true)
                .queryFormat(ClickHouseFormat.CSV.name())
                .build()) {
            Map<String, String> config = client.getConfiguration();
            Assert.assertEquals(config.size(), 41); // to check everything is set. Increment when new added.
            Assert.assertEquals(config.get(ClientConfigProperties.DATABASE.getKey()), "mydb");
            Assert.assertEquals(config.get(ClientConfigProperties.MAX_EXECUTION_TIME.getKey()), "10");
            Assert.assertEquals(config.get(ClientConfigProperties.COMPRESSION_LZ4_UNCOMPRESSED_BUF_SIZE.getKey()), "300000");
            Assert.assertEquals(config.get(ClientConfigProperties.DISABLE_NATIVE_COMPRESSION.getKey()), "true");
            Assert.assertEquals(config.get(ClientConfigProperties.USE_SERVER_TIMEZONE.getKey()), "false");
            Assert.assertEquals(config.get(ClientConfigProperties.SERVER_TIMEZONE.getKey()), "America/Los_Angeles");
            Assert.assertEquals(config.get(ClientConfigProperties.ASYNC_OPERATIONS.getKey()), "true");
            Assert.assertEquals(config.get(ClientConfigProperties.HTTP_MAX_OPEN_CONNECTIONS.getKey()), "330");
            Assert.assertEquals(config.get(ClientConfigProperties.CONNECTION_REQUEST_TIMEOUT.getKey()), "20000");
            Assert.assertEquals(config.get(ClientConfigProperties.CONNECTION_REUSE_STRATEGY.getKey()), "LIFO");
            Assert.assertEquals(config.get(ClientConfigProperties.CONNECTION_POOL_ENABLED.getKey()), "false");
            Assert.assertEquals(config.get(ClientConfigProperties.CONNECTION_TTL.getKey()), "30000");
            Assert.assertEquals(config.get(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey()), "NoHttpResponse");
            Assert.assertEquals(config.get(ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getKey()), "500000");
            Assert.assertEquals(config.get(ClientConfigProperties.RETRY_ON_FAILURE.getKey()), "10");
            Assert.assertEquals(config.get(ClientConfigProperties.HTTP_USE_BASIC_AUTH.getKey()), "false");
            Assert.assertEquals(config.get(ClientConfigProperties.COMPRESS_CLIENT_REQUEST.getKey()), "true");
            Assert.assertEquals(config.get(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey()), "false");
            Assert.assertEquals(config.get(ClientConfigProperties.USE_HTTP_COMPRESSION.getKey()), "true");
            Assert.assertEquals(config.get(ClientConfigProperties.APP_COMPRESSED_DATA.getKey()), "true");
            Assert.assertEquals(config.get(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey()), "20000");
            Assert.assertEquals(config.get(ClientConfigProperties.SOCKET_RCVBUF_OPT.getKey()), "100000");
            Assert.assertEquals(config.get(ClientConfigProperties.SOCKET_SNDBUF_OPT.getKey()), "100000");
            Assert.assertEquals(config.get(ClientConfigProperties.SSL_MODE.getKey()), "STRICT");
            Assert.assertEquals(config.get(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey()), "true");
            Assert.assertEquals(config.get(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey()), "CSV");
            Assert.assertEquals(config.get(ClientConfigProperties.COMPRESSION_METHOD.getKey()), CompressionMethod.ZSTD.name());
            Assert.assertEquals(config.get(ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getKey()),
                    ClientConfigProperties.COMPRESSION_MAX_BLOCK_SIZE.getDefaultValue());
            // Add new assertion for default value
        }
    }

    @DataProvider(name = "socketBufferOptions")
    private static Object[][] socketBufferOptions() {
        return new Object[][]{
                {ClientConfigProperties.SOCKET_RCVBUF_OPT},
                {ClientConfigProperties.SOCKET_SNDBUF_OPT},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "socketBufferOptions")
    public void testSocketBufferIsUnsetUnlessConfigured(ClientConfigProperties option) {
        Assert.assertNull(option.getDefaultValue(), "Socket buffer size must have no default");
        Assert.assertNull(option.getDefObjVal(), "Socket buffer size must have no default");

        try (Client client = newClient().build()) {
            Assert.assertFalse(client.getConfiguration().containsKey(option.getKey()),
                    "Socket buffer size must not be configured unless requested");
            Assert.assertEquals(client.queryAll("SELECT 1").get(0).getInteger(1), 1);
        }
    }

    @DataProvider(name = "sessionRoles")
    private static Object[][] sessionRoles() {
        return new Object[][]{
                {new String[]{"ROL1", "ROL2"}},
                {new String[]{"ROL1", "ROL2"}},
                {new String[]{"ROL1", "ROL2"}},
                {new String[]{"ROL1", "ROL2,☺"}},
                {new String[]{"ROL1", "ROL2"}},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "sessionRoles")
    public void testOperationCustomRoles(String[] roleNames) throws Exception {
        if (isVersionMatch("(,24.3]", newClient().build())) {
            return;
        }

        String suffix = "_" + RandomStringUtils.insecure().next(8, true, true);
        String user = "some_user" + suffix;
        String[] roles = Arrays.stream(roleNames).map(role -> role + suffix).toArray(String[]::new);
        String password = "^1A" + RandomStringUtils.random(12, true, true) + "3b$";
        final String rolesList = "\"" + Strings.join("\",\"", roles) + "\"";
        try (Client client = newClient().build();
             Client userClient = newClient().setUsername(user).setPassword(password).build()) {
            try {
                createUserWithRoles(client, user, "IDENTIFIED BY '" + password + "'", roles);
                QuerySettings settings = new QuerySettings().setDBRoles(Arrays.asList(roles));
                List<GenericRecord> resp = userClient.queryAll("SELECT currentRoles()", settings);
                Set<String> roleSet = new HashSet<>(Arrays.asList(roles));
                Set<String> currentRoles = new  HashSet<String> (resp.get(0).getList(1));
                Assert.assertEquals(currentRoles, roleSet, "Roles " + roleSet + " not found in " + currentRoles);
            } finally {
                client.execute("DROP USER IF EXISTS " + user).get().close();
                client.execute("DROP ROLE IF EXISTS " + rolesList).get().close();
            }
        }
    }

    private static void createUserWithRoles(Client client, String user, String identification, String[] roles)
            throws Exception {
        final String rolesList = "\"" + Strings.join("\",\"", roles) + "\"";
        final String roleNames = "'" + Strings.join("','", roles) + "'";
        client.execute("CREATE ROLE " + rolesList).get().close();
        client.execute("CREATE USER " + user + " " + identification).get().close();
        waitForAllReplicas("roles", "name IN (" + roleNames + ")", roles.length,
                sql -> client.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());
        waitForAllReplicas("users", "name = '" + user + "'", 1,
                sql -> client.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());
        client.execute("GRANT " + rolesList + " TO " + user).get().close();
        waitForAllReplicas("role_grants",
                "user_name = '" + user + "' AND granted_role_name IN (" + roleNames + ")", roles.length,
                sql -> client.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());
    }

    @DataProvider(name = "clientSessionRoles")
    private static Object[][] clientSessionRoles() {
        return new Object[][]{
                {new String[]{"ROL1", "ROL2"}},
                {new String[]{"ROL1", "ROL2,☺"}},
        };
    }
    @Test(groups = {"integration"}, dataProvider = "clientSessionRoles")
    public void testClientCustomRoles(String[] roleNames) throws Exception {
        if (isVersionMatch("(,24.3]", newClient().build())) {
            return;
        }

        String suffix = "_" + RandomStringUtils.insecure().next(8, true, true);
        String user = "some_user" + suffix;
        String[] roles = Arrays.stream(roleNames).map(role -> role + suffix).toArray(String[]::new);
        String password = "^1A" + RandomStringUtils.insecure().next(12, true, true) + "3B$";
        final String rolesList = "\"" + Strings.join("\",\"", roles) + "\"";
        try (Client client = newClient().build();
             Client userClient = newClient().setUsername(user).setPassword(password).build()) {
            try {
                createUserWithRoles(client, user, "IDENTIFIED WITH sha256_password BY '" + password + "'", roles);
                userClient.setDBRoles(Arrays.asList(roles));
                List<GenericRecord> resp = userClient.queryAll("SELECT currentRoles()");
                Set<String> roleSet = new HashSet<>(Arrays.asList(roles));
                Set<String> currentRoles = new  HashSet<String> (resp.get(0).getList(1));
                Assert.assertEquals(currentRoles, roleSet, "Roles " + roleSet + " not found in " + currentRoles);
            } finally {
                client.execute("DROP USER IF EXISTS " + user).get().close();
                client.execute("DROP ROLE IF EXISTS " + rolesList).get().close();
            }
        }
    }

    @Test(groups = {"integration"})
    public void testRuntimeCredentialChange() throws Exception {
        if (isCloud()) {
            return; // creating users is not expected in cloud tests
        }

        String user1 = "client_v2_user1_" + RandomStringUtils.insecure().next(8, true, true).toLowerCase();
        String user2 = "client_v2_user2_" + RandomStringUtils.insecure().next(8, true, true).toLowerCase();
        String password1 = "^1A" + RandomStringUtils.insecure().next(12, true, true) + "3b$";
        String password2 = "^1A" + RandomStringUtils.insecure().next(12, true, true) + "3B$";

        try (Client adminClient = newClient().build()) {
            try {
                adminClient.execute("DROP USER IF EXISTS " + user1).get().close();
                adminClient.execute("DROP USER IF EXISTS " + user2).get().close();
                adminClient.execute("CREATE USER " + user1 + " IDENTIFIED BY '" + password1 + "'").get().close();
                adminClient.execute("CREATE USER " + user2 + " IDENTIFIED BY '" + password2 + "'").get().close();
                waitForAllReplicas("users", "name IN ('" + user1 + "', '" + user2 + "')", 2,
                        sql -> adminClient.queryAll(sql).stream().mapToLong(row -> row.getLong("matching_rows")).toArray());

                try (Client userClient = newClient().setUsername(user1).setPassword(password1).build()) {
                    List<GenericRecord> firstResponse = userClient.queryAll("SELECT currentUser() AS user");
                    Assert.assertEquals(firstResponse.get(0).getString("user"), user1);

                    userClient.updateUserAndPassword(user2, password2);

                    List<GenericRecord> secondResponse = userClient.queryAll("SELECT currentUser() AS user");
                    Assert.assertEquals(secondResponse.get(0).getString("user"), user2);
                }
            } finally {
                adminClient.execute("DROP USER IF EXISTS " + user1).get().close();
                adminClient.execute("DROP USER IF EXISTS " + user2).get().close();
            }
        }
    }


    @Test(groups = {"integration"})
    public void testLogComment() throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        String logComment = "Test log comment";
        QuerySettings settings = new QuerySettings()
                .setQueryId(UUID.randomUUID().toString())
                .logComment(logComment);

        try (Client client = newClient().build()) {

            try (QueryResponse response = client.query("SELECT 1", settings).get()) {
                Assert.assertNotNull(response.getQueryId());
                Assert.assertTrue(response.getQueryId().startsWith(settings.getQueryId()));
            }

            client.execute("SYSTEM FLUSH LOGS" + onCluster()).get().close();

            List<GenericRecord> logRecords = null;
            for (int i = 0; i < 10; i++) {
                logRecords = client.queryAll("SELECT query_id, log_comment FROM clusterAllReplicas('default', system.query_log) WHERE query_id = '" + settings.getQueryId() + "'");
                if (!logRecords.isEmpty()) {
                    break;
                }
                Thread.sleep(500);
            }
            Assert.assertFalse(logRecords.isEmpty(), "No records found in query log");
            Assert.assertEquals(logRecords.get(0).getString("query_id"), settings.getQueryId());
            Assert.assertEquals(logRecords.get(0).getString("log_comment"), logComment);
        }
    }

    @Test(groups = {"integration"})
    public void testServerSettings() throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        try (Client client = newClient().build()) {
            client.execute("DROP TABLE IF EXISTS server_settings_test_table");
            client.execute("CREATE TABLE server_settings_test_table (v Float) ORDER BY ()");
            waitForTableOnAllReplicas(client, "server_settings_test_table");

            final String queryId = UUID.randomUUID().toString();
            InsertSettings insertSettings = new InsertSettings()
                    .setQueryId(queryId)
                    .serverSetting(ServerSettings.ASYNC_INSERT, "1")
                    .serverSetting(ServerSettings.WAIT_ASYNC_INSERT, "1")
                    .serverSetting(ServerSettings.INPUT_FORMAT_BINARY_READ_JSON_AS_STRING, "1");

            String csvData = "0.33\n0.44\n0.55\n";
            client.insert("server_settings_test_table", new ByteArrayInputStream(csvData.getBytes()), ClickHouseFormat.CSV, insertSettings).get().close();

            client.execute("SYSTEM FLUSH LOGS" + onCluster()).get().close();

            List<GenericRecord> logRecords = null;
            for (int i = 0; i < 10; i++) {
                logRecords = client.queryAll("SELECT Settings, ProfileEvents['AsyncInsertQuery'] as was_async FROM clusterAllReplicas('default', system.query_log) WHERE query_id = '" + queryId + "' AND type = 'QueryFinish'");
                if (!logRecords.isEmpty()) {
                    break;
                }
                Thread.sleep(500);
            }
            Assert.assertFalse(logRecords.isEmpty(), "No records found in query log");

            GenericRecord record = logRecords.get(0);
            Assert.assertTrue(record.getBoolean("was_async"));
            String settings = record.getString(record.getSchema().nameToColumnIndex("Settings"));
            Assert.assertTrue(settings.contains("input_format_binary_read_json_as_string=1"));
//            Assert.assertTrue(settings.contains(ServerSettings.ASYNC_INSERT + "=1")); // async settings are not reflected in query log any more
//            Assert.assertTrue(settings.contains(ServerSettings.WAIT_ASYNC_INSERT + "=1")); // uncomment after server fix 
        }
    }

    @Test(groups = {"integration"})
    public void testInvalidEndpoint() {

        try {
            new Client.Builder().addEndpoint("http://localhost/default");
            fail("Exception expected");
        } catch (ValidationUtils.SettingsValidationException e) {
            Assert.assertTrue(e.getMessage().contains("port"));
        }
    }

    @Test(groups = {"integration"})
    public void testUnknownClientSettings() throws Exception {
        try (Client client = newClient().setOption("unknown_setting", "value").build()) {
            Assert.fail("Exception expected");
        } catch (Exception ex) {
            Assert.assertTrue(ex instanceof ClientMisconfigurationException);
            Assert.assertTrue(ex.getMessage().contains("unknown_setting"));
        }

        try (Client client = newClient().setOption(ClientConfigProperties.IGNORE_UNKNOWN_CONFIG_KEY, "true").setOption("unknown_setting", "value").build()) {
            Assert.assertTrue(client.ping());
        }

        try (Client client = newClient().setOption(ClientConfigProperties.SERVER_SETTING_PREFIX + "unknown_setting", "value").build()) {
            try {
                client.execute("SELECT 1");
                Assert.fail("Exception expected");
            } catch (ServerException e) {
                Assert.assertEquals(e.getCode(), ServerException.UNKNOWN_SETTING);
            }
        }

        try (Client client = newClient().setOption(ClientConfigProperties.HTTP_HEADER_PREFIX + "unknown_setting", "value").build()) {
            Assert.assertTrue(client.ping());
        }
    }

    @Test(groups = {"integration"})
    public void testInvalidConfig() {
        try {
            newClient().setOption(ClientConfigProperties.CUSTOM_SETTINGS_PREFIX.getKey(), "").build();
            Assert.fail("exception expected");
        } catch (ClientException e) {
            Assert.assertTrue(e.getMessage().contains(ClientConfigProperties.CUSTOM_SETTINGS_PREFIX.getKey()));
        }
    }

    @Test(groups = {"integration"})
    public void testInvalidSessionConfig() {
        Assert.assertThrows(IllegalArgumentException.class, () -> new Client.Builder().setSessionId(""));
        Assert.assertThrows(IllegalArgumentException.class, () -> new Client.Builder().setSessionTimeout(0));
        Assert.assertThrows(IllegalArgumentException.class, () -> new Client.Builder().setSessionTimezone(""));
    }

    @Test(groups = {"integration"})
    public void testQueryIdGenerator() throws Exception {
        final String queryId = UUID.randomUUID().toString();
        Supplier<String> constantQueryIdSupplier = () -> queryId;

        // check getting same UUID
        for (int i = 0; i < 3; i++ ) {
            try (Client client = newClient().setQueryIdGenerator(constantQueryIdSupplier).build()) {
                client.execute("SELECT * FROM unknown_table").get().close();
            } catch (ServerException ex) {
                Assert.assertEquals(ex.getCode(), ServerException.ErrorCodes.TABLE_NOT_FOUND.getCode());
                Assert.assertEquals(ex.getQueryId(), queryId);
            }
        }

        final Queue<String> queryIds = new ConcurrentLinkedQueue<>(); // non-blocking
        final Supplier<String> queryIdGen = () -> {
            String id = UUID.randomUUID().toString();
            queryIds.add(id);
            return id;
        };
        int requests = 3;
        final Queue<String> actualIds = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < requests; i++ ) {
            try (Client client = newClient().setQueryIdGenerator(queryIdGen).build()) {
                client.execute("SELECT * FROM unknown_table").get().close();
            } catch (ServerException ex) {
                Assert.assertEquals(ex.getCode(), ServerException.ErrorCodes.TABLE_NOT_FOUND.getCode());
                actualIds.add(ex.getQueryId());
            }
        }

        Assert.assertEquals(queryIds.size(), requests);
        Assert.assertEquals(actualIds, new ArrayList<>(queryIds));
    }

    @Test(groups = {"integration"}, retryAnalyzer = RetryAnalyzer.class)
    public void testExecutionTimeout() throws Exception{
        final String query = "SELECT count(), sum(sipHash64(number)) " +
                "FROM numbers(5000000000) " +
                "SETTINGS max_threads = 1;";

        long startTime = System.currentTimeMillis();
        int maxExecTime = 4000;
        try (Client client = newClient().serverSetting("max_execution_time",  String.valueOf(TimeUnit.MILLISECONDS.toSeconds(maxExecTime))).build();
             QueryResponse response = client.query(query).get()) {
            Assert.fail("Exception expected");
        } catch (ServerException e) {
            long queryTime = System.currentTimeMillis() - startTime;
            Assert.assertTrue(Math.abs(queryTime - maxExecTime) < 1000);
            Assert.assertEquals(e.getCode(), ServerException.EXECUTION_TIMEOUT);
        }
    }

    @Test(groups = {"integration"}, dataProvider = "killQueryWhileResponseClosesDP")
    public void testKillQueryWhileResponseCloses(boolean async, boolean withSession, boolean fixedQueryId) throws Exception {
        if (withSession && (isCloud() || isCluster())) {
            throw new SkipException("A session is bound to one server");
        }
        final String queryId = "kill'query\\" + UUID.randomUUID();
        Client.Builder builder = newClient().useAsyncRequests(async);
        if (withSession) {
            builder.setSessionId(generateSessionId("kill_query_"));
        }
        if (fixedQueryId) {
            builder.setQueryIdGenerator(() -> queryId);
        }
        try (Client client = builder.build()) {
            // The time limit only ends the test sooner when the query is not stopped.
            QuerySettings settings = new QuerySettings().setMaxExecutionTime(60);
            if (!fixedQueryId) {
                settings.setQueryId(queryId);
            }
            long closeMillis;
            try (QueryResponse response = client.query("SELECT number FROM numbers(10000000000)", settings)
                    .get(30, TimeUnit.SECONDS)) {
                Assert.assertEquals(response.getQueryId(), queryId);
                ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
                for (int i = 0; i < 10; i++) {
                    Assert.assertNotNull(reader.next());
                }
                CompletableFuture<Void> kill = CompletableFuture.runAsync(() -> client.killQuery(queryId, killQueryClusterName()));
                long start = System.nanoTime();
                response.close();
                closeMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                kill.get(30, TimeUnit.SECONDS);
            }
            Assert.assertTrue(closeMillis < 20_000, "close() took " + closeMillis + " ms");
            // The query is stopped, so the session is free for the next query.
            Assert.assertEquals(client.queryAll("SELECT 1").get(0).getInteger(1), 1);
        }
    }

    @DataProvider(name = "killQueryWhileResponseClosesDP")
    private static Object[][] killQueryWhileResponseClosesDP() {
        return new Object[][]{
                {false, false, false},
                {true, false, false},
                {false, true, false},
                {false, false, true},
        };
    }

    @Test(groups = {"integration"})
    public void testKillQueryFromOperationExecutor() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Client client = newClient().useAsyncRequests(true).setSharedOperationExecutor(executor).build()) {
            // The only thread of the executor waits until the callback is attached, so the callback runs on it.
            CountDownLatch attached = new CountDownLatch(1);
            executor.submit(() -> {
                attached.await();
                return null;
            });
            CompletableFuture<Void> done = client.query("SELECT 1").thenAccept(response -> {
                try {
                    client.killQuery(response.getQueryId());
                } finally {
                    try {
                        response.close();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            attached.countDown();
            done.get(30, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test(groups = {"integration"}, dataProvider = "killQueryWhenQueryIsNotRunningDP")
    public void testKillQueryWhenQueryIsNotRunning(boolean async) throws Exception {
        Client.Builder builder = newClient().useAsyncRequests(async);
        try (Client client = newClient().build()) {
            if (isVersionMatch("[26.10,)", client)) {
                builder.serverSetting("kill_throw_if_noop", "1");
            }
        }
        try (Client client = builder.build()) {
            final String queryId = "kill'query\\" + UUID.randomUUID();
            client.killQuery(queryId); // the query did not start
            Assert.assertEquals(client.queryAll("SELECT 1", new QuerySettings().setQueryId(queryId)).get(0).getInteger(1), 1);
            client.killQuery(queryId); // the query ended
            client.killQuery(queryId, killQueryClusterName());

            final String missingCluster = "test_cluster_" + RandomStringUtils.randomAlphanumeric(10);
            ServerException e = Assert.expectThrows(ServerException.class, () -> client.killQuery(queryId, missingCluster));
            Assert.assertTrue(e.getMessage().contains(missingCluster), e.getMessage());
            Assert.expectThrows(NullPointerException.class, () -> client.killQuery(null));
        }
    }

    /**
     * The KILL QUERY of a test goes to each server: the connections can go to different servers of the cluster.
     */
    private String killQueryClusterName() {
        return isCloud() ? "default" : getClusterName();
    }

    @DataProvider(name = "killQueryWhenQueryIsNotRunningDP")
    private static Object[][] killQueryWhenQueryIsNotRunningDP() {
        return new Object[][]{
                {false},
                {true},
        };
    }

    @Test(groups = {"integration"})
    public void testHostnameWithUnderscore() throws Exception {

        try (Client client = new Client.Builder().addEndpoint("http://localhost_db:8123")
                .setUsername("default")
                .build()) {
            client.queryAll("SELECT 1");
            fail("Exception expected");
        } catch (ClientException e) {
            Assert.assertTrue(e.getCause() instanceof ConnectionInitiationException);
            ConnectionInitiationException ce = (ConnectionInitiationException) e.getCause();
            Assert.assertTrue(ce.getCause() instanceof UnknownHostException);
        }
    }

    @Test(groups = {"integration"})
    public void testInvalidAuthConfiguration() throws Exception {
        Supplier<Client.Builder> builderF = () -> new Client.Builder().addEndpoint("http://localhost:8123");
        BiFunction<Client.Builder, Consumer<Exception>, Boolean> t = (b, c) -> {
            try (Client client = b.build()){
                fail("exception expected");
            } catch (ClientMisconfigurationException e) {
                c.accept(e);
            }
            return true;
        };

        t.apply(builderF.get().setUsername(""), (e) ->
                Assert.assertTrue(e.getMessage().contains("Auth configuration is missing"), e.getMessage()));
        t.apply(builderF.get().setUsername(null), (e) ->
                Assert.assertTrue(e.getMessage().contains("Auth configuration is missing"), e.getMessage()));
        t.apply(builderF.get().setUsername("").setPassword("pass"), (e) ->
                Assert.assertTrue(e.getMessage().contains("Auth configuration is missing"), e.getMessage()));

        t.apply(builderF.get().useSSLAuthentication(true), (e) ->
                Assert.assertTrue(e.getMessage().contains("SSL authentication requires a client certificate"), e.getMessage()));

        t.apply(builderF.get().useSSLAuthentication(true).setClientCertificate("cert").setSSLTrustStore("trustStore"), (e) ->
                Assert.assertTrue(e.getMessage().contains("Trust store and certificates cannot be used together"), e.getMessage()));
        t.apply(builderF.get().setUsername("user").setPassword("pass").setClientCertificate("cert").setSSLTrustStore("trustStore"), (e) ->
                Assert.assertTrue(e.getMessage().contains("Trust store and certificates cannot be used together"), e.getMessage()));
        t.apply(builderF.get().setAccessToken("token").setClientCertificate("cert").setSSLTrustStore("trustStore"), (e) ->
                Assert.assertTrue(e.getMessage().contains("Trust store and certificates cannot be used together"), e.getMessage()));
        t.apply(builderF.get().setOption(CredentialsManager.AUTHORIZATION_HEADER_KEY, "CustomAuth token").setClientCertificate("cert").setSSLTrustStore("trustStore"), (e) ->
                Assert.assertTrue(e.getMessage().contains("Trust store and certificates cannot be used together"), e.getMessage()));
    }

    @Test
    public void testFormatPropertyParsing() {
        Map<String, String> rawMap = new HashMap<>();
        rawMap.put("format", "csv");
        Map<String, Object> parsedMap = ClientConfigProperties.parseConfigMap(rawMap);
        Assert.assertEquals(parsedMap.get("format"), ClickHouseFormat.CSV);

        rawMap.clear();
        rawMap.put("format", "  jsoneachrow  ");
        parsedMap = ClientConfigProperties.parseConfigMap(rawMap);
        Assert.assertEquals(parsedMap.get("format"), ClickHouseFormat.JSONEachRow);

        rawMap.clear();
        rawMap.put("format", "CustomNewFormat");
        parsedMap = ClientConfigProperties.parseConfigMap(rawMap);
        Assert.assertEquals(parsedMap.get("format"), "CustomNewFormat");

        rawMap.clear();
        rawMap.put("format", "");
        parsedMap = ClientConfigProperties.parseConfigMap(rawMap);
        Assert.assertFalse(parsedMap.containsKey("format"), "Empty string format should result in key not present or null");

        rawMap.clear();
        rawMap.put("format", "   ");
        parsedMap = ClientConfigProperties.parseConfigMap(rawMap);
        Assert.assertFalse(parsedMap.containsKey("format"), "Whitespace format should result in key not present or null");
    }

    @Test
    public void testQueryFormatBuilder() {
        try (Client c1 = new Client.Builder().addEndpoint("http://localhost:8123").queryFormat(null).build()) {
            Assert.assertNull(c1.getConfiguration().get(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey()));
        }

        try (Client c2 = new Client.Builder().addEndpoint("http://localhost:8123").queryFormat("").build()) {
            Assert.assertNull(c2.getConfiguration().get(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey()));
        }

        try (Client c3 = new Client.Builder().addEndpoint("http://localhost:8123").queryFormat("   ").build()) {
            Assert.assertNull(c3.getConfiguration().get(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey()));
        }

        try (Client c4 = new Client.Builder().addEndpoint("http://localhost:8123").queryFormat("csv").build()) {
            Assert.assertEquals(c4.getConfiguration().get(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey()), "CSV");
        }

        try (Client c5 = new Client.Builder().addEndpoint("http://localhost:8123").queryFormat("  jsoneachrow  ").build()) {
            Assert.assertEquals(c5.getConfiguration().get(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey()), "JSONEachRow");
        }

        try (Client c6 = new Client.Builder().addEndpoint("http://localhost:8123").queryFormat("CustomNewFormat").build()) {
            Assert.assertEquals(c6.getConfiguration().get(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey()), "CustomNewFormat");
        }
    }

    @Test(timeOut = 15000)
    public void testRuntimeNetworkTimeoutAppliesToSubsequentRequests() throws Exception {
        WireMockServer server = new WireMockServer(WireMockConfiguration.options()
                .bindAddress("127.0.0.1").dynamicPort());
        server.start();
        try {
            server.stubFor(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse().withFixedDelay(500)
                            .withHeader("X-ClickHouse-Summary", "{\"read_rows\":\"0\",\"read_bytes\":\"0\"}")));

            try (Client client = new Client.Builder()
                    .addEndpoint("http://127.0.0.1:" + server.port())
                    .setUsername("default")
                    .setPassword("")
                    .setDefaultDatabase("default")
                    .setSocketTimeout(200)
                    .setMaxRetries(0)
                    .compressServerResponse(false)
                    .build()) {
                Assert.assertEquals(client.getNetworkTimeout(), 200);

                client.setNetworkTimeout(50);
                Assert.assertEquals(client.getNetworkTimeout(), 50);
                Exception error = Assert.expectThrows(Exception.class,
                        () -> client.execute("SELECT 1").get(5, TimeUnit.SECONDS));
                Assert.assertTrue(hasCause(error, SocketTimeoutException.class),
                        "Expected a socket timeout, got: " + error);

                CommandSettings requestSettings = new CommandSettings();
                requestSettings.setNetworkTimeout(0, MILLIS);
                try (CommandResponse response = client.execute("SELECT 1", requestSettings)
                        .get(5, TimeUnit.SECONDS)) {
                    Assert.assertEquals(response.getReadRows(), 0);
                }
                Assert.assertEquals(client.getNetworkTimeout(), 50);

                client.setNetworkTimeout(0, MILLIS);
                Assert.assertEquals(client.getNetworkTimeout(), 0);
                try (CommandResponse response = client.execute("SELECT 1").get(5, TimeUnit.SECONDS)) {
                    Assert.assertEquals(response.getReadRows(), 0);
                }
            }
        } finally {
            server.stop();
        }
    }

    @Test
    public void testNetworkTimeoutUnitConversionAndValidation() {
        try (Client client = new Client.Builder()
                .addEndpoint("http://127.0.0.1:1")
                .setUsername("default")
                .setPassword("")
                .build()) {
            client.setNetworkTimeout(2, SECONDS);
            Assert.assertEquals(client.getNetworkTimeout(), 2000);

            Assert.assertThrows(IllegalArgumentException.class, () -> client.setNetworkTimeout(-1));
            Assert.assertThrows(IllegalArgumentException.class, () -> client.setNetworkTimeout(-1, MILLIS));
            Assert.assertThrows(IllegalArgumentException.class,
                    () -> client.setNetworkTimeout((long) Integer.MAX_VALUE + 1, MILLIS));
            Assert.assertThrows(IllegalArgumentException.class, () -> client.setNetworkTimeout(1, null));
        }
    }

    @Test(groups = {"integration"})
    public void testOverrideSettings() throws Exception {
        final String clientTimezone = "America/Los_Angeles";
        try (Client client = newClient().setSessionTimezone(clientTimezone).build()) {

            final BiConsumer<QuerySettings, String> checkTzStmt = (settings, timezone) -> {
                GenericRecord firstRecord = client.queryAll("SELECT timezone()", settings).stream().findFirst().get();
                Assert.assertEquals(firstRecord.getString(1), timezone);
            };

            checkTzStmt.accept(new QuerySettings(), clientTimezone);

            final String altTimezone = "America/New_York";
            checkTzStmt.accept(new QuerySettings().setSessionTimezone(altTimezone), altTimezone);
            checkTzStmt.accept(new QuerySettings().setOption(ClientConfigProperties.serverSetting("session_timezone"), null), "UTC");
        }
    }

    public boolean isVersionMatch(String versionExpression, Client client) {
        List<GenericRecord> serverVersion = client.queryAll("SELECT version()");
        return ClickHouseVersion.of(serverVersion.get(0).getString(1)).check(versionExpression);
    }

    private void assertTableNotFoundInSession(Client client, String tableName, QuerySettings settings) {
        try {
            client.queryAll("SELECT * FROM " + tableName, settings);
            Assert.fail("Expected table to be unavailable in session: " + tableName);
        } catch (ClientException e) {
            Assert.assertTrue(e.getCause() instanceof ServerException, "Expected ServerException but got " + e.getCause());
            Assert.assertEquals(((ServerException) e.getCause()).getCode(), ServerException.TABLE_NOT_FOUND);
        }
    }

    private static boolean hasCause(Throwable error, Class<? extends Throwable> type) {
        Throwable current = error;
        while (current != null) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    protected Client.Builder newClient() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        boolean isSecure = isCloud();
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isSecure)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase());
    }
}
