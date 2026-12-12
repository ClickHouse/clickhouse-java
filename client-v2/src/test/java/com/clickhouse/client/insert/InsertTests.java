package com.clickhouse.client.insert;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.*;
import com.clickhouse.client.api.command.CommandResponse;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.data_formats.RowBinaryFormatWriter;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.data_formats.RowBinaryFormatSerializer;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.internal.ClientUtils;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.metrics.ClientMetrics;
import com.clickhouse.client.api.metrics.OperationMetrics;
import com.clickhouse.client.api.metrics.ServerMetrics;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.ClickHouseVersion;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorOutputStream;
import org.apache.commons.compress.compressors.snappy.SnappyCompressorOutputStream;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringEscapeUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.io.Writer;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPOutputStream;

import static com.clickhouse.client.ClusterTestUtils.waitForTableOnAllReplicas;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

@Test(groups = {"integration"})
public class InsertTests extends BaseIntegrationTest {
    protected Client client;
    protected InsertSettings settings;

    private boolean useClientCompression = false;

    private boolean useHttpCompression = false;

    private CompressionMethod compressionMethod = CompressionMethod.LZ4;

    static final int EXECUTE_CMD_TIMEOUT = 10; // seconds

    InsertTests() {
    }

    public InsertTests(boolean useClientCompression, boolean useHttpCompression, CompressionMethod compressionMethod) {
        this.useClientCompression = useClientCompression;
        this.useHttpCompression = useHttpCompression;
        this.compressionMethod = compressionMethod;
    }

    @BeforeMethod(groups = { "integration" })
    public void setUp() throws IOException {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        int bufferSize = (7 * 65500);
        client = newClient()
                .setSocketSndbuf(bufferSize)
                .setSocketRcvbuf(bufferSize)
                .setClientNetworkBufferSize(bufferSize)
                .build();

        settings = new InsertSettings()
                .setDeduplicationToken(RandomStringUtils.randomAlphabetic(36))
                .setQueryId(String.valueOf(UUID.randomUUID()));
    }

    protected Client.Builder newClient() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        boolean isSecure = isCloud();
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isSecure)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .compressClientRequest(useClientCompression)
                .useHttpCompression(useHttpCompression)
                .compressionMethod(compressionMethod)
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .serverSetting(ServerSettings.ASYNC_INSERT, "0")
                .serverSetting(ServerSettings.WAIT_END_OF_QUERY, "1")
                .setSharedOperationExecutor(Executors.newCachedThreadPool());
    }

    @AfterMethod(groups = { "integration" })
    public void tearDown() {
        client.close();
    }

    @Test(groups = { "integration" }, enabled = true)
    public void insertSimplePOJOs() throws Exception {
        String tableName = "simple_pojo_table";
        String createSQL = SamplePOJO.generateTableCreateSQL(tableName);
        String uuid = UUID.randomUUID().toString();

        initTable(tableName, createSQL);

        client.register(SamplePOJO.class, client.getTableSchema(tableName));
        List<Object> simplePOJOs = new ArrayList<>();

        for (int i = 0; i < 1000; i++) {
            simplePOJOs.add(new SamplePOJO());
        }
        settings.setQueryId(uuid);
        InsertResponse response = client.insert(tableName, simplePOJOs, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);

        OperationMetrics metrics = response.getMetrics();
        assertEquals(simplePOJOs.size(), metrics.getMetric(ServerMetrics.NUM_ROWS_WRITTEN).getLong());
        assertEquals(simplePOJOs.size(), response.getWrittenRows());
        assertTrue(metrics.getMetric(ClientMetrics.OP_DURATION).getLong() > 0);
        assertTrue(metrics.getMetric(ClientMetrics.OP_SERIALIZATION).getLong() > 0);
        assertEquals(metrics.getQueryId(), uuid);
        assertEquals(response.getQueryId(), uuid);
    }

    @Test(groups = { "integration" }, enabled = true)
    public void testInsertResponseStats() throws Exception {
        String tableName = "insert_response_stats_table";
        String createSQL = SamplePOJO.generateTableCreateSQL(tableName);
        String uuid = UUID.randomUUID().toString();

        initTable(tableName, createSQL);

        client.register(SamplePOJO.class, client.getTableSchema(tableName));
        List<Object> simplePOJOs = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            simplePOJOs.add(new SamplePOJO());
        }

        settings.setQueryId(uuid);
        try (InsertResponse response = client.insert(tableName, simplePOJOs, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
            assertEquals(response.getWrittenRows(), simplePOJOs.size());
            assertTrue(response.getWrittenBytes() > 0, "written bytes should be positive");
            // server reads back the inserted rows to write them, so read counters are populated
            assertTrue(response.getReadRows() >= 0, "read rows should be non-negative");
            assertTrue(response.getReadBytes() >= 0, "read bytes should be non-negative");
            assertTrue(response.getServerTime() >= 0, "server time should be non-negative");
            assertTrue(response.getResultRows() >= 0, "result rows should be non-negative");
            assertEquals(response.getQueryId(), uuid);
            Assert.assertNotNull(response.getMetrics(), "metrics should be present");
            Assert.assertTrue(ClientUtils.isNotBlank(response.getServerDisplayName()));
            Assert.assertNotNull(response.getResponseHeaders(), "response headers should be present");
        }
    }

    @Test(groups = { "integration" }, enabled = true)
    public void insertPOJOWithJSON() throws Exception {
        if (isCloud()) {
            return; // not working because of Code: 452. DB::Exception: Setting allow_experimental_json_type should not be changed. (SETTING_CONSTRAINT_VIOLATION)
            // but without this setting it doesn't let to create a table
        }
        List<GenericRecord> serverVersion = client.queryAll("SELECT version()");
        if (ClickHouseVersion.of(serverVersion.get(0).getString(1)).check("(,24.8]")) {
            System.out.println("Test is skipped: feature is supported since 24.8");
            return;
        }

        final String tableName = "pojo_with_json_table";
        final String createSQL = PojoWithJSON.createTable(tableName);
        final String originalJsonStr = "{\"a\":{\"b\":\"42\"},\"c\":[\"1\",\"2\",\"3\"]}";


        CommandSettings commandSettings = new CommandSettings();
        commandSettings.serverSetting("allow_experimental_json_type", "1");
        client.execute("DROP TABLE IF EXISTS " + tableName, commandSettings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        client.execute(createSQL, commandSettings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        waitForTableOnAllReplicas(client, tableName);

        client.register(PojoWithJSON.class, client.getTableSchema(tableName));
        PojoWithJSON pojo = new PojoWithJSON();
        pojo.setEventPayload(originalJsonStr);
        List<Object> data = Arrays.asList(pojo);

        InsertSettings insertSettings = new InsertSettings()
                .serverSetting(ServerSettings.INPUT_FORMAT_BINARY_READ_JSON_AS_STRING, "1");
        InsertResponse response = client.insert(tableName, data, insertSettings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        assertEquals(response.getWrittenRows(), 1);

        QuerySettings settings = new QuerySettings()
                .setFormat(ClickHouseFormat.CSV);
        try (QueryResponse resp = client.query("SELECT * FROM " + tableName, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
            BufferedReader reader = new BufferedReader(new InputStreamReader(resp.getInputStream()));
            String jsonStr = StringEscapeUtils.unescapeCsv(reader.lines().findFirst().get());
            Assert.assertEquals(jsonStr, originalJsonStr);
        }
    }

    @Test(groups = { "integration" }, enabled = true)
    public void insertPOJOAndReadBack() throws Exception {
        final String tableName = "single_pojo_table";
        final String createSQL = SamplePOJO.generateTableCreateSQL(tableName);
        final SamplePOJO pojo = new SamplePOJO();

        initTable(tableName, createSQL);

        client.register(SamplePOJO.class, client.getTableSchema(tableName));

        System.out.println("Inserting POJO: " + pojo);
        try (InsertResponse response = client.insert(tableName, Collections.singletonList(pojo), settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
            Assert.assertEquals(response.getWrittenRows(), 1);
        }

        try (QueryResponse queryResponse =
                client.query("SELECT * FROM " + tableName + " LIMIT 1").get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {

            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(queryResponse);
            Assert.assertNotNull(reader.next());

            Assert.assertEquals(reader.getByte("byteValue"), pojo.getByteValue());
            Assert.assertEquals(reader.getByte("int8"), pojo.getInt8());
            Assert.assertEquals(reader.getShort("uint8"), pojo.getUint8());
            Assert.assertEquals(reader.getShort("int16"), pojo.getInt16());
            Assert.assertEquals(reader.getInteger("int32"), pojo.getInt32());
            Assert.assertEquals(reader.getLong("int64"), pojo.getInt64());
            Assert.assertEquals(reader.getFloat("float32"), pojo.getFloat32());
            Assert.assertEquals(reader.getDouble("float64"), pojo.getFloat64());
            Assert.assertEquals(reader.getString("string"), pojo.getString());
            Assert.assertEquals(reader.getString("fixedString"), pojo.getFixedString());
            Assert.assertTrue(reader.getZonedDateTime("zonedDateTime").isEqual(pojo.getZonedDateTime().withNano(0)));
            Assert.assertTrue(reader.getZonedDateTime("zonedDateTime64").isEqual(pojo.getZonedDateTime64()));
            Assert.assertTrue(reader.getOffsetDateTime("offsetDateTime").isEqual(pojo.getOffsetDateTime().withNano(0)));
            Assert.assertTrue(reader.getOffsetDateTime("offsetDateTime64").isEqual(pojo.getOffsetDateTime64()));
            Assert.assertEquals(reader.getInstant("instant"), pojo.getInstant().with(ChronoField.MICRO_OF_SECOND, 0));
            Assert.assertEquals(reader.getInstant("instant64"), pojo.getInstant64());
        }
    }

    @Test
    public void testInsertingPOJOWithNullValueForNonNullableColumn() throws Exception {
        final String tableName = "single_pojo_table";
        final String createSQL = SamplePOJO.generateTableCreateSQL(tableName);
        final SamplePOJO pojo = new SamplePOJO();

        pojo.setBoxedByte(null);

        initTable(tableName, createSQL);

        client.register(SamplePOJO.class, client.getTableSchema(tableName));

        try (InsertResponse response = client.insert(tableName, Collections.singletonList(pojo), settings).get(30, TimeUnit.SECONDS)) {
            fail("Should have thrown an exception");
        } catch (ClickHouseException e) {
            assertTrue(e.getCause() instanceof  IllegalArgumentException);
        }
    }

    @Test(groups = { "integration" }, dataProvider = "failedBodyWriteProvider")
    public void testFailedBodyWriteStoresNoRows(String operation, Class<? extends Throwable> causeType,
                                                String causeMessage) throws Exception {
        final String tableName = "failed_body_write_" + operation;
        initTable(tableName, "CREATE TABLE " + tableName + " (str String, int32 Int32) ORDER BY ()");
        final int rows = 50_000;
        final String queryId = settings.getQueryId();
        final QuerySettings querySettings = new QuerySettings().setQueryId(queryId);
        // The body of each case must fit in one insert block: the server stores a block that it completed before
        // the request was cancelled.
        for (String[] setting : new String[][] {{"max_insert_block_size", "1048449"},
                {"min_insert_block_size_rows", "1048449"}, {"min_insert_block_size_bytes", "268402944"}}) {
            settings.serverSetting(setting[0], setting[1]);
            querySettings.serverSetting(setting[0], setting[1]);
        }

        Exception e = Assert.expectThrows(Exception.class, () -> {
            switch (operation) {
                case "pojo":
                    client.register(SimplePOJO.class, client.getTableSchema(tableName));
                    List<Object> pojos = new ArrayList<>();
                    for (int i = 0; i < rows; i++) {
                        pojos.add(new SimplePOJO());
                    }
                    SimplePOJO invalid = new SimplePOJO();
                    invalid.setStr(null);
                    pojos.add(invalid);
                    client.insert(tableName, pojos, settings).get(30, TimeUnit.SECONDS).close();
                    break;
                case "writer":
                    TableSchema schema = client.getTableSchema(tableName);
                    client.insert(tableName, out -> {
                        RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, ClickHouseFormat.RowBinary);
                        for (int i = 0; i < rows; i++) {
                            w.setValue(1, RandomStringUtils.randomAlphanumeric(100));
                            w.setValue(2, i);
                            w.commitRow();
                        }
                        throw new IOException(causeMessage);
                    }, ClickHouseFormat.RowBinary, settings).get(30, TimeUnit.SECONDS).close();
                    break;
                case "closing_writer":
                    TableSchema closingSchema = client.getTableSchema(tableName);
                    client.insert(tableName, out -> {
                        try (OutputStream body = new BufferedOutputStream(out)) {
                            RowBinaryFormatWriter w = new RowBinaryFormatWriter(body, closingSchema, ClickHouseFormat.RowBinary);
                            for (int i = 0; i < rows; i++) {
                                w.setValue(1, RandomStringUtils.randomAlphanumeric(100));
                                w.setValue(2, i);
                                w.commitRow();
                            }
                            throw new IOException(causeMessage);
                        }
                    }, ClickHouseFormat.RowBinary, settings).get(30, TimeUnit.SECONDS).close();
                    break;
                case "write_after_close":
                    client.insert(tableName, out -> {
                        for (int i = 0; i < rows; i++) {
                            out.write(("'" + RandomStringUtils.randomAlphanumeric(100) + "'\t" + i + "\n")
                                    .getBytes(StandardCharsets.UTF_8));
                        }
                        out.close();
                        out.write('\n');
                    }, ClickHouseFormat.TSV, settings).get(30, TimeUnit.SECONDS).close();
                    break;
                case "flush_after_close":
                    client.insert(tableName, out -> {
                        for (int i = 0; i < rows; i++) {
                            out.write((RandomStringUtils.randomAlphanumeric(100) + "\t" + i + "\n")
                                    .getBytes(StandardCharsets.UTF_8));
                        }
                        out.close();
                        out.flush();
                        throw new IOException(causeMessage);
                    }, ClickHouseFormat.TSV, settings).get(30, TimeUnit.SECONDS).close();
                    break;
                case "sql":
                    client.queryStream(out -> {
                        out.write(("INSERT INTO " + tableName + " VALUES ").getBytes(StandardCharsets.UTF_8));
                        for (int i = 0; i < rows; i++) {
                            out.write(("('" + RandomStringUtils.randomAlphanumeric(100) + "', " + i + "),")
                                    .getBytes(StandardCharsets.UTF_8));
                        }
                        throw new IOException(causeMessage);
                    }, querySettings).get(30, TimeUnit.SECONDS).close();
                    break;
                case "closing_sql":
                    client.queryStream(out -> {
                        try (Writer body = new OutputStreamWriter(out, StandardCharsets.UTF_8)) {
                            body.write("INSERT INTO " + tableName + " VALUES ");
                            for (int i = 0; i < rows; i++) {
                                body.write("('" + RandomStringUtils.randomAlphanumeric(100) + "', " + i + "),");
                            }
                            throw new IOException(causeMessage);
                        }
                    }, querySettings).get(30, TimeUnit.SECONDS).close();
                    break;
                default:
                    fail("Unknown operation " + operation);
            }
        });

        assertTrue(ExceptionUtils.getThrowableList(e).stream()
                        .anyMatch(c -> causeType.isInstance(c) && c.getMessage().contains(causeMessage)),
                "The caller must get the error of the body writer: " + ExceptionUtils.getStackTrace(e));
        Assert.assertNotEquals(waitForQueryEnd(queryId), "QueryFinish", "The server must not finish the INSERT");
        assertEquals(client.queryAll("SELECT count() FROM " + tableName).get(0).getLong(1), 0L);
    }

    @DataProvider
    public static Object[][] failedBodyWriteProvider() {
        return new Object[][] {
                {"pojo", IllegalArgumentException.class, "'str'"},
                {"writer", IOException.class, "body source failed"},
                {"closing_writer", IOException.class, "body source failed"},
                {"write_after_close", IOException.class, "Stream already closed"},
                {"flush_after_close", IOException.class, "body source failed"},
                {"sql", IOException.class, "body source failed"},
                {"closing_sql", IOException.class, "body source failed"},
        };
    }

    @Test(groups = { "integration" })
    public void testWriterFlushAfterCloseStoresRows() throws Exception {
        final String tableName = "writer_flush_after_close";
        initTable(tableName, "CREATE TABLE " + tableName + " (str String, int32 Int32) ORDER BY ()");

        try (InsertResponse response = client.insert(tableName, out -> {
            out.write("a\t1\nb\t2\n".getBytes(StandardCharsets.UTF_8));
            out.close();
            out.flush();
            out.close();
        }, ClickHouseFormat.TSV, settings).get(30, TimeUnit.SECONDS)) {
            assertEquals(response.getWrittenRows(), 2);
        }

        List<GenericRecord> records = client.queryAll("SELECT str, int32 FROM " + tableName + " ORDER BY int32");
        assertEquals(records.size(), 2);
        assertEquals(records.get(0).getString(1), "a");
        assertEquals(records.get(1).getString(1), "b");
    }

    @Test(groups = { "integration" })
    public void testRetryAfterFailedBodyWriteStoresRowsOnce() throws Exception {
        final String tableName = "failed_body_write_retry";
        initTable(tableName, "CREATE TABLE " + tableName + " (str String, int32 Int32) ORDER BY ()");
        final int rows = 50_000;
        TableSchema schema = client.getTableSchema(tableName);
        AtomicInteger attempts = new AtomicInteger();

        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, ClickHouseFormat.RowBinary);
            for (int i = 0; i < rows; i++) {
                w.setValue(1, RandomStringUtils.randomAlphanumeric(100));
                w.setValue(2, i);
                w.commitRow();
            }
            if (attempts.incrementAndGet() == 1) {
                throw new ConnectException("connection lost");
            }
        }, ClickHouseFormat.RowBinary, new InsertSettings()).get(30, TimeUnit.SECONDS)) {
            assertEquals(response.getWrittenRows(), rows);
        }

        assertEquals(attempts.get(), 2);
        assertEquals(client.queryAll("SELECT count() FROM " + tableName).get(0).getLong(1), (long) rows);
    }

    /**
     * Waits until the server ends the query and returns the type of its last {@code system.query_log} record, or
     * {@code null} when the server did not log an end of the query within the timeout. Cloud flushes the log by
     * itself.
     */
    private String waitForQueryEnd(String queryId) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            if (!isCloud()) {
                client.execute("SYSTEM FLUSH LOGS" + onCluster()).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS).close();
            }
            List<GenericRecord> records = client.queryAll("SELECT toString(type) AS type FROM clusterAllReplicas('default', system.query_log)"
                    + " WHERE query_id = '" + queryId + "' AND type != 'QueryStart' AND event_date >= today() - 1");
            if (!records.isEmpty()) {
                return records.get(0).getString("type");
            }
            Thread.sleep(250);
        }
        return null;
    }

    @Test(groups = { "integration" }, enabled = true)
    public void insertRawData() throws Exception {
        final String tableName = "raw_data_table";
        final String createSQL = "CREATE TABLE " + tableName +
                " (Id UInt32, event_ts Timestamp, name String, p1 Int64, p2 String) ORDER BY ()";

        initTable(tableName, createSQL);

        settings.setInputStreamCopyBufferSize(8198 * 2);
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        PrintWriter writer = new PrintWriter(data);
        for (int i = 0; i < 1000; i++) {
            writer.printf("%d\t%s\t%s\t%d\t%s\n", i, "2021-01-01 00:00:00", "name" + i, i, "p2");
        }
        writer.flush();
        InsertResponse response = client.insert(tableName, new ByteArrayInputStream(data.toByteArray()),
                ClickHouseFormat.TSV, settings).get(30, TimeUnit.SECONDS);
        OperationMetrics metrics = response.getMetrics();
        assertEquals((int)response.getWrittenRows(), 1000 );

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + tableName);
        assertEquals(records.size(), 1000);

        for (int i = 0; i < records.size(); i++) {
            assertEquals(records.get(i).getInteger(1), i);
            assertEquals(records.get(i).getString("event_ts"), "2021-01-01 00:00:00");
            assertEquals(records.get(i).getString("name"), "name" + i);
            assertEquals(records.get(i).getInteger("p1"), i);
            assertEquals(records.get(i).getString("p2"), "p2");
        }
    }

    @Test(groups = { "integration" }, dataProvider = "insertRawDataAsyncProvider", dataProviderClass = InsertTests.class)
    public void insertRawDataAsync(boolean async) throws Exception {
        final String tableName = "raw_data_table_async";
        final String createSQL = "CREATE TABLE " + tableName +
                " (Id UInt32, event_ts Timestamp, name String, p1 Int64, p2 String) ORDER BY ()";

        initTable(tableName, createSQL);

        InsertSettings localSettings = new InsertSettings(settings.getAllSettings());
        localSettings.setOption(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), async);
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        PrintWriter writer = new PrintWriter(data);
        for (int i = 0; i < 1000; i++) {
            writer.printf("%d\t%s\t%s\t%d\t%s\n", i, "2021-01-01 00:00:00", "name" + i, i, "p2");
        }
        writer.flush();
        client.insert(tableName, new ByteArrayInputStream(data.toByteArray()),
                ClickHouseFormat.TSV, localSettings).whenComplete((response, throwable) -> {
                assertEquals((int)response.getWrittenRows(), 1000 );

                List<GenericRecord> records = client.queryAll("SELECT * FROM " + tableName);
                assertEquals(records.size(), 1000);
        })
        .join().close(); // wait operation complete. only for tests
    }

    @DataProvider
    public static Object[][] insertRawDataAsyncProvider(){
        return new Object[][] {
                {true}, // async
                {false} // blocking
        };
    }

    @Test(groups = { "integration" }, dataProvider = "insertRawDataSimpleDataProvider", dataProviderClass = InsertTests.class)
    public void insertRawDataSimple(String tableName) throws Exception {
//        final String tableName = "raw_data_table";
        final String createSql = String.format("CREATE TABLE IF NOT EXISTS %s " +
                " (Id UInt32, event_ts Timestamp, name String, p1 Int64, p2 String) ORDER BY ()", tableName);

        initTable(tableName, createSql);

        InsertSettings settings = new InsertSettings()
                .setDeduplicationToken(RandomStringUtils.randomAlphabetic(36))
                .setQueryId(String.valueOf(UUID.randomUUID()))
                .setInputStreamCopyBufferSize(8198 * 2);
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        PrintWriter writer = new PrintWriter(data);
        int numberOfRecords = 1000;
        for (int i = 0; i < numberOfRecords; i++) {
            writer.printf("%d\t%s\t%s\t%d\t%s\n", i, "2021-01-01 00:00:00", "name" + i, i, "p2");
        }
        writer.flush();
        InsertResponse response = client.insert(tableName, new ByteArrayInputStream(data.toByteArray()),
                ClickHouseFormat.TSV, settings).get(30, TimeUnit.SECONDS);
        OperationMetrics metrics = response.getMetrics();
        assertEquals((int)response.getWrittenRows(), numberOfRecords );
    }

    @Test(groups = { "integration" })
    public void insertRawDataFewerColumns() throws Exception {
        final String tableName = "raw_data_select_columns_table";
        final String createSQL = "CREATE TABLE " + tableName +
                " (Id UInt32, event_ts Timestamp, name String, p1 Int64, p2 String, p3 String, p4 Int8) ORDER BY ()";
        List<String> columnNames = Arrays.asList("Id", "event_ts", "name", "p1", "p2");

        initTable(tableName, createSQL);

        settings.setInputStreamCopyBufferSize(8198 * 2);
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        PrintWriter writer = new PrintWriter(data);
        for (int i = 0; i < 1000; i++) {
            writer.printf("%d\t%s\t%s\t%d\t%s\n", i, "2021-01-01 00:00:00", "name" + i, i, "p2");
        }
        writer.flush();
        InsertResponse response = client.insert(tableName, columnNames, new ByteArrayInputStream(data.toByteArray()),
                ClickHouseFormat.TSV, settings).get(30, TimeUnit.SECONDS);
        OperationMetrics metrics = response.getMetrics();
        assertEquals((int)response.getWrittenRows(), 1000 );

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + tableName);
        assertEquals(records.size(), 1000);
    }

    @DataProvider(name = "insertRawDataSimpleDataProvider")
    public static Object[][] insertRawDataSimpleDataProvider() {
        return new Object[][] {
            {"raw_data_table"},
            {"`raw_data_table`"},
            {"`" + ClickHouseServerForTest.getDatabase() + ".raw_data_table`"},
        };
    }

    @Test(groups = { "integration" })
    public void testInsertMetricsOperationId() throws Exception {
        final String tableName = "insert_metrics_test";
        final String createSQL = "CREATE TABLE " + tableName +
                                 " (Id UInt32, event_ts Timestamp, name String, p1 Int64, p2 String) ORDER BY ()";

        initTable(tableName, createSQL);

        ByteArrayOutputStream data = new ByteArrayOutputStream();
        PrintWriter writer = new PrintWriter(data);
        int numberOfRecords = 3;
        for (int i = 0; i < numberOfRecords; i++) {
            writer.printf("%d\t%s\t%s\t%d\t%s\n", i, "2021-01-01 00:00:00", "name" + i, i, "p2");
        }
        writer.flush();

        InsertSettings settings = new InsertSettings()
            .setQueryId(String.valueOf(UUID.randomUUID()))
            .setOperationId(UUID.randomUUID().toString());
        InsertResponse response = client.insert(tableName, new ByteArrayInputStream(data.toByteArray()),
            ClickHouseFormat.TSV, settings).get(30, TimeUnit.SECONDS);
        OperationMetrics metrics = response.getMetrics();
        assertEquals((int)response.getWrittenRows(), numberOfRecords );
        assertEquals(metrics.getQueryId(), settings.getQueryId());
        assertTrue(metrics.getMetric(ClientMetrics.OP_DURATION).getLong() > 0);
    }

    @Test(groups = { "integration" })
    public void testInsertSettingsAddDatabase() throws Exception {
        final String tableName = "insert_settings_database_test";
        final String new_database = client.getDefaultDatabase() +  "_new_database_" + System.currentTimeMillis();
        final String createDatabaseSQL = "CREATE DATABASE IF NOT EXISTS " + new_database + onCluster();
        final String createTableSQL = "CREATE TABLE IF NOT EXISTS " + new_database + "." + tableName + onCluster() +
                                 " (Id UInt32, event_ts Timestamp, name String, p1 Int64, p2 String) ORDER BY ()";
        final String dropDatabaseSQL = "DROP DATABASE IF EXISTS " + new_database + onCluster();

        try {
            client.execute(dropDatabaseSQL).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS).close();
            client.execute(createDatabaseSQL).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS).close();
            client.execute(createTableSQL).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS).close();

            InsertSettings insertSettings = settings.setInputStreamCopyBufferSize(8198 * 2)
                    .setDeduplicationToken(RandomStringUtils.randomAlphabetic(36))
                    .setQueryId(String.valueOf(UUID.randomUUID()))
                    .setDatabase(new_database);

            ByteArrayOutputStream data = new ByteArrayOutputStream();
            PrintWriter writer = new PrintWriter(data);
            final int rows = 1000;
            for (int i = 0; i < rows; i++) {
                writer.printf("%d\t%s\t%s\t%d\t%s\n", i, "2021-01-01 00:00:00", "name" + i, i, "p2");
            }
            writer.flush();
            InsertResponse response = client.insert(tableName, new ByteArrayInputStream(data.toByteArray()),
                    ClickHouseFormat.TSV, insertSettings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
            assertEquals((int) response.getWrittenRows(), rows);

            List<GenericRecord> records = client.queryAll("SELECT * FROM " + new_database + "." + tableName);
            assertEquals(records.size(), rows);
        } finally {
            client.execute(dropDatabaseSQL);
        }
    }

    @Test(groups = {"integration"}, dataProviderClass = InsertTests.class, dataProvider = "logCommentDataProvider")
    public void testLogComment(String logComment) throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        InsertSettings settings = new InsertSettings()
                .setQueryId(UUID.randomUUID().toString())
                .logComment(logComment);

        final String tableName = "test_log_comment_pojo";
        final String createSQL = SamplePOJO.generateTableCreateSQL(tableName);
        final SamplePOJO pojo = new SamplePOJO();

        initTable(tableName, createSQL);

        client.register(SamplePOJO.class, client.getTableSchema(tableName));

        try (InsertResponse response = client.insert(tableName, Collections.singletonList(pojo), settings).get(30, TimeUnit.SECONDS)) {
            Assert.assertEquals(response.getWrittenRows(), 1);
        }

        try (CommandResponse resp = client.execute("SYSTEM FLUSH LOGS" + onCluster()).get()) {
        }

        int attempts = 10;
        for (int i = 0; i < attempts; i++) {
            List<GenericRecord> logRecords = client.queryAll("SELECT query_id, log_comment FROM clusterAllReplicas('default', system.query_log) WHERE query_id = '" + settings.getQueryId() + "'");
            if (logRecords.isEmpty() && i + 1 < attempts) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    throw new RuntimeException("Failed because sleep was interrupted");
                }
                continue;
            }
            Assert.assertFalse(logRecords.isEmpty(), "Log records should not be empty");
            Assert.assertEquals(logRecords.get(0).getString("query_id"), settings.getQueryId());
            Assert.assertEquals(logRecords.get(0).getString("log_comment"), logComment == null ? "" : logComment);
            break;
        }
    }

    @Test(groups = { "integration" })
    public void testInsertSettingsDeduplicationToken() throws Exception {
        final String tableName = "insert_settings_database_test";
        final String createTableSQL = "CREATE TABLE " + tableName + " ( A Int64 ) ORDER BY A SETTINGS " +
                "non_replicated_deduplication_window = 100";
        final String deduplicationToken = RandomStringUtils.randomAlphabetic(36);

        initTable(tableName, createTableSQL);

        InsertSettings insertSettings = settings.setInputStreamCopyBufferSize(8198 * 2)
                .setDeduplicationToken(deduplicationToken);

        for (int i = 0; i < 3; ++i) {
            ByteArrayOutputStream data = new ByteArrayOutputStream();
            PrintWriter writer = new PrintWriter(data);
            writer.printf("%d\n", i);
            writer.flush();
            InsertResponse response = client.insert(tableName, new ByteArrayInputStream(data.toByteArray()), ClickHouseFormat.TSV, insertSettings)
                    .get(30, TimeUnit.SECONDS);
            response.close();
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + tableName);
        assertEquals(records.size(), 1);
    }

    @DataProvider( name = "logCommentDataProvider")
    public static Object[] logCommentDataProvider() {
        return new Object[][] {
                { "Test log comment" },
                { "Another log comment?" },
                { "Log comment with special characters: !@#$%^&*()" },
                { "Log comment with unicode: 你好" },
                { "", },
                { "               "},
                { null }
        };
    }

    @Test(enabled = false)
    public void testWriter() throws Exception {
        String tableName = "very_long_table_name_with_uuid_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (name String, " +
                "  v1 Float32, " +
                "  v2 Float32, " +
                "  attrs Nullable(String), " +
                "  corrected_time DateTime('UTC') DEFAULT now()," +
                "  special_attr Nullable(Int8) DEFAULT -1)" +
                "  ORDER by ()";

        initTable(tableName, tableCreate);

        ZonedDateTime correctedTime = Instant.now().atZone(ZoneId.of("UTC"));
        Object[][] rows = new Object[][] {
                {"foo1", 0.3f, 0.6f, "a=1,b=2,c=5", correctedTime, 10},
                {"foo2", 0.6f, 0.1f, "a=1,b=2,c=5", correctedTime, null},
                {"foo3", 0.7f, 0.4f, "a=1,b=2,c=5", null, null},
                {"foo4", 0.8f, 0.5f, null, null, null},
        };

        TableSchema schema = client.getTableSchema(tableName);

        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatSerializer formatWriter = new RowBinaryFormatSerializer(out);
            for (Object[] row : rows) {
                formatWriter.writeString((String) row[0]);
                formatWriter.writeFloat32((float)row[1]);
                formatWriter.writeFloat32((float)row[2]);
                if (row[3] == null) {
                    formatWriter.writeNull();
                } else {
                    formatWriter.writeString((String) row[3]);
                }
                if (row[4] == null) {
                    formatWriter.writeDefault();
                } else {
                    formatWriter.writeDateTime((ZonedDateTime) row[4], null);
                }
                if (row[5] == null) {
                    formatWriter.writeDefault();
                } else {
                    formatWriter.writeInt8(((Integer) row[5]).byteValue());
                }
            }
        }, ClickHouseFormat.RowBinaryWithDefaults, new InsertSettings()).get()) {
            System.out.println("Rows written: " + response.getWrittenRows());
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM \"" + tableName  + "\"" );

        for (GenericRecord record : records) {
            System.out.println("> " + record.getString(1) + ", " + record.getFloat(2) + ", " + record.getFloat(3));
        }
    }

    @Test
    public void testAdvancedWriter() throws Exception {
        String tableName = "very_long_table_name_with_uuid_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (name String, " +
                "  v1 Float32, " +
                "  v2 Float32, " +
                "  attrs Nullable(String), " +
                "  corrected_time DateTime('UTC') DEFAULT now()," +
                "  special_attr Nullable(Int8) DEFAULT -1)" +
                "  ORDER by ()";

        initTable(tableName, tableCreate);

        ZonedDateTime correctedTime = Instant.now().atZone(ZoneId.of("UTC"));
        Object[][] rows = new Object[][] {
                {"foo1", 0.3f, 0.6f, "a=1,b=2,c=5", correctedTime, 10},
                {"foo2", 0.6f, 0.1f, "a=1,b=2,c=5", correctedTime, null},
                {"foo3", 0.7f, 0.4f, "a=1,b=2,c=5", null, null},
                {"foo4", 0.8f, 0.5f, null, null, null},
        };

        TableSchema schema = client.getTableSchema(tableName);

        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;
        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            for (Object[] row : rows) {
                for (int i = 0; i < row.length; i++) {
                    w.setValue(i + 1, row[i]);
                }
                w.commitRow();
            }
        }, format, new InsertSettings()).get()) {
            System.out.println("Rows written: " + response.getWrittenRows());
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM \"" + tableName  + "\"" );

        for (GenericRecord record : records) {
            System.out.println("> " + record.getString(1) + ", " + record.getFloat(2) + ", " + record.getFloat(3));
        }
    }

    @Test
    public void testWriterWithMaterialize() throws Exception {
        String tableName = "table_name_with_materialize";
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (name String, " +
                "  v1 Float32, " +
                "  v2 Float32, " +
                "  attrs Nullable(String), " +
                "  corrected_time DateTime('UTC') DEFAULT now()," +
                "  special_attr Nullable(Int8) DEFAULT -1," +
                "  name_lower String MATERIALIZED lower(name)," +
                "  name_lower_alias String ALIAS lower(name)," +
                "  unhexed String EPHEMERAL," +
                "  hexed FixedString(4) DEFAULT unhex(unhexed)" +
                "  ) ORDER by (name)";

        initTable(tableName, tableCreate);

        ZonedDateTime correctedTime = Instant.now().atZone(ZoneId.of("UTC"));
        Object[][] rows = new Object[][] {
                {"foo1", 0.3f, 0.6f, "a=1,b=2,c=5", correctedTime, 10, "Z��"},
                {"foo2", 0.6f, 0.1f, "a=1,b=2,c=5", correctedTime, null, "Z��"},
                {"foo3", 0.7f, 0.4f, "a=1,b=2,c=5", null, null, "Z��"},
                {"foo4", 0.8f, 0.5f, null, null, null, "Z��"},
        };

        TableSchema schema = client.getTableSchema(tableName);

        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;
        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            for (Object[] row : rows) {
                for (int i = 0; i < row.length; i++) {
                    w.setValue(i + 1, row[i]);
                }
                w.commitRow();
            }
        }, format, new InsertSettings()).get()) {
            System.out.println("Rows written: " + response.getWrittenRows());
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM \"" + tableName  + "\"" );

        for (GenericRecord record : records) {
            System.out.println("> " + record.getString(1) + ", " + record.getFloat(2) + ", " + record.getFloat(3));
        }
    }

    @Test
    public void testCollectionInsert() throws Exception {
        String tableName = "very_long_table_name_with_uuid_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (name String, " +
                "  v1 Float32, " +
                "  v2 Float32, " +
                "  attrs Nullable(String), " +
                "  corrected_time DateTime('UTC') DEFAULT now()," +
                "  special_attr Nullable(Int8) DEFAULT -1)" +
                "  ORDER by ()";

        initTable(tableName, tableCreate);

        String correctedTime = Instant.now().atZone(ZoneId.of("UTC")).format(DataTypeUtils.DATETIME_FORMATTER);
        String[] rows = new String[] {
                "{ \"name\": \"foo1\", \"v1\": 0.3, \"v2\": 0.6, \"attrs\": \"a=1,b=2,c=5\", \"corrected_time\": \"" + correctedTime + "\", \"special_attr\": 10}",
                "{ \"name\": \"foo1\", \"v1\": 0.3, \"v2\": 0.6, \"attrs\": \"a=1,b=2,c=5\", \"corrected_time\": \"" + correctedTime + "\"}",
                "{ \"name\": \"foo1\", \"v1\": 0.3, \"v2\": 0.6, \"attrs\": \"a=1,b=2,c=5\" }",
                "{ \"name\": \"foo1\", \"v1\": 0.3, \"v2\": 0.6 }",
        };

        try (InsertResponse response = client.insert(tableName, out -> {
            for (String row : rows) {
                out.write(row.getBytes());
            }
        }, ClickHouseFormat.JSONEachRow, new InsertSettings()).get()) {
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM \"" + tableName  + "\"" );
        assertEquals(records.size(), 4);
    }

//    static {
//        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "DEBUG");
//    }

    @Test(groups = {"integration"}, dataProvider = "testAppCompressionDataProvider", dataProviderClass = InsertTests.class)
    public void testAppCompression(String algo) throws Exception {
        String tableName = "very_long_table_name_with_uuid_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (name String, " +
                "  v1 Float32, " +
                "  v2 Float32, " +
                "  attrs Nullable(String), " +
                "  corrected_time DateTime('UTC') DEFAULT now()," +
                "  special_attr Nullable(Int8) DEFAULT -1)" +
                "  ORDER by ()";

        initTable(tableName, tableCreate);

        String correctedTime = Instant.now().atZone(ZoneId.of("UTC")).format(DataTypeUtils.DATETIME_FORMATTER);
        String[] data = new String[] {
                "{ \"name\": \"foo1\", \"v1\": 0.3, \"v2\": 0.6, \"attrs\": \"a=1,b=2,c=5\", \"corrected_time\": \"" + correctedTime + "\", \"special_attr\": 10}",
                "{ \"name\": \"foo1\", \"v1\": 0.3, \"v2\": 0.6, \"attrs\": \"a=1,b=2,c=5\", \"corrected_time\": \"" + correctedTime + "\"}",
                "{ \"name\": \"foo1\", \"v1\": 0.3, \"v2\": 0.6, \"attrs\": \"a=1,b=2,c=5\" }",
                "{ \"name\": \"foo1\", \"v1\": 0.3, \"v2\": 0.6 }",
        };

        byte[][] compressedData = new byte[data.length][];
        for (int i = 0 ; i < data.length; i++) {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            if (algo.equalsIgnoreCase("gzip")) {
                GZIPOutputStream gz = new GZIPOutputStream(baos);
                gz.write(data[i].getBytes(StandardCharsets.UTF_8));
                gz.finish();
            } else if (algo.equalsIgnoreCase("lz4")) {
                FramedLZ4CompressorOutputStream lz4 = new FramedLZ4CompressorOutputStream(baos);
                lz4.write(data[i].getBytes(StandardCharsets.UTF_8));
                lz4.finish();
            } else if (algo.equalsIgnoreCase("snappy")) {
                byte bytes[] = data[i].getBytes(StandardCharsets.UTF_8);

                SnappyCompressorOutputStream snappy = new SnappyCompressorOutputStream(baos,bytes.length, 32);
                snappy.write(bytes);
                snappy.finish();
            }
            compressedData[i] = baos.toByteArray();
        }

        InsertSettings insertSettings = new InsertSettings()
                .appCompressedData(true, algo);
        try (InsertResponse response = client.insert(tableName, out -> {
            for (byte[] row : compressedData) {
                out.write(row);
            }
        }, ClickHouseFormat.JSONEachRow, insertSettings).get()) {
            System.out.println("Rows written: " + response.getWrittenRows());
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM \"" + tableName  + "\"" );

        for (GenericRecord record : records) {
            System.out.println("> " + record.getString(1) + ", " + record.getFloat(2) + ", " + record.getFloat(3));
        }
    }

    @DataProvider(name = "testAppCompressionDataProvider")
    public static Object[][] testAppCompressionDataProvider() {
        return new Object[][] {
                {"gzip"},
                {"lz4"},
//                {"snappy"}, // TODO: investigate proper snappy compression
        };
    }

    @Test(groups = { "integration" }, enabled = true)
    public void testPOJOWithDynamicType() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        final String tableName = "pojo_dynamic_type_test";
        final String createSQL = PojoWithDynamic.getTableDef(tableName);

        initTable(tableName, createSQL, (CommandSettings)
                new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1"));

        TableSchema tableSchema = client.getTableSchema(tableName);
        client.register(PojoWithDynamic.class, tableSchema);

        List<PojoWithDynamic> data = new ArrayList<>();
        data.add(new PojoWithDynamic(1, "test_string", null));
        data.add(new PojoWithDynamic(2, 10000L, Arrays.asList(1, 2, 3)));
        data.add(new PojoWithDynamic(3, 10000L, LocalDateTime.now()));
        data.add(new PojoWithDynamic(4, 10000L, ZonedDateTime.now(ZoneId.of("America/Chicago"))));
        data.add(new PojoWithDynamic(5, 10000L, LocalDate.now()));
        try (InsertResponse response = client.insert(tableName, data, settings)
                .get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
            Assert.assertEquals(response.getWrittenRows(), data.size());
        }

        List<PojoWithDynamic> items =
                client.queryAll("SELECT * FROM " + tableName, PojoWithDynamic.class, tableSchema);

        int i = 0;
        for (PojoWithDynamic item : items) {
            if (item.rowId == 3) {
                assertEquals(((ZonedDateTime) item.getNullableAny()).toLocalDateTime(), data.get(i++).getNullableAny());
            } else if (item.rowId == 5) {
                assertEquals(item.getNullableAny(), data.get(i++).getNullableAny());
            } else {
                assertEquals(item, data.get(i++));
            }
        }
    }

    @Test(groups = { "integration" }, enabled = true)
    public void insertSimplePOJOsWithMaterializeColumn() throws Exception {
        String tableName = "simple_pojo_table_with_materialize_column";
        String createSQL = SimplePOJO.generateTableCreateSQL(tableName);
        String uuid = UUID.randomUUID().toString();

        initTable(tableName, createSQL);

        client.register(SimplePOJO.class, client.getTableSchema(tableName));
        List<Object> simplePOJOs = new ArrayList<>();

        for (int i = 0; i < 1000; i++) {
            simplePOJOs.add(new SimplePOJO());
        }
        settings.setQueryId(uuid);
        InsertResponse response = client.insert(tableName, simplePOJOs, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);

        OperationMetrics metrics = response.getMetrics();
        assertEquals(simplePOJOs.size(), metrics.getMetric(ServerMetrics.NUM_ROWS_WRITTEN).getLong());
        assertEquals(simplePOJOs.size(), response.getWrittenRows());
        assertTrue(metrics.getMetric(ClientMetrics.OP_DURATION).getLong() > 0);
        assertTrue(metrics.getMetric(ClientMetrics.OP_SERIALIZATION).getLong() > 0);
        assertEquals(metrics.getQueryId(), uuid);
        assertEquals(response.getQueryId(), uuid);
    }


    protected void initTable(String tableName, String createTableSQL) throws Exception {
        initTable(tableName, createTableSQL, new CommandSettings());
    }

    protected void initTable(String tableName, String createTableSQL, CommandSettings settings) throws Exception {
        client.execute("DROP TABLE IF EXISTS " + tableName, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        client.execute(createTableSQL, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        waitForTableOnAllReplicas(client, tableName);
    }

    private boolean isVersionMatch(String versionExpression) {
        List<GenericRecord> serverVersion = client.queryAll("SELECT version()");
        return ClickHouseVersion.of(serverVersion.get(0).getString(1)).check(versionExpression);
    }

    @Test(groups = { "integration" }, enabled = true)
    public void testInsertSettingsNotChanged() throws Exception {
        String tableName = "test_settings_not_changed";
        String createSQL = SamplePOJO.generateTableCreateSQL(tableName);
        String uuid = UUID.randomUUID().toString();

        initTable(tableName, createSQL);

        client.register(SamplePOJO.class, client.getTableSchema(tableName));
        List<Object> simplePOJOs = new ArrayList<>();

        for (int i = 0; i < 1000; i++) {
            simplePOJOs.add(new SamplePOJO());
        }
        InsertSettings settings = Mockito.spy(new InsertSettings());
        settings.setQueryId(uuid);

        try (InsertResponse response = client.insert(tableName, simplePOJOs, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
            Mockito.verify(settings, Mockito.times(1)).getAllSettings();
            Mockito.verify(settings, Mockito.times(1)).setQueryId(Mockito.eq(uuid));
            Mockito.verifyNoMoreInteractions(settings);
        }
    }

    @Test(groups = { "integration" })
    public void testInsertIncompressibleMultiBlockData() throws Exception {
        String tableName = "incompressible_multi_block_"
                + compressionMethod.name().toLowerCase(java.util.Locale.ROOT);
        if (useClientCompression) {
            tableName += useHttpCompression ? "_http" : "_block";
        }
        String createSQL = "CREATE TABLE " + tableName
                + " (id Int32, payload String, marker Float64) ORDER BY id";

        initTable(tableName, createSQL);

        java.util.Random rng = new java.util.Random(42);
        // Sizes spanning across 64 KiB block boundaries (> 200 KiB total)
        int[] payloadSizes = new int[] { 65536, 65536, 70000, 12345 };
        byte[][] payloads = new byte[payloadSizes.length][];
        double[] markers = new double[payloadSizes.length];
        for (int i = 0; i < payloadSizes.length; i++) {
            payloads[i] = new byte[payloadSizes[i]];
            rng.nextBytes(payloads[i]);
            markers[i] = (i + 1) * 10.5d;
        }

        try (Client binClient = newClient().binaryStringSupport(true).build()) {
            TableSchema schema = binClient.getTableSchema(tableName);
            try (InsertResponse response = binClient.insert(tableName, out -> {
                RowBinaryFormatWriter writer = new RowBinaryFormatWriter(out, schema, ClickHouseFormat.RowBinary);
                for (int i = 0; i < payloads.length; i++) {
                    writer.setValue(1, i);
                    writer.setValue(2, payloads[i]);
                    writer.setValue(3, markers[i]);
                    writer.commitRow();
                }
            }, ClickHouseFormat.RowBinary, settings).get(30, TimeUnit.SECONDS)) {
                assertEquals(response.getWrittenRows(), payloads.length);
            }

            List<GenericRecord> records = binClient.queryAll("SELECT id, payload, marker FROM " + tableName + " ORDER BY id");
            assertEquals(records.size(), payloads.length);
            for (int i = 0; i < payloads.length; i++) {
                GenericRecord record = records.get(i);
                assertEquals(record.getInteger("id"), i);
                assertEquals(record.getByteArray("payload"), payloads[i]);
                assertEquals(record.getDouble("marker"), markers[i]);
            }
        }
    }
}
