package com.clickhouse.client.datatypes;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.data_formats.RowBinaryFormatSerializer;
import com.clickhouse.client.api.data_formats.RowBinaryFormatWriter;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.data_formats.internal.StringValue;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.ClickHouseVersion;
import org.apache.commons.lang3.RandomStringUtils;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.clickhouse.client.ClusterTestUtils.waitForTableOnAllReplicas;
import static org.testng.Assert.assertEquals;

public class RowBinaryFormatWriterTest extends BaseIntegrationTest {
    private Client client;
    private InsertSettings settings;
    private static final int EXECUTE_CMD_TIMEOUT = 30;

    @BeforeMethod(groups = { "integration" })
    public void setUp() throws IOException {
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
        Client.Builder builder = new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isSecure)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .serverSetting(ServerSettings.ASYNC_INSERT, "0")
                .serverSetting(ServerSettings.WAIT_END_OF_QUERY, "1");

        if (isVersionMatch("[24.10,)")) {
            builder.serverSetting(ServerSettings.INPUT_FORMAT_BINARY_READ_JSON_AS_STRING, "1");
        }

        return builder;
    }

    protected boolean isVersionMatch(String versionExpression) {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        boolean isSecure = isCloud();
        try(Client client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isSecure)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .build()) {
            List<GenericRecord> serverVersion = client.queryAll("SELECT version()");
            return ClickHouseVersion.of(serverVersion.get(0).getString(1)).check(versionExpression);
        }
    }

    protected void initTable(String tableName, String createTableSQL, CommandSettings settings) throws Exception {
        if (settings == null) {
            settings = new CommandSettings();
        }

        if (isVersionMatch("[24.8,)")) {
            settings.serverSetting("allow_experimental_variant_type", "1")
                    .serverSetting("allow_experimental_dynamic_type", "1")
                    .serverSetting("allow_experimental_json_type", "1");
        }

        client.execute("DROP TABLE IF EXISTS " + tableName, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        client.execute(createTableSQL, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        waitForTableOnAllReplicas(client, tableName);
    }

    private static void assertEqualsKinda(Object actual, Object expected) {
        if (actual instanceof ZonedDateTime) {
            actual = ((ZonedDateTime) actual).toInstant().getEpochSecond();
        }

        if (expected instanceof ZonedDateTime) {
            expected = ((ZonedDateTime) expected).toInstant().getEpochSecond();
        }

        if (actual instanceof Object[]) {
            actual = Arrays.asList((Object[]) actual);
        }

        if (expected instanceof Object[]) {
            expected = Arrays.asList((Object[]) expected);
        }

        if (actual instanceof BinaryStreamReader.ArrayValue) {
            actual = ((BinaryStreamReader.ArrayValue) actual).asList();
        }

        if (expected instanceof BinaryStreamReader.ArrayValue) {
            expected = ((BinaryStreamReader.ArrayValue) expected).asList();
        }

        if (actual instanceof double[]) {
            List<Double> tempList = new ArrayList<>();
            for (double d : (double[]) actual) {
                tempList.add(d);
            }
            actual = tempList;
        }

        if (expected instanceof double[]) {
            List<Double> tempList = new ArrayList<>();
            for (double d : (double[]) expected) {
                tempList.add(d);
            }
            expected = tempList;
        }

        if (actual instanceof List && expected instanceof List) {
            compareLists((List<?>) actual, (List<?>) expected);
            return;
        }

        if (actual instanceof BigDecimal) {
            actual = ((BigDecimal) actual).stripTrailingZeros();
        }

        if (expected instanceof BigDecimal) {
            expected = ((BigDecimal) expected).stripTrailingZeros();
        }

        if (actual instanceof byte[] && expected instanceof byte[]) {
            org.testng.Assert.assertEquals((byte[]) actual, (byte[]) expected);
            return;
        }

        assertEquals(String.valueOf(actual), String.valueOf(expected));
    }

    private static void compareLists(List<?> list1, List<?> list2) {
        // Iterate and compare each element
        for (int i = 0; i < list1.size(); i++) {
            Object item1 = list1.get(i);
            Object item2 = list2.get(i);
            if (item1 instanceof List && item2 instanceof List) {
                compareLists((List<?>) item1, (List<?>) item2);
            } else {
                assertEqualsKinda(item1, item2);
            }
        }
    }


    private void writeTest(String tableName, String tableCreate, Field[][] rows) throws Exception {
        initTable(tableName, tableCreate, new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);

        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;
        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            for (Field[] row : rows) {
                for (Field field : row) {
                    w.setValue(schema.nameToColumnIndex(field.name), field.value);
                }
                w.commitRow();
            }
        }, format, settings).get()) {
            System.out.println("Rows written: " + response.getWrittenRows());
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM \"" + tableName  + "\" ORDER BY id" );

        int id = 1;
        for (GenericRecord record : records) {
            Map<String, Object> row = record.getValues();
            //Validate data
            for (Field field : rows[id - 1]) {
                assertEqualsKinda(row.get(field.name), field.comparisonValue);
            }
            id++;
        }
    }

    private static class Field {
        String name;
        Object value;
        Object comparisonValue;

        Field(String name) {
            this.name = name;
            this.value = null;
            this.comparisonValue = null;
        }

        Field(String name, Object value) {
            this.name = name;
            this.value = value;
            this.comparisonValue = value;
        }

        public Field set(Object comparisonValue) {//For comparison purposes
            this.comparisonValue = comparisonValue;
            return this;
        }
    }





    @Test (groups = { "integration" })
    public void writeMissingFieldsTest() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeNumbersTest_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  int8 Int8, int8_nullable Nullable(Int8), int8_default Int8 DEFAULT 3 " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        System.out.println("Random seed: " + seed);

        Field[][] rows = new Field[][] {{
                new Field("id", 1), //Row ID
                new Field("int8", rand.nextInt(256) - 128)//Missing the nullable and default fields
        }};

        writeTest(tableName, tableCreate, rows);
    }


    @Test (groups = { "integration" })
    public void writeEnumZeroLikeValuesTest() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_enumZeroLike_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  e8 Enum8('' = 0, 'a' = 1, 'neg' = -5), " +
                "  e16 Enum16('zero' = 0, 'big' = 30000, 'nb' = -20000), " +
                "  tail Float64" +
                "  ) ORDER BY id";

        Field[][] rows = new Field[][] {
                // Zero-like written by enum name: an empty-string name and a named zero both map to 0.
                {new Field("id", 1), new Field("e8", ""), new Field("e16", "zero"), new Field("tail", 1.5)},
                // The same zero-like members written by their underlying int 0.
                {new Field("id", 2), new Field("e8", 0).set(""), new Field("e16", 0).set("zero"), new Field("tail", 2.5)},
                // Negative members (Enum8/Enum16 are signed) written by name.
                {new Field("id", 3), new Field("e8", "neg"), new Field("e16", "nb"), new Field("tail", 3.5)},
                // The same negative members written by their underlying int.
                {new Field("id", 4), new Field("e8", -5).set("neg"), new Field("e16", -20000).set("nb"), new Field("tail", 4.5)},
                // Ordinary positive members.
                {new Field("id", 5), new Field("e8", "a"), new Field("e16", "big"), new Field("tail", 5.5)},
        };

        writeTest(tableName, tableCreate, rows);
    }


    @DataProvider(name = "enumTypesInSchema")
    private Object[][] enumTypesInSchema() {
        return new Object[][] {
                {"Enum('a' = 1, 'b' = 1000)", "a"},
                {"enum('a' = 1, 'b' = 1000)", "b"},
                {"ENUM('a' = -128, 'b' = 127)", "b"},
                {"Variant(Bool, Enum('a' = 1, 'b' = 1000))", "b"},
                {"Nullable(Enum('a' = 1, 'b' = 1000))", "a"},
        };
    }

    @Test (groups = { "integration" }, dataProvider = "enumTypesInSchema")
    public void writeEnumWithSchemaFromTypeNameTest(String type, String value) throws Exception {
        String tableName = "rowBinaryFormatWriterTest_enumSchemaFromTypeName_" + UUID.randomUUID().toString().replace('-', '_');
        initTable(tableName,
                "CREATE TABLE \"" + tableName + "\" (id Int32, e " + type + ", tail UInt8) ORDER BY id",
                new CommandSettings());
        TableSchema schema = new TableSchema(Arrays.asList(ClickHouseColumn.of("id", "Int32"),
                ClickHouseColumn.of("e", type), ClickHouseColumn.of("tail", "UInt8")));
        ClickHouseFormat format = ClickHouseFormat.RowBinary;

        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            w.setValue("id", 1);
            w.setValue("e", value);
            w.setValue("tail", 7);
            w.commitRow();
        }, format, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
            Assert.assertEquals(response.getWrittenRows(), 1);
        }

        List<GenericRecord> records = client.queryAll("SELECT e, tail FROM \"" + tableName + "\"");
        Assert.assertEquals(records.size(), 1);
        Assert.assertEquals(records.get(0).getString("e"), value);
        Assert.assertEquals(records.get(0).getInteger("tail"), 7);
    }

    // A null element in a non-nullable Enum sub-column reaches serializeEnumData directly (no
    // per-element null preamble is written for non-nullable nested columns), which is the path
    // that used to throw an opaque NullPointerException. Covers every container seam that routes
    // an element through serializeEnumData: Array (level 1), Tuple, Map value, and a nested Array.
    @DataProvider(name = "nullEnumContainers")
    private Object[][] nullEnumContainers() {
        return new Object[][] {
                {"Array(Enum8('a' = 1, 'b' = 2))", Arrays.asList("a", null)},
                {"Tuple(Enum8('a' = 1, 'b' = 2), Int32)", Arrays.asList(null, 7)},
                {"Map(String, Enum16('a' = 1, 'b' = 2))", singleEntryMap("k", null)},
                {"Array(Array(Enum8('a' = 1, 'b' = 2)))", Arrays.asList(Arrays.asList("a", null))},
        };
    }

    @Test (groups = { "integration" }, dataProvider = "nullEnumContainers")
    public void writeNullEnumInContainerThrowsTest(String columnType, Object valueWithNullEnum) throws Exception {
        String tableName = "rowBinaryFormatWriterTest_enumContainerNull_" + UUID.randomUUID().toString().replace('-', '_');
        initTable(tableName,
                "CREATE TABLE \"" + tableName + "\" (id Int32, c " + columnType + ") ORDER BY id",
                new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);
        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;

        Exception thrown = null;
        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            w.setValue(schema.nameToColumnIndex("id"), 1);
            w.setValue(schema.nameToColumnIndex("c"), valueWithNullEnum);
            w.commitRow();
        }, format, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
            // The insert must not succeed: a null Enum element in a non-nullable container is invalid.
        } catch (Exception e) {
            thrown = e;
        }

        Assert.assertNotNull(thrown, "Expected the insert to fail for a null Enum element in " + columnType);
        boolean clearMessage = false;
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains("Cannot write NULL into non-nullable Enum column")) {
                clearMessage = true;
                break;
            }
        }
        Assert.assertTrue(clearMessage, "Expected a clear non-nullable Enum error for " + columnType + ", but got: " + thrown);
    }

    private static Map<String, Object> singleEntryMap(String key, Object value) {
        Map<String, Object> map = new HashMap<>();
        map.put(key, value);
        return map;
    }

    @DataProvider(name = "rowBinaryWriterFormats")
    private Object[][] rowBinaryWriterFormats() {
        return new Object[][] {
                {ClickHouseFormat.RowBinary},
                {ClickHouseFormat.RowBinaryWithDefaults},
        };
    }

    @Test (groups = { "integration" }, dataProvider = "rowBinaryWriterFormats")
    public void writeNullIntoNonNullableArrayThrowsTest(ClickHouseFormat format) throws Exception {
        String tableName = "rowBinaryFormatWriterTest_nonNullableArrayNull_" + UUID.randomUUID().toString().replace('-', '_');
        initTable(tableName,
                "CREATE TABLE \"" + tableName + "\" (id Int32, arr Array(Int32), tail Int32) ORDER BY id",
                new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);

        Exception thrown = null;
        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            w.setValue(schema.nameToColumnIndex("id"), 1);
            w.setValue(schema.nameToColumnIndex("arr"), null);
            w.setValue(schema.nameToColumnIndex("tail"), 7);
            w.commitRow();
        }, format, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
        } catch (Exception e) {
            thrown = e;
        }

        Assert.assertNotNull(thrown, "Expected the insert to fail for a null in a non-nullable Array column using " + format);
        boolean clearMessage = false;
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains("An attempt to write null into not nullable column")) {
                clearMessage = true;
                break;
            }
        }
        Assert.assertTrue(clearMessage, "Expected a clear non-nullable column error using " + format + ", but got: " + thrown);
    }

    @Test (groups = { "integration" }, dataProvider = "rowBinaryWriterFormats")
    public void writeNonNullableArrayRoundTripsTest(ClickHouseFormat format) throws Exception {
        String tableName = "rowBinaryFormatWriterTest_nonNullableArrayRoundTrip_" + UUID.randomUUID().toString().replace('-', '_');
        initTable(tableName,
                "CREATE TABLE \"" + tableName + "\" (id Int32, arr Array(Int32), tail Int32) ORDER BY id",
                new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);

        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            w.setValue(schema.nameToColumnIndex("id"), 1);
            w.setValue(schema.nameToColumnIndex("arr"), new ArrayList<Integer>());
            w.setValue(schema.nameToColumnIndex("tail"), 7);
            w.commitRow();
            w.setValue(schema.nameToColumnIndex("id"), 2);
            w.setValue(schema.nameToColumnIndex("arr"), Arrays.asList(1, 2, 3));
            w.setValue(schema.nameToColumnIndex("tail"), 8);
            w.commitRow();
        }, format, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
            // inserted
        }

        List<GenericRecord> records = client.queryAll(
                "SELECT id, toInt32(length(arr)) AS alen, arrayStringConcat(arr, ',') AS acat, tail FROM \""
                        + tableName + "\" ORDER BY id");
        Assert.assertEquals(records.size(), 2);

        GenericRecord row1 = records.get(0);
        Assert.assertEquals(row1.getInteger("alen"), 0);
        Assert.assertEquals(row1.getString("acat"), "");
        Assert.assertEquals(row1.getInteger("tail"), 7);

        GenericRecord row2 = records.get(1);
        Assert.assertEquals(row2.getInteger("alen"), 3);
        Assert.assertEquals(row2.getString("acat"), "1,2,3");
        Assert.assertEquals(row2.getInteger("tail"), 8);
    }

    @Test (groups = { "integration" })
    public void writeNullIntoDefaultedArrayUsesDefaultTest() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_defaultedArrayNull_" + UUID.randomUUID().toString().replace('-', '_');
        initTable(tableName,
                "CREATE TABLE \"" + tableName + "\" (id Int32, arr Array(Int32) DEFAULT [1, 2], tail Int32) ORDER BY id",
                new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);
        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;

        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            w.setValue(schema.nameToColumnIndex("id"), 1);
            w.setValue(schema.nameToColumnIndex("arr"), null);
            w.setValue(schema.nameToColumnIndex("tail"), 7);
            w.commitRow();
        }, format, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
        }

        List<GenericRecord> records = client.queryAll(
                "SELECT toInt32(length(arr)) AS alen, arrayStringConcat(arr, ',') AS acat, tail FROM \""
                        + tableName + "\" ORDER BY id");
        Assert.assertEquals(records.size(), 1);
        GenericRecord row = records.get(0);
        Assert.assertEquals(row.getInteger("alen"), 2);
        Assert.assertEquals(row.getString("acat"), "1,2");
        Assert.assertEquals(row.getInteger("tail"), 7);
    }


    @Test (groups = { "integration" })
    public void writeNumbersTest() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeNumbersTest_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  int8 Int8, int8_nullable Nullable(Int8), int8_default Int8 DEFAULT 3, " +
                "  int16 Int16, int16_nullable Nullable(Int16), int16_default Int16 DEFAULT 3, " +
                "  int32 Int32, int32_nullable Nullable(Int32), int32_default Int32 DEFAULT 3, " +
                "  int64 Int64, int64_nullable Nullable(Int64), int64_default Int64 DEFAULT 3, " +
                "  int128 Int128, int128_nullable Nullable(Int128), int128_default Int128 DEFAULT 3, " +
                "  int256 Int256, int256_nullable Nullable(Int256), int256_default Int256 DEFAULT 3, " +
                "  uint8 UInt8, uint8_nullable Nullable(UInt8), uint8_default UInt8 DEFAULT 3, " +
                "  uint16 UInt16, uint16_nullable Nullable(UInt16), uint16_default UInt16 DEFAULT 3, " +
                "  uint32 UInt32, uint32_nullable Nullable(UInt32), uint32_default UInt32 DEFAULT 3, " +
                "  uint64 UInt64, uint64_nullable Nullable(UInt64), uint64_default UInt64 DEFAULT 3, " +
                "  uint128 UInt128, uint128_nullable Nullable(UInt128), uint128_default UInt128 DEFAULT 3, " +
                "  uint256 UInt256, uint256_nullable Nullable(UInt256), uint256_default UInt256 DEFAULT 3, " +
                "  float32 Float32, float32_nullable Nullable(Float32), float32_default Float32 DEFAULT 3, " +
                "  float64 Float64, float64_nullable Nullable(Float64), float64_default Float64 DEFAULT 3, " +
//                "  bfloat16 BFloat16, bfloat16_nullable Nullable(BFloat16), bfloat16_default BFloat16 DEFAULT 3, " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        System.out.println("Random seed: " + seed);

        Field[][] rows = new Field[][] {{
                new Field("id", 1), //Row ID
                new Field("int8", rand.nextInt(256) - 128), new Field("int8_nullable"), new Field("int8_default").set(3), //Int8
                new Field("int16", rand.nextInt(65536) - 32768), new Field("int16_nullable"), new Field("int16_default").set(3), //Int16
                new Field("int32", rand.nextInt()), new Field("int32_nullable"), new Field("int32_default").set(3), //Int32
                new Field("int64", rand.nextLong()), new Field("int64_nullable"), new Field("int64_default").set(3), //Int64
                new Field("int128", new BigInteger(127, rand)), new Field("int128_nullable"), new Field("int128_default").set(3), //Int128
                new Field("int256", new BigInteger(255, rand)), new Field("int256_nullable"), new Field("int256_default").set(3), //Int256
                new Field("uint8", rand.nextInt(256)), new Field("uint8_nullable"), new Field("uint8_default").set(3), //UInt8
                new Field("uint16", rand.nextInt(65536)), new Field("uint16_nullable"), new Field("uint16_default").set(3), //UInt16
                new Field("uint32", rand.nextInt() & 0xFFFFFFFFL), new Field("uint32_nullable"), new Field("uint32_default").set(3), //UInt32
                new Field("uint64", new BigInteger(64, rand)), new Field("uint64_nullable"), new Field("uint64_default").set(3), //UInt64
                new Field("uint128", new BigInteger(128, rand)), new Field("uint128_nullable"), new Field("uint128_default").set(3), //UInt128
                new Field("uint256", new BigInteger(256, rand)), new Field("uint256_nullable"), new Field("uint256_default").set(3), //UInt256
                new Field("float32", rand.nextFloat()), new Field("float32_nullable"), new Field("float32_default").set("3.0"), //Float32
                new Field("float64", rand.nextDouble()), new Field("float64_nullable"), new Field("float64_default").set("3.0"), //Float64
//                new Field("bfloat16", rand.nextDouble()), new Field("bfloat16_nullable"), new Field("bfloat16_default").set("3.0"), //BFloat16
        }};

        writeTest(tableName, tableCreate, rows);
    }


    @Test (groups = { "integration" })
    public void writeDecimalsTest() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeNumbersTest_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  decimal Decimal(4, 2), decimal_nullable Nullable(Decimal(4, 2)), decimal_default Decimal(4, 2) DEFAULT 3, " +
                "  decimal32 Decimal(8, 4), decimal32_nullable Nullable(Decimal(8, 4)), decimal32_default Decimal(8, 4) DEFAULT 3, " +
                "  decimal64 Decimal(18, 6), decimal64_nullable Nullable(Decimal(18, 6)), decimal64_default Decimal(18, 6) DEFAULT 3, " +
                "  decimal128 Decimal(36, 8), decimal128_nullable Nullable(Decimal(36, 8)), decimal128_default Decimal(36, 8) DEFAULT 3, " +
                "  decimal256 Decimal(74, 10), decimal256_nullable Nullable(Decimal(74, 10)), decimal256_default Decimal(74, 10) DEFAULT 3" +
                "  ) ORDER BY id";

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        System.out.println("Random seed: " + seed);

        BigDecimal decimal = new BigDecimal(new BigInteger(5, rand) + "." + rand.nextInt(100));
        BigDecimal decimal32 = new BigDecimal(new BigInteger(7, rand) + "." + rand.nextInt(10000));
        BigDecimal decimal64 = new BigDecimal(new BigInteger(18, rand) + "." + rand.nextInt(1000000));
        BigDecimal decimal128 = new BigDecimal(new BigInteger(20, rand) + "." + rand.nextInt(1000000));
        BigDecimal decimal256 = new BigDecimal(new BigInteger(57, rand) + "." + rand.nextInt(1000000));

        Field[][] rows = new Field[][] {{
                new Field("id", 1),
                new Field("decimal", decimal).set(decimal), new Field("decimal_nullable"), new Field("decimal_default").set("3"),  //Decimal(4)
                new Field("decimal32", decimal32).set(decimal32), new Field("decimal32_nullable"), new Field("decimal32_default").set("3"), //Decimal32
                new Field("decimal64", decimal64).set(decimal64), new Field("decimal64_nullable"), new Field("decimal64_default").set("3"), //Decimal64
                new Field("decimal128", decimal128).set(decimal128), new Field("decimal128_nullable"), new Field("decimal128_default").set("3"), //Decimal128
                new Field("decimal256", decimal256).set(decimal256), new Field("decimal256_nullable"), new Field("decimal256_default").set("3") //Decimal256
        }};

        writeTest(tableName, tableCreate, rows);
    }


    @Test (groups = { "integration" })
    public void writeStringsTest() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeStringsTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  string String, string_nullable Nullable(String), string_default String DEFAULT '3', " +
                "  fixed_string FixedString(10), fixed_string_nullable Nullable(FixedString(10)), fixed_string_default FixedString(10) DEFAULT 'tenletters', " +
                "  uuid UUID, uuid_nullable Nullable(UUID), uuid_default UUID DEFAULT '61f0c404-5cb3-11e7-907b-a6006ad3dba0', " +
                "  enum Enum('a' = 1, 'b' = 2), enum_nullable Nullable(Enum('a' = 1, 'b' = 2)), enum_default Enum('a' = 1, 'b' = 2) DEFAULT 'a', " +
                "  enum8 Enum8('a' = 1, 'b' = 2), enum8_nullable Nullable(Enum8('a' = 1, 'b' = 2)), enum8_default Enum8('a' = 1, 'b' = 2) DEFAULT 'a', " +
                "  enum16 Enum16('a' = 1, 'b' = 2), enum16_nullable Nullable(Enum16('a' = 1, 'b' = 2)), enum16_default Enum16('a' = 1, 'b' = 2) DEFAULT 'a', " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("string", RandomStringUtils.randomAlphabetic(1024)), new Field("string_nullable"), new Field("string_default").set("3"), //String
                    new Field("fixed_string", RandomStringUtils.randomAlphabetic(10)), new Field("fixed_string_nullable"), new Field("fixed_string_default").set("tenletters"), //FixedString
                    new Field("uuid", UUID.randomUUID()), new Field("uuid_nullable"), new Field("uuid_default").set("61f0c404-5cb3-11e7-907b-a6006ad3dba0"), //UUID
                    new Field("enum", "a"), new Field("enum_nullable"), new Field("enum_default").set("a"), //Enum8
                    new Field("enum8", "a"), new Field("enum8_nullable"), new Field("enum8_default").set("a"), //Enum8
                    new Field("enum16", "b"), new Field("enum16_nullable"), new Field("enum16_default").set("a") //Enum16
                }, {
                    new Field("id", 2), //Row ID
                    new Field("string", RandomStringUtils.randomAlphabetic(1024)), new Field("string_nullable"), new Field("string_default").set("3"), //String
                    new Field("fixed_string", RandomStringUtils.randomAlphabetic(10)), new Field("fixed_string_nullable"), new Field("fixed_string_default").set("tenletters"), //FixedString
                    new Field("uuid", UUID.randomUUID()), new Field("uuid_nullable"), new Field("uuid_default").set("61f0c404-5cb3-11e7-907b-a6006ad3dba0"), //UUID
                    new Field("enum", "a"), new Field("enum_nullable"), new Field("enum_default").set("a"), //Enum8
                    new Field("enum8", "a"), new Field("enum8_nullable"), new Field("enum8_default").set("a"), //Enum8
                    new Field("enum16", "b"), new Field("enum16_nullable"), new Field("enum16_default").set("a") //Enum16
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @DataProvider(name = "stringValuesForUInt64AndUUID")
    private Object[][] stringValuesForUInt64AndUUID() {
        String uuid = "61f0c404-5cb3-11e7-907b-a6006ad3dba0";
        return new Object[][] {
                {"UInt64", "18446744073709551615", "18446744073709551615"},
                {"Map(UInt64, Int32)", singleEntryMap("9223372036854775808", 1), "{9223372036854775808:1}"},
                {"UUID", uuid, uuid},
                {"Nullable(UUID)", uuid, uuid},
                {"Array(UUID)", Collections.singletonList(uuid), "['" + uuid + "']"},
                {"Tuple(Int32, Nullable(UUID), Float64)", Arrays.asList(1, uuid, 0.25d), "(1,'" + uuid + "',0.25)"},
                {"Map(UUID, Int32)", singleEntryMap(uuid, 1), "{'" + uuid + "':1}"},
        };
    }

    @Test (groups = { "integration" }, dataProvider = "stringValuesForUInt64AndUUID")
    public void writeStringIntoUInt64AndUUIDTest(String columnType, Object value, String expected) throws Exception {
        String tableName = "rowBinaryFormatWriterTest_stringUInt64UUID_" + UUID.randomUUID().toString().replace('-', '_');
        initTable(tableName,
                "CREATE TABLE \"" + tableName + "\" (id Int32, c " + columnType + ", tail Float64) ORDER BY id",
                new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);
        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;

        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            w.setValue(schema.nameToColumnIndex("id"), 1);
            w.setValue(schema.nameToColumnIndex("c"), value);
            w.setValue(schema.nameToColumnIndex("tail"), 0.5d);
            w.commitRow();
        }, format, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
        }

        List<GenericRecord> records = client.queryAll(
                "SELECT id, toString(c) AS c, tail FROM \"" + tableName + "\" ORDER BY id");
        Assert.assertEquals(records.size(), 1);
        GenericRecord row = records.get(0);
        Assert.assertEquals(row.getInteger("id"), 1);
        Assert.assertEquals(row.getString("c"), expected);
        Assert.assertEquals(row.getDouble("tail"), 0.5d);
    }

    @Test (groups = { "integration" })
    public void writeBinaryStringsTest() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeBinaryStringsTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  string String, " +
                "  fixed_string FixedString(5), " +
                "  fixed_string_one FixedString(1) " +
                "  ) ORDER BY id";

        // Row 1 is written via setValue(byte[]), row 2 via setString(byte[]); use distinct
        // payloads per row so the rows are not identical (identical rows would be collapsed
        // by insert deduplication on Cloud's replicated/shared engines).
        byte[] binaryData1 = new byte[]{(byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF, (byte) 0x00, (byte) 0xFF, (byte) 0x80};
        byte[] fixedStringData1 = new byte[]{(byte) 0xAA, (byte) 0xBB, (byte) 0xCC, (byte) 0xDD, (byte) 0xEE};
        byte[] fixedStringOneData1 = new byte[]{(byte) 0x7F};

        byte[] binaryData2 = new byte[]{(byte) 0x01, (byte) 0x02, (byte) 0x03, (byte) 0xFE, (byte) 0xFD, (byte) 0x00, (byte) 0x7F};
        byte[] fixedStringData2 = new byte[]{(byte) 0x11, (byte) 0x22, (byte) 0x33, (byte) 0x44, (byte) 0x55};
        byte[] fixedStringOneData2 = new byte[]{(byte) 0x01};

        // Instead of writeTest which reads back using default string decoding, we write manually
        // and query back using typeHintMapping to preserve raw bytes
        initTable(tableName, tableCreate, new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);

        // Write both rows in a single insert: row 1 exercises setValue(byte[]) and row 2 setString(byte[]).
        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;
        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            w.setValue(schema.nameToColumnIndex("id"), 1);
            w.setValue(schema.nameToColumnIndex("string"), binaryData1);
            w.setValue(schema.nameToColumnIndex("fixed_string"), fixedStringData1);
            w.setValue(schema.nameToColumnIndex("fixed_string_one"), fixedStringOneData1);
            w.commitRow();

            w.setValue(schema.nameToColumnIndex("id"), 2);
            w.setString("string", binaryData2);
            w.setString("fixed_string", fixedStringData2);
            w.setString("fixed_string_one", fixedStringOneData2);
            w.commitRow();
        }, format, settings).get()) {
            System.out.println("Rows written: " + response.getWrittenRows());
        }

        Client customClient = newClient()
                .binaryStringSupport(true)
                .build();

        List<GenericRecord> records = customClient.queryAll("SELECT * FROM \"" + tableName  + "\" ORDER BY id" );
        assertEquals(records.size(), 2);

        GenericRecord row1 = records.get(0);
        org.testng.Assert.assertEquals(row1.getByteArray("string"), binaryData1);
        org.testng.Assert.assertEquals(row1.getByteArray("fixed_string"), fixedStringData1);
        org.testng.Assert.assertEquals(row1.getByteArray("fixed_string_one"), fixedStringOneData1);

        GenericRecord row2 = records.get(1);
        org.testng.Assert.assertEquals(row2.getByteArray("string"), binaryData2);
        org.testng.Assert.assertEquals(row2.getByteArray("fixed_string"), fixedStringData2);
        org.testng.Assert.assertEquals(row2.getByteArray("fixed_string_one"), fixedStringOneData2);

        customClient.close();
    }

    @Test (groups = { "integration" })
    public void writeAndReadImageTest() throws Exception {
        // Demonstrates that large binary blobs (here a ~10KB PNG) survive a full write/read round-trip
        // through a String column without being corrupted by lossy UTF-8 decoding.
        byte[] imageData = readResource("clickhouse-logo.png");
        org.testng.Assert.assertTrue(imageData.length > 1024, "Expected a non-trivial binary payload");

        String tableName = "rowBinaryFormatWriterTest_writeAndReadImageTest_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, image String) ORDER BY id";

        initTable(tableName, tableCreate, new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);

        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;
        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            w.setValue(schema.nameToColumnIndex("id"), 1);
            w.setValue(schema.nameToColumnIndex("image"), imageData);
            w.commitRow();
        }, format, settings).get()) {
            System.out.println("Image bytes written: " + imageData.length + ", rows: " + response.getWrittenRows());
        }

        try (Client customClient = newClient().binaryStringSupport(true).build()) {
            // Idiomatic path: stream rows and read the binary payload via the index-based getByteArray(int).
            try (com.clickhouse.client.api.query.QueryResponse response =
                         customClient.query("SELECT * FROM \"" + tableName + "\" ORDER BY id").get()) {
                com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader reader =
                        customClient.newBinaryFormatReader(response);
                org.testng.Assert.assertNotNull(reader.next());

                int imageIndex = reader.getSchema().nameToColumnIndex("image");
                byte[] streamed = reader.getByteArray(imageIndex);
                org.testng.Assert.assertEquals(streamed, imageData,
                        "Image bytes read via getByteArray(int) must match the source exactly");
                // The name-based overload must agree with the index-based one.
                org.testng.Assert.assertEquals(reader.getByteArray("image"), streamed);
            }

            List<GenericRecord> records = customClient.queryAll("SELECT * FROM \"" + tableName + "\" ORDER BY id");
            assertEquals(records.size(), 1);

            GenericRecord record = records.get(0);
            // Raw bytes must be preserved exactly, regardless of how they are accessed.
            org.testng.Assert.assertEquals(record.getByteArray("image"), imageData,
                    "Image bytes read back via getByteArray must match the source exactly");

            com.clickhouse.client.api.data_formats.internal.StringValue value =
                    (com.clickhouse.client.api.data_formats.internal.StringValue) record.getObject("image");
            org.testng.Assert.assertEquals(value.size(), imageData.length);
            org.testng.Assert.assertEquals(value.toByteArray(), imageData,
                    "StringValue must preserve the full binary payload");
        }
    }

    private byte[] readResource(String name) throws IOException {
        try (java.io.InputStream is = getClass().getClassLoader().getResourceAsStream(name)) {
            org.testng.Assert.assertNotNull(is, "Test resource not found on classpath: " + name);
            java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
            byte[] chunk = new byte[8192];
            int read;
            while ((read = is.read(chunk)) != -1) {
                buffer.write(chunk, 0, read);
            }
            return buffer.toByteArray();
        }
    }

    @Test (groups = { "integration" })
    public void writeDatetimeTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeDatetimeTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  datetime DateTime, datetime_nullable Nullable(DateTime), datetime_default DateTime DEFAULT '2020-01-01 00:00:00', " +
                "  datetime32 DateTime32, datetime32_nullable Nullable(DateTime32), datetime32_default DateTime32 DEFAULT '2020-01-01 00:00:00', " +
                "  datetime64 DateTime64, datetime64_nullable Nullable(DateTime64), datetime64_default DateTime64 DEFAULT '2025-01-01 00:00:00', " +
                "  date Date, date_nullable Nullable(Date), date_default Date DEFAULT '2020-01-01', " +
                "  date32 Date32, date32_nullable Nullable(Date32), date32_default Date32 DEFAULT '2025-01-01', " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("datetime", ZonedDateTime.now()), new Field("datetime_nullable"), new Field("datetime_default").set(ZonedDateTime.parse("2020-01-01T00:00:00+00:00[UTC]")), //DateTime
                    new Field("datetime32", ZonedDateTime.now()), new Field("datetime32_nullable"), new Field("datetime32_default").set(ZonedDateTime.parse("2020-01-01T00:00:00+00:00[UTC]")), //DateTime
                    new Field("datetime64", ZonedDateTime.now()), new Field("datetime64_nullable"), new Field("datetime64_default").set(ZonedDateTime.parse("2025-01-01T00:00:00+00:00[UTC]")), //DateTime64
                    new Field("date", LocalDate.parse("2021-01-01")), new Field("date_nullable"), new Field("date_default").set(LocalDate.parse("2020-01-01")), //Date
                    new Field("date32", LocalDate.parse("2021-01-01")), new Field("date32_nullable"), new Field("date32_default").set(LocalDate.parse("2025-01-01")) //Date
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeTupleTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeTuplesTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  tuple Tuple(Int8, Int16), tuple_default Tuple(Int8, Int16) DEFAULT (3, 4), " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("tuple", Arrays.asList((byte) 1, (short) 2)).set(new Object[]{(byte) 1, (short) 2}), new Field("tuple_default").set(Arrays.asList((byte) 3, (short) 4)) //Tuple
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeIpAddressTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeIpAddressTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  ipv4 IPv4, ipv4_nullable Nullable(IPv4), ipv4_default IPv4 DEFAULT '127.0.0.1', " +
                "  ipv6 IPv6, ipv6_nullable Nullable(IPv6), ipv6_default IPv6 DEFAULT '::1', " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                new Field("id", 1), //Row ID
                new Field("ipv4", Inet4Address.getByName("127.0.0.1")).set(Inet4Address.getByName("127.0.0.1")), new Field("ipv4_nullable"), new Field("ipv4_default").set(Inet4Address.getByName("127.0.0.1")),
                new Field("ipv6", Inet6Address.getByName("::1")).set(Inet6Address.getByName("::1")), new Field("ipv6_nullable"), new Field("ipv6_default").set(Inet6Address.getByName("::1"))
        }};

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeArrayTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeArrayTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  array Array(Int8), array_default Array(Int8) DEFAULT [3], " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("array", Arrays.asList((byte) 1, (byte) 2)).set(new Object[]{(byte) 1, (byte) 2}), new Field("array_default").set(Arrays.asList((byte) 3)) //Array
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeGeometryTests() throws Exception {
        if (!isVersionMatch("[24.6,)")) {
            System.out.println("Skipping test: ClickHouse version is not compatible with LINESTRING type");
            return;
        }

        String tableName = "rowBinaryFormatWriterTest_writeGeometryTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  point Point, point_default Point DEFAULT (0,0), " +
                "  ring Ring, ring_default Ring DEFAULT [(0, 0), (10, 0), (10, 10), (0, 10)], " +
                "  linestring LineString, linestring_default LineString DEFAULT [(0, 0), (10, 0), (10, 10), (0, 10)], " +
                "  multilinestring MultiLineString, multilinestring_default MultiLineString DEFAULT [[(0, 0), (10, 0), (10, 10), (0, 10)]], " +
                "  polygon Polygon, polygon_default Polygon DEFAULT [[(0, 0), (10, 0), (10, 10), (0, 10)]], " +
                "  multipolygon MultiPolygon, multipolygon_default MultiPolygon DEFAULT [[[(0, 0), (10, 0), (10, 10), (0, 10)]]], " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                new Field("id", 1), //Row ID
                new Field("point", Arrays.asList(1.0, 2.0)).set(Arrays.asList(1.0, 2.0)), new Field("point_default").set(Arrays.asList(0.0, 0.0)),
                new Field("ring", Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0))).set(Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0))), new Field("ring_default").set(Arrays.asList(Arrays.asList(0.0, 0.0), Arrays.asList(10.0, 0.0), Arrays.asList(10.0, 10.0), Arrays.asList(0.0, 10.0))),
                new Field("linestring", Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0))).set(Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0))), new Field("linestring_default").set(Arrays.asList(Arrays.asList(0.0, 0.0), Arrays.asList(10.0, 0.0), Arrays.asList(10.0, 10.0), Arrays.asList(0.0, 10.0))),
                new Field("polygon", Arrays.asList(Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0)))).set(Arrays.asList(Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0)))) , new Field("polygon_default").set(Arrays.asList(Arrays.asList(Arrays.asList(0.0, 0.0), Arrays.asList(10.0, 0.0), Arrays.asList(10.0, 10.0), Arrays.asList(0.0, 10.0)))) ,
                new Field("multilinestring", Arrays.asList(Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0)))).set(Arrays.asList(Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0)))) , new Field("multilinestring_default").set(Arrays.asList(Arrays.asList(Arrays.asList(0.0, 0.0), Arrays.asList(10.0, 0.0), Arrays.asList(10.0, 10.0), Arrays.asList(0.0, 10.0)))) ,
                new Field("multipolygon", Arrays.asList(Arrays.asList(Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0))))).set(Arrays.asList(Arrays.asList(Arrays.asList(Arrays.asList(1.0, 2.0), Arrays.asList(3.0, 4.0))))) , new Field("multipolygon_default").set(Arrays.asList(Arrays.asList(Arrays.asList(Arrays.asList(0.0, 0.0), Arrays.asList(10.0, 0.0), Arrays.asList(10.0, 10.0), Arrays.asList(0.0, 10.0))))),
        }};

        writeTest(tableName, tableCreate, rows);
    }




    @Test (groups = { "integration" })
    public void writeMapTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeMapTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  map Map(String, Int16) " +
                "  ) ORDER BY id";

        Map<String, Integer> tmpMap = new HashMap<>();
        tmpMap.put("a", 1);
        tmpMap.put("b", 2);

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("map", tmpMap).set(tmpMap), //Map
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeNestedTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeNestedTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  nested Nested(n1 Int8, n2 Int16) " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("nested.n1", Arrays.asList(1)).set(Arrays.asList(1)), //Nested
                    new Field("nested.n2", Arrays.asList(2)).set(Arrays.asList(2)), //Nested
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeNestedTypeTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeNestedTypeTests_" + UUID.randomUUID().toString().replace('-', '_');
        // flatten_nested = 0 keeps the column typed as Nested(...) in the schema instead of
        // expanding it into parallel Array(...) sub-columns; the un-flattened Nested type is the
        // one that has to be serialized as Array(Tuple(...)).
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  n Nested(a UInt32, b Nullable(String)) " +
                "  ) ORDER BY id SETTINGS flatten_nested = 0";

        List<Object> nested = Arrays.asList(Arrays.asList(10L, "x"), Arrays.asList(20L, null));
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("n", nested).set(nested) //Nested
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeNestedWithArrayAndComplexFieldsTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeNestedComplex_" + UUID.randomUUID().toString().replace('-', '_');
        // Un-flattened Nested whose fields cover arrays, nested arrays, an inner tuple and a
        // nullable, with a fixed-width Float64 last so a dropped/extra byte shifts the trailing
        // field and is detected. Serialized as Array(Tuple(...)) per nested row.
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  n Nested(a UInt32, tags Array(String), matrix Array(Array(Int32)), " +
                "           pair Tuple(Int8, String), score Nullable(Float64), tail Float64) " +
                "  ) ORDER BY id SETTINGS flatten_nested = 0";

        List<Object> nestedMulti = Arrays.asList(
                Arrays.asList(10L, Arrays.asList("x", "y"), Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3)),
                        Arrays.asList(1, "p"), 1.5, 9.5),
                Arrays.asList(20L, Collections.emptyList(), Arrays.asList(Arrays.asList(4, 5)),
                        Arrays.asList(2, "q"), null, 8.5));
        List<Object> nestedEmpty = Collections.emptyList();
        List<Object> nestedSingle = Arrays.asList(
                Arrays.asList(30L, Arrays.asList("z"), Arrays.asList(Arrays.asList(7, 8, 9)),
                        Arrays.asList(3, "r"), 2.5, 7.5));

        Field[][] rows = new Field[][] {
                {new Field("id", 1), new Field("n", nestedMulti)},
                {new Field("id", 2), new Field("n", nestedEmpty)},
                {new Field("id", 3), new Field("n", nestedSingle)},
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeNestedWithVariedScalarTypesTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeNestedScalars_" + UUID.randomUUID().toString().replace('-', '_');
        // Un-flattened Nested spanning several scalar type families (unsigned, temporal, UUID,
        // low-cardinality, boolean) with a fixed-width Float64 last.
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  n Nested(u UInt64, when Date, guid UUID, lc LowCardinality(String), flag Bool, tail Float64) " +
                "  ) ORDER BY id SETTINGS flatten_nested = 0";

        UUID g1 = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        UUID g2 = UUID.fromString("ffeeddcc-bbaa-9988-7766-554433221100");
        List<Object> nested = Arrays.asList(
                Arrays.asList(123456789L, LocalDate.of(2023, 1, 2), g1, "cat", true, 1.25),
                Arrays.asList(0L, LocalDate.of(1970, 1, 1), g2, "dog", false, 2.5));

        Field[][] rows = new Field[][] {{
                new Field("id", 1), //Row ID
                new Field("n", nested) //Nested
        }};

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeNullableTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeNullableTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  nullable Nullable(Int8), nullable_default Nullable(Int8) DEFAULT 3, " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("nullable", null).set(null), new Field("nullable_default").set(3) //Nullable
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeLowCardinalityTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeLowCardinalityTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  lowcardinality LowCardinality(String), lowcardinality_default LowCardinality(String) DEFAULT '3', " +
                "  ) ORDER BY id";

        String randomString = RandomStringUtils.randomAlphabetic(1024);

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("lowcardinality", randomString).set(randomString), new Field("lowcardinality_default").set("3") //LowCardinality
                }
        };

        writeTest(tableName, tableCreate, rows);
    }

    @Test (groups = { "integration" })
    public void writeBooleanTypeTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeBooleanTypeTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  boolean Bool, boolean_default Bool DEFAULT 1, " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("boolean", false).set(false), new Field("boolean_default").set(true) //Boolean
                }
        };

        writeTest(tableName, tableCreate, rows);
    }


    //TODO: Do we support this?
    @Test (groups = { "integration" }, enabled = false)
    public void writeAggregateFunctionTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeAggregateFunctionTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  aggregate_function AggregateFunction(count, Int8), " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("aggregate_function", Arrays.asList((byte) 1)).set(Arrays.asList((byte) 1)), //AggregateFunction
                }
        };

        writeTest(tableName, tableCreate, rows);
    }


    @Test (groups = { "integration" })
    public void writeSimpleAggregateFunctionTests() throws Exception {
        String tableName = "rowBinaryFormatWriterTest_writeSimpleAggregateFunctionTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  saf_sum SimpleAggregateFunction(sum, UInt64), " +
                "  saf_str SimpleAggregateFunction(anyLast, Nullable(String)), " +
                "  tail Int32 " +
                "  ) ORDER BY id";

        // The SimpleAggregateFunction columns sit between id and a trailing Int32 so a byte
        // dropped/added while writing them misaligns "tail" and is detected.
        Field[][] rows = new Field[][] {{
                    new Field("id", 1),
                    new Field("saf_sum", BigInteger.valueOf(42)),
                    new Field("saf_str", "hello"),
                    new Field("tail", 7),
                }
        };

        writeTest(tableName, tableCreate, rows);
    }


    //TODO: Currently experimental
    @Test (groups = { "integration" })
    public void writeDynamicTests() throws Exception {
        if (!isVersionMatch("[24.8,)")) {
            System.out.println("Skipping test: ClickHouse version is not compatible with DYNAMIC type");
            return;
        }

        String tableName = "rowBinaryFormatWriterTest_writeDynamicTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  dynamic Dynamic " +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("dynamic", Arrays.asList((byte) 1, (short) 2)).set(Arrays.asList((byte) 1, (short) 2)), //Dynamic
                }
        };

        writeTest(tableName, tableCreate, rows);
    }



    //TODO: Currently experimental
    @Test (groups = { "integration" })
    public void writeJsonTests() throws Exception {
        if (!isVersionMatch("[24.10,)")) {
            System.out.println("Skipping test: ClickHouse version is not compatible with JSON type");
            return;
        }

        String tableName = "rowBinaryFormatWriterTest_writeJsonTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  json JSON, json_default JSON DEFAULT '{\"a\": 1}' " +
                "  ) ORDER BY id";

        Map<String, Object> tmpMap = new HashMap<>();
        tmpMap.put("a", 1);

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("json", "{\"a\": 1}").set(tmpMap), new Field("json_default").set(tmpMap)//Json
        }};

        writeTest(tableName, tableCreate, rows);
    }


    //TODO: Currently experimental
    @Test (groups = { "integration" })
    public void writeVariantTests() throws Exception {
        if (!isVersionMatch("[24.8,)")) {
            System.out.println("Skipping test: ClickHouse version is not compatible with VARIANT type");
            return;
        }

        String tableName = "rowBinaryFormatWriterTest_writeVariantTests_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" " +
                " (id Int32, " +
                "  variant Variant(String, Int8)," +
                "  ) ORDER BY id";

        // Insert random (valid) values
        Field[][] rows = new Field[][] {{
                    new Field("id", 1), //Row ID
                    new Field("variant", (byte) 1).set((byte) 1), //Variant
                }, {
                new Field("id", 2), //Row ID
                new Field("variant", "hello").set("hello"), //Variant
        }};

        writeTest(tableName, tableCreate, rows);
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Unit coverage for the writeString helpers on RowBinaryFormatSerializer and the setString(byte[]) overloads on
    // RowBinaryFormatWriter, which the integration tests above do not exercise in isolation. These run without a server.
    // -----------------------------------------------------------------------------------------------------------------

    private static final ClickHouseColumn STRING_COLUMN = ClickHouseColumn.of("s", "String");

    private enum StringWriteVia {
        SERIALIZER,
        WRITER_BY_NAME,
        WRITER_BY_INDEX
    }

    private static BinaryStreamReader stringReader(byte[] data) {
        return new BinaryStreamReader(new ByteArrayInputStream(data), TimeZone.getTimeZone("UTC"), null,
                new BinaryStreamReader.DefaultByteBufferAllocator(), false, null, true);
    }

    private static byte[] writeStringBytes(StringWriteVia via, byte[] payload) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        switch (via) {
            case SERIALIZER:
                new RowBinaryFormatSerializer(out).writeString(payload);
                break;
            case WRITER_BY_NAME: {
                TableSchema schema = new TableSchema(Collections.singletonList(STRING_COLUMN));
                RowBinaryFormatWriter writer = new RowBinaryFormatWriter(out, schema, ClickHouseFormat.RowBinary);
                writer.setString("s", payload);
                writer.commitRow();
                break;
            }
            case WRITER_BY_INDEX: {
                TableSchema schema = new TableSchema(Collections.singletonList(STRING_COLUMN));
                RowBinaryFormatWriter writer = new RowBinaryFormatWriter(out, schema, ClickHouseFormat.RowBinary);
                writer.setString(1, payload);
                writer.commitRow();
                break;
            }
        }
        return out.toByteArray();
    }

    @DataProvider(name = "stringValues")
    public static Object[][] stringValues() {
        return new Object[][] {
                {"ascii", "hello world"},
                {"unicode", "Привет 你好 🚀"},
        };
    }

    @Test(dataProvider = "stringValues")
    public void testSerializerWriteString(String description, String value) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        new RowBinaryFormatSerializer(out).writeString(value);

        StringValue read = stringReader(out.toByteArray()).readValue(STRING_COLUMN);
        assertEquals(read.asString(), value, description);
        assertEquals(read.toByteArray(), value.getBytes(StandardCharsets.UTF_8), description);
    }

    @DataProvider(name = "binaryStringWrites")
    public static Object[][] binaryStringWrites() {
        byte[] arbitraryBinary = new byte[]{(byte) 0x00, (byte) 0xFF, (byte) 0x80, (byte) 0x7F, (byte) 0xAB};
        byte[] utf8Content = "ascii and Юникод".getBytes(StandardCharsets.UTF_8);

        Object[][] cases = new Object[StringWriteVia.values().length * 2][];
        int i = 0;
        for (StringWriteVia via : StringWriteVia.values()) {
            cases[i++] = new Object[]{via, "arbitrary-binary", arbitraryBinary, null};
            cases[i++] = new Object[]{via, "utf8-content", utf8Content, "ascii and Юникод"};
        }
        return cases;
    }

    @Test(dataProvider = "binaryStringWrites")
    public void testWriteStringFromBytes(StringWriteVia via, String description, byte[] payload,
                                         String expectedString) throws IOException {
        byte[] encoded = writeStringBytes(via, payload);

        StringValue read = stringReader(encoded).readValue(STRING_COLUMN);
        assertEquals(read.toByteArray(), payload, via + "/" + description);
        if (expectedString != null) {
            assertEquals(read.asString(), expectedString, via + "/" + description);
        }
    }

    private enum WriterSampleEnum {
        ZERO,
        ONE
    }

    @Test(groups = {"integration"})
    public void writeDynamicExtendedAndTime64Tests() throws Exception {
        if (!isVersionMatch("[24.8,)")) {
            return;
        }

        String tableName = "rowBinaryFormatWriterTest_writeDynamicExt_" + UUID.randomUUID().toString().replace('-', '_');
        String tableCreate = "CREATE TABLE \"" + tableName + "\" "
                + " (id Int32, dyn Dynamic, tail Int32) ORDER BY id";

        Map<String, Integer> mapVal = Collections.singletonMap("k", 7);
        List<List<Integer>> nestedWithNull = Arrays.asList(
                Arrays.asList(1, null, 2),
                Collections.emptyList());

        Field[][] rows = new Field[][] {
                {new Field("id", 1), new Field("dyn", ZonedDateTime.parse("2025-07-15T10:20:30Z")), new Field("tail", 99)},
                {new Field("id", 2), new Field("dyn", LocalDate.of(2025, 7, 15)), new Field("tail", 99)},
                {new Field("id", 3), new Field("dyn", mapVal), new Field("tail", 99)},
                {new Field("id", 4), new Field("dyn", nestedWithNull), new Field("tail", 99)},
                {new Field("id", 5), new Field("dyn", WriterSampleEnum.ONE), new Field("tail", 99)},
                {new Field("id", 6), new Field("dyn", new BigDecimal("123.45")), new Field("tail", 99)},
                {new Field("id", 7), new Field("dyn", java.time.Duration.ofNanos(5)), new Field("tail", 99)},
                {new Field("id", 8), new Field("dyn", java.time.Period.ofDays(2)), new Field("tail", 99)},
        };

        initTable(tableName, tableCreate, new CommandSettings());
        TableSchema schema = client.getTableSchema(tableName);
        ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;
        try (InsertResponse response = client.insert(tableName, out -> {
            RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
            for (Field[] row : rows) {
                for (Field field : row) {
                    w.setValue(schema.nameToColumnIndex(field.name), field.value);
                }
                w.commitRow();
            }
        }, format, settings).get()) {
            assertEquals(response.getWrittenRows(), rows.length);
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM \"" + tableName + "\" ORDER BY id");
        assertEquals(records.size(), rows.length);
        for (GenericRecord record : records) {
            assertEquals(record.getInteger("tail"), 99);
        }
        assertEquals(records.get(2).getObject("dyn"), mapVal);
        assertEquals(records.get(4).getString("dyn"), "ONE");
        assertEquals(records.get(5).getBigDecimal("dyn").compareTo(new BigDecimal("123.45")), 0);

        if (isVersionMatch("[25.6,)")) {
            String t64Table = "rowBinaryFormatWriterTest_writeTime64BigInt_" + UUID.randomUUID().toString().replace('-', '_');
            CommandSettings time64Settings = (CommandSettings) new CommandSettings()
                    .serverSetting("allow_experimental_time_time64_type", "1");
            initTable(t64Table, "CREATE TABLE \"" + t64Table + "\" (id Int32, t Time64(9), tail Int32) ORDER BY id", time64Settings);
            TableSchema t64Schema = client.getTableSchema(t64Table);
            try (InsertResponse response = client.insert(t64Table, out -> {
                RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, t64Schema, ClickHouseFormat.RowBinaryWithDefaults);
                w.setValue("id", 1);
                w.setValue("t", BigInteger.valueOf(1_500_000_000L));
                w.setValue("tail", 77);
                w.commitRow();
            }, ClickHouseFormat.RowBinaryWithDefaults, settings).get()) {
                assertEquals(response.getWrittenRows(), 1);
            }
            List<GenericRecord> t64Rows = client.queryAll("SELECT * FROM \"" + t64Table + "\" ORDER BY id");
            assertEquals(t64Rows.size(), 1);
            assertEquals(t64Rows.get(0).getInteger("tail"), 77);
            assertEquals(t64Rows.get(0).getDuration("t"), java.time.Duration.ofNanos(1_500_000_000L));
        }
    }

    private static String toTime64(String time, int scale) {
        return "toTime64('" + time + "', " + scale + ")";
    }

    @DataProvider(name = "time64Values")
    private Object[][] time64Values() {
        return new Object[][] {
                {"Time64(0)", Instant.ofEpochSecond(3723), toTime64("01:02:03", 0)},
                {"Time64(3)", Instant.ofEpochSecond(3723, 456_000_000), toTime64("01:02:03.456", 3)},
                {"Time64(6)", Instant.ofEpochSecond(3723, 456_789_000), toTime64("01:02:03.456789", 6)},
                {"Time64(9)", Instant.ofEpochSecond(3723, 456_789_123), toTime64("01:02:03.456789123", 9)},
                {"Time64(3)", Instant.ofEpochSecond(3723, 456_789_123), toTime64("01:02:03.456789123", 3)},
                {"Time64(3)", Instant.EPOCH, toTime64("00:00:00", 3)},
                {"Time64(3)", Instant.ofEpochSecond(3_599_999, 999_000_000), toTime64("999:59:59.999", 3)},
                {"Time64(0)", Instant.ofEpochSecond(-3724, 544_000_000), toTime64("-01:02:03.456", 0)},
                {"Time64(3)", Instant.ofEpochSecond(-3724, 544_000_000), toTime64("-01:02:03.456", 3)},
                {"Time64(3)", Instant.ofEpochSecond(-3724, 544_789_123), toTime64("-01:02:03.455210877", 3)},
                {"Time64(9)", Instant.ofEpochSecond(-3724, 544_000_000), toTime64("-01:02:03.456", 9)},
                {"Time64(9)", Instant.ofEpochSecond(-3_600_000, 1), toTime64("-999:59:59.999999999", 9)},
                {"Nullable(Time64(3))", Instant.ofEpochSecond(3723, 456_000_000), toTime64("01:02:03.456", 3)},
                {"Array(Nullable(Time64(6)))", Arrays.asList(Instant.ofEpochSecond(-3724, 544_789_000), null),
                        "[" + toTime64("-01:02:03.455211", 6) + ", NULL]"},
                {"Time64(3)", BigInteger.valueOf(-3723456), toTime64("-01:02:03.456", 3)},
                {"Time64(3)", 3723456L, toTime64("01:02:03.456", 3)},
                {"Time64(3)", -3723456L, toTime64("-01:02:03.456", 3)},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "time64Values")
    public void writeTime64Test(String type, Object value, String expected) throws Exception {
        if (!isVersionMatch("[25.6,)")) {
            throw new SkipException("Time64 needs ClickHouse 25.6 or later");
        }

        String tableName = "rowBinaryFormatWriterTest_writeTime64_" + UUID.randomUUID().toString().replace('-', '_');
        initTable(tableName, "CREATE TABLE \"" + tableName + "\" (id Int32, t " + type + ", tail Int32) ORDER BY id",
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_time_time64_type", "1"));
        try {
            TableSchema schema = client.getTableSchema(tableName);
            ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;
            try (InsertResponse response = client.insert(tableName, out -> {
                RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
                w.setValue("id", 1);
                w.setValue("t", value);
                w.setValue("tail", 7);
                w.commitRow();
            }, format, settings).get()) {
                assertEquals(response.getWrittenRows(), 1);
            }

            List<GenericRecord> records = client.queryAll("SELECT id, toString(t) AS actual, toString(" + expected
                    + ") AS expected, t = " + expected + " AS same, tail FROM \"" + tableName + "\"", time64QuerySettings());
            assertEquals(records.size(), 1);
            assertEquals(records.get(0).getInteger("id"), 1);
            assertEquals(records.get(0).getString("actual"), records.get(0).getString("expected"));
            assertEquals(records.get(0).getInteger("same"), 1);
            assertEquals(records.get(0).getInteger("tail"), 7);
        } finally {
            client.execute("DROP TABLE IF EXISTS \"" + tableName + "\"").get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        }
    }

    @DataProvider(name = "time64OutOfRangeValues")
    private Object[][] time64OutOfRangeValues() {
        return new Object[][] {
                {BigInteger.ONE.shiftLeft(63)},
                {BigInteger.ONE.shiftLeft(63).negate().subtract(BigInteger.ONE)},
                {Instant.ofEpochSecond(Long.MAX_VALUE / 1_000_000_000L + 1)},
                {Instant.ofEpochSecond(Long.MIN_VALUE / 1_000_000_000L - 1)},
                {Instant.ofEpochSecond(Long.MAX_VALUE / 1_000_000_000L, Long.MAX_VALUE % 1_000_000_000L + 1)},
                {Instant.ofEpochSecond(Long.MIN_VALUE / 1_000_000_000L - 1, 1_000_000_000L + Long.MIN_VALUE % 1_000_000_000L - 1)},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "time64OutOfRangeValues")
    public void writeTime64OutOfRangeThrowsTest(Object value) throws Exception {
        if (!isVersionMatch("[25.6,)")) {
            throw new SkipException("Time64 needs ClickHouse 25.6 or later");
        }

        String tableName = "rowBinaryFormatWriterTest_writeTime64Range_" + UUID.randomUUID().toString().replace('-', '_');
        initTable(tableName, "CREATE TABLE \"" + tableName + "\" (id Int32, t Time64(9), tail Int32) ORDER BY id",
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_time_time64_type", "1"));
        try {
            TableSchema schema = client.getTableSchema(tableName);
            ClickHouseFormat format = ClickHouseFormat.RowBinaryWithDefaults;

            Exception thrown = null;
            try (InsertResponse response = client.insert(tableName, out -> {
                RowBinaryFormatWriter w = new RowBinaryFormatWriter(out, schema, format);
                w.setValue("id", 1);
                w.setValue("t", value);
                w.setValue("tail", 7);
                w.commitRow();
            }, format, settings).get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS)) {
                // The insert must not succeed: the value is outside the Int64 range of Time64.
            } catch (Exception e) {
                thrown = e;
            }

            Assert.assertNotNull(thrown, "Expected the insert to fail for " + value);
            boolean illegalArgument = false;
            for (Throwable t = thrown; t != null; t = t.getCause()) {
                if (t instanceof IllegalArgumentException) {
                    illegalArgument = true;
                    break;
                }
            }
            Assert.assertTrue(illegalArgument, "Expected an IllegalArgumentException for " + value + ", but got: " + thrown);
            assertEquals(client.queryAll("SELECT count() FROM \"" + tableName + "\"", time64QuerySettings()).get(0).getLong(1), 0L);
        } finally {
            client.execute("DROP TABLE IF EXISTS \"" + tableName + "\"").get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        }
    }

    private QuerySettings time64QuerySettings() {
        QuerySettings querySettings = new QuerySettings().serverSetting("allow_experimental_time_time64_type", "1");
        readYourWritesSettings().forEach(querySettings::serverSetting);
        return querySettings;
    }
}
