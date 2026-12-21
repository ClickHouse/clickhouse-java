package com.clickhouse.client.datatypes;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.insert.InsertSettings;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.NullValueException;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.ClickHouseVersion;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.commons.lang3.StringUtils;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.IOException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.net.InetAddress;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static com.clickhouse.client.ClusterTestUtils.waitForTableOnAllReplicas;

public class DataTypeTests extends BaseIntegrationTest {

    private Client client;
    private InsertSettings settings;

    private boolean useClientCompression = false;

    private boolean useHttpCompression = false;

    private static final int EXECUTE_CMD_TIMEOUT = 10; // seconds

    public DataTypeTests(boolean useClientCompression, boolean useHttpCompression) {
        this.useClientCompression = useClientCompression;
        this.useHttpCompression = useHttpCompression;
    }

    public DataTypeTests() {
        this(false, false);
    }

    @BeforeMethod(groups = {"integration"})
    public void setUp() throws IOException {
        client = newClient().build();
    }

    @AfterMethod(groups = {"integration"})
    public void tearDown() {
        client.close();
    }

    private <T> void writeReadVerify(String table, String tableDef, Class<T> dtoClass, List<T> data,
                                     BiConsumer<List<T>, T> rowVerifier) throws Exception {
        writeReadVerify(table, tableDef, dtoClass, data, rowVerifier, null);
    }

    private <T> void writeReadVerify(String table, String tableDef, Class<T> dtoClass, List<T> data,
                                     BiConsumer<List<T>, T> rowVerifier, CommandSettings ddlSettings) throws Exception {
        client.execute("DROP TABLE IF EXISTS " + table).get();
        if (ddlSettings == null) {
            client.execute(tableDef).get();
        } else {
            client.execute(tableDef, ddlSettings).get();
        }
        waitForTableOnAllReplicas(client, table);

        final TableSchema tableSchema = client.getTableSchema(table);
        client.register(dtoClass, tableSchema);
        client.insert(table, data);
        final AtomicInteger rowCount = new AtomicInteger(0);
        client.queryAll("SELECT * FROM " + table, dtoClass, tableSchema).forEach(dto -> {
            rowVerifier.accept(data, dto);
            rowCount.incrementAndGet();
        });

        Assert.assertEquals(rowCount.get(), data.size());
    }

    // QBit was introduced in ClickHouse 25.10.
    private static final String QBIT_UNSUPPORTED_VERSIONS = "(,25.9]";
    // The Int8 element type and the stride parameter of QBit were introduced in ClickHouse 26.7.
    private static final String QBIT_INT8_STRIDE_UNSUPPORTED_VERSIONS = "(,26.6]";

    // The stride parameter of QBit was introduced in ClickHouse 26.7.
    private static final String QBIT_STRIDE_UNSUPPORTED_VERSIONS = "(,26.6]";

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class QBitFloat32DTO {
        private long rowId;
        private float[] vec;
        private int tail;

        public static String tblCreateSQL(String table) {
            return tableDefinition(table, "rowId Int64", "vec QBit(Float32, 8)", "tail Int32");
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class QBitFloat64DTO {
        private long rowId;
        private double[] vec;
        private int tail;

        public static String tblCreateSQL(String table) {
            return tableDefinition(table, "rowId Int64", "vec QBit(Float64, 8)", "tail Int32");
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class QBitBFloat16DTO {
        private long rowId;
        private float[] vec;
        private int tail;

        public static String tblCreateSQL(String table) {
            return tableDefinition(table, "rowId Int64", "vec QBit(BFloat16, 8)", "tail Int32");
        }
    }

    @Test(groups = {"integration"})
    public void testQBit() throws Exception {
        if (isVersionMatch(QBIT_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("QBit requires ClickHouse 25.10+");
        }

        // A QBit(element_type, dimension) value is transmitted over RowBinary exactly like an
        // Array(element_type): a var-int length followed by that many element values. The full
        // client write -> server -> client read round-trip is verified for every supported
        // element type. The trailing Int32 column would shift (and the assertion fail) if the
        // QBit codec consumed the wrong number of bytes.
        CommandSettings ddl = (CommandSettings) new CommandSettings()
                .serverSetting("allow_experimental_qbit_type", "1");

        final float[] f32 = {1f, -2f, 3.5f, 4f, 5f, 6f, 7f, 8f};
        writeReadVerify("test_qbit_f32", QBitFloat32DTO.tblCreateSQL("test_qbit_f32"),
                QBitFloat32DTO.class, Arrays.asList(new QBitFloat32DTO(0, f32, 42)),
                (all, dto) -> {
                    Assert.assertEquals(dto.getVec(), f32);
                    Assert.assertEquals(dto.getTail(), 42);
                }, ddl);

        final double[] f64 = {1d, -2d, 3.5d, 4d, 5d, 6d, 7d, 8d};
        writeReadVerify("test_qbit_f64", QBitFloat64DTO.tblCreateSQL("test_qbit_f64"),
                QBitFloat64DTO.class, Arrays.asList(new QBitFloat64DTO(0, f64, 42)),
                (all, dto) -> {
                    Assert.assertEquals(dto.getVec(), f64);
                    Assert.assertEquals(dto.getTail(), 42);
                }, ddl);

        // Integers up to 256 are exactly representable in BFloat16, so these round-trip bit-for-bit.
        final float[] bf16 = {1f, 2f, 4f, 8f, 16f, 32f, 64f, 128f};
        writeReadVerify("test_qbit_bf16", QBitBFloat16DTO.tblCreateSQL("test_qbit_bf16"),
                QBitBFloat16DTO.class, Arrays.asList(new QBitBFloat16DTO(0, bf16, 42)),
                (all, dto) -> {
                    Assert.assertEquals(dto.getVec(), bf16);
                    Assert.assertEquals(dto.getTail(), 42);
                }, ddl);
    }

    @Test(groups = {"integration"})
    public void testQBitNativeFormatNestedRejected() throws Exception {
        if (isVersionMatch(QBIT_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("QBit requires ClickHouse 25.10+");
        }

        // A plain top-level QBit column IS decoded from the Native format (see testQBitNativeFormatRead),
        // but a QBit nested inside another type (here Map(String, QBit)) uses a Native layout this reader
        // does not decode. Reading it must fail loudly with a clear error rather than silently decoding
        // garbage and misaligning the columns that follow it.
        QuerySettings settings = new QuerySettings()
                .setFormat(ClickHouseFormat.Native)
                .serverSetting("allow_experimental_qbit_type", "1");
        try (QueryResponse response = client.query(
                "SELECT CAST(map('a', [1, 2, 3]) AS Map(String, QBit(Float32, 3))) AS m", settings).get()) {
            ClientException ex = Assert.expectThrows(ClientException.class,
                    () -> client.newBinaryFormatReader(response));
            Assert.assertTrue(ex.getMessage().contains("QBit"),
                    "Expected a clear QBit message for the nested case, got: " + ex.getMessage());
            Assert.assertTrue(ex.getMessage().contains("Native"),
                    "Expected the message to mention the Native format, got: " + ex.getMessage());
        }
    }

    @DataProvider(name = "qbitNativeCases")
    public static Object[][] qbitNativeCases() {
        // elementType, ClickHouse array literal, expected vector, isDouble.
        // Dimensions deliberately span dim<8 (single-byte bit plane), dim not a multiple of 8 with
        // dim>8 (two-byte plane, partial last byte), and dim a multiple of 8, plus negative and
        // fractional values, across all three supported element types.
        return new Object[][] {
                {"Float32", "[1, -2, 3.5, 4, 5, 6, 7, 8]",
                        new float[]{1f, -2f, 3.5f, 4f, 5f, 6f, 7f, 8f}, false},
                {"Float64", "[1, -2, 3.5, 4, 5, 6, 7, 8]",
                        new double[]{1d, -2d, 3.5d, 4d, 5d, 6d, 7d, 8d}, true},
                // Integers up to 256 are exactly representable in BFloat16, so these round-trip bit-for-bit.
                {"BFloat16", "[1, 2, 4, 8, 16, 32, 64, 128]",
                        new float[]{1f, 2f, 4f, 8f, 16f, 32f, 64f, 128f}, false},
                {"Float32", "[1, -2, 3.5]", new float[]{1f, -2f, 3.5f}, false},
                {"Float32", "[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]",
                        new float[]{1f, 2f, 3f, 4f, 5f, 6f, 7f, 8f, 9f, 10f}, false},
                {"Float64", "[-1, 2, -3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]",
                        new double[]{-1d, 2d, -3d, 4d, 5d, 6d, 7d, 8d, 9d, 10d, 11d, 12d, 13d, 14d, 15d, 16d}, true},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "qbitNativeCases")
    public void testQBitNativeFormatRead(String elementType, String valueLiteral, Object expectedVector,
                                         boolean isDouble) throws Exception {
        if (isVersionMatch(QBIT_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("QBit requires ClickHouse 25.10+");
        }

        int dimension = isDouble ? ((double[]) expectedVector).length : ((float[]) expectedVector).length;
        // rowId ... vec ... tail: the fixed-width columns around the QBit shift (and the assertions
        // fail) if the bit-plane decode consumes the wrong number of bytes and desynchronizes the block.
        String sql = "SELECT toInt64(7) AS rowId, CAST(" + valueLiteral + " AS QBit(" + elementType + ", "
                + dimension + ")) AS vec, toInt32(42) AS tail SETTINGS allow_experimental_qbit_type = 1";

        // Native: the QBit column arrives in the server's internal bit-plane-transposed layout and must
        // be reconstructed to the same vector as RowBinary.
        assertSingleQBitRow(sql, ClickHouseFormat.Native, expectedVector, isDouble);
        // Parity: the same query over a RowBinary format must decode to an equal vector.
        assertSingleQBitRow(sql, ClickHouseFormat.RowBinaryWithNamesAndTypes, expectedVector, isDouble);
    }

    private void assertSingleQBitRow(String sql, ClickHouseFormat format, Object expectedVector,
                                     boolean isDouble) throws Exception {
        QuerySettings settings = new QuerySettings().setFormat(format);
        try (QueryResponse response = client.query(sql, settings).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());
            Assert.assertEquals(reader.getLong("rowId"), 7L);
            if (isDouble) {
                Assert.assertEquals(reader.getDoubleArray("vec"), (double[]) expectedVector);
            } else {
                Assert.assertEquals(reader.getFloatArray("vec"), (float[]) expectedVector);
            }
            Assert.assertEquals(reader.getInteger("tail"), 42);
            Assert.assertFalse(reader.hasNext());
        }
    }

    @Test(groups = {"integration"})
    public void testQBitNativeFormatMultiRow() throws Exception {
        if (isVersionMatch(QBIT_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("QBit requires ClickHouse 25.10+");
        }

        // In the Native format a QBit column is serialized column-major (each bit plane holds all rows'
        // bytes contiguously). Reading several rows in one block exercises the per-row slicing across
        // the shared bit planes; the trailing Int32 guards against desync. Covered for a single-byte
        // bit plane (Float32, dimension 3) and for a wider element with a two-byte, partially-filled
        // plane (Float64, dimension 10), so the per-row offset arithmetic is checked for both
        // bytes-per-plane = 1 and 2.
        List<Object> f32Rows = Arrays.asList(
                new float[]{1f, 2f, 3f}, new float[]{4f, 5f, 6f}, new float[]{7f, 8f, 9f});
        assertMultiRowQBit("SELECT number AS rowId, "
                + "CAST([number * 3 + 1, number * 3 + 2, number * 3 + 3] AS QBit(Float32, 3)) AS vec, "
                + "toInt32(42) AS tail FROM numbers(3) ORDER BY rowId "
                + "SETTINGS allow_experimental_qbit_type = 1", f32Rows, false);

        List<Object> f64Rows = new ArrayList<>();
        for (int r = 0; r < 3; r++) {
            double[] row = new double[10];
            for (int j = 0; j < 10; j++) {
                row[j] = (j + 1) + r * 10;
            }
            f64Rows.add(row);
        }
        assertMultiRowQBit("SELECT number AS rowId, "
                + "CAST(arrayMap(x -> x + number * 10, range(1, 11)) AS QBit(Float64, 10)) AS vec, "
                + "toInt32(42) AS tail FROM numbers(3) ORDER BY rowId "
                + "SETTINGS allow_experimental_qbit_type = 1", f64Rows, true);
    }

    private void assertMultiRowQBit(String sql, List<Object> expectedPerRow, boolean isDouble) throws Exception {
        QuerySettings settings = new QuerySettings().setFormat(ClickHouseFormat.Native);
        try (QueryResponse response = client.query(sql, settings).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            for (int r = 0; r < expectedPerRow.size(); r++) {
                Assert.assertNotNull(reader.next());
                Assert.assertEquals(reader.getLong("rowId"), (long) r);
                if (isDouble) {
                    Assert.assertEquals(reader.getDoubleArray("vec"), (double[]) expectedPerRow.get(r));
                } else {
                    Assert.assertEquals(reader.getFloatArray("vec"), (float[]) expectedPerRow.get(r));
                }
                Assert.assertEquals(reader.getInteger("tail"), 42);
            }
            Assert.assertFalse(reader.hasNext());
        }
    }

    @DataProvider(name = "qbitNativeShapes")
    public static Object[][] qbitNativeShapes() {
        // type, value of row `number` (0, 1, 2), expected value of each row, server versions without the type.
        List<Object> int8Rows = new ArrayList<>();
        List<Object> f32StridedRows = new ArrayList<>();
        List<Object> f64StridedRows = new ArrayList<>();
        for (int r = 0; r < 3; r++) {
            int8Rows.add(Arrays.asList((byte) r, (byte) -2, (byte) 127, (byte) -128, (byte) 0));
            List<Object> f32 = new ArrayList<>();
            for (int j = 0; j < 16; j++) {
                f32.add(j + r * 100f);
            }
            f32StridedRows.add(f32);
            List<Object> f64 = new ArrayList<>();
            for (int j = 0; j < 24; j++) {
                f64.add(-j - r * 0.5d);
            }
            f64StridedRows.add(f64);
        }
        return new Object[][] {
                {"QBit(Int8, 5)", "[toInt8(number), -2, 127, -128, 0]", int8Rows, QBIT_INT8_STRIDE_UNSUPPORTED_VERSIONS},
                {"QBit(Float32, 16, 8)", "arrayMap(x -> toFloat32(x + number * 100), range(16))", f32StridedRows,
                        QBIT_INT8_STRIDE_UNSUPPORTED_VERSIONS},
                {"QBit(Float64, 24, 8)", "arrayMap(x -> -x - number * 0.5, range(24))", f64StridedRows,
                        QBIT_INT8_STRIDE_UNSUPPORTED_VERSIONS},
                {"Nullable(QBit(BFloat16, 3))", "if(number = 1, NULL, CAST([toFloat64(number + 1), -2, 0.5] AS QBit(BFloat16, 3)))",
                        Arrays.asList(Arrays.asList(1f, -2f, 0.5f), null, Arrays.asList(3f, -2f, 0.5f)),
                        QBIT_UNSUPPORTED_VERSIONS},
                {"Array(QBit(Float32, 3))",
                        "arrayMap(i -> CAST([i + 1, -(i + 1), (i + 1) * 0.5] AS QBit(Float32, 3)), "
                                + "range(multiIf(number = 0, 2, number = 1, 0, 1)))",
                        Arrays.asList(
                                Arrays.asList(Arrays.asList(1f, -1f, 0.5f), Arrays.asList(2f, -2f, 1f)),
                                Collections.emptyList(),
                                Collections.singletonList(Arrays.asList(1f, -1f, 0.5f))),
                        QBIT_UNSUPPORTED_VERSIONS},
                {"Array(Nullable(QBit(Int8, 3)))",
                        "multiIf(number = 0, [CAST([1, -2, 3] AS Nullable(QBit(Int8, 3))), NULL], "
                                + "number = 1, CAST([] AS Array(Nullable(QBit(Int8, 3)))), "
                                + "[CAST(NULL AS Nullable(QBit(Int8, 3)))])",
                        Arrays.asList(
                                Arrays.asList(Arrays.asList((byte) 1, (byte) -2, (byte) 3), null),
                                Collections.emptyList(),
                                Collections.singletonList(null)),
                        QBIT_INT8_STRIDE_UNSUPPORTED_VERSIONS},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "qbitNativeShapes")
    public void testQBitNativeFormatShapes(String type, String valueSql, List<Object> expectedRows,
                                           String unsupportedVersions) throws Exception {
        if (isVersionMatch(unsupportedVersions)) {
            throw new SkipException(type + " is not supported by this ClickHouse version");
        }

        // The rows go into a table, so that the server converts the values to the column type and the
        // Native block holds the real QBit layout. The QBit column is between two fixed-width columns.
        String table = "test_qbit_native_shapes";
        CommandSettings ddl = (CommandSettings) new CommandSettings()
                .serverSetting("allow_experimental_qbit_type", "1");
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int64", "vec " + type, "tail Int32"), ddl).get();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " SELECT number, " + valueSql + ", 42 FROM numbers(3)", ddl).get();

        Map<ClickHouseFormat, List<String>> valueClasses = new HashMap<>();
        for (ClickHouseFormat format : new ClickHouseFormat[] {
                ClickHouseFormat.Native, ClickHouseFormat.RowBinaryWithNamesAndTypes}) {
            List<String> classes = new ArrayList<>();
            QuerySettings settings = new QuerySettings().setFormat(format);
            try (QueryResponse response = client.query("SELECT * FROM " + table + " ORDER BY rowId", settings).get()) {
                ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
                for (int r = 0; r < expectedRows.size(); r++) {
                    Assert.assertNotNull(reader.next(), format + " row " + r);
                    Assert.assertEquals(reader.getLong("rowId"), (long) r, format + " row " + r);
                    Assert.assertEquals(reader.getList("vec"), expectedRows.get(r), format + " row " + r);
                    Assert.assertEquals(reader.getInteger("tail"), 42, format + " row " + r);
                    Object value = reader.readValue("vec");
                    classes.add(value instanceof BinaryStreamReader.ArrayValue
                            ? ((BinaryStreamReader.ArrayValue) value).getArray().getClass().getName()
                            : String.valueOf(value));
                }
                Assert.assertFalse(reader.hasNext(), format.toString());
            }
            valueClasses.put(format, classes);
        }
        // The Native read gives each row the same Java array class as the RowBinary read.
        Assert.assertEquals(valueClasses.get(ClickHouseFormat.Native),
                valueClasses.get(ClickHouseFormat.RowBinaryWithNamesAndTypes));
    }

    @Test(groups = {"integration"})
    public void testQBitInDynamicColumn() throws Exception {
        if (isVersionMatch(QBIT_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("QBit requires ClickHouse 25.10+");
        }

        // A QBit held in a Dynamic column encodes its concrete type on the wire as
        // 0x36 <element_type_encoding> <var_uint dimension>. The binary type-encoding reader must
        // consume the element type AND the dimension; otherwise the following column ("tail") would
        // misalign. The trailing 42 is the desync guard.
        List<GenericRecord> rows = client.queryAll(
                "SELECT CAST(CAST([1, 2, 3] AS QBit(Float32, 3)) AS Dynamic) AS d, 42 AS tail " +
                        "SETTINGS allow_experimental_qbit_type = 1, allow_experimental_dynamic_type = 1");
        Assert.assertEquals(rows.size(), 1);
        Assert.assertEquals(rows.get(0).getFloatArray("d"), new float[]{1f, 2f, 3f});
        Assert.assertEquals(rows.get(0).getInteger("tail"), 42);
    }

    @Test(groups = {"integration"})
    public void testQBitFloatingPointArraysOfRecord() throws Exception {
        if (isVersionMatch(QBIT_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("QBit requires ClickHouse 25.10+");
        }

        GenericRecord row = client.queryAll("SELECT CAST([0.1, -2] AS QBit(Float64, 2)) AS v "
                + "SETTINGS allow_experimental_qbit_type = 1").get(0);
        Assert.assertEquals(row.getFloatArray("v"), new float[]{0.1f, -2f});
        Assert.assertNull(row.getFloatArray("missing"));
        Assert.assertNull(row.getDoubleArray("missing"));
    }

    @DataProvider(name = "stridedQBitInDynamicColumn")
    public static Object[][] stridedQBitInDynamicColumn() {
        float[] floats16 = new float[16];
        double[] doubles16 = new double[16];
        float[] floats256 = new float[256];
        for (int i = 0; i < floats256.length; i++) {
            floats256[i] = i + 1;
            if (i < 16) {
                floats16[i] = i + 1;
                doubles16[i] = i + 1;
            }
        }
        return new Object[][]{
                {"QBit(Float32, 16, 8)", "range(1, 17)::Array(Float32)", floats16},
                {"QBit(Float64, 16, 8)", "range(1, 17)::Array(Float64)", doubles16},
                {"QBit(BFloat16, 16, 8)", "range(1, 17)::Array(BFloat16)", floats16},
                {"QBit(Float32, 256, 128)", "range(1, 257)::Array(Float32)", floats256},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "stridedQBitInDynamicColumn")
    public void testStridedQBitInDynamicColumn(String type, String vectorSQL, Object expected) throws Exception {
        if (isVersionMatch(QBIT_STRIDE_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("QBit with a stride requires ClickHouse 26.7+");
        }

        // A strided QBit held in a Dynamic column encodes its concrete type on the wire as
        // 0x37 <element_type_encoding> <var_uint dimension> <var_uint stride>, also as an Array element.
        // The trailing 42 is the desync guard.
        // "plain_arr" is the same Array value in a column of its own type.
        String qbit = "CAST(" + vectorSQL + " AS " + type + ")";
        List<GenericRecord> rows = client.queryAll("SELECT CAST(" + qbit + " AS Dynamic) AS d, CAST([" + qbit
                + "] AS Dynamic) AS arr, [" + qbit + "] AS plain_arr, 42 AS tail "
                + "SETTINGS allow_experimental_qbit_type = 1, allow_experimental_dynamic_type = 1");
        Assert.assertEquals(rows.size(), 1);
        GenericRecord row = rows.get(0);
        if (expected instanceof double[]) {
            Assert.assertEquals(row.getDoubleArray("d"), (double[]) expected);
        } else {
            Assert.assertEquals(row.getFloatArray("d"), (float[]) expected);
        }
        Assert.assertEquals(row.getList("arr").size(), 1);
        Assert.assertEquals(row.getList("arr"), row.getList("plain_arr"));
        Assert.assertEquals(row.getInteger("tail"), 42);
    }

    @DataProvider(name = "simpleAggregateFunctionInDynamicColumn")
    public static Object[][] simpleAggregateFunctionInDynamicColumn() {
        return new Object[][]{
                {"sum", "UInt64", "42", "42"},
                {"max", "Int32", "-7", "-7"},
                {"anyLast", "String", "'abc'", "abc"},
                {"anyLast", "LowCardinality(String)", "'lc'", "lc"},
                {"anyLast", "DateTime(\\'UTC\\')", "toDateTime(1700000000)", "2023-11-14T22:13:20Z[UTC]"},
                {"groupArrayArray", "Array(String)", "['a', 'b']", "[a, b]"},
                {"anyLast", "Map(String, UInt8)", "map('k', 1)", "{k=1}"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "simpleAggregateFunctionInDynamicColumn")
    public void testSimpleAggregateFunctionInDynamicColumn(String function, String argType, String valueSQL,
                                                           String expected) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            throw new SkipException("Dynamic requires ClickHouse 24.8+");
        }

        // A SimpleAggregateFunction held in a Dynamic column encodes its concrete type on the wire as
        // 0x2E <function_name> <var_uint number_of_parameters> <var_uint number_of_arguments>
        // <argument_type_encodings>. All of it must be consumed and the value must then be read as its
        // argument type, otherwise the following column ("tail") misaligns. The trailing 42 is the
        // desync guard; "plain" is the same value in a Dynamic column without the wrapper.
        List<GenericRecord> rows = client.queryAll(
                "SELECT CAST(CAST(" + valueSQL + ", 'SimpleAggregateFunction(" + function + ", " + argType + ")')"
                        + " AS Dynamic) AS d, CAST(CAST(" + valueSQL + ", '" + argType + "') AS Dynamic) AS plain,"
                        + " 42 AS tail SETTINGS allow_experimental_dynamic_type = 1");
        Assert.assertEquals(rows.size(), 1);
        GenericRecord row = rows.get(0);
        Assert.assertEquals(row.getString("d"), expected);
        Assert.assertEquals(row.getString("d"), row.getString("plain"));
        Assert.assertEquals(row.getObject("d").getClass(), row.getObject("plain").getClass());
        Assert.assertEquals(row.getInteger("tail"), 42);
    }

    @Test(groups = {"integration"})
    public void testNestedDataTypes() throws Exception {
        final String table = "test_nested_types";
        writeReadVerify(table,
                NestedTypesDTO.tblCreateSQL(table),
                NestedTypesDTO.class,
                Arrays.asList(new NestedTypesDTO(0, new Object[]{(short) 127, "test 1"}, new double[]{0.3d, 0.4d})),
                (data, dto) -> {
                    NestedTypesDTO dataDto = data.get(dto.getRowId());
                    Assert.assertEquals(dto.getTuple1(), dataDto.getTuple1());
                    Assert.assertEquals(dto.getPoint1(), dataDto.getPoint1());
                });
    }

    @Test(groups = {"integration"})
    public void testArrays() throws Exception {
        final String table = "test_arrays";
        writeReadVerify(table,
                DTOForArraysTests.tblCreateSQL(table),
                DTOForArraysTests.class,
                Arrays.asList(new DTOForArraysTests(
                        0, Arrays.asList("db", "fast"), new int[]{1, 2, 3}, new String[]{"a", "b", "c"})),
                (data, dto) -> {
                    DTOForArraysTests dataDto = data.get(dto.getRowId());
                    Assert.assertEquals(dto.getWords(), dataDto.getWords());
                    Assert.assertEquals(dto.getLetters(), dataDto.getLetters());
                    Assert.assertEquals(dto.getNumbers(), dataDto.getNumbers());
                });
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForArraysTests {
        private int rowId;

        private List<String> words;

        private int[] numbers;

        private String[] letters;

        public static String tblCreateSQL(String table) {
            return tableDefinition(table, "rowId Int16", "words Array(String)", "numbers Array(Int32)",
                    "letters Array(String)");
        }
    }

    @Test(groups = {"integration"}, dataProvider = "nonNullableArrayNullColumns")
    public void testInsertNullIntoNonNullableArrayThrows(String columns) throws Exception {
        final String table = "test_non_nullable_array_null";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, columns)).get();
        waitForTableOnAllReplicas(client, table);

        client.register(DTOForNonNullableArrayTests.class, client.getTableSchema(table));

        Exception thrown = null;
        try {
            client.insert(table, Collections.singletonList(new DTOForNonNullableArrayTests(1, null, 7)))
                    .get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);
        } catch (Exception e) {
            thrown = e;
        }

        Assert.assertNotNull(thrown, "Expected the insert to fail for a null in a non-nullable Array column using " + columns);
        boolean clearMessage = false;
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains("An attempt to write null into not nullable column")) {
                clearMessage = true;
                break;
            }
        }
        Assert.assertTrue(clearMessage, "Expected a clear non-nullable column error using " + columns + ", but got: " + thrown);
    }

    @DataProvider(name = "nonNullableArrayNullColumns")
    public static Object[][] nonNullableArrayNullColumns() {
        return new Object[][] {
                {"rowId Int32, arr Array(Int32), tail Int32"},
                {"rowId Int32, arr Array(Int32), tail Int32 DEFAULT 99"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "nonNullableArrayRoundTrip")
    public void testInsertNonNullableArrayRoundTrips(List<Integer> arr, int expectedLength, String expectedConcat) throws Exception {
        final String table = "test_non_nullable_array_round_trip";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int32", "arr Array(Int32)", "tail Int32")).get();
        waitForTableOnAllReplicas(client, table);

        client.register(DTOForNonNullableArrayTests.class, client.getTableSchema(table));
        client.insert(table, Collections.singletonList(new DTOForNonNullableArrayTests(1, arr, 7)))
                .get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);

        List<GenericRecord> records = client.queryAll(
                "SELECT toInt32(length(arr)) AS alen, arrayStringConcat(arr, ',') AS acat, tail FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), 1);
        GenericRecord row = records.get(0);
        Assert.assertEquals(row.getInteger("alen"), expectedLength);
        Assert.assertEquals(row.getString("acat"), expectedConcat);
        Assert.assertEquals(row.getInteger("tail"), 7);
    }

    @DataProvider(name = "nonNullableArrayRoundTrip")
    public static Object[][] nonNullableArrayRoundTrip() {
        return new Object[][] {
                {new ArrayList<Integer>(), 0, ""},
                {Arrays.asList(1, 2, 3), 3, "1,2,3"},
        };
    }

    @Test(groups = {"integration"})
    public void testInsertNullIntoDefaultedNonNullableArrayUsesDefault() throws Exception {
        final String table = "test_non_nullable_array_null_default";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int32", "arr Array(Int32) DEFAULT [1, 2]", "tail Int32")).get();
        waitForTableOnAllReplicas(client, table);

        client.register(DTOForNonNullableArrayTests.class, client.getTableSchema(table));
        client.insert(table, Collections.singletonList(new DTOForNonNullableArrayTests(1, null, 7)))
                .get(EXECUTE_CMD_TIMEOUT, TimeUnit.SECONDS);

        List<GenericRecord> records = client.queryAll(
                "SELECT toInt32(length(arr)) AS alen, arrayStringConcat(arr, ',') AS acat, tail FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), 1);
        GenericRecord row = records.get(0);
        Assert.assertEquals(row.getInteger("alen"), 2);
        Assert.assertEquals(row.getString("acat"), "1,2");
        Assert.assertEquals(row.getInteger("tail"), 7);
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForNonNullableArrayTests {
        private int rowId;
        private List<Integer> arr;
        private int tail;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForBFloat16Tests {
        private int rowId;
        private float bFloat16;
        private Float bFloat16Nullable;

        public static String tblCreateSQL(String table) {
            return tableDefinition(table, "rowId Int32", "bFloat16 BFloat16",
                    "bFloat16Nullable Nullable(BFloat16)");
        }
    }

    // BFloat16 was introduced in ClickHouse 24.11.
    private static final String BFLOAT16_UNSUPPORTED_VERSIONS = "(,24.10]";

    @Test(groups = {"integration"})
    public void testBFloat16() throws Exception {
        if (isVersionMatch(BFLOAT16_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("BFloat16 requires ClickHouse 24.11+");
        }

        // Exhaustively cover every one of the 2^16 BFloat16 bit patterns through a full client
        // write -> server -> client read round-trip (POJO path, incl. Nullable(BFloat16)). For
        // pattern b the value is Float.intBitsToFloat(b << 16): non-NaN values (incl. +/-0,
        // subnormals, +/-Infinity) must return bit-for-bit, while NaN inputs collapse to a single
        // canonical NaN on write and are only required to read back as NaN. Truncation of
        // non-representable float inputs is covered by testBFloat16TruncationMatchesServer.
        final String table = "test_bfloat16";
        final int count = 1 << 16;
        List<DTOForBFloat16Tests> data = new ArrayList<>(count);
        for (int b = 0; b < count; b++) {
            float value = Float.intBitsToFloat(b << 16);
            // Row 0 exercises the null path; every other row round-trips a non-null Nullable(BFloat16).
            data.add(new DTOForBFloat16Tests(b, value, b == 0 ? null : value));
        }

        writeReadVerify(table,
                DTOForBFloat16Tests.tblCreateSQL(table),
                DTOForBFloat16Tests.class,
                data,
                (all, dto) -> {
                    DTOForBFloat16Tests expected = all.get(dto.getRowId());
                    assertBFloat16Equals(dto.getBFloat16(), expected.getBFloat16());
                    assertBFloat16Equals(dto.getBFloat16Nullable(), expected.getBFloat16Nullable());
                });
    }

    // BFloat16 keeps the high 16 bits of a float32, so every non-NaN value round-trips bit-for-bit;
    // NaN inputs collapse to a single canonical NaN on write and are only required to read back as NaN.
    private static void assertBFloat16Equals(Float actual, Float expected) {
        if (expected == null) {
            Assert.assertNull(actual);
        } else if (Float.isNaN(expected)) {
            Assert.assertNotNull(actual);
            Assert.assertTrue(Float.isNaN(actual), "expected a NaN but got " + actual);
        } else {
            Assert.assertNotNull(actual);
            Assert.assertEquals(Float.floatToRawIntBits(actual), Float.floatToRawIntBits(expected));
        }
    }

    @Test(groups = {"integration"})
    public void testBFloat16ReadFromServerWrittenValues() throws Exception {
        if (isVersionMatch(BFLOAT16_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("BFloat16 requires ClickHouse 24.11+");
        }

        // Exhaustively cover reading every one of the 2^16 BFloat16 bit patterns. The dataset is
        // written with SQL text literals so the *server* produces the stored bytes; this decouples
        // the read path under test from the client's binary write path. Row b holds the BFloat16
        // whose bit pattern is b, so a read must widen it to Float.intBitsToFloat(b << 16) (NaN
        // inputs collapse to a single canonical NaN on the server and only read back as NaN).
        final String table = "test_bfloat16_read";
        final int count = 1 << 16;
        final int batchSize = 4096; // keep each INSERT well under max_query_size
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute("CREATE TABLE " + table
                + " (rowId Int32, v BFloat16, vNull Nullable(BFloat16)) ORDER BY rowId").get();
        waitForTableOnAllReplicas(client, table);

        for (int start = 0; start < count; start += batchSize) {
            int end = Math.min(start + batchSize, count);
            StringBuilder insert = new StringBuilder("INSERT INTO ").append(table).append(" VALUES ");
            for (int b = start; b < end; b++) {
                String literal = bFloat16Literal(b);
                if (b > start) {
                    insert.append(',');
                }
                insert.append('(').append(b).append(',').append(literal).append(',')
                        .append(b == 0 ? "NULL" : literal).append(')');
            }
            client.execute(insert.toString()).get();
        }

        // The server's stored bits are the ground truth for the read: reinterpretAsUInt16(v) yields
        // the exact 16-bit pattern the server wrote, so a correct read must widen it to
        // Float.intBitsToFloat(bits << 16). Deriving the expectation from the stored bits (rather than
        // from rowId) keeps the read assertion correct regardless of how the server converts the text
        // literal to BFloat16 - in particular the server flushes BFloat16 subnormals to zero, so those
        // patterns are stored as +/-0 even though the literal named a tiny subnormal.
        AtomicInteger rowCount = new AtomicInteger(0);
        client.queryAll("SELECT rowId, v, reinterpretAsUInt16(v) AS bits, vNull FROM " + table + " ORDER BY rowId")
                .forEach(row -> {
                    int b = row.getInteger("rowId");
                    float expected = Float.intBitsToFloat(row.getInteger("bits") << 16);
                    assertBFloat16Equals(row.getFloat("v"), expected);
                    if (b == 0) {
                        Assert.assertNull(row.getObject("vNull"));
                    } else {
                        assertBFloat16Equals((Float) row.getObject("vNull"), expected);
                    }
                    rowCount.incrementAndGet();
                });
        Assert.assertEquals(rowCount.get(), count);
    }

    // Text form of the exact BFloat16 whose bit pattern is {@code pattern}, suitable for use as a
    // SQL numeric literal. Non-finite patterns use ClickHouse's nan/inf/-inf tokens; every other
    // pattern uses the shortest round-trippable decimal of Float.intBitsToFloat(pattern << 16),
    // which is exactly representable in BFloat16 (its low 16 mantissa bits are zero).
    private static String bFloat16Literal(int pattern) {
        float value = Float.intBitsToFloat(pattern << 16);
        if (Float.isNaN(value)) {
            return "nan";
        }
        if (value == Float.POSITIVE_INFINITY) {
            return "inf";
        }
        if (value == Float.NEGATIVE_INFINITY) {
            return "-inf";
        }
        return Float.toString(value);
    }

    @Test(groups = {"integration"})
    public void testBFloat16TruncationMatchesServer() throws Exception {
        if (isVersionMatch(BFLOAT16_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("BFloat16 requires ClickHouse 24.11+");
        }

        // (a) The client must decode a BFloat16 produced by the server (Float32 -> BFloat16
        //     drops the low mantissa bits) to the same value.
        List<GenericRecord> cast = client.queryAll(
                "SELECT CAST(3.14 AS BFloat16) AS v, CAST(0.1 AS BFloat16) AS v2");
        Assert.assertEquals(cast.get(0).getFloat("v"), 3.125f, 0.0f);        // 0x4048F5C3 -> 0x40480000
        Assert.assertEquals(cast.get(0).getFloat("v2"), 0.099609375f, 0.0f); // 0x3DCCCCCD -> 0x3DCC0000

        // (b) A value written by the client must be stored byte-for-byte identically to the
        //     server's own Float32 -> BFloat16 conversion of the same value.
        final String table = "test_bfloat16_truncation";
        writeReadVerify(table,
                DTOForBFloat16Tests.tblCreateSQL(table),
                DTOForBFloat16Tests.class,
                Arrays.asList(new DTOForBFloat16Tests(0, 3.14f, 0.1f)),
                (data, dto) -> {
                    Assert.assertEquals(dto.getBFloat16(), 3.125f, 0.0f);
                    Assert.assertEquals(dto.getBFloat16Nullable(), Float.valueOf(0.099609375f));
                });
        List<GenericRecord> parity = client.queryAll(
                "SELECT reinterpretAsUInt16(bFloat16) AS written, " +
                        "reinterpretAsUInt16(CAST(toFloat32(3.14) AS BFloat16)) AS server FROM " + table);
        Assert.assertEquals(parity.get(0).getInteger("written"), parity.get(0).getInteger("server"));
    }

    @Test(groups = {"integration"})
    public void testBFloat16InDynamicColumn() throws Exception {
        if (isVersionMatch("(,24.8]") || isVersionMatch(BFLOAT16_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("BFloat16 requires ClickHouse 24.11+");
        }

        // Reading a BFloat16 held in a Dynamic column exercises the dynamic type-tag read path.
        List<GenericRecord> rows = client.queryAll(
                "SELECT CAST(CAST(1.5 AS BFloat16) AS Dynamic) AS v SETTINGS allow_experimental_dynamic_type = 1");
        Assert.assertEquals(rows.get(0).getObject("v"), Float.valueOf(1.5f));
    }

    // Int512, UInt512 and Decimal512 were introduced in ClickHouse 26.12.
    private static final String WIDE_512_UNSUPPORTED_VERSIONS = "(,26.11]";
    private static final BigInteger INT512_MIN = BigInteger.ONE.shiftLeft(511).negate();
    private static final BigInteger INT512_MAX = BigInteger.ONE.shiftLeft(511).subtract(BigInteger.ONE);
    private static final BigInteger UINT512_MAX = BigInteger.ONE.shiftLeft(512).subtract(BigInteger.ONE);

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOFor512BitTests {
        private int rowId;
        private BigInteger int512;
        private BigInteger uint512;
        private BigDecimal decimal512;
        private BigDecimal decimal100;
        private BigInteger int512Nullable;
        private int tail;

        public static String tblCreateSQL(String table) {
            return tableDefinition(table, "rowId Int32", "int512 Int512", "uint512 UInt512",
                    "decimal512 Decimal512(20)", "decimal100 Decimal(100, 10)", "int512Nullable Nullable(Int512)",
                    "tail Int32");
        }
    }

    @Test(groups = {"integration"})
    public void test512BitTypes() throws Exception {
        if (isVersionMatch(WIDE_512_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("Int512, UInt512 and Decimal512 require ClickHouse 26.12+");
        }

        final String table = "test_512_bit_types";
        BigDecimal decimal512Max = new BigDecimal(BigInteger.TEN.pow(153).subtract(BigInteger.ONE), 20);
        BigDecimal decimal100Max = new BigDecimal(BigInteger.TEN.pow(100).subtract(BigInteger.ONE), 10);
        List<DTOFor512BitTests> data = Arrays.asList(
                new DTOFor512BitTests(0, INT512_MIN, BigInteger.ZERO, decimal512Max.negate(),
                        decimal100Max.negate(), null, -1),
                new DTOFor512BitTests(1, INT512_MAX, UINT512_MAX, decimal512Max, decimal100Max, INT512_MIN,
                        Integer.MAX_VALUE),
                new DTOFor512BitTests(2, BigInteger.ZERO, BigInteger.ONE, new BigDecimal("-0.00000000000000000001"),
                        new BigDecimal("0.0000000001"), INT512_MAX, Integer.MIN_VALUE),
                new DTOFor512BitTests(3, BigInteger.valueOf(-1), UINT512_MAX.shiftRight(1).add(BigInteger.ONE),
                        new BigDecimal("1.5"), new BigDecimal("-12345678901234567890.0123456789"),
                        BigInteger.valueOf(-1), 42));

        writeReadVerify(table, DTOFor512BitTests.tblCreateSQL(table), DTOFor512BitTests.class, data,
                (all, dto) -> {
                    DTOFor512BitTests expected = all.get(dto.getRowId());
                    Assert.assertEquals(dto.getInt512(), expected.getInt512());
                    Assert.assertEquals(dto.getUint512(), expected.getUint512());
                    Assert.assertEquals(dto.getDecimal512(), expected.getDecimal512().setScale(20));
                    Assert.assertEquals(dto.getDecimal100(), expected.getDecimal100().setScale(10));
                    Assert.assertEquals(dto.getInt512Nullable(), expected.getInt512Nullable());
                    Assert.assertEquals(dto.getTail(), expected.getTail());
                });

        List<GenericRecord> rows = client.queryAll("SELECT toString(int512), toString(uint512), "
                + "toString(decimal512), toString(decimal100), toString(int512Nullable), tail FROM " + table
                + " ORDER BY rowId");
        Assert.assertEquals(rows.size(), data.size());
        for (int i = 0; i < data.size(); i++) {
            DTOFor512BitTests expected = data.get(i);
            GenericRecord row = rows.get(i);
            Assert.assertEquals(row.getString(1), expected.getInt512().toString());
            Assert.assertEquals(row.getString(2), expected.getUint512().toString());
            Assert.assertEquals(row.getString(3), expected.getDecimal512().stripTrailingZeros().toPlainString());
            Assert.assertEquals(row.getString(4), expected.getDecimal100().stripTrailingZeros().toPlainString());
            Assert.assertEquals(row.getString(5),
                    expected.getInt512Nullable() == null ? null : expected.getInt512Nullable().toString());
            Assert.assertEquals(row.getInteger(6), expected.getTail());
        }
    }

    @Test(groups = {"integration"})
    public void test512BitTypesReadAccessors() throws Exception {
        if (isVersionMatch(WIDE_512_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("Int512, UInt512 and Decimal512 require ClickHouse 26.12+");
        }

        try (QueryResponse response = client.query("SELECT toInt512('" + INT512_MIN + "') AS i, "
                + "toUInt512('" + UINT512_MAX + "') AS u, toDecimal512('-2.5', 1) AS d, "
                + "CAST('-123.45' AS Decimal(77, 2)) AS d77, toInt512(-42) AS small, 7::Int32 AS tail").get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());
            Assert.assertEquals(reader.getSchema().getColumnByName("d").getDataType(), ClickHouseDataType.Decimal);
            Assert.assertEquals(reader.getSchema().getColumnByName("d").getPrecision(), 153);
            Assert.assertEquals(reader.getBigInteger("i"), INT512_MIN);
            Assert.assertEquals(reader.getBigInteger("u"), UINT512_MAX);
            Assert.assertEquals(reader.getString("u"), UINT512_MAX.toString());
            Assert.assertEquals(reader.getBigDecimal("d"), new BigDecimal("-2.5"));
            Assert.assertEquals(reader.getDouble("d"), -2.5d);
            Assert.assertEquals(reader.getBigDecimal("d77"), new BigDecimal("-123.45"));
            Assert.assertEquals(reader.getLong("small"), -42L);
            Assert.assertEquals(reader.getInteger("small"), -42);
            Assert.assertEquals(reader.getInteger("tail"), 7);
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOFor512BitContainerTests {
        private int rowId;
        private Object int512Variant;
        private Object uint512Variant;
        private Object decimal512Variant;
        private List<BigInteger> int512Array;
        private List<Object> wideTuple;
        private int tail;

        public static String tblCreateSQL(String table) {
            return tableDefinition(table, "rowId Int32", "int512Variant Variant(String, Int512)",
                    "uint512Variant Variant(String, UInt512)", "decimal512Variant Variant(String, Decimal512(4))",
                    "int512Array Array(Nullable(Int512))", "wideTuple Tuple(Int32, UInt512, Decimal(100, 4))",
                    "tail Int32");
        }
    }

    @Test(groups = {"integration"})
    public void test512BitTypesInContainers() throws Exception {
        if (isVersionMatch(WIDE_512_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("Int512, UInt512 and Decimal512 require ClickHouse 26.12+");
        }

        final String table = "test_512_bit_containers";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(DTOFor512BitContainerTests.tblCreateSQL(table),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1")).get();
        waitForTableOnAllReplicas(client, table);
        client.register(DTOFor512BitContainerTests.class, client.getTableSchema(table));

        BigDecimal decimal = new BigDecimal("-12345678901234567890.1234");
        client.insert(table, Arrays.asList(
                new DTOFor512BitContainerTests(0, INT512_MIN, UINT512_MAX, decimal,
                        Arrays.asList(INT512_MAX, null, INT512_MIN), Arrays.asList(-1, UINT512_MAX, decimal), 7),
                new DTOFor512BitContainerTests(1, "a", "b", "c", Collections.emptyList(),
                        Arrays.asList(0, BigInteger.ZERO, BigDecimal.ZERO), 8))).get().close();

        List<GenericRecord> rows = client.queryAll("SELECT variantType(int512Variant), toString(int512Variant), "
                + "variantType(uint512Variant), toString(uint512Variant), variantType(decimal512Variant), "
                + "toString(decimal512Variant), toString(int512Array), toString(wideTuple), tail FROM " + table
                + " ORDER BY rowId");
        Assert.assertEquals(rows.size(), 2);
        String[] expected0 = {"Int512", INT512_MIN.toString(), "UInt512", UINT512_MAX.toString(), "Decimal(153, 4)",
                decimal.toPlainString(), "[" + INT512_MAX + ",NULL," + INT512_MIN + "]",
                "(-1," + UINT512_MAX + "," + decimal.toPlainString() + ")", "7"};
        String[] expected1 = {"String", "a", "String", "b", "String", "c", "[]", "(0,0,0)", "8"};
        for (int i = 0; i < expected0.length; i++) {
            Assert.assertEquals(rows.get(0).getString(i + 1), expected0[i]);
            Assert.assertEquals(rows.get(1).getString(i + 1), expected1[i]);
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        GenericRecord record = records.get(0);
        Assert.assertEquals(record.getObject("int512Variant"), INT512_MIN);
        Assert.assertEquals(record.getObject("uint512Variant"), UINT512_MAX);
        Assert.assertEquals(record.getObject("decimal512Variant"), decimal);
        Assert.assertEquals(record.getList("int512Array"), Arrays.asList(INT512_MAX, null, INT512_MIN));
        Assert.assertEquals(record.getTuple("wideTuple"), new Object[]{-1, UINT512_MAX, decimal});
        Assert.assertEquals(record.getInteger("tail"), 7);
        record = records.get(1);
        Assert.assertEquals(record.getObject("int512Variant"), "a");
        Assert.assertEquals(record.getObject("uint512Variant"), "b");
        Assert.assertEquals(record.getObject("decimal512Variant"), "c");
        Assert.assertEquals(record.getList("int512Array"), Collections.emptyList());
        Assert.assertEquals(record.getTuple("wideTuple"), new Object[]{0, BigInteger.ZERO, BigDecimal.ZERO.setScale(4)});
        Assert.assertEquals(record.getInteger("tail"), 8);
    }

    @DataProvider(name = "dynamic512BitValues")
    public Object[][] dynamic512BitValues() {
        return new Object[][]{
                {"toInt512('" + INT512_MIN + "')", INT512_MIN},
                {"toInt512('" + INT512_MAX + "')", INT512_MAX},
                {"toUInt512('" + UINT512_MAX + "')", UINT512_MAX},
                {"toDecimal512('-1.5', 140)", new BigDecimal("-1.5").setScale(140)},
                {"toDecimal512('" + BigInteger.TEN.pow(150) + "', 2)",
                        new BigDecimal(BigInteger.TEN.pow(150)).setScale(2)},
                {"CAST('-98765.4321' AS Decimal(100, 4))", new BigDecimal("-98765.4321")},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "dynamic512BitValues")
    public void test512BitTypesInDynamic(String expression, Object expected) throws Exception {
        if (isVersionMatch(WIDE_512_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("Int512, UInt512 and Decimal512 require ClickHouse 26.12+");
        }

        List<GenericRecord> records = client.queryAll("SELECT CAST(" + expression + " AS Dynamic) AS v, "
                + "CAST([" + expression + "] AS Dynamic) AS a, 42::Int32 AS num");
        Assert.assertEquals(records.get(0).getObject("v"), expected);
        Assert.assertEquals(records.get(0).getObjectArray("a"), new Object[]{expected});
        Assert.assertEquals(records.get(0).getInteger("num"), 42);
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForBinaryStringTests {
        private int rowId;

        // Mapped to a ClickHouse String column but holds raw (non-UTF-8) bytes.
        private byte[] binaryString;

        // Mapped to a ClickHouse FixedString(N) column, also holding raw bytes.
        private byte[] fixedBinary;

        public static String tblCreateSQL(String table, int fixedLength) {
            return tableDefinition(table, "rowId Int32", "binaryString String",
                    "fixedBinary FixedString(" + fixedLength + ")");
        }
    }

    /**
     * Verifies that raw, non-UTF-8 binary content survives a round-trip through {@code String} and
     * {@code FixedString} columns when binary string support is enabled. The check covers both the
     * binary format reader ({@link ClickHouseBinaryFormatReader#getByteArray}) and the POJO mapping
     * path (a {@code byte[]} field bound to a string-backed column).
     */
    @Test(groups = {"integration"})
    public void testBinaryStringRoundTrip() throws Exception {
        final String table = "test_binary_string_round_trip";
        final int fixedLength = 16;

        // A blob with every possible byte value guarantees invalid UTF-8 sequences (e.g. lone 0x80).
        final byte[] binaryBlob = new byte[256];
        for (int i = 0; i < binaryBlob.length; i++) {
            binaryBlob[i] = (byte) i;
        }
        final byte[] fixedBlob = new byte[fixedLength];
        for (int i = 0; i < fixedLength; i++) {
            fixedBlob[i] = (byte) (0xFF - i);
        }

        final DTOForBinaryStringTests sample = new DTOForBinaryStringTests(1, binaryBlob, fixedBlob);

        try (Client binClient = newClient().binaryStringSupport(true).build()) {
            binClient.execute("DROP TABLE IF EXISTS " + table).get();
            binClient.execute(DTOForBinaryStringTests.tblCreateSQL(table, fixedLength)).get();
            waitForTableOnAllReplicas(binClient, table);

            final TableSchema tableSchema = binClient.getTableSchema(table);
            binClient.register(DTOForBinaryStringTests.class, tableSchema);
            binClient.insert(table, Collections.singletonList(sample)).get().close();

            // Reader path: getByteArray must return the original raw bytes.
            try (QueryResponse response = binClient.query("SELECT * FROM " + table).get()) {
                ClickHouseBinaryFormatReader reader = binClient.newBinaryFormatReader(response);
                Assert.assertNotNull(reader.next());
                Assert.assertEquals(reader.getByteArray("binaryString"), binaryBlob);
                Assert.assertEquals(reader.getByteArray("fixedBinary"), fixedBlob);
            }

            // POJO path: a byte[] field bound to a string-backed column must receive the raw bytes.
            List<DTOForBinaryStringTests> pojos =
                    binClient.queryAll("SELECT * FROM " + table + " ORDER BY rowId",
                            DTOForBinaryStringTests.class, tableSchema);
            Assert.assertEquals(pojos.size(), 1);
            Assert.assertEquals(pojos.get(0).getBinaryString(), binaryBlob);
            Assert.assertEquals(pojos.get(0).getFixedBinary(), fixedBlob);
        }

        // Negative control: without binary string support the String column is decoded as UTF-8,
        // which is lossy for this blob, so the round-tripped bytes must NOT match the original.
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());
            Assert.assertFalse(Arrays.equals(reader.getByteArray("binaryString"), binaryBlob),
                    "Expected lossy UTF-8 decoding without binary string support");
        }

        client.execute("DROP TABLE IF EXISTS " + table).get();
    }

    @Test(groups = {"integration"})
    public void testVariantWithSimpleDataTypes() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_variant_primitives";
        final DataTypesTestingPOJO sample = new DataTypesTestingPOJO();

        dataTypesLoop:
        for (ClickHouseDataType dataType : ClickHouseDataType.values()) {
            client.execute("DROP TABLE IF EXISTS " + table).get();
            StringBuilder b = new StringBuilder(" CREATE TABLE ");
            b.append(table).append(" ( rowId Int64, field Variant(String, ").append(dataType.name());

            switch (dataType) {
                case BFloat16:
                case QBit:
                case Geometry:
                    // TODO: add support
                    continue dataTypesLoop;
                    // skipped
                case String:
                case FixedString:
                case Nothing:
                case Variant:
                case JSON:
                case Object:
                case Dynamic:
                    // no tests or tested in other tests
                case Decimal:
                case Decimal32:
                case Decimal64:
                case Decimal128:
                case Decimal256:
                case Array:
                case Map:
                case Nested:
                case Tuple:
                case SimpleAggregateFunction:
                case AggregateFunction:
                case Enum8:
                case Enum16:
                case Enum:
                case Nullable: // virtual type
                case LowCardinality: // virtual type
                case LineString: // same as Ring
                case MultiPoint: // same as Ring
                case MultiLineString: // same as MultiPolygon
                case Time:
                case Time64:
                case Int512:
                case UInt512:
                case Decimal512:
                    // tested separately
                    continue dataTypesLoop;

            }
            b.append(")) ORDER BY ()");

            client.execute(b.toString(),
                    (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1"));
            waitForTableOnAllReplicas(client, table);
            client.register(DTOForVariantPrimitivesTests.class, client.getTableSchema(table));

            Object value = null;
            for (Method m : sample.getClass().getDeclaredMethods()) {
                if (m.getName().equalsIgnoreCase("get" + dataType.name())) {
                    value = m.invoke(sample);
                    break;
                }
            }
            Assert.assertNotNull(value);

            List<DTOForVariantPrimitivesTests> data = new ArrayList<>();
            data.add(new DTOForVariantPrimitivesTests(0, value));
            client.insert(table, data).get().close();

            List<GenericRecord> rows = client.queryAll("SELECT * FROM " + table);
            for (GenericRecord row : rows) {
                String strValue = row.getString("field");
                switch (dataType) {
                    case Date:
                    case Date32:
                        strValue = row.getLocalDate("field").toString();
                        break;
                    case DateTime64:
                    case DateTime:
                    case DateTime32:
                        strValue = row.getLocalDateTime("field").truncatedTo(ChronoUnit.SECONDS).toString();
                        value = ((LocalDateTime) value).truncatedTo(ChronoUnit.SECONDS).toString();
                        break;
                    case Point:
                        strValue = row.getGeoPoint("field").toString();
                        break;
                    case Ring:
                        strValue = row.getGeoRing("field").toString();
                        break;
                    case Polygon:
                        strValue = row.getGeoPolygon("field").toString();
                        break;
                    case MultiPolygon:
                        strValue = row.getGeoMultiPolygon("field").toString();
                        break;
                    case IntervalMicrosecond:
                    case IntervalMillisecond:
                    case IntervalSecond:
                    case IntervalMinute:
                    case IntervalHour:
                        strValue = String.valueOf(row.getTemporalAmount("field"));
                        break;
                    case IntervalDay:
                    case IntervalWeek:
                    case IntervalMonth:
                    case IntervalQuarter:
                    case IntervalYear:
                        Period period = (Period) value;
                        long days = (period).getDays() + Math.round((period.toTotalMonths() * 30));
                        value = Period.ofDays((int) days);
                        period = (Period) row.getTemporalAmount("field");
                        days = (period).getDays() + Math.round((period.toTotalMonths() * 30));
                        strValue = Period.ofDays((int) days).toString();
                        break;

                }
                if (value.getClass().isPrimitive()) {
                    Assert.assertEquals(strValue, String.valueOf(value));
                } else {
                    Assert.assertEquals(strValue, String.valueOf(value));
                }
            }
        }
    }

    @Data
    @AllArgsConstructor
    public static class DTOForVariantPrimitivesTests {
        private int rowId;
        private Object field;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForVariantNullPojoTests {
        private int rowId;
        private Object value;
    }

    @Test(groups = {"integration"})
    public void testVariantWithDecimals() throws Exception {
        testVariantWith("decimals", new String[]{"field Variant(String, Decimal(4, 4))"},
                new Object[]{
                        "10.2",
                        10.2d, // TODO: when f it gives 10.199
                },
                new String[]{
                        "10.2",
                        "10.2000",
                });
        testVariantWith("decimal32", new String[]{"field Variant(String, Decimal32(4))"},
                new Object[]{
                        "10.202",
                        10.1233d,
                },
                new String[]{
                        "10.202",
                        "10.1233",
                });
    }

    @Test(groups = {"integration"})
    public void testVariantNullLiteral() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        List<GenericRecord> records = client.queryAll(
                "SELECT NULL::Variant(Int32, String) AS val",
                new QuerySettings().serverSetting("allow_experimental_variant_type", "1"));

        Assert.assertEquals(records.size(), 1);
        Assert.assertNull(records.get(0).getObject("val"));
    }

    @Test(groups = {"integration"})
    public void testVariantNullLiteralWithPojo() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_variant_null_literal_pojo";
        CommandSettings createTableSettings = (CommandSettings) new CommandSettings()
                .serverSetting("allow_experimental_variant_type", "1");
        QuerySettings querySettings = new QuerySettings().serverSetting("allow_experimental_variant_type", "1");

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table,
                "rowId Int32",
                "value Variant(Int32, String)"), createTableSettings).get();
        waitForTableOnAllReplicas(client, table);

        try (QueryResponse ignored = client.query(
                "INSERT INTO " + table
                        + " SELECT 1 AS rowId, NULL::Variant(Int32, String) AS value"
                        + " UNION ALL SELECT 2, 42::Variant(Int32, String)"
                        + " UNION ALL SELECT 3, 'hello'::Variant(Int32, String)",
                querySettings).get()) {
        }

        TableSchema tableSchema = client.getTableSchema(table);
        client.register(DTOForVariantNullPojoTests.class, tableSchema);

        List<DTOForVariantNullPojoTests> items =
                client.queryAll("SELECT * FROM " + table + " ORDER BY rowId", DTOForVariantNullPojoTests.class, tableSchema);

        Assert.assertEquals(items, Arrays.asList(
                new DTOForVariantNullPojoTests(1, null),
                new DTOForVariantNullPojoTests(2, 42),
                new DTOForVariantNullPojoTests(3, "hello")));
    }

    @Test(groups = {"integration"})
    public void testGetBigDecimalDoesNotTruncateLargeIntegers() throws Exception {
        BigDecimal expectedInt64 = BigDecimal.valueOf(Long.MAX_VALUE);
        BigDecimal expectedUInt64 = new BigDecimal("18446744073709551615");

        String sql = "SELECT toInt64(" + Long.MAX_VALUE + ") AS i64, "
                + "toUInt64('" + expectedUInt64.toPlainString() + "') AS u64";

        try (QueryResponse response = client.query(sql).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);

            Assert.assertNotNull(reader.next());
            Assert.assertEquals(reader.getBigDecimal("i64"), expectedInt64);
            Assert.assertEquals(reader.getBigDecimal("u64"), expectedUInt64);
            Assert.assertFalse(reader.hasNext());
        }
    }

    @Test(groups = {"integration"})
    public void testDecimalColumnWithFractionalFloatValues() throws Exception {
        final String table = "test_decimal_fractional_floats";
        float[] values = new float[]{
                0.0001f,   // mantissa 1
                0.0127f,   // mantissa 127
                0.0128f,   // mantissa 128
                0.0255f,   // mantissa 255
                0.0256f,   // mantissa 256
                6.5535f,   // mantissa 65535
                6.5536f,   // mantissa 65536
                838.8607f, // mantissa 8388607
                838.8608f  // mantissa 8388608
        };
        String[] expected = new String[]{
                "0.0001",
                "0.0127",
                "0.0128",
                "0.0255",
                "0.0256",
                "6.5535",
                "6.5536",
                "838.8607",
                "838.8608"
        };

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int32", "field Decimal32(4)")).get();
        waitForTableOnAllReplicas(client, table);

        TableSchema tableSchema = client.getTableSchema(table);
        client.register(DTOForDynamicPrimitivesTests.class, tableSchema);

        List<DTOForDynamicPrimitivesTests> data = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            data.add(new DTOForDynamicPrimitivesTests(i, values[i]));
        }
        client.insert(table, data).get().close();

        List<GenericRecord> rows = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(rows.size(), expected.length);

        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals(rows.get(i).getString("field"), expected[i]);
            Assert.assertEquals(rows.get(i).getBigDecimal("field"), new BigDecimal(expected[i]));
        }
    }

    @Test(groups = {"integration"})
    public void testVariantWithArrays() throws Exception {
        testVariantWith("arrays", new String[]{"field Variant(String, Array(String))"},
                new Object[]{
                        "a,b",
                        new String[]{"a", "b"},
                        Arrays.asList("c", "d")
                },
                new String[]{
                        "a,b",
                        "[a, b]",
                        "[c, d]"
                });
        testVariantWith("arrays", new String[]{"field Variant(Array(String), Array(Int32))"},
                new Object[]{
                        new int[]{1, 2},
                        new String[]{"a", "b"},
                        Arrays.asList("c", "d")
                },
                new String[]{
                        "[1, 2]",
                        "[a, b]",
                        "[c, d]",
                });

        testVariantWith("arrays", new String[]{"field Variant(Array(Array(String)), Array(Array(Int32)))"},
                new Object[]{
                        new int[][]{ new int[] {1, 2}, new int[] { 3, 4}},
                        new String[][]{new String[]{"a", "b"}, new String[]{"c", "d"}},
                        Arrays.asList(Arrays.asList("e", "f"), Arrays.asList("j", "h"))
                },
                new String[]{
                        "[[1, 2], [3, 4]]",
                        "[[a, b], [c, d]]",
                        "[[e, f], [j, h]]",
                });

        testVariantWith("arrays", new String[]{"field Array(Variant(String, Int32))"},
                new Object[]{
                        new Object[]{1, 2},
                        new Object[]{"a", 3},
                        new Object[]{3, "d"}
                },
                new String[]{
                        "[1, 2]",
                        "[a, 3]",
                        "[3, d]",
                });
    }

    @Test(groups = {"integration"})
    public void testVariantWithMaps() throws Exception {
        Map<String, Byte> map1 = new HashMap<>();
        map1.put("key1", (byte) 1);
        map1.put("key2", (byte) 2);
        map1.put("key3", (byte) 3);

        testVariantWith("maps", new String[]{"field Variant(Map(String, String), Map(String, Int128))"},
                new Object[]{
                        map1
                },
                new String[]{
                        "{key1=1, key2=2, key3=3}",
                });


        Map<Integer, String> map2 = new HashMap<>();
        map2.put(1, "a");
        map2.put(2, "b");

        Map<String, String> map3 = new HashMap<>();
        map3.put("1", "a");
        map3.put("2", "b");

        testVariantWith("maps", new String[]{"field Variant(Map(Int32, String), Map(String, String))"},
                new Object[]{
                        map2,
                        map3
                },
                new String[]{
                        "{1=a, 2=b}",
                        "{1=a, 2=b}",
                });
    }

    @Test(groups = {"integration"})
    public void testVariantWithEnums() throws Exception {
        testVariantWith("enums", new String[]{"field Variant(Bool, Enum('stopped' = 1, 'running' = 2))"},
                new Object[]{
                        "stopped",
                        1,
                        "running",
                        2,
                        true,
                        false
                },
                new String[]{
                        "stopped",
                        "stopped",
                        "running",
                        "running",
                        "true",
                        "false"
                });
    }

    @DataProvider(name = "variantWithEnumSchemas")
    public Object[][] variantWithEnumSchemas() {
        return new Object[][]{
                {"Variant(Bool, Enum('a' = 1, 'b' = 1000))", true},
                {"Variant(Bool, Enum('a' = 1, 'b' = 1000))", false},
                {"Variant(Bool, ENUM('a' = 1, 'b' = 1000))", true},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "variantWithEnumSchemas")
    public void testVariantWithEnum16(String variantType, boolean schemaFromTypeName) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        String enumType = "Enum16('a' = 1, 'b' = 1000)";
        String sql = "SELECT arrayJoin([CAST(CAST('b', " + SQLUtils.enquoteLiteral(enumType) + "), " + SQLUtils.enquoteLiteral(variantType) + "), "
                + "CAST(CAST('a', " + SQLUtils.enquoteLiteral(enumType) + "), " + SQLUtils.enquoteLiteral(variantType) + "), "
                + "CAST(true, " + SQLUtils.enquoteLiteral(variantType) + ")]) AS v, 42::Int32 AS num";
        QuerySettings settings = new QuerySettings().serverSetting("allow_experimental_variant_type", "1");
        TableSchema schema = null;
        if (schemaFromTypeName) {
            settings.setFormat(ClickHouseFormat.RowBinary);
            schema = new TableSchema(Arrays.asList(ClickHouseColumn.of("v", variantType), ClickHouseColumn.of("num", "Int32")));
        }

        try (QueryResponse response = client.query(sql, settings).get()) {
            ClickHouseBinaryFormatReader reader = schema == null ? client.newBinaryFormatReader(response)
                    : client.newBinaryFormatReader(response, schema);
            Object[][] expected = {{"b", 1000}, {"a", 1}};
            for (Object[] e : expected) {
                Assert.assertNotNull(reader.next());
                BinaryStreamReader.EnumValue enumValue = reader.readValue("v");
                Assert.assertEquals(enumValue.getName(), e[0]);
                Assert.assertEquals(enumValue.intValue(), e[1]);
                Assert.assertEquals(enumValue.getDataType(), ClickHouseDataType.Enum16);
                Assert.assertEquals(reader.getInteger("num"), 42);
            }
            Assert.assertNotNull(reader.next());
            Assert.assertEquals(reader.readValue("v"), Boolean.TRUE);
            Assert.assertEquals(reader.getInteger("num"), 42);
            Assert.assertNull(reader.next());
        }
    }

    @Test(groups = {"integration"}, enabled = false)
    public void testVariantWithTuple() throws Exception {
        // TODO: same as array
        testVariantWith("arrays", new String[]{"field Variant(String, Tuple(Int32, Float32))"},
                new Object[]{
                        "10,0.34",
                        new Object[]{10, 0.34f}
                },
                new String[]{
                        "10,0.34",
                        "(10,0.34)",
                });
    }

    @Test(groups = {"integration"})
    public void testVariantWithTime64Types() throws Exception {
        if (isVersionMatch("(,25.5]")) {
            return; // time64 was introduced in 25.6
        }

        LocalDateTime epochZero = LocalDateTime.ofEpochSecond(0, 0, ZoneOffset.UTC);

        testVariantWith("Time", new String[]{"field Variant(Time, String)"},
                new Object[]{
                        "30:33:30",
                        TimeUnit.HOURS.toSeconds(100) + TimeUnit.MINUTES.toSeconds(10) + 30
                },
                new String[]{
                        "30:33:30",
                        epochZero.plusHours(100).plusMinutes(10).plusSeconds(30).toString()
                });

        testVariantWith("Time64", new String[]{"field Variant(Time64(0), String)"},
                new Object[]{
                        "30:33:30",
                        TimeUnit.HOURS.toSeconds(100) + TimeUnit.MINUTES.toSeconds(10) + 30
                },
                new String[]{
                        "30:33:30",
                        epochZero.plusHours(100).plusMinutes(10).plusSeconds(30).toString()
                });

        testVariantWith("Time64", new String[]{"field Variant(Time64, String)"},
                new Object[]{
                        "30:33:30",
                        TimeUnit.HOURS.toMillis(100) + TimeUnit.MINUTES.toMillis(10) + TimeUnit.SECONDS.toMillis(30)
                },
                new String[]{
                        "30:33:30",
                        epochZero.plusHours(100).plusMinutes(10).plusSeconds(30).toString()
                });
    }

    @Test(groups = {"integration"})
    public void testDynamicWithPrimitives() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_dynamic_primitives";
        final DataTypesTestingPOJO sample = new DataTypesTestingPOJO();

        client.execute("DROP TABLE IF EXISTS " + table).get();
        String createTableStatement = " CREATE TABLE " + table + "( rowId Int64, field Dynamic ) " +
                "ORDER BY ()";

        client.execute(createTableStatement, (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1"));
        waitForTableOnAllReplicas(client, table);
        client.register(DTOForDynamicPrimitivesTests.class, client.getTableSchema(table));

        int rowId = 0;
        for (ClickHouseDataType dataType : ClickHouseDataType.values()) {
            switch (dataType) {
                case BFloat16:
                case QBit:
                case Geometry:
                    // TODO: add support
                    continue;
                case Array:
                case Map:
                case AggregateFunction:
                case SimpleAggregateFunction:
                    // tested separately
                    continue;
                case Dynamic:
                case Nothing: // array tests
                case Object: // deprecated
                case JSON:
                case Nested:
                case Tuple:
                case Variant:
                case Decimal: // virtual type
                case Nullable: // virtual type
                case LowCardinality: // virtual type
                case Enum: // virtual type
                case LineString: // same as Ring
                case MultiPoint: // same as Ring
                case MultiLineString: // same as MultiPolygon
                case Time:
                case Time64:
                case Int512:
                case UInt512:
                case Decimal512:
                    // no tests or tested in other tests
                    continue;
                default:
            }

            Object value = null;
            if (dataType == ClickHouseDataType.Enum8) {
                value = sample.getSmallEnum();
            } else if (dataType == ClickHouseDataType.Enum16) {
                value = sample.getLargeEnum();
            } else {
                for (Method m : sample.getClass().getDeclaredMethods()) {
                    if (m.getName().equalsIgnoreCase("get" + dataType.name())) {
                        value = m.invoke(sample);
                        break;
                    }
                }
            }

            Assert.assertNotNull(value, "Value for " + dataType.name() + " should not be null.");

            List<DTOForDynamicPrimitivesTests> data = new ArrayList<>();
            data.add(new DTOForDynamicPrimitivesTests(rowId++, value));
            client.insert(table, data).get().close();
            List<GenericRecord> rows = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId DESC  ");
            GenericRecord row = rows.get(0);
                String strValue = row.getString("field");
                switch (dataType) {
                    case Date:
                    case Date32:
                        strValue = row.getLocalDate("field").toString();
                        break;
                    case DateTime64:
                    case DateTime:
                    case DateTime32:
                        strValue = row.getLocalDateTime("field").truncatedTo(ChronoUnit.SECONDS).toString();
                        value = ((LocalDateTime) value).truncatedTo(ChronoUnit.SECONDS).toString();
                        break;
                    case Point:
                        strValue = row.getGeoPoint("field").toString();
                        break;
                    case Ring:
                        strValue = row.getGeoRing("field").toString();
                        break;
                    case Polygon:
                        strValue = row.getGeoPolygon("field").toString();
                        break;
                    case MultiPolygon:
                        strValue = row.getGeoMultiPolygon("field").toString();
                        break;
                    case Decimal32:
                    case Decimal64:
                    case Decimal128:
                    case Decimal256:
                        BigDecimal tmpDec = row.getBigDecimal("field").stripTrailingZeros();
                        if (tmpDec.divide((BigDecimal)value, RoundingMode.UNNECESSARY).equals(BigDecimal.ONE)) {
                            continue;
                        }
                        strValue = tmpDec.toPlainString();
                        break;
                    case IntervalMicrosecond:
                    case IntervalMillisecond:
                    case IntervalSecond:
                    case IntervalMinute:
                    case IntervalHour:
                        strValue = String.valueOf(row.getTemporalAmount("field"));
                        break;
                    case IntervalDay:
                    case IntervalWeek:
                    case IntervalMonth:
                    case IntervalQuarter:
                    case IntervalYear:
                        strValue = String.valueOf(row.getTemporalAmount("field"));
                        Period period = (Period) value;
                        long days = (period).getDays() + Math.round((period.toTotalMonths() / 12d) * 360);
                        value = Period.ofDays((int) days);
                        break;
                }
                if (value.getClass().isPrimitive()) {
                    Assert.assertEquals(strValue, String.valueOf(value));
                } else {
                    Assert.assertEquals(strValue, String.valueOf(value));
                }
        }
    }

    @DataProvider(name = "dynamicDecimalValues")
    public Object[][] dynamicDecimalValues() {
        return new Object[][]{
                // Low-precision values whose scale exceeds the inferred width's maximum scale:
                // previously silently truncated on write.
                {new BigDecimal("0.0123456789")},            // scale 10 > Decimal32 max scale 9
                {new BigDecimal("0.00012345678901234567")},  // scale 20 > Decimal64 max scale 18
                {new BigDecimal("0.12345678901234567890123456789012345678901")}, // scale 41 -> Decimal256
                // Values carrying an integer part: previously overflowed on insert because the
                // scale was forced to the full width precision, leaving no room for integer digits.
                {new BigDecimal("19.99")},
                {new BigDecimal("-19.99")},
                {new BigDecimal("1000")},
                {new BigDecimal("1E3")},                     // negative scale (-3)
                {new BigDecimal("123456789.123456789")},
                {new BigDecimal("12345678901234567890.12345678901234567890")}, // 20 int + 20 frac -> Decimal256
                {new BigDecimal("0")},
                // A numerically-zero value whose scale exceeds any width: it fits (zero rounds to zero
                // with no loss) and must round-trip rather than being rejected on insert.
                {new BigDecimal("0E-77")},                   // zero, scale 77 > Decimal256 max scale
        };
    }

    @Test(groups = {"integration"}, dataProvider = "dynamicDecimalValues")
    public void testDynamicColumnPreservesBigDecimalValue(BigDecimal value) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        final String table = "test_dynamic_decimal_roundtrip";
        final int tail = 987654321;
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int32", "field Dynamic", "tail Int32"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1")).get();
        waitForTableOnAllReplicas(client, table);
        client.register(DTOForDynamicDecimalTests.class, client.getTableSchema(table));

        client.insert(table, Collections.singletonList(new DTOForDynamicDecimalTests(1, value, tail))).get().close();

        List<GenericRecord> rows = client.queryAll("SELECT field, tail FROM " + table);
        Assert.assertEquals(rows.size(), 1);
        GenericRecord row = rows.get(0);
        Assert.assertEquals(row.getBigDecimal("field").compareTo(value), 0,
                "Dynamic Decimal round-trip must not lose data for " + value.toPlainString());
        // The trailing fixed-width column stays intact only if the Decimal width written matches the
        // type tag; a wrong width would shift the following bytes and corrupt it.
        Assert.assertEquals(row.getInteger("tail"), tail);
    }

    @Test(groups = {"integration"})
    public void testDynamicColumnFractionalDecimalRepresentationUnchanged() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        final String table = "test_dynamic_decimal_unchanged";
        final int tail = 123456789;
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int32", "field Dynamic", "tail Int32"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1")).get();
        waitForTableOnAllReplicas(client, table);
        client.register(DTOForDynamicDecimalTests.class, client.getTableSchema(table));

        // A sub-integer value (no integer part) whose scale fits the smallest width was already
        // stored correctly, as Decimal32 with the scale padded to the width maximum. The fix must
        // leave this representation byte-for-byte unchanged.
        client.insert(table, Collections.singletonList(new DTOForDynamicDecimalTests(1, new BigDecimal("0.5"), tail))).get().close();

        GenericRecord row = client.queryAll("SELECT field, tail FROM " + table).get(0);
        BigDecimal readBack = row.getBigDecimal("field");
        Assert.assertEquals(readBack, new BigDecimal("0.500000000"));
        Assert.assertEquals(readBack.scale(), 9);
        Assert.assertEquals(row.getInteger("tail"), tail);
    }

    @Test(groups = {"integration"})
    public void testDynamicWithArrays() throws Exception {
        testDynamicWith("arrays",
                new Object[]{
                        "a,b",
                        new String[]{"a", null, "b"},
                        Arrays.asList("c", "d"),
                        new Integer[]{1, null, 2, null, 3}

                },
                new String[]{
                        "a,b",
                        "[a, NULL, b]",
                        "[c, d]",
                        "[1, NULL, 2, NULL, 3]"
                });
        testDynamicWith("arrays",
                new Object[]{
                        new int[]{1, 2},
                        new String[]{"a", "b"},
                        Arrays.asList("c", "d"),
                        Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3, 4)),
                        Arrays.asList(Arrays.asList(1, 2), Collections.emptyList()),
                        Arrays.asList(Arrays.asList(1, 2), null, Arrays.asList(3, 4))
                },
                new String[]{
                        "[1, 2]",
                        "[a, b]",
                        "[c, d]",
                        "[[1, 2], [3, 4]]",
                        "[[1, 2], []]",
                        "[[1, 2], [], [3, 4]]"
                });
    }

    @Test(groups = {"integration"})
    public void testDynamicWithMaps() throws Exception {
        Map<String, Byte> map1 = new HashMap<>();
        map1.put("key1", (byte) 1);
        map1.put("key2", (byte) 2);
        map1.put("key3", (byte) 3);

        testDynamicWith("maps",
                new Object[]{
                        map1
                },
                new String[]{
                        "{key1=1, key2=2, key3=3}",
                });


        Map<Integer, String> map2 = new HashMap<>();
        map2.put(1, "a");
        map2.put(2, "b");

        Map<String, String> map3 = new HashMap<>();
        map3.put("1", "a");
        map3.put("2", "b");

        testDynamicWith("maps",
                new Object[]{
                        map2,
                        map3
                },
                new String[]{
                        "{1=a, 2=b}",
                        "{1=a, 2=b}",
                });
    }

    @Test(groups = {"integration"})
    public void testDynamicWithTime64Types() throws Exception {
        if (isVersionMatch("(,25.5]")) {
            return; // time64 was introduced in 25.6
        }

        long _999_hours = TimeUnit.HOURS.toSeconds(999);
        testDynamicWith("Time",
                new Object[]{
                        _999_hours
                },
                new String[]{
                        String.valueOf(_999_hours),
                });

        Instant time64 = Instant.ofEpochSecond(TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59);
        long time64Value = time64.getEpochSecond() * 1_000_000_000 + time64.getNano();
        testDynamicWith("Time64",
                new Object[]{
                        time64Value
                },
                new String[]{
                        String.valueOf(time64Value)
                }
        );

        Instant maxTime64 = Instant.ofEpochSecond(TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59,
                123456789);
        testDynamicWith("Time64",
                new Object[]{
                        maxTime64,
                },
                new String[]{
                        LocalDateTime.ofInstant(maxTime64, ZoneId.of("UTC")).toString()
                });
    }

    @Test(groups = {"integration"})
    public void testDynamicWithNestedTypes() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        List<GenericRecord> records = client.queryAll("SELECT (1, 'row1', 0.1)::Tuple(rowId Int32, name String, value Float64)::Dynamic AS row, 10::Int32 AS num");

        Object[] tuple = (Object[]) records.get(0).getObject("row");
        Assert.assertEquals(tuple[0], 1);
        Assert.assertEquals(tuple[1], "row1");
        Assert.assertEquals(tuple[2], 0.1);
        Assert.assertEquals(records.get(0).getInteger("num"), 10);
    }

    @DataProvider(name = "dynamicParametrizedElementTypes")
    public Object[][] dynamicParametrizedElementTypes() {
        return new Object[][]{
                {"Decimal32(2)", "[1.25]", new String[]{"1.25"}},
                {"Decimal64(4)", "[1.25, -3.5]", new String[]{"1.2500", "-3.5000"}},
                {"Decimal(10, 2)", "[12345678.91]", new String[]{"12345678.91"}},
                {"Decimal128(6)", "[0.000001]", new String[]{"0.000001"}},
                {"Decimal256(20)", "[1.5]", new String[]{"1.50000000000000000000"}},
                {"Enum8('a' = 1, 'b' = 2)", "['b']", new String[]{"b"}},
                {"Enum8('a' = -1, 'b' = 2)", "['a']", new String[]{"a"}},
                {"Enum8('a,b' = 1, 'c\\'d' = 2)", "['a,b', 'c\\'d']", new String[]{"a,b", "c'd"}},
                {"Enum16('a' = 1000, 'b' = 2000)", "['b']", new String[]{"b"}},
                {"Enum16('a' = -1000, 'b' = 2000)", "['a']", new String[]{"a"}},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "dynamicParametrizedElementTypes")
    public void testDynamicWithParametrizedElementType(String elementType, String values, String[] expected) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        List<GenericRecord> records = client.queryAll("SELECT " + values + "::Array(" + elementType + ")::Dynamic AS v, 42::Int32 AS num");
        Object[] items = records.get(0).getObjectArray("v");
        Assert.assertEquals(items.length, expected.length);
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals(String.valueOf(items[i]), expected[i]);
        }
        Assert.assertEquals(records.get(0).getInteger("num"), 42);
    }

    @DataProvider(name = "dynamicEnumValues")
    public Object[][] dynamicEnumValues() {
        return new Object[][]{
                {"Enum('a' = 1, 'b' = 1000)", "b", 1000, ClickHouseDataType.Enum16},
                {"Enum('a' = 1, 'b' = 1000)", "a", 1, ClickHouseDataType.Enum16},
                {"Enum('a' = -129)", "a", -129, ClickHouseDataType.Enum16},
                {"Enum('a' = -128, 'b' = 127)", "b", 127, ClickHouseDataType.Enum8},
                {"Enum16('a' = 1)", "a", 1, ClickHouseDataType.Enum16},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "dynamicEnumValues")
    public void testDynamicWithEnum(String enumType, String name, int value, ClickHouseDataType expectedType) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        List<GenericRecord> records = client.queryAll("SELECT CAST(" + SQLUtils.enquoteLiteral(name) + ", "
                + SQLUtils.enquoteLiteral(enumType) + ")::Dynamic AS v, 42::Int32 AS num");
        BinaryStreamReader.EnumValue enumValue = (BinaryStreamReader.EnumValue) records.get(0).getObject("v");
        Assert.assertEquals(enumValue.getName(), name);
        Assert.assertEquals(enumValue.intValue(), value);
        Assert.assertEquals(enumValue.getDataType(), expectedType);
        Assert.assertEquals(records.get(0).getInteger("num"), 42);
    }

    @Test(groups = {"integration"})
    public void testDynamicWithEnum8WithMoreThan127Constants() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        StringBuilder enumType = new StringBuilder("Enum8(");
        for (int i = 0; i < 130; i++) {
            if (i > 0) {
                enumType.append(", ");
            }
            enumType.append('\'').append("c").append(i).append("' = ").append(i - 128);
        }
        enumType.append(')');

        List<GenericRecord> records = client.queryAll("SELECT ['c0', 'c129']::Array(" + enumType + ")::Dynamic AS v, 42::Int32 AS num");
        Object[] items = records.get(0).getObjectArray("v");
        Assert.assertEquals(items.length, 2);
        Assert.assertEquals(items[0].toString(), "c0");
        Assert.assertEquals(items[1].toString(), "c129");
        Assert.assertEquals(records.get(0).getInteger("num"), 42);
    }

    @Test(groups = {"integration"})
    public void testDynamicWithEnumConstantBody() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        final String table = "test_dynamic_enum_constant_body";
        final int tail = 987654321;
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int32", "field Dynamic", "tail Int32"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1")).get();
        client.register(DTOForDynamicDecimalTests.class, client.getTableSchema(table));

        client.insert(table, Arrays.asList(
                new DTOForDynamicDecimalTests(1, DataTypesTestingPOJO.EnumWithConstantBody.WITH_BODY, tail),
                new DTOForDynamicDecimalTests(2, DataTypesTestingPOJO.EnumWithConstantBody.PLAIN, tail))).get().close();

        List<GenericRecord> rows = client.queryAll(
                "SELECT rowId, field, tail, dynamicType(field) AS type FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(rows.size(), 2);
        String[] expectedNames = {"WITH_BODY", "PLAIN"};
        for (int i = 0; i < rows.size(); i++) {
            GenericRecord row = rows.get(i);
            Assert.assertEquals(row.getInteger("rowId"), i + 1);
            Assert.assertEquals(row.getString("field"), expectedNames[i]);
            Assert.assertEquals(row.getInteger("tail"), tail);
            Assert.assertEquals(row.getString("type"), "Enum8('PLAIN' = 0, 'WITH_BODY' = 1, 'LAST' = 2)");
        }
    }

    @Test(groups = {"integration"})
    public void testDynamicWithParametrizedTypesInsideMapAndTuple() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        List<GenericRecord> records = client.queryAll("SELECT " +
                "map('k', 1.25::Decimal64(4))::Map(String, Decimal64(4))::Dynamic AS m, " +
                "(1.25::Decimal64(4), 'b'::Enum8('a' = 1, 'b' = 2))::Tuple(d Decimal64(4), e Enum8('a' = 1, 'b' = 2))::Dynamic AS t, " +
                "42::Int32 AS num");
        GenericRecord row = records.get(0);
        Assert.assertEquals(String.valueOf(((Map<?, ?>) row.getObject("m")).get("k")), "1.2500");
        Object[] tuple = (Object[]) row.getObject("t");
        Assert.assertEquals(String.valueOf(tuple[0]), "1.2500");
        Assert.assertEquals(String.valueOf(tuple[1]), "b");
        Assert.assertEquals(row.getInteger("num"), 42);
    }

    @Test(groups = {"integration"})
    public void testDynamicWithVariantElement() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        // The variant elements are declared in an order that differs from the order the server encodes
        // them in, so a wrongly rebuilt variant maps a discriminator to the wrong element.
        List<GenericRecord> records = client.queryAll("SELECT [1, 'a']::Array(Variant(String, Int32))::Dynamic AS v, 42::Int32 AS num");
        Assert.assertEquals(records.get(0).getObjectArray("v"), new Object[]{1, "a"});
        Assert.assertEquals(records.get(0).getInteger("num"), 42);
    }

    @Test(groups = {"integration"})
    public void testDynamicWithNestedElement() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        List<GenericRecord> records = client.queryAll("SELECT [(1, 'x', 1.25), (2, 'y', -3.5)]" +
                "::Nested(a Int32, b String, c Decimal64(4))::Dynamic AS v, 42::Int32 AS num");
        Object[] items = records.get(0).getObjectArray("v");
        Assert.assertEquals(items.length, 2);
        Assert.assertEquals((Object[]) items[0], new Object[]{1, "x", new BigDecimal("1.2500")});
        Assert.assertEquals((Object[]) items[1], new Object[]{2, "y", new BigDecimal("-3.5000")});
        Assert.assertEquals(records.get(0).getInteger("num"), 42);
    }

    @Test(groups = {"integration"})
    public void testDynamicWithNestedTypesWithQuotedNames() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        List<GenericRecord> records = client.queryAll("SELECT (1, 'row1', 0.1)::Tuple(`row id` Int32, `name,alias` String, value Float64)::Dynamic AS row, 10::Int32 AS num");

        Object[] tuple = (Object[]) records.get(0).getObject("row");
        Assert.assertEquals(tuple[0], 1);
        Assert.assertEquals(tuple[1], "row1");
        Assert.assertEquals(tuple[2], 0.1);
        Assert.assertEquals(records.get(0).getInteger("num"), 10);
    }

    @Test(groups = {"integration"})
    public void testDynamicWithFixedString() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        List<GenericRecord> records = client.queryAll("SELECT 'row1'::FixedString(4)::Dynamic AS str, 10::Int32 AS num");
        Assert.assertEquals("row1", records.get(0).getString("str"));
        Assert.assertEquals(records.get(0).getInteger("num"), 10); // added to check if reading further is not affected
    }

    @Test(groups = {"integration"}, dataProvider = "testDynamicWithJSON_dp")
    public void testDynamicWithJSON(String type, String json, Object expected) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        List<GenericRecord> records = client.queryAll("SELECT '" + json + "'::" + type + "::Dynamic AS val");
        GenericRecord row = records.get(0);
        Object val = row.getObject("val");
        Assert.assertEquals(val, expected);
    }

    @DataProvider
    public Object[][] testDynamicWithJSON_dp() {
        Map<String, Object> map1 = new HashMap<>();
        map1.put("name", "row1");
        map1.put("value", 0.1);
        Map<String, Object> map2 = new HashMap<>();
        map2.put("name", "row1");
        map2.put("value", 0.1f);
        Map<String, Object> map3 = new HashMap<>();
        map3.put("a.b", "c");
        map3.put("a.d", "e");
        Map<String, Object> map4 = new HashMap<>();
        map4.put("a.d", "e");
        Map<String, Object> map5 = new HashMap<>();
        map5.put("a b", 1L);
        Map<String, Object> map6 = new HashMap<>();
        map6.put("a,b", 1L);
        Map<String, Object> map7 = new HashMap<>();
        map7.put("a b.c d", 1L);
        Map<String, Object> map8 = new HashMap<>();
        map8.put("a", 1L);
        Map<String, Object> map9 = new HashMap<>();
        map9.put("a`b", 1L);

        return new Object[][] {
                { "JSON(max_dynamic_paths=100, max_dynamic_types=100)", "{\"name\": \"row1\", \"value\": 0.1}", map1},
                { "JSON(value Float32)", "{\"name\": \"row1\", \"value\": 0.1}", map2},
                { "JSON", "{ \"a\" :  { \"b\" : \"c\", \"d\" : \"e\" } }", map3},
                { "JSON(SKIP a.b)", "{ \"a\" :  { \"b\" : \"c\", \"d\" : \"e\" } }", map4},
                { "JSON(SKIP REGEXP \'a\\.b\')", "{ \"a\" :  { \"b\" : \"c\", \"d\" : \"e\" } }", map4},
                { "JSON(`a b` Int64)", "{\"a b\": 1}", map5},
                { "JSON(`a,b` Int64)", "{\"a,b\": 1}", map6},
                { "JSON(`a b`.`c d` Int64)", "{\"a b\": {\"c d\": 1}}", map7},
                { "JSON(`a\\`b` Int64)", "{\"a`b\": 1}", map9},
                { "JSON(SKIP `b c`)", "{\"a\": 1, \"b c\": 2}", map8},
                { "JSON(SKIP REGEXP \'b c\')", "{\"a\": 1, \"b c\": 2}", map8},
                { "JSON(`a b` Int64, SKIP `c d`)", "{\"a b\": 1, \"c d\": 2}", map5},
        };
    }

    @Test(groups = {"integration"})
    public void testDynamicWithJSONWithArrays() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        String json = "{ \"array\": [ {\"a\": 100 }, {\"b\": \"name\"}]}";
        String type = "JSON(max_dynamic_paths=100, max_dynamic_types=100)";
        List<GenericRecord> records = client.queryAll("SELECT '" + json + "'::" + type + "::Dynamic AS val");
        GenericRecord row = records.get(0);
        HashMap<String, Object> val = (HashMap<String, Object>) row.getObject("val");
        BinaryStreamReader.ArrayValue array = (BinaryStreamReader.ArrayValue) val.get("array");
        List<HashMap<String, Object>> items = array.asList();

        Assert.assertEquals(items.size(), 2);
        Assert.assertEquals(items.get(0).get("a"), 100L);
        Assert.assertEquals(items.get(1).get("b"), "name");

    }

    @Test(groups = {"integration"})
    public void testDynamicWithVariant() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        List<GenericRecord> records = client.queryAll("select arrayJoin([1, 'a', 3]::Array(Variant(String, Int32)))::Dynamic as val");

        GenericRecord row = records.get(0);
        Object val = row.getObject("val");
        Assert.assertEquals(val, 1);

        row = records.get(1);
        val = row.getObject("val");
        Assert.assertEquals(val, "a");

        row = records.get(2);
        val = row.getObject("val");
        Assert.assertEquals(val, 3);
    }

    @Test(groups = {"integration"})
    public void testDynamicNullWithDefaultsColumn() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_dynamic_null_defaults";
        CommandSettings createTableSettings = (CommandSettings) new CommandSettings()
                .serverSetting("allow_experimental_dynamic_type", "1");

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table,
                "rowId Int32",
                "dyn Dynamic",
                "extra String DEFAULT 'default_val'"), createTableSettings).get();
        waitForTableOnAllReplicas(client, table);

        client.register(DTOForDynamicDefaultsTests.class, client.getTableSchema(table));

        List<DTOForDynamicDefaultsTests> data = Arrays.asList(
                new DTOForDynamicDefaultsTests(1, "hello", "explicit"),
                new DTOForDynamicDefaultsTests(2, null, "after_null"),
                new DTOForDynamicDefaultsTests(3, 42L, "last"));
        client.insert(table, data).get().close();

        List<GenericRecord> records = client.queryAll("SELECT rowId, dyn, extra FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), data.size());

        Assert.assertEquals(records.get(0).getInteger("rowId"), 1);
        Assert.assertEquals(records.get(0).getString("dyn"), "hello");
        Assert.assertEquals(records.get(0).getString("extra"), "explicit");

        Assert.assertEquals(records.get(1).getInteger("rowId"), 2);
        Assert.assertNull(records.get(1).getObject("dyn"));
        Assert.assertEquals(records.get(1).getString("extra"), "after_null");

        Assert.assertEquals(records.get(2).getInteger("rowId"), 3);
        Assert.assertEquals(records.get(2).getString("dyn"), "42");
        Assert.assertEquals(records.get(2).getString("extra"), "last");
    }

    @Data
    @AllArgsConstructor
    public static class DTOForDynamicPrimitivesTests {
        private int rowId;
        private Object field;
    }

    @Data
    @AllArgsConstructor
    public static class DTOForDynamicDefaultsTests {
        private int rowId;
        private Object dyn;
        private String extra;
    }

    @Data
    @AllArgsConstructor
    public static class DTOForDynamicDecimalTests {
        private int rowId;
        private Object field;
        private int tail;
    }

    @Test(groups = {"integration"})
    public void testAllDataTypesKnown() {
        List<GenericRecord> dbTypes = client.queryAll("SELECT * FROM system.data_type_families");
        Set<String> unknowTypes = new HashSet<>();
        for (GenericRecord dbType : dbTypes) {
            String aliasFor = dbType.getString("alias_to");
            String typeToCheck;
            if (StringUtils.isNoneBlank(aliasFor)) {
                typeToCheck = aliasFor;
            } else {
                typeToCheck = dbType.getString("name");
            }

            try {
                ClickHouseDataType.valueOf(typeToCheck);
            } catch (Exception e) {
                unknowTypes.add(typeToCheck);
            }
        }

        Assert.assertTrue(unknowTypes.isEmpty(), "There are some unknown types: " + unknowTypes);
    }

    @Test(groups = {"integration"})
    public void testTimeDataType() throws Exception {
        if (isVersionMatch("(,25.5]")) {
            return; // time64 was introduced in 25.6
        }


        String table = "test_time_type";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "o_num UInt32", "time Time"), (CommandSettings) new CommandSettings().serverSetting("allow_experimental_time_time64_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        String insertSQL = "INSERT INTO " + table + " VALUES (1, '999:00:00'), (2, '999:59:59'), (3, '000:00:00'), (4, '-999:59:59')";
        try (QueryResponse response = client.query(insertSQL).get()) {}


        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);

        GenericRecord record = records.get(0);
        Assert.assertEquals(record.getInteger("o_num"), 1);
        Assert.assertEquals(record.getLocalDateTime("time").toEpochSecond(ZoneOffset.UTC), TimeUnit.HOURS.toSeconds(999));
        Assert.assertEquals(record.getInstant("time"), Instant.ofEpochSecond(TimeUnit.HOURS.toSeconds(999)));
        Assert.assertEquals(record.getDuration("time"), Duration.ofHours(999));

        record = records.get(1);
        Assert.assertEquals(record.getInteger("o_num"), 2);
        Assert.assertEquals(record.getLocalDateTime("time").toEpochSecond(ZoneOffset.UTC), TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59);
        Assert.assertEquals(record.getInstant("time"), Instant.ofEpochSecond(TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59));
        Assert.assertEquals(record.getDuration("time"), Duration.ofHours(999).plusMinutes(59).plusSeconds(59));

        record = records.get(2);
        Assert.assertEquals(record.getInteger("o_num"), 3);
        Assert.assertEquals(record.getLocalDateTime("time").toEpochSecond(ZoneOffset.UTC), 0);
        Assert.assertEquals(record.getInstant("time"), Instant.ofEpochSecond(0));
        Assert.assertEquals(record.getDuration("time"), Duration.ofHours(0));

        record = records.get(3);
        Assert.assertEquals(record.getInteger("o_num"), 4);
        Assert.assertEquals(record.getLocalDateTime("time").toEpochSecond(ZoneOffset.UTC), - (TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59));
        Assert.assertEquals(record.getInstant("time"), Instant.ofEpochSecond(-
                (TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59)));
        Assert.assertEquals(record.getDuration("time"), Duration.ofHours(999).plusMinutes(59).plusSeconds(59).negated());
    }

    /**
     * Regression test for <a href="https://github.com/ClickHouse/clickhouse-java/issues/2876">#2876</a>.
     *
     * <p>ClickHouse emits synthetic fixed-offset timezone names of the form {@code Fixed/UTC±HH:MM:SS}
     * for {@code DateTime}/{@code DateTime64} columns declared with a literal offset. These names are
     * not recognised by {@link java.util.TimeZone#getTimeZone(String)}, which silently returns GMT, so
     * before the fix the wall-clock of every value read from such a column was shifted to UTC (e.g. by
     * 5h30m for {@code +05:30}). The reader must interpret the epoch value in the declared fixed offset,
     * exactly as it already does for IANA names such as {@code Asia/Kolkata}.
     */
    @Test(groups = {"integration"})
    public void testDateTimeWithFixedOffsetTimeZone() throws Exception {
        // For every column below the server wall-clock is 2024-01-15 10:30:00 in the *declared* zone.
        List<GenericRecord> records = client.queryAll(
                "SELECT toDateTime('2024-01-15 10:30:00', 'Fixed/UTC+05:30:00') AS dt_plus, "
                        + "toDateTime('2024-01-15 10:30:00', 'Fixed/UTC-08:00:00') AS dt_minus, "
                        + "toDateTime64('2024-01-15 10:30:00.123', 3, 'Fixed/UTC+05:30:00') AS dt64_plus, "
                        + "toDateTime64('2024-01-15 10:30:00.123', 3, 'Fixed/UTC-08:00:00') AS dt64_minus, "
                        + "toDateTime('2024-01-15 10:30:00', 'Asia/Kolkata') AS dt_iana, "
                        + "toDateTime('2024-01-15 10:30:00', 'UTC') AS dt_utc");
        Assert.assertEquals(records.size(), 1);
        GenericRecord row = records.get(0);

        final LocalDateTime wallClock = LocalDateTime.of(2024, 1, 15, 10, 30, 0);

        // DateTime, +05:30 fixed offset: wall-clock preserved and offset applied (was 05:00 at +00:00).
        Assert.assertEquals(row.getZonedDateTime("dt_plus").toLocalDateTime(), wallClock);
        Assert.assertEquals(row.getZonedDateTime("dt_plus").getOffset(), ZoneOffset.of("+05:30"));
        Assert.assertEquals(row.getInstant("dt_plus"), Instant.ofEpochSecond(1705294800L));

        // DateTime, -08:00 fixed offset: exercises a west-of-UTC (negative) offset.
        Assert.assertEquals(row.getZonedDateTime("dt_minus").toLocalDateTime(), wallClock);
        Assert.assertEquals(row.getZonedDateTime("dt_minus").getOffset(), ZoneOffset.of("-08:00"));
        Assert.assertEquals(row.getInstant("dt_minus"), Instant.ofEpochSecond(1705343400L));

        // DateTime64(3), +05:30 fixed offset: fractional seconds preserved alongside the offset.
        Assert.assertEquals(row.getZonedDateTime("dt64_plus").toLocalDateTime(), wallClock.withNano(123_000_000));
        Assert.assertEquals(row.getZonedDateTime("dt64_plus").getOffset(), ZoneOffset.of("+05:30"));
        Assert.assertEquals(row.getInstant("dt64_plus"), Instant.ofEpochSecond(1705294800L, 123_000_000L));

        // DateTime64(3), -08:00 fixed offset: negative offset combined with fractional seconds.
        Assert.assertEquals(row.getZonedDateTime("dt64_minus").toLocalDateTime(), wallClock.withNano(123_000_000));
        Assert.assertEquals(row.getZonedDateTime("dt64_minus").getOffset(), ZoneOffset.of("-08:00"));
        Assert.assertEquals(row.getInstant("dt64_minus"), Instant.ofEpochSecond(1705343400L, 123_000_000L));

        // Contrast 1 — IANA Asia/Kolkata (also +05:30) is unchanged by the fix and must render
        // identically to the Fixed/UTC+05:30:00 column (same wall-clock and same instant).
        Assert.assertEquals(row.getZonedDateTime("dt_iana").toLocalDateTime(), wallClock);
        Assert.assertEquals(row.getZonedDateTime("dt_iana").getOffset(), ZoneOffset.of("+05:30"));
        Assert.assertEquals(row.getInstant("dt_iana"), row.getInstant("dt_plus"));

        // Contrast 2 — a plain UTC column keeps a +00:00 offset (the fix is offset-specific, not a
        // blanket shift): identical wall-clock text, but a different instant from the +05:30 columns.
        Assert.assertEquals(row.getZonedDateTime("dt_utc").toLocalDateTime(), wallClock);
        Assert.assertEquals(row.getZonedDateTime("dt_utc").getOffset(), ZoneOffset.UTC);
        Assert.assertEquals(row.getInstant("dt_utc"), Instant.ofEpochSecond(1705314600L));
    }

    @Test(groups = {"integration"}, dataProvider = "testTimeData")
    public void testTime(String column, String value, LocalDateTime expectedDt) throws Exception {
        if (isVersionMatch("(,25.5]")) {
            return; // time64 was introduced in 25.6
        }

        QuerySettings settings = new QuerySettings().serverSetting("allow_experimental_time_time64_type", "1");
        List<GenericRecord> records = client.queryAll("SELECT \'" + value + "\'::" + column, settings);
        LocalDateTime dt = records.get(0).getLocalDateTime(1);
        Assert.assertEquals(dt, expectedDt);
    }

    @DataProvider
    public static Object[][] testTimeData() {

        return new Object[][] {
                {"Time64", "00:01:00.123", LocalDateTime.parse("1970-01-01T00:01:00.123")},
                {"Time64(3)","00:01:00.123", LocalDateTime.parse("1970-01-01T00:01:00.123")},
                {"Time64(6)","00:01:00.123456", LocalDateTime.parse("1970-01-01T00:01:00.123456")},
                {"Time64(9)","00:01:00.123456789", LocalDateTime.parse("1970-01-01T00:01:00.123456789")},
                {"Time64","-00:01:00.123", LocalDateTime.parse("1969-12-31T23:58:59.877")},
                {"Time64(3)","-00:01:00.123", LocalDateTime.parse("1969-12-31T23:58:59.877")},
                {"Time64(6)","-00:01:00.123456", LocalDateTime.parse("1969-12-31T23:58:59.876544")},
                {"Time64(9)","-00:01:00.123456789", LocalDateTime.parse("1969-12-31T23:58:59.876543211")},
                {"Time64","-999:59:59.999", LocalDateTime.parse("1969-11-20T08:00:00.001")},
                {"Time64(3)","-999:59:59.999", LocalDateTime.parse("1969-11-20T08:00:00.001")},
                {"Time64(6)","-999:59:59.999999", LocalDateTime.parse("1969-11-20T08:00:00.000001")},
                {"Time64(9)","-999:59:59.999999999", LocalDateTime.parse("1969-11-20T08:00:00.000000001")},
                {"Time64","999:59:59.999", LocalDateTime.parse("1970-02-11T15:59:59.999")},
                {"Time64(3)","999:59:59.999", LocalDateTime.parse("1970-02-11T15:59:59.999")},
                {"Time64(6)","999:59:59.999999", LocalDateTime.parse("1970-02-11T15:59:59.999999")},
                {"Time64(9)","999:59:59.999999999", LocalDateTime.parse("1970-02-11T15:59:59.999999999")},
        };
    }

    private static long timeToSec(int hours, int minutes, int seconds) {
        return TimeUnit.HOURS.toSeconds(hours) + TimeUnit.MINUTES.toSeconds(minutes) + seconds;
    }

    private static long timeToMs(int hours, int minutes, int seconds) {
        return TimeUnit.HOURS.toMillis(hours) + TimeUnit.MINUTES.toMillis(minutes) + TimeUnit.SECONDS.toMillis(seconds);
    }

    private static long timeToUs(int hours, int minutes, int seconds) {
        return TimeUnit.HOURS.toMicros(hours) + TimeUnit.MINUTES.toMicros(minutes) + TimeUnit.SECONDS.toMicros(seconds);
    }

    private static long timeToNs(int hours, int minutes, int seconds) {
        return TimeUnit.HOURS.toNanos(hours) + TimeUnit.MINUTES.toNanos(minutes) + TimeUnit.SECONDS.toNanos(seconds);
    }

    private void testDynamicWith(String withWhat, Object[] values, String[] expectedStrValues) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        String table = "test_dynamic_with_" + withWhat;
        client.execute("DROP TABLE IF EXISTS " + table).get();

        CommandSettings createTableSettings = (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1");
        if (isVersionMatch("[25.6,)")) {
            createTableSettings.serverSetting("allow_experimental_time_time64_type", "1"); // time64 was introduced in 25.6
        }
        client.execute(tableDefinition(table, "rowId Int32", "field Dynamic"),createTableSettings).get();
        waitForTableOnAllReplicas(client, table);

        client.register(DTOForDynamicPrimitivesTests.class, client.getTableSchema(table));

        List<DTOForDynamicPrimitivesTests> data = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            data.add(new DTOForDynamicPrimitivesTests(i, values[i]));
        }
        client.insert(table, data).get().close();

        List<GenericRecord> rows = client.queryAll("SELECT * FROM " + table);
        for (GenericRecord row : rows) {
            Assert.assertEquals(row.getString("field"), expectedStrValues[row.getInteger("rowId")]);
        }
    }

    private void testVariantWith(String withWhat, String[] fields, Object[] values, String[] expectedStrValues) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        String table = "test_variant_with_" + withWhat;
        String[] actualFields = new String[fields.length + 1];
        actualFields[0] = "rowId Int32";
        System.arraycopy(fields, 0, actualFields, 1, fields.length);
        client.execute("DROP TABLE IF EXISTS " + table).get();


        CommandSettings createTableSettings = (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1");
        if (isVersionMatch("[25.6,)")) {
            createTableSettings.serverSetting("allow_experimental_time_time64_type", "1"); // time64 was introduced in 25.6
        }
        client.execute(tableDefinition(table, actualFields),createTableSettings).get();
        waitForTableOnAllReplicas(client, table);

        client.register(DTOForVariantPrimitivesTests.class, client.getTableSchema(table));

        List<DTOForVariantPrimitivesTests> data = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            data.add(new DTOForVariantPrimitivesTests(i, values[i]));
        }
        client.insert(table, data).get().close();

        List<GenericRecord> rows = client.queryAll("SELECT * FROM " + table);
        for (GenericRecord row : rows) {
            Assert.assertEquals(row.getString("field"), expectedStrValues[row.getInteger("rowId")]);
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testJSONBinaryFormat_dp")
    public void testJSONBinaryFormat(String jsonDef) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_json_binary_format";
        final String jsonCol = "value " + jsonDef;
        final String jsonValue = "{\"count\": 1000, \"stat\": {\"float\": 0.999, \"name\": \"temp\" }}";

        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table, jsonCol),
                (CommandSettings) new CommandSettings()
                        .serverSetting("enable_json_type", "1")
                        .serverSetting("allow_experimental_json_type", "1")).get().close();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES (" + SQLUtils.enquoteLiteral(jsonValue) + ")").get().close();

        try (QueryResponse  queryResponse = client.query("SELECT * FROM " + table + " LIMIT 1").get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(queryResponse);
            Map<String, Object> row = reader.next();
            Object value = row.get("value");
            Assert.assertNotNull(value);
        }
    }

    @DataProvider
    public Object[][] testJSONBinaryFormat_dp() {

        return new Object[][] {
                {"JSON"},
                {"JSON()"},
                {"JSON(stat.name String, count Int32)"},
                {"JSON(stat.name String, `comments` String)"},
                {"JSON(max_dynamic_paths=3, stat.name String, SKIP alt_count)"},
                {"JSON(max_dynamic_paths=3, stat.name String, SKIP REGEXP '^-.*')"},
                {"JSON(max_dynamic_paths=3,SKIP REGEXP '^-.*',SKIP ff,   flags Array(Array(Array(Int8))), SKIP alt_count)"},
        };
    }

    @Test(groups = {"integration"})
    public void testTupleWithJSONElement() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_tuple_with_json";
        final String tupleType = "Tuple(Int32, JSON, FixedString(3))";

        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table, "rowId Int32", "value " + tupleType),
                (CommandSettings) new CommandSettings()
                        .serverSetting("enable_json_type", "1")
                        .serverSetting("allow_experimental_json_type", "1")).get().close();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES (1, (7, '{\"a\": 1}', 'abc'))").get().close();

        TableSchema schema = client.getTableSchema(table);
        Assert.assertEquals(schema.getColumnByName("value").getOriginalTypeName(), tupleType);
        Assert.assertEquals(schema.getColumnByName("value").getNestedColumns().size(), 3);

        GenericRecord row = client.queryAll("SELECT value, rowId FROM " + table).get(0);
        Object[] tuple = (Object[]) row.getObject("value");
        Assert.assertEquals(tuple.length, 3);
        Assert.assertEquals(tuple[0], 7);
        Assert.assertEquals(tuple[1], Collections.singletonMap("a", 1L));
        Assert.assertEquals(tuple[2], "abc");
        Assert.assertEquals(row.getInteger("rowId"), 1);
    }

    @Test(groups = {"integration"}, dataProvider = "testDataTypesAsStringDP")
    public void testDataTypesAsString(String sql, String[] expectedStrValues) throws Exception {

        try (QueryResponse resp = client.query(sql).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(resp);
            reader.next();
            for (int i = 0; i < expectedStrValues.length; i++) {
                Assert.assertEquals(reader.getString(i + 1), expectedStrValues[i]);
            }
        }
    }

    @DataProvider
    public static Object[][] testDataTypesAsStringDP() {
        return new Object[][] {
                {"SELECT '192.168.1.1'::IPv4, '2001:db8::1'::IPv6, '192.168.1.1'::IPv6",
                    new String[] {"192.168.1.1", "2001:db8:0:0:0:0:0:1", "192.168.1.1"}},
                {"SELECT '2024-10-04'::Date32, '2024-10-04 12:34:56'::DateTime32, '2024-10-04 12:34:56.789'::DateTime64(3), " +
                        " '2024-10-04 12:34:56.789012'::DateTime64(6), '2024-10-04 12:34:56.789012345'::DateTime64(9)",
                    new String[] {"2024-10-04", "2024-10-04 12:34:56", "2024-10-04 12:34:56.789", "2024-10-04 12:34:56.789012",
                            "2024-10-04 12:34:56.789012345"}},
                {"SELECT 1::Enum16('one' = 1, 'two' = 2)", "one"},
                {"SELECT 2::Enum8('one' = 1, 'two' = 2)", "two"},
                {"SELECT 3::Enum('one' = 1, 'two' = 2, 'three' = 3)", "three"},
        };
    }

    @Test(groups = {"integration"})
    public void testGeometryReadFromTable() throws Exception {
        if (isVersionMatch("(,25.10]")) {
            return;
        }

        final String table = "test_geometry_read";
        final CommandSettings geometrySettings = (CommandSettings) new CommandSettings()
                .serverSetting("allow_suspicious_variant_types", "1");
        final Object[] expectedValues = new Object[] {
                new double[] {1D, 2D},
                new double[][] {{1D, 2D}, {3D, 4D}, {1D, 2D}},
                new double[][][] {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                new double[][][][] {
                        {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                        {{{5D, 6D}, {7D, 8D}, {5D, 6D}}}
                }
        };

        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table, "rowId Int32", "geom Geometry"), geometrySettings).get().close();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES "
                + "(0, (1, 2)), "
                + "(1, [(1, 2), (3, 4), (1, 2)]), "
                + "(2, [[(1, 2), (3, 4), (1, 2)]]), "
                + "(3, [[[(1, 2), (3, 4), (1, 2)]], [[(5, 6), (7, 8), (5, 6)]]])").get().close();

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), expectedValues.length);
        for (GenericRecord record : records) {
            int rowId = record.getInteger("rowId");
            Object actual = record.getObject("geom");
            Assert.assertNotNull(record.getString("geom"));
            assertGeometryValue(actual, expectedValues[rowId]);
        }

        try (QueryResponse response = client.query("SELECT * FROM " + table + " ORDER BY rowId").get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            int rowId = 0;
            while (reader.next() != null) {
                Object actual = reader.readValue("geom");
                Assert.assertNotNull(reader.getString("geom"));
                assertGeometryValue(actual, expectedValues[rowId]);
                rowId++;
            }
            Assert.assertEquals(rowId, expectedValues.length);
        }
    }

    @Data
    @AllArgsConstructor
    public static class DTOForGeometryTests {
        private int rowId;
        private Object geom;
    }

    @Test(groups = {"integration"})
    public void testGeometryWriteToTable() throws Exception {
        if (isVersionMatch("(,25.10]")) {
            return;
        }

        final String table = "test_geometry_write";
        final CommandSettings geometrySettings = (CommandSettings) new CommandSettings()
                .serverSetting("allow_suspicious_variant_types", "1");
        final Object[] valuesToInsert = new Object[] {
                new Double[] {1D, 2D},
                new Double[][] {{1D, 2D}, {3D, 4D}, {1D, 2D}},
                new Double[][][] {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                new Double[][][][] {
                        {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                        {{{5D, 6D}, {7D, 8D}, {5D, 6D}}}
                }
        };
        final Object[] expectedValues = new Object[] {
                new double[] {1D, 2D},
                new double[][] {{1D, 2D}, {3D, 4D}, {1D, 2D}},
                new double[][][] {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                new double[][][][] {
                        {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                        {{{5D, 6D}, {7D, 8D}, {5D, 6D}}}
                }
        };

        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table, "rowId Int32", "geom Geometry"), geometrySettings).get().close();
        waitForTableOnAllReplicas(client, table);
        client.register(DTOForGeometryTests.class, client.getTableSchema(table));

        List<DTOForGeometryTests> data = new ArrayList<>();
        for (int i = 0; i < valuesToInsert.length; i++) {
            data.add(new DTOForGeometryTests(i, valuesToInsert[i]));
        }
        client.insert(table, data).get().close();

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), expectedValues.length);
        for (GenericRecord record : records) {
            int rowId = record.getInteger("rowId");
            Assert.assertNotNull(record.getString("geom"));
            assertGeometryValue(record.getObject("geom"), expectedValues[rowId]);
        }
    }

    private static final String MULTI_POINT_UNSUPPORTED_VERSIONS = "(,26.7]";

    @Data
    @AllArgsConstructor
    public static class DTOForMultiPointTests {
        private int rowId;
        private double[][] geom;
        private double marker;
    }

    @Test(groups = {"integration"})
    public void testMultiPoint() throws Exception {
        if (isVersionMatch(MULTI_POINT_UNSUPPORTED_VERSIONS)) {
            return;
        }

        final String table = "test_multi_point";
        final double[][] expected = new double[][] {{1D, 2D}, {3D, 4D}, {5D, 6D}};

        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table, "rowId Int32", "geom MultiPoint", "marker Float64")).get().close();
        waitForTableOnAllReplicas(client, table);
        client.register(DTOForMultiPointTests.class, client.getTableSchema(table));

        client.insert(table, Collections.singletonList(new DTOForMultiPointTests(0, expected, 42D))).get().close();
        client.execute("INSERT INTO " + table + " VALUES (1, readWKTMultiPoint('MULTIPOINT(1 2, 3 4, 5 6)'), 42)")
                .get().close();

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), 2);
        for (GenericRecord record : records) {
            Assert.assertTrue(Arrays.deepEquals((double[][]) record.getObject("geom"), expected));
            Assert.assertTrue(Arrays.deepEquals(record.getGeoRing("geom").getValue(), expected));
            Assert.assertEquals(record.getDouble("marker"), 42D);
        }

        try (QueryResponse response = client.query("SELECT * FROM " + table + " ORDER BY rowId").get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            int rows = 0;
            while (reader.next() != null) {
                Assert.assertTrue(Arrays.deepEquals((double[][]) reader.readValue("geom"), expected));
                Assert.assertEquals(reader.getString("geom"), "[(1.0,2.0),(3.0,4.0),(5.0,6.0)]");
                Assert.assertEquals(reader.getDouble("marker"), 42D);
                rows++;
            }
            Assert.assertEquals(rows, 2);
        }
    }

    @Test(groups = {"integration"})
    public void testGeometryWithMultiPoint() throws Exception {
        if (isVersionMatch(MULTI_POINT_UNSUPPORTED_VERSIONS)) {
            return;
        }

        final String table = "test_geometry_multi_point";
        final double[][] points = new double[][] {{1D, 2D}, {3D, 4D}, {5D, 6D}};
        final double[][] ring = new double[][] {{1D, 2D}, {3D, 4D}, {1D, 2D}};

        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table, "rowId Int32", "geom Geometry", "marker Float64"),
                (CommandSettings) new CommandSettings().serverSetting("allow_suspicious_variant_types", "1"))
                .get().close();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES "
                + "(0, readWKTMultiPoint('MULTIPOINT(1 2, 3 4, 5 6)'), 42), "
                + "(1, CAST([(1, 2), (3, 4), (1, 2)] AS Ring), 42)").get().close();

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), 2);
        // A MultiPoint value stored in a Geometry column decodes to the same double[][] shape as a
        // Ring value, which keeps decoding unchanged.
        Assert.assertTrue(Arrays.deepEquals((double[][]) records.get(0).getObject("geom"), points));
        Assert.assertTrue(Arrays.deepEquals((double[][]) records.get(1).getObject("geom"), ring));
        Assert.assertEquals(records.get(0).getDouble("marker"), 42D);
        Assert.assertEquals(records.get(1).getDouble("marker"), 42D);
    }

    @DataProvider(name = "geoTypes")
    public static Object[][] geoTypes() {
        final String ring = "[(toFloat64(number * 10 + 1), toFloat64(number * 10 + 2)),"
                + " (toFloat64(number * 10 + 3), toFloat64(number * 10 + 4))]";
        return new Object[][] {
                {"Point", ClickHouseDataType.Point,
                        "(toFloat64(number * 2 + 1), toFloat64(number * 2 + 2))::Point",
                        new Object[] {pointOf(0), pointOf(1), pointOf(2)}, null},
                {"Ring", ClickHouseDataType.Ring, ring + "::Ring",
                        new Object[] {ringOf(0), ringOf(1), ringOf(2)}, null},
                {"LineString", ClickHouseDataType.LineString, ring + "::LineString",
                        new Object[] {ringOf(0), ringOf(1), ringOf(2)}, null},
                {"MultiPoint", ClickHouseDataType.MultiPoint, ring + "::MultiPoint",
                        new Object[] {ringOf(0), ringOf(1), ringOf(2)}, MULTI_POINT_UNSUPPORTED_VERSIONS},
                {"Polygon", ClickHouseDataType.Polygon, "[" + ring + "]::Polygon",
                        new Object[] {polygonOf(0), polygonOf(1), polygonOf(2)}, null},
                {"MultiLineString", ClickHouseDataType.MultiLineString, "[" + ring + "]::MultiLineString",
                        new Object[] {polygonOf(0), polygonOf(1), polygonOf(2)}, null},
                {"MultiPolygon", ClickHouseDataType.MultiPolygon, "[[" + ring + "]]::MultiPolygon",
                        new Object[] {multiPolygonOf(0), multiPolygonOf(1), multiPolygonOf(2)}, null},
                // The CAST wraps the whole if(): the common type of the two branches is
                // Array(Tuple(Float64, Float64)) on some server versions, so only an outer CAST makes
                // the column a Ring everywhere.
                {"Ring, empty value", ClickHouseDataType.Ring,
                        "CAST(if(number = 1, [], " + ring + ") AS Ring)",
                        new Object[] {ringOf(0), new double[0][], ringOf(2)}, null},
        };
    }

    private static double[] pointOf(int row) {
        return new double[] {row * 2 + 1D, row * 2 + 2D};
    }

    private static double[][] ringOf(int row) {
        return new double[][] {{row * 10 + 1D, row * 10 + 2D}, {row * 10 + 3D, row * 10 + 4D}};
    }

    private static double[][][] polygonOf(int row) {
        return new double[][][] {ringOf(row)};
    }

    private static double[][][][] multiPolygonOf(int row) {
        return new double[][][][] {polygonOf(row)};
    }

    @Test(groups = {"integration"}, dataProvider = "geoTypes")
    public void testGeoTypesReadInEveryBinaryFormat(String typeName, ClickHouseDataType expectedType,
            String expression, Object[] expected, String unsupportedVersions) throws Exception {
        if (unsupportedVersions != null && isVersionMatch(unsupportedVersions)) {
            return;
        }

        // The geo column sits between two fixed-width columns and the block holds several rows, so a
        // column read with the wrong layout shows up as wrong values and as a desynchronized marker.
        String sql = "SELECT toInt32(number) AS rowId, " + expression + " AS geom, toInt32(42) AS marker"
                + " FROM numbers(" + expected.length + ") ORDER BY rowId";
        for (ClickHouseFormat format : new ClickHouseFormat[] {ClickHouseFormat.Native,
                ClickHouseFormat.RowBinaryWithNamesAndTypes}) {
            String label = typeName + " in " + format;
            try (QueryResponse response = client.query(sql, new QuerySettings().setFormat(format)).get()) {
                ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
                // The server decides the type of the expression, so pin it: a version that returns
                // Array(Tuple(Float64, Float64)) here would read a different code path and leave the
                // geo one untested.
                Assert.assertEquals(reader.getSchema().getColumnByName("geom").getDataType(), expectedType,
                        label);
                int rows = 0;
                while (reader.next() != null) {
                    Object value = reader.readValue("geom");
                    Assert.assertEquals(reader.getInteger("rowId"), rows, label);
                    Assert.assertTrue(Objects.deepEquals(value, expected[rows]),
                            label + " row " + rows + ": " + Arrays.deepToString(new Object[] {value}));
                    Assert.assertEquals(reader.getInteger("marker"), 42, label);
                    rows++;
                }
                Assert.assertEquals(rows, expected.length, label);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testDates() throws Exception {
        LocalDate date = LocalDate.of(2024, 1, 15);

        String sql = "SELECT toDate('" + date + "') AS d, toDate32('" + date + "') AS d32";
        ZoneId laZone = ZoneId.of("America/Los_Angeles");
        ZoneId tokyoZone = ZoneId.of("Asia/Tokyo");
        ZoneId utcZone = ZoneId.of("UTC");

        // Los Angeles
        LocalDate laDate;
        LocalDate laDate32;
        QuerySettings laSettings = new QuerySettings()
                .setUseServerTimeZone(true)
                .serverSetting("session_timezone", laZone.getId());
        try (QueryResponse response = client.query(sql, laSettings).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            laDate = reader.getLocalDate("d");
            laDate32 = reader.getLocalDate("d32");

            Assert.assertThrows(ClientException.class, () -> reader.getZonedDateTime("d"));
            Assert.assertThrows(ClientException.class, () -> reader.getZonedDateTime("d32"));
            Assert.assertThrows(ClientException.class, () -> reader.getLocalDateTime("d"));
            Assert.assertThrows(ClientException.class, () -> reader.getLocalDateTime("d32"));
            Assert.assertThrows(ClientException.class, () -> reader.getOffsetDateTime("d"));
            Assert.assertThrows(ClientException.class, () -> reader.getOffsetDateTime("d32"));

        }

        // Tokyo
        LocalDate tokyoDate;
        LocalDate tokyoDate32;
        QuerySettings tokyoSettings = new QuerySettings()
                .setUseServerTimeZone(true)
                .serverSetting("session_timezone", tokyoZone.getId());
        try (QueryResponse response = client.query(sql, tokyoSettings).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();
            tokyoDate = reader.getLocalDate("d");
            tokyoDate32 = reader.getLocalDate("d32");
        }


        // Check dates - should be equal
        Assert.assertEquals(laDate, date);
        Assert.assertEquals(laDate32, date);
        Assert.assertEquals(tokyoDate, date);
        Assert.assertEquals(tokyoDate32, date);


        // Verify with session time differ from use timezone - no effect on date
        try (Client tzClient = newClient()
                .useTimeZone(utcZone.getId())
                .build()) {
            QuerySettings tzSettings = new QuerySettings()
                    .serverSetting("session_timezone", laZone.getId());
            try (QueryResponse response = tzClient.query(sql, tzSettings).get()) {
                ClickHouseBinaryFormatReader reader = tzClient.newBinaryFormatReader(response);
                reader.next();
                Assert.assertEquals(reader.getLocalDate("d"), date);
                Assert.assertEquals(reader.getLocalDate("d32"), date);
            }

            LocalDate minDate = LocalDate.of(1970, 1, 1);
            LocalDate maxDate = LocalDate.of(2149, 6, 6);
            LocalDate minDate32 = LocalDate.of(1900, 1, 1);
            LocalDate maxDate32 = LocalDate.of(2299, 12, 31);
            String extremesSql = "SELECT toDate('" + minDate + "') AS d_min, toDate('" + maxDate + "') AS d_max, "
                    + "toDate32('" + minDate32 + "') AS d32_min, toDate32('" + maxDate32 + "') AS d32_max";
            try (QueryResponse response = tzClient.query(extremesSql, tzSettings).get()) {
                ClickHouseBinaryFormatReader reader = tzClient.newBinaryFormatReader(response);
                reader.next();
                Assert.assertEquals(reader.getLocalDate("d_min"), minDate);
                Assert.assertEquals(reader.getLocalDate("d_max"), maxDate);
                Assert.assertEquals(reader.getLocalDate("d32_min"), minDate32);
                Assert.assertEquals(reader.getLocalDate("d32_max"), maxDate32);
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testNestedArrays_dp")
    public void testNestedArrays(String columnDef, String insertValues, String[] expectedStrValues,
                                 String[] expectedListValues) throws Exception {
        final String table = "test_nested_arrays";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int32", columnDef)).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES " + insertValues).get().close();

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), expectedStrValues.length);

        for (GenericRecord record : records) {
            int rowId = record.getInteger("rowId");

            // Check getString() - includes quotes for string values
            String actualValue = record.getString("arr");
            Assert.assertEquals(actualValue, expectedStrValues[rowId - 1],
                    "getString() mismatch at row " + rowId + " for " + columnDef);

            // Check getObject() - should return an ArrayValue
            Object objValue = record.getObject("arr");
            Assert.assertNotNull(objValue, "getObject() returned null at row " + rowId);
            Assert.assertTrue(objValue instanceof BinaryStreamReader.ArrayValue,
                    "getObject() should return ArrayValue at row " + rowId + ", got: " + objValue.getClass().getName());
            BinaryStreamReader.ArrayValue arrayValue = (BinaryStreamReader.ArrayValue) objValue;
            Assert.assertEquals(arrayValue.asList().toString(), expectedListValues[rowId - 1],
                    "getObject().asList() mismatch at row " + rowId + " for " + columnDef);

            // Check getList() - should return a List representation (no quotes for strings)
            List<?> listValue = record.getList("arr");
            Assert.assertNotNull(listValue, "getList() returned null at row " + rowId);
            Assert.assertEquals(listValue.toString(), expectedListValues[rowId - 1],
                    "getList() mismatch at row " + rowId + " for " + columnDef);
        }
    }

    @DataProvider
    public Object[][] testNestedArrays_dp() {
        return new Object[][] {
                // 2D arrays of integers - Array(Array(Int32))
                {
                        "arr Array(Array(Int32))",
                        "(1, [[1, 2], [3, 4]]), (2, [[5, 6, 7]]), (3, [[]]), (4, [[8], [], [9, 10]]), " +
                        "(5, [[11]]), (6, [[12, 13], [14, 15]]), (7, [[100, 200]]), (8, [[16]]), (9, [[17, 18]]), (10, [[19, 20, 21]])",
                        new String[] {
                                "[[1, 2], [3, 4]]", "[[5, 6, 7]]", "[[]]", "[[8], [], [9, 10]]",
                                "[[11]]", "[[12, 13], [14, 15]]", "[[100, 200]]", "[[16]]", "[[17, 18]]", "[[19, 20, 21]]"
                        },
                        new String[] {
                                "[[1, 2], [3, 4]]", "[[5, 6, 7]]", "[[]]", "[[8], [], [9, 10]]",
                                "[[11]]", "[[12, 13], [14, 15]]", "[[100, 200]]", "[[16]]", "[[17, 18]]", "[[19, 20, 21]]"
                        }
                },
                // 2D arrays of strings - Array(Array(String))
                {
                        "arr Array(Array(String))",
                        "(1, [['a', 'b'], ['c', 'd']]), (2, [['hello', 'world']]), (3, [[]]), (4, [['x'], [], ['y', 'z']]), " +
                        "(5, [['test']]), (6, [['foo', 'bar']]), (7, [['single']]), (8, [['alpha', 'beta']]), (9, [['one']]), (10, [['end']])",
                        new String[] {  // getString() format - with quotes
                                "[['a', 'b'], ['c', 'd']]", "[['hello', 'world']]", "[[]]", "[['x'], [], ['y', 'z']]",
                                "[['test']]", "[['foo', 'bar']]", "[['single']]", "[['alpha', 'beta']]", "[['one']]", "[['end']]"
                        },
                        new String[] {  // getList() format - no quotes
                                "[[a, b], [c, d]]", "[[hello, world]]", "[[]]", "[[x], [], [y, z]]",
                                "[[test]]", "[[foo, bar]]", "[[single]]", "[[alpha, beta]]", "[[one]]", "[[end]]"
                        }
                },
                // 3D arrays of integers - Array(Array(Array(Int32)))
                {
                        "arr Array(Array(Array(Int32)))",
                        "(1, [[[1, 2], [3]]]), (2, [[[4], [5, 6]], [[7]]]), (3, [[[]]]), (4, [[[8, 9]]]), " +
                        "(5, [[[10], [11, 12]]]), (6, [[[13]]]), (7, [[[14, 15], [16]]]), (8, [[[17]]]), (9, [[[18, 19]]]), (10, [[[]]])",
                        new String[] {
                                "[[[1, 2], [3]]]", "[[[4], [5, 6]], [[7]]]", "[[[]]]", "[[[8, 9]]]",
                                "[[[10], [11, 12]]]", "[[[13]]]", "[[[14, 15], [16]]]", "[[[17]]]", "[[[18, 19]]]", "[[[]]]"
                        },
                        new String[] {
                                "[[[1, 2], [3]]]", "[[[4], [5, 6]], [[7]]]", "[[[]]]", "[[[8, 9]]]",
                                "[[[10], [11, 12]]]", "[[[13]]]", "[[[14, 15], [16]]]", "[[[17]]]", "[[[18, 19]]]", "[[[]]]"
                        }
                },
                // 2D arrays of floats - Array(Array(Float64))
                {
                        "arr Array(Array(Float64))",
                        "(1, [[1.1, 2.2], [3.3]]), (2, [[4.4]]), (3, [[5.5, 6.6, 7.7]]), (4, [[]]), " +
                        "(5, [[8.8]]), (6, [[9.9, 10.1]]), (7, [[11.2]]), (8, [[12.3, 13.4]]), (9, [[14.5]]), (10, [[15.6, 16.7]])",
                        new String[] {
                                "[[1.1, 2.2], [3.3]]", "[[4.4]]", "[[5.5, 6.6, 7.7]]", "[[]]",
                                "[[8.8]]", "[[9.9, 10.1]]", "[[11.2]]", "[[12.3, 13.4]]", "[[14.5]]", "[[15.6, 16.7]]"
                        },
                        new String[] {
                                "[[1.1, 2.2], [3.3]]", "[[4.4]]", "[[5.5, 6.6, 7.7]]", "[[]]",
                                "[[8.8]]", "[[9.9, 10.1]]", "[[11.2]]", "[[12.3, 13.4]]", "[[14.5]]", "[[15.6, 16.7]]"
                        }
                },
                // 3D arrays of strings - Array(Array(Array(String)))
                {
                        "arr Array(Array(Array(String)))",
                        "(1, [[['a', 'b']]]), (2, [[['c'], ['d', 'e']]]), (3, [[[]]]), (4, [[['f']]]), " +
                        "(5, [[['g', 'h']]]), (6, [[['i']]]), (7, [[['a', 'b'], ['c']], [['d', 'e', 'f']]]), (8, [[[]]]), (9, [[['m']]]), (10, [[['n', 'o']]])",
                        new String[] {  // getString() format - with quotes
                                "[[['a', 'b']]]", "[[['c'], ['d', 'e']]]", "[[[]]]", "[[['f']]]",
                                "[[['g', 'h']]]", "[[['i']]]", "[[['a', 'b'], ['c']], [['d', 'e', 'f']]]", "[[[]]]", "[[['m']]]", "[[['n', 'o']]]"
                        },
                        new String[] {  // getList() format - no quotes
                                "[[[a, b]]]", "[[[c], [d, e]]]", "[[[]]]", "[[[f]]]",
                                "[[[g, h]]]", "[[[i]]]", "[[[a, b], [c]], [[d, e, f]]]", "[[[]]]", "[[[m]]]", "[[[n, o]]]"
                        }
                },
                // 2D arrays of nullable integers - Array(Array(Nullable(Int32)))
                {
                        "arr Array(Array(Nullable(Int32)))",
                        "(1, [[1, NULL, 2]]), (2, [[NULL]]), (3, [[3, 4, NULL]]), (4, [[]]), " +
                        "(5, [[NULL, NULL]]), (6, [[5]]), (7, [[6, NULL]]), (8, [[NULL, 7]]), (9, [[8, 9]]), (10, [[NULL]])",
                        new String[] {
                                "[[1, NULL, 2]]", "[[NULL]]", "[[3, 4, NULL]]", "[[]]",
                                "[[NULL, NULL]]", "[[5]]", "[[6, NULL]]", "[[NULL, 7]]", "[[8, 9]]", "[[NULL]]"
                        },
                        new String[] {
                                "[[1, null, 2]]", "[[null]]", "[[3, 4, null]]", "[[]]",
                                "[[null, null]]", "[[5]]", "[[6, null]]", "[[null, 7]]", "[[8, 9]]", "[[null]]"
                        }
                },
                // 4D arrays of integers - Array(Array(Array(Array(Int32))))
                {
                        "arr Array(Array(Array(Array(Int32))))",
                        "(1, [[[[1, 2]]]]), (2, [[[[3], [4, 5]]]]), (3, [[[[]]]]), (4, [[[[6]]]]), " +
                        "(5, [[[[7, 8]]]]), (6, [[[[9]]]]), (7, [[[[10, 11]]]]), (8, [[[[]]]]), (9, [[[[12]]]]), (10, [[[[13, 14]]]])",
                        new String[] {
                                "[[[[1, 2]]]]", "[[[[3], [4, 5]]]]", "[[[[]]]]", "[[[[6]]]]",
                                "[[[[7, 8]]]]", "[[[[9]]]]", "[[[[10, 11]]]]", "[[[[]]]]", "[[[[12]]]]", "[[[[13, 14]]]]"
                        },
                        new String[] {
                                "[[[[1, 2]]]]", "[[[[3], [4, 5]]]]", "[[[[]]]]", "[[[[6]]]]",
                                "[[[[7, 8]]]]", "[[[[9]]]]", "[[[[10, 11]]]]", "[[[[]]]]", "[[[[12]]]]", "[[[[13, 14]]]]"
                        }
                }
        };
    }

    @Test(groups = {"integration"})
    public void testGetObjectArrayMethods() throws Exception {
        final String table = "test_get_object_array_methods";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute("CREATE TABLE " + table + " (" +
                "rowId Int32, " +
                "uint64_arr Array(UInt64), " +
                "enum_arr Array(Enum8('abc' = 1, 'cde' = 2, 'xyz' = 3)), " +
                "dt_arr Array(DateTime('UTC')), " +
                "fstr_arr Array(FixedString(4)), " +
                "str_arr Array(String), " +
                "int_arr Array(Int32), " +
                "arr2d Array(Array(Int64)), " +
                "arr3d Array(Array(Array(Int32)))" +
                ") ORDER BY rowId").get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES " +
                "(1, " +
                "[100, 200, 18000044073709551615], " +
                "['abc', 'cde'], " +
                "['2030-10-09 08:07:06', '2031-10-09 08:07:06'], " +
                "['abcd', 'efgh'], " +
                "['hello', 'world'], " +
                "[10, 20, 30], " +
                "[[1, 2, 3], [4, 5]], " +
                "[[[1, 2], [3]], [[4, 5, 6]]]" +
                "), " +
                "(2, " +
                "[], " +
                "['xyz'], " +
                "[], " +
                "[], " +
                "[], " +
                "[], " +
                "[[]], " +
                "[[[]]]" +
                ")").get();

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), 2);

        // --- Row 1: non-empty arrays ---
        GenericRecord row1 = records.get(0);
        Assert.assertEquals(row1.getInteger("rowId"), 1);

        // Array(UInt64) -> getObjectArray returns BigInteger[]
        Object[] uint64Arr = row1.getObjectArray("uint64_arr");
        Assert.assertNotNull(uint64Arr);
        Assert.assertEquals(uint64Arr.length, 3);
        Assert.assertTrue(uint64Arr[0] instanceof java.math.BigInteger);
        Assert.assertEquals(uint64Arr[0], java.math.BigInteger.valueOf(100));
        Assert.assertEquals(uint64Arr[1], java.math.BigInteger.valueOf(200));
        Assert.assertEquals(uint64Arr[2], new java.math.BigInteger("18000044073709551615"));

        // Array(Enum8) -> getObjectArray returns EnumValue[]
        Object[] enumArr = row1.getObjectArray("enum_arr");
        Assert.assertNotNull(enumArr);
        Assert.assertEquals(enumArr.length, 2);
        Assert.assertTrue(enumArr[0] instanceof BinaryStreamReader.EnumValue);
        Assert.assertEquals(enumArr[0].toString(), "abc");
        Assert.assertEquals(enumArr[1].toString(), "cde");

        // Array(DateTime) -> getObjectArray returns ZonedDateTime[]
        Object[] dtArr = row1.getObjectArray("dt_arr");
        Assert.assertNotNull(dtArr);
        Assert.assertEquals(dtArr.length, 2);
        Assert.assertTrue(dtArr[0] instanceof java.time.ZonedDateTime);
        java.time.ZonedDateTime zdt1 = (java.time.ZonedDateTime) dtArr[0];
        java.time.ZonedDateTime zdt2 = (java.time.ZonedDateTime) dtArr[1];
        Assert.assertEquals(zdt1.getYear(), 2030);
        Assert.assertEquals(zdt1.getMonthValue(), 10);
        Assert.assertEquals(zdt1.getDayOfMonth(), 9);
        Assert.assertEquals(zdt1.getHour(), 8);
        Assert.assertEquals(zdt1.getMinute(), 7);
        Assert.assertEquals(zdt1.getSecond(), 6);
        Assert.assertEquals(zdt2.getYear(), 2031);

        // Array(FixedString) -> getObjectArray returns String[]
        Object[] fstrArr = row1.getObjectArray("fstr_arr");
        Assert.assertNotNull(fstrArr);
        Assert.assertEquals(fstrArr.length, 2);
        Assert.assertEquals(fstrArr[0], "abcd");
        Assert.assertEquals(fstrArr[1], "efgh");

        // Array(FixedString) -> getStringArray
        String[] fstrStrings = row1.getStringArray("fstr_arr");
        Assert.assertEquals(fstrStrings, new String[]{"abcd", "efgh"});

        // Array(String) -> getObjectArray returns String[]
        Object[] strArr = row1.getObjectArray("str_arr");
        Assert.assertNotNull(strArr);
        Assert.assertEquals(strArr[0], "hello");
        Assert.assertEquals(strArr[1], "world");

        // Array(Int32) -> getObjectArray returns boxed Integer[]
        Object[] intArr = row1.getObjectArray("int_arr");
        Assert.assertNotNull(intArr);
        Assert.assertEquals(intArr.length, 3);
        Assert.assertEquals(intArr[0], 10);
        Assert.assertEquals(intArr[1], 20);
        Assert.assertEquals(intArr[2], 30);

        // Array(Array(Int64)) 2D -> getObjectArray returns nested Object[]
        Object[] arr2d = row1.getObjectArray("arr2d");
        Assert.assertNotNull(arr2d);
        Assert.assertEquals(arr2d.length, 2);
        Assert.assertTrue(arr2d[0] instanceof Object[]);
        Assert.assertTrue(arr2d[1] instanceof Object[]);
        Object[] inner2d_0 = (Object[]) arr2d[0];
        Assert.assertEquals(inner2d_0.length, 3);
        Assert.assertEquals(inner2d_0[0], 1L);
        Assert.assertEquals(inner2d_0[1], 2L);
        Assert.assertEquals(inner2d_0[2], 3L);
        Object[] inner2d_1 = (Object[]) arr2d[1];
        Assert.assertEquals(inner2d_1.length, 2);
        Assert.assertEquals(inner2d_1[0], 4L);
        Assert.assertEquals(inner2d_1[1], 5L);

        // Array(Array(Array(Int32))) 3D -> getObjectArray returns 3-level nested Object[]
        Object[] arr3d = row1.getObjectArray("arr3d");
        Assert.assertNotNull(arr3d);
        Assert.assertEquals(arr3d.length, 2);

        // [[[1, 2], [3]], [[4, 5, 6]]]
        Object[] dim1_0 = (Object[]) arr3d[0];
        Assert.assertEquals(dim1_0.length, 2);
        Object[] dim2_0_0 = (Object[]) dim1_0[0];
        Assert.assertEquals(dim2_0_0.length, 2);
        Assert.assertEquals(dim2_0_0[0], 1);
        Assert.assertEquals(dim2_0_0[1], 2);
        Object[] dim2_0_1 = (Object[]) dim1_0[1];
        Assert.assertEquals(dim2_0_1.length, 1);
        Assert.assertEquals(dim2_0_1[0], 3);

        Object[] dim1_1 = (Object[]) arr3d[1];
        Assert.assertEquals(dim1_1.length, 1);
        Object[] dim2_1_0 = (Object[]) dim1_1[0];
        Assert.assertEquals(dim2_1_0.length, 3);
        Assert.assertEquals(dim2_1_0[0], 4);
        Assert.assertEquals(dim2_1_0[1], 5);
        Assert.assertEquals(dim2_1_0[2], 6);

        // --- Row 2: edge cases (empty arrays, single elements) ---
        GenericRecord row2 = records.get(1);
        Assert.assertEquals(row2.getInteger("rowId"), 2);

        // Empty arrays
        Object[] emptyUint64 = row2.getObjectArray("uint64_arr");
        Assert.assertNotNull(emptyUint64);
        Assert.assertEquals(emptyUint64.length, 0);

        Object[] emptyDt = row2.getObjectArray("dt_arr");
        Assert.assertNotNull(emptyDt);
        Assert.assertEquals(emptyDt.length, 0);

        Object[] emptyStr = row2.getObjectArray("str_arr");
        Assert.assertNotNull(emptyStr);
        Assert.assertEquals(emptyStr.length, 0);

        Object[] emptyInt = row2.getObjectArray("int_arr");
        Assert.assertNotNull(emptyInt);
        Assert.assertEquals(emptyInt.length, 0);

        // Single-element enum array
        Object[] singleEnum = row2.getObjectArray("enum_arr");
        Assert.assertEquals(singleEnum.length, 1);
        Assert.assertEquals(singleEnum[0].toString(), "xyz");

        String[] singleEnumStr = row2.getStringArray("enum_arr");
        Assert.assertEquals(singleEnumStr, new String[]{"xyz"});

        // 2D with inner empty: [[]]
        Object[] arr2dEmpty = row2.getObjectArray("arr2d");
        Assert.assertNotNull(arr2dEmpty);
        Assert.assertEquals(arr2dEmpty.length, 1);
        Assert.assertTrue(arr2dEmpty[0] instanceof Object[]);
        Assert.assertEquals(((Object[]) arr2dEmpty[0]).length, 0);

        // 3D with inner empty: [[[]]]
        Object[] arr3dEmpty = row2.getObjectArray("arr3d");
        Assert.assertNotNull(arr3dEmpty);
        Assert.assertEquals(arr3dEmpty.length, 1);
        Object[] arr3dInner = (Object[]) arr3dEmpty[0];
        Assert.assertEquals(arr3dInner.length, 1);
        Assert.assertTrue(arr3dInner[0] instanceof Object[]);
        Assert.assertEquals(((Object[]) arr3dInner[0]).length, 0);
    }

    @Test(groups = {"integration"})
    public void testReadNullableArraysOfTypesReadAsOtherClasses() throws Exception {
        GenericRecord record = client.queryAll(
                "SELECT "
                        + "[toNullable(toUInt64(0)), NULL, toNullable(toUInt64(1)), "
                        + "toNullable(toUInt64(18446744073709551615))] AS uint64_arr, "
                        + "[toNullable(toDateTime64('2026-01-01 13:34:56.780', 3, 'UTC')), NULL, "
                        + "toNullable(toDateTime64('2025-10-20 08:32:13.678', 3, 'UTC'))] AS datetime64_arr, "
                        + "[toNullable(toIPv6('::ffff:1.2.3.4')), NULL, "
                        + "toNullable(toIPv6('2001:db8::1'))] AS ipv6_arr, "
                        + "[NULL, NULL]::Array(Nullable(UInt64)) AS all_null_uint64_arr, "
                        + "toInt64(777) AS trail").get(0);

        Assert.assertEquals(record.getList("uint64_arr"), Arrays.asList(
                BigInteger.ZERO,
                null,
                BigInteger.ONE,
                new BigInteger("18446744073709551615")));

        List<?> dateTimes = record.getList("datetime64_arr");
        Assert.assertEquals(dateTimes.size(), 3);
        assertDateTime64(dateTimes.get(0), "2026-01-01T13:34:56.780Z");
        Assert.assertNull(dateTimes.get(1));
        assertDateTime64(dateTimes.get(2), "2025-10-20T08:32:13.678Z");

        Assert.assertEquals(record.getList("ipv6_arr"), Arrays.asList(
                InetAddress.getByName("1.2.3.4"),
                null,
                InetAddress.getByName("2001:db8::1")));
        Assert.assertEquals(record.getList("all_null_uint64_arr"), Arrays.asList(null, null));
        Assert.assertEquals(record.getLong("trail"), 777L);
    }

    @Test(groups = {"integration"})
    public void testReadArrayOfNullableDateTime64FromTable() throws Exception {
        final String table = "test_nullable_datetime64_array";
        client.execute("DROP TABLE IF EXISTS " + table).get().close();

        try {
            client.execute(tableDefinition(
                    table,
                    "id Int64",
                    "col_timestamp Array(Nullable(DateTime64(6, 'UTC')))")).get().close();
            waitForTableOnAllReplicas(client, table);
            client.execute("INSERT INTO " + table + " VALUES "
                    + "(1, [NULL, NULL]), "
                    + "(2, ['2026-01-01 13:34:56.780', '2025-10-20 08:32:13.678'])").get().close();

            List<GenericRecord> records = client.queryAll(
                    "SELECT id, col_timestamp FROM " + table + " ORDER BY id");

            Assert.assertEquals(records.size(), 2);
            Assert.assertEquals(records.get(0).getLong("id"), 1L);
            Assert.assertEquals(records.get(0).getList("col_timestamp"), Arrays.asList(null, null));

            Assert.assertEquals(records.get(1).getLong("id"), 2L);
            List<?> timestamps = records.get(1).getList("col_timestamp");
            Assert.assertEquals(timestamps.size(), 2);
            assertDateTime64(timestamps.get(0), "2026-01-01T13:34:56.780Z");
            assertDateTime64(timestamps.get(1), "2025-10-20T08:32:13.678Z");
        } finally {
            client.execute("DROP TABLE IF EXISTS " + table).get().close();
        }
    }

    @Test(groups = {"integration"})
    public void testReadArrayOfNullableTuple() {
        if (isVersionMatch("(,26.1)")) {
            throw new SkipException("Nullable Tuple requires ClickHouse 26.1 or later");
        }

        QuerySettings querySettings = new QuerySettings();
        if (isVersionMatch("(,26.9)")) {
            querySettings.serverSetting("allow_experimental_nullable_tuple_type", "1");
        }

        GenericRecord record = client.queryAll(
                "SELECT toInt32(1) AS lead, "
                        + "[CAST((1, 30, 500), 'Tuple(months Int32, days Int32, nanos Int64)'), NULL, "
                        + "CAST((4, 5, 6), 'Tuple(months Int32, days Int32, nanos Int64)')] AS v, "
                        + "toInt64(777) AS trail",
                querySettings).get(0);

        Assert.assertEquals(record.getInteger("lead"), 1);
        List<?> values = record.getList("v");
        Assert.assertEquals(values.size(), 3);
        Assert.assertEquals((Object[]) values.get(0), new Object[] {1, 30, 500L});
        Assert.assertNull(values.get(1));
        Assert.assertEquals((Object[]) values.get(2), new Object[] {4, 5, 6L});
        Assert.assertEquals(record.getLong("trail"), 777L);
    }

    @Test(groups = {"integration"})
    public void testReadArrayOfNullableStringWithBinaryStringSupport() {
        try (Client binaryClient = newClient().binaryStringSupport(true).build()) {
            GenericRecord record = binaryClient.queryAll(
                    "SELECT toInt32(1) AS lead, "
                            + "['first', NULL, 'last']::Array(Nullable(String)) AS v, "
                            + "toInt64(777) AS trail").get(0);

            Assert.assertEquals(record.getInteger("lead"), 1);
            List<?> values = record.getList("v");
            Assert.assertEquals(values, Arrays.asList("first", null, "last"));
            Assert.assertTrue(values.get(0) instanceof String);
            Assert.assertTrue(values.get(2) instanceof String);
            Assert.assertEquals(record.getLong("trail"), 777L);
        }
    }

    private static void assertDateTime64(Object value, String instant) {
        Assert.assertTrue(value instanceof ZonedDateTime, "expected ZonedDateTime, got " + value);
        Assert.assertEquals(((ZonedDateTime) value).toInstant(), Instant.parse(instant));
    }

    @Test(groups = {"integration"})
    public void testGetStringArrayAndGetObjectArrayWhenValueIsList() throws Exception {
        final String table = "test_get_string_array_and_object_array_when_value_is_list";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute("CREATE TABLE " + table + " (" +
                "rowId Int32, " +
                "str_arr Array(String), " +
                "arr2d Array(Array(Int32))" +
                ") ORDER BY rowId").get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES " +
                "(1, ['hello', 'world'], [[1, 2], [3]])").get();

        try (Client listClient = newClient()
                .typeHintMapping(Collections.singletonMap(ClickHouseDataType.Array, Object.class))
                .build()) {
            // Reader path: arrays are decoded as List due to Array -> Object type hint mapping.
            try (QueryResponse response = listClient.query("SELECT * FROM " + table).get()) {
                ClickHouseBinaryFormatReader reader = listClient.newBinaryFormatReader(response);
                Assert.assertNotNull(reader.next());

                Object[] strObjectArr = reader.getObjectArray("str_arr");
                Assert.assertNotNull(strObjectArr);
                Assert.assertEquals(strObjectArr, new Object[] {"hello", "world"});

                Object[] arr2dObjectArr = reader.getObjectArray("arr2d");
                Assert.assertNotNull(arr2dObjectArr);
                Assert.assertEquals(arr2dObjectArr.length, 2);
                Assert.assertTrue(arr2dObjectArr[0] instanceof List<?>);
                Assert.assertTrue(arr2dObjectArr[1] instanceof List<?>);
                Assert.assertEquals((List<?>) arr2dObjectArr[0], Arrays.asList(1, 2));
                Assert.assertEquals((List<?>) arr2dObjectArr[1], Collections.singletonList(3));

                Assert.expectThrows(ClientException.class, () -> reader.getStringArray("str_arr"));
            }

            // queryAll path (MapBackedRecord): also list-backed values.
            List<GenericRecord> records = listClient.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
            Assert.assertEquals(records.size(), 1);

            GenericRecord row = records.get(0);
            Object[] strObjectArr = row.getObjectArray("str_arr");
            Assert.assertNotNull(strObjectArr);
            Assert.assertEquals(strObjectArr, new Object[] {"hello", "world"});

            Object[] arr2dObjectArr = row.getObjectArray("arr2d");
            Assert.assertNotNull(arr2dObjectArr);
            Assert.assertEquals(arr2dObjectArr.length, 2);
            Assert.assertTrue(arr2dObjectArr[0] instanceof List<?>);
            Assert.assertTrue(arr2dObjectArr[1] instanceof List<?>);
            Assert.assertEquals((List<?>) arr2dObjectArr[0], Arrays.asList(1, 2));
            Assert.assertEquals((List<?>) arr2dObjectArr[1], Collections.singletonList(3));

            Assert.expectThrows(ClientException.class, () -> row.getStringArray("str_arr"));
        }
    }

    @Test(groups = {"integration"})
    public void testJSONScanDoesNotLeakKeysAcrossRows() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_json_no_key_leak";
        final CommandSettings cmdSettings = (CommandSettings) new CommandSettings()
                .serverSetting("enable_json_type", "1")
                .serverSetting("allow_experimental_json_type", "1");

        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table, "id UInt32", "data JSON"), cmdSettings).get().close();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES (1, '{\"a\": \"foo\"}'::JSON), (2, '{\"b\": \"bar\"}'::JSON)", cmdSettings).get().close();

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY id");
        Assert.assertEquals(records.size(), 2);

        for (GenericRecord record : records) {
            @SuppressWarnings("unchecked")
            Map<String, Object> data = (Map<String, Object>) record.getObject("data");
            Assert.assertNotNull(data, "JSON column should not be null");

            if (data.containsKey("a")) {
                Assert.assertFalse(data.containsKey("b"),
                        "Row with key 'a' should not contain key 'b', but got: " + data);
            } else if (data.containsKey("b")) {
                Assert.assertFalse(data.containsKey("a"),
                        "Row with key 'b' should not contain key 'a', but got: " + data);
            } else {
                Assert.fail("Expected row to contain either key 'a' or 'b', but got: " + data);
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testJSONSubPathAccess_dp")
    public void testJSONSubPathAccess(String query, Object[] expectedValues) throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_json_sub_path_access";
        client.execute("DROP TABLE IF EXISTS " + table).get().close();

        CommandSettings jsonSettings = (CommandSettings) new CommandSettings()
                .serverSetting("enable_json_type", "1")
                .serverSetting("allow_experimental_json_type", "1");
        client.execute("CREATE TABLE " + table + " (`i` Int64, `j` JSON) ORDER BY i",
                jsonSettings).get().close();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES " +
                "(1, '{\"m\":{\"a\":[{\"d\": 9000}]}}'), " +
                "(2, '{\"m\":{\"a\":[{\"d\": 42}, {\"d\": 7}]}}')", jsonSettings).get().close();

        String fullQuery = query.replace("${table}", table);
        try (QueryResponse response = client.query(fullQuery).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            int rowIndex = 0;
            while (reader.next() != null) {
                Assert.assertTrue(rowIndex < expectedValues.length,
                        "More rows returned than expected for query: " + fullQuery);
                Object actual = reader.readValue(1);
                if (actual instanceof BinaryStreamReader.ArrayValue) {
                    actual = ((BinaryStreamReader.ArrayValue) actual).asList();
                }
                Assert.assertEquals(actual, expectedValues[rowIndex],
                        "Mismatch at row " + rowIndex + " for query: " + fullQuery);
                rowIndex++;
            }
            Assert.assertEquals(rowIndex, expectedValues.length,
                    "Row count mismatch for query: " + fullQuery);
        }
    }

    @DataProvider
    public Object[][] testJSONSubPathAccess_dp() {
        Map<String, Object> obj9000 = Collections.singletonMap("d", 9000L);
        Map<String, Object> obj42 = Collections.singletonMap("d", 42L);
        Map<String, Object> obj7 = Collections.singletonMap("d", 7L);

        return new Object[][] {
                // gh#2703: backtick-quoted JSON path with array element access
                {
                        "SELECT j.`m`.`a`[].`d`[1] FROM ${table} ORDER BY i",
                        new Object[] { 9000L, 42L }
                },
                // dot-notation sub-path access
                {
                        "SELECT j.m.a FROM ${table} ORDER BY i",
                        new Object[] { Arrays.asList(obj9000), Arrays.asList(obj42, obj7) }
                },
                // array element access with index
                {
                        "SELECT j.m.a[].d[1] FROM ${table} ORDER BY i",
                        new Object[] { 9000L, 42L }
                },
                // sub-column access to nested field
                {
                        "SELECT j.m.a[].d FROM ${table} ORDER BY i",
                        new Object[] { Arrays.asList(9000L), Arrays.asList(42L, 7L) }
                },
        };
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForNullablePrimitivesTests {
        private int rowId;
        private byte int8;
        private short uint8;
        private short int16;
        private int uint16;
        private int int32;
        private long uint32;
        private long int64;
        private float float32;
        private double float64;
        private boolean bool;
        private byte enum8;
        private short enum16;
        private long trailing;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForUInt64PrimitiveTests {
        private int rowId;
        private byte asByte;
        private short asShort;
        private int asInt;
        private long asLong;
        private float asFloat;
        private double asDouble;
        private boolean asBoolean;
        private char asChar;
        private long trailing;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForNullablePrimitiveBFloat16Tests {
        private int rowId;
        private float bFloat16;
        private long trailing;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForNullPrimitiveTests {
        private int rowId;
        private long int64;
        private long trailing;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForNullBoxedTests {
        private int rowId;
        private Long int64;
        private long trailing;
    }

    private static final String NULLABLE_PRIMITIVES_SQL =
            "SELECT toInt32(number) AS rowId" +
                    ", toNullable(toInt8(-128)) AS int8" +
                    ", toNullable(toUInt8(255)) AS uint8" +
                    ", toNullable(toInt16(-32768)) AS int16" +
                    ", toNullable(toUInt16(65535)) AS uint16" +
                    ", toNullable(toInt32(-2147483648)) AS int32" +
                    ", toNullable(toUInt32(4294967295)) AS uint32" +
                    ", toNullable(toInt64(-9223372036854775808)) AS int64" +
                    ", toNullable(toFloat32(1.5)) AS float32" +
                    ", toNullable(toFloat64(2.25)) AS float64" +
                    ", toNullable(true) AS bool" +
                    ", toNullable(CAST('b', 'Enum8(''a'' = 1, ''b'' = 2)')) AS enum8" +
                    ", toNullable(CAST('y', 'Enum16(''x'' = 1000, ''y'' = 2000)')) AS enum16" +
                    ", toInt64(777) AS trailing FROM numbers(3)";

    private static final String NULL_VALUE_SQL =
            "SELECT toInt32(1) AS rowId, CAST(NULL, 'Nullable(Int64)') AS int64, toInt64(777) AS trailing";

    @Test(groups = {"integration"})
    public void testReadNullableColumnsIntoPrimitivePojoFields() {
        TableSchema schema = client.getTableSchemaFromQuery(NULLABLE_PRIMITIVES_SQL);
        client.register(DTOForNullablePrimitivesTests.class, schema);

        List<DTOForNullablePrimitivesTests> rows =
                client.queryAll(NULLABLE_PRIMITIVES_SQL, DTOForNullablePrimitivesTests.class, schema);

        List<DTOForNullablePrimitivesTests> expected = new ArrayList<>();
        for (int rowId = 0; rowId < 3; rowId++) {
            expected.add(new DTOForNullablePrimitivesTests(rowId, Byte.MIN_VALUE, (short) 255, Short.MIN_VALUE, 65535,
                    Integer.MIN_VALUE, 4294967295L, Long.MIN_VALUE, 1.5f, 2.25d, true, (byte) 2, (short) 2000, 777L));
        }
        Assert.assertEquals(rows, expected);
    }

    @Test(groups = {"integration"})
    public void testReadNullableBFloat16IntoPrimitivePojoField() {
        if (isVersionMatch(BFLOAT16_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("BFloat16 requires ClickHouse 24.11+");
        }

        final String sql = "SELECT toInt32(1) AS rowId, CAST(1.5, 'Nullable(BFloat16)') AS bFloat16"
                + ", toInt64(777) AS trailing";
        TableSchema schema = client.getTableSchemaFromQuery(sql);
        client.register(DTOForNullablePrimitiveBFloat16Tests.class, schema);

        Assert.assertEquals(client.queryAll(sql, DTOForNullablePrimitiveBFloat16Tests.class, schema),
                Collections.singletonList(new DTOForNullablePrimitiveBFloat16Tests(1, 1.5f, 777L)));
    }

    @Test(groups = {"integration"})
    public void testReadNonNullableColumnIntoPrimitivePojoFieldRegisteredAsNullable() throws Exception {
        final String table = "test_nullable_primitive_pojo_field";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "rowId Int32", "int64 Nullable(Int64)", "trailing Int64")).get();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES (1, -9223372036854775808, 777)").get();

        TableSchema schema = client.getTableSchema(table);
        client.register(DTOForNullPrimitiveTests.class, schema);

        List<DTOForNullPrimitiveTests> rows = client.queryAll(
                "SELECT rowId, assumeNotNull(int64) AS int64, trailing FROM " + table,
                DTOForNullPrimitiveTests.class, schema);

        Assert.assertEquals(rows, Collections.singletonList(new DTOForNullPrimitiveTests(1, Long.MIN_VALUE, 777L)));
    }

    @Test(groups = {"integration"})
    public void testReadNullValueIntoPrimitivePojoField() {
        TableSchema schema = client.getTableSchemaFromQuery(NULL_VALUE_SQL);
        client.register(DTOForNullPrimitiveTests.class, schema);

        ClientException exception = Assert.expectThrows(ClientException.class,
                () -> client.queryAll(NULL_VALUE_SQL, DTOForNullPrimitiveTests.class, schema));
        Throwable cause = exception.getCause();
        while (cause != null && !(cause instanceof NullValueException)) {
            cause = cause.getCause();
        }
        Assert.assertNotNull(cause, "NullValueException is not in the cause chain of " + exception);
        Assert.assertEquals(cause.getMessage(), "Column int64 has null value and it cannot be cast to long");
    }

    @Test(groups = {"integration"})
    public void testReadNullValueIntoBoxedPojoField() {
        TableSchema schema = client.getTableSchemaFromQuery(NULL_VALUE_SQL);
        client.register(DTOForNullBoxedTests.class, schema);

        Assert.assertEquals(client.queryAll(NULL_VALUE_SQL, DTOForNullBoxedTests.class, schema),
                Collections.singletonList(new DTOForNullBoxedTests(1, null, 777L)));
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForUInt64BoxedTests {
        private int rowId;
        private BigInteger u64;
        private long trailing;
    }

    private static final String UINT64_PRIMITIVES_SQL =
            "SELECT toInt32(number) AS rowId" +
                    ", toUInt64(100) AS asByte" +
                    ", toUInt64(30000) AS asShort" +
                    ", toUInt64(2000000000) AS asInt" +
                    ", toUInt64(18446744073709551615) AS asLong" +
                    ", toUInt64(5) AS asFloat" +
                    ", toUInt64(7) AS asDouble" +
                    ", toUInt64(number) AS asBoolean" +
                    ", toUInt64(65) AS asChar" +
                    ", toInt64(777) AS trailing FROM numbers(2)";

    private static final String UINT64_BOXED_SQL =
            "SELECT toInt32(1) AS rowId, toUInt64(18446744073709551615) AS u64, toInt64(777) AS trailing";

    @Test(groups = {"integration"})
    public void testReadUInt64IntoPrimitivePojoFields() {
        TableSchema schema = client.getTableSchemaFromQuery(UINT64_PRIMITIVES_SQL);
        client.register(DTOForUInt64PrimitiveTests.class, schema);

        List<DTOForUInt64PrimitiveTests> rows =
                client.queryAll(UINT64_PRIMITIVES_SQL, DTOForUInt64PrimitiveTests.class, schema);

        Assert.assertEquals(rows, Arrays.asList(
                new DTOForUInt64PrimitiveTests(0, (byte) 100, (short) 30000, 2000000000, -1L, 5f, 7d, false, 'A', 777L),
                new DTOForUInt64PrimitiveTests(1, (byte) 100, (short) 30000, 2000000000, -1L, 5f, 7d, true, 'A', 777L)));
        Assert.assertEquals(Long.toUnsignedString(rows.get(0).getAsLong()), "18446744073709551615");
    }

    @Test(groups = {"integration"})
    public void testReadUInt64IntoBoxedPojoField() {
        TableSchema schema = client.getTableSchemaFromQuery(UINT64_BOXED_SQL);
        client.register(DTOForUInt64BoxedTests.class, schema);

        Assert.assertEquals(client.queryAll(UINT64_BOXED_SQL, DTOForUInt64BoxedTests.class, schema),
                Collections.singletonList(new DTOForUInt64BoxedTests(1,
                        new BigInteger("18446744073709551615"), 777L)));
    }

    @Test(groups = {"integration"})
    public void testDynamicExtraWireTypes() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        List<GenericRecord> arrRecords = client.queryAll(
                "SELECT [1::Int32::Dynamic, 'x'::Dynamic]::Array(Dynamic)::Dynamic AS val, 42::Int32 AS tail");
        Assert.assertEquals(arrRecords.size(), 1);
        Assert.assertEquals(arrRecords.get(0).getObjectArray("val"), new Object[] {1, "x"});
        Assert.assertEquals(arrRecords.get(0).getInteger("tail"), 42);

        List<GenericRecord> tupleRecords = client.queryAll(
                "SELECT (1, 'a', 2)::Tuple(`A0_` Int32, `a-b` String, `c` Int32)::Dynamic AS val, 42::Int32 AS tail");
        Assert.assertEquals(tupleRecords.size(), 1);
        Assert.assertEquals(tupleRecords.get(0).getObject("val"), new Object[] {1, "a", 2});
        Assert.assertEquals(tupleRecords.get(0).getInteger("tail"), 42);
    }

    @Test(groups = {"integration"})
    public void testFixedStringOverBufferLength() throws Exception {
        String longPrefix = StringUtils.repeat('a', 1500);
        String expected = longPrefix + StringUtils.repeat('\0', 2048 - longPrefix.length());
        List<GenericRecord> records = client.queryAll(
                "SELECT toFixedString('" + longPrefix + "', 2048) AS fs, 42::Int32 AS tail");
        Assert.assertEquals(records.size(), 1);
        Assert.assertEquals(records.get(0).getString("fs"), expected);
        Assert.assertEquals(records.get(0).getInteger("tail"), 42);
    }

    @Test(groups = {"integration"})
    public void testArrayOfGeometryRead() throws Exception {
        if (isVersionMatch("(,25.10]")) {
            return;
        }
        List<GenericRecord> records = client.queryAll(
                "SELECT [CAST(CAST((1.0, 2.0), 'Point'), 'Geometry'), "
                        + "CAST(CAST([(0.0, 0.0), (1.0, 1.0)], 'Ring'), 'Geometry')]::Array(Geometry) AS geoms, "
                        + "42::Int32 AS tail SETTINGS allow_suspicious_variant_types = 1");
        Assert.assertEquals(records.size(), 1);
        Object[] geoms = records.get(0).getObjectArray("geoms");
        Assert.assertEquals(geoms.length, 2);
        assertGeometryValue(geoms[0], new double[] {1D, 2D});
        assertGeometryValue(geoms[1], new double[][] {{0D, 0D}, {1D, 1D}});
        Assert.assertEquals(records.get(0).getInteger("tail"), 42);
    }

    @Test(groups = {"integration"})
    public void testJsonEmptyAndNullPaths() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        final String table = "test_json_empty_and_null_paths";
        CommandSettings jsonSettings = (CommandSettings) new CommandSettings()
                .serverSetting("enable_json_type", "1")
                .serverSetting("allow_experimental_json_type", "1");

        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table, "rowId Int32", "j JSON(a Nullable(Int32), b String)", "tail Int32"),
                jsonSettings).get().close();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES "
                        + "(1, '{}', 10), "
                        + "(2, '{\"a\": null, \"b\": \"ok\", \"dynNull\": null, \"dyn_A0\": 5}', 20)",
                jsonSettings).get().close();

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(records.size(), 2);

        Map<String, Object> row1 = (Map<String, Object>) records.get(0).getObject("j");
        Assert.assertEquals(records.get(0).getInteger("tail"), 10);
        Assert.assertNull(row1.get("a"));
        Assert.assertEquals(row1.get("b"), "");

        Map<String, Object> row2 = (Map<String, Object>) records.get(1).getObject("j");
        Assert.assertEquals(records.get(1).getInteger("tail"), 20);
        Assert.assertNull(row2.get("a"));
        Assert.assertEquals(row2.get("b"), "ok");
        Assert.assertFalse(row2.containsKey("dynNull"));
        Assert.assertEquals(row2.get("dyn_A0"), 5L);
    }

    @Test(groups = {"integration"})
    public void testVariantGeoGetString() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }
        List<GenericRecord> records = client.queryAll(
                "SELECT "
                        + "CAST(CAST((1.0, 2.0), 'Point') AS Variant(Int32, Point)) AS vp, "
                        + "CAST(CAST([(0.0, 0.0), (1.0, 1.0)], 'Ring') AS Variant(Int32, Ring)) AS vr, "
                        + "CAST(CAST([[(0.0, 0.0), (1.0, 0.0)]], 'MultiLineString') AS Variant(Int32, MultiLineString)) AS vml, "
                        + "CAST(CAST([[[(0.0, 0.0), (1.0, 0.0), (0.0, 1.0)]]], 'MultiPolygon') AS Variant(Int32, MultiPolygon)) AS vmpg, "
                        + "42::Int32 AS tail "
                        + "SETTINGS allow_experimental_variant_type = 1");
        Assert.assertEquals(records.size(), 1);
        GenericRecord row = records.get(0);
        Assert.assertEquals(row.getString("vp"), "(1.0,2.0)");
        Assert.assertEquals(row.getString("vr"), "[(0.0,0.0),(1.0,1.0)]");
        Assert.assertEquals(row.getString("vml"), "[[(0.0,0.0),(1.0,0.0)]]");
        Assert.assertEquals(row.getString("vmpg"), "[[[(0.0,0.0),(1.0,0.0),(0.0,1.0)]]]");
        Assert.assertEquals(row.getInteger("tail"), 42);

        try (Client listClient = newClient()
                .typeHintMapping(Collections.singletonMap(ClickHouseDataType.Array, List.class))
                .build()) {
            List<GenericRecord> listRows = listClient.queryAll("SELECT [10, 20]::Array(Int32) AS arr");
            Assert.assertEquals(listRows.size(), 1);
            Assert.assertEquals(listRows.get(0).getString("arr"), "[10, 20]");
        }
    }

    @Test(groups = {"integration"})
    public void testInsertDurationToIntervalDayAndPrimitiveGeoArrays() throws Exception {
        if (!isVersionMatch("(,24.8]")) {
            final String intervalTable = "test_variant_duration_interval_day";
            client.execute("DROP TABLE IF EXISTS " + intervalTable).get();
            client.execute("CREATE TABLE " + intervalTable + " (rowId Int64, field Variant(String, IntervalDay)) ORDER BY ()",
                    (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1")).get();
            waitForTableOnAllReplicas(client, intervalTable);
            client.register(DTOForVariantPrimitivesTests.class, client.getTableSchema(intervalTable));
            client.insert(intervalTable, Collections.singletonList(
                    new DTOForVariantPrimitivesTests(1, Duration.ofDays(3)))).get().close();

            List<GenericRecord> rows = client.queryAll("SELECT * FROM " + intervalTable);
            Assert.assertEquals(rows.size(), 1);
            Assert.assertEquals(rows.get(0).getTemporalAmount("field"), Period.ofDays(3));
        }

        if (!isVersionMatch("(,25.10]")) {
            final String geoTable = "test_geometry_primitive_arrays";
            CommandSettings geoSettings = (CommandSettings) new CommandSettings()
                    .serverSetting("allow_suspicious_variant_types", "1");
            Object[] expectedValues = new Object[] {
                    new double[] {1D, 2D},
                    new double[][] {{1D, 2D}, {3D, 4D}, {1D, 2D}},
                    new double[][][] {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                    new double[][][][] {{{{1D, 2D}, {3D, 4D}, {1D, 2D}}}}
            };
            client.execute("DROP TABLE IF EXISTS " + geoTable).get().close();
            client.execute(tableDefinition(geoTable, "rowId Int32", "geom Geometry"), geoSettings).get().close();
            waitForTableOnAllReplicas(client, geoTable);
            client.register(DTOForGeometryTests.class, client.getTableSchema(geoTable));

            List<DTOForGeometryTests> data = new ArrayList<>();
            for (int i = 0; i < expectedValues.length; i++) {
                data.add(new DTOForGeometryTests(i, expectedValues[i]));
            }
            client.insert(geoTable, data).get().close();

            List<GenericRecord> records = client.queryAll("SELECT * FROM " + geoTable + " ORDER BY rowId");
            Assert.assertEquals(records.size(), expectedValues.length);
            for (GenericRecord record : records) {
                assertGeometryValue(record.getObject("geom"), expectedValues[record.getInteger("rowId")]);
            }
        }
    }

    private enum SampleEnum {
        FIRST,
        SECOND
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForJavaEnumAndTemporalTypes {
        private int rowId;
        private SampleEnum e8;
        private SampleEnum e16;
        private OffsetDateTime dOffset;
        private ZonedDateTime d32Zoned;
        private java.sql.Timestamp dtTs;
        private Instant dtInstant;
        private java.sql.Timestamp dt64Ts;
        private Instant dt64Instant;
        private long trailing;
    }

    @Test(groups = {"integration"})
    public void testInsertJavaEnumAndTemporalTypes() throws Exception {
        final String table = "test_java_enum_and_temporal_types";
        client.execute("DROP TABLE IF EXISTS " + table).get().close();
        client.execute(tableDefinition(table,
                "rowId Int32",
                "e8 Enum8('FIRST' = 0, 'SECOND' = 1)",
                "e16 Enum16('FIRST' = 0, 'SECOND' = 1)",
                "dOffset Date",
                "d32Zoned Date32",
                "dtTs DateTime('UTC')",
                "dtInstant DateTime('UTC')",
                "dt64Ts DateTime64(3, 'UTC')",
                "dt64Instant DateTime64(3, 'UTC')",
                "trailing Int64")).get().close();
        waitForTableOnAllReplicas(client, table);
        client.register(DTOForJavaEnumAndTemporalTypes.class, client.getTableSchema(table));

        Instant inst = Instant.parse("2025-07-15T12:34:56.789Z");
        ZonedDateTime zdt = ZonedDateTime.ofInstant(inst, ZoneOffset.UTC);
        OffsetDateTime odt = OffsetDateTime.ofInstant(inst, ZoneOffset.UTC);
        java.sql.Timestamp ts = java.sql.Timestamp.valueOf("2025-07-15 12:34:56.789");
        DTOForJavaEnumAndTemporalTypes input = new DTOForJavaEnumAndTemporalTypes(
                1, SampleEnum.SECOND, SampleEnum.FIRST, odt, zdt, ts, inst, ts, inst, 777L);
        client.insert(table, Collections.singletonList(input)).get().close();

        List<GenericRecord> rows = client.queryAll("SELECT * FROM " + table + " ORDER BY rowId");
        Assert.assertEquals(rows.size(), 1);
        GenericRecord row = rows.get(0);
        Assert.assertEquals(row.getString("e8"), "SECOND");
        Assert.assertEquals(row.getString("e16"), "FIRST");
        Assert.assertEquals(row.getLocalDate("dOffset"), LocalDate.of(2025, 7, 15));
        Assert.assertEquals(row.getLocalDate("d32Zoned"), LocalDate.of(2025, 7, 15));
        Assert.assertEquals(row.getInstant("dtTs"), Instant.parse("2025-07-15T12:34:56Z"));
        Assert.assertEquals(row.getInstant("dtInstant"), Instant.parse("2025-07-15T12:34:56Z"));
        Assert.assertEquals(row.getInstant("dt64Ts"), inst);
        Assert.assertEquals(row.getInstant("dt64Instant"), inst);
        Assert.assertEquals(row.getLong("trailing"), 777L);
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class DTOForWidenedPrimitives {
        private int rowId;
        private byte i32ToByte;
        private short i32ToShort;
        private char i32ToChar;
        private float i32ToFloat;
        private double i32ToDouble;
        private int i64ToInt;
        private float i64ToFloat;
        private double i64ToDouble;
        private int f32ToInt;
        private long f32ToLong;
        private double f32ToDouble;
        private int f64ToInt;
        private long f64ToLong;
        private float f64ToFloat;
        private long trailing;
    }

    @Test(groups = {"integration"})
    public void testReadWidenedPrimitivePojoFields() {
        String sql = "SELECT toInt32(1) AS rowId"
                + ", toInt32(65) AS i32ToByte"
                + ", toInt32(66) AS i32ToShort"
                + ", toInt32(67) AS i32ToChar"
                + ", toInt32(68) AS i32ToFloat"
                + ", toInt32(69) AS i32ToDouble"
                + ", toInt64(70) AS i64ToInt"
                + ", toInt64(71) AS i64ToFloat"
                + ", toInt64(72) AS i64ToDouble"
                + ", toFloat32(73) AS f32ToInt"
                + ", toFloat32(74) AS f32ToLong"
                + ", toFloat32(75) AS f32ToDouble"
                + ", toFloat64(76) AS f64ToInt"
                + ", toFloat64(77) AS f64ToLong"
                + ", toFloat64(78) AS f64ToFloat"
                + ", toInt64(777) AS trailing";
        TableSchema schema = client.getTableSchemaFromQuery(sql);
        client.register(DTOForWidenedPrimitives.class, schema);

        List<DTOForWidenedPrimitives> rows = client.queryAll(sql, DTOForWidenedPrimitives.class, schema);
        Assert.assertEquals(rows, Collections.singletonList(new DTOForWidenedPrimitives(
                1, (byte) 65, (short) 66, 'C', 68f, 69d,
                70, 71f, 72d,
                73, 74L, 75d,
                76, 77L, 78f, 777L)));
    }

    public static String tableDefinition(String table, String... columns) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE " + table + " ( ");
        Arrays.stream(columns).forEach(s -> {
            sb.append(s).append(", ");
        });
        sb.setLength(sb.length() - 2);
        sb.append(") ORDER BY ()");
        return sb.toString();
    }

    private static void assertGeometryValue(Object actual, Object expected) {
        Assert.assertNotNull(actual);
        Assert.assertEquals(actual.getClass(), expected.getClass());

        if (expected instanceof double[]) {
            Assert.assertEquals((double[]) actual, (double[]) expected);
        } else if (expected instanceof double[][]) {
            Assert.assertTrue(Arrays.deepEquals((double[][]) actual, (double[][]) expected));
        } else if (expected instanceof double[][][]) {
            Assert.assertTrue(Arrays.deepEquals((double[][][]) actual, (double[][][]) expected));
        } else if (expected instanceof double[][][][]) {
            Assert.assertTrue(Arrays.deepEquals((double[][][][]) actual, (double[][][][]) expected));
        } else {
            Assert.fail("Unexpected geometry type: " + expected.getClass());
        }
    }

    private boolean isVersionMatch(String versionExpression) {
        List<GenericRecord> serverVersion = client.queryAll("SELECT version()");
        return ClickHouseVersion.of(serverVersion.get(0).getString(1)).check(versionExpression);
    }

    private Client.Builder newClient() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        Client.Builder builder = new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isCloud())
                .setUsername(ClickHouseServerForTest.getUsername())
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .compressClientRequest(useClientCompression)
                .useHttpCompression(useHttpCompression)
                .serverSetting(ServerSettings.WAIT_END_OF_QUERY, "1")
                .serverSetting(ServerSettings.WAIT_ASYNC_INSERT, "1");
        readYourWritesSettings().forEach(builder::serverSetting);
        return builder;
    }
}
