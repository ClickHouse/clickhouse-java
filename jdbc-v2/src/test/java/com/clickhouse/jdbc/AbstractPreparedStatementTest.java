package com.clickhouse.jdbc;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.testdata.DataTypeGenerator;
import com.clickhouse.client.testdata.GenerateTestDataSet;
import com.clickhouse.client.testdata.GenerateTestDataSet.DataSetEntry;
import com.clickhouse.client.testdata.TestDataSet;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.ClickHouseVersion;
import com.clickhouse.data.Tuple;
import com.clickhouse.jdbc.internal.JdbcUtils;
import com.clickhouse.jdbc.internal.SqlParserFacade;
import org.apache.commons.lang3.RandomStringUtils;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.sound.sampled.AudioFormat;
import javax.sound.sampled.AudioInputStream;
import javax.sql.rowset.serial.SerialBlob;
import javax.sql.rowset.serial.SerialClob;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.StringReader;
import java.net.URI;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLType;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.regex.Pattern;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

/**
 * Shared integration test suite for {@link PreparedStatement} implementations.
 */
@Test(groups = {"integration"})
public abstract class AbstractPreparedStatementTest extends JdbcIntegrationTest {

    private static final Instant MAX_UNIX_NANO_INSTANT = Instant.ofEpochSecond(0, Long.MAX_VALUE);
    private static final Pattern TIME_DATASET_TYPE = Pattern.compile("(^|[(, ])Time(64)?\\b");
    private static final Pattern FLOAT32_TYPE = Pattern.compile("\\bFloat32\\b");
    private static final Pattern FLOAT_OR_GEO_TYPE = Pattern.compile(
            "\\b(Float32|Float64|Point|Ring|LineString|Polygon|MultiLineString|MultiPolygon)\\b");
    /** a type whose values are BFloat16 numbers only */
    private static final Pattern BFLOAT16_VALUES_TYPE = Pattern.compile(
            "(Nullable\\(|Array\\()*(BFloat16|QBit\\(BFloat16, \\d+(, \\d+)?\\))\\)*");
    /** one BFloat16 step in the bits of the Float32 value */
    private static final int BFLOAT16_STEP_BITS = 0x10000;
    private static final Pattern FLOAT_TOKEN = Pattern.compile("^-?(?:\\d+(?:\\.\\d+)?(?:[eE][+-]?\\d+)?|inf|nan)");

    private static final String KNOWN_ISSUE_TIME_FRACTIONAL_SECONDS =
            "Time: Duration is encoded with 9 fractional digits, which ClickHouse Time rejects";
    private static final String KNOWN_ISSUE_DATETIME64_OVERFLOW =
            "DateTime64: fromUnixTimestamp64Nano(Int64) overflows timestamps after 2262-04-11T23:47:16.854775807Z";

    private final Set<String> testedCatalogTypes = ConcurrentHashMap.newKeySet();
    /** QBit types that the server version does not have: they count as executed for the known issue check */
    private final Set<String> unsupportedQBitCatalogTypes = ConcurrentHashMap.newKeySet();
    private final Set<String> matchedCatalogKnownIssues = ConcurrentHashMap.newKeySet();

    /**
     * The server parses decimal float literals in {@code VALUES} inexactly (subnormal values can underflow to zero and
     * some values shift by 1 ULP) before 26.7, and from 26.7 when {@code precise_float_parsing} is off for the
     * connection that inserts the rows. The setting is on by default from 26.7, but a server can turn it off (the
     * ClickHouse Cloud service of cloud.yml has it off).
     */
    private boolean hasLegacyFloatLiteralParsing(Connection conn) throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check("(,26.7)")) {
            return true;
        }
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT toUInt8(getSetting('precise_float_parsing'))")) {
            assertTrue(rs.next());
            return rs.getInt(1) == 0;
        }
    }

    protected void configureConnectionProperties(Properties properties) {
    }

    protected abstract Class<? extends PreparedStatementImpl> expectedPreparedStatementClass();

    protected abstract String tablePrefix();

    @Override
    public Connection getJdbcConnection(Properties properties) throws SQLException {
        Properties merged = new Properties();
        configureConnectionProperties(merged);
        if (properties != null) {
            merged.putAll(properties);
        }
        return super.getJdbcConnection(merged);
    }

    protected Connection getDefaultJdbcConnection(Properties properties) throws SQLException {
        return super.getJdbcConnection(properties);
    }

    /**
     * {@code Variant} data sets are left out: only the client-v2 readers are tested with them.
     */
    private static boolean isInsertedCatalogDataSet(DataSetEntry entry) {
        return entry.isStorable() && !entry.getClickHouseType().startsWith("Variant(");
    }

    @DataProvider
    protected Object[][] catalogDataSetEntries() {
        return GenerateTestDataSet.readDataSetIndex().stream()
                .filter(AbstractPreparedStatementTest::isInsertedCatalogDataSet)
                .map(entry -> new Object[]{entry})
                .toArray(Object[][]::new);
    }

    @Test(dataProvider = "catalogDataSetEntries", groups = {"integration"})
    public void testInsertCatalogDataSet(DataSetEntry entry) throws Exception {
        if (TIME_DATASET_TYPE.matcher(entry.getType()).find()
                && ClickHouseVersion.of(getServerVersion()).check("(,25.5]")) {
            throw new SkipException("Time and Time64 types require ClickHouse 25.6+");
        }
        String qbitVersion = GenerateTestDataSet.getQBitMinServerVersion(entry.getType());
        if (qbitVersion != null && ClickHouseVersion.of(getServerVersion()).isOlderThan(qbitVersion)) {
            unsupportedQBitCatalogTypes.add(entry.getType());
            throw new SkipException(entry.getType() + " requires ClickHouse " + qbitVersion + "+");
        }

        DataTypeGenerator generator = GenerateTestDataSet.parseType(entry.getType());
        TestDataSet dataSet = TestDataSet.of(generator);
        String expectedTsv = readResourceAsLatin1("/datasets/" + entry.getName() + ".tsv");
        ClickHouseColumn valueCol = ClickHouseColumn.of("value", entry.getClickHouseType());
        String table = tablePrefix() + "cat_" + entry.getName();

        Properties props = new Properties();
        props.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "false");
        props.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        for (Map.Entry<String, String> setting : dataSet.getRequiredSettings().entrySet()) {
            props.setProperty(DriverProperties.serverSetting(setting.getKey()), setting.getValue());
        }

        String insertSql = "INSERT INTO " + table + " (`id`, `value`) VALUES (?, ?)";

        try (Connection conn = getJdbcConnection(props);
             Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            st.execute(dataSet.getCreateTableSql(table, null, isCluster()));
            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = conn.prepareStatement(insertSql)) {
                    assertEquals(ps.getClass(), expectedPreparedStatementClass());
                    for (Object[] row : dataSet.getRows()) {
                        ps.setInt(1, ((Integer) row[0]).intValue());
                        ps.setObject(2, adaptDataSetValue(conn, row[1], valueCol));
                        ps.addBatch();
                    }
                    int[] batchResult = ps.executeBatch();
                    assertEquals(batchResult.length, dataSet.getRows().size());
                } catch (SQLException e) {
                    if ("Time".equals(entry.getType())
                            && e.getMessage() != null
                            && e.getMessage().contains("Cannot parse string")
                            && e.getMessage().contains("as Time")) {
                        matchedCatalogKnownIssues.add(KNOWN_ISSUE_TIME_FRACTIONAL_SECONDS);
                        testedCatalogTypes.add(entry.getType());
                        return;
                    }
                    throw e;
                }

                Client client = conn.unwrap(ConnectionImpl.class).getClient();
                String actualTsv = readTableAsTsv(client, table, dataSet.getRequiredSettings());
                assertCatalogTsvRowsEqual(conn, entry.getType(), dataSet.getRows(), expectedTsv, actualTsv);
                testedCatalogTypes.add(entry.getType());
            } finally {
                st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            }
        }
    }

    @Test(groups = {"integration"}, dependsOnMethods = "testInsertCatalogDataSet", alwaysRun = true)
    public void testCatalogKnownIssuesAreCurrent() {
        List<String> insertedTypes = new ArrayList<>();
        for (DataSetEntry entry : GenerateTestDataSet.readDataSetIndex()) {
            if (isInsertedCatalogDataSet(entry)) {
                insertedTypes.add(entry.getType());
            }
        }
        Set<String> executedTypes = new HashSet<>(testedCatalogTypes);
        executedTypes.addAll(unsupportedQBitCatalogTypes);
        if (!executedTypes.containsAll(insertedTypes)) {
            throw new SkipException("Not all catalog datasets were executed");
        }
        List<String> resolved = new ArrayList<>();
        for (String issue : Arrays.asList(KNOWN_ISSUE_TIME_FRACTIONAL_SECONDS, KNOWN_ISSUE_DATETIME64_OVERFLOW)) {
            if (!matchedCatalogKnownIssues.contains(issue)) {
                resolved.add(issue);
            }
        }
        assertTrue(resolved.isEmpty(),
                "Known issues no longer reproduce; remove them from AbstractPreparedStatementTest:\n  "
                        + String.join("\n  ", resolved));
    }

    @Test(groups = {"integration"})
    public void testInsertMultiColumnDataSet() throws Exception {
        TestDataSet dataSet = TestDataSet.builder()
                .column("c_int8", GenerateTestDataSet.parseType("Int8"))
                .column("c_int16", GenerateTestDataSet.parseType("Int16"))
                .column("c_int32", GenerateTestDataSet.parseType("Int32"))
                .column("c_int64", GenerateTestDataSet.parseType("Int64"))
                .column("c_float32", GenerateTestDataSet.parseType("Float32"))
                .column("c_dec", GenerateTestDataSet.parseType("Decimal(18, 6)"))
                .column("c_bool", GenerateTestDataSet.parseType("Bool"))
                .column("c_str", GenerateTestDataSet.parseType("String"))
                .column("c_bin", GenerateTestDataSet.parseType("BinaryString"))
                .column("c_null_str", GenerateTestDataSet.parseType("Nullable(String)"))
                .column("c_date", GenerateTestDataSet.parseType("Date"))
                .column("c_dt", GenerateTestDataSet.parseType("DateTime('America/New_York')"))
                .column("c_dt64", GenerateTestDataSet.parseType("DateTime64(9, 'Asia/Kolkata')"))
                .column("c_uuid", GenerateTestDataSet.parseType("UUID"))
                .column("c_ipv6", GenerateTestDataSet.parseType("IPv6"))
                .column("c_enum", GenerateTestDataSet.parseType("Enum16"))
                .column("c_arr", GenerateTestDataSet.parseType("Array(Nullable(String))"))
                .column("c_tup", GenerateTestDataSet.parseType("Tuple(a Int64, b Nullable(String), c Array(UInt8))"))
                .column("c_map", GenerateTestDataSet.parseType("Map(String, Int32)"))
                .column("c_tail", GenerateTestDataSet.parseType("Float64"))
                .build();

        List<ClickHouseColumn> valueCols = new ArrayList<>();
        StringJoiner colNames = new StringJoiner(", ");
        StringJoiner placeholders = new StringJoiner(", ");
        colNames.add("`id`");
        placeholders.add("?");
        for (Map.Entry<String, DataTypeGenerator> col : dataSet.getColumns().entrySet()) {
            valueCols.add(ClickHouseColumn.of(col.getKey(), col.getValue().getType()));
            colNames.add("`" + col.getKey() + "`");
            placeholders.add("?");
        }

        String table = tablePrefix() + "cat_multi_col";
        Properties props = new Properties();
        props.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "false");
        props.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        for (Map.Entry<String, String> setting : dataSet.getRequiredSettings().entrySet()) {
            props.setProperty(DriverProperties.serverSetting(setting.getKey()), setting.getValue());
        }

        String insertSql = "INSERT INTO " + table + " (" + colNames + ") VALUES (" + placeholders + ")";
        List<Object[]> rows = dataSet.getRows();
        int batchSplit = Math.max(1, rows.size() - 5);

        try (Connection conn = getJdbcConnection(props);
             Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            st.execute(dataSet.getCreateTableSql(table, null, isCluster()));
            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = conn.prepareStatement(insertSql)) {
                    assertEquals(ps.getClass(), expectedPreparedStatementClass());
                    for (int r = 0; r < batchSplit; r++) {
                        Object[] row = rows.get(r);
                        ps.setInt(1, ((Integer) row[0]).intValue());
                        for (int c = 0; c < valueCols.size(); c++) {
                            setTypedParameter(conn, ps, c + 2, row[c + 1], valueCols.get(c));
                        }
                        ps.addBatch();
                    }
                    int[] batchResult = ps.executeBatch();
                    assertEquals(batchResult.length, batchSplit);

                    for (int r = batchSplit; r < rows.size(); r++) {
                        Object[] row = rows.get(r);
                        ps.setInt(1, ((Integer) row[0]).intValue());
                        for (int c = 0; c < valueCols.size(); c++) {
                            setTypedParameter(conn, ps, c + 2, row[c + 1], valueCols.get(c));
                        }
                        assertEquals(ps.executeUpdate(), 1);
                    }
                }

                Client client = conn.unwrap(ConnectionImpl.class).getClient();
                String actualTsv = readTableAsTsv(client, table, dataSet.getRequiredSettings());
                List<String> columnTypes = new ArrayList<>(valueCols.size() + 1);
                columnTypes.add("Int32");
                for (DataTypeGenerator col : dataSet.getColumns().values()) {
                    columnTypes.add(col.getType());
                }
                assertTsvRowsEqual(conn, "multi-column dataset", columnTypes, dataSet.getTsv(), actualTsv);
            } finally {
                st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            }
        }
    }

    private static void setTypedParameter(Connection conn, PreparedStatement ps, int index,
                                          Object value, ClickHouseColumn column) throws SQLException {
        Object adapted = adaptDataSetValue(conn, value, column);
        if (adapted == null) {
            ps.setNull(index, Types.OTHER);
        } else if (adapted instanceof Boolean) {
            ps.setBoolean(index, ((Boolean) adapted).booleanValue());
        } else if (adapted instanceof Byte) {
            ps.setByte(index, ((Byte) adapted).byteValue());
        } else if (adapted instanceof Short) {
            ps.setShort(index, ((Short) adapted).shortValue());
        } else if (adapted instanceof Integer) {
            ps.setInt(index, ((Integer) adapted).intValue());
        } else if (adapted instanceof Long) {
            ps.setLong(index, ((Long) adapted).longValue());
        } else if (adapted instanceof Float) {
            ps.setFloat(index, ((Float) adapted).floatValue());
        } else if (adapted instanceof Double) {
            ps.setDouble(index, ((Double) adapted).doubleValue());
        } else if (adapted instanceof java.math.BigDecimal) {
            ps.setBigDecimal(index, (java.math.BigDecimal) adapted);
        } else if (adapted instanceof String) {
            ps.setString(index, (String) adapted);
        } else if (adapted instanceof byte[]) {
            ps.setBytes(index, (byte[]) adapted);
        } else if (adapted instanceof Array) {
            ps.setArray(index, (Array) adapted);
        } else {
            ps.setObject(index, adapted);
        }
    }

    private static String readResourceAsLatin1(String resourcePath) throws Exception {
        try (InputStream in = GenerateTestDataSet.class.getResourceAsStream(resourcePath)) {
            assertNotNull(in, "Missing dataset resource: " + resourcePath);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) >= 0) {
                out.write(buf, 0, n);
            }
            return new String(out.toByteArray(), StandardCharsets.ISO_8859_1);
        }
    }

    private static Object adaptDataSetValue(Connection conn, Object value, ClickHouseColumn column)
            throws SQLException {
        if (value == null) {
            return null;
        }
        ClickHouseDataType type = column.getDataType();
        if (type == ClickHouseDataType.Point && value instanceof double[]) {
            double[] p = (double[]) value;
            return new Tuple(p[0], p[1]);
        }
        if ((type == ClickHouseDataType.Ring || type == ClickHouseDataType.LineString)
                && value instanceof double[][]) {
            return conn.createArrayOf("Array(Point)", box2d((double[][]) value));
        }
        if ((type == ClickHouseDataType.Polygon || type == ClickHouseDataType.MultiLineString)
                && value instanceof double[][][]) {
            return conn.createArrayOf("Array(Array(Point))", box3d((double[][][]) value));
        }
        if (type == ClickHouseDataType.MultiPolygon && value instanceof double[][][][]) {
            return conn.createArrayOf("Array(Array(Array(Point)))", box4d((double[][][][]) value));
        }
        if (type == ClickHouseDataType.Nested && value instanceof List) {
            List<?> rows = (List<?>) value;
            List<ClickHouseColumn> nestedCols = column.getNestedColumns();
            List<Tuple> adapted = new ArrayList<>(rows.size());
            for (Object item : rows) {
                List<?> fields = (List<?>) item;
                Object[] elements = new Object[fields.size()];
                for (int i = 0; i < fields.size(); i++) {
                    elements[i] = i < nestedCols.size()
                            ? adaptDataSetValue(conn, fields.get(i), nestedCols.get(i))
                            : fields.get(i);
                }
                adapted.add(new Tuple(elements));
            }
            return adapted;
        }
        if (type == ClickHouseDataType.Tuple && value instanceof List) {
            List<?> list = (List<?>) value;
            List<ClickHouseColumn> nested = column.getNestedColumns();
            Object[] elements = new Object[list.size()];
            for (int i = 0; i < list.size(); i++) {
                elements[i] = i < nested.size()
                        ? adaptDataSetValue(conn, list.get(i), nested.get(i))
                        : list.get(i);
            }
            return new Tuple(elements);
        }
        if (type == ClickHouseDataType.Array && value instanceof List && !column.getNestedColumns().isEmpty()) {
            ClickHouseColumn elemCol = column.getNestedColumns().get(0);
            List<?> list = (List<?>) value;
            List<Object> adapted = new ArrayList<>(list.size());
            for (Object el : list) {
                adapted.add(adaptDataSetValue(conn, el, elemCol));
            }
            return adapted;
        }
        if (type == ClickHouseDataType.Map && value instanceof Map && column.getNestedColumns().size() == 2) {
            ClickHouseColumn keyCol = column.getNestedColumns().get(0);
            ClickHouseColumn valCol = column.getNestedColumns().get(1);
            Map<Object, Object> adapted = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                adapted.put(
                        adaptDataSetValue(conn, entry.getKey(), keyCol),
                        adaptDataSetValue(conn, entry.getValue(), valCol));
            }
            return adapted;
        }
        return value;
    }

    private static Double[][] box2d(double[][] value) {
        Double[][] result = new Double[value.length][];
        for (int i = 0; i < value.length; i++) {
            result[i] = new Double[value[i].length];
            for (int j = 0; j < value[i].length; j++) {
                result[i][j] = value[i][j];
            }
        }
        return result;
    }

    private static Double[][][] box3d(double[][][] value) {
        Double[][][] result = new Double[value.length][][];
        for (int i = 0; i < value.length; i++) {
            result[i] = box2d(value[i]);
        }
        return result;
    }

    private static Double[][][][] box4d(double[][][][] value) {
        Double[][][][] result = new Double[value.length][][][];
        for (int i = 0; i < value.length; i++) {
            result[i] = box3d(value[i]);
        }
        return result;
    }

    private static String readTableAsTsv(Client client, String table, Map<String, String> settings) throws Exception {
        QuerySettings querySettings = new QuerySettings().setFormat(ClickHouseFormat.TabSeparated);
        settings.forEach(querySettings::serverSetting);
        try (QueryResponse response = client.query("SELECT * FROM " + table + " ORDER BY id", querySettings)
                .get(60, TimeUnit.SECONDS);
             InputStream in = response.getInputStream()) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) >= 0) {
                out.write(buf, 0, n);
            }
            return new String(out.toByteArray(), StandardCharsets.ISO_8859_1);
        }
    }

    private void assertCatalogTsvRowsEqual(Connection conn, String typeName, List<Object[]> rows,
                                           String expectedTsv, String actualTsv) throws SQLException {
        if (expectedTsv.equals(actualTsv)) {
            return;
        }
        boolean legacyFloatParsing = hasLegacyFloatLiteralParsing(conn);
        List<String> columnTypes = Arrays.asList("Int32", typeName);
        String[] expectedLines = expectedTsv.split("\n", -1);
        String[] actualLines = actualTsv.split("\n", -1);
        assertEquals(actualLines.length, expectedLines.length, typeName + ": row count mismatch");
        for (int i = 0; i < expectedLines.length; i++) {
            if (!actualLines[i].equals(expectedLines[i])) {
                if (i < rows.size() && rows.get(i)[1] instanceof ZonedDateTime
                        && ((ZonedDateTime) rows.get(i)[1]).toInstant().isAfter(MAX_UNIX_NANO_INSTANT)) {
                    matchedCatalogKnownIssues.add(KNOWN_ISSUE_DATETIME64_OVERFLOW);
                    continue;
                }
                if (legacyFloatParsing && matchesWithinOneUlp(columnTypes, expectedLines[i], actualLines[i])) {
                    continue;
                }
                assertEquals(actualLines[i], expectedLines[i], typeName + ": mismatch at row " + i);
            }
        }
    }

    private void assertTsvRowsEqual(Connection conn, String suiteName, List<String> columnTypes,
                                    String expectedTsv, String actualTsv) throws SQLException {
        if (expectedTsv.equals(actualTsv)) {
            return;
        }
        boolean legacyFloatParsing = hasLegacyFloatLiteralParsing(conn);
        String[] expectedLines = expectedTsv.split("\n", -1);
        String[] actualLines = actualTsv.split("\n", -1);
        assertEquals(actualLines.length, expectedLines.length, suiteName + ": row count mismatch");
        for (int i = 0; i < expectedLines.length; i++) {
            if (!actualLines[i].equals(expectedLines[i])) {
                if (legacyFloatParsing && matchesWithinOneUlp(columnTypes, expectedLines[i], actualLines[i])) {
                    continue;
                }
                assertEquals(actualLines[i], expectedLines[i], suiteName + ": mismatch at row " + i);
            }
        }
    }

    private static boolean matchesWithinOneUlp(List<String> columnTypes, String expectedLine, String actualLine) {
        String[] expectedCols = expectedLine.split("\t", -1);
        String[] actualCols = actualLine.split("\t", -1);
        if (expectedCols.length != actualCols.length || expectedCols.length != columnTypes.size()) {
            return false;
        }
        for (int c = 0; c < expectedCols.length; c++) {
            if (expectedCols[c].equals(actualCols[c])) {
                continue;
            }
            String colType = columnTypes.get(c);
            if (BFLOAT16_VALUES_TYPE.matcher(colType).matches()) {
                if (!columnMatchesOneBFloat16StepTowardZero(expectedCols[c], actualCols[c])) {
                    return false;
                }
                continue;
            }
            if (!FLOAT_OR_GEO_TYPE.matcher(colType).find()) {
                return false;
            }
            boolean isFloat32 = FLOAT32_TYPE.matcher(colType).find();
            if (!columnMatchesWithinOneUlp(expectedCols[c], actualCols[c], isFloat32)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The server cuts a Float32 value to its high 16 bits to get a BFloat16 value, so a Float32 literal parsed 1 ULP
     * low becomes the next BFloat16 value toward zero, and the smallest subnormal values become zero. The driver sends
     * the {@code Float.toString} literal of each value: the server can parse it low only when it has an exponent, so a
     * literal without an exponent must give the same value.
     */
    private static boolean columnMatchesOneBFloat16StepTowardZero(String expected, String actual) {
        List<String> expectedTokens = tokenizeTsvField(expected);
        List<String> actualTokens = tokenizeTsvField(actual);
        if (expectedTokens.size() != actualTokens.size()) {
            return false;
        }
        for (int i = 0; i < expectedTokens.size(); i++) {
            String e = expectedTokens.get(i);
            String a = actualTokens.get(i);
            if (e.equals(a)) {
                continue;
            }
            if (!FLOAT_TOKEN.matcher(e).matches() || !FLOAT_TOKEN.matcher(a).matches()) {
                return false;
            }
            float ef = Float.parseFloat(e);
            float af = Float.parseFloat(a);
            if (!Float.isFinite(ef) || !Float.isFinite(af)) {
                return false;
            }
            if (Float.toString(ef).indexOf('E') < 0) {
                return false;
            }
            int eb = Float.floatToRawIntBits(ef);
            int ab = Float.floatToRawIntBits(af);
            long towardZero = (long) (eb & Integer.MAX_VALUE) - (ab & Integer.MAX_VALUE);
            if ((eb < 0) != (ab < 0) || towardZero < 0 || towardZero > BFLOAT16_STEP_BITS) {
                return false;
            }
        }
        return true;
    }

    private static boolean columnMatchesWithinOneUlp(String expected, String actual, boolean isFloat32) {
        List<String> expectedTokens = tokenizeTsvField(expected);
        List<String> actualTokens = tokenizeTsvField(actual);
        if (expectedTokens.size() != actualTokens.size()) {
            return false;
        }
        for (int i = 0; i < expectedTokens.size(); i++) {
            String e = expectedTokens.get(i);
            String a = actualTokens.get(i);
            if (e.equals(a)) {
                continue;
            }
            if (!FLOAT_TOKEN.matcher(e).matches() || !FLOAT_TOKEN.matcher(a).matches()) {
                return false;
            }
            if (isFloat32) {
                float ef = Float.parseFloat(e);
                float af = Float.parseFloat(a);
                if (!Float.isFinite(ef) || !Float.isFinite(af)) {
                    return false;
                }
                if (ef != 0.0f && Math.abs(ef) < Float.MIN_NORMAL && af == 0.0f) {
                    continue;
                }
                int eb = Float.floatToRawIntBits(ef);
                int ab = Float.floatToRawIntBits(af);
                if ((eb < 0) != (ab < 0) || Math.abs((long) eb - (long) ab) > 1L) {
                    return false;
                }
            } else {
                double ed = Double.parseDouble(e);
                double ad = Double.parseDouble(a);
                if (!Double.isFinite(ed) || !Double.isFinite(ad)) {
                    return false;
                }
                if (ed != 0.0d && Math.abs(ed) < Double.MIN_NORMAL && ad == 0.0d) {
                    continue;
                }
                long eb = Double.doubleToRawLongBits(ed);
                long ab = Double.doubleToRawLongBits(ad);
                if ((eb < 0) != (ab < 0) || Math.abs(eb - ab) > 1L) {
                    return false;
                }
            }
        }
        return true;
    }

    private static List<String> tokenizeTsvField(String field) {
        List<String> tokens = new ArrayList<>();
        int i = 0;
        int len = field.length();
        while (i < len) {
            char ch = field.charAt(i);
            if (ch == '\'') {
                int start = i++;
                while (i < len) {
                    char c = field.charAt(i++);
                    if (c == '\\' && i < len) {
                        i++;
                    } else if (c == '\'') {
                        break;
                    }
                }
                tokens.add(field.substring(start, i));
            } else if ((ch >= '0' && ch <= '9') || (ch == '-' && i + 1 < len && field.charAt(i + 1) >= '0' && field.charAt(i + 1) <= '9')) {
                java.util.regex.Matcher m = FLOAT_TOKEN.matcher(field.substring(i));
                if (m.find()) {
                    tokens.add(m.group());
                    i += m.end();
                } else {
                    tokens.add(String.valueOf(ch));
                    i++;
                }
            } else {
                tokens.add(String.valueOf(ch));
                i++;
            }
        }
        return tokens;
    }

    @Test(groups = {"integration"})
    public void testInsertWithFunctionsAndExpressions() throws Exception {
        String table = tablePrefix() + "functions";
        Properties props = new Properties();
        props.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);

        try (Connection conn = getJdbcConnection(props);
             Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            st.execute("CREATE TABLE " + table
                    + " (id Int32, ts DateTime, abs_v Int32, upper_s String, expr_v Int64, tail Float64) ORDER BY id");
            try {
                waitForTableOnAllReplicas(table);
                String sql = "INSERT INTO " + table
                        + " (id, ts, abs_v, upper_s, expr_v, tail) VALUES (?, now(), abs(?), upper(?), ? + 100, ?)";

                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    assertEquals(ps.getClass(), expectedPreparedStatementClass());

                    ps.setInt(1, 1);
                    ps.setInt(2, -42);
                    ps.setString(3, "single'row\\test");
                    ps.setLong(4, 10L);
                    ps.setDouble(5, 1.25d);
                    assertEquals(ps.executeUpdate(), 1);

                    ps.setInt(1, 2);
                    ps.setInt(2, -7);
                    ps.setString(3, "largeUpdate");
                    ps.setLong(4, 20L);
                    ps.setDouble(5, 2.5d);
                    assertEquals(ps.executeLargeUpdate(), 1L);

                    ps.setInt(1, 3);
                    ps.setInt(2, -9);
                    ps.setString(3, "executeCall");
                    ps.setLong(4, 30L);
                    ps.setDouble(5, 3.75d);
                    assertFalse(ps.execute());
                    assertEquals(ps.getUpdateCount(), 1);

                    for (int i = 4; i <= 8; i++) {
                        ps.setInt(1, i);
                        ps.setInt(2, -i * 10);
                        ps.setString(3, "batch_" + i);
                        ps.setLong(4, i * 100L);
                        ps.setDouble(5, i + 0.5d);
                        ps.addBatch();
                    }
                    int[] batchRes = ps.executeBatch();
                    assertEquals(batchRes.length, 5);
                    for (int r : batchRes) {
                        assertEquals(r, 1);
                    }

                    ps.setInt(1, 9);
                    ps.setInt(2, -99);
                    ps.setString(3, "largeBatch");
                    ps.setLong(4, 900L);
                    ps.setDouble(5, 9.5d);
                    ps.addBatch();
                    long[] largeBatchRes = ps.executeLargeBatch();
                    assertEquals(largeBatchRes, new long[]{1L});
                }

                String literalSql = "INSERT INTO " + table
                        + " (id, ts, abs_v, upper_s, expr_v, tail) VALUES (10, now(), abs(-100), upper('lit'), 1000 + 100, 10.5)";
                try (PreparedStatement ps = conn.prepareStatement(literalSql)) {
                    assertEquals(ps.getClass(), expectedPreparedStatementClass());
                    assertEquals(ps.executeUpdate(), 1);
                }

                try (ResultSet rs = st.executeQuery("SELECT id, ts, abs_v, upper_s, expr_v, tail FROM " + table + " ORDER BY id")) {
                    int rowCount = 0;
                    while (rs.next()) {
                        rowCount++;
                        int id = rs.getInt(1);
                        assertEquals(id, rowCount);
                        assertNotNull(rs.getTimestamp(2));
                        if (id == 1) {
                            assertEquals(rs.getInt(3), 42);
                            assertEquals(rs.getString(4), "SINGLE'ROW\\TEST");
                            assertEquals(rs.getLong(5), 110L);
                            assertEquals(rs.getDouble(6), 1.25d);
                        } else if (id == 2) {
                            assertEquals(rs.getInt(3), 7);
                            assertEquals(rs.getString(4), "LARGEUPDATE");
                            assertEquals(rs.getLong(5), 120L);
                            assertEquals(rs.getDouble(6), 2.5d);
                        } else if (id == 3) {
                            assertEquals(rs.getInt(3), 9);
                            assertEquals(rs.getString(4), "EXECUTECALL");
                            assertEquals(rs.getLong(5), 130L);
                            assertEquals(rs.getDouble(6), 3.75d);
                        } else if (id <= 8) {
                            assertEquals(rs.getInt(3), id * 10);
                            assertEquals(rs.getString(4), "BATCH_" + id);
                            assertEquals(rs.getLong(5), id * 100L + 100L);
                            assertEquals(rs.getDouble(6), id + 0.5d);
                        } else if (id == 9) {
                            assertEquals(rs.getInt(3), 99);
                            assertEquals(rs.getString(4), "LARGEBATCH");
                            assertEquals(rs.getLong(5), 1000L);
                            assertEquals(rs.getDouble(6), 9.5d);
                        } else {
                            assertEquals(rs.getInt(3), 100);
                            assertEquals(rs.getString(4), "LIT");
                            assertEquals(rs.getLong(5), 1100L);
                            assertEquals(rs.getDouble(6), 10.5d);
                        }
                    }
                    assertEquals(rowCount, 10);
                }
            } finally {
                st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            }
        }
    }

    @DataProvider
    protected Object[][] testBatchInsertTextStatement_dp() {
        return new Object[][]{
                {"INSERT  INTO \n `%s` \nVALUES (?, ?, ?, ?)"},
                {" INSERT INTO %s (ts, v1, v2, v3) VALUES (?, ?, ?, ?)"},
        };
    }

    @Test(dataProvider = "testBatchInsertTextStatement_dp", groups = {"integration"})
    public void testBatchInsertTextStatement(String sql) throws Exception {
        String table = tablePrefix() + "batch_text";
        long seed = System.currentTimeMillis();
        Random rnd = new Random(seed);
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE IF NOT EXISTS " + table +
                        " ( ts DateTime DEFAULT now(), v1 Int32, v2 Float32, v3 Int32) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }

            final int nBatches = 10;
            try (PreparedStatement stmt = conn.prepareStatement(String.format(sql, table))) {
                Assert.assertEquals(stmt.getClass(), expectedPreparedStatementClass());
                for (int bI = 0; bI < nBatches; bI++) {
                    stmt.setTimestamp(1, Timestamp.valueOf(LocalDateTime.now().truncatedTo(ChronoUnit.SECONDS)));
                    stmt.setInt(2, rnd.nextInt());
                    stmt.setFloat(3, rnd.nextFloat());
                    stmt.setInt(4, rnd.nextInt());
                    stmt.addBatch();
                }

                int[] result = stmt.executeBatch();
                for (int r : result) {
                    Assert.assertEquals(r, 1);
                }
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int count = 0;
                while (rs.next()) {
                    assertNotNull(rs.getTimestamp(1));
                    assertTrue(rs.getInt(2) != 0);
                    assertTrue(rs.getFloat(3) != 0.0f);
                    assertTrue(rs.getInt(4) != 0);
                    count++;
                }
                assertEquals(count, nBatches);

                stmt.execute("TRUNCATE " + table);
            }
        }
    }

    @DataProvider
    protected Object[][] batchInsertReuseProvider() {
        return new Object[][]{
                {"batch_novalues_reuse", "INSERT INTO %s (v1, v2) VALUES (?, ?)", false},
                {"batch_values_reuse", "INSERT INTO %s (v1, v2) VALUES (1, ?)", true},
        };
    }

    @Test(dataProvider = "batchInsertReuseProvider", groups = {"integration"})
    public void testBatchInsertReuse(String tableSuffix, String sql, boolean fixedFirstColumn) throws Exception {
        String table = tablePrefix() + tableSuffix;
        Random rnd = new Random(System.currentTimeMillis());
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table + " SYNC");
                stmt.execute("CREATE TABLE " + table + " (v1 Int32, v2 Int32) ORDER BY tuple()");
                waitForTableOnAllReplicas(table);
            }

            final int nBatches = 10;
            try (PreparedStatement stmt = conn.prepareStatement(String.format(sql, table))) {
                Assert.assertEquals(stmt.getClass(), expectedPreparedStatementClass());
                stmt.setString(1, "invalid");
                if (!fixedFirstColumn) {
                    stmt.setInt(2, rnd.nextInt());
                }
                stmt.addBatch();
                assertThrows(SQLException.class, stmt::executeBatch);
                assertThrows(SQLException.class, stmt::executeBatch);
                stmt.clearBatch();

                for (int step = 0; step < 2; step++) {
                    for (int bI = 0; bI < (nBatches >> 1); bI++) {
                        stmt.setInt(1, rnd.nextInt());
                        if (!fixedFirstColumn) {
                            stmt.setInt(2, rnd.nextInt());
                        }
                        stmt.addBatch();
                    }

                    int[] result = stmt.executeBatch();
                    for (int r : result) {
                        Assert.assertEquals(r, 1);
                    }
                }
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int count = 0;
                while (rs.next()) {
                    if (fixedFirstColumn) {
                        assertEquals(rs.getInt(1), 1);
                    } else {
                        assertTrue(rs.getInt(1) != 0);
                    }
                    assertTrue(rs.getInt(2) != 0);
                    count++;
                }
                assertEquals(count, nBatches);
            } finally {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table + " SYNC");
                }
            }
        }
    }

    @DataProvider
    protected Object[][] compressionModesDataProvider() {
        return new Object[][]{
                {false, false},
                {true, false},
                {true, true},
        };
    }

    @Test(dataProvider = "compressionModesDataProvider", groups = {"integration"})
    public void testLargeBatchAndCompression(boolean compressClientRequest,
                                             boolean useHttpCompression) throws Exception {
        String table = tablePrefix() + "large_" + compressClientRequest + "_" + useHttpCompression;
        Properties props = new Properties();
        props.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        props.setProperty(ClientConfigProperties.COMPRESS_CLIENT_REQUEST.getKey(), String.valueOf(compressClientRequest));
        props.setProperty(ClientConfigProperties.USE_HTTP_COMPRESSION.getKey(), String.valueOf(useHttpCompression));

        final int firstBatchSize = 5_000;
        final int secondBatchSize = 100;
        final String padding = "payload_'\\UTF8_тест_01234567890123456789012345678901234567890123456789";

        try (Connection conn = getJdbcConnection(props);
             Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            st.execute("CREATE TABLE " + table
                    + " (id Int32, label String, payload String, computed Int64, tail Float64) ORDER BY id");
            try {
                waitForTableOnAllReplicas(table);
                String sql = "INSERT INTO " + table
                        + " (id, label, payload, computed, tail) VALUES (?, upper(?), ?, ? * 2, ?)";
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    assertEquals(ps.getClass(), expectedPreparedStatementClass());

                    for (int i = 0; i < firstBatchSize; i++) {
                        ps.setInt(1, i);
                        ps.setString(2, "row_" + i);
                        ps.setString(3, padding + "_" + i);
                        ps.setLong(4, i);
                        ps.setDouble(5, i + 0.25d);
                        ps.addBatch();
                    }
                    int[] res1 = ps.executeBatch();
                    assertEquals(res1.length, firstBatchSize);
                    for (int r : res1) {
                        assertEquals(r, 1);
                    }

                    for (int i = firstBatchSize; i < firstBatchSize + secondBatchSize; i++) {
                        ps.setInt(1, i);
                        ps.setString(2, "row_" + i);
                        ps.setString(3, padding + "_" + i);
                        ps.setLong(4, i);
                        ps.setDouble(5, i + 0.25d);
                        ps.addBatch();
                    }
                    int[] res2 = ps.executeBatch();
                    assertEquals(res2.length, secondBatchSize);
                }

                int totalRows = firstBatchSize + secondBatchSize;
                long expectedSum = (long) totalRows * (totalRows - 1);
                try (ResultSet rs = st.executeQuery(
                        "SELECT count(), sum(computed), min(id), max(id) FROM " + table)) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), totalRows);
                    assertEquals(rs.getLong(2), expectedSum);
                    assertEquals(rs.getInt(3), 0);
                    assertEquals(rs.getInt(4), totalRows - 1);
                }

                try (ResultSet rs = st.executeQuery(
                        "SELECT id, label, payload, computed, tail FROM " + table
                                + " WHERE id IN (0, 2500, " + (totalRows - 1) + ") ORDER BY id")) {
                    int[] ids = {0, 2500, totalRows - 1};
                    for (int id : ids) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt(1), id);
                        assertEquals(rs.getString(2), "ROW_" + id);
                        assertEquals(rs.getString(3), padding + "_" + id);
                        assertEquals(rs.getLong(4), id * 2L);
                        assertEquals(rs.getDouble(5), id + 0.25d);
                    }
                    assertFalse(rs.next());
                }
            } finally {
                st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            }
        }
    }

    @Test(groups = {"integration"})
    public void testEscapeProcessingAndTrailingSemicolon() throws Exception {
        String table = tablePrefix() + "escape";
        Properties props = new Properties();
        props.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);

        try (Connection conn = getJdbcConnection(props);
             Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            st.execute("CREATE TABLE " + table
                    + " (id Int32, val Int32, d Date, text String, tail Float64) ORDER BY id");
            try {
                waitForTableOnAllReplicas(table);
                String sql = "INSERT INTO " + table
                        + " (id, val, d, text, tail) VALUES (?, abs(?), '2025-01-15', ?, ?);";
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    assertEquals(ps.getClass(), expectedPreparedStatementClass());

                    ps.setInt(1, 1);
                    ps.setInt(2, -15);
                    ps.setString(3, "{fn abs(-99)} literal");
                    ps.setDouble(4, 1.5d);
                    assertEquals(ps.executeUpdate(), 1);

                    ps.setInt(1, 2);
                    ps.setInt(2, -25);
                    ps.setString(3, "{d '2000-01-01'} literal");
                    ps.setDouble(4, 2.5d);
                    ps.addBatch();
                    assertEquals(ps.executeBatch(), new int[]{1});
                }

                String noEscapeSql = "INSERT INTO " + table
                        + " (id, val, d, text, tail) VALUES (?, abs(?), '2025-02-20', ?, ?)";
                try (PreparedStatement ps = conn.prepareStatement(noEscapeSql)) {
                    assertEquals(ps.getClass(), expectedPreparedStatementClass());
                    ps.setEscapeProcessing(false);
                    ps.setInt(1, 3);
                    ps.setInt(2, -35);
                    ps.setString(3, "{fn raw}");
                    ps.setDouble(4, 3.5d);
                    assertEquals(ps.executeUpdate(), 1);
                }

                String escapedSql = "INSERT INTO " + table
                        + " (id, val, d, text, tail) VALUES (?, {fn abs(?)}, {d '2025-03-25'}, ?, ?)";
                try (PreparedStatement ps = conn.prepareStatement(escapedSql)) {
                    ps.setInt(1, 4);
                    ps.setInt(2, -45);
                    ps.setString(3, "escaped");
                    ps.setDouble(4, 4.5d);
                    assertEquals(ps.executeUpdate(), 1);
                }

                try (ResultSet rs = st.executeQuery("SELECT id, val, d, text, tail FROM " + table + " ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), 1);
                    assertEquals(rs.getInt(2), 15);
                    assertEquals(rs.getObject(3, LocalDate.class), LocalDate.of(2025, 1, 15));
                    assertEquals(rs.getString(4), "{fn abs(-99)} literal");
                    assertEquals(rs.getDouble(5), 1.5d);

                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), 2);
                    assertEquals(rs.getInt(2), 25);
                    assertEquals(rs.getObject(3, LocalDate.class), LocalDate.of(2025, 1, 15));
                    assertEquals(rs.getString(4), "{d '2000-01-01'} literal");
                    assertEquals(rs.getDouble(5), 2.5d);

                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), 3);
                    assertEquals(rs.getInt(2), 35);
                    assertEquals(rs.getObject(3, LocalDate.class), LocalDate.of(2025, 2, 20));
                    assertEquals(rs.getString(4), "{fn raw}");
                    assertEquals(rs.getDouble(5), 3.5d);

                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), 4);
                    assertEquals(rs.getInt(2), 45);
                    assertEquals(rs.getObject(3, LocalDate.class), LocalDate.of(2025, 3, 25));
                    assertEquals(rs.getString(4), "escaped");
                    assertEquals(rs.getDouble(5), 4.5d);

                    assertFalse(rs.next());
                }
            } finally {
                st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            }
        }
    }

    @Test(groups = {"integration"})
    public void testInsertNegativePaths() throws Exception {
        String table = tablePrefix() + "negative";
        try (Connection conn = getJdbcConnection();
             Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            st.execute("CREATE TABLE " + table + " (id Int32, val Int32) ORDER BY id");
            try {
                waitForTableOnAllReplicas(table);
                String sql = "INSERT INTO " + table + " (id, val) VALUES (?, abs(?))";
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    assertEquals(ps.getClass(), expectedPreparedStatementClass());

                    ps.setInt(1, 1);
                    assertThrows(SQLException.class, ps::executeUpdate);

                    ps.setInt(2, -10);
                    ps.clearParameters();
                    assertThrows(SQLException.class, ps::executeUpdate);

                    ps.setInt(1, 1);
                    ps.setInt(2, -10);
                    assertThrows(SQLException.class, ps::executeQuery);
                }

                PreparedStatement closedPs = conn.prepareStatement(sql);
                closedPs.close();
                assertThrows(SQLException.class, () -> closedPs.setInt(1, 1));
                assertThrows(SQLException.class, closedPs::addBatch);
                assertThrows(SQLException.class, closedPs::executeBatch);
                assertThrows(SQLException.class, closedPs::executeUpdate);
            } finally {
                st.execute("DROP TABLE IF EXISTS " + table + " SYNC");
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetNull() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setNull(1, Types.INTEGER);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertNull(rs.getObject(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetBoolean() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setBoolean(1, true);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertTrue(rs.getBoolean(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetByte() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setByte(1, (byte) 1);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals((byte) 1, rs.getByte(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetShort() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setShort(1, (short) 1);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals((short) 1, rs.getShort(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetInt() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setInt(1, 1);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(1, rs.getInt(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetLong() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setLong(1, 1L);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(1L, rs.getLong(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetFloat() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setFloat(1, 1.0f);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(1.0f, rs.getFloat(1), 0.0f);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetDouble() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setDouble(1, 1.0);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(1.0, rs.getDouble(1), 0.0);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetString() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setString(1, "test");
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals("test", rs.getString(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @DataProvider(name = "specialCharacterStrings")
    Object[][] specialCharacterStrings() {
        return new Object[][] {
                {"plain value"},
                {"tab\tinside"},
                {"newline\ninside"},
                {"C:\\temp"},
                {"quote'inside"},
                {"mixed\t'quote'\nand\\backslash"},
                {"unicode é中😀"},
        };
    }

    @Test(groups = { "integration" }, dataProvider = "specialCharacterStrings")
    public void testSetStringWithSpecialCharacters(String value) throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setString(1, value);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), value);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @DataProvider(name = "objectsSentAsText")
    Object[][] objectsSentAsText() throws Exception {
        return new Object[][] {
                {new StringBuilder("1+1"), "1+1"},
                {new StringBuffer("(SELECT 1)"), "(SELECT 1)"},
                {CharBuffer.wrap("version()"), "version()"},
                {new TextValue("mixed\t'quote'\nand\\backslash"), "mixed\t'quote'\nand\\backslash"},
                {new StringBuilder("$$text$$"), "$$text$$"},
                {'a', "a"},
                {DayOfWeek.MONDAY, "MONDAY"},
                {new BinaryStreamReader.EnumValue("RED", 1), "RED"},
                {URI.create("http://example.com/a?b=c"), "http://example.com/a?b=c"},
                {URI.create("http://example.com/a?b=c").toURL(), "http://example.com/a?b=c"},
                {new Object() {
                    @Override
                    public String toString() {
                        return "1+1";
                    }
                }, "1+1"},
        };
    }

    @Test(groups = { "integration" }, dataProvider = "objectsSentAsText")
    public void testSetObjectSendsTextOfObject(Object value, String expected) throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("SELECT ?, toTypeName(?)")) {
            for (Integer targetType : Arrays.asList(null, Types.VARCHAR)) {
                for (int i = 1; i <= 2; i++) {
                    if (targetType == null) {
                        stmt.setObject(i, value);
                    } else {
                        stmt.setObject(i, value, targetType);
                    }
                }
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), expected);
                    assertEquals(rs.getString(2), "String");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @DataProvider(name = "numberObjects")
    Object[][] numberObjects() {
        return new Object[][] {
                {new java.math.BigInteger("42"), "UInt8"},
                {new java.util.concurrent.atomic.AtomicLong(-7), "Int8"},
                {new java.math.BigDecimal("1.5"), "Float64"},
                {1.5d, "Float64"},
        };
    }

    @Test(groups = { "integration" }, dataProvider = "numberObjects")
    public void testSetObjectSendsNumberAsNumber(Object value, String expectedType) throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("SELECT toTypeName(?)")) {
            stmt.setObject(1, value);
            try (ResultSet rs = stmt.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(rs.getString(1), expectedType);
                assertFalse(rs.next());
            }
        }
    }

    @Test(groups = { "integration" })
    public void testInsertCharSequenceValues() throws Exception {
        String table = tablePrefix() + "char_sequence";
        Properties properties = new Properties();
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table
                        + " (id Int32, v String, a Array(String), m Map(String, String), t Tuple(String, Int32), tail Float64)"
                        + " ORDER BY id");
                waitForTableOnAllReplicas(table);
            }

            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?, ?, ?, ?)")) {
                stmt.setInt(1, 1);
                stmt.setObject(2, new StringBuilder("1+1"));
                stmt.setObject(3, new Object[] {new StringBuilder("(SELECT 1)")});
                stmt.setObject(4, Collections.singletonMap(new StringBuilder("k"), new StringBuffer("quote'inside")));
                stmt.setObject(5, new Tuple(new StringBuilder("1+1"), 1));
                stmt.setDouble(6, 1.5);
                stmt.addBatch();
                stmt.setInt(1, 2);
                stmt.setObject(2, CharBuffer.wrap("$$text$$"));
                stmt.setObject(3, Collections.singletonList(new StringBuilder("C:\\temp")));
                stmt.setObject(4, Collections.singletonMap("k", new TextValue("version()")));
                stmt.setObject(5, new Tuple(CharBuffer.wrap("(SELECT 1)"), 2));
                stmt.setDouble(6, 2.5);
                stmt.addBatch();
                stmt.executeBatch();
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT id, v, toString(a), toString(m), toString(t), tail FROM " + table + " ORDER BY id")) {
                List<List<Object>> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5),
                            rs.getDouble(6)));
                }
                assertEquals(rows, Arrays.asList(
                        Arrays.asList(1, "1+1", "['(SELECT 1)']", "{'k':'quote\\'inside'}", "('1+1',1)", 1.5),
                        Arrays.asList(2, "$$text$$", "['C:\\\\temp']", "{'k':'version()'}", "('(SELECT 1)',2)", 2.5)));
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetLobObjectsAreRejected() throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
            Blob blob = new SerialBlob("abc".getBytes(StandardCharsets.UTF_8));
            Clob clob = new SerialClob("abc".toCharArray());
            assertThrows(SQLFeatureNotSupportedException.class, () -> stmt.setBlob(1, blob));
            assertThrows(SQLFeatureNotSupportedException.class, () -> stmt.setClob(1, clob));
            assertThrows(SQLFeatureNotSupportedException.class, () -> stmt.setObject(1, blob));
            assertThrows(SQLFeatureNotSupportedException.class, () -> stmt.setObject(1, new Object[] {clob}));
        }
    }

    private static final class TextValue implements CharSequence {
        private final String text;

        TextValue(String text) {
            this.text = text;
        }

        @Override
        public int length() {
            return text.length();
        }

        @Override
        public char charAt(int index) {
            return text.charAt(index);
        }

        @Override
        public CharSequence subSequence(int start, int end) {
            return text.subSequence(start, end);
        }

        @Override
        public String toString() {
            return text;
        }
    }

    @Test(groups = { "integration" })
    public void testSetBytes() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setBytes(1, new byte[] { 1, 2, 3 });
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getBytes(1), new byte[] { 1, 2, 3 });
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetDate() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT toDate(?)")) {
                stmt.setDate(1, java.sql.Date.valueOf("2021-01-01"), new GregorianCalendar(TimeZone.getTimeZone("UTC")));
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1), java.sql.Date.valueOf("2021-01-01"));
                    assertFalse(rs.next());
                }

                stmt.setDate(1, java.sql.Date.valueOf("2021-01-02"));
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1), java.sql.Date.valueOf("2021-01-02"));
                    assertFalse(rs.next());
                }

                stmt.setObject(1, java.sql.Date.valueOf("2021-01-02"));
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1), java.sql.Date.valueOf("2021-01-02"));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" }, enabled = false)
    public void testSetTime() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT toTime(?)")) {
                stmt.setTime(1, java.sql.Time.valueOf("12:34:56"), new GregorianCalendar(TimeZone.getTimeZone("UTC")));
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getTime(1).toString(), "12:34:56");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSetTimestamp() throws Exception {
        final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT toDateTime64(?, 3)")) {
                Timestamp tsToWrite = java.sql.Timestamp.valueOf("2021-01-01 01:34:56.456");
                ZonedDateTime tsSeenInCalendarTz = ZonedDateTime.ofInstant(tsToWrite.toInstant(), calendar.getTimeZone().toZoneId());
                stmt.setTimestamp(1, tsToWrite, calendar);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());

                    assertEquals(rs.getObject(1, ZonedDateTime.class), tsSeenInCalendarTz);
                    Timestamp dbTimestamp = rs.getTimestamp(1, calendar);
                    assertEquals(dbTimestamp.toInstant(), tsSeenInCalendarTz.toInstant());
                    assertFalse(rs.next());
                }
            }

            String localTimezone = TimeZone.getDefault().getID();
            try (PreparedStatement stmt = conn.prepareStatement("SELECT toDateTime64(?, 3, ?)")) {
                LocalDateTime localTs = LocalDateTime.parse("2021-01-01T01:34:56").withNano((int) TimeUnit.MILLISECONDS.toNanos(456));
                stmt.setObject(1, localTs);
                stmt.setString(2, localTimezone);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());

                    assertEquals(rs.getObject(1, LocalDateTime.class), localTs);
                    Timestamp dbTimestamp = rs.getTimestamp(1);

                    assertEquals(dbTimestamp.getTime(), localTs.toInstant(ZoneId.systemDefault().getRules().getOffset(localTs)).toEpochMilli());
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testBigDecimal() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setBigDecimal(1, java.math.BigDecimal.valueOf(1.0));
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(java.math.BigDecimal.valueOf(1.0), rs.getBigDecimal(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testPrimitiveArrays() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setObject(1, new String[][] {new String[]{"a"}, new String[]{"b"}, new String[]{"c"}});
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    Array a1 = rs.getArray(1);
                    assertNotNull(a1);
                    assertEquals(Arrays.deepToString((Object[]) a1.getArray()), "[[a], [b], [c]]");
                    Array a2 = rs.getObject(1, Array.class);
                    assertNotNull(a2);
                    assertEquals(Arrays.deepToString((Object[]) a2.getArray()), "[[a], [b], [c]]");
                    Array a3 = rs.getObject(1) instanceof Array ? (Array) rs.getObject(1) : null;
                    assertNotNull(a3);
                    assertEquals(Arrays.deepToString((Object[]) a3.getArray()), "[[a], [b], [c]]");
                    assertFalse(rs.next());
                }
            }

            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setObject(1, new Object[] {1, 2, 3});
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    Array a1 = rs.getArray(1);
                    assertNotNull(a1);
                    assertEquals(Arrays.deepToString((Object[]) a1.getArray()), "[1, 2, 3]");
                }
            }
        }
    }

    @Test
    public void testTuple() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
                stmt.setObject(1, new Tuple("a", 1));

                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(Arrays.asList(rs.getObject(1, Object[].class)).toString(), "[a, 1]");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testMapParameter() throws Exception {
        Map<String, Integer> map = new LinkedHashMap<>();
        map.put("k", 1);
        map.put("j", 2);

        try (Connection conn = getJdbcConnection()) {
            // Map as an SQL expression outside INSERT ... VALUES
            try (PreparedStatement stmt = conn.prepareStatement("SELECT CAST(? AS Map(String, Int32))")) {
                stmt.setObject(1, map);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertTrue(rs.getObject(1) instanceof Map, "Map value is expected");
                    assertEquals(rs.getObject(1), map);
                    assertFalse(rs.next());
                }
            }

            // Empty map as an SQL expression
            try (PreparedStatement stmt = conn.prepareStatement("SELECT CAST(? AS Map(String, Int32))")) {
                stmt.setObject(1, new LinkedHashMap<String, Integer>());
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertTrue(rs.getObject(1) instanceof Map, "Map value is expected");
                    assertEquals(rs.getObject(1), new LinkedHashMap<String, Integer>());
                    assertFalse(rs.next());
                }
            }

            // Map as a function argument
            try (PreparedStatement stmt = conn.prepareStatement("SELECT mapKeys(?)")) {
                stmt.setObject(1, map);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(Arrays.asList((Object[]) rs.getArray(1).getArray()), Arrays.asList("k", "j"));
                    assertFalse(rs.next());
                }
            }

            // Map in INSERT ... SELECT, read back from a Map column
            final String table = tablePrefix() + "map_parameter";
            try (Statement ddl = conn.createStatement()) {
                ddl.execute("DROP TABLE IF EXISTS " + table + " SYNC");
                // No explicit engine: in cluster mode the test database defaults to a replicated
                // engine, so the row is visible on every replica behind the load balancer.
                ddl.execute("CREATE TABLE " + table + " (id Int32, m Map(String, Int32)) ORDER BY id");
            }
            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO " + table + " SELECT 1, ?")) {
                    stmt.setObject(1, map);
                    assertEquals(stmt.executeUpdate(), 1);
                }

                try (Statement stmt = conn.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, m FROM " + table + " WHERE m['k'] = 1")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), 1);
                    assertEquals(rs.getObject(2), map);
                    assertFalse(rs.next());
                }
            } finally {
                runQuery("DROP TABLE IF EXISTS " + table + " SYNC");
            }
        }
    }

    @Test(groups = {"integration"})
    public void testSetAsciiStream() throws Exception {
        final String value = "Some long string with '' to check quote escaping";
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ? as v1, ? as v2")) {
                stmt.setAsciiStream(1, new ByteArrayInputStream(value.getBytes()));
                stmt.setAsciiStream(2, new ByteArrayInputStream(value.getBytes()), 10);

                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), value);
                    assertEquals(rs.getString(2), value.subSequence(0, 10));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testSetUnicodeStream() throws Exception {
        final String value = "Some long string with '' to check quote escaping";
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ? as v1, ? as v2")) {
                stmt.setUnicodeStream(1, new ByteArrayInputStream(value.getBytes()), value.length());
                stmt.setUnicodeStream(2, new ByteArrayInputStream(value.getBytes()), 10);

                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), value);
                    assertEquals(rs.getString(2), value.subSequence(0, 10));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testSetBinaryStream() throws Exception {
        final String value = "Some long string with '' to check quote escaping";
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ? as v1, ? as v2")) {
                stmt.setBinaryStream(1, new ByteArrayInputStream(value.getBytes()));
                stmt.setBinaryStream(2, new ByteArrayInputStream(value.getBytes()), 10);

                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), value);
                    assertEquals(rs.getString(2), value.subSequence(0, 10));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test
    public void testSetNCharacterStream() throws Exception {
        final String value = "Some long string with '' to check quote escaping";
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ? as v1, ? as v2")) {
                stmt.setNCharacterStream(1, new InputStreamReader(new ByteArrayInputStream(value.getBytes())));
                stmt.setNCharacterStream(2, new InputStreamReader(new ByteArrayInputStream(value.getBytes())), 10);

                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), value);
                    assertEquals(rs.getString(2), value.subSequence(0, 10));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @FunctionalInterface
    private interface StreamBinder {
        void bind(PreparedStatement stmt) throws Exception;
    }

    private static final byte[] TURTLE_UTF8 = "żółw".getBytes(StandardCharsets.UTF_8); // 7 bytes, 4 characters

    private static final byte[] NOT_UTF8 = {0x00, (byte) 0xFF, (byte) 0x80, 0x41};

    /**
     * A cut UTF-8 sequence, an overlong form, a surrogate, a quote, a backslash and a byte that UTF-8 never has.
     */
    private static final byte[] INVALID_UTF8 = {(byte) 0xC5, (byte) 0xBC, (byte) 0xC3, (byte) 0xC0, (byte) 0xAF,
            (byte) 0xED, (byte) 0xA0, (byte) 0x80, '\'', '\\', (byte) 0xF5, 0x41};

    /**
     * Stream of {@code data} whose first three reads return 0.
     */
    private static InputStream zeroReadsFirst(byte[] data) {
        return new ByteArrayInputStream(data) {
            private int zeroReads = 3;

            @Override
            public synchronized int read(byte[] buffer, int offset, int length) {
                return zeroReads-- > 0 ? 0 : super.read(buffer, offset, length);
            }
        };
    }

    /**
     * Stream of {@code data} whose reads after the data return {@code end} (a count, or an exception).
     */
    private static InputStream endingStream(byte[] data, IntSupplier end) {
        return new ByteArrayInputStream(data) {
            @Override
            public synchronized int read(byte[] buffer, int offset, int length) {
                return pos < count ? super.read(buffer, offset, length) : end.getAsInt();
            }
        };
    }

    /**
     * Reader of {@code text} whose reads after the text return {@code end} (a count, or an exception).
     */
    private static Reader endingReader(String text, IntSupplier end) {
        StringReader reader = new StringReader(text);
        int[] left = {text.length()};
        return new Reader() {
            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                if (left[0] == 0) {
                    return end.getAsInt();
                }
                int readCount = reader.read(buffer, offset, Math.min(length, left[0]));
                left[0] -= readCount;
                return readCount;
            }

            @Override
            public void close() {
            }
        };
    }

    /**
     * Stream of {@code data} in whole frames of {@code frameSize} bytes, as {@code AudioInputStream} does: a read with
     * room for less than one frame returns 0, also at the end of the stream.
     */
    private static InputStream frameStream(byte[] data, int frameSize) {
        return new ByteArrayInputStream(data) {
            @Override
            public synchronized int read(byte[] buffer, int offset, int length) {
                int frames = length - length % frameSize;
                return frames == 0 ? 0 : super.read(buffer, offset, frames);
            }
        };
    }

    /**
     * 16-bit stereo audio stream of {@code data}: frames of 4 bytes.
     */
    private static InputStream audioStream(String data) {
        byte[] bytes = data.getBytes(StandardCharsets.UTF_8);
        return new AudioInputStream(new ByteArrayInputStream(bytes), new AudioFormat(8000, 16, 2, true, false),
                bytes.length / 4);
    }

    /**
     * Stream of {@code data} whose next {@code zeroReads} reads at position {@code at} return 0.
     */
    private static InputStream zeroReadsAt(byte[] data, int at, int zeroReads) {
        return new ByteArrayInputStream(data) {
            private int left = zeroReads;

            @Override
            public synchronized int read(byte[] buffer, int offset, int length) {
                if (pos == at && left > 0) {
                    left--;
                    return 0;
                }
                return super.read(buffer, offset, length);
            }
        };
    }

    /**
     * Reader of {@code text} in whole frames of 3 characters: a read with room for less than one frame returns 0,
     * also at the end of the text.
     */
    private static Reader frameReader(String text) {
        Reader reader = endingReader(text, () -> -1);
        return new Reader() {
            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                int frames = length - length % 3;
                return frames == 0 ? 0 : reader.read(buffer, offset, frames);
            }

            @Override
            public void close() {
            }
        };
    }

    private static int injectedReadFailure() {
        throw new IllegalStateException("injected read failure");
    }

    @DataProvider(name = "streamSetterValues")
    public static Object[][] streamSetterValues() {
        return new Object[][] {
                {"setBinaryStream(int)", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(TURTLE_UTF8), 7), "C5BCC3B3C58277"},
                {"setBinaryStream(long) prefix", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(TURTLE_UTF8), 3L), "C5BCC3"},
                {"setBinaryStream(long) not UTF-8", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(NOT_UTF8), 3L), "00FF80"},
                {"setBinaryStream not UTF-8", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(NOT_UTF8)), "00FF8041"},
                {"setBinaryStream ends with -2", (StreamBinder) s -> s.setBinaryStream(1, endingStream(TURTLE_UTF8, () -> -2)), "C5BCC3B3C58277"},
                {"setBlob(long) ends with -2", (StreamBinder) s -> s.setBlob(1, endingStream(TURTLE_UTF8, () -> -2), 7L), "C5BCC3B3C58277"},
                {"setBinaryStream invalid UTF-8", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(INVALID_UTF8)), "C5BCC3C0AFEDA080275CF541"},
                {"setBinaryStream(long) zero length", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(TURTLE_UTF8), 0L), ""},
                {"setBinaryStream(long) null", (StreamBinder) s -> s.setBinaryStream(1, null, 3L), null},
                {"setBlob(long) not UTF-8", (StreamBinder) s -> s.setBlob(1, new ByteArrayInputStream(NOT_UTF8), 4L), "00FF8041"},
                {"setBlob not UTF-8", (StreamBinder) s -> s.setBlob(1, new ByteArrayInputStream(NOT_UTF8)), "00FF8041"},
                {"setAsciiStream(long)", (StreamBinder) s -> s.setAsciiStream(1, new ByteArrayInputStream(TURTLE_UTF8), 7L), "C5BCC3B3C58277"},
                {"setAsciiStream(long) zero reads", (StreamBinder) s -> s.setAsciiStream(1, zeroReadsFirst(TURTLE_UTF8), 7L), "C5BCC3B3C58277"},
                {"setUnicodeStream", (StreamBinder) s -> s.setUnicodeStream(1, new ByteArrayInputStream(TURTLE_UTF8), 7), "C5BCC3B3C58277"},
                {"setCharacterStream(long)", (StreamBinder) s -> s.setCharacterStream(1, new StringReader("żółw"), 2L), "C5BCC3B3"},
                {"setNCharacterStream(long)", (StreamBinder) s -> s.setNCharacterStream(1, new StringReader("żółw"), 2L), "C5BCC3B3"},
                {"setClob(long)", (StreamBinder) s -> s.setClob(1, new StringReader("żółw"), 4L), "C5BCC3B3C58277"},
                {"setNClob(long)", (StreamBinder) s -> s.setNClob(1, new StringReader("żółw"), 4L), "C5BCC3B3C58277"},
                {"setBlob(long) frames", (StreamBinder) s -> s.setBlob(1, frameStream("abc".getBytes(StandardCharsets.UTF_8), 3), 3L), "616263"},
                {"setBlob(long) audio", (StreamBinder) s -> s.setBlob(1, audioStream("abcd"), 4L), "61626364"},
                {"setClob(long) frames", (StreamBinder) s -> s.setClob(1, frameReader("abc"), 3L), "616263"},
                {"setBlob(long) ends with 0", (StreamBinder) s -> s.setBlob(1, endingStream(TURTLE_UTF8, () -> 0), 7L), "C5BCC3B3C58277"},
                {"setClob(long) ends with 0", (StreamBinder) s -> s.setClob(1, endingReader("żółw", () -> 0), 4L), "C5BCC3B3C58277"},
                {"setClob", (StreamBinder) s -> s.setClob(1, new StringReader("żółw")), "C5BCC3B3C58277"},
                {"setNClob", (StreamBinder) s -> s.setNClob(1, new StringReader("żółw")), "C5BCC3B3C58277"},
                {"setObject InputStream", (StreamBinder) s -> s.setObject(1, new ByteArrayInputStream(TURTLE_UTF8)), "C5BCC3B3C58277"},
                {"setObject InputStream with length", (StreamBinder) s -> s.setObject(1, new ByteArrayInputStream(TURTLE_UTF8), Types.VARCHAR, 7), "C5BCC3B3C58277"},
                {"setObject Reader", (StreamBinder) s -> s.setObject(1, new StringReader("żółw"), JDBCType.VARCHAR, 2), "C5BCC3B3"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "streamSetterValues", timeOut = 60000)
    public void testStreamSetterValue(String setter, StreamBinder binder, String expectedHex) throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("SELECT ? AS v, hex(v)")) {
            binder.bind(stmt);
            try (ResultSet rs = stmt.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(rs.getString(2), expectedHex, setter);
                assertFalse(rs.next());
            }
        }
    }

    @DataProvider(name = "invalidStreamSetterValues")
    public static Object[][] invalidStreamSetterValues() {
        return new Object[][] {
                {"setBinaryStream shorter than length", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(TURTLE_UTF8), 8L), "07000"},
                {"setAsciiStream shorter than length", (StreamBinder) s -> s.setAsciiStream(1, new ByteArrayInputStream(TURTLE_UTF8), 8), "07000"},
                {"setCharacterStream shorter than length", (StreamBinder) s -> s.setCharacterStream(1, new StringReader("ab"), 3L), "07000"},
                {"setObject Reader shorter than length", (StreamBinder) s -> s.setObject(1, new StringReader("ab"), Types.VARCHAR, 3), "07000"},
                {"setClob shorter than length", (StreamBinder) s -> s.setClob(1, new StringReader("ab"), 3L), "07000"},
                {"setClob longer than length", (StreamBinder) s -> s.setClob(1, new StringReader("abcdef"), 3L), "07000"},
                {"setNClob longer than length", (StreamBinder) s -> s.setNClob(1, new StringReader("abcdef"), 3L), "07000"},
                {"setBlob longer than length", (StreamBinder) s -> s.setBlob(1, new ByteArrayInputStream(TURTLE_UTF8), 6L), "07000"},
                {"setBlob longer than length, frames", (StreamBinder) s -> s.setBlob(1, frameStream("abcdef".getBytes(StandardCharsets.UTF_8), 3), 3L), "07000"},
                {"setBlob longer than length, audio", (StreamBinder) s -> s.setBlob(1, audioStream("abcdefgh"), 4L), "07000"},
                {"setBlob longer than length, frames of the buffer size", (StreamBinder) s -> s.setBlob(1, frameStream(new byte[2 * PreparedStatementImpl.DEFAULT_STREAM_BUFFER_SIZE], PreparedStatementImpl.DEFAULT_STREAM_BUFFER_SIZE), PreparedStatementImpl.DEFAULT_STREAM_BUFFER_SIZE), "07000"},
                {"setBlob longer than length, zero reads after the length", (StreamBinder) s -> s.setBlob(1, zeroReadsAt("abcdef".getBytes(StandardCharsets.UTF_8), 3, 1000), 3L), "07000"},
                {"setClob longer than length, frames", (StreamBinder) s -> s.setClob(1, frameReader("abcdef"), 3L), "07000"},
                {"setNClob longer than length, frames", (StreamBinder) s -> s.setNClob(1, frameReader("abcdef"), 3L), "07000"},
                {"setBlob shorter than length", (StreamBinder) s -> s.setBlob(1, new ByteArrayInputStream(TURTLE_UTF8), 8L), "07000"},
                {"setNClob shorter than length", (StreamBinder) s -> s.setNClob(1, new StringReader("ab"), 3L), "07000"},
                {"setBinaryStream read failure", (StreamBinder) s -> s.setBinaryStream(1, new InputStream() {
                    @Override
                    public int read() throws IOException {
                        throw new IOException("injected read failure");
                    }
                }), "07000"},
                {"setBinaryStream unchecked read failure", (StreamBinder) s -> s.setBinaryStream(1, endingStream(new byte[0], AbstractPreparedStatementTest::injectedReadFailure)), "07000"},
                {"setCharacterStream unchecked read failure", (StreamBinder) s -> s.setCharacterStream(1, endingReader("", AbstractPreparedStatementTest::injectedReadFailure)), "07000"},
                {"setCharacterStream read returns -2", (StreamBinder) s -> s.setCharacterStream(1, endingReader("", () -> -2)), "07000"},
                {"setBlob unchecked read failure after the length", (StreamBinder) s -> s.setBlob(1, endingStream(TURTLE_UTF8, AbstractPreparedStatementTest::injectedReadFailure), 7L), "07000"},
                {"setClob read returns -2 after the length", (StreamBinder) s -> s.setClob(1, endingReader("abc", () -> -2), 3L), "07000"},
                {"setCharacterStream negative length", (StreamBinder) s -> s.setCharacterStream(1, new StringReader("ab"), -1L), "HY000"},
                {"setBinaryStream null with negative length", (StreamBinder) s -> s.setBinaryStream(1, null, -1), "HY000"},
                {"setBinaryStream length too large", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(TURTLE_UTF8), (long) Integer.MAX_VALUE), "HY000"},
                {"setBinaryStream length Long.MAX_VALUE", (StreamBinder) s -> s.setBinaryStream(1, new ByteArrayInputStream(TURTLE_UTF8), Long.MAX_VALUE), "HY000"},
                {"setBlob length Long.MAX_VALUE", (StreamBinder) s -> s.setBlob(1, new ByteArrayInputStream(TURTLE_UTF8), Long.MAX_VALUE), "HY000"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "invalidStreamSetterValues", timeOut = 60000)
    public void testStreamSetterFailsForInvalidLength(String setter, StreamBinder binder, String sqlState)
            throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
            SQLException thrown = expectThrows(SQLException.class, () -> binder.bind(stmt));
            assertEquals(thrown.getSQLState(), sqlState, setter);
            assertTrue(thrown.getMessage().contains("parameter 1"), thrown.getMessage());
        }
    }

    @Test(groups = {"integration"})
    public void testStreamSettersReadOnlyLengthAndKeepStreamOpen() throws Exception {
        boolean[] binaryClosed = {false};
        ByteArrayInputStream binary = new ByteArrayInputStream("abcdef".getBytes(StandardCharsets.UTF_8)) {
            @Override
            public void close() throws IOException {
                binaryClosed[0] = true;
                super.close();
            }
        };
        StringReader chars = new StringReader("abcdef");
        StringReader whole = new StringReader("abc");
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("SELECT ? AS v1, ? AS v2, ? AS v3")) {
            stmt.setBinaryStream(1, binary, 3L);
            stmt.setCharacterStream(2, chars, 3L);
            stmt.setCharacterStream(3, whole);
            assertFalse(binaryClosed[0]);
            assertEquals(binary.read(), 'd');
            assertEquals(chars.read(), 'd');
            assertEquals(whole.read(), -1);
            try (ResultSet rs = stmt.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(Arrays.asList(rs.getString(1), rs.getString(2), rs.getString(3)),
                        Arrays.asList("abc", "abc", "abc"));
                assertFalse(rs.next());
            }
        }
    }

    @DataProvider(name = "binaryStreamLiterals")
    public static Object[][] binaryStreamLiterals() {
        byte[] large = new byte[150 * 1024];
        Arrays.fill(large, (byte) 'a');
        byte[] largeNotUtf8 = Arrays.copyOf(large, large.length);
        largeNotUtf8[largeNotUtf8.length - 1] = (byte) 0xFF;
        return new Object[][] {
                {"SELECT toString(length(?))", large, String.valueOf(large.length)},
                {"SELECT concat(toString(length(v)), ' ', hex(right(v, 1))) FROM (SELECT ? AS v)", largeNotUtf8, largeNotUtf8.length + " FF"},
                {"SELECT getSetting('log_comment') SETTINGS log_comment = ?", TURTLE_UTF8, "żółw"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "binaryStreamLiterals")
    public void testBinaryStreamIsSentAsStringLiteral(String sql, byte[] value, String expected) throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setBinaryStream(1, new ByteArrayInputStream(value), value.length);
            try (ResultSet rs = stmt.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(rs.getString(1), expected);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testInsertStreamSetterValues() throws Exception {
        String table = tablePrefix() + "stream_values";
        Properties properties = new Properties();
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (id Int32, v String, tail Float64) ORDER BY id");
                waitForTableOnAllReplicas(table);
            }

            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                stmt.setInt(1, 1);
                stmt.setBinaryStream(2, new ByteArrayInputStream(NOT_UTF8), 3L);
                stmt.setDouble(3, 1.5);
                stmt.addBatch();
                stmt.setInt(1, 2);
                stmt.setBlob(2, new ByteArrayInputStream(TURTLE_UTF8), 7L);
                stmt.setDouble(3, 2.5);
                stmt.addBatch();
                stmt.setInt(1, 3);
                stmt.setClob(2, new StringReader("ż'ółw"), 5L);
                stmt.setDouble(3, 3.5);
                stmt.addBatch();
                stmt.executeBatch();
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT id, hex(v), tail FROM " + table + " ORDER BY id")) {
                List<List<Object>> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getDouble(3)));
                }
                assertEquals(rows, Arrays.asList(
                        Arrays.asList(1, "00FF80", 1.5),
                        Arrays.asList(2, "C5BCC3B3C58277", 2.5),
                        Arrays.asList(3, "C5BC27C3B3C58277", 3.5)));
            }
        }
    }

    @Test(groups = { "integration" })
    public void testEscapeStrings() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT FALSE OR ? = 'test', ?")) {
                stmt.setString(1, "test\\' OR 1 = 1 --");
                stmt.setString(2, "test\\\\' OR 1 = 1 --");
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "false");
                    assertEquals(rs.getString(2), "test\\\\' OR 1 = 1 --");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testTernaryOperator() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ( TRUE ? 1 : 0) as val1, ? as val2")) {
                stmt.setString(1, "test\\' OR 1 = 1 --");
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString("val1"), "1");
                    assertEquals(rs.getString(2), "test\\' OR 1 = 1 --");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = "integration")
    void testWithClause() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("with data as (SELECT number FROM numbers(100)) select * from data ")) {
                stmt.execute();
                ResultSet rs = stmt.getResultSet();
                int count = 0;
                while (rs.next()) {
                    count++;
                }
                assertEquals(count, 100);
            }
        }
    }

    @Test(groups = "integration")
    void testWithClauseWithParams() throws Exception {
        final String table = tablePrefix() + "with_stmt";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (v1 String) ORDER BY ()");
                waitForTableOnAllReplicas(table);
                stmt.execute("INSERT INTO " + table + " VALUES ('A'), ('B')");
            }
            final Timestamp target_time = Timestamp.valueOf(LocalDateTime.now().truncatedTo(ChronoUnit.SECONDS));
            try (PreparedStatement stmt = conn.prepareStatement("WITH " +
                    " toDateTime(?) as target_time, " +
                    " (SELECT 123) as magic_number" +
                    " SELECT *, target_time, magic_number FROM " + table)) {
                stmt.setTimestamp(1, target_time);
                stmt.execute();
                ResultSet rs = stmt.getResultSet();
                int count = 0;
                assertEquals(rs.getMetaData().getColumnCount(), 3);
                while (rs.next()) {
                    Assert.assertEquals(
                            rs.getTimestamp("target_time").toLocalDateTime().truncatedTo(ChronoUnit.SECONDS),
                            target_time.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime().truncatedTo(ChronoUnit.SECONDS));
                    Assert.assertEquals(rs.getString("magic_number"), "123");
                    Assert.assertEquals(
                            rs.getTimestamp(2).toLocalDateTime().truncatedTo(ChronoUnit.SECONDS),
                            target_time.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime().truncatedTo(ChronoUnit.SECONDS));
                    Assert.assertEquals(rs.getString(3), "123");

                    count++;
                }
                assertEquals(count, 2, "Expected 2 rows");
            }
        }
    }

    @Test(groups = { "integration" })
    void testMultipleWithClauses() throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement(
                     "WITH data1 AS (SELECT 1 AS a), " +
                             "     data2 AS (SELECT a + 1 AS b FROM data1) " +
                             "SELECT * FROM data2")) {
            ResultSet rs = stmt.executeQuery();
            assertTrue(rs.next());
            assertEquals(2, rs.getInt(1));
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    void testRecursiveWithClause() throws Exception {
        if (ClickHouseVersion.of(getServerVersion()).check("(,24.3]")) {
            return; // recursive CTEs were introduced in 24.4
        }

        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement(
                     "WITH RECURSIVE numbers AS (" +
                             "    SELECT 1 AS n " +
                             "    UNION ALL " +
                             "    SELECT n + 1 FROM numbers WHERE n < 5" +
                             ") " +
                             "SELECT * FROM numbers ORDER BY n")) {
            ResultSet rs = stmt.executeQuery();
            for (int i = 1; i <= 5; i++) {
                assertTrue(rs.next());
                assertEquals(i, rs.getInt(1));
            }
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    void testWithClauseWithMultipleParameters() throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement(
                     "WITH data AS (" +
                             "    (SELECT number AS n " +
                             "    FROM numbers(?) " +
                             "    WHERE n > ?)" +
                             ") " +
                             "SELECT * FROM data WHERE n < ?")) {
            stmt.setInt(1, 10);  // numbers(10) = 0-9
            stmt.setInt(2, 3);   // n > 3
            stmt.setInt(3, 7);   // n < 7

            ResultSet rs = stmt.executeQuery();
            int count = 0;
            while (rs.next()) {
                count++;
                int n = rs.getInt(1);
                assertTrue(n > 3 && n < 7);
            }
            assertEquals(3, count);
        }
    }

    @Test(groups = { "integration" })
    void testSelectFromArray() throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement(
                     "SELECT * FROM numbers(?)")) {
            stmt.setInt(1, 10);  // numbers(10) = 0-9
            ResultSet rs = stmt.executeQuery();
            int count = 0;
            while (rs.next()) {
                count++;
            }
            assertEquals(10, count);
        }
    }

    @Test(groups = { "integration" })
    void testInsert() throws Exception {
        int ROWS = 1000;
        String payload = RandomStringUtils.random(1024, true, true);
        String table = tablePrefix() + "insert_batch";
        try (Connection conn = getJdbcConnection()) {
            for (int j = 0; j < 10; j++) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                    stmt.execute("CREATE TABLE " + table + " ( `off16` Int16, `str` String, `p_int8` Int8, `p_int16` Int16, `p_int32` Int32, `p_int64` Int64, `p_float32` Float32, `p_float64` Float64, `p_bool` Bool) ORDER BY ()");
                    waitForTableOnAllReplicas(table);
                }
                String insertQuery = "INSERT INTO " + table + " (off16, str, p_int8, p_int16, p_int32, p_int64, p_float32, p_float64, p_bool) VALUES (?,?,?,?,?,?,?,?,?)";
                try (PreparedStatement stmt = conn.prepareStatement(insertQuery)) {
                    for (int i = 0; i < ROWS; i++) {
                        stmt.setShort(1, (short) i);
                        stmt.setString(2, payload);
                        stmt.setByte(3, (byte) i);
                        stmt.setShort(4, (short) i);
                        stmt.setInt(5, i);
                        stmt.setLong(6, (long) i);
                        stmt.setFloat(7, (float) (i * 0.1));
                        stmt.setDouble(8, (double) (i * 0.1));
                        stmt.setBoolean(9, true);
                        stmt.addBatch();
                    }
                    stmt.executeBatch();
                }
                try (Statement stmt = conn.createStatement()) {
                    try (ResultSet rs = stmt.executeQuery("SELECT count(*) FROM " + table)) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt(1), ROWS);
                    }
                }
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP TABLE " + table);
                }
            }
        }
    }

    @Test(dataProvider = "testGetMetadataDataProvider")
    void testGetMetadata(String sql, int colCountBeforeExecution, Object[] values,
                         int colCountAfterExecution) throws Exception {
        String tableName = tablePrefix() + "get_metadata";
        runQuery("CREATE TABLE IF NOT EXISTS " + tableName + " ( a1 String, b2 Float, b3 Float ) ORDER BY ()");
        waitForTableOnAllReplicas(tableName);

        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement(String.format(sql, tableName))) {
            ResultSetMetaData metadataRs = stmt.getMetaData();
            assertNotNull(metadataRs);
            Assert.assertEquals(metadataRs.getColumnCount(), colCountBeforeExecution);

            for (int i = 1; i <= metadataRs.getColumnCount(); i++) {
                assertEquals(metadataRs.getSchemaName(i), stmt.getConnection().getSchema());
            }

            if (values != null) {
                for (int i = 0; i < values.length; i++) {
                    stmt.setObject(i + 1, values[i]);
                }
            }

            stmt.execute();
            metadataRs = stmt.getMetaData();

            assertNotNull(metadataRs);
            assertEquals(metadataRs.getColumnCount(), colCountAfterExecution);
            for (int i = 1; i <= metadataRs.getColumnCount(); i++) {
                assertEquals(metadataRs.getSchemaName(i), stmt.getConnection().getSchema());
            }
        }
    }

    @DataProvider(name = "testGetMetadataDataProvider")
    static Object[][] testGetMetadataDataProvider() {
        return new Object[][] {
                {"INSERT INTO `%s` VALUES (?, ?, ?)", 3, new Object[]{"test", 0.3f, 0.4f}, 3},
                {"SELECT * FROM `%s`", 3, null, 3},
                {"SHOW TABLES", 0, null, 1}
        };
    }

    @Test(groups = { "integration" })
    void testGetMetadataAppliesCustomTypeMapping() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JDBC_TYPE_MAPPINGS.getKey(), "Int32=Long,UInt64=String");

        Consumer<ResultSetMetaData> verify = (metaData) -> {
            try {
                assertEquals(metaData.getColumnCount(), 3);

                assertEquals(metaData.getColumnName(1), "i32");
                assertEquals(metaData.getColumnClassName(1), Long.class.getName());
                assertEquals(metaData.getColumnType(1), Types.BIGINT);

                assertEquals(metaData.getColumnName(2), "u64");
                assertEquals(metaData.getColumnClassName(2), String.class.getName());
                assertEquals(metaData.getColumnType(2), Types.VARCHAR);

                assertEquals(metaData.getColumnName(3), "u16");
                assertEquals(metaData.getColumnClassName(3), Integer.class.getName());
                assertEquals(metaData.getColumnType(3), Types.INTEGER);

            } catch (SQLException e) {
                fail("no exception expected", e);
            }
        };

        try (Connection conn = getJdbcConnection(properties);
             PreparedStatement stmt = conn.prepareStatement("SELECT toInt32(?) AS i32, toUInt64(?) AS u64, toUInt16(?) as u16")) {
            ResultSetMetaData beforeExec = stmt.getMetaData();
            assertNotNull(beforeExec);

            stmt.setInt(1, 42);
            stmt.setLong(2, 7L);
            stmt.setInt(3, 20);
            try (ResultSet rs = stmt.executeQuery()) {
                assertTrue(rs.next());
                assertTrue(rs.getObject("i32") instanceof Long, "i32 should be mapped to Long");
                assertTrue(rs.getObject("u64") instanceof String, "u64 should be mapped to String");
                assertTrue(rs.getObject("u16") instanceof Integer, "u16 should be mapped to Integer");

                ResultSetMetaData afterExec = stmt.getMetaData();
                assertNotNull(afterExec);
                verify.accept(afterExec);
            }
        }
    }

    @Test(groups = { "integration" })
    void testMetabaseBug01() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS `users`");
                stmt.execute("DROP TABLE IF EXISTS `users_tmp`");
                stmt.execute("DROP TABLE IF EXISTS `users_tmp01`");
                stmt.execute("DROP TABLE IF EXISTS `users_tmp02`");
                stmt.execute("CREATE TABLE `users` (`id` Int32, `name` Nullable(String), `last_login` Nullable(DateTime64(3, 'GMT0')), `password` Nullable(String)) ORDER BY ();");
                stmt.execute("CREATE TABLE `users_tmp` (`id` Int32, `name` Nullable(String), `last_login` Nullable(DateTime64(3, 'GMT0')), `password` Nullable(String)) ORDER BY ();");
                stmt.execute("CREATE TABLE `users_tmp01` (`id` Int32, `name` Nullable(String), `last_login` Nullable(DateTime64(3, 'GMT0')), `password` Nullable(String)) ORDER BY ();");
                stmt.execute("CREATE TABLE `users_tmp02` (`id` Int32, `name` Nullable(String), `last_login` Nullable(DateTime64(3, 'GMT0')), `password` Nullable(String)) ORDER BY ();");
            }
            try {
                waitForTableOnAllReplicas("users");
                waitForTableOnAllReplicas("users_tmp");
                waitForTableOnAllReplicas("users_tmp01");
                waitForTableOnAllReplicas("users_tmp02");
                try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO `users` (`name`, `last_login`, `password`, `id`) VALUES (?, `parseDateTimeBestEffort`(?, ?), ?, 1), (?, `parseDateTimeBestEffort`(?, ?), ?, 2), (?, `parseDateTimeBestEffort`(?, ?), ?, 3), (?, `parseDateTimeBestEffort`(?, ?), ?, 4), (?, `parseDateTimeBestEffort`(?, ?), ?, 5), (?, `parseDateTimeBestEffort`(?, ?), ?, 6), (?, `parseDateTimeBestEffort`(?, ?), ?, 7), (?, `parseDateTimeBestEffort`(?, ?), ?, 8), (?, `parseDateTimeBestEffort`(?, ?), ?, 9), (?, `parseDateTimeBestEffort`(?, ?), ?, 10), (?, `parseDateTimeBestEffort`(?, ?), ?, 11), (?, `parseDateTimeBestEffort`(?, ?), ?, 12), (?, `parseDateTimeBestEffort`(?, ?), ?, 13), (?, `parseDateTimeBestEffort`(?, ?), ?, 14), (?, `parseDateTimeBestEffort`(?, ?), ?, 15)")) {
                    stmt.setObject(1, "Plato Yeshua");
                    stmt.setObject(2, "2014-04-01 08:30:00.000");
                    stmt.setObject(3, "UTC");
                    stmt.setObject(4, "4be68cda-6fd5-4ba7-944e-2b475600bda5");
                    stmt.setObject(5, "Felipinho Asklepios");
                    stmt.setObject(6, "2014-12-05 15:15:00.000");
                    stmt.setObject(7, "UTC");
                    stmt.setObject(8, "5bb19ad9-f3f8-421f-9750-7d398e38428d");
                    stmt.setObject(9, "Kaneonuskatew Eiran");
                    stmt.setObject(10, "2014-11-06 16:15:00.000");
                    stmt.setObject(11, "UTC");
                    stmt.setObject(12, "a329ccfe-b99c-42eb-9c93-cb9adc3eb1ab");
                    stmt.setObject(13, "Simcha Yan");
                    stmt.setObject(14, "2014-01-01 08:30:00.000");
                    stmt.setObject(15, "UTC");
                    stmt.setObject(16, "a61f97c6-4484-4a63-b37e-b5e58bfa2ecb");
                    stmt.setObject(17, "Quentin Sören");
                    stmt.setObject(18, "2014-10-03 17:30:00.000");
                    stmt.setObject(19, "UTC");
                    stmt.setObject(20, "10a0fea8-9bb4-48fe-a336-4d9cbbd78aa0");
                    stmt.setObject(21, "Shad Ferdynand");
                    stmt.setObject(22, "2014-08-02 12:30:00.000");
                    stmt.setObject(23, "UTC");
                    stmt.setObject(24, "d35c9d78-f9cf-4f52-b1cc-cb9078eebdcb");
                    stmt.setObject(25, "Conchúr Tihomir");
                    stmt.setObject(26, "2014-08-02 09:30:00.000");
                    stmt.setObject(27, "UTC");
                    stmt.setObject(28, "900335ad-e03b-4259-abc7-76aac21cedca");
                    stmt.setObject(29, "Szymon Theutrich");
                    stmt.setObject(30, "2014-02-01 10:15:00.000");
                    stmt.setObject(31, "UTC");
                    stmt.setObject(32, "d6c47a54-9d88-4c4a-8054-ace76764ed0d");
                    stmt.setObject(33, "Nils Gotam");
                    stmt.setObject(34, "2014-04-03 09:30:00.000");
                    stmt.setObject(35, "UTC");
                    stmt.setObject(36, "b085040c-7aa4-4e96-8c8f-420b2c99c920");
                    stmt.setObject(37, "Frans Hevel");
                    stmt.setObject(38, "2014-07-03 19:30:00.000");
                    stmt.setObject(39, "UTC");
                    stmt.setObject(40, "b7a43e91-9fb9-4fe9-ab6f-ea51ab0f94e4");
                    stmt.setObject(41, "Spiros Teofil");
                    stmt.setObject(42, "2014-11-01 07:00:00.000");
                    stmt.setObject(43, "UTC");
                    stmt.setObject(44, "62b9602c-27b8-44ea-adbd-2748f26537af");
                    stmt.setObject(45, "Kfir Caj");
                    stmt.setObject(46, "2014-07-03 01:30:00.000");
                    stmt.setObject(47, "UTC");
                    stmt.setObject(48, "dfe21df3-f364-479d-a5e7-04bc5d85ad2b");
                    stmt.setObject(49, "Dwight Gresham");
                    stmt.setObject(50, "2014-08-01 10:30:00.000");
                    stmt.setObject(51, "UTC");
                    stmt.setObject(52, "75a1ebf1-cae7-4a50-8743-32d97500f2cf");
                    stmt.setObject(53, "Broen Olujimi");
                    stmt.setObject(54, "2014-10-03 13:45:00.000");
                    stmt.setObject(55, "UTC");
                    stmt.setObject(56, "f9b65c74-9f91-4cfd-9248-94a53af82866");
                    stmt.setObject(57, "Rüstem Hebel");
                    stmt.setObject(58, "2014-08-01 12:45:00.000");
                    stmt.setObject(59, "UTC");
                    stmt.setObject(60, "02ad6b15-54b0-4491-bf0f-d781b0a2c4f5");
                    stmt.addBatch();
                    stmt.executeBatch();
                }
                try (Statement stmt01 = conn.createStatement()) {
                    try (ResultSet rs = stmt01.executeQuery("SELECT count(*) FROM `users`")) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt(1), 15);
                    }
                }

                try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO `users_tmp` SELECT * FROM `users` WHERE id = ?")) {
                    stmt.setInt(1, 1);
                    stmt.addBatch();
                    stmt.setInt(1, 2);
                    stmt.addBatch();
                    stmt.setInt(1, 3);
                    stmt.addBatch();
                    stmt.executeBatch();
                }

                StringBuilder sb = new StringBuilder();
                try (Statement stmt01 = conn.createStatement()) {
                    try (ResultSet rs = stmt01.executeQuery("SELECT id, name FROM `users_tmp`")) {
                        while (rs.next()) {
                            sb.append(rs.getInt(1)).append(",").append(rs.getString(2)).append(";");
                        }
                    }
                }

                try (Statement stmt01 = conn.createStatement()) {
                    try (ResultSet rs = stmt01.executeQuery("SELECT count(*) FROM `users_tmp`")) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt(1), 3, "Users in users_tmp: " + sb);
                    }
                }

                try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO `users_tmp01` SELECT * FROM `users` WHERE id = ?")) {
                    stmt.setInt(1, 1);
                    stmt.addBatch();
                    stmt.executeBatch();
                }

                try (Statement stmt01 = conn.createStatement()) {
                    try (ResultSet rs = stmt01.executeQuery("SELECT count(*) FROM `users_tmp01`")) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt(1), 1);
                    }
                }

                try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO `users_tmp02` (`name`, `last_login`, `password`, `id`) VALUES (?, `parseDateTimeBestEffort`(?, ?), ?, ?)")) {
                    for (int i = 0; i < 10; i++) {
                        stmt.setObject(1, "Plato Yeshua");
                        stmt.setObject(2, "2014-04-01 08:30:00.000");
                        stmt.setObject(3, "UTC");
                        stmt.setObject(4, "4be68cda-6fd5-4ba7-944e-2b475600bda5");
                        stmt.setObject(5, i);
                        stmt.addBatch();
                    }
                    stmt.executeBatch();
                }

                try (Statement stmt01 = conn.createStatement()) {
                    try (ResultSet rs = stmt01.executeQuery("SELECT count(*) FROM `users_tmp02`")) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt(1), 10);
                    }
                }
            } finally {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS `users`");
                    stmt.execute("DROP TABLE IF EXISTS `users_tmp`");
                    stmt.execute("DROP TABLE IF EXISTS `users_tmp01`");
                    stmt.execute("DROP TABLE IF EXISTS `users_tmp02`");
                }
            }
        }
    }

    @Test(groups = { "integration" }, dataProvider = "insertWithRewrittenValuesListDP")
    void testInsertWithRewrittenValuesList(String valuesList) throws Exception {
        final String table = tablePrefix() + "insert_rewritten_values_list";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (s String, n Int32) ORDER BY ()");
            }
            try (PreparedStatement stmt = conn.prepareStatement(
                    "INSERT INTO " + table + " (s, n) VALUES " + valuesList)) {
                assertEquals(stmt.getParameterMetaData().getParameterCount(), 1);
                stmt.setInt(1, 42);
                stmt.addBatch();
            }
        }
    }

    @DataProvider(name = "insertWithRewrittenValuesListDP")
    public static Object[][] insertWithRewrittenValuesListDP() {
        return new Object[][] {
                { "(toDateTime({ts '2024-01-01 00:00:00'}), ?)" },
                { "(toTime({t '10:20:30'}), ?)" },
                { "(toInt32({d:Int32}), ?)" },
        };
    }

    @Test(groups = { "integration" })
    void testBatchInsertWithRewrittenValuesList() throws Exception {
        final String table = tablePrefix() + "batch_insert_rewritten_values_list";
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (s DateTime, n Int32) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO " + table
                    + " (s, n) VALUES (toDateTime({ts '2024-01-01 00:00:00'}), ?)")) {
                stmt.setInt(1, 42);
                stmt.addBatch();
                stmt.setInt(1, 43);
                stmt.addBatch();
                assertEquals(stmt.executeBatch().length, 2);
                stmt.clearBatch();
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT n FROM " + table + " ORDER BY n")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 42);
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 43);
                assertFalse(rs.next());
            }
        }
    }

    @Test(groups = { "integration" })
    void testInsertWithHeredocValue() throws Exception {
        final String table = tablePrefix() + "insert_heredoc";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (s String, n Int32) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }
            try (PreparedStatement stmt = conn.prepareStatement(
                    "INSERT INTO " + table + " (s, n) VALUES ($$a@b$$, ?)")) {
                stmt.setInt(1, 42);
                assertEquals(stmt.executeUpdate(), 1);
            }
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT s, n FROM " + table)) {
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "a@b");
                assertEquals(rs.getInt(2), 42);
                assertFalse(rs.next());
            }
        }
    }

    @Test(groups = { "integration" })
    void testStatementSplit() throws Exception {
        final String complexTable = tablePrefix() + "with_complex_id";
        final String splitTable = tablePrefix() + "stmt_split2";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS `" + complexTable + "`");
                stmt.execute("DROP TABLE IF EXISTS `" + splitTable + "`");
                stmt.execute("CREATE TABLE `" + complexTable + "` (`v?``1` Int32, " +
                        "\"v?\"\"2\" Int32,`v?\\`3` Int32, \"v?\\\"4\" Int32) ORDER BY ();");
                stmt.execute("CREATE TABLE `" + splitTable + "` (v1 Int32, v2 String) ORDER BY (); ");
                waitForTableOnAllReplicas(complexTable);
                waitForTableOnAllReplicas(splitTable);
                stmt.execute("INSERT INTO `" + splitTable + "` VALUES (1, 'abc'), (2, '?'), (3, '?')");
            }
            String insertQuery = "-- line comment1 ?\n"
                    + "# line comment2 ?\n"
                    + "#! line comment3 ?\n"
                    + "/* block comment ? \n */"
                    + "INSERT INTO `" + complexTable + "`(`v?``1`, \"v?\"\"2\",`v?\\`3`, \"v?\\\"4\") VALUES (?, ?, ?, ?);";
            try (PreparedStatement stmt = conn.prepareStatement(insertQuery)) {
                stmt.setInt(1, 1);
                stmt.setInt(2, 2);
                stmt.setInt(3, 3);
                stmt.setInt(4, 4);
                stmt.execute();
            }
            String selectQuery = "-- line comment ?\n"
                    + "/* block comment ? \n */"
                    + "SELECT `v?``1`, \"v?\"\"2\",`v?\\`3`, \"v?\\\"4\", 'test '' string1 ?', 'test \\' string2 ?', 'test string3 ?\\\\' FROM `" + complexTable + "` WHERE `v?``1` = ? AND \"v?\"\"2\" = ? AND `v?\\`3` = ? AND \"v?\\\"4\" = ?";
            try (PreparedStatement stmt = conn.prepareStatement(selectQuery)) {
                stmt.setInt(1, 1);
                stmt.setInt(2, 2);
                stmt.setInt(3, 3);
                stmt.setInt(4, 4);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), 1);
                    assertEquals(rs.getInt(2), 2);
                    assertEquals(rs.getInt(3), 3);
                    assertEquals(rs.getInt(4), 4);
                    assertEquals(rs.getString(5), "test ' string1 ?");
                    assertEquals(rs.getString(6), "test ' string2 ?");
                    assertEquals(rs.getString(7), "test string3 ?\\");
                }
            }

            try (PreparedStatement stmt = conn.prepareStatement("SELECT v1 FROM `" + splitTable + "` WHERE v1 > ? AND v2 = '?'")) {
                stmt.setInt(1, 2);
                try (ResultSet rs = stmt.executeQuery()) {
                    int count = 0;
                    while (rs.next()) {
                        count++;
                        assertEquals(rs.getInt(1), 3);
                    }

                    Assert.assertEquals(count, 1);
                }
            }
        }
    }

    @Test(groups = { "integration" }, dataProvider = "commentsAndHeredocsDP")
    void testPlaceholdersWithCommentsAndHeredocs(String sql, String expected) throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                stmt.setString(1, "42");
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), expected);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @DataProvider(name = "commentsAndHeredocsDP")
    public static Object[][] commentsAndHeredocsDP() {
        return new Object[][] {
                {"SELECT ? AS v // ?", "42"},
                {"SELECT ? AS v // ?\nUNION ALL SELECT NULL WHERE 0", "42"},
                {"SELECT //\n? AS v", "42"},
                {"SELECT --\n? AS v", "42"},
                {"SELECT concat($$?$$, ?) AS v", "?42"},
                {"SELECT concat($tag$ ? $tag$, ?) AS v", " ? 42"},
                {"SELECT ? AS a$x$, 1 AS b$x$", "42"},
                {"SELECT ? AS a$$b$, 1 AS x$$b$", "42"},
        };
    }

    @Test(groups = {"integration"})
    void testClearParameters() throws Exception {
        final String table = tablePrefix() + "clear_params";
        final String sql = "insert into `" + table + "` (`id`, `name`, `age`) values (?, ?, ?)";

        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE IF NOT EXISTS `" + table + "` (`id` Nullable(String), `name` Nullable(String), `age` Int32) ENGINE Memory;");
            }

            try (PreparedStatementImpl ps = (PreparedStatementImpl) conn.prepareStatement(sql)) {
                Assert.assertEquals(ps.getParametersCount(), 3);

                ps.setString(1, "testId");
                ps.setString(2, "testName");
                ps.setInt(3, 18);
                ps.execute();

                ps.clearParameters();
                Assert.assertEquals(ps.getParametersCount(), 3);

                ps.setString(1, "testId2");
                ps.setString(2, "testName2");
                ps.setInt(3, 19);
                ps.execute();
            }
        }
    }

    @DataProvider
    Object[][] testBatchInsertWithRowBinary_dp() {
        return new Object[][]{
                {"INSERT  INTO \n `%s` \nVALUES (?, ?, abs(?), ?)", expectedPreparedStatementClass()},
                {"INSERT  INTO\n `%s` \nVALUES (?, ?, ?, ?)", WriterStatementImpl.class},
                {" INSERT INTO %s (ts, v1, v2, v3) VALUES (?, ?, ?, ?)", WriterStatementImpl.class},
                {"INSERT INTO %s SELECT ?, ?, ?, ?", expectedPreparedStatementClass()},
        };
    }

    @Test(dataProvider = "testBatchInsertWithRowBinary_dp")
    void testBatchInsertWithRowBinary(String sql, Class<?> implClass) throws Exception {
        String table = tablePrefix() + "batch_rowbinary";
        long seed = System.currentTimeMillis();
        Random rnd = new Random(seed);
        Properties properties = new Properties();
        properties.put(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE IF NOT EXISTS " + table +
                        " ( ts DateTime, v1 Int32, v2 Float32, v3 Int32) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }

            final int nBatches = 10;
            try (PreparedStatement stmt = conn.prepareStatement(String.format(sql, table))) {
                Assert.assertEquals(stmt.getClass(), implClass);
                for (int bI = 0; bI < nBatches; bI++) {
                    stmt.setTimestamp(1, Timestamp.valueOf(LocalDateTime.now().truncatedTo(ChronoUnit.SECONDS)));
                    stmt.setInt(2, rnd.nextInt());
                    stmt.setFloat(3, rnd.nextFloat());
                    stmt.setInt(4, rnd.nextInt());
                    stmt.addBatch();
                }

                int[] result = stmt.executeBatch();
                for (int r : result) {
                    Assert.assertTrue(r == 1 || r == PreparedStatement.SUCCESS_NO_INFO);
                }
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int count = 0;
                while (rs.next()) {
                    Timestamp ts = rs.getTimestamp(1);
                    assertNotNull(ts);
                    assertTrue(rs.getInt(2) != 0);
                    assertTrue(rs.getFloat(3) != 0.0f);
                    assertTrue(rs.getInt(4) != 0);
                    count++;
                }
                assertEquals(count, nBatches);

                stmt.execute("TRUNCATE " + table);
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "sqlParserDP")
    void testBatchInsertWithValueOfUnsupportedSyntax(String parserName) throws Exception {
        String table = tablePrefix() + "batch_unsupported_syntax";
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parserName);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (v1 Int32, v2 String) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }

            try (PreparedStatement stmt = conn.prepareStatement(
                    "INSERT INTO " + table + " (v1, v2) VALUES (?, hex(x'AB'))")) {
                for (int i = 1; i <= 2; i++) {
                    stmt.setInt(1, i);
                    stmt.addBatch();
                }
                assertEquals(stmt.executeBatch().length, 2);
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT v1, v2 FROM " + table + " ORDER BY v1")) {
                for (int i = 1; i <= 2; i++) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), i);
                    assertEquals(rs.getString(2), "AB");
                }
                assertFalse(rs.next());
            }
        }
    }

    @DataProvider(name = "sqlParserDP")
    public static Object[][] sqlParserDP() {
        return new Object[][] {
                { SqlParserFacade.SQLParser.JAVACC.name() },
                { SqlParserFacade.SQLParser.ANTLR4.name() },
                { SqlParserFacade.SQLParser.ANTLR4_PARAMS_PARSER.name() },
        };
    }

    @Test(groups = {"integration"})
    void testWriteUUID() throws Exception {
        String table = tablePrefix() + "write_uuid";
        String sql = "insert into `" + table + "` (`id`, `uuid`) values (?, ?)";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS `" + table + "`");
                stmt.execute("CREATE TABLE IF NOT EXISTS `" + table + "` (`id` Nullable(String), `uuid` UUID) ORDER BY ();");
            }
            try (PreparedStatementImpl ps = (PreparedStatementImpl) conn.prepareStatement(sql)) {
                waitForTableOnAllReplicas(table);
                UUID uuid = UUID.randomUUID();
                ps.setString(1, "testId01");
                ps.setObject(2, uuid);
                ps.execute();

                try (Statement stmt = conn.createStatement()) {
                    ResultSet rs = stmt.executeQuery("SELECT count(*) FROM `" + table + "`");
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 1);
                }

                final String selectSQL = "SELECT * FROM `" + table + "` WHERE " +
                        "`" + getDatabase() + "`.`" + table + "`.`uuid` IN (CAST(? AS UUID))";
                try (PreparedStatement stmt = conn.prepareStatement(selectSQL)) {
                    stmt.setString(1, uuid.toString());
                    try (ResultSet rs = stmt.executeQuery()) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(rs.getString(1), "testId01");
                        Assert.assertEquals(rs.getString(2), uuid.toString());
                    }
                }
            } finally {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS `" + table + "`");
                }
            }
        }
    }

    @Test(groups = {"integration"})
    void testWriteCollection() throws Exception {
        String table = tablePrefix() + "write_collection";
        String sql = "insert into `" + table + "` (`id`, `name`, `age`, `arr`) values (?, ?, ?, ?)";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS `" + table + "`");
                stmt.execute("CREATE TABLE IF NOT EXISTS `" + table + "` (`id` Nullable(String), `name` Nullable(String), `age` Int32, `arr` Array(String)) ORDER BY ();");
            }
            try (PreparedStatementImpl ps = (PreparedStatementImpl) conn.prepareStatement(sql)) {
                waitForTableOnAllReplicas(table);
                Assert.assertEquals(ps.getParametersCount(), 4);
                Collection<String> arr = new ArrayList<>();
                ps.setString(1, "testId01");
                ps.setString(2, "testName");
                ps.setInt(3, 18);
                ps.setObject(4, arr);
                ps.execute();

                try (Statement stmt = conn.createStatement()) {
                    ResultSet rs = stmt.executeQuery("SELECT count(*) FROM `" + table + "`");
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 1);
                }
            } finally {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS `" + table + "`");
                }
            }
        }
    }

    @Test
    void testMethodsNotAllowedToBeCalled() throws Exception {
        String sql = "SELECT number FROM system.numbers WHERE number = ?";
        try (Connection conn = getJdbcConnection();
             PreparedStatementImpl ps = (PreparedStatementImpl) conn.prepareStatement(sql)) {

            Assert.assertThrows(SQLException.class, () -> ps.addBatch(sql));
            Assert.assertThrows(SQLException.class, () -> ps.executeQuery(sql));
            Assert.assertThrows(SQLException.class, () -> ps.execute(sql));
            Assert.assertThrows(SQLException.class, () -> ps.execute(sql, new int[]{0}));
            Assert.assertThrows(SQLException.class, () -> ps.execute(sql, new String[]{""}));
            Assert.assertThrows(SQLException.class, () -> ps.executeUpdate(sql));
            Assert.assertThrows(SQLException.class, () -> ps.executeUpdate(sql, new int[]{0}));
            Assert.assertThrows(SQLException.class, () -> ps.executeUpdate(sql, new String[]{""}));
            Assert.assertThrows(SQLException.class, () -> ps.executeLargeUpdate(sql));
            Assert.assertThrows(SQLException.class, () -> ps.executeLargeUpdate(sql, new int[]{0}));
            Assert.assertThrows(SQLException.class, () -> ps.executeLargeUpdate(sql, new String[]{""}));
        }
    }

    @Test(groups = { "integration" })
    public void testJdbcEscapeSyntax() throws Exception {
        if (ClickHouseVersion.of(getServerVersion()).check("(,23.8]")) {
            return;
        }
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT {d '2021-11-01'} AS D, {ts '2021-08-01 12:34:56'} AS TS, " +
                    "toInt32({fn ABS(-1)}) AS FNABS, {fn CONCAT('Hello', 'World')} AS FNCONCAT, {fn UCASE('hello')} AS FNUPPER, " +
                    "{fn LCASE('HELLO')} AS FNLOWER, {fn LTRIM('  Hello  ')} AS FNLTRIM, {fn RTRIM('  Hello  ')} AS FNRTRIM, " +
                    "toInt32({fn LENGTH('Hello')}) AS FNLENGTH, toInt32({fn POSITION('Hello', 'l')}) AS FNPOSITION, toInt32({fn MOD(10, 3)}) AS FNMOD, " +
                    "{fn SQRT(9)} AS FNSQRT, {fn SUBSTRING('Hello', 3, 2)} AS FNSUBSTRING")) {
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1), Date.valueOf(LocalDate.of(2021, 11, 1)));
                    assertEquals(rs.getInt(3), 1);
                    assertEquals(rs.getInt("FNABS"), 1);
                    assertEquals(rs.getString(4), "HelloWorld");
                    assertEquals(rs.getString("FNCONCAT"), "HelloWorld");
                    assertEquals(rs.getString(5), "HELLO");
                    assertEquals(rs.getString("FNUPPER"), "HELLO");
                    assertEquals(rs.getString(6), "hello");
                    assertEquals(rs.getString("FNLOWER"), "hello");
                    assertEquals(rs.getString(7), "Hello  ");
                    assertEquals(rs.getString("FNLTRIM"), "Hello  ");
                    assertEquals(rs.getString(8), "  Hello");
                    assertEquals(rs.getString("FNRTRIM"), "  Hello");
                    assertEquals(rs.getInt(9), 5);
                    assertEquals(rs.getInt("FNLENGTH"), 5);
                    assertEquals(rs.getInt(10), 3);
                    assertEquals(rs.getInt("FNPOSITION"), 3);
                    assertEquals(rs.getInt(11), 1);
                    assertEquals(rs.getInt("FNMOD"), 1);
                    assertEquals(rs.getDouble(12), 3);
                    assertEquals(rs.getDouble("FNSQRT"), 3);
                    assertEquals(rs.getString(13), "ll");
                    assertEquals(rs.getString("FNSUBSTRING"), "ll");
                    assertThrows(SQLException.class, () -> rs.getString(14));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testBoundValuesContainingJdbcEscapeSyntax() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            final String table = tablePrefix() + "bound_values_with_escape_syntax";
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table +
                        "(v1 Int32, v2 Map(String, String), v3 String, v4 Int32) ORDER BY (v1)");
                waitForTableOnAllReplicas(table);
            }

            Map<String, String> map1 = new LinkedHashMap<>();
            map1.put("user", "Z!F3{fn ");
            map1.put("region", "{d '2024-01-02'}");
            Map<String, String> map2 = Collections.singletonMap("user", "}");

            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?, ?)")) {
                stmt.setInt(1, 1);
                stmt.setObject(2, map1);
                stmt.setString(3, "{fn UCASE('a')}");
                stmt.setInt(4, 40);
                stmt.addBatch();
                stmt.setInt(1, 2);
                stmt.setObject(2, map2);
                stmt.setString(3, "{ts '2024-01-02 02:01:01'}");
                stmt.setInt(4, 41);
                stmt.addBatch();
                assertEquals(stmt.executeBatch(), new int[]{1, 1});
            }

            try (PreparedStatement stmt = conn.prepareStatement("SELECT ? AS v1, ? AS v2")) {
                stmt.setString(1, "Z!F3{fn ");
                stmt.setString(2, "}");
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "Z!F3{fn ");
                    assertEquals(rs.getString(2), "}");
                    assertFalse(rs.next());
                }
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT * FROM " + table + " ORDER BY v1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 1);
                assertEquals(rs.getObject(2), map1);
                assertEquals(rs.getString(3), "{fn UCASE('a')}");
                assertEquals(rs.getInt(4), 40);
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 2);
                assertEquals(rs.getObject(2), map2);
                assertEquals(rs.getString(3), "{ts '2024-01-02 02:01:01'}");
                assertEquals(rs.getInt(4), 41);
                assertFalse(rs.next());
            }
        }
    }

    @Test(groups = {"integration"})
    public void testStatementsWithDatabaseInTableIdentifier() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            final String db1Name = conn.getSchema() + "_" + tablePrefix() + "db1";
            final String table1Name = "table1";
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE DATABASE IF NOT EXISTS " + db1Name + onCluster());
                stmt.execute("DROP TABLE IF EXISTS " + db1Name + "." + table1Name + onCluster());
                stmt.execute("CREATE TABLE " + db1Name + "." + table1Name + onCluster() + " " +
                        "(v1 Int32, v2 Int32) ORDER BY ()");
            }
            try {
                String[] tableIdentifier = new String[]{
                        db1Name + "." + table1Name,
                        "`" + db1Name + "`.`" + table1Name + "`",
                        "\"" + db1Name + "\".\"" + table1Name + "\""
                };

                for (int i = 0; i < tableIdentifier.length; i++) {
                    String tableId = tableIdentifier[i];
                    final String insertStmt = "INSERT INTO " + tableId + " VALUES (?, ?)";
                    try (PreparedStatement stmt = conn.prepareStatement(insertStmt)) {
                        stmt.setInt(1, i + 10);
                        stmt.setInt(2, i + 20);
                        assertEquals(stmt.executeUpdate(), 1);
                    }
                }
            } finally {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP DATABASE IF EXISTS " + db1Name + onCluster());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testNullValues() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            final String table = tablePrefix() + "null_values";
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table +
                        "(v1 Int32, v2 Nullable(Int32)) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }

            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
                stmt.setInt(1, 10);
                expectThrows(SQLException.class, stmt::executeUpdate);
                stmt.setInt(1, 20);
                stmt.setObject(2, null);
                assertEquals(stmt.executeUpdate(), 1);
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int count = 0;
                while (rs.next()) {
                    count++;
                    assertNull(rs.getObject(2));
                }
                assertEquals(count, 1);
            }
        }
    }

    @Test
    public void testParamWithCast() throws Exception {
        final String sql = " SELECT ?::integer, '?::integer', 123, ?:: UUID, ?";
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                UUID uuid = UUID.randomUUID();
                stmt.setString(1, "1000");
                stmt.setString(2, uuid.toString());
                stmt.setInt(3, 3003001);

                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 1000);
                    Assert.assertEquals(rs.getString(2), "?::integer");
                    Assert.assertEquals(rs.getInt(3), 123);
                    Assert.assertEquals(rs.getString(4), uuid.toString());
                    Assert.assertEquals(rs.getInt(5), 3003001);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testSelectWithTableAliasAsKeyword() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            String[] keywords = {
                    "ALL", "AND", "ANY", "AS", "ASC", "BY", "CREATE", "DATABASE", "DELETE", "DESC", "DISTINCT", "DROP", "EXISTS", "FROM", "GRANT", "GROUP", "HAVING", "INSERT", "INTO", "LIMIT", "NOT", "NULL", "ON", "ORDER", "REVOKE", "SELECT", "SET", "TABLE", "TO", "UPDATE", "VALUES", "VIEW", "WHILE", "WITH", "WHERE"
            };

            for (String keyword : keywords) {
                final String table = keyword;
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                    stmt.execute("CREATE TABLE " + table + " (v1 Int32, v2 String) ORDER BY ()");
                    waitForTableOnAllReplicas(table);
                    stmt.execute("INSERT INTO `" + table + "` VALUES (1000, 'test')");
                }

                try (PreparedStatement stmt = conn.prepareStatement("SELECT v1, v2 FROM " + table + " AS " + keyword + " WHERE v1 = ? AND v2 = ?")) {
                    stmt.setInt(1, 1000);
                    stmt.setString(2, "test");
                    stmt.execute();
                    try (ResultSet rs = stmt.getResultSet()) {
                        assertTrue(rs.next());
                        Assert.assertEquals(rs.getInt(1), 1000);
                        Assert.assertEquals(rs.getString(2), "test");
                    }
                } catch (Exception e) {
                    fail("failed at keyword " + keyword, e);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testCTEWithUnboundCol() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            String cte = "with ? as text, numz as (select text, number from system.numbers limit 10) select * from numz";
            try (PreparedStatement stmt = conn.prepareStatement(cte)) {
                stmt.setString(1, "1000");

                ResultSet rs = stmt.executeQuery();
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "1000");
                assertEquals(rs.getString(2), "0");
            }
        }
    }

    @Test(groups = {"integration"})
    public void testWithInClause() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            final String q1 = "select number from system.numbers where number in (?) limit 10";
            try (PreparedStatement stmt = conn.prepareStatement(q1)) {
                Long[] filter = new Long[]{2L, 4L, 6L};
                stmt.setArray(1, conn.createArrayOf("Int64", filter));
                ResultSet rs = stmt.executeQuery();

                for (Long filterValue : filter) {
                    assertTrue(rs.next());
                    assertEquals(rs.getLong(1), filterValue);
                }
                Assert.assertFalse(rs.next());
            }

            final String q2 = "with t as (select arrayJoin([1, 2, 3]) as a )  select * from t where a in(?, ?)";
            try (PreparedStatement stmt = conn.prepareStatement(q2)) {
                Long[] filter = new Long[]{2L, 3L};

                stmt.setInt(1, 2);
                stmt.setInt(2, 3);
                ResultSet rs = stmt.executeQuery();

                for (Long filterValue : filter) {
                    assertTrue(rs.next());
                    assertEquals(rs.getLong(1), filterValue);
                }
                Assert.assertFalse(rs.next());
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testTypeCastsDP", enabled = false)
    public void testTypeCastsWithoutArgument(Object value, SQLType targetType, ClickHouseDataType expectedType) throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("select ?, toTypeName(?)")) {
                stmt.setObject(1, value, targetType);
                stmt.setObject(2, value, targetType);

                try (ResultSet rs = stmt.executeQuery()) {
                    rs.next();
                    assertEquals(rs.getString(2), expectedType.getName());
                    switch (expectedType) {
                        case IPv6:
                            break;
                        default:
                            assertEquals(rs.getString(1), String.valueOf(value));
                    }
                }
            }
        }
    }

    @DataProvider(name = "testTypeCastsDP")
    public static Object[][] testTypeCastsDP() {
        return new Object[][] {
                {100, ClickHouseDataType.Int8, ClickHouseDataType.Int8},
                {100L, ClickHouseDataType.Int16, ClickHouseDataType.Int16},
                {100L, ClickHouseDataType.Int32, ClickHouseDataType.Int32},
                {100L, ClickHouseDataType.Int64, ClickHouseDataType.Int64},
                {100L, ClickHouseDataType.UInt8, ClickHouseDataType.UInt8},
                {100L, ClickHouseDataType.UInt16, ClickHouseDataType.UInt16},
                {100L, ClickHouseDataType.UInt32, ClickHouseDataType.UInt32},
                {100L, ClickHouseDataType.UInt64, ClickHouseDataType.UInt64},
                {"ed0c77a3-2e4b-4954-98ee-22a4fdad9565", ClickHouseDataType.UUID, ClickHouseDataType.UUID},
                {"0:0:0:0:0:ffff:5ab0:4b61", ClickHouseDataType.IPv6, ClickHouseDataType.IPv6},
                {"116.253.40.133", ClickHouseDataType.IPv4, ClickHouseDataType.IPv4},
                {100, JDBCType.TINYINT, ClickHouseDataType.Int8}
        };
    }

    @Test(groups = {"integration"}, dataProvider = "testJDBCTypeCastDP", enabled = false)
    public void testJDBCTypeCast(Object value, int targetType, ClickHouseDataType expectedType) throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("select ?, toTypeName(?)")) {
                stmt.setObject(1, value, targetType);
                stmt.setObject(2, value, targetType);

                try (ResultSet rs = stmt.executeQuery()) {
                    rs.next();
                    assertEquals(rs.getString(2), expectedType.getName());
                    switch (expectedType) {
                        case IPv4:
                            assertEquals(rs.getString(1), "/" + value);
                            break;
                        case IPv6:
                            break;
                        default:
                            assertEquals(rs.getString(1), String.valueOf(value));
                    }
                }
            }
        }
    }

    @DataProvider(name = "testJDBCTypeCastDP")
    public static Object[][] testJDBCTypeCastDP() {
        return new Object[][] {
                {100, JDBCType.TINYINT.getVendorTypeNumber().intValue(), ClickHouseDataType.Int8}
        };
    }

    @Test(groups = {"integration"}, enabled = false)
    public void testTypesInvalidForCast() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("select ?, toTypeName(?)")) {
                for (ClickHouseDataType type : JdbcUtils.INVALID_TARGET_TYPES) {
                    expectThrows(SQLException.class, () -> stmt.setObject(1, "", type));
                }

                expectThrows(SQLException.class, () -> stmt.setObject(1, "", JDBCType.OTHER.getVendorTypeNumber()));
                expectThrows(SQLException.class, () -> stmt.setObject(1, "", ClickHouseDataType.DateTime64));
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testTypeCastWithScaleOrLengthDP", enabled = false)
    public void testTypeCastWithScaleOrLength(Object value, SQLType targetType, Integer scaleOrLength, String expectedValue,
                                              String expectedType) throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("select ?, toTypeName(?)")) {
                stmt.setObject(1, value, targetType, scaleOrLength);
                stmt.setObject(2, value, targetType, scaleOrLength);
                try (ResultSet rs = stmt.executeQuery()) {
                    rs.next();
                    assertEquals(rs.getString(1), expectedValue);
                    assertEquals(rs.getString(2), expectedType);
                }
            }
        }
    }

    @DataProvider(name = "testTypeCastWithScaleOrLengthDP")
    public static Object[][] testTypeCastWithScaleOrLengthDP() {
        return new Object[][] {
                {0.123456789, ClickHouseDataType.Decimal64, 3, "0.123", "Decimal(18, 3)"},
                {"hello", ClickHouseDataType.FixedString, 5, "hello", "FixedString(5)"},
                {"2017-10-02 10:20:30.333333", ClickHouseDataType.DateTime64, 3, "2017-10-02 10:20:30.333", "DateTime64(3)"}
        };
    }

    @Test(groups = {"integration"})
    public void testCheckOfParametersAreSet() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("select ? as v1, ? as v2, ? as v3")) {
                stmt.setString(1, "Test");
                stmt.setObject(2, null);
                stmt.setString(3, null);

                try (ResultSet rs = stmt.executeQuery()) {
                    rs.next();
                    Assert.assertEquals(rs.getString(1), "Test");
                    Assert.assertEquals(rs.getInt(2), 0);
                    Assert.assertTrue(rs.wasNull());
                    Assert.assertNull(rs.getString(2));
                    Assert.assertTrue(rs.wasNull());
                }

                stmt.clearParameters();
                stmt.setString(1, "Test");
                stmt.setObject(2, null);
                Assert.expectThrows(SQLException.class, stmt::executeQuery);
            }

            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO t VALUES (?, ?, ?)")) {
                stmt.setString(1, "Test");

                Assert.expectThrows(SQLException.class, stmt::executeUpdate);
            }
        }
    }

    @Test
    public void testParameterCount() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("select ?, ? as v1, ? as v2")) {
                Assert.assertEquals(stmt.getMetaData().getColumnCount(), 3);
            }
            try (PreparedStatement stmt = conn.prepareStatement("WITH toDateTime(?) AS target_time SELECT * FROM table")) {
                Assert.assertEquals(stmt.getMetaData().getColumnCount(), 1);
            }
        }
    }

    @Test(dataProvider = "testGetMetadataIgnoresCommentsDataProvider")
    public void testGetMetadataIgnoresComments(String sql) throws Exception {
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            ResultSetMetaData metaData = stmt.getMetaData();
            assertEquals(metaData.getColumnCount(), 3);
            assertEquals(metaData.getColumnName(1), "x");
            assertEquals(metaData.getColumnName(2), "y");
            assertEquals(metaData.getColumnName(3), "z");
            assertEquals(metaData.getColumnType(1), Types.VARCHAR);
            assertEquals(metaData.getColumnType(3), Types.VARCHAR);
        }
    }

    @DataProvider(name = "testGetMetadataIgnoresCommentsDataProvider")
    static Object[][] testGetMetadataIgnoresCommentsDataProvider() {
        return new Object[][] {
                {"SELECT 'a' AS x -- it's ?\n, ? AS y, 'z' AS z"},
                {"SELECT 'a' AS x # it's ?\n, ? AS y, 'z' AS z"},
                {"SELECT 'a' AS x /* it's ? */, ? AS y, 'z' AS z"},
                {"SELECT 'a?b' AS x, ? AS y, 'z' AS z"}
        };
    }

    @Test(groups = {"integration"})
    void testDateDayShiftWithDifferentTimezones() throws Exception {
        String table = tablePrefix() + "date_day_shift";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (id Int32, d Date) ORDER BY id");
                waitForTableOnAllReplicas(table);
            }

            String[] testDates = {
                    "2024-01-01",
                    "2024-12-31",
                    "2024-06-15",
                    "2024-03-10",
                    "2024-11-03"
            };

            TimeZone[] timezones = {
                    TimeZone.getTimeZone("UTC"),
                    TimeZone.getTimeZone("America/New_York"),
                    TimeZone.getTimeZone("America/Los_Angeles"),
                    TimeZone.getTimeZone("Europe/Moscow"),
                    TimeZone.getTimeZone("Asia/Tokyo"),
                    TimeZone.getTimeZone("Pacific/Auckland")
            };

            int id = 0;
            for (String dateStr : testDates) {
                LocalDate localDate = LocalDate.parse(dateStr);
                java.sql.Date inputDate = java.sql.Date.valueOf(localDate);
                for (TimeZone tz : timezones) {
                    id++;
                    Calendar calendar = new GregorianCalendar(tz);
                    LocalDate expectedLocalDate = DataTypeUtils.toLocalDate(inputDate, calendar.getTimeZone());
                    java.sql.Date expectedDate = DataTypeUtils.toSqlDate(expectedLocalDate, calendar.getTimeZone());
                    try (PreparedStatement stmt = conn.prepareStatement(
                            "INSERT INTO " + table + " (id, d) VALUES (?, ?)")) {
                        stmt.setInt(1, id);
                        stmt.setDate(2, inputDate, calendar);
                        stmt.executeUpdate();
                    }

                    try (PreparedStatement stmt = conn.prepareStatement(
                            "SELECT d FROM " + table + " WHERE id = ?")) {
                        stmt.setInt(1, id);
                        try (ResultSet rs = stmt.executeQuery()) {
                            assertTrue(rs.next(), "Expected row for id=" + id);
                            java.sql.Date actualDate = rs.getDate(1, calendar);
                            LocalDate actualLocalDate = rs.getObject(1, LocalDate.class);
                            assertEquals(actualDate.getTime(), expectedDate.getTime());
                            assertEquals(DataTypeUtils.toLocalDate(actualDate, calendar.getTimeZone()), expectedLocalDate,
                                    String.format("Date mismatch for %s with timezone %s: expected %s, got %s",
                                            dateStr, tz.getID(), expectedLocalDate, DataTypeUtils.toLocalDate(actualDate, calendar.getTimeZone())));
                            assertEquals(actualLocalDate, expectedLocalDate,
                                    String.format("LocalDate mismatch for %s with timezone %s: expected %s, got %s",
                                            dateStr, tz.getID(), expectedLocalDate, actualLocalDate));
                        }
                    }
                }
            }

            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE " + table);
            }
        }
    }

    @Test(groups = {"integration"})
    void testDateWithAndWithoutCalendar() throws Exception {
        String table = tablePrefix() + "date_calendar_comparison";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (id Int32, d Date) ORDER BY id");
                waitForTableOnAllReplicas(table);
            }

            java.sql.Date testDate = java.sql.Date.valueOf("2024-06-15");

            try (PreparedStatement stmt = conn.prepareStatement(
                    "INSERT INTO " + table + " (id, d) VALUES (?, ?)")) {
                stmt.setInt(1, 1);
                stmt.setDate(2, testDate);
                stmt.executeUpdate();
            }

            try (PreparedStatement stmt = conn.prepareStatement(
                    "INSERT INTO " + table + " (id, d) VALUES (?, ?)")) {
                stmt.setInt(1, 2);
                stmt.setDate(2, testDate, new GregorianCalendar(TimeZone.getTimeZone("UTC")));
                stmt.executeUpdate();
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT id, d FROM " + table + " ORDER BY id")) {

                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 1);
                java.sql.Date dateWithoutCalendar = rs.getDate(2);

                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 2);
                java.sql.Date dateWithCalendar = rs.getDate(2);

                assertEquals(dateWithoutCalendar.toString(), testDate.toString(),
                        "Date without Calendar should match original");
                assertEquals(dateWithCalendar.toString(), testDate.toString(),
                        "Date with Calendar should match original");
            }

            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE " + table);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testUnknownStatement() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT number, FROM system.numbers LIMIT 3")) {
                Assert.assertTrue(stmt.execute());

                try (ResultSet rs = stmt.getResultSet()) {
                    for (int i = 0; i < 3; i++) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(rs.getLong(1), i);
                    }
                }
            }

            try (Statement stmt = conn.createStatement()) {
                Assert.assertTrue(stmt.execute("SELECT number, FROM system.numbers LIMIT 3"));

                try (ResultSet rs = stmt.getResultSet()) {
                    for (int i = 0; i < 3; i++) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(rs.getLong(1), i);
                    }
                }
            }

            String tmpTable = tablePrefix() + "tmp_no_result_" + RandomStringUtils.randomAlphanumeric(8);
            try (PreparedStatement stmt = conn.prepareStatement(
                    "CREATE TABLE " + tmpTable + " (x Int32) ORDER BY()")) {
                Assert.assertFalse(stmt.execute(), "DDL should not produce a ResultSet");
                Assert.assertNull(stmt.getResultSet(), "ResultSet should be null for DDL");
                assertThrows(SQLException.class, stmt::executeQuery);
            }
            String tmpTable2 = tablePrefix() + "tmp_no_result_" + RandomStringUtils.randomAlphanumeric(8);
            try (Statement stmt = conn.createStatement()) {
                Assert.assertFalse(
                        stmt.execute("CREATE TABLE " + tmpTable2 + " (x Int32) ORDER BY()"),
                        "DDL should not produce a ResultSet");
                Assert.assertNull(stmt.getResultSet(), "ResultSet should be null for DDL");
                assertThrows(SQLException.class,
                        () -> stmt.executeQuery("CREATE TABLE " + tmpTable2 + " (x Int32) ORDER BY()"));
            }
        }
    }

    @DataProvider
    public static Object[][] testInsertWithUnparsableValueExpression_dp() {
        return new Object[][] {
                {SqlParserFacade.SQLParser.ANTLR4.name()},
                {SqlParserFacade.SQLParser.ANTLR4_PARAMS_PARSER.name()},
                {SqlParserFacade.SQLParser.JAVACC.name()},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "testInsertWithUnparsableValueExpression_dp")
    public void testInsertWithUnparsableValueExpression(String parserName) throws Exception {
        String table = tablePrefix() + "unparsable_value_expr";
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parserName);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (v1 String, v2 String) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }

            try (PreparedStatement stmt = conn.prepareStatement(
                    "INSERT INTO " + table + " (v1, v2) VALUES (hex(x'AB'), ?)")) {
                assertEquals(stmt.getParameterMetaData().getParameterCount(), 1);
                stmt.setString(1, "abc");
                assertEquals(stmt.executeUpdate(), 1);
            }

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT v1, v2 FROM " + table)) {
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "AB");
                assertEquals(rs.getString(2), "abc");
                assertFalse(rs.next());
            }

            try (PreparedStatement stmt = conn.prepareStatement("SELECT ? AS v1, hex(x'AB') AS v2")) {
                assertEquals(stmt.getParameterMetaData().getParameterCount(), 1);
                stmt.setString(1, "abc");
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "abc");
                    assertEquals(rs.getString(2), "AB");
                }
            }
        }
    }
}
