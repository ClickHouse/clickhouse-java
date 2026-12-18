package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.data_formats.JacksonJsonParserFactory;
import com.clickhouse.data.ClickHouseVersion;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.NClob;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.function.Predicate;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

@Test(groups = "integration")
public class ResultSetImplTest extends JdbcIntegrationTest {

    @Test(groups = "integration")
    public void shouldReturnColumnIndex() throws SQLException {
        runQuery("CREATE TABLE rs_test_data (id UInt32, val UInt8) ORDER BY (id)");
        waitForTableOnAllReplicas("rs_test_data");
        runQuery("INSERT INTO rs_test_data VALUES (1, 10), (2, 20)");

        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM rs_test_data ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals(rs.findColumn("id"), 1);
                    assertEquals(rs.getInt(1), 1);
                    assertEquals(rs.findColumn("val"), 2);
                    assertEquals(rs.getInt(2), 10);

                    assertTrue(rs.next());
                    assertEquals(rs.findColumn("id"), 1);
                    assertEquals(rs.getInt(1), 2);
                    assertEquals(rs.findColumn("val"), 2);
                    assertEquals(rs.getInt(2), 20);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testUnsupportedOperations() throws Throwable {

        boolean[] throwUnsupportedException = new boolean[]{false, true};

        for (boolean flag : throwUnsupportedException) {
            Properties props = new Properties();
            if (flag) {
                props.setProperty(DriverProperties.IGNORE_UNSUPPORTED_VALUES.getKey(), "true");
            }

            try (Connection conn = this.getJdbcConnection(props); Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1")) {
                Assert.ThrowingRunnable[] rsUnsupportedMethods = new Assert.ThrowingRunnable[]{
                        rs::first,
                        rs::afterLast,
                        rs::beforeFirst,
                        () -> rs.absolute(-1),
                        () -> rs.relative(-1),
                        rs::moveToCurrentRow,
                        rs::moveToInsertRow,
                        rs::last,
                        rs::previous,
                        rs::refreshRow,
                        () -> rs.updateBoolean("col1", true),
                        () -> rs.updateByte("col1", (byte) 1),
                        () -> rs.updateShort("col1", (short) 1),
                        () -> rs.updateInt("col1", 1),
                        () -> rs.updateLong("col1", 1L),
                        () -> rs.updateFloat("col1", 1.1f),
                        () -> rs.updateDouble("col1", 1.1),
                        () -> rs.updateBigDecimal("col1", BigDecimal.valueOf(1.1)),
                        () -> rs.updateString("col1", "test"),
                        () -> rs.updateNString("col1", "test"),
                        () -> rs.updateBytes("col1", new byte[1]),
                        () -> rs.updateDate("col1", Date.valueOf("2020-01-01")),
                        () -> rs.updateTime("col1", Time.valueOf("12:34:56")),
                        () -> rs.updateTimestamp("col1", Timestamp.valueOf("2020-01-01 12:34:56.789123")),
                        () -> rs.updateBlob("col1", (Blob) null),
                        () -> rs.updateClob("col1", new StringReader("test")),
                        () -> rs.updateNClob("col1", new StringReader("test")),

                        () -> rs.updateBoolean(1, true),
                        () -> rs.updateByte(1, (byte) 1),
                        () -> rs.updateShort(1, (short) 1),
                        () -> rs.updateInt(1, 1),
                        () -> rs.updateLong(1, 1L),
                        () -> rs.updateFloat(1, 1.1f),
                        () -> rs.updateDouble(1, 1.1),
                        () -> rs.updateBigDecimal(1, BigDecimal.valueOf(1.1)),
                        () -> rs.updateString(1, "test"),
                        () -> rs.updateNString(1, "test"),
                        () -> rs.updateBytes(1, new byte[1]),
                        () -> rs.updateDate(1, Date.valueOf("2020-01-01")),
                        () -> rs.updateTime(1, Time.valueOf("12:34:56")),
                        () -> rs.updateTimestamp(1, Timestamp.valueOf("2020-01-01 12:34:56.789123")),
                        () -> rs.updateBlob(1, (Blob) null),
                        () -> rs.updateClob(1, new StringReader("test")),
                        () -> rs.updateNClob(1, new StringReader("test")),
                        () -> rs.updateSQLXML(1, null),
                        () -> rs.updateObject(1, 1),
                        () -> rs.updateObject("col1", 1),
                        () -> rs.updateObject(1, "test", Types.INTEGER),
                        () -> rs.updateObject("col1", "test", Types.INTEGER),
                        () -> rs.updateObject(1, "test", JDBCType.INTEGER),
                        () -> rs.updateObject("col1", "test", JDBCType.INTEGER),
                        () -> rs.updateObject(1, "test", JDBCType.INTEGER, 1),
                        () -> rs.updateCharacterStream(1, new StringReader("test"), 1),
                        () -> rs.updateCharacterStream("col1", new StringReader("test")),
                        () -> rs.updateCharacterStream("col1", new StringReader("test"), 1),
                        () -> rs.updateCharacterStream(1, new StringReader("test"), 1L),
                        () -> rs.updateCharacterStream("col1", new StringReader("test"), 1L),
                        () -> rs.updateCharacterStream(1, new StringReader("test")),
                        () -> rs.updateCharacterStream("col1", new StringReader("test")),
                        () -> rs.updateNCharacterStream(1, new StringReader("test"), 1),
                        () -> rs.updateNCharacterStream("col1", new StringReader("test"), 1),
                        () -> rs.updateNCharacterStream(1, new StringReader("test"), 1L),
                        () -> rs.updateNCharacterStream("col1", new StringReader("test"), 1L),
                        () -> rs.updateNCharacterStream(1, new StringReader("test")),
                        () -> rs.updateNCharacterStream("col1", new StringReader("test")),
                        () -> rs.updateBlob(1, (InputStream) null),
                        () -> rs.updateBlob("col1", (InputStream) null),
                        () -> rs.updateBlob(1, (InputStream) null, -1),
                        () -> rs.updateBlob("col1", (InputStream) null, -1),
                        () -> rs.updateBinaryStream(1, (InputStream) null),
                        () -> rs.updateBinaryStream("col1", (InputStream) null),
                        () -> rs.updateBinaryStream(1, (InputStream) null, -1),
                        () -> rs.updateBinaryStream("col1", (InputStream) null, -1),
                        () -> rs.updateBinaryStream(1, (InputStream) null, -1L),
                        () -> rs.updateBinaryStream("col1", (InputStream) null, -1L),
                        () -> rs.updateAsciiStream(1, (InputStream) null),
                        () -> rs.updateAsciiStream("col1", (InputStream) null),
                        () -> rs.updateAsciiStream(1, (InputStream) null, -1),
                        () -> rs.updateAsciiStream("col1", (InputStream) null, -1),
                        () -> rs.updateAsciiStream(1, (InputStream) null, -1L),
                        () -> rs.updateAsciiStream("col1", (InputStream) null, -1L),
                        () -> rs.updateClob(1, (Reader) null),
                        () -> rs.updateClob("col1", (Reader) null),
                        () -> rs.updateClob(1, (Reader) null, -1),
                        () -> rs.updateClob("col1", (Reader) null, -1),
                        () -> rs.updateClob(1, (Reader) null, -1L),
                        () -> rs.updateClob("col1", (Reader) null, -1L),
                        () -> rs.updateNClob(1, (Reader) null),
                        () -> rs.updateNClob("col1", (Reader) null),
                        () -> rs.updateNClob(1, (NClob) null),
                        () -> rs.updateNClob("col1", (NClob) null),
                        () -> rs.updateNClob(1, (Reader) null, -1),
                        () -> rs.updateNClob("col1", (Reader) null, -1),
                        () -> rs.updateNClob(1, (Reader) null, -1L),
                        () -> rs.updateNClob("col1", (Reader) null, -1L),
                        () -> rs.updateRef(1, (Ref) null),
                        () -> rs.updateRef("col1", (Ref) null),
                        () -> rs.updateArray(1, (Array) null),
                        () -> rs.updateArray("col1", (Array) null),
                        () -> rs.getSQLXML(1),
                        () -> rs.getSQLXML("col1"),
                        () -> rs.getBlob(1),
                        () -> rs.getBlob("col1"),
                        () -> rs.getClob(1),
                        () -> rs.getClob("col1"),
                        () -> rs.getNClob(1),
                        () -> rs.getNClob("col1"),
                        () -> rs.getRef(1),
                        () -> rs.getRef("col1"),
                        () -> rs.getRowId(1),
                        () -> rs.getRowId("col1"),
                        rs::cancelRowUpdates,
                        () -> rs.updateNull(1),
                        () -> rs.updateNull("col1"),
                        () -> rs.updateRowId(1, null),
                        () -> rs.updateRowId("col1", null),
                        () -> rs.updateClob(1, (Clob) null),
                        () -> rs.updateClob("col1", (Clob) null),
                        rs::updateRow,
                        rs::insertRow,
                        rs::deleteRow,
                        rs::rowDeleted,
                        rs::rowInserted,
                        rs::rowUpdated,
                        rs::getCursorName,
                };

                for (Assert.ThrowingRunnable op : rsUnsupportedMethods) {
                    if (!flag) {
                        Assert.assertThrows(SQLFeatureNotSupportedException.class, op);
                    } else {
                        op.run();
                    }
                }
            }
        }
    }


    @Test(groups = {"integration"})
    public void testCursorPosition() throws SQLException {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("select number from system.numbers LIMIT 2")) {
                Assert.assertTrue(rs.isBeforeFirst());
                Assert.assertFalse(rs.isAfterLast());
                Assert.assertFalse(rs.isFirst());
                Assert.assertFalse(rs.isLast());
                Assert.assertEquals(rs.getRow(), 0);

                rs.next();

                Assert.assertFalse(rs.isBeforeFirst());
                Assert.assertFalse(rs.isAfterLast());
                Assert.assertTrue(rs.isFirst());
                Assert.assertFalse(rs.isLast());
                Assert.assertEquals(rs.getRow(), 1);

                rs.next();

                Assert.assertFalse(rs.isBeforeFirst());
                Assert.assertFalse(rs.isAfterLast());
                Assert.assertFalse(rs.isFirst());
                Assert.assertTrue(rs.isLast());
                Assert.assertEquals(rs.getRow(), 2);

                rs.next();

                Assert.assertFalse(rs.isBeforeFirst());
                Assert.assertTrue(rs.isAfterLast());
                Assert.assertFalse(rs.isFirst());
                Assert.assertFalse(rs.isLast());
                Assert.assertEquals(rs.getRow(), 0);
            }

            try (ResultSet rs = stmt.executeQuery("select 1 LIMIT 0")) {
                Assert.assertTrue(rs.isBeforeFirst());
                Assert.assertFalse(rs.isAfterLast());
                Assert.assertFalse(rs.isFirst());
                Assert.assertFalse(rs.isLast());
                Assert.assertEquals(rs.getRow(), 0);

                Assert.assertFalse(rs.next());

                Assert.assertFalse(rs.isBeforeFirst()); // we stepped over the end
                Assert.assertTrue(rs.isAfterLast()); // we stepped over the end
                Assert.assertFalse(rs.isFirst());
                Assert.assertFalse(rs.isLast());
                Assert.assertEquals(rs.getRow(), 0);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testJsonEachRowCursorPositionDetectsLastRow() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JSON_PARSER_FACTORY.getKey(), JacksonJsonParserFactory.class.getName());
        properties.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "JSONEachRow");
        try (Connection conn = getJdbcConnection(properties); Statement stmt = conn.createStatement()) {
            int limit = 13;
            try (ResultSet rs = stmt.executeQuery("SELECT number FROM system.numbers LIMIT " + limit)) {

                for (int i = 0; i < limit - 1; i++) {
                    Assert.assertTrue(rs.next());
                    Assert.assertFalse(rs.isLast());
                }

                Assert.assertTrue(rs.next());
                Assert.assertTrue(rs.isLast());

                Assert.assertFalse(rs.next());
                Assert.assertFalse(rs.isLast());
            }
        }
    }

    @Test(groups = {"integration"})
    public void testJsonEachRowGetObjectReturnsParserNativeArray() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JSON_PARSER_FACTORY.getKey(), JacksonJsonParserFactory.class.getName());
        properties.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "JSONEachRow");
        try (Connection conn = getJdbcConnection(properties); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT [1, 2, 3] AS arr")) {
                Assert.assertTrue(rs.next());
                Object value = rs.getObject("arr");
                Assert.assertTrue(value instanceof List, "Expected parser-native List but got " + value.getClass());

                List<?> list = (List<?>) value;
                Assert.assertEquals(list.size(), 3);
                Assert.assertEquals(((Number) list.get(0)).intValue(), 1);
                Assert.assertEquals(((Number) list.get(1)).intValue(), 2);
                Assert.assertEquals(((Number) list.get(2)).intValue(), 3);

                Assert.expectThrows(SQLException.class, () -> rs.getArray("arr"));
            }
        }
    }


    @Test(groups = {"integration"}, dataProvider = "testCloseNotFullyReadResultSetDataProvider")
    public void testCloseNotFullyReadResultSet(String format) throws SQLException {
        if (isCloud()) {
            throw new SkipException("Test depends on how the server ends a failed response, a proxy can change it");
        }
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JSON_PARSER_FACTORY.getKey(), JacksonJsonParserFactory.class.getName());
        properties.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), format);
        properties.setProperty(ClientConfigProperties.HTTP_MAX_OPEN_CONNECTIONS.getKey(), "1");
        // The query fails after the first rows are sent, so the server ends the response body early.
        // Without http_write_exception_in_output_format = 0, older servers send the error as the last JSONEachRow row.
        final String query = "SELECT number, randomPrintableASCII(100), throwIf(number = 100000)"
                + " FROM numbers(200000) SETTINGS max_block_size = 1000, http_write_exception_in_output_format = 0";
        try (Connection conn = getJdbcConnection(properties); Statement stmt = conn.createStatement()) {
            ResultSet rs = stmt.executeQuery(query);
            assertTrue(rs.next());
            rs.close();

            try (ResultSet readRs = stmt.executeQuery(query)) {
                Assert.expectThrows(SQLException.class, () -> {
                    while (readRs.next()) {
                        // read to the end
                    }
                });
            }

            // An update does not read the response body, so closing it still reports the failure.
            Assert.expectThrows(SQLException.class, () -> stmt.executeUpdate(query));

            try (ResultSet next = stmt.executeQuery("SELECT 1")) {
                assertTrue(next.next());
                assertEquals(next.getInt(1), 1);
            }
        }
    }

    @DataProvider(name = "testCloseNotFullyReadResultSetDataProvider")
    public static Object[][] testCloseNotFullyReadResultSetDataProvider() {
        return new Object[][] {{"RowBinaryWithNamesAndTypes"}, {"JSONEachRow"}};
    }

    @Test(groups = {"integration"})
    public void testFetchDirectionsAndSize() throws SQLException {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("select number from system.numbers LIMIT 2")) {
                Assert.assertEquals(rs.getFetchDirection(), ResultSet.FETCH_FORWARD);
                Assert.expectThrows(SQLException.class, () -> rs.setFetchDirection(ResultSet.FETCH_REVERSE));
                Assert.expectThrows(SQLException.class, () -> rs.setFetchDirection(ResultSet.FETCH_UNKNOWN));
                rs.setFetchDirection(ResultSet.FETCH_FORWARD);

                Assert.assertEquals(rs.getFetchSize(), 1);
                rs.setFetchSize(10);
                Assert.assertEquals(rs.getFetchSize(), 10);
                Assert.assertEquals(Assert.expectThrows(SQLException.class, () -> rs.setFetchSize(-10)).getMessage(),
                        "Number of rows should be a positive integer");
                Assert.assertEquals(rs.getFetchSize(), 10);
                rs.setFetchSize(0);
                Assert.assertEquals(rs.getFetchSize(), 0);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testConstants() throws SQLException {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("select number from system.numbers LIMIT 2")) {
                Assert.assertSame(rs.getStatement(), stmt);
                Assert.assertEquals(rs.getType(), ResultSet.TYPE_FORWARD_ONLY);
                Assert.assertEquals(rs.getConcurrency(), ResultSet.CONCUR_READ_ONLY);
                Assert.assertEquals(rs.getHoldability(), ResultSet.HOLD_CURSORS_OVER_COMMIT);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testWasNull() throws SQLException {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            final String sql = "select NULL::Nullable(%s) as v1";

            try (ResultSet rs = stmt.executeQuery(sql.formatted("Int64"))) {
                rs.next();
                Assert.assertFalse(rs.wasNull());

                Assert.assertEquals(rs.getByte(1), (byte) 0);
                Assert.assertTrue(rs.wasNull());
                Assert.assertEquals(rs.getByte("v1"), (byte) 0);
                Assert.assertTrue(rs.wasNull());

                Assert.assertEquals(rs.getShort(1), (short) 0);
                Assert.assertTrue(rs.wasNull());
                Assert.assertEquals(rs.getShort("v1"), (short) 0);
                Assert.assertTrue(rs.wasNull());

                Assert.assertEquals(rs.getInt(1), 0);
                Assert.assertTrue(rs.wasNull());
                Assert.assertEquals(rs.getInt("v1"), 0);
                Assert.assertTrue(rs.wasNull());

                Assert.assertEquals(rs.getLong(1), 0L);
                Assert.assertTrue(rs.wasNull());
                Assert.assertEquals(rs.getLong("v1"), 0L);
                Assert.assertTrue(rs.wasNull());

                Assert.assertNull(rs.getBigDecimal(1));
                Assert.assertTrue(rs.wasNull());
                Assert.assertNull(rs.getBigDecimal("v1"));
                Assert.assertTrue(rs.wasNull());

                Assert.assertEquals(rs.getFloat(1), 0f);
                Assert.assertTrue(rs.wasNull());
                Assert.assertEquals(rs.getFloat("v1"), 0f);
                Assert.assertTrue(rs.wasNull());

                Assert.assertEquals(rs.getDouble(1), 0d);
                Assert.assertTrue(rs.wasNull());
                Assert.assertEquals(rs.getDouble("v1"), 0d);
                Assert.assertTrue(rs.wasNull());

                Assert.assertEquals(rs.getBoolean(1), false);
                Assert.assertTrue(rs.wasNull());
                Assert.assertEquals(rs.getBoolean("v1"), false);
                Assert.assertTrue(rs.wasNull());
            }
        }
    }

    @Test(groups = {"integration"})
    public void testGetMetadata() throws SQLException {
        try  (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("select '1'::Int32 as v1, 'test' as v2 ")) {

                int v1ColumnIndex = rs.findColumn("v1");
                int v2ColumnIndex = rs.findColumn("v2");

                ResultSetMetaData metaData = rs.getMetaData();
                Assert.assertEquals(metaData.getColumnCount(), 2);
                Assert.assertEquals(metaData.getColumnType(v1ColumnIndex), Types.INTEGER);
                Assert.assertEquals(metaData.getColumnType(v2ColumnIndex), Types.VARCHAR);
                Assert.assertEquals(metaData.getColumnTypeName(v1ColumnIndex), "Int32");
                Assert.assertEquals(metaData.getColumnTypeName(v2ColumnIndex), "String");
            }
        }
    }

    @Test(groups = {"integration"})
    public void testGetResultSetFromArray() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("select [1, 2, null, 4]::Array(Nullable(UInt16)) as v")) {
                assertTrue(rs.next());

                Array array = rs.getArray("v");
                Assert.assertNotNull(array);
                Assert.assertEquals(array.getBaseType(), Types.INTEGER);
                Assert.assertEquals(array.getBaseTypeName(), "Nullable(UInt16)");

                Integer[] array2 = (Integer[]) array.getArray();

                ResultSet rs2 = array.getResultSet();
                Assert.assertTrue(rs2.isBeforeFirst());
                Assert.assertFalse(rs2.isAfterLast());
                String valueColumn = rs2.getMetaData().getColumnName(2);
                for (int i = 0; i < array2.length; i++) {
                    rs2.next();
                    if (i == 2 ) {
                        rs2.getInt(valueColumn);
                        Assert.assertTrue(rs2.wasNull());
                    } else {
                        Assert.assertEquals(rs2.getInt(valueColumn), array2[i]);
                        Assert.assertFalse(rs2.wasNull());
                    }
                }
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "multiDimensionalArrays")
    public void testMultiDimensionalArrayElementType(String elementTypeFlag, String sql, String[] elementTypeNames,
                                                     int leafType, String leafValue) throws Exception {
        Properties props = new Properties();
        if (elementTypeFlag != null) {
            props.setProperty(DriverProperties.MULTI_DIMENSIONAL_ARRAY_ELEMENT_TYPE.getKey(), elementTypeFlag);
        }
        boolean elementType = !"false".equals(elementTypeFlag);
        String leafTypeName = elementTypeNames[elementTypeNames.length - 1];
        try (Connection conn = getJdbcConnection(props); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            Array array = rs.getArray(1);
            for (int level = 0; level < elementTypeNames.length; level++) {
                boolean leaf = level == elementTypeNames.length - 1;
                assertEquals(array.getBaseTypeName(), elementType ? elementTypeNames[level] : leafTypeName);
                assertEquals(array.getBaseType(), elementType && !leaf ? Types.ARRAY : leafType);

                ResultSet elements = array.getResultSet();
                assertTrue(elements.next());
                assertEquals(elements.getMetaData().getColumnTypeName(2), elementTypeNames[level]);
                assertEquals(elements.getMetaData().getColumnType(2), leaf ? leafType : Types.ARRAY);
                if (leaf) {
                    assertEquals(elements.getString(2), leafValue);
                } else {
                    Array next = elements.getArray(2);
                    ResultSet slice = array.getResultSet(0, 1);
                    assertTrue(slice.next());
                    assertEquals(slice.getArray(2).getBaseTypeName(), next.getBaseTypeName());
                    array = next;
                }
            }
        }
    }

    @DataProvider
    public static Object[][] multiDimensionalArrays() {
        Object[][] arrays = new Object[][] {
                {"SELECT [1, 2, 3]", new String[] {"UInt8"}, Types.SMALLINT, "1"},
                {"SELECT [[1, 2, 3]]", new String[] {"Array(UInt8)", "UInt8"}, Types.SMALLINT, "1"},
                {"SELECT [[[7]]]::Array(Array(Array(Int32)))",
                        new String[] {"Array(Array(Int32))", "Array(Int32)", "Int32"}, Types.INTEGER, "7"},
                {"SELECT [['a', NULL]]::Array(Array(Nullable(String)))",
                        new String[] {"Array(Nullable(String))", "Nullable(String)"}, Types.VARCHAR, "a"},
        };
        List<Object[]> rows = new ArrayList<>();
        for (String elementTypeFlag : new String[] {null, "false"}) {
            for (Object[] array : arrays) {
                Object[] row = new Object[array.length + 1];
                row[0] = elementTypeFlag;
                System.arraycopy(array, 0, row, 1, array.length);
                rows.add(row);
            }
        }
        return rows.toArray(new Object[0][]);
    }

    @Test(groups = {"integration"})
    public void testGetResultSetFromArrayDate() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            // date array
            try (ResultSet rs = stmt.executeQuery("select [toDate('2020-01-01'), toDate('2020-01-02')] as v")) {

                assertTrue(rs.next());
                Array array = rs.getArray("v");
                Assert.assertNotNull(array);
                Assert.assertEquals(array.getBaseType(), Types.DATE);
                Assert.assertEquals(array.getBaseTypeName(), "Date");

                Object[] resultArray = (Object[]) array.getArray();
                Assert.assertEquals(resultArray.length, 2);
                Assert.assertEquals(resultArray[0], Date.valueOf("2020-01-01"));
                Assert.assertEquals(resultArray[1], Date.valueOf("2020-01-02"));

                ResultSet rs2 = array.getResultSet();
                final String valueColumn = rs2.getMetaData().getColumnName(2);
                for (int i = 0; i < resultArray.length; i++) {
                    rs2.next();
                    Assert.assertEquals(rs2.getDate(valueColumn), resultArray[i]);
                }
            }
        }
    }

    @Test(groups = {"integration"}, enabled = false)
    public void testGetResultSetFromArrayTime() throws Exception {
        if (ClickHouseVersion.of(getServerVersion()).check("(,25.5]")) {
            return; // Time64 introduced in 25.6
        }

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.serverSetting("allow_experimental_time_time64_type"), "1");
        try (Connection conn = getJdbcConnection(properties); Statement stmt = conn.createStatement()) {
            // time array
            try (ResultSet rs = stmt.executeQuery("select ['14:30:25'::Time, '17:30:25'::Time] as v")) {

                assertTrue(rs.next());
                Array array = rs.getArray("v");
                Assert.assertNotNull(array);
                Assert.assertEquals(array.getBaseType(), Types.TIME);
                Assert.assertEquals(array.getBaseTypeName(), "Time");

                Object[] resultArray = (Object[]) array.getArray();
                Assert.assertEquals(resultArray.length, 2);
                Assert.assertEquals(resultArray[0], Time.valueOf("14:30:25"));
                Assert.assertEquals(resultArray[1], Time.valueOf("17:30:25"));

                ResultSet rs2 = array.getResultSet();
                final String valueColumn = rs2.getMetaData().getColumnName(2);
                for (int i = 0; i < resultArray.length; i++) {
                    rs2.next();
                    Assert.assertEquals(rs2.getTime(valueColumn), resultArray[i]);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testGetResultSetFromArrayTimestamp() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            // timestamp array
            try (ResultSet rs = stmt.executeQuery("select [toDateTime('2020-01-01 00:00:00'), toDateTime('2020-01-01 00:00:01')] as v")) {

                assertTrue(rs.next());
                Array array = rs.getArray("v");
                Assert.assertNotNull(array);
                Assert.assertEquals(array.getBaseType(), Types.TIMESTAMP);
                Assert.assertEquals(array.getBaseTypeName(), "DateTime");

                Object[] resultArray = (Object[]) array.getArray();
                Assert.assertEquals(resultArray.length, 2);
                Assert.assertEquals(resultArray[0], Timestamp.valueOf("2020-01-01 00:00:00"));
                Assert.assertEquals(resultArray[1], Timestamp.valueOf("2020-01-01 00:00:01"));

                ResultSet rs2 = array.getResultSet();
                final String valueColumn = rs2.getMetaData().getColumnName(2);
                for (int i = 0; i < resultArray.length; i++) {
                    rs2.next();
                    Assert.assertEquals(rs2.getTimestamp(valueColumn), resultArray[i]);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testGetObjectWithSqlTypeNameMap() throws SQLException {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 1::Int32 AS i, toDateTime('2024-12-01 12:34:56') AS ts, " +
                     "toDate('2024-12-01') AS d")) {
            assertTrue(rs.next());

            Map<String, Class<?>> sqlTypeMap = new HashMap<>();
            sqlTypeMap.put(JDBCType.INTEGER.getName(), Long.class);
            sqlTypeMap.put(JDBCType.TIMESTAMP.getName(), LocalDateTime.class);
            sqlTypeMap.put(JDBCType.DATE.getName(), LocalDate.class);

            assertEquals(rs.getObject("i", sqlTypeMap), 1L);
            assertEquals(rs.getObject("ts", sqlTypeMap), LocalDateTime.of(2024, 12, 1, 12, 34, 56));
            assertEquals(rs.getObject("d", sqlTypeMap), LocalDate.of(2024, 12, 1));
        }
    }

    @Test(groups = {"integration"})
    public void testGetObjectWithClickHouseTypeNameMap() throws SQLException {
        // typeMap keyed by ClickHouseDataType name (e.g. "Int32"): the V1-style direct lookup
        // that ResultSetImpl#getObjectImpl now supports in addition to JDBC SQLType names.
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 1::Int32 AS i, 1::UInt64 AS u, " +
                     "toDateTime('2024-12-01 12:34:56') AS ts")) {
            assertTrue(rs.next());

            Map<String, Class<?>> chTypeMap = new HashMap<>();
            chTypeMap.put("Int32", Long.class);
            chTypeMap.put("UInt64", String.class);
            chTypeMap.put("DateTime", LocalDateTime.class);

            assertEquals(rs.getObject("i", chTypeMap), 1L);
            assertEquals(rs.getObject("u", chTypeMap), "1");
            assertEquals(rs.getObject("ts", chTypeMap), LocalDateTime.of(2024, 12, 1, 12, 34, 56));
        }
    }

    @Test(groups = {"integration"})
    public void testGetObjectCustomMappingWithWrappedTypes() throws SQLException {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT CAST(32 AS Nullable(Int32)) AS n")) {
            assertTrue(rs.next());

            Map<String, Class<?>> typeMap = new HashMap<>();
            typeMap.put("Int32", Long.class);
            Object n = rs.getObject("n", typeMap);
            assertEquals(n, 32L, "Value was of " + n.getClass().getName() + " but should be Long");
        }
    }

    @Test(groups = {"integration"})
    public void testGetObjectWithMixedTypeNameMap() throws SQLException {
        // Single typeMap mixing ClickHouseDataType names and SQLType names: CH-name lookup is tried
        // first, then SQLType-name lookup, so the user can address columns by either convention.
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 1::Int32 AS i, 'abc'::String AS s")) {
            assertTrue(rs.next());

            Map<String, Class<?>> mixed = new HashMap<>();
            mixed.put("Int32", Long.class);
            mixed.put(JDBCType.VARCHAR.getName(), String.class);

            assertEquals(rs.getObject("i", mixed), 1L);
            assertEquals(rs.getObject("s", mixed), "abc");
        }
    }

    @Test(groups = {"integration"})
    public void testGetObjectWithTypeMapMissingEntry() throws SQLException {
        // typeMap that does not contain an entry for the column type: ResultSetImpl#getObjectImpl
        // falls back to "read as is" (no conversion) as documented by JDBC.
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 1::Int32 AS i, 'abc'::String AS s")) {
            assertTrue(rs.next());

            Map<String, Class<?>> partial = new HashMap<>();
            partial.put("Int32", Long.class);

            assertEquals(rs.getObject("i", partial), 1L);
            // String column has no entry: value comes back as the reader's native representation
            // and is not coerced into the default Java class.
            Assert.assertNotNull(rs.getObject("s", partial));
        }
    }

    @Test(groups = {"integration"})
    public void testCustomTypeMappingToResultSet() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JDBC_TYPE_MAPPINGS.getKey(),
                "UInt64=String,UInt128=String,Int128=String,UInt256=String,Int256=String," +
                "Float32=String,Float64=String,BFloat16=String,Decimal=String,Decimal32=String," +
                "Decimal64=String,Decimal128=String,Decimal256=String");

        try (Connection conn = getJdbcConnection(properties); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT " +
                    "toUInt64(1) AS u64, " +
                    "toUInt128(1) AS u128, " +
                    "toInt128(1) AS i128, " +
                    "toUInt256(1) AS u256, " +
                    "toInt256(1) AS i256, " +
                    "toFloat32(1.1) AS f32, " +
                    "toFloat64(1.1) AS f64, " +
                    "toDecimal32(1.1, 1) AS d32")) {
                assertTrue(rs.next());

                for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                    Object val = rs.getObject(i);
                    assertTrue(val instanceof String, rs.getMetaData().getColumnName(i) + " should be mapped to String");
                }
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "invalidColumns")
    public void testGettersThrowSQLExceptionForInvalidColumn(String columnLabel, int columnIndex) throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 'abc' AS txt, CAST(NULL AS Nullable(Int32)) AS nul")) {
            Assert.assertTrue(rs.next());
            assertGettersThrowColumnErrors(rs, columnLabel, columnIndex);

            Assert.assertEquals(rs.getString("txt"), "abc");
            Assert.assertFalse(rs.wasNull());
            Assert.assertEquals(rs.getInt("nul"), 0);
            Assert.assertTrue(rs.wasNull());
        }
    }

    @DataProvider
    public static Object[][] invalidColumns() {
        return new Object[][]{{"no_such_column", 3}, {null, 0}, {"", -1}};
    }

    @Test(groups = {"integration"})
    public void testGettersThrowSQLExceptionForClosedResultSet() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            ResultSet rs = stmt.executeQuery("SELECT 'abc' AS txt");
            Assert.assertTrue(rs.next());
            rs.close();
            Set<String> readsByIndex = new HashSet<>(Arrays.asList("getBytes(int)", "getBinaryStream(int)",
                    "getTimestamp(int)", "getTimestamp(int,Calendar)", "getCharacterStream(int)"));
            assertMethodsThrowClosedException(rs, readsByIndex::contains);
        }
    }

    /**
     * The methods whose first argument is an {@code int} that is not a column index. They check the closed state first.
     */
    static final Set<String> NO_COLUMN_INDEX_METHODS = new HashSet<>(Arrays.asList("absolute(int)", "relative(int)",
            "setFetchDirection(int)", "setFetchSize(int)"));

    /**
     * Checks that each {@link ResultSet} method that {@code rs} implements, except {@code close()} and
     * {@code isClosed()}, throws the "ResultSet is closed." {@link SQLException}, also with an unknown label.
     * With the index {@code 0}, a method that converts the index before any check of its own (directly, or through
     * another index method) throws the index error. The other methods check the closed state first: the methods with no
     * column index, {@link #NO_COLUMN_INDEX_METHODS}, and the index methods that {@code readsByIndex} accepts (they
     * check the closed state themselves, or call an index method that does).
     */
    static void assertMethodsThrowClosedException(ResultSet rs, Predicate<String> readsByIndex) throws Exception {
        assertGettersThrowSQLException(resultSetMethodCalls(rs, "txt", 1), "ResultSet is closed.",
                ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        assertGettersThrowSQLException(resultSetMethodCalls(rs, "no_such_column", 1), "ResultSet is closed.",
                ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);

        Map<String, Callable<?>> closedFirst = new TreeMap<>();
        Map<String, Callable<?>> indexFirst = new TreeMap<>();
        resultSetMethodCalls(rs, "txt", 0).forEach((name, call) ->
                (!name.contains("(int") || NO_COLUMN_INDEX_METHODS.contains(name) || readsByIndex.test(name)
                        ? closedFirst : indexFirst).put(name, call));
        assertGettersThrowSQLException(closedFirst, "ResultSet is closed.", ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        assertGettersThrowSQLException(indexFirst, "Column index out of range: 0", ExceptionUtils.SQL_STATE_CLIENT_ERROR);
    }

    /**
     * Returns a call of each {@link ResultSet} method that {@code rs} implements, except {@code close()},
     * {@code isClosed()} and synthetic methods (a coverage agent adds one to the instrumented interface). A
     * {@code String} argument is {@code label}, an {@code int} argument is {@code index}, another primitive argument is
     * its default value, and an object argument is {@code null}.
     */
    private static Map<String, Callable<?>> resultSetMethodCalls(ResultSet rs, String label, int index) throws Exception {
        Map<String, Callable<?>> calls = new TreeMap<>();
        for (Method method : ResultSet.class.getDeclaredMethods()) {
            if (method.isSynthetic() || method.getName().equals("close") || method.getName().equals("isClosed")
                    || rs.getClass().getMethod(method.getName(), method.getParameterTypes()).isDefault()) {
                continue;
            }
            Class<?>[] types = method.getParameterTypes();
            Object[] args = new Object[types.length];
            StringJoiner name = new StringJoiner(",", method.getName() + "(", ")");
            for (int i = 0; i < types.length; i++) {
                if (types[i] == String.class) {
                    args[i] = label;
                } else if (types[i] == int.class) {
                    args[i] = index;
                } else if (types[i].isPrimitive()) {
                    args[i] = java.lang.reflect.Array.get(java.lang.reflect.Array.newInstance(types[i], 1), 0);
                }
                name.add(types[i].getSimpleName());
            }
            calls.put(name.toString(), () -> {
                try {
                    return method.invoke(rs, args);
                } catch (InvocationTargetException e) {
                    throw e.getCause() instanceof Exception ? (Exception) e.getCause() : e;
                }
            });
        }
        return calls;
    }

    @Test(groups = {"integration"})
    public void testGettersForNullValue() throws Exception {
        final String url = "https://clickhouse.com";
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT '" + url + "' AS v, CAST(NULL AS Nullable(String)) AS nul, NULL AS n")) {
            Assert.assertTrue(rs.next());
            for (Callable<?> getter : Arrays.<Callable<?>>asList(
                    () -> rs.getNString("nul"), () -> rs.getNString(2),
                    () -> rs.getNCharacterStream("nul"), () -> rs.getNCharacterStream(2),
                    () -> rs.getUnicodeStream("nul"), () -> rs.getUnicodeStream(2),
                    () -> rs.getURL("nul"), () -> rs.getURL(2),
                    () -> rs.getDate("n"), () -> rs.getDate(3),
                    () -> rs.getTime("n"), () -> rs.getTime(3),
                    () -> rs.getTimestamp("n"), () -> rs.getTimestamp(3))) {
                Assert.assertEquals(rs.getString("v"), url);
                Assert.assertFalse(rs.wasNull());
                Assert.assertNull(getter.call());
                Assert.assertTrue(rs.wasNull());
            }

            Assert.assertEquals(rs.getNString("v"), url);
            Assert.assertFalse(rs.wasNull());
            Assert.assertEquals(new BufferedReader(rs.getNCharacterStream("v")).readLine(), url);
            Assert.assertEquals(new String(rs.getUnicodeStream("v").readAllBytes(), StandardCharsets.UTF_8), url);
            Assert.assertEquals(rs.getURL("v"), new URL(url));
            Assert.assertFalse(rs.wasNull());
        }
    }

    @Test(groups = {"integration"})
    public void testDateAndTimestampGettersWithNullCalendar() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT toDate('2024-03-15') AS d, toDateTime('2024-03-15 10:20:30') AS dt")) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(rs.getDate("d", null), rs.getDate("d"));
            Assert.assertEquals(rs.getDate(1, null), rs.getDate(1));
            Assert.assertEquals(rs.getTimestamp("dt", null), rs.getTimestamp("dt"));
            Assert.assertEquals(rs.getTimestamp(2, null), rs.getTimestamp(2));
            Assert.assertEquals(rs.getTime("dt", null), rs.getTime("dt"));
        }
    }

    @Test(groups = {"integration"})
    public void testGetObjectThrowsSQLExceptionForNullType() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 'abc' AS txt, CAST(NULL AS Nullable(Int32)) AS nul")) {
            Assert.assertTrue(rs.next());
            assertGetObjectThrowsSQLExceptionForNullType(rs);
        }
    }

    /**
     * Checks that {@code getObject(column, (Class) null)} throws an {@link SQLException} for the columns {@code txt}
     * (1, value {@code "abc"}) and {@code nul} (2, SQL NULL), and that {@code getObject(column, Map)} still reads a
     * column whose type is not in the map.
     */
    static void assertGetObjectThrowsSQLExceptionForNullType(ResultSet rs) throws SQLException {
        Map<String, Callable<?>> getters = new LinkedHashMap<>();
        putGetter(getters, "getObject(txt, null)", () -> rs.getObject("txt", (Class<?>) null),
                () -> rs.getObject(1, (Class<?>) null));
        putGetter(getters, "getObject(nul, null)", () -> rs.getObject("nul", (Class<?>) null),
                () -> rs.getObject(2, (Class<?>) null));
        assertGettersThrowSQLException(getters, "Type cannot be null");

        Assert.assertEquals(rs.getObject("txt", Collections.emptyMap()), "abc");
        Assert.assertEquals(rs.getObject(1, Collections.emptyMap()), "abc");
        Assert.assertNull(rs.getObject("nul", Collections.emptyMap()));
        Assert.assertTrue(rs.wasNull());
    }

    /**
     * Returns the getters that read a column, each called once with {@code label} and once with {@code index}.
     */
    static Map<String, Callable<?>> columnGetters(ResultSet rs, String label, int index) {
        Calendar cal = Calendar.getInstance();
        Map<String, Callable<?>> getters = new LinkedHashMap<>();
        putGetter(getters, "getString", () -> rs.getString(label), () -> rs.getString(index));
        putGetter(getters, "getNString", () -> rs.getNString(label), () -> rs.getNString(index));
        putGetter(getters, "getBoolean", () -> rs.getBoolean(label), () -> rs.getBoolean(index));
        putGetter(getters, "getByte", () -> rs.getByte(label), () -> rs.getByte(index));
        putGetter(getters, "getShort", () -> rs.getShort(label), () -> rs.getShort(index));
        putGetter(getters, "getInt", () -> rs.getInt(label), () -> rs.getInt(index));
        putGetter(getters, "getLong", () -> rs.getLong(label), () -> rs.getLong(index));
        putGetter(getters, "getFloat", () -> rs.getFloat(label), () -> rs.getFloat(index));
        putGetter(getters, "getDouble", () -> rs.getDouble(label), () -> rs.getDouble(index));
        putGetter(getters, "getBigDecimal", () -> rs.getBigDecimal(label), () -> rs.getBigDecimal(index));
        putGetter(getters, "getBigDecimal(scale)", () -> rs.getBigDecimal(label, 2), () -> rs.getBigDecimal(index, 2));
        putGetter(getters, "getBytes", () -> rs.getBytes(label), () -> rs.getBytes(index));
        putGetter(getters, "getDate", () -> rs.getDate(label), () -> rs.getDate(index));
        putGetter(getters, "getDate(cal)", () -> rs.getDate(label, cal), () -> rs.getDate(index, cal));
        putGetter(getters, "getTime", () -> rs.getTime(label), () -> rs.getTime(index));
        putGetter(getters, "getTime(cal)", () -> rs.getTime(label, cal), () -> rs.getTime(index, cal));
        putGetter(getters, "getTimestamp", () -> rs.getTimestamp(label), () -> rs.getTimestamp(index));
        putGetter(getters, "getTimestamp(cal)", () -> rs.getTimestamp(label, cal), () -> rs.getTimestamp(index, cal));
        putGetter(getters, "getUnicodeStream", () -> rs.getUnicodeStream(label), () -> rs.getUnicodeStream(index));
        putGetter(getters, "getBinaryStream", () -> rs.getBinaryStream(label), () -> rs.getBinaryStream(index));
        putGetter(getters, "getNCharacterStream", () -> rs.getNCharacterStream(label), () -> rs.getNCharacterStream(index));
        putGetter(getters, "getURL", () -> rs.getURL(label), () -> rs.getURL(index));
        putGetter(getters, "getObject", () -> rs.getObject(label), () -> rs.getObject(index));
        putGetter(getters, "getObject(class)", () -> rs.getObject(label, String.class), () -> rs.getObject(index, String.class));
        putGetter(getters, "getObject(map)", () -> rs.getObject(label, Collections.emptyMap()),
                () -> rs.getObject(index, Collections.emptyMap()));
        putGetter(getters, "getArray", () -> rs.getArray(label), () -> rs.getArray(index));
        return getters;
    }

    /**
     * Checks that the getters of {@link #columnGetters} and {@code findColumn} throw the column errors that all jdbc-v2
     * result sets share: one message for an unknown {@code label}, one for an {@code index} out of range.
     */
    static void assertGettersThrowColumnErrors(ResultSet rs, String label, int index) {
        Map<String, Callable<?>> byLabel = new LinkedHashMap<>();
        Map<String, Callable<?>> byIndex = new LinkedHashMap<>();
        columnGetters(rs, label, index).forEach((name, getter) ->
                (name.endsWith("(label)") ? byLabel : byIndex).put(name, getter));
        byLabel.put("findColumn", () -> rs.findColumn(label));
        assertGettersThrowSQLException(byLabel, "Column \"" + label + "\" does not exist.",
                ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        assertGettersThrowSQLException(byIndex, "Column index out of range: " + index,
                ExceptionUtils.SQL_STATE_CLIENT_ERROR);
    }

    private static void putGetter(Map<String, Callable<?>> getters, String name, Callable<?> byLabel, Callable<?> byIndex) {
        getters.put(name + "(label)", byLabel);
        getters.put(name + "(index)", byIndex);
    }

    static void assertGettersThrowSQLException(Map<String, Callable<?>> getters, String expectedMessage) {
        assertGettersThrowSQLException(getters, expectedMessage, null);
    }

    /**
     * Calls each getter and fails with the list of getters that did not throw an {@link SQLException}, threw one that
     * wraps an unchecked exception, or threw one with a message other than {@code expectedMessage} or an SQL state
     * other than {@code expectedSqlState} (each when it is not {@code null}).
     */
    static void assertGettersThrowSQLException(Map<String, Callable<?>> getters, String expectedMessage,
                                               String expectedSqlState) {
        List<String> failures = new ArrayList<>();
        getters.forEach((name, getter) -> {
            try {
                getter.call();
                failures.add(name + " did not throw");
            } catch (SQLException e) {
                if (expectedMessage != null && !expectedMessage.equals(e.getMessage())) {
                    failures.add(name + " threw SQLException: " + e.getMessage());
                }
                if (expectedSqlState != null && !expectedSqlState.equals(e.getSQLState())) {
                    failures.add(name + " threw SQLException with SQL state " + e.getSQLState());
                }
                for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
                    if (cause instanceof RuntimeException) {
                        failures.add(name + " threw SQLException caused by " + cause);
                        break;
                    }
                }
            } catch (Exception e) {
                failures.add(name + " threw " + e);
            }
        });
        Assert.assertTrue(failures.isEmpty(), String.join("\n", failures));
    }
}
