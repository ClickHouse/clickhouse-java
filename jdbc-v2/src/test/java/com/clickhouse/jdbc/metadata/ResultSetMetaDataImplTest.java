package com.clickhouse.jdbc.metadata;

import com.clickhouse.jdbc.JdbcIntegrationTest;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

@Test(groups = { "integration" })
public class ResultSetMetaDataImplTest extends JdbcIntegrationTest {

    @Test(groups = { "integration" })
    public void testConstants() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT 1 AS a, 2 AS b, 3 AS c");
                ResultSetMetaData rsmd = rs.getMetaData();
                for (int i = 1; i <= rsmd.getColumnCount(); i++) {
                    assertFalse(rsmd.isAutoIncrement(i));
                    assertFalse(rsmd.isWritable(i));
                    assertTrue(rsmd.isReadOnly(i));
                    assertFalse(rsmd.isDefinitelyWritable(i));
                    assertFalse(rsmd.isCurrency(i));
                    assertTrue(rsmd.isSearchable(i));
                    assertEquals(rsmd.getTableName(i), "");
                    assertEquals(rsmd.getCatalogName(i), "");
                    assertEquals(rsmd.getSchemaName(i),  getDatabase());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testColumnIndexOutOfBoundCheck() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT 1 AS a, 2 AS b, 3 AS c");
                ResultSetMetaData rsmd = rs.getMetaData();
                int lastColumnIndex = rsmd.getColumnCount() + 1;
                for (int i = 0; i <= lastColumnIndex; i += lastColumnIndex ) {
                    final int outOfBoundIndex = i;
                    Assert.assertThrows(SQLException.class, () -> rsmd.getColumnClassName(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.getColumnType(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.getColumnTypeName(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.getColumnLabel(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.getColumnName(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.getColumnDisplaySize(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.getScale(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.getPrecision(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isCaseSensitive(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isSigned(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isSearchable(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isCurrency(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isNullable(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isReadOnly(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isWritable(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isDefinitelyWritable(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.getTableName(outOfBoundIndex));
                    Assert.assertThrows(SQLException.class, () -> rsmd.isAutoIncrement(outOfBoundIndex));
                }
            }
        }
    }

    @Test(groups = { "integration" }, dataProvider = "invalidColumnIndexes")
    public void testColumnMethodsThrowSQLExceptionForInvalidIndex(int index) throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 1 AS a, 2 AS b, 3 AS c")) {
            ResultSetMetaData rsmd = rs.getMetaData();
            List<String> failures = new ArrayList<>();
            for (Method method : ResultSetMetaData.class.getDeclaredMethods()) {
                if (!Arrays.equals(method.getParameterTypes(), new Class<?>[]{int.class})) {
                    continue;
                }
                try {
                    method.invoke(rsmd, index);
                    failures.add(method.getName() + " did not throw");
                } catch (InvocationTargetException e) {
                    Throwable cause = e.getCause();
                    if (!(cause instanceof SQLException) || !("Column index out of range: " + index).equals(cause.getMessage())
                            || !ExceptionUtils.SQL_STATE_CLIENT_ERROR.equals(((SQLException) cause).getSQLState())) {
                        failures.add(method.getName() + " threw " + cause);
                    }
                }
            }
            Assert.assertTrue(failures.isEmpty(), String.join("\n", failures));
        }
    }

    @DataProvider
    public static Object[][] invalidColumnIndexes() {
        return new Object[][]{{0}, {-1}, {4}};
    }

    @Test(groups = { "integration" })
    public void testGetColumnCount() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT 1 AS a, 2 AS b, 3 AS c");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnCount(), 3);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnLabel() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT 1 AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnLabel(1), "a");
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnName() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT 1 AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnName(1), "a");
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnTypeIntegers() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT toInt8(1), toInt16(1), toInt32(1), toInt64(1) AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnType(1), Types.TINYINT);
                assertEquals(rsmd.getColumnClassName(1), Byte.class.getName());
                assertEquals(rsmd.getColumnType(2), Types.SMALLINT);
                assertEquals(rsmd.getColumnClassName(2), Short.class.getName());
                assertEquals(rsmd.getColumnType(3), Types.INTEGER);
                assertEquals(rsmd.getColumnClassName(3), Integer.class.getName());
                assertEquals(rsmd.getColumnType(4), Types.BIGINT);
                assertEquals(rsmd.getColumnClassName(4), Long.class.getName());

                for (int i = 1; i <= rsmd.getColumnCount(); i++) {
                    assertTrue(rsmd.isCaseSensitive(i));
                    assertFalse(rsmd.isCurrency(i));
                    assertEquals(rsmd.isNullable(i), ResultSetMetaData.columnNoNulls);
                    assertTrue(rsmd.isSearchable(i));
                    assertTrue(rsmd.isSigned(i));
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnTypeMap() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("select map('a', 1) as a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnType(1), Types.OTHER);
                assertEquals(rsmd.getColumnClassName(1), Object.class.getName());
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnTypeTuple() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("select tuple('a', 1) as t");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnType(1), Types.OTHER);
                assertEquals(rsmd.getColumnClassName(1), Object.class.getName());
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnTypeFloats() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT toFloat32(1), toFloat64(1) AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnType(1), Types.FLOAT);
                assertEquals(rsmd.getColumnType(2), Types.DOUBLE);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnTypeString() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT toString(1) AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnType(1), Types.VARCHAR);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnTypeDateAndTime() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT toDate('2021-01-01') AS a, toDateTime('2021-01-01 00:00:00') AS b");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnType(1), Types.DATE);
                assertEquals(rsmd.getColumnType(2), Types.TIMESTAMP);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnTypeName() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT toInt16(1), toUInt16(1) AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnTypeName(1), "Int16");
                assertEquals(rsmd.getColumnTypeName(2), "UInt16");
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnDisplaySize() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT 1 AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnDisplaySize(1), 80);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnPrecision() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT 1 AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getPrecision(1), 3);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGetColumnScale() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT toInt8(1), toDecimal32(1, 5), toDecimal64(1, 5)  AS a");
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getScale(1), 0);
                assertEquals(rsmd.getScale(2), 5);
                assertEquals(rsmd.getScale(3), 5);
            }
        }
    }

    @DataProvider(name = "wrappedTypePrecisionAndScale")
    public static Object[][] wrappedTypePrecisionAndScaleProvider() {
        return new Object[][] {
                { "CAST(toDecimal64(1, 4) AS Decimal(18, 4))", 18, 4 },
                { "CAST(toDecimal64(1, 4) AS SimpleAggregateFunction(any, Decimal(18, 4)))", 18, 4 },
                { "CAST(toDecimal128(1, 10) AS SimpleAggregateFunction(sum, Decimal(38, 10)))", 38, 10 },
                { "CAST(NULL AS SimpleAggregateFunction(any, Nullable(Decimal(18, 4))))", 18, 4 },
                { "CAST(now() AS SimpleAggregateFunction(any, DateTime('Europe/Amsterdam')))", 29, 0 },
                { "CAST(now64(3, 'Europe/Amsterdam') AS "
                        + "SimpleAggregateFunction(any, DateTime64(3, 'Europe/Amsterdam')))", 29, 3 },
                { "CAST('abc' AS SimpleAggregateFunction(any, FixedString(16)))", 16, 0 },
                { "CAST([toDecimal64(1, 4)] AS "
                        + "SimpleAggregateFunction(groupArrayArray, Array(Decimal(18, 4))))", 0, 0 },
                { "toLowCardinality(toDateTime('2024-01-15 12:30:45', 'Europe/Amsterdam'))", 29, 0 },
                { "sumState(toDecimal64(1, 4))", 0, 0 },
        };
    }

    @Test(groups = { "integration" }, dataProvider = "wrappedTypePrecisionAndScale")
    public void testGetPrecisionAndScaleOfWrappedTypes(String expression, int precision, int scale) throws Exception {
        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT " + expression + " AS v")) {
            ResultSetMetaData rsmd = rs.getMetaData();
            String type = rsmd.getColumnTypeName(1);
            assertEquals(rsmd.getPrecision(1), precision, type);
            assertEquals(rsmd.getScale(1), scale, type);
        }
    }

    @DataProvider(name = "ipAddressTypes")
    public static Object[][] ipAddressTypesProvider() {
        return new Object[][] {
                { "toIPv4('10.0.0.1')", "IPv4", Inet4Address.class, Inet4Address.class },
                { "toNullable(toIPv4('10.0.0.1'))", "Nullable(IPv4)", Inet4Address.class, Inet4Address.class },
                { "toLowCardinality(toIPv4('10.0.0.1'))", "LowCardinality(IPv4)", Inet4Address.class, Inet4Address.class },
                { "toIPv6('2001:db8::1')", "IPv6", InetAddress.class, Inet6Address.class },
                { "toNullable(toIPv6('2001:db8::1'))", "Nullable(IPv6)", InetAddress.class, Inet6Address.class },
                { "toLowCardinality(toIPv6('2001:db8::1'))", "LowCardinality(IPv6)", InetAddress.class, Inet6Address.class },
                { "toIPv6('::ffff:10.0.0.1')", "IPv6", InetAddress.class, Inet4Address.class },
        };
    }

    @Test(groups = { "integration" }, dataProvider = "ipAddressTypes")
    public void testGetColumnClassNameOfIpAddressTypes(String expression, String typeName, Class<?> columnClass,
                                                       Class<?> valueClass) throws Exception {
        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT " + expression + " AS ip, [" + expression + "] AS ips")) {
            ResultSetMetaData rsmd = rs.getMetaData();
            assertEquals(rsmd.getColumnTypeName(1), typeName);
            assertEquals(rsmd.getColumnType(1), Types.OTHER);
            assertEquals(rsmd.getColumnClassName(1), columnClass.getName());

            assertTrue(rs.next());
            Object value = rs.getObject(1);
            assertEquals(value.getClass(), valueClass);
            assertTrue(Class.forName(rsmd.getColumnClassName(1)).isInstance(value));

            ResultSet elements = rs.getArray(2).getResultSet();
            ResultSetMetaData elementsMetaData = elements.getMetaData();
            assertEquals(elementsMetaData.getColumnTypeName(2), typeName);
            assertEquals(elementsMetaData.getColumnType(2), Types.OTHER);
            assertEquals(elementsMetaData.getColumnClassName(2), columnClass.getName());
            assertTrue(elements.next());
            assertEquals(elements.getObject(2), value);
            assertEquals(elements.getObject(2).getClass(), valueClass);
        }
    }

    @Test(groups = { "integration" })
    public void testColumnNamesStrippedFromTablePrefix() throws Exception {
        final String t1 = "rsmd_test_prefix_t1";
        final String t2 = "rsmd_test_prefix_t2";
        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("DROP TABLE IF EXISTS " + t1);
            stmt.executeUpdate("DROP TABLE IF EXISTS " + t2);
            stmt.executeUpdate("CREATE TABLE " + t1 + " (id Int32, val String) ORDER BY id");
            stmt.executeUpdate("CREATE TABLE " + t2 + " (id Int32, name String) ORDER BY id");
            waitForTableOnAllReplicas(t1);
            waitForTableOnAllReplicas(t2);
            stmt.executeUpdate("INSERT INTO " + t1 + " VALUES (1, 'test_val')");
            stmt.executeUpdate("INSERT INTO " + t2 + " VALUES (1, 'test_name')");

            // JOIN: ClickHouse includes table name prefix in column metadata (e.g., "t1.id")
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT " + t1 + ".id, " + t2 + ".name FROM " + t1 + " JOIN " + t2 + " ON " + t1 + ".id = " + t2 + ".id")) {
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnCount(), 2);
                assertEquals(rsmd.getColumnName(1), "id");
                assertEquals(rsmd.getColumnName(2), "name");
                assertEquals(rsmd.getColumnLabel(1), "id");
                assertEquals(rsmd.getColumnLabel(2), "name");
                assertTrue(rs.next());
                assertEquals(rs.getInt("id"), 1);
                assertEquals(rs.getString("name"), "test_name");
                assertFalse(rs.next());
            }

            // Alias dot notation: SELECT t.col FROM table AS t
            try (ResultSet rs = stmt.executeQuery("SELECT t.id, t.val FROM " + t1 + " AS t")) {
                ResultSetMetaData rsmd = rs.getMetaData();
                assertEquals(rsmd.getColumnCount(), 2);
                assertEquals(rsmd.getColumnName(1), "id");
                assertEquals(rsmd.getColumnName(2), "val");
                assertTrue(rs.next());
                assertEquals(rs.getInt("id"), 1);
                assertEquals(rs.getString("val"), "test_val");
                assertFalse(rs.next());
            }
        }
    }

    static void assertColumnNames(ResultSet rs, String... names) throws Exception {
        ResultSetMetaData metadata = rs.getMetaData();
        assertEquals(names.length, metadata.getColumnCount());
        for (int i = 0; i < metadata.getColumnCount(); i++) {
            assertEquals(names[i], metadata.getColumnName(i + 1));
        }
    }
    static void assertColumnTypes(ResultSet rs, String... types) throws Exception {
        ResultSetMetaData metadata = rs.getMetaData();
        assertEquals(types.length, metadata.getColumnCount());
        for (int i = 0; i < metadata.getColumnCount(); i++) {
            assertEquals(types[i], metadata.getColumnTypeName(i + 1));
        }
    }

    @Test(groups = { "integration" })
    public void testCustomTypeMappingToMetaData() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(com.clickhouse.jdbc.DriverProperties.JDBC_TYPE_MAPPINGS.getKey(),
                "UInt64=String,UInt128=String,Int128=String,UInt256=String,Int256=String," +
                "Float32=String,Float64=String,BFloat16=String,Decimal=String,Decimal32=String," +
                "Decimal64=String,Decimal128=String,Decimal256=String");

        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT " +
                    "toUInt64(1) AS u64, " +
                    "toUInt128(1) AS u128, " +
                    "toInt128(1) AS i128, " +
                    "toUInt256(1) AS u256, " +
                    "toInt256(1) AS i256, " +
                    "toFloat32(1.1) AS f32, " +
                    "toFloat64(1.1) AS f64, " +
                    "toDecimal32(1.1, 1) AS d32");
                
                ResultSetMetaData rsmd = rs.getMetaData();
                
                for (int i = 1; i <= rsmd.getColumnCount(); i++) {
                    assertEquals(rsmd.getColumnClassName(i), String.class.getName());
                    assertEquals(rsmd.getColumnType(i), Types.VARCHAR);
                }
            }
        }
    }
}
