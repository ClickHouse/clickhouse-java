package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseVersion;
import com.clickhouse.data.Tuple;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.Array;
import java.sql.Connection;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Struct;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.text.DecimalFormat;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

@Test(groups = { "integration" })
public class JdbcDataTypeTests extends JdbcIntegrationTest {
    private static final Logger log = LoggerFactory.getLogger(JdbcDataTypeTests.class);

    @BeforeClass(groups = { "integration" })
    public static void setUp() throws SQLException {
        Driver.load();
    }

    private int insertData(String sql) throws SQLException {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                return stmt.executeUpdate(sql);
            }
        }
    }

    private static void assertFloat32Boundary(float actual, float expectedA, float expectedB, String label) {
        Assert.assertTrue(actual == expectedA || actual == expectedB,
                label + " expected one of [" + expectedA + ", " + expectedB + "] but found [" + actual + "]");
    }

    @Test(groups = { "integration" })
    public void testIntegerTypes() throws SQLException {
        runQuery("CREATE TABLE test_integers (order Int8, "
                + "int8 Int8, int16 Int16, int32 Int32, int64 Int64, int128 Int128, int256 Int256, "
                + "uint8 UInt8, uint16 UInt16, uint32 UInt32, uint64 UInt64, uint128 UInt128, uint256 UInt256"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_integers");

        // Insert minimum values
        insertData("INSERT INTO test_integers VALUES ( 1, "
                + "-128, -32768, -2147483648, -9223372036854775808, -170141183460469231731687303715884105728, -57896044618658097711785492504343953926634992332820282019728792003956564819968, "
                + "0, 0, 0, 0, 0, 0"
                + ")");

        // Insert maximum values
        insertData("INSERT INTO test_integers VALUES ( 2, "
                + "127, 32767, 2147483647, 9223372036854775807, 170141183460469231731687303715884105727, 57896044618658097711785492504343953926634992332820282019728792003956564819967, "
                + "255, 65535, 4294967295, 18446744073709551615, 340282366920938463463374607431768211455, 115792089237316195423570985008687907853269984665640564039457584007913129639935"
                + ")");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        int int8 = rand.nextInt(256) - 128;
        int int16 = rand.nextInt(65536) - 32768;
        int int32 = rand.nextInt();
        long int64 = rand.nextLong();
        BigInteger int128 = new BigInteger(127, rand);
        BigInteger int256 = new BigInteger(255, rand);
        Short uint8 = Integer.valueOf(rand.nextInt(256)).shortValue();
        int uint16 = rand.nextInt(65536);
        long uint32 = rand.nextInt() & 0xFFFFFFFFL;
        BigInteger uint64 = BigInteger.valueOf(rand.nextLong(Long.MAX_VALUE));
        BigInteger uint128 = new BigInteger(128, rand);
        BigInteger uint256 = new BigInteger(256, rand);

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_integers VALUES ( 3, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
                stmt.setInt(1, int8);
                stmt.setInt(2, int16);
                stmt.setInt(3, int32);
                stmt.setLong(4, int64);
                stmt.setBigDecimal(5, new BigDecimal(int128));
                stmt.setBigDecimal(6, new BigDecimal(int256));
                stmt.setInt(7, uint8);
                stmt.setInt(8, uint16);
                stmt.setLong(9, uint32);
                stmt.setBigDecimal(10, new BigDecimal(uint64));
                stmt.setBigDecimal(11, new BigDecimal(uint128));
                stmt.setBigDecimal(12, new BigDecimal(uint256));
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_integers ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getByte("int8"), Byte.MIN_VALUE);
                    assertEquals(rs.getShort("int16"), Short.MIN_VALUE);
                    assertEquals(rs.getInt("int32"), Integer.MIN_VALUE);
                    assertEquals(rs.getLong("int64"), Long.MIN_VALUE);
                    assertEquals(rs.getBigDecimal("int128"), new BigDecimal("-170141183460469231731687303715884105728"));
                    assertEquals(rs.getBigDecimal("int256"), new BigDecimal("-57896044618658097711785492504343953926634992332820282019728792003956564819968"));
                    assertEquals(rs.getShort("uint8"), 0);
                    assertEquals(rs.getInt("uint16"), 0);
                    assertEquals(rs.getLong("uint32"), 0);
                    assertEquals(rs.getBigDecimal("uint64"), new BigDecimal("0"));
                    assertEquals(rs.getBigDecimal("uint128"), new BigDecimal("0"));
                    assertEquals(rs.getBigDecimal("uint256"), new BigDecimal("0"));

                    assertTrue(rs.next());
                    assertEquals(rs.getByte("int8"), Byte.MAX_VALUE);
                    assertEquals(rs.getShort("int16"), Short.MAX_VALUE);
                    assertEquals(rs.getInt("int32"), Integer.MAX_VALUE);
                    assertEquals(rs.getLong("int64"), Long.MAX_VALUE);
                    assertEquals(rs.getBigDecimal("int128"), new BigDecimal("170141183460469231731687303715884105727"));
                    assertEquals(rs.getBigDecimal("int256"), new BigDecimal("57896044618658097711785492504343953926634992332820282019728792003956564819967"));
                    assertEquals(rs.getShort("uint8"), 255);
                    assertEquals(rs.getInt("uint16"), 65535);
                    assertEquals(rs.getLong("uint32"), 4294967295L);
                    assertEquals(rs.getBigDecimal("uint64"), new BigDecimal("18446744073709551615"));
                    assertEquals(rs.getBigDecimal("uint128"), new BigDecimal("340282366920938463463374607431768211455"));
                    assertEquals(rs.getBigDecimal("uint256"), new BigDecimal("115792089237316195423570985008687907853269984665640564039457584007913129639935"));

                    assertTrue(rs.next());
                    assertEquals(rs.getByte("int8"), int8);
                    assertEquals(rs.getShort("int16"), int16);
                    assertEquals(rs.getInt("int32"), int32);
                    assertEquals(rs.getLong("int64"), int64);
                    assertEquals(rs.getBigDecimal("int128"), new BigDecimal(int128));
                    assertEquals(rs.getBigDecimal("int256"), new BigDecimal(int256));
                    assertEquals(rs.getShort("uint8"), uint8);
                    assertEquals(rs.getInt("uint16"), uint16);
                    assertEquals(rs.getLong("uint32"), uint32);
                    assertEquals(rs.getBigDecimal("uint64"), new BigDecimal(uint64));
                    assertEquals(rs.getBigDecimal("uint128"), new BigDecimal(uint128));
                    assertEquals(rs.getBigDecimal("uint256"), new BigDecimal(uint256));

                    assertFalse(rs.next());
                }
            }
        }

        // Check the with getObject
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_integers ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject("int8"), Byte.MIN_VALUE);
                    assertEquals(rs.getObject("int16"), Short.MIN_VALUE);
                    assertEquals(rs.getObject("int32"), Integer.MIN_VALUE);
                    assertEquals(rs.getObject("int64"), Long.MIN_VALUE);
                    assertEquals(rs.getObject("int128"), new BigInteger("-170141183460469231731687303715884105728"));
                    assertEquals(rs.getObject("int256"), new BigInteger("-57896044618658097711785492504343953926634992332820282019728792003956564819968"));
                    assertEquals(rs.getObject("uint8"), Short.valueOf("0"));
                    assertEquals(rs.getObject("uint16"), 0);
                    assertEquals(rs.getObject("uint32"), 0L);
                    assertEquals(rs.getObject("uint64"), new BigInteger("0"));
                    assertEquals(rs.getObject("uint128"), new BigInteger("0"));
                    assertEquals(rs.getObject("uint256"), new BigInteger("0"));

                    assertTrue(rs.next());
                    assertEquals(rs.getObject("int8"), Byte.MAX_VALUE);
                    assertEquals(rs.getObject("int16"), Short.MAX_VALUE);
                    assertEquals(rs.getObject("int32"), Integer.MAX_VALUE);
                    assertEquals(rs.getObject("int64"), Long.MAX_VALUE);
                    assertEquals(rs.getObject("int128"), new BigInteger("170141183460469231731687303715884105727"));
                    assertEquals(rs.getObject("int256"), new BigInteger("57896044618658097711785492504343953926634992332820282019728792003956564819967"));
                    assertEquals(rs.getObject("uint8"), Short.valueOf("255"));
                    assertEquals(rs.getObject("uint16"), 65535);
                    assertEquals(rs.getObject("uint32"), 4294967295L);
                    assertEquals(rs.getObject("uint64"), new BigInteger("18446744073709551615"));
                    assertEquals(rs.getObject("uint128"), new BigInteger("340282366920938463463374607431768211455"));
                    assertEquals(rs.getObject("uint256"), new BigInteger("115792089237316195423570985008687907853269984665640564039457584007913129639935"));

                    assertTrue(rs.next());
                    assertEquals(rs.getObject("int8"), (byte)int8);
                    assertEquals(rs.getObject("int16"), (short)int16);
                    assertEquals(rs.getObject("int32"), int32);
                    assertEquals(rs.getObject("int64"), int64);
                    assertEquals(rs.getObject("int128"), int128);
                    assertEquals(rs.getObject("int256"), int256);
                    assertEquals(rs.getObject("uint8"), uint8);
                    assertEquals(rs.getObject("uint16"), uint16);
                    assertEquals(rs.getObject("uint32"), uint32);
                    assertEquals(rs.getObject("uint64"), uint64);
                    assertEquals(rs.getObject("uint128"), uint128);
                    assertEquals(rs.getObject("uint256"), uint256);

                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testBigIntegerTypesMapping() throws SQLException {
        String tableName = "test_biginteger_mapping";

        // Create table with all large integer types
        runQuery("CREATE TABLE " + tableName + " ("
                + "id Int32, "
                + "int128_col Int128, "
                + "int256_col Int256, "
                + "uint64_col UInt64, "
                + "uint128_col UInt128, "
                + "uint256_col UInt256, "
                + "int128_null Nullable(Int128), "
                + "int256_null Nullable(Int256), "
                + "uint64_null Nullable(UInt64), "
                + "uint128_null Nullable(UInt128), "
                + "uint256_null Nullable(UInt256)"
                + ") ORDER BY id");
        waitForTableOnAllReplicas(tableName);

        // Test values
        BigInteger int128Min = new BigInteger("-170141183460469231731687303715884105728"); // -2^127
        BigInteger int128Max = new BigInteger("170141183460469231731687303715884105727");  // 2^127 - 1
        BigInteger int256Min = new BigInteger("-57896044618658097711785492504343953926634992332820282019728792003956564819968"); // -2^255
        BigInteger int256Max = new BigInteger("57896044618658097711785492504343953926634992332820282019728792003956564819967");  // 2^255 - 1
        BigInteger uint64Max = new BigInteger("18446744073709551615"); // 2^64 - 1
        BigInteger uint128Max = new BigInteger("340282366920938463463374607431768211455"); // 2^128 - 1
        BigInteger uint256Max = new BigInteger("115792089237316195423570985008687907853269984665640564039457584007913129639935"); // 2^256 - 1

        // Insert minimum values
        insertData("INSERT INTO " + tableName + " VALUES ("
                + "1, "
                + int128Min + ", " + int256Min + ", 0, 0, 0, "
                + "NULL, NULL, NULL, NULL, NULL"
                + ")");

        // Insert maximum values
        insertData("INSERT INTO " + tableName + " VALUES ("
                + "2, "
                + int128Max + ", " + int256Max + ", " + uint64Max + ", " + uint128Max + ", " + uint256Max + ", "
                + "NULL, NULL, NULL, NULL, NULL"
                + ")");

        // Insert random values with PreparedStatement
        Random rand = new Random(System.currentTimeMillis());
        BigInteger int128Random = new BigInteger(127, rand);
        BigInteger int256Random = new BigInteger(255, rand);
        BigInteger uint64Random = BigInteger.valueOf(rand.nextLong(Long.MAX_VALUE));
        BigInteger uint128Random = new BigInteger(128, rand);
        BigInteger uint256Random = new BigInteger(256, rand);

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement pstmt = conn.prepareStatement(
                    "INSERT INTO " + tableName + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
                pstmt.setInt(1, 3);
                pstmt.setObject(2, int128Random);
                pstmt.setObject(3, int256Random);
                pstmt.setObject(4, uint64Random);
                pstmt.setObject(5, uint128Random);
                pstmt.setObject(6, uint256Random);
                pstmt.setObject(7, int128Random);
                pstmt.setObject(8, int256Random);
                pstmt.setObject(9, uint64Random);
                pstmt.setObject(10, uint128Random);
                pstmt.setObject(11, uint256Random);
                pstmt.executeUpdate();
            }
        }

        // Verify results and metadata
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + tableName + " ORDER BY id")) {
                    ResultSetMetaData meta = rs.getMetaData();

                    // Verify metadata for each large integer column
                    // Int128
                    assertEquals(meta.getColumnType(2), Types.NUMERIC, "Int128 should map to Types.NUMERIC");
                    assertEquals(meta.getColumnTypeName(2), "Int128", "Int128 column type name");
                    assertEquals(meta.getColumnClassName(2), BigInteger.class.getName(), "Int128 should map to BigInteger class");

                    // Int256
                    assertEquals(meta.getColumnType(3), Types.NUMERIC, "Int256 should map to Types.NUMERIC");
                    assertEquals(meta.getColumnTypeName(3), "Int256", "Int256 column type name");
                    assertEquals(meta.getColumnClassName(3), BigInteger.class.getName(), "Int256 should map to BigInteger class");

                    // UInt64
                    assertEquals(meta.getColumnType(4), Types.NUMERIC, "UInt64 should map to Types.NUMERIC");
                    assertEquals(meta.getColumnTypeName(4), "UInt64", "UInt64 column type name");
                    assertEquals(meta.getColumnClassName(4), BigInteger.class.getName(), "UInt64 should map to BigInteger class");

                    // UInt128
                    assertEquals(meta.getColumnType(5), Types.NUMERIC, "UInt128 should map to Types.NUMERIC");
                    assertEquals(meta.getColumnTypeName(5), "UInt128", "UInt128 column type name");
                    assertEquals(meta.getColumnClassName(5), BigInteger.class.getName(), "UInt128 should map to BigInteger class");

                    // UInt256
                    assertEquals(meta.getColumnType(6), Types.NUMERIC, "UInt256 should map to Types.NUMERIC");
                    assertEquals(meta.getColumnTypeName(6), "UInt256", "UInt256 column type name");
                    assertEquals(meta.getColumnClassName(6), BigInteger.class.getName(), "UInt256 should map to BigInteger class");

                    // Verify first row (minimum values)
                    assertTrue(rs.next(), "Should have first row");
                    assertEquals(rs.getInt("id"), 1);

                    // Verify that getObject() returns BigInteger instances
                    Object int128Obj = rs.getObject("int128_col");
                    assertTrue(int128Obj instanceof BigInteger, "Int128 getObject() should return BigInteger, got: " + int128Obj.getClass().getName());
                    assertEquals(int128Obj, int128Min, "Int128 min value");

                    Object int256Obj = rs.getObject("int256_col");
                    assertTrue(int256Obj instanceof BigInteger, "Int256 getObject() should return BigInteger, got: " + int256Obj.getClass().getName());
                    assertEquals(int256Obj, int256Min, "Int256 min value");

                    Object uint64Obj = rs.getObject("uint64_col");
                    assertTrue(uint64Obj instanceof BigInteger, "UInt64 getObject() should return BigInteger, got: " + uint64Obj.getClass().getName());
                    assertEquals(uint64Obj, BigInteger.ZERO, "UInt64 zero value");

                    Object uint128Obj = rs.getObject("uint128_col");
                    assertTrue(uint128Obj instanceof BigInteger, "UInt128 getObject() should return BigInteger, got: " + uint128Obj.getClass().getName());
                    assertEquals(uint128Obj, BigInteger.ZERO, "UInt128 zero value");

                    Object uint256Obj = rs.getObject("uint256_col");
                    assertTrue(uint256Obj instanceof BigInteger, "UInt256 getObject() should return BigInteger, got: " + uint256Obj.getClass().getName());
                    assertEquals(uint256Obj, BigInteger.ZERO, "UInt256 zero value");

                    // Verify nullable columns
                    assertNull(rs.getObject("int128_null"), "Nullable Int128 should be null");
                    assertNull(rs.getObject("int256_null"), "Nullable Int256 should be null");
                    assertNull(rs.getObject("uint64_null"), "Nullable UInt64 should be null");
                    assertNull(rs.getObject("uint128_null"), "Nullable UInt128 should be null");
                    assertNull(rs.getObject("uint256_null"), "Nullable UInt256 should be null");

                    // Verify second row (maximum values)
                    assertTrue(rs.next(), "Should have second row");
                    assertEquals(rs.getInt("id"), 2);
                    assertEquals(rs.getObject("int128_col"), int128Max, "Int128 max value");
                    assertEquals(rs.getObject("int256_col"), int256Max, "Int256 max value");
                    assertEquals(rs.getObject("uint64_col"), uint64Max, "UInt64 max value");
                    assertEquals(rs.getObject("uint128_col"), uint128Max, "UInt128 max value");
                    assertEquals(rs.getObject("uint256_col"), uint256Max, "UInt256 max value");

                    // Verify third row (random values)
                    assertTrue(rs.next(), "Should have third row");
                    assertEquals(rs.getInt("id"), 3);
                    assertEquals(rs.getObject("int128_col"), int128Random, "Int128 random value");
                    assertEquals(rs.getObject("int256_col"), int256Random, "Int256 random value");
                    assertEquals(rs.getObject("uint64_col"), uint64Random, "UInt64 random value");
                    assertEquals(rs.getObject("uint128_col"), uint128Random, "UInt128 random value");
                    assertEquals(rs.getObject("uint256_col"), uint256Random, "UInt256 random value");

                    // Verify that nullable columns contain the inserted values
                    assertEquals(rs.getObject("int128_null"), int128Random, "Nullable Int128 with value");
                    assertEquals(rs.getObject("int256_null"), int256Random, "Nullable Int256 with value");
                    assertEquals(rs.getObject("uint64_null"), uint64Random, "Nullable UInt64 with value");
                    assertEquals(rs.getObject("uint128_null"), uint128Random, "Nullable UInt128 with value");
                    assertEquals(rs.getObject("uint256_null"), uint256Random, "Nullable UInt256 with value");

                    assertFalse(rs.next(), "Should have no more rows");
                }
            }
        }

        // Additional test: verify getObject(index, BigInteger.class) works correctly
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT int128_col, int256_col, uint64_col, uint128_col, uint256_col FROM " + tableName + " WHERE id = 2")) {
                    assertTrue(rs.next());

                    // Verify that getObject with specific class works
                    assertEquals(rs.getObject(1, BigInteger.class), int128Max, "getObject(index, BigInteger.class) for Int128");
                    assertEquals(rs.getObject(2, BigInteger.class), int256Max, "getObject(index, BigInteger.class) for Int256");
                    assertEquals(rs.getObject(3, BigInteger.class), uint64Max, "getObject(index, BigInteger.class) for UInt64");
                    assertEquals(rs.getObject(4, BigInteger.class), uint128Max, "getObject(index, BigInteger.class) for UInt128");
                    assertEquals(rs.getObject(5, BigInteger.class), uint256Max, "getObject(index, BigInteger.class) for UInt256");

                    assertFalse(rs.next());
                }
            }
        }

        log.info("BigInteger types mapping test completed successfully");
    }

    // Int512, UInt512 and Decimal512 were introduced in ClickHouse 26.12.
    private static final String WIDE_512_UNSUPPORTED_VERSIONS = "(,26.11]";

    @DataProvider(name = "rowBinaryWriter")
    public Object[][] rowBinaryWriter() {
        return new Object[][]{{false}, {true}};
    }

    @Test(groups = { "integration" }, dataProvider = "rowBinaryWriter")
    public void test512BitTypes(boolean rowBinaryWriter) throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check(WIDE_512_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("Int512, UInt512 and Decimal512 were introduced in ClickHouse 26.12");
        }

        String table = "test_512_bit_types_" + (rowBinaryWriter ? "row_binary" : "sql");
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table + " (id Int32, i512 Int512, u512 UInt512, d512 Decimal512(20), "
                + "i512_null Nullable(Int512), tail Int32) ORDER BY id");
        waitForTableOnAllReplicas(table);

        BigInteger int512Min = BigInteger.ONE.shiftLeft(511).negate();
        BigInteger int512Max = BigInteger.ONE.shiftLeft(511).subtract(BigInteger.ONE);
        BigInteger uint512Max = BigInteger.ONE.shiftLeft(512).subtract(BigInteger.ONE);
        BigDecimal decimal512Max = new BigDecimal(BigInteger.TEN.pow(153).subtract(BigInteger.ONE), 20);
        Object[][] rows = {
                {int512Min, BigInteger.ZERO, decimal512Max.negate(), null},
                {int512Max, uint512Max, decimal512Max, int512Min},
                {BigInteger.valueOf(-1), BigInteger.ONE, new BigDecimal("-1.5"), BigInteger.TEN},
        };

        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), String.valueOf(rowBinaryWriter));
        try (Connection conn = getJdbcConnection(properties);
                PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?, ?, ?, ?)")) {
            for (int i = 0; i < rows.length; i++) {
                ps.setInt(1, i);
                ps.setObject(2, rows[i][0]);
                ps.setObject(3, rows[i][1]);
                ps.setBigDecimal(4, (BigDecimal) rows[i][2]);
                ps.setObject(5, rows[i][3]);
                ps.setInt(6, 100 + i);
                ps.addBatch();
            }
            ps.executeBatch();
        }

        try (Connection conn = getJdbcConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT * FROM " + table + " ORDER BY id")) {
            ResultSetMetaData meta = rs.getMetaData();
            assertEquals(meta.getColumnType(2), Types.NUMERIC);
            assertEquals(meta.getColumnTypeName(2), "Int512");
            assertEquals(meta.getColumnClassName(2), BigInteger.class.getName());
            assertTrue(meta.isSigned(2));
            assertEquals(meta.getPrecision(2), 154);
            assertEquals(meta.getColumnType(3), Types.NUMERIC);
            assertEquals(meta.getColumnTypeName(3), "UInt512");
            assertEquals(meta.getColumnClassName(3), BigInteger.class.getName());
            assertFalse(meta.isSigned(3));
            assertEquals(meta.getPrecision(3), 155);
            assertEquals(meta.getColumnType(4), Types.DECIMAL);
            assertEquals(meta.getColumnClassName(4), BigDecimal.class.getName());
            assertEquals(meta.getPrecision(4), 153);
            assertEquals(meta.getScale(4), 20);
            for (int i = 0; i < rows.length; i++) {
                assertTrue(rs.next());
                assertEquals(rs.getObject(2), rows[i][0]);
                assertEquals(rs.getObject(3, BigInteger.class), rows[i][1]);
                assertEquals(rs.getBigDecimal(4), ((BigDecimal) rows[i][2]).setScale(20));
                assertEquals(rs.getObject(5), rows[i][3]);
                assertEquals(rs.getInt(6), 100 + i);
            }
            assertFalse(rs.next());
        }
    }

    @DataProvider(name = "metadataUseShowStatements")
    public Object[][] metadataUseShowStatements() {
        return new Object[][]{{true}, {false}};
    }

    @Test(groups = { "integration" }, dataProvider = "metadataUseShowStatements")
    public void test512BitTypesColumnMetadata(boolean useShowStatements) throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check(WIDE_512_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("Int512, UInt512 and Decimal512 were introduced in ClickHouse 26.12");
        }

        String table = "test_512_bit_types_metadata";
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table + " (id Int32, i512 Int512, u512 UInt512, d512 Decimal512(20), "
                + "d100 Decimal(100, 10)) ORDER BY id");
        waitForTableOnAllReplicas(table);

        // COLUMN_NAME, DATA_TYPE, TYPE_NAME, COLUMN_SIZE, DECIMAL_DIGITS, NUM_PREC_RADIX
        Object[][] expected = {
                {"i512", Types.NUMERIC, "Int512", 64, null, 2},
                {"u512", Types.NUMERIC, "UInt512", 64, null, 2},
                {"d512", Types.DECIMAL, "Decimal(153, 20)", 153, 20, 10},
                {"d100", Types.DECIMAL, "Decimal(100, 10)", 100, 10, 10},
        };
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.METADATA_USE_SHOW_STATEMENTS.getKey(), String.valueOf(useShowStatements));
        try (Connection conn = getJdbcConnection(properties);
                ResultSet rs = conn.getMetaData().getColumns(null, getDatabase(), table, "%")) {
            assertTrue(rs.next());
            assertEquals(rs.getString("COLUMN_NAME"), "id");
            for (Object[] column : expected) {
                assertTrue(rs.next(), "no metadata for " + column[0]);
                assertEquals(rs.getString("COLUMN_NAME"), column[0]);
                assertEquals(rs.getInt("DATA_TYPE"), column[1]);
                assertEquals(rs.getString("TYPE_NAME"), column[2]);
                assertEquals(rs.getObject("COLUMN_SIZE"), column[3]);
                assertEquals(rs.getObject("DECIMAL_DIGITS"), column[4]);
                assertEquals(rs.getObject("NUM_PREC_RADIX"), column[5]);
            }
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testUnsignedIntegerTypes() throws Exception {
        Random rand = new Random();
        runQuery("CREATE TABLE test_unsigned_integers (order Int8, "
                + "uint8 Nullable(UInt8), "
                + "uint16 Nullable(UInt16), "
                + "uint32 Nullable(UInt32), "
                + "uint64 Nullable(UInt64), "
                + "uint128 Nullable(UInt128), "
                + "uint256 Nullable(UInt256)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_unsigned_integers");

        // Insert null values
        insertData("INSERT INTO test_unsigned_integers VALUES ( 1, "
                + "NULL, NULL, NULL, NULL, NULL, NULL)");

        // Insert minimum values
        insertData("INSERT INTO test_unsigned_integers VALUES ( 2, "
                + "0, 0, 0, 0, 0, 0)");

        // Insert random values
        int uint8 = rand.nextInt(256);
        int uint16 = rand.nextInt(65536);
        long uint32 = rand.nextLong() & 0xFFFFFFFFL;
        long uint64 = rand.nextLong() & 0xFFFFFFFFFFFFL;
        BigInteger uint128 = new BigInteger(38, rand);
        BigInteger uint256 = new BigInteger(77, rand);
        insertData("INSERT INTO test_unsigned_integers VALUES ( 3, "
                + uint8 + ", " + uint16 + ", " + uint32 + ", " + uint64 + ", " + uint128 + ", " + uint256 + ")");

        try (Connection conn = getJdbcConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT uint8, uint16, uint32, uint64, uint128, uint256 FROM test_unsigned_integers ORDER BY order")) {

            List<Class<?>> expectedTypes = Arrays.asList(
                    Short.class, Integer.class, Long.class, BigInteger.class, BigInteger.class, BigInteger.class);
            List<Class<?>> actualTypes = new ArrayList<>();
            ResultSetMetaData rsmd = rs.getMetaData();
            for (int i = 0; i < rsmd.getColumnCount(); i++) {
                actualTypes.add(Class.forName(rsmd.getColumnClassName(i + 1)));
            }
            assertEquals(actualTypes, expectedTypes);


            assertTrue(rs.next());
            assertEquals(rs.getObject("uint8"), null);
            assertEquals(rs.getObject("uint16"), null);
            assertEquals(rs.getObject("uint32"), null);
            assertEquals(rs.getObject("uint64"), null);
            assertEquals(rs.getObject("uint128"), null);
            assertEquals(rs.getObject("uint256"), null);

            assertTrue(rs.next());
            assertEquals((Short) rs.getObject("uint8"), (byte) 0);
            assertEquals((Integer) rs.getObject("uint16"), (short) 0);
            assertEquals((Long) rs.getObject("uint32"), 0);
            assertEquals(rs.getObject("uint64"), BigInteger.ZERO);
            assertEquals(rs.getObject("uint128"), BigInteger.ZERO);
            assertEquals(rs.getObject("uint256"), BigInteger.ZERO);

            assertTrue(rs.next());
            assertEquals(((Short) rs.getObject("uint8")).intValue(), uint8);
            assertEquals((Integer) rs.getObject("uint16"), uint16);
            assertEquals((Long) rs.getObject("uint32"), uint32);
            assertEquals(rs.getObject("uint64"), BigInteger.valueOf(uint64));
            assertEquals(rs.getObject("uint128"), uint128);
            assertEquals(rs.getObject("uint256"), uint256);

            assertFalse(rs.next());
        }
    }


    // BFloat16 was introduced in ClickHouse 24.11.
    private static final String BFLOAT16_UNSUPPORTED_VERSIONS = "(,24.10]";

    @Test(groups = { "integration" })
    public void testBFloat16() throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check(BFLOAT16_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("BFloat16 was introduced in ClickHouse 24.11");
        }

        // Exhaustively cover reading every one of the 2^16 BFloat16 bit patterns through the JDBC
        // driver, which must expose BFloat16 as java.lang.Float. The dataset is written with SQL
        // text literals so the *server* produces the stored bytes, decoupling the read path under
        // test from any write-side codec error. Row b holds the BFloat16 whose bit pattern is b, so
        // a read must widen it to Float.intBitsToFloat(b << 16) (NaN inputs collapse to a single
        // canonical NaN on the server and only read back as NaN).
        final String table = "test_bfloat16";
        final int count = 1 << 16;
        final int batchSize = 4096; // keep each INSERT well under max_query_size
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table
                + " (rowId Int32, v BFloat16, vNull Nullable(BFloat16)) ORDER BY rowId");
        waitForTableOnAllReplicas(table);

        try (Connection conn = getJdbcConnection();
                Statement stmt = conn.createStatement()) {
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
                stmt.executeUpdate(insert.toString());
            }
        }

        // The server's stored bits are the ground truth for the read: reinterpretAsUInt16(v) yields
        // the exact 16-bit pattern the server wrote, so a correct read must widen it to
        // Float.intBitsToFloat(bits << 16). Deriving the expectation from the stored bits keeps the
        // assertion correct regardless of how the server converts the text literal to BFloat16 - in
        // particular the server flushes BFloat16 subnormals to zero, so those patterns are stored as
        // +/-0 even though the literal named a tiny subnormal.
        try (Connection conn = getJdbcConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT rowId, v, reinterpretAsUInt16(v) AS bits, vNull FROM " + table + " ORDER BY rowId")) {
            ResultSetMetaData meta = rs.getMetaData();
            assertEquals(meta.getColumnType(2), Types.FLOAT, "BFloat16 should map to Types.FLOAT");
            assertEquals(meta.getColumnClassName(2), Float.class.getName(), "BFloat16 should map to java.lang.Float");

            int rows = 0;
            while (rs.next()) {
                int b = rs.getInt("rowId");
                float expected = Float.intBitsToFloat(rs.getInt("bits") << 16);
                Object obj = rs.getObject("v");
                assertTrue(obj instanceof Float,
                        "BFloat16 getObject should return Float but was "
                                + (obj == null ? "null" : obj.getClass().getName()));
                assertBFloat16Equals((Float) obj, expected);
                assertBFloat16Equals(rs.getFloat("v"), expected);
                if (b == 0) {
                    assertNull(rs.getObject("vNull"));
                } else {
                    assertBFloat16Equals((Float) rs.getObject("vNull"), expected);
                }
                rows++;
            }
            assertEquals(rows, count);
        }
    }

    // QBit was introduced in ClickHouse 25.10.
    private static final String QBIT_UNSUPPORTED_VERSIONS = "(,25.9]";

    @Test(groups = { "integration" })
    public void testQBit() throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check(QBIT_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("QBit was introduced in ClickHouse 25.10");
        }

        // QBit(element_type, dimension) is exposed through JDBC as an ARRAY of its element type
        // (the same way Array/Geometry are), written from and read as a Java array. The
        // experimental type flag is only required to create the column, so the insert/read
        // connection does not need it.
        final String table = "test_qbit_jdbc";
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_qbit_type"), "1");
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table
                + " (rowId Int32, vec QBit(Float32, 8)) ORDER BY rowId", properties);
        waitForTableOnAllReplicas(table);

        final float[] expected = { 1f, 2f, 3f, 4f, 5f, 6f, 7f, 8f };

        // Write path: a Java float[] bound to a QBit parameter is rendered as an array literal.
        try (Connection conn = getJdbcConnection();
                PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
            ps.setInt(1, 1);
            ps.setObject(2, expected);
            ps.executeUpdate();
        }

        // Read path: metadata reports ARRAY with the element type, and getArray/getObject return
        // a java.sql.Array of the element values.
        try (Connection conn = getJdbcConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT rowId, vec FROM " + table + " ORDER BY rowId")) {
            ResultSetMetaData meta = rs.getMetaData();
            assertEquals(meta.getColumnType(2), Types.ARRAY, "QBit should map to Types.ARRAY");

            assertTrue(rs.next());
            java.sql.Array array = rs.getArray("vec");
            assertTrue(array != null, "getArray must return the QBit vector");
            assertEquals(array.getBaseType(), Types.FLOAT, "QBit(Float32) element type should be Types.FLOAT");
            assertEquals(array.getBaseTypeName(), "Float32", "QBit(Float32) element type name should be Float32");
            Object elements = array.getArray();
            assertEquals(java.lang.reflect.Array.getLength(elements), expected.length);
            for (int i = 0; i < expected.length; i++) {
                assertEquals(((Number) java.lang.reflect.Array.get(elements, i)).floatValue(), expected[i]);
            }

            assertTrue(rs.getObject("vec") instanceof java.sql.Array,
                    "getObject on a QBit column should return java.sql.Array");
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testBFloat16WriteAsFloat() throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check(BFLOAT16_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("BFloat16 was introduced in ClickHouse 24.11");
        }

        // Writing through the JDBC Float surface: setFloat must store a BFloat16. Exactly
        // representable values round-trip unchanged; 3.14f is truncated to the high 16 bits
        // (0x4048F5C3 -> 0x40480000 = 3.125f), matching the server's Float32 -> BFloat16 cast.
        final String table = "test_bfloat16_write";
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table
                + " (rowId Int32, v BFloat16, vNull Nullable(BFloat16)) ORDER BY rowId");
        waitForTableOnAllReplicas(table);

        float[] inputs = { 0f, 0.5f, 1.5f, -2.5f, 3.14f, 128.0f };
        try (Connection conn = getJdbcConnection();
                PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
            for (int i = 0; i < inputs.length; i++) {
                ps.setInt(1, i);
                ps.setFloat(2, inputs[i]);
                ps.setFloat(3, inputs[i]);
                ps.executeUpdate();
            }
        }

        try (Connection conn = getJdbcConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT rowId, v, vNull FROM " + table + " ORDER BY rowId")) {
            for (int i = 0; i < inputs.length; i++) {
                assertTrue(rs.next());
                float expected = Float.intBitsToFloat(Float.floatToIntBits(inputs[i]) & 0xFFFF0000);
                assertEquals(rs.getFloat("v"), expected, 0f);
                assertEquals(rs.getObject("v"), Float.valueOf(expected));
                assertEquals(rs.getFloat("vNull"), expected, 0f);
                assertEquals(rs.getObject("vNull"), Float.valueOf(expected));
            }
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testBFloat16ResultSetMetaData() throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check(BFLOAT16_UNSUPPORTED_VERSIONS)) {
            throw new SkipException("BFloat16 was introduced in ClickHouse 24.11");
        }

        // ResultSetMetaData must report a BFloat16 result column - and a Nullable(BFloat16) one - as
        // java.sql.Types.FLOAT / java.lang.Float, with the ClickHouse type name preserved verbatim.
        try (Connection conn = getJdbcConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT CAST(1.5 AS BFloat16) AS v, CAST(NULL AS Nullable(BFloat16)) AS vNull")) {
            ResultSetMetaData meta = rs.getMetaData();
            assertEquals(meta.getColumnCount(), 2);

            assertEquals(meta.getColumnType(1), Types.FLOAT);
            assertEquals(meta.getColumnTypeName(1), "BFloat16");
            assertEquals(meta.getColumnClassName(1), Float.class.getName());

            assertEquals(meta.getColumnType(2), Types.FLOAT);
            assertEquals(meta.getColumnTypeName(2), "Nullable(BFloat16)");
            assertEquals(meta.getColumnClassName(2), Float.class.getName());
        }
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

    // BFloat16 keeps the high 16 bits of a float32, so every non-NaN value round-trips bit-for-bit;
    // NaN inputs collapse to a single canonical NaN on the server and only read back as NaN.
    private static void assertBFloat16Equals(Float actual, Float expected) {
        if (expected == null) {
            assertNull(actual);
        } else if (Float.isNaN(expected)) {
            assertTrue(actual != null && Float.isNaN(actual), "expected a NaN but got " + actual);
        } else {
            assertTrue(actual != null, "expected " + expected + " but got null");
            assertEquals(Float.floatToRawIntBits(actual), Float.floatToRawIntBits(expected));
        }
    }

    @Test(groups = { "integration" })
    public void testUUIDTypes() throws Exception {
        Random rand = new Random();
        runQuery("CREATE TABLE test_uuids (order Int8, "
                + "uuid Nullable(UUID) "
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_uuids");

        // Insert null values
        insertData("INSERT INTO test_uuids VALUES ( 1, NULL)");

        // Insert random values
        UUID uuid = UUID.randomUUID();
        insertData("INSERT INTO test_uuids VALUES ( 2, "
                + "'" + uuid + "')");

        try (Connection conn = getJdbcConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT uuid  FROM test_uuids ORDER BY order")) {

            assertTrue(rs.next());
            assertNull(rs.getObject("uuid"));


            assertTrue(rs.next());
            assertEquals(rs.getObject("uuid"), uuid);

            assertFalse(rs.next());
        }
    }


    @Test(groups = {"integration"})
    public void testArrayOfUUID() throws Exception {
        try (Connection connection = getJdbcConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT '2d1f626d-eb07-4c81-be3d-ac1173f0d018'::UUID f_elem, ['2d1f626d-eb07-4c81-be3d-ac1173f0d018']::Array(UUID) arr")) {

            Assert.assertTrue(rs.next());
            UUID fElem = (UUID) rs.getObject(1);
            Array colValue = rs.getArray(2);
            Object[] arr = (Object[]) colValue.getArray();
            Assert.assertEquals(fElem, arr[0]);

            ResultSet arrRs = colValue.getResultSet();
            arrRs.next();
            Assert.assertEquals(fElem, arrRs.getObject(2));
        }
    }

    @Test(groups = { "integration" })
    public void testDecimalTypes() throws SQLException {
        runQuery("CREATE TABLE test_decimals (order Int8, "
                + "dec Decimal(9, 2), dec32 Decimal32(4), dec64 Decimal64(8), dec128 Decimal128(18), dec256 Decimal256(18)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_decimals");

        // Insert minimum values
        insertData("INSERT INTO test_decimals VALUES ( 1, -9999999.99, -99999.9999, -9999999999.99999999, -99999999999999999999.999999999999999999, " +
                "-9999999999999999999999999999999999999999999999999999999999.999999999999999999)");

        // Insert maximum values
        insertData("INSERT INTO test_decimals VALUES ( 2, 9999999.99, 99999.9999, 9999999999.99999999, 99999999999999999999.999999999999999999, " +
                "9999999999999999999999999999999999999999999999999999999999.999999999999999999)");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        BigDecimal dec = new BigDecimal(new BigInteger(7, rand) + "." + rand.nextInt(10,100));//P - S; 9 - 2
        BigDecimal dec32 = new BigDecimal(new BigInteger(5, rand) + "." + rand.nextInt(1000, 10000));
        BigDecimal dec64 = new BigDecimal(new BigInteger(18, rand) + "." + rand.nextInt(10000000, 100000000));
        BigDecimal dec128 = new BigDecimal(new BigInteger(20, rand) + "." + rand.nextLong(100000000000000000L, 1000000000000000000L));
        BigDecimal dec256 = new BigDecimal(new BigInteger(58, rand) + "." + rand.nextLong(100000000000000000L, 1000000000000000000L));

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_decimals VALUES ( 3, ?, ?, ?, ?, ?)")) {
                stmt.setBigDecimal(1, dec);
                stmt.setBigDecimal(2, dec32);
                stmt.setBigDecimal(3, dec64);
                stmt.setBigDecimal(4, dec128);
                stmt.setBigDecimal(5, dec256);
                stmt.executeUpdate();
            }
        }


        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_decimals ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getBigDecimal("dec"), new BigDecimal("-9999999.99"));
                    assertEquals(rs.getBigDecimal("dec32"), new BigDecimal("-99999.9999"));
                    assertEquals(rs.getBigDecimal("dec64"), new BigDecimal("-9999999999.99999999"));
                    assertEquals(rs.getBigDecimal("dec128"), new BigDecimal("-99999999999999999999.999999999999999999"));
                    assertEquals(rs.getBigDecimal("dec256"), new BigDecimal("-9999999999999999999999999999999999999999999999999999999999.999999999999999999"));

                    assertTrue(rs.next());
                    assertEquals(rs.getBigDecimal("dec"), new BigDecimal("9999999.99"));
                    assertEquals(rs.getBigDecimal("dec32"), new BigDecimal("99999.9999"));
                    assertEquals(rs.getBigDecimal("dec64"), new BigDecimal("9999999999.99999999"));
                    assertEquals(rs.getBigDecimal("dec128"), new BigDecimal("99999999999999999999.999999999999999999"));
                    assertEquals(rs.getBigDecimal("dec256"), new BigDecimal("9999999999999999999999999999999999999999999999999999999999.999999999999999999"));

                    assertTrue(rs.next());
                    assertEquals(rs.getBigDecimal("dec"), dec);
                    assertEquals(rs.getBigDecimal("dec32"), dec32);
                    assertEquals(rs.getBigDecimal("dec64"), dec64);
                    assertEquals(rs.getBigDecimal("dec128"), dec128);
                    assertEquals(rs.getBigDecimal("dec256"), dec256);

                    assertFalse(rs.next());
                }
            }
        }

        // Check the results with getObject
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_decimals ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject("dec"), new BigDecimal("-9999999.99"));
                    assertEquals(rs.getObject("dec32"), new BigDecimal("-99999.9999"));
                    assertEquals(rs.getObject("dec64"), new BigDecimal("-9999999999.99999999"));
                    assertEquals(rs.getObject("dec128"), new BigDecimal("-99999999999999999999.999999999999999999"));
                    assertEquals(rs.getObject("dec256"), new BigDecimal("-9999999999999999999999999999999999999999999999999999999999.999999999999999999"));

                    assertTrue(rs.next());
                    assertEquals(rs.getObject("dec"), new BigDecimal("9999999.99"));
                    assertEquals(rs.getObject("dec32"), new BigDecimal("99999.9999"));
                    assertEquals(rs.getObject("dec64"), new BigDecimal("9999999999.99999999"));
                    assertEquals(rs.getObject("dec128"), new BigDecimal("99999999999999999999.999999999999999999"));
                    assertEquals(rs.getObject("dec256"), new BigDecimal("9999999999999999999999999999999999999999999999999999999999.999999999999999999"));

                    assertTrue(rs.next());
                    assertEquals(rs.getObject("dec"), dec);
                    assertEquals(rs.getObject("dec32"), dec32);
                    assertEquals(rs.getObject("dec64"), dec64);
                    assertEquals(rs.getObject("dec128"), dec128);
                    assertEquals(rs.getObject("dec256"), dec256);

                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testDecimalTypesTruncateOnWriteAndRead() throws SQLException {
        final String tableName = "test_decimal_truncate";
        runQuery("DROP TABLE IF EXISTS " + tableName);
        runQuery("CREATE TABLE " + tableName + " (order Int8, "
                + "dec Decimal(9, 2), dec32 Decimal32(4), dec64 Decimal64(8), dec128 Decimal128(18), dec256 Decimal256(18)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas(tableName);

        BigDecimal[] positiveWritten = new BigDecimal[] {
                new BigDecimal("1234567.899"),
                new BigDecimal("12345.67891"),
                new BigDecimal("1234567890.123456789"),
                new BigDecimal("12345678901234567890.1234567890123456789"),
                new BigDecimal("1234567890123456789012345678901234567890.1234567890123456789")
        };
        BigDecimal[] positiveExpected = new BigDecimal[] {
                new BigDecimal("1234567.89"),
                new BigDecimal("12345.6789"),
                new BigDecimal("1234567890.12345678"),
                new BigDecimal("12345678901234567890.123456789012345678"),
                new BigDecimal("1234567890123456789012345678901234567890.123456789012345678")
        };
        BigDecimal[] negativeWritten = new BigDecimal[] {
                new BigDecimal("-1234567.899"),
                new BigDecimal("-12345.67891"),
                new BigDecimal("-1234567890.123456789"),
                new BigDecimal("-12345678901234567890.1234567890123456789"),
                new BigDecimal("-1234567890123456789012345678901234567890.1234567890123456789")
        };
        BigDecimal[] negativeExpected = new BigDecimal[] {
                new BigDecimal("-1234567.89"),
                new BigDecimal("-12345.6789"),
                new BigDecimal("-1234567890.12345678"),
                new BigDecimal("-12345678901234567890.123456789012345678"),
                new BigDecimal("-1234567890123456789012345678901234567890.123456789012345678")
        };

        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("INSERT INTO " + tableName + " VALUES (?, ?, ?, ?, ?, ?)")) {
            stmt.setInt(1, 1);
            for (int i = 0; i < positiveWritten.length; i++) {
                stmt.setBigDecimal(i + 2, positiveWritten[i]);
            }
            stmt.executeUpdate();

            stmt.setInt(1, 2);
            for (int i = 0; i < negativeWritten.length; i++) {
                stmt.setBigDecimal(i + 2, negativeWritten[i]);
            }
            stmt.executeUpdate();
        }

        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT * FROM " + tableName + " ORDER BY order")) {
            assertDecimalTruncationRow(rs, 1, positiveExpected);
            assertDecimalTruncationRow(rs, 2, negativeExpected);
            assertFalse(rs.next());
        }
    }

    private void assertDecimalTruncationRow(ResultSet rs, int order, BigDecimal[] expectedValues) throws SQLException {
        String[] columns = { "dec", "dec32", "dec64", "dec128", "dec256" };

        assertTrue(rs.next());
        assertEquals(rs.getInt("order"), order);
        for (int i = 0; i < columns.length; i++) {
            String column = columns[i];
            BigDecimal expected = expectedValues[i];

            assertEquals(rs.getString(column), expected.toPlainString());
            assertEquals(rs.getBigDecimal(column), expected);
            assertEquals(rs.getObject(column), expected);
            assertEquals(rs.getObject(column, BigDecimal.class), expected);
        }
    }

    @Test(groups = { "integration" })
    public void testDecimalTypesWithFractionalFloatParameters() throws SQLException {
        final String tableName = "test_decimal_fractional_floats";
        float[] values = new float[] {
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
        String[] expectedScale4 = new String[] {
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
        String[] expectedScale8 = new String[] {
                "0.00010000",
                "0.01270000",
                "0.01280000",
                "0.02550000",
                "0.02560000",
                "6.55350000",
                "6.55360000",
                "838.86070000",
                "838.86080000"
        };
        runQuery("DROP TABLE IF EXISTS " + tableName);
        runQuery("CREATE TABLE " + tableName + " (order Int8, "
                + "dec Decimal(9, 4), dec32 Decimal32(4), dec64 Decimal64(8)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas(tableName);

        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("INSERT INTO " + tableName + " VALUES (?, ?, ?, ?)")) {
            for (int i = 0; i < values.length; i++) {
                stmt.setInt(1, i + 1);
                stmt.setFloat(2, values[i]);
                stmt.setFloat(3, values[i]);
                stmt.setFloat(4, values[i]);
                stmt.executeUpdate();
            }
        }

        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT * FROM " + tableName + " ORDER BY order")) {
            for (int i = 0; i < expectedScale4.length; i++) {
                assertTrue(rs.next());
                assertEquals(rs.getInt("order"), i + 1);

                assertEquals(rs.getString("dec"), expectedScale4[i]);
                assertEquals(rs.getBigDecimal("dec"), new BigDecimal(expectedScale4[i]));
                assertEquals(rs.getObject("dec"), new BigDecimal(expectedScale4[i]));
                assertEquals(rs.getObject("dec", BigDecimal.class), new BigDecimal(expectedScale4[i]));

                assertEquals(rs.getString("dec32"), expectedScale4[i]);
                assertEquals(rs.getBigDecimal("dec32"), new BigDecimal(expectedScale4[i]));
                assertEquals(rs.getObject("dec32"), new BigDecimal(expectedScale4[i]));
                assertEquals(rs.getObject("dec32", BigDecimal.class), new BigDecimal(expectedScale4[i]));

                assertEquals(rs.getString("dec64"), expectedScale8[i]);
                assertEquals(rs.getBigDecimal("dec64"), new BigDecimal(expectedScale8[i]));
                assertEquals(rs.getObject("dec64"), new BigDecimal(expectedScale8[i]));
                assertEquals(rs.getObject("dec64", BigDecimal.class), new BigDecimal(expectedScale8[i]));
            }
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testDateTimeTypes() throws SQLException {
        runQuery("CREATE TABLE test_datetimes (order Int8, " +
                "dateTime DateTime, dateTime32 DateTime32, " +
                "dateTime643 DateTime64(3), dateTime646 DateTime64(6), dateTime649 DateTime64(9)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_datetimes");

        // Insert minimum values
        insertData("INSERT INTO test_datetimes VALUES ( 1, " +
                "'1970-01-01 00:00:00', '1970-01-01 00:00:00', " +
                "'1970-01-01 00:00:00.000', '1970-01-01 00:00:00.000000', '1970-01-01 00:00:00.000000000' )");

        // Insert maximum values
        insertData("INSERT INTO test_datetimes VALUES ( 2," +
                "'2106-02-07 06:28:15', '2106-02-07 06:28:15', " +
                "'2261-12-31 23:59:59.999', '2261-12-31 23:59:59.999999', '2261-12-31 23:59:59.999999999' )");

        // Insert random (valid) values
        final ZoneId zoneId = ZoneId.of("America/Los_Angeles");
        final LocalDateTime now = LocalDateTime.now(zoneId);
        final java.sql.Timestamp dateTime = Timestamp.valueOf(now);
        dateTime.setNanos(0);
        final java.sql.Timestamp dateTime32 = Timestamp.valueOf(now);
        dateTime32.setNanos(0);
        final java.sql.Timestamp dateTime643 = Timestamp.valueOf(LocalDateTime.now(ZoneId.of("America/Los_Angeles")));
        dateTime643.setNanos(333000000);
        final java.sql.Timestamp dateTime646 = Timestamp.valueOf(LocalDateTime.now(ZoneId.of("America/Los_Angeles")));
        dateTime646.setNanos(333333000);
        final java.sql.Timestamp dateTime649 = Timestamp.valueOf(LocalDateTime.now(ZoneId.of("America/Los_Angeles")));
        dateTime649.setNanos(333333333);

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_datetimes VALUES ( 4, ?, ?, ?, ?, ?)")) {
                stmt.setTimestamp(1, dateTime);
                stmt.setTimestamp(2, dateTime32);
                stmt.setTimestamp(3, dateTime643);
                stmt.setTimestamp(4, dateTime646);
                stmt.setTimestamp(5, dateTime649);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_datetimes ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getTimestamp("dateTime").toString(), "1970-01-01 00:00:00.0");
                    assertEquals(rs.getTimestamp("dateTime32").toString(), "1970-01-01 00:00:00.0");
                    assertEquals(rs.getTimestamp("dateTime643").toString(), "1970-01-01 00:00:00.0");
                    assertEquals(rs.getTimestamp("dateTime646").toString(), "1970-01-01 00:00:00.0");
                    assertEquals(rs.getTimestamp("dateTime649").toString(), "1970-01-01 00:00:00.0");

                    assertTrue(rs.next());
                    assertEquals(rs.getTimestamp("dateTime").toString(), "2106-02-07 06:28:15.0");
                    assertEquals(rs.getTimestamp("dateTime32").toString(), "2106-02-07 06:28:15.0");
                    assertEquals(rs.getTimestamp("dateTime643").toString(), "2261-12-31 23:59:59.999");
                    assertEquals(rs.getTimestamp("dateTime646").toString(), "2261-12-31 23:59:59.999999");
                    assertEquals(rs.getTimestamp("dateTime649").toString(), "2261-12-31 23:59:59.999999999");

                    assertTrue(rs.next());
                    assertEquals(rs.getTimestamp("dateTime").toString(), Timestamp.valueOf(dateTime.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());
                    assertEquals(rs.getTimestamp("dateTime32").toString(), Timestamp.valueOf(dateTime32.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());
                    assertEquals(rs.getTimestamp("dateTime643").toString(), Timestamp.valueOf(dateTime643.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());
                    assertEquals(rs.getTimestamp("dateTime646").toString(), Timestamp.valueOf(dateTime646.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());
                    assertEquals(rs.getTimestamp("dateTime649").toString(), Timestamp.valueOf(dateTime649.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());

                    assertEquals(rs.getTimestamp("dateTime", new GregorianCalendar(TimeZone.getTimeZone("UTC"))).toString(), dateTime.toString());
                    assertEquals(rs.getTimestamp("dateTime32", new GregorianCalendar(TimeZone.getTimeZone("UTC"))).toString(), dateTime32.toString());
                    assertEquals(rs.getTimestamp("dateTime643", new GregorianCalendar(TimeZone.getTimeZone("UTC"))).toString(), dateTime643.toString());
                    assertEquals(rs.getTimestamp("dateTime646", new GregorianCalendar(TimeZone.getTimeZone("UTC"))).toString(), dateTime646.toString());
                    assertEquals(rs.getTimestamp("dateTime649", new GregorianCalendar(TimeZone.getTimeZone("UTC"))).toString(), dateTime649.toString());

                    assertFalse(rs.next());
                }
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_datetimes ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject("dateTime").toString(), "1970-01-01 00:00:00.0");
                    assertEquals(rs.getObject("dateTime32").toString(), "1970-01-01 00:00:00.0");
                    assertEquals(rs.getObject("dateTime643").toString(), "1970-01-01 00:00:00.0");
                    assertEquals(rs.getObject("dateTime646").toString(), "1970-01-01 00:00:00.0");
                    assertEquals(rs.getObject("dateTime649").toString(), "1970-01-01 00:00:00.0");

                    assertTrue(rs.next());

                    assertEquals(rs.getObject("dateTime").toString(), "2106-02-07 06:28:15.0");
                    assertEquals(rs.getObject("dateTime32").toString(), "2106-02-07 06:28:15.0");
                    assertEquals(rs.getObject("dateTime643").toString(), "2261-12-31 23:59:59.999");
                    assertEquals(rs.getObject("dateTime646").toString(), "2261-12-31 23:59:59.999999");
                    assertEquals(rs.getObject("dateTime649").toString(), "2261-12-31 23:59:59.999999999");

                    assertTrue(rs.next());

                    assertEquals(rs.getObject("dateTime").toString(), Timestamp.valueOf(dateTime.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());
                    assertEquals(rs.getObject("dateTime32").toString(), Timestamp.valueOf(dateTime32.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());
                    assertEquals(rs.getObject("dateTime643").toString(), Timestamp.valueOf(dateTime643.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());
                    assertEquals(rs.getObject("dateTime646").toString(), Timestamp.valueOf(dateTime646.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());
                    assertEquals(rs.getObject("dateTime649").toString(), Timestamp.valueOf(dateTime649.toInstant().atZone(ZoneId.of("UTC")).toLocalDateTime()).toString());

                    assertFalse(rs.next());
                }
            }
        }

        try (Connection conn = getJdbcConnection();
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT * FROM test_datetimes ORDER BY order"))
        {
            assertTrue(rs.next());

            assertEquals(rs.getString("dateTime"), "1970-01-01 00:00:00");
            assertEquals(rs.getString("dateTime32"), "1970-01-01 00:00:00");
            assertEquals(rs.getString("dateTime643"), "1970-01-01 00:00:00");
            assertEquals(rs.getString("dateTime646"), "1970-01-01 00:00:00");
            assertEquals(rs.getString("dateTime649"), "1970-01-01 00:00:00");

            assertTrue(rs.next());
            assertEquals(rs.getString("dateTime"), "2106-02-07 06:28:15");
            assertEquals(rs.getString("dateTime32"), "2106-02-07 06:28:15");
            assertEquals(rs.getString("dateTime643"), "2261-12-31 23:59:59.999");
            assertEquals(rs.getString("dateTime646"), "2261-12-31 23:59:59.999999");
            assertEquals(rs.getString("dateTime649"), "2261-12-31 23:59:59.999999999");

            ZoneId tzServer = ZoneId.of(((ConnectionImpl) conn).getClient().getServerTimeZone());
            assertTrue(rs.next());
            assertEquals(
                rs.getString("dateTime"),
                DataTypeUtils.DATETIME_FORMATTER.format(
                    Instant.ofEpochMilli(dateTime.getTime()).atZone(tzServer)));
            assertEquals(
                rs.getString("dateTime32"),
                DataTypeUtils.DATETIME_FORMATTER.format(
                    Instant.ofEpochMilli(dateTime32.getTime()).atZone(tzServer)));
            assertEquals(
                rs.getString("dateTime643"),
                DataTypeUtils.DATETIME_WITH_NANOS_FORMATTER.format(dateTime643.toInstant().atZone(tzServer)));
            assertEquals(
                rs.getString("dateTime646"),
                    DataTypeUtils.DATETIME_WITH_NANOS_FORMATTER.format(dateTime646.toInstant().atZone(tzServer)));
            assertEquals(
                rs.getString("dateTime649"),
                DataTypeUtils.DATETIME_WITH_NANOS_FORMATTER.format(dateTime649.toInstant().atZone(tzServer)));

            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testDateTypes() throws SQLException {
        runQuery("CREATE TABLE test_dates (order Int8, "
                + "date Date, date32 Date32"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_dates");

        // Insert minimum values
        insertData("INSERT INTO test_dates VALUES ( 1, '1970-01-01', '1970-01-01')");

        // Insert maximum values
        insertData("INSERT INTO test_dates VALUES ( 2, '2149-06-06', '2299-12-31')");

        // Insert random (valid) values
        final ZoneId zoneId = ZoneId.of("America/Los_Angeles");
        final LocalDateTime now = LocalDateTime.now(zoneId);
        final Date date = Date.valueOf(now.toLocalDate());
        final Date date32 = Date.valueOf(now.toLocalDate());

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_dates VALUES ( 3, ?, ?)")) {
                stmt.setDate(1, date);
                stmt.setDate(2, date32);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_dates ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate("date"), Date.valueOf("1970-01-01"));
                    assertEquals(rs.getDate("date32"), Date.valueOf("1970-01-01"));

                    assertTrue(rs.next());
                    assertEquals(rs.getDate("date"), Date.valueOf("2149-06-06"));
                    assertEquals(rs.getDate("date32"), Date.valueOf("2299-12-31"));

                    assertTrue(rs.next());
                    assertEquals(rs.getDate("date").toString(), date.toString());
                    assertEquals(rs.getDate("date32").toString(), date32.toString());

                    assertFalse(rs.next());
                }
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_dates ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject("date"), Date.valueOf("1970-01-01"));
                    assertEquals(rs.getObject("date32"), Date.valueOf("1970-01-01"));

                    assertTrue(rs.next());
                    assertEquals(rs.getObject("date"), Date.valueOf("2149-06-06"));
                    assertEquals(rs.getObject("date32"), Date.valueOf("2299-12-31"));

                    assertTrue(rs.next());
                    assertEquals(rs.getObject("date").toString(), date.toString());
                    assertEquals(rs.getObject("date32").toString(), date32.toString());

                    assertFalse(rs.next());
                }
            }
        }

        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT * FROM test_dates ORDER BY order"))
        {
            assertTrue(rs.next());
            assertEquals(rs.getString("date"), "1970-01-01");
            assertEquals(rs.getString("date32"), "1970-01-01");

            assertTrue(rs.next());
            assertEquals(rs.getString("date"), "2149-06-06");
            assertEquals(rs.getString("date32"), "2299-12-31");

            ZoneId tzServer = ZoneId.of(((ConnectionImpl) conn).getClient().getServerTimeZone());
            assertTrue(rs.next());
            assertEquals(
                    rs.getString("date"),
                    Instant.ofEpochMilli(date.getTime()).atZone(tzServer).toLocalDate().toString());
            assertEquals(
                    rs.getString("date32"),
                    Instant.ofEpochMilli(date32.getTime()).atZone(tzServer).toLocalDate().toString());

            assertFalse(rs.next());
        }
    }


    @Test(groups = { "integration" })
    public void testTimeTypes() throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check("(,25.5]")) {
            return; // Time64 introduced in 25.6
        }
        Properties createProperties = new Properties();
        createProperties.put(ClientConfigProperties.serverSetting("allow_experimental_time_time64_type"), "1");
        runQuery("CREATE TABLE test_time64 (order Int8, "
                + "time Time, time64 Time64(9) "
                + ") ORDER BY ()",
                createProperties);
        waitForTableOnAllReplicas("test_time64");

        runQuery("INSERT INTO test_time64 (order, time, time64) VALUES " +
                "   (1, '-999:59:59', '-999:59:59.999999999'), " +
                "   (2, '999:59:59', '999:59:59.999999999')");

        // Check the results
        try (Statement stmt = getJdbcConnection().createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_time64")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt("order"), 1);

                // Negative values
                // Negative value cannot be returned as Time without being truncated
                assertTrue(rs.getTime("time").getTime() < 0);
                assertTrue(rs.getTime("time64").getTime() < 0);
                LocalDateTime negativeTime = rs.getObject("time", LocalDateTime.class);
                assertEquals(negativeTime.toEpochSecond(ZoneOffset.UTC), -(TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59));
                LocalDateTime negativeTime64 = rs.getObject("time64", LocalDateTime.class);
                assertEquals(negativeTime64.toEpochSecond(ZoneOffset.UTC), -(TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59) - 1, "value " + negativeTime64);
                assertEquals(negativeTime64.getNano(), 1);

                // Positive values
                assertTrue(rs.next());
                assertEquals(rs.getInt("order"), 2);
                LocalDateTime positiveTime = rs.getObject("time", LocalDateTime.class);
                assertEquals(positiveTime.toEpochSecond(ZoneOffset.UTC), (TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59));
                LocalDateTime positiveTime64 = rs.getObject("time64", LocalDateTime.class);
                assertEquals(positiveTime64.toEpochSecond(ZoneOffset.UTC), (TimeUnit.HOURS.toSeconds(999) + TimeUnit.MINUTES.toSeconds(59) + 59));
                assertEquals(positiveTime64.getNano(), 999_999_999);

                // Time is stored as UTC (server timezone)
                assertEquals(rs.getTime("time", Calendar.getInstance(TimeZone.getTimeZone("UTC"))).getTime(),
                        (TimeUnit.HOURS.toMillis(999) + TimeUnit.MINUTES.toMillis(59) + TimeUnit.SECONDS.toMillis(59)));

                // java.sql.Time max resolution is milliseconds
                assertEquals(rs.getTime("time64", Calendar.getInstance(TimeZone.getTimeZone("UTC"))).getTime(),
                        (TimeUnit.HOURS.toMillis(999) + TimeUnit.MINUTES.toMillis(59) + TimeUnit.SECONDS.toMillis(59) + 999));

                assertEquals(rs.getTime("time"), rs.getObject("time", Time.class));
                assertEquals(rs.getTime("time64"), rs.getObject("time64", Time.class));

                // time has no date part and cannot be converted to Date or Timestamp
                for (String col : Arrays.asList("time", "time64")) {
                    assertThrows(SQLException.class, () -> rs.getDate(col));
                    assertThrows(SQLException.class, () -> rs.getTimestamp(col));
                    assertThrows(SQLException.class, () -> rs.getObject(col, Timestamp.class));
                    assertThrows(SQLException.class, () -> rs.getObject(col, Date.class));
                }
                assertFalse(rs.next());
            }
        }
    }

    @Test(groups = { "integration" })
    public void testStringTypes() throws SQLException {
        runQuery("CREATE TABLE test_strings (order Int8, "
                + "str String, fixed FixedString(6), "
                + "enum Enum8('a' = 6, 'b' = 7, 'c' = 8), enum8 Enum8('a' = 1, 'b' = 2, 'c' = 3), enum16 Enum16('a' = 1, 'b' = 2, 'c' = 3), "
                + "uuid UUID, escaped String "
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_strings");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);

        String str = "string" + rand.nextInt(1000);
        String fixed = "fixed" + rand.nextInt(10);
        String enum8 = "a";
        String enum16 = "b";
        String uuid = UUID.randomUUID().toString();
        String escaped = "\\xA3\\xA3\\x12\\xA0\\xDF\\x13\\x4E\\x8C\\x87\\x74\\xD4\\x53\\xDB\\xFC\\x34\\x95";

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_strings VALUES ( 1, ?, ?, ?, ?, ?, ?, ? )")) {
                stmt.setString(1, str);
                stmt.setString(2, fixed);
                stmt.setString(3, enum8);
                stmt.setString(4, enum8);
                stmt.setString(5, enum16);
                stmt.setString(6, uuid);
                stmt.setString(7, escaped);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_strings ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString("str"), str);
                    assertEquals(rs.getString("fixed"), fixed);
                    assertEquals(rs.getString("enum"), "a");
                    assertEquals(rs.getInt("enum"), 6);
                    assertEquals(rs.getString("enum8"), "a");
                    assertEquals(rs.getInt("enum8"), 1);
                    assertEquals(rs.getString("enum16"), "b");
                    assertEquals(rs.getInt("enum16"), 2);
                    assertEquals(rs.getString("uuid"), uuid);
                    assertEquals(rs.getString("escaped"), escaped);
                    assertFalse(rs.next());
                }
            }
        }

        // Check the results with getObject
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_strings ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject("str"), str);
                    assertEquals(rs.getObject("fixed"), fixed);
                    assertEquals(rs.getObject("enum"), "a");
                    assertEquals(rs.getObject("enum8"), "a");
                    assertEquals(rs.getObject("enum16"), "b");
                    assertEquals(rs.getObject("uuid"), UUID.fromString(uuid));
                    assertEquals(rs.getObject("escaped"), escaped);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testEnumZeroLikeValues() throws SQLException {
        runQuery("DROP TABLE IF EXISTS test_enum_zero_like");
        runQuery("CREATE TABLE test_enum_zero_like (order Int8, "
                + "e8 Enum8('' = 0, 'a' = 1, 'neg' = -5), e16 Enum16('zero' = 0, 'big' = 30000, 'nb' = -20000)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_enum_zero_like");

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_enum_zero_like VALUES ( ?, ?, ? )")) {
                // Zero-like written by name: an empty-string name and a named zero both map to 0.
                stmt.setInt(1, 1);
                stmt.setString(2, "");
                stmt.setString(3, "zero");
                stmt.addBatch();
                // The same zero-like members written by their underlying int 0.
                stmt.setInt(1, 2);
                stmt.setInt(2, 0);
                stmt.setInt(3, 0);
                stmt.addBatch();
                // Negative members (Enum8/Enum16 are signed) written by name.
                stmt.setInt(1, 3);
                stmt.setString(2, "neg");
                stmt.setString(3, "nb");
                stmt.addBatch();
                // The same negative members written by their underlying int.
                stmt.setInt(1, 4);
                stmt.setInt(2, -5);
                stmt.setInt(3, -20000);
                stmt.addBatch();
                stmt.executeBatch();
            }
        }

        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_enum_zero_like ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString("e8"), "");
                    assertEquals(rs.getInt("e8"), 0);
                    assertEquals(rs.getString("e16"), "zero");
                    assertEquals(rs.getInt("e16"), 0);
                    assertTrue(rs.next());
                    assertEquals(rs.getString("e8"), "");
                    assertEquals(rs.getInt("e8"), 0);
                    assertEquals(rs.getString("e16"), "zero");
                    assertEquals(rs.getInt("e16"), 0);
                    assertTrue(rs.next());
                    assertEquals(rs.getString("e8"), "neg");
                    assertEquals(rs.getInt("e8"), -5);
                    assertEquals(rs.getString("e16"), "nb");
                    assertEquals(rs.getInt("e16"), -20000);
                    assertTrue(rs.next());
                    assertEquals(rs.getString("e8"), "neg");
                    assertEquals(rs.getInt("e8"), -5);
                    assertEquals(rs.getString("e16"), "nb");
                    assertEquals(rs.getInt("e16"), -20000);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testIpAddressTypes() throws SQLException, UnknownHostException {
        runQuery("CREATE TABLE test_ips (order Int8, "
                + "ipv4_ip IPv4, ipv4_name IPv4, ipv6 IPv6, ipv4_as_ipv6 IPv6"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_ips");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);

        InetAddress ipv4AddressByIp = Inet4Address.getByName("90.176.75.97");
        InetAddress ipv4AddressByName = Inet4Address.getByName("www.example.com");
        InetAddress ipv6Address = Inet6Address.getByName("2001:adb8:85a3:1:2:8a2e:370:7334");
        InetAddress ipv4AsIpv6 = Inet4Address.getByName("90.176.75.97");

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_ips VALUES ( 1, ?, ?, ?, ? )")) {
                stmt.setObject(1, ipv4AddressByIp);
                stmt.setObject(2, ipv4AddressByName);
                stmt.setObject(3, ipv6Address);
                stmt.setObject(4, ipv4AsIpv6);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_ips ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject("ipv4_ip"), ipv4AddressByIp);
                    assertEquals(rs.getObject("ipv4_ip", Inet6Address.class).getHostAddress(), "0:0:0:0:0:ffff:5ab0:4b61");
                    assertEquals(rs.getString("ipv4_ip"), ipv4AddressByIp.getHostAddress());
                    assertEquals(rs.getObject("ipv4_name"), ipv4AddressByName);
                    assertEquals(rs.getObject("ipv6"), ipv6Address);
                    assertEquals(rs.getString("ipv6"), ipv6Address.getHostAddress());
                    assertEquals(rs.getObject("ipv4_as_ipv6"), ipv4AsIpv6);
                    assertEquals(rs.getObject("ipv4_as_ipv6", Inet4Address.class), ipv4AsIpv6);
                    assertEquals(rs.getBytes("ipv4_ip"), ipv4AddressByIp.getAddress());
                    assertEquals(rs.getBytes("ipv6"), ipv6Address.getAddress());

                    assertFalse(rs.next());
                }
            }
        }
    }


    @Test(groups = {"integration"})
    public void testArrayOfIpAddress() throws Exception {
        try (Connection connection = getJdbcConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT ['90.176.75.97'::IPv4] addrs1, ['2001:adb8:85a3:1:2:8a2e:370:7334'::IPv6] addrs2, ['2001:adb8:85a3:1:2:8a2e:370:7334'::IPv6, null] addrs3")) {

            InetAddress ipv4AddressByIp = Inet4Address.getByName("90.176.75.97");
            InetAddress ipv6Address = Inet6Address.getByName("2001:adb8:85a3:1:2:8a2e:370:7334");

            Assert.assertTrue(rs.next());
            {
                // IPv4
                Array addrs1 = rs.getArray(1);
                Object[] arr = (Object[]) addrs1.getArray();
                Assert.assertEquals(ipv4AddressByIp, arr[0]);

                ResultSet arrRs = addrs1.getResultSet();
                arrRs.next();
                Assert.assertEquals(ipv4AddressByIp, arrRs.getObject(2));
            }

            {
                // IPv6
                Array addrs2 = rs.getArray(2);
                Object[] arr = (Object[]) addrs2.getArray();
                Assert.assertEquals(ipv6Address, arr[0]);

                ResultSet arrRs = addrs2.getResultSet();
                arrRs.next();
                Assert.assertEquals(ipv6Address, arrRs.getObject(2));
            }

            {
                // IPv6
                Array addrs3 = rs.getArray(3);
                Assert.assertEquals(addrs3.getBaseTypeName(), "Nullable(IPv6)");
                Object[] arr = (Object[]) addrs3.getArray();
                Assert.assertEquals(ipv6Address, arr[0]);

                ResultSet arrRs = addrs3.getResultSet();
                arrRs.next();
                Assert.assertEquals(ipv6Address, arrRs.getObject(2));
                arrRs.next();
                Assert.assertNull(arrRs.getObject(2));
            }
        }
    }


    @Test(groups = { "integration" })
    public void testFloatTypes() throws SQLException {
        runQuery("CREATE TABLE test_floats (order Int8, "
                + "float32 Float32, float64 Float64"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_floats");

        // Insert minimum values
        insertData("INSERT INTO test_floats VALUES ( 1, -3.4028233E38, -1.7976931348623157E308 )");

        // Insert maximum values
        insertData("INSERT INTO test_floats VALUES ( 2, 3.4028233E38, 1.7976931348623157E308 )");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        Float float32 = rand.nextFloat();
        Double float64 = rand.nextDouble();

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_floats VALUES ( 3, ?, ? )")) {
                stmt.setFloat(1, float32);
                stmt.setDouble(2, float64);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_floats ORDER BY order")) {
                    assertTrue(rs.next());
                    assertFloat32Boundary(rs.getFloat("float32"), -3.4028233E38f, -3.402823E38f, "float32 min");
                    assertEquals(rs.getDouble("float64"), Double.valueOf(-1.7976931348623157E308));

                    assertTrue(rs.next());
                    assertFloat32Boundary(rs.getFloat("float32"), 3.4028233E38f, 3.402823E38f, "float32 max");
                    assertEquals(rs.getDouble("float64"), Double.valueOf(1.7976931348623157E308));

                    assertTrue(rs.next());
                    assertEquals(rs.getFloat("float32"), float32);
                    assertEquals(rs.getDouble("float64"), float64);

                    assertFalse(rs.next());
                }
            }
        }

        // Check the results with getObject
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_floats ORDER BY order")) {
                    assertTrue(rs.next());
                    assertFloat32Boundary(((Number) rs.getObject("float32")).floatValue(), -3.4028233E38f, -3.402823E38f,
                            "float32 min object");
                    assertEquals(rs.getObject("float64"), Double.valueOf(-1.7976931348623157E308));

                    assertTrue(rs.next());
                    assertFloat32Boundary(((Number) rs.getObject("float32")).floatValue(), 3.4028233E38f, 3.402823E38f,
                            "float32 max object");
                    assertEquals(rs.getObject("float64"), Double.valueOf(1.7976931348623157E308));

                    assertTrue(rs.next());

                    DecimalFormat df = new DecimalFormat("#.######");
                    assertEquals(df.format(rs.getObject("float32")), df.format(float32));
                    assertEquals(rs.getObject("float64"), float64);

                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testBooleanTypes() throws SQLException {
        runQuery("CREATE TABLE test_booleans (order Int8, "
                + "bool Boolean"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_booleans");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        boolean bool = rand.nextBoolean();

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_booleans VALUES ( 1, ? )")) {
                stmt.setBoolean(1, bool);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_booleans ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getBoolean("bool"), bool);

                    assertFalse(rs.next());
                }
            }
        }

        // Check the results with getObject
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_booleans ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getObject("bool"), bool);

                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testArrayTypes() throws SQLException {
        runQuery("CREATE TABLE test_arrays (order Int8, "
                + "array Array(Int8), arraystr Array(String), "
                + "arraytuple Array(Tuple(Int8, String)), "
                + "arraydate Array(Date)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_arrays");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        Integer[] array = new Integer[10];
        for (int i = 0; i < array.length; i++) {
            array[i] = rand.nextInt(256) - 128;
        }

        String[] arraystr = new String[10];
        for (int i = 0; i < arraystr.length; i++) {
            arraystr[i] = "string" + rand.nextInt(1000);
        }

        Tuple[] arraytuple = new Tuple[10];
        for (int i = 0; i < arraytuple.length; i++) {
            arraytuple[i] = new Tuple(rand.nextInt(256) - 128, "string" + rand.nextInt(1000));
        }

        Date[] arraydate = new Date[10];
        for (int i = 0; i < arraydate.length; i++) {
            arraydate[i] = Date.valueOf(LocalDate.now().plusDays(rand.nextInt(100)));
        }

        // Insert using `Connection#createArrayOf`
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_arrays VALUES ( 1, ?, ?, ?, ?)")) {
                stmt.setArray(1, conn.createArrayOf("Int8", array));
                stmt.setArray(2, conn.createArrayOf("String", arraystr));
                stmt.setArray(3, conn.createArrayOf("Tuple(Int8, String)", arraytuple));
                stmt.setArray(3, conn.createArrayOf("Tuple(Int8, String)", arraytuple));
                stmt.setArray(4, conn.createArrayOf("Date", arraydate));
                stmt.executeUpdate();
            }
        }

        // Insert using common java objects
        final String INSERT_SQL = "INSERT INTO test_arrays VALUES ( 2, ?, ?, ?, ?)";
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement(INSERT_SQL)) {
                stmt.setObject(1, array);
                stmt.setObject(2, arraystr);
                stmt.setObject(3, arraytuple);
                stmt.setObject(4, arraydate);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_arrays ORDER BY order")) {
                    assertTrue(rs.next());
                    {
                        Object[] arrayResult = (Object[]) rs.getArray("array").getArray();
                        assertEquals(arrayResult.length, array.length);
                        for (int i = 0; i < array.length; i++) {
                            assertEquals(String.valueOf(arrayResult[i]), String.valueOf(array[i]));
                        }

                        Object[] arraystrResult = (Object[]) rs.getArray("arraystr").getArray();
                        assertEquals(arraystrResult.length, arraystr.length);
                        for (int i = 0; i < arraystr.length; i++) {
                            assertEquals(arraystrResult[i], arraystr[i]);
                        }
                        Object[] arraytupleResult = (Object[]) rs.getArray("arraytuple").getArray();
                        assertEquals(arraytupleResult.length, arraytuple.length);
                        for (int i = 0; i < arraytuple.length; i++) {
                            Tuple tuple = arraytuple[i];
                            Tuple tupleResult = new Tuple(((Object[]) arraytupleResult[i]));
                            assertEquals(String.valueOf(tupleResult.getValue(0)), String.valueOf(tuple.getValue(0)));
                            assertEquals(String.valueOf(tupleResult.getValue(1)), String.valueOf(tuple.getValue(1)));
                        }

                        Object[] arraydateResult = (Object[]) rs.getArray("arraydate").getArray();
                        assertEquals(arraydateResult.length, arraydate.length);
                        for (int i = 0; i < arraydate.length; i++) {
                            assertEquals(String.valueOf(arraydateResult[i]), String.valueOf(arraydate[i]));
                        }
                    }
                    assertTrue(rs.next());
                    {
                        Object[] arrayResult = (Object[]) ((Array) rs.getObject("array")).getArray();
                        assertEquals(arrayResult.length, array.length);
                        for (int i = 0; i < array.length; i++) {
                            assertEquals(String.valueOf(arrayResult[i]), String.valueOf(array[i]));
                        }

                        Object[] arraystrResult = (Object[]) ((Array) rs.getObject("arraystr")).getArray();
                        assertEquals(arraystrResult.length, arraystr.length);
                        for (int i = 0; i < arraystr.length; i++) {
                            assertEquals(arraystrResult[i], arraystr[i]);
                        }
                        Object[] arraytupleResult = (Object[]) ((Array) rs.getObject("arraytuple")).getArray();
                        assertEquals(arraytupleResult.length, arraytuple.length);
                        for (int i = 0; i < arraytuple.length; i++) {
                            Tuple tuple = arraytuple[i];
                            Tuple tupleResult = new Tuple(((Object[]) arraytupleResult[i]));
                            assertEquals(String.valueOf(tupleResult.getValue(0)), String.valueOf(tuple.getValue(0)));
                            assertEquals(String.valueOf(tupleResult.getValue(1)), String.valueOf(tuple.getValue(1)));
                        }

                        Object[] arraydateResult = (Object[]) ((Array) rs.getObject("arraydate")).getArray();
                        assertEquals(arraydateResult.length, arraydate.length);
                        for (int i = 0; i < arraydate.length; i++) {
                            assertEquals(arraydateResult[i], arraydate[i]);
                        }
                    }
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testReadArraysOfNullableTypes() throws SQLException {
        Properties props = new Properties();
        props.put(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), "true");

        String sql = "SELECT toInt32(1) AS lead, "
                + "[toNullable(toUInt64(0)), NULL, "
                + "toNullable(toUInt64(18446744073709551615))] AS uint64_values, "
                + "[toNullable(toDateTime64('2026-01-01 13:34:56.780', 6, 'UTC')), NULL, "
                + "toNullable(toDateTime64('2025-10-20 08:32:13.678', 6, 'UTC'))] AS datetime_values, "
                + "['first', NULL, 'last']::Array(Nullable(String)) AS string_values, "
                + "toInt64(777) AS trail";

        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            assertEquals(rs.getInt("lead"), 1);

            Object[] uint64Values = (Object[]) rs.getArray("uint64_values").getArray();
            assertEquals(uint64Values, new Object[] {
                    BigInteger.ZERO, null, new BigInteger("18446744073709551615")
            });

            Object[] dateTimeValues = (Object[]) rs.getArray("datetime_values").getArray();
            assertEquals(dateTimeValues, new Object[] {
                    Timestamp.valueOf("2026-01-01 13:34:56.780"),
                    null,
                    Timestamp.valueOf("2025-10-20 08:32:13.678")
            });

            Object[] stringValues = (Object[]) rs.getArray("string_values").getArray();
            assertEquals(stringValues, new Object[] {"first", null, "last"});
            assertTrue(stringValues[0] instanceof String);
            assertTrue(stringValues[2] instanceof String);

            assertEquals(rs.getLong("trail"), 777L);
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testReadArrayOfNullableTuple() throws SQLException {
        if (isVersionMatch("(,26.1)")) {
            throw new SkipException("Nullable Tuple requires ClickHouse 26.1 or later");
        }

        Properties props = new Properties();
        if (isVersionMatch("(,26.9)")) {
            props.setProperty(
                    ClientConfigProperties.serverSetting("allow_experimental_nullable_tuple_type"), "1");
        }

        String sql = "SELECT toInt32(1) AS lead, "
                + "[CAST((1, 30, 500), 'Tuple(months Int32, days Int32, nanos Int64)'), NULL, "
                + "CAST((4, 5, 6), 'Tuple(months Int32, days Int32, nanos Int64)')] AS tuple_values, "
                + "toInt64(777) AS trail";

        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            assertTrue(rs.next());
            assertEquals(rs.getInt("lead"), 1);

            Object[] tupleValues = (Object[]) rs.getArray("tuple_values").getArray();
            assertEquals((Object[]) tupleValues[0], new Object[] {1, 30, 500L});
            assertNull(tupleValues[1]);
            assertEquals((Object[]) tupleValues[2], new Object[] {4, 5, 6L});

            assertEquals(rs.getLong("trail"), 777L);
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testNestedType() throws SQLException {
        runQuery("DROP TABLE IF EXISTS test_nested_jdbc");
        runQuery("CREATE TABLE test_nested_jdbc (order Int8, "
                + "n Nested(a Int8, b Nullable(String)), "
                + "tail Int32"
                + ") ORDER BY (order) SETTINGS flatten_nested = 0");
        waitForTableOnAllReplicas("test_nested_jdbc");

        // A null in the Nullable field exercises null propagation through every read path.
        Tuple[] nested = new Tuple[] {
                new Tuple((byte) 1, "x"),
                new Tuple((byte) 2, null),
        };
        Tuple[] empty = new Tuple[0];

        // Row 1: insert the Nested column through java.sql.Array (Connection#createArrayOf + setArray).
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_nested_jdbc VALUES (1, ?, 100)")) {
            stmt.setArray(1, conn.createArrayOf("Tuple(Int8, Nullable(String))", nested));
            stmt.executeUpdate();
        }

        // Row 2: insert the same Nested value as a plain Java array of tuples (setObject).
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_nested_jdbc VALUES (2, ?, 200)")) {
            stmt.setObject(1, nested);
            stmt.executeUpdate();
        }

        // Row 3: an empty Nested value, so the read paths cover a zero-row array.
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_nested_jdbc VALUES (3, ?, 300)")) {
            stmt.setObject(1, empty);
            stmt.executeUpdate();
        }

        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT order, n, tail FROM test_nested_jdbc ORDER BY order")) {
            // Row 1 read through getArray
            assertTrue(rs.next());
            assertEquals(rs.getByte("order"), (byte) 1);
            assertNestedEquals(rs.getArray("n"), nested);
            assertEquals(rs.getInt("tail"), 100);

            // Row 2 read through getObject
            assertTrue(rs.next());
            assertEquals(rs.getByte("order"), (byte) 2);
            assertNestedEquals((Array) rs.getObject("n"), nested);
            assertEquals(rs.getInt("tail"), 200);

            // Row 3: empty Nested -> empty array and an empty getResultSet().
            assertTrue(rs.next());
            assertEquals(rs.getByte("order"), (byte) 3);
            assertNestedEquals(rs.getArray("n"), empty);
            assertEquals(rs.getInt("tail"), 300);

            assertFalse(rs.next());
        }
    }

    private static void assertNestedEquals(Array nestedColumn, Tuple[] expected) throws SQLException {
        // getArray() yields one element per nested row, each an Object[] of the tuple field values.
        Object[] rows = (Object[]) nestedColumn.getArray();
        assertEquals(rows.length, expected.length);
        for (int i = 0; i < expected.length; i++) {
            assertTupleEquals((Object[]) rows[i], expected[i]);
        }

        // getResultSet() exposes the same rows as (INDEX, VALUE) pairs.
        try (ResultSet ars = nestedColumn.getResultSet()) {
            int seen = 0;
            while (ars.next()) {
                assertEquals(ars.getInt(1), seen + 1);
                assertTupleEquals((Object[]) ars.getObject(2), expected[seen]);
                seen++;
            }
            assertEquals(seen, expected.length);
        }
    }

    private static void assertTupleEquals(Object[] actual, Tuple expected) {
        assertEquals(String.valueOf(actual[0]), String.valueOf(expected.getValue(0)));
        assertEquals(actual[1], expected.getValue(1)); // Nullable(String): null stays null
    }

    @Test(groups = { "integration" })
    public void testArrayOfNestedType() throws SQLException {
        runQuery("DROP TABLE IF EXISTS test_array_of_nested_jdbc");
        runQuery("CREATE TABLE test_array_of_nested_jdbc (order Int8, "
                + "an Array(Nested(a Int8, b Nullable(String))), "
                + "aan Array(Array(Nested(a Int8, b Nullable(String)))), "
                + "aat Array(Array(Tuple(a Int8, b Nullable(String)))), "
                + "tail Int32"
                + ") ORDER BY (order)");
        waitForTableOnAllReplicas("test_array_of_nested_jdbc");
        runQuery("INSERT INTO test_array_of_nested_jdbc VALUES "
                + "(1, [[(1, 'x'), (2, NULL)], [], [(3, 'y')]], [[[(1, 'x'), (2, NULL)]], [], [[], [(3, 'y')]]], "
                + "[[(1, 'x'), (2, NULL)], [], [(3, 'y')]], 100), "
                + "(2, [], [], [], 200)");

        Tuple[][] an = new Tuple[][] {
                { new Tuple((byte) 1, "x"), new Tuple((byte) 2, null) },
                {},
                { new Tuple((byte) 3, "y") },
        };
        Tuple[][][] aan = new Tuple[][][] {
                { { new Tuple((byte) 1, "x"), new Tuple((byte) 2, null) } },
                {},
                { {}, { new Tuple((byte) 3, "y") } },
        };

        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT order, an, aan, aat, tail FROM test_array_of_nested_jdbc ORDER BY order")) {
            assertTrue(rs.next());
            assertEquals(rs.getByte("order"), (byte) 1);
            assertArrayOfNestedEquals(rs.getArray("an"), an);
            assertArrayOfNestedEquals((Array) rs.getObject("an"), an);
            Object[] aanValue = (Object[]) rs.getArray("aan").getArray();
            assertEquals(aanValue.length, aan.length);
            try (ResultSet ars = rs.getArray("aan").getResultSet()) {
                for (Tuple[][] expected : aan) {
                    assertTrue(ars.next());
                    assertArrayOfNestedEquals((Array) ars.getObject(2), expected);
                }
                assertFalse(ars.next());
            }
            assertArrayOfNestedEquals(rs.getArray("aat"), an);
            assertTrue(Arrays.deepEquals((Object[]) rs.getArray("an").getArray(), (Object[]) rs.getArray("aat").getArray()));
            assertTrue(Arrays.deepEquals(rs.getObject("an", Object[].class), rs.getObject("aat", Object[].class)));
            assertEquals(rs.getInt("tail"), 100);

            assertTrue(rs.next());
            assertEquals(rs.getByte("order"), (byte) 2);
            assertEquals(((Object[]) rs.getArray("an").getArray()).length, 0);
            assertEquals(((Object[]) rs.getArray("aan").getArray()).length, 0);
            assertEquals(((Object[]) rs.getArray("aat").getArray()).length, 0);
            assertEquals(rs.getInt("tail"), 200);

            assertFalse(rs.next());
        }
    }

    private static void assertArrayOfNestedEquals(Array array, Tuple[][] expected) throws SQLException {
        Object[] elements = (Object[]) array.getArray();
        assertEquals(elements.length, expected.length);
        try (ResultSet ars = array.getResultSet()) {
            for (int i = 0; i < expected.length; i++) {
                assertTrue(ars.next());
                assertEquals(((Object[]) elements[i]).length, expected[i].length);
                assertNestedEquals((Array) ars.getObject(2), expected[i]);
            }
            assertFalse(ars.next());
        }
    }

    @Test(groups = { "integration" })
    public void testStringsUsedAsBytes() throws Exception {
        runQuery("CREATE TABLE test_strings_as_bytes (order Int8, str String, fixed FixedString(10)) ORDER BY ()");
        waitForTableOnAllReplicas("test_strings_as_bytes");

        String[][] testData = {{"Hello, World!", "FixedStr"}, {"Test String 123", "ABC"}};

        try (Connection conn = getJdbcConnection();
             PreparedStatement insert = conn.prepareStatement("INSERT INTO test_strings_as_bytes VALUES (?, ?, ?)")) {
            for (int i = 0; i < testData.length; i++) {
                insert.setInt(1, i + 1);
                insert.setBytes(2, testData[i][0].getBytes("UTF-8"));
                insert.setBytes(3, testData[i][1].getBytes("UTF-8"));
                insert.executeUpdate();
            }
        }

        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT * FROM test_strings_as_bytes ORDER BY order")) {
            for (String[] expected : testData) {
                assertTrue(rs.next());
                assertEquals(new String(rs.getBytes("str"), "UTF-8"), expected[0]);
                assertEquals(new String(rs.getObject("str", byte[].class), "UTF-8"), expected[0]);
                assertEquals(new String(rs.getBytes("fixed"), "UTF-8").replace("\0", ""), expected[1]);
            }
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" }, dataProvider = "testFixedStringTextReadDP")
    public void testFixedStringTextRead(String expression, String expected, boolean binaryStringSupport)
            throws Exception {
        Properties props = new Properties();
        props.put(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), String.valueOf(binaryStringSupport));
        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT " + expression + " AS v")) {
            assertTrue(rs.next());
            assertEquals(rs.getString(1), expected);
            assertEquals(rs.getString("v"), expected);
            assertEquals(rs.getObject(1), expected);
            assertEquals(rs.getObject("v", String.class), expected);
            assertEquals(rs.getObject(1, Object.class), expected);
            assertEquals(rs.getObject("v", Map.of("FixedString", String.class)), expected);
            assertFalse(rs.wasNull());
            assertFalse(rs.next());
        }
    }

    @DataProvider(name = "testFixedStringTextReadDP")
    public Object[][] testFixedStringTextReadDP() {
        Object[][] values = {
                { "toFixedString('Dario', 10)", "Dario" },
                { "toFixedString('Dario  ', 10)", "Dario  " },
                { "toFixedString('abcd', 4)", "abcd" },
                { "toFixedString('', 4)", "" },
                { "toFixedString('a\u00e9\u20ac\ud83d\ude00', 14)", "a\u00e9\u20ac\ud83d\ude00" },
                { "toFixedString(left('Jos\u00e9', 4), 4)", "Jos" },
                { "toFixedString(left('a\u00e9', 2), 4)", "a" },
                { "toFixedString(left('a\u20ac', 2), 2)", "a" },
                { "toFixedString(left('a\u20ac', 3), 6)", "a" },
                { "toFixedString(left('a\ud83d\ude00', 2), 2)", "a" },
                { "toFixedString(left('a\ud83d\ude00', 3), 5)", "a" },
                { "toFixedString(left('a\ud83d\ude00', 4), 4)", "a" },
                { "toFixedString(left('\u00e9\u20ac\ud83d\ude00', 8), 10)", "\u00e9\u20ac" },
                { "CAST(unhex('6100620000') AS FixedString(5))", "a\0b" },
                { "CAST(unhex('61FF62') AS FixedString(4))", "a\uFFFDb" },
                { "CAST('ab' AS Nullable(FixedString(4)))", "ab" },
                { "CAST('ab' AS LowCardinality(FixedString(4)))", "ab" },
                { "CAST('ab' AS LowCardinality(Nullable(FixedString(4))))", "ab" },
                { "CAST('ab' AS SimpleAggregateFunction(any, FixedString(4)))", "ab" },
        };
        List<Object[]> rows = new ArrayList<>();
        for (Object[] value : values) {
            rows.add(new Object[] { value[0], value[1], false });
            rows.add(new Object[] { value[0], value[1], true });
        }
        return rows.toArray(new Object[0][]);
    }

    @Test(groups = { "integration" })
    public void testFixedStringTextReadKeepsOtherValues() throws Exception {
        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT toFixedString('ab', 4) AS fixed, 'ab\\0\\0' AS str, "
                     + "[toFixedString('ab', 4)] AS arr, CAST(NULL AS Nullable(FixedString(4))) AS nul")) {
            assertTrue(rs.next());
            byte[] padded = { 'a', 'b', 0, 0 };
            assertEquals(rs.getBytes("fixed"), padded);
            assertEquals(rs.getBinaryStream("fixed").readAllBytes(), padded);
            assertEquals(rs.getObject("fixed", byte[].class), padded);
            assertEquals(rs.getString("str"), "ab\0\0");
            assertEquals(rs.getObject("str"), "ab\0\0");
            assertEquals(java.lang.reflect.Array.get(rs.getArray("arr").getArray(), 0), "ab\0\0");
            assertNull(rs.getString("nul"));
            assertTrue(rs.wasNull());
            assertNull(rs.getObject("nul"));
            assertTrue(rs.wasNull());
            assertFalse(rs.next());
        }
    }

    private static byte[] readClickHouseLogo() {
        try (InputStream is = JdbcDataTypeTests.class.getResourceAsStream("/ch_logo.png")) {
            Assert.assertNotNull(is, "ch_logo.png not found in test resources");
            return is.readAllBytes();
        } catch (Exception e) {
            throw new RuntimeException("Failed to read test resource", e);
        }
    }

    private static void assertEqualsToClickHouseLogo(byte[] actual) {
        Assert.assertNotNull(actual, "Read bytes must not be null");
        assertEquals(actual.length, CH_LOGO_PNG.length, "Read byte count must match ch_logo.png size");
        assertEquals(actual, CH_LOGO_PNG, "Read bytes must match ch_logo.png content");
    }

    private static final byte[] CH_LOGO_PNG = readClickHouseLogo();

    @Test(groups = { "integration" })
    public void testBinaryStringSupportGetBytes() throws Exception {
        // ch_logo.png is real binary content that is not valid UTF-8, so it must survive a
        // round-trip through a String column byte-for-byte when binary_string_support is enabled.

        runQuery("CREATE TABLE test_binary_string_get_bytes (id Int8, str String) ORDER BY ()");
        waitForTableOnAllReplicas("test_binary_string_get_bytes");

        try (Connection conn = getJdbcConnection();
             PreparedStatement insert = conn.prepareStatement("INSERT INTO test_binary_string_get_bytes VALUES (?, ?)")) {
            insert.setInt(1, 1);
            insert.setBytes(2, CH_LOGO_PNG);
            insert.executeUpdate();
        }

        Properties props = new Properties();
        props.put(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), "true");

        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT * FROM test_binary_string_get_bytes ORDER BY id")) {
            assertTrue(rs.next());
            assertEqualsToClickHouseLogo(rs.getBytes("str"));
            assertEqualsToClickHouseLogo(rs.getBytes(2));
            assertFalse(rs.wasNull());
            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testBinaryStringSupportGetBinaryStream() throws Exception {
        runQuery("CREATE TABLE test_binary_string_stream (id Int8, str String, nullable_str Nullable(String)) ORDER BY ()");
        waitForTableOnAllReplicas("test_binary_string_stream");

        try (Connection conn = getJdbcConnection();
             PreparedStatement insert = conn.prepareStatement("INSERT INTO test_binary_string_stream VALUES (?, ?, ?)")) {
            insert.setInt(1, 1);
            insert.setBytes(2, CH_LOGO_PNG);
            insert.setNull(3, Types.VARCHAR);
            insert.executeUpdate();
        }

        Properties props = new Properties();
        props.put(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), "true");

        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT * FROM test_binary_string_stream ORDER BY id")) {
            assertTrue(rs.next());

            // by column label (delegates to the index-based implementation)
            try (InputStream stream = rs.getBinaryStream("str")) {
                Assert.assertNotNull(stream);
                assertEqualsToClickHouseLogo(stream.readAllBytes());
            }
            assertFalse(rs.wasNull());

            // by column index
            try (InputStream stream = rs.getBinaryStream(2)) {
                Assert.assertNotNull(stream);
                assertEqualsToClickHouseLogo(stream.readAllBytes());
            }
            assertFalse(rs.wasNull());

            // null value on a nullable column
            assertNull(rs.getBinaryStream("nullable_str"));
            assertTrue(rs.wasNull());
            assertNull(rs.getBytes("nullable_str"));
            assertTrue(rs.wasNull());

            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testBinaryStringSupportGetObject() throws Exception {
        // With binary_string_support enabled the read path returns an internal StringValue holder for
        // String/FixedString columns. getObject must never leak that holder: it should return a decoded
        // String for Object.class and the no-type overload, and exact raw bytes for byte[].class.
        runQuery("CREATE TABLE test_binary_string_get_object (id Int8, str String, txt String) ORDER BY ()");
        waitForTableOnAllReplicas("test_binary_string_get_object");

        String text = "Hello, ClickHouse!";
        try (Connection conn = getJdbcConnection();
             PreparedStatement insert = conn.prepareStatement("INSERT INTO test_binary_string_get_object VALUES (?, ?, ?)")) {
            insert.setInt(1, 1);
            insert.setBytes(2, CH_LOGO_PNG);
            insert.setString(3, text);
            insert.executeUpdate();
        }

        Properties props = new Properties();
        props.put(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), "true");

        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT * FROM test_binary_string_get_object ORDER BY id")) {
            assertTrue(rs.next());

            // byte[].class must return the exact bytes without lossy decoding
            Object bytesObj = rs.getObject("str", byte[].class);
            assertTrue(bytesObj instanceof byte[], "getObject(byte[].class) should return byte[], got: " + bytesObj.getClass().getName());
            assertEqualsToClickHouseLogo((byte[]) bytesObj);
            assertFalse(rs.wasNull());

            // Object.class must return a decoded String, not the internal StringValue holder
            Object textObj = rs.getObject("txt", Object.class);
            assertTrue(textObj instanceof String, "getObject(Object.class) should return String, got: " + textObj.getClass().getName());
            assertEquals(textObj, text);

            // The no-type overload must also return a String
            Object defaultObj = rs.getObject("txt");
            assertTrue(defaultObj instanceof String, "getObject() should return String, got: " + defaultObj.getClass().getName());
            assertEquals(defaultObj, text);

            assertFalse(rs.next());
        }
    }

    @Test(groups = { "integration" })
    public void testNestedArrays() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?::Array(Array(Int32)) as value")) {
                Integer[][] srcArray = new Integer[][] {
                        {1, 2, 3},
                        {4, 5, 6}
                };
                Array array = conn.createArrayOf("Int32", srcArray);
                stmt.setArray(1, array);

                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    Array arrayHolder = (Array) rs.getObject(1);
                    Object[] dbArray = (Object[]) arrayHolder.getArray();
                    for (int i = 0; i < dbArray.length; i++) {
                        Object[] nestedArray = (Object[]) dbArray[i];
                        for (int j = 0; j < nestedArray.length; j++) {
                            assertEquals((Integer) nestedArray[j], (Integer)srcArray[i][j]);
                        }
                    }
                }

                Integer[] simpleArray = new Integer[] {1, 2, 3};
                Array array1 = conn.createArrayOf("Int32", simpleArray);
                Array array2 = conn.createArrayOf("Int32", simpleArray);

                Array[] multiLevelArray = new Array[] {array1, array2};
                Array array3 = conn.createArrayOf("Int32", multiLevelArray);
                stmt.setArray(1, array3);
                try (ResultSet rs = stmt.executeQuery()) {
                    assertTrue(rs.next());
                    Array arrayHolder = (Array) rs.getObject(1);
                    Object[] dbArray = (Object[]) arrayHolder.getArray();
                    for (int i = 0; i < dbArray.length; i++) {
                        Object[] nestedArray = (Object[]) dbArray[i];
                        for (int j = 0; j < nestedArray.length; j++) {
                            assertEquals((Integer) nestedArray[j], (Integer)simpleArray[j]);
                        }
                    }
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testNestedArrayToString() throws SQLException {
        // Test 1: Simple nested array - getString on Array(Array(Int32))
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT [[1, 2, 3], [4, 5, 6]] as nested_array")) {
                    assertTrue(rs.next());
                    // This was throwing NullPointerException before the fix
                    String result = rs.getString("nested_array");
                    assertEquals(result, "[[1, 2, 3], [4, 5, 6]]");
                }
            }
        }

        // Test 2: Query similar to issue #2723 with splitByChar returning array
        // The original issue was that getString() on an array column inside a CASE/WHEN
        // would cause NPE. This test verifies that getString() works correctly on arrays.
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                String query = "SELECT " +
                        "splitByChar('_', 'field1_field2_field3') as split_result, " +
                        "CASE " +
                        "    WHEN " +
                        "         splitByChar('_', 'field1_field2_field3')[1] IN ('field1', 'field2') " +
                        "         AND match( " +
                        "             splitByChar('_', 'field1_field2_field3')[2], " +
                        "             '(field1|field2|field3)' " +
                        "         ) " +
                        "        THEN 'Matched' " +
                        "    ELSE 'NotMatched' " +
                        "END AS action_to_do";
                try (ResultSet rs = stmt.executeQuery(query)) {
                    assertTrue(rs.next());
                    // The key test is that getString() doesn't throw NPE on array column
                    String splitResult = rs.getString("split_result");
                    assertEquals(splitResult, "['field1', 'field2', 'field3']");
                    String actionResult = rs.getString("action_to_do");
                    assertEquals(actionResult, "Matched");
                }
            }
        }

        // Test 3: Deeply nested arrays - Array(Array(Array(String)))
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT [[['a', 'b'], ['c']], [['d', 'e', 'f']]] as deep_nested")) {
                    assertTrue(rs.next());
                    String result = rs.getString("deep_nested");
                    assertEquals(result, "[[['a', 'b'], ['c']], [['d', 'e', 'f']]]");
                    Array arr = rs.getArray(1);
                    assertTrue(Arrays.deepEquals((String[][][])arr.getArray(), new String[][][] {{{"a", "b"}, {"c"}}, {{ "d", "e", "f"}}}));
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testMapTypes() throws SQLException {
        runQuery("CREATE TABLE test_maps (order Int8, "
                + "map Map(String, Int8), mapstr Map(String, String)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_maps");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        int mapSize = rand.nextInt(100);
        Map<String, Integer> integerMap = new java.util.HashMap<>(mapSize);
        for (int i = 0; i < mapSize; i++) {
            integerMap.put("key" + i, rand.nextInt(256) - 128);
        }

        Map<String, String> stringMap = new java.util.HashMap<>(mapSize);
        for (int i = 0; i < mapSize; i++) {
            stringMap.put("key" + i, "string" + rand.nextInt(1000));
        }

        // Insert random (valid) values
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_maps VALUES ( 1, ?, ? )")) {
                stmt.setObject(1, integerMap);
                stmt.setObject(2, stringMap);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_maps ORDER BY order")) {
                    assertTrue(rs.next());
                    Map<Object, Object> mapResult = (Map<Object, Object>) rs.getObject("map");
                    assertEquals(mapResult.size(), mapSize);
                    for (String key: integerMap.keySet()) {
                        assertEquals(String.valueOf(mapResult.get(key)), String.valueOf(integerMap.get(key)));
                    }

                    Map<Object, Object> mapstrResult = (Map<Object, Object>) rs.getObject("mapstr");
                    assertEquals(mapstrResult.size(), mapSize);
                    for (String key: stringMap.keySet()) {
                        assertEquals(String.valueOf(mapstrResult.get(key)), String.valueOf(stringMap.get(key)));
                    }
                }
            }
        }
    }


    @Test(groups = { "integration" })
    public void testMapTypesWithArrayValues() throws SQLException {
        runQuery("DROP TABLE test_maps;");
        runQuery("CREATE TABLE test_maps (order Int8, "
                + "map Map(String, Array(Int32)), "
                + "map2 Map(String, Array(Int32))"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_maps");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        int mapSize = 3;
        Map<String, int[]> integerMap = new java.util.HashMap<>(mapSize);
        Map<String, Integer[]> integerMap2 = new java.util.HashMap<>(mapSize);
        for (int i = 0; i < mapSize; i++) {
            int[] array = new int[10];
            Integer[] array2 = new Integer[10];
            for (int j = 0; j < array.length; j++) {
                array[j] = array2[j] = rand.nextInt(1000);

            }
            integerMap.put("key" + i, array);
            integerMap2.put("key" + i, array2);
        }

        // Insert random (valid) values
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO test_maps VALUES ( 1, ?, ?)")) {
                stmt.setObject(1, integerMap);
                stmt.setObject(2, integerMap2);
                stmt.executeUpdate();
            }
        }

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_maps ORDER BY order")) {
                    assertTrue(rs.next());
                    Map<Object, Object> mapResult = (Map<Object, Object>) rs.getObject("map");
                    assertEquals(mapResult.size(), mapSize);
                    for (String key: integerMap.keySet()) {
                        Object[] arrayResult = ((List<?>) mapResult.get(key)).toArray();
                        int[] array = integerMap.get(key);
                        assertEquals(arrayResult.length, array.length);
                        for (int i = 0; i < array.length; i++) {
                            assertEquals(String.valueOf(arrayResult[i]), String.valueOf(array[i]));
                        }
                    }
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testArrayOfMaps() throws Exception {
        try (Connection connection = getJdbcConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT [map('a', 1, 'b', 2)::Map(String, Int32)] arr1")) {

            Assert.assertTrue(rs.next());
            {
                // Array(Map(String, Int32))
                Array arrMap1 = rs.getArray(1);
                Assert.assertEquals(arrMap1.getBaseTypeName(), "Map(String, Int32)");
                Object[] arr = (Object[]) arrMap1.getArray();
                @SuppressWarnings("unchecked")
                Map<String, Integer> map1 = (Map<String, Integer>) arr[0];
                Assert.assertEquals(map1.get("a"), Integer.valueOf(1));
                Assert.assertEquals(map1.get("b"), Integer.valueOf(2));

                ResultSet arrRs = arrMap1.getResultSet();
                arrRs.next();
                @SuppressWarnings("unchecked")
                Map<String, Integer> rsMap1 = (Map<String, Integer>) arrRs.getObject(2);
                Assert.assertEquals(rsMap1.get("a"), Integer.valueOf(1));
                Assert.assertEquals(rsMap1.get("b"), Integer.valueOf(2));
            }
        }
    }

    /**
     * Verifies that Array(Map(LowCardinality(String), String)) with empty maps decodes correctly.
     * Regression test for <a href="https://github.com/ClickHouse/clickhouse-java/issues/2657">#2657</a>
     */
    @Test(groups = {"integration"})
    public void testArrayOfMapsWithLowCardinalityAndEmptyMaps() throws Exception {
        runQuery("CREATE TABLE test_array_map_lc_empty ("
                + "StartedDateTime DateTime, "
                + "traits Array(Map(LowCardinality(String), String))"
                + ") ORDER BY StartedDateTime");
        waitForTableOnAllReplicas("test_array_map_lc_empty");

        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement()) {

            stmt.executeUpdate("INSERT INTO test_array_map_lc_empty (StartedDateTime, traits) VALUES ("
                    + "'2025-11-11 00:00:01', "
                    + "["
                    + "  map(), "
                    + "  map("
                    + "    'RandomKey1','Value1',"
                    + "    'RandomKey2','Value2',"
                    + "    'RandomKey3','Value3',"
                    + "    'RandomKey4','Value4',"
                    + "    'RandomKey5','Value5',"
                    + "    'RandomKey6','Value6',"
                    + "    'RandomKey7','Value7',"
                    + "    'RandomKey8','Value8'"
                    + "  ), "
                    + "  map(), map(), map(), map(), map(), map()"
                    + "]"
                    + ")");

            Map<String, String> expectedNonEmptyMap = new HashMap<>();
            expectedNonEmptyMap.put("RandomKey1", "Value1");
            expectedNonEmptyMap.put("RandomKey2", "Value2");
            expectedNonEmptyMap.put("RandomKey3", "Value3");
            expectedNonEmptyMap.put("RandomKey4", "Value4");
            expectedNonEmptyMap.put("RandomKey5", "Value5");
            expectedNonEmptyMap.put("RandomKey6", "Value6");
            expectedNonEmptyMap.put("RandomKey7", "Value7");
            expectedNonEmptyMap.put("RandomKey8", "Value8");

            // Run multiple iterations because the bug is intermittent
            for (int attempt = 0; attempt < 10; attempt++) {
                try (ResultSet rs = stmt.executeQuery("SELECT traits FROM test_array_map_lc_empty")) {
                    Assert.assertTrue(rs.next(), "Expected a row on attempt " + attempt);

                    Array traitsArray = rs.getArray(1);
                    Assert.assertEquals(traitsArray.getBaseTypeName(), "Map(LowCardinality(String), String)");

                    Object[] maps = (Object[]) traitsArray.getArray();
                    Assert.assertEquals(maps.length, 8, "Expected 8 maps in array on attempt " + attempt);

                    @SuppressWarnings("unchecked")
                    Map<String, String> firstMap = (Map<String, String>) maps[0];
                    Assert.assertTrue(firstMap.isEmpty(), "First map should be empty on attempt " + attempt);

                    @SuppressWarnings("unchecked")
                    Map<String, String> secondMap = (Map<String, String>) maps[1];
                    Assert.assertEquals(secondMap, expectedNonEmptyMap, "Second map mismatch on attempt " + attempt);

                    for (int i = 2; i < 8; i++) {
                        @SuppressWarnings("unchecked")
                        Map<String, String> emptyMap = (Map<String, String>) maps[i];
                        Assert.assertTrue(emptyMap.isEmpty(),
                                "Map at index " + i + " should be empty on attempt " + attempt);
                    }

                    Assert.assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testNullableTypesSimpleStatement() throws SQLException {
        runQuery("CREATE TABLE test_nullable (order Int8, "
                + "int8 Nullable(Int8), int16 Nullable(Int16), int32 Nullable(Int32), int64 Nullable(Int64), int128 Nullable(Int128), int256 Nullable(Int256), "
                + "uint8 Nullable(UInt8), uint16 Nullable(UInt16), uint32 Nullable(UInt32), uint64 Nullable(UInt64), uint128 Nullable(UInt128), uint256 Nullable(UInt256), "
                + "dec Nullable(Decimal(9, 2)), dec32 Nullable(Decimal32(4)), dec64 Nullable(Decimal64(8)), dec128 Nullable(Decimal128(18)), dec256 Nullable(Decimal256(18)), "
                + "date Nullable(Date), date32 Nullable(Date32), "
                + "dateTime Nullable(DateTime), dateTime32 Nullable(DateTime32), "
                + "dateTime643 Nullable(DateTime64(3)), dateTime646 Nullable(DateTime64(6)), dateTime649 Nullable(DateTime64(9)), "
                + "str Nullable(String), fixed Nullable(FixedString(6)), "
                + "enum Nullable(Enum8('a' = 6, 'b' = 7, 'c' = 8)), enum8 Nullable(Enum8('a' = 1, 'b' = 2, 'c' = 3)), enum16 Nullable(Enum16('a' = 1, 'b' = 2, 'c' = 3)), "
                + "uuid Nullable(UUID), ipv4 Nullable(IPv4), ipv6 Nullable(IPv6), "
                + "float32 Nullable(Float32), float64 Nullable(Float64), "
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_nullable");

        // Insert null values
        insertData("INSERT INTO test_nullable VALUES ( 1, "
                + "NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
                + "NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
                + "NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
                + "NULL, NULL, NULL, NULL)");

        //Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_nullable ORDER BY order")) {
                    assertTrue(rs.next());
                    for (int i = 2; i <= 34; i++) {
                        assertTrue(rs.getObject(i) == null);
                    }

                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testLowCardinalityTypeSimpleStatement() throws SQLException {
        runQuery("CREATE TABLE test_low_cardinality (order Int8, "
                + "lowcardinality LowCardinality(String)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_low_cardinality");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        String lowcardinality = "string" + rand.nextInt(1000);

        insertData(String.format("INSERT INTO test_low_cardinality VALUES ( 1, '%s' )",
                lowcardinality));

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_low_cardinality ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString("lowcardinality"), lowcardinality);
                    assertEquals(rs.getObject("lowcardinality"), lowcardinality);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSimpleAggregateFunction() throws SQLException {
        runQuery("CREATE TABLE test_aggregate (order Int8," +
                " int8 Int8," +
                " val SimpleAggregateFunction(any, Nullable(Int8))" +
                ") ORDER BY ()");
        waitForTableOnAllReplicas("test_aggregate");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        int int8 = rand.nextInt(256) - 128;

        insertData(String.format("INSERT INTO test_aggregate VALUES ( 1, %d, null )", int8));
        insertData(String.format("INSERT INTO test_aggregate VALUES ( 2, %d, null )", int8));
        insertData(String.format("INSERT INTO test_aggregate VALUES ( 3, %d, null )", int8));

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT sum(int8) FROM test_aggregate")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), int8 * 3);
                    assertEquals(rs.getObject(1), (long) (int8 * 3));
                }
                try (ResultSet rs = stmt.executeQuery("SELECT any(val) FROM test_aggregate")) {
                    assertTrue(rs.next());
                    assertNull(rs.getObject(1));
                    assertTrue(rs.wasNull());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testNestedTypeSimpleStatement() throws SQLException {
        runQuery("CREATE TABLE test_nested (order Int8, "
                + "nested Nested (int8 Int8, int16 Int16, int32 Int32, int64 Int64, int128 Int128, int256 Int256)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_nested");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        int int8 = rand.nextInt(256) - 128;
        int int16 = rand.nextInt(65536) - 32768;
        int int32 = rand.nextInt();
        long int64 = rand.nextLong();
        BigInteger int128 = new BigInteger(127, rand);
        BigInteger int256 = new BigInteger(255, rand);

        String sql = String.format("INSERT INTO test_nested VALUES ( 1, [%s], [%s], [%s], [%s], [%s], [%s])",
                int8, int16, int32, int64, int128, int256);
        log.info("SQL: {}", sql);
        insertData(sql);

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_nested ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(String.valueOf(((Object[])rs.getArray("nested.int8").getArray())[0]), String.valueOf(int8));
                    assertEquals(String.valueOf(((Object[])rs.getArray("nested.int16").getArray())[0]), String.valueOf(int16));
                    assertEquals(String.valueOf(((Object[])rs.getArray("nested.int32").getArray())[0]), String.valueOf(int32));
                    assertEquals(String.valueOf(((Object[])rs.getArray("nested.int64").getArray())[0]), String.valueOf(int64));
                    assertEquals(String.valueOf(((Object[])rs.getArray("nested.int128").getArray())[0]), String.valueOf(int128));
                    assertEquals(String.valueOf(((Object[])rs.getArray("nested.int256").getArray())[0]), String.valueOf(int256));

                    assertFalse(rs.next());
                }
            }
        }

    }

    @Test(groups = { "integration" })
    public void testNestedTypeNonFlatten() throws SQLException {
        if (earlierThan(25,1)){
            return;
        }
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("SET flatten_nested = 0");
                stmt.execute("CREATE TABLE test_nested_not_flatten (order Int8, "
                        + "nested Nested (int8 Int8, int16 Int16, int32 Int32, int64 Int64, int128 Int128, int256 Int256)"
                        + ") ORDER BY () SETTINGS flatten_nested = 0");
                waitForTableOnAllReplicas("test_nested_not_flatten");
                // Insert random (valid) values
                long seed = System.currentTimeMillis();
                Random rand = new Random(seed);
                log.info("Random seed was: {}", seed);

                int int8 = rand.nextInt(256) - 128;
                int int16 = rand.nextInt(65536) - 32768;
                int int32 = rand.nextInt();
                long int64 = rand.nextLong();
                BigInteger int128 = new BigInteger(127, rand);
                BigInteger int256 = new BigInteger(255, rand);


                String nsql = String.format("INSERT INTO test_nested_not_flatten VALUES ( 1, [(%s,%s,%s,%s,%s,%s)])",
                        int8, int16, int32, int64, int128, int256);
                log.info("SQL: {}", nsql);
                stmt.executeUpdate(nsql);

                // Check the results

                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_nested_not_flatten ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals((Object[])((Object[])((java.sql.Array) rs.getObject("nested")).getArray())[0],
                            new Object[] {(byte) int8, (short) int16, int32, int64, int128, int256});

                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testTupleType() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement stmt = conn.prepareStatement("SELECT ?::Tuple(String, Int32, Date)")) {
                Object[] arr = new Object[]{"test", 123, LocalDate.parse("2026-03-02")};
                Struct tuple = conn.createStruct("Tuple(String, Int32, Date)", arr);
                Array tupleArr = conn.createArrayOf("Array(Tuple(String, Int32, Date))", arr);
                stmt.setObject(1, tuple);
                try (ResultSet rs = stmt.executeQuery()) {
                    rs.next();
                    Array dbTuple = rs.getArray(1);
                    Assert.assertEquals(dbTuple, tupleArr);
                    Object tupleObjArr = rs.getObject(1);
                    Assert.assertEquals(tupleObjArr, arr);
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testTupleTypeSimpleStatement() throws SQLException {
        runQuery("CREATE TABLE test_tuple (order Int8, "
                + "tuple Tuple(int8 Int8, int16 Int16, int32 Int32, int64 Int64, int128 Int128, int256 Int256)"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_tuple");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        int int8 = rand.nextInt(256) - 128;
        int int16 = rand.nextInt(65536) - 32768;
        int int32 = rand.nextInt();
        long int64 = rand.nextLong();
        BigInteger int128 = new BigInteger(127, rand);
        BigInteger int256 = new BigInteger(255, rand);

        String sql = String.format("INSERT INTO test_tuple VALUES ( 1, (%s, %s, %s, %s, %s, %s))",
                int8, int16, int32, int64, int128, int256);
        insertData(sql);

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_tuple ORDER BY order")) {
                    assertTrue(rs.next());
                    Object[] tuple = (Object[]) rs.getObject(2);
                    assertEquals(String.valueOf(tuple[0]), String.valueOf(int8));
                    assertEquals(String.valueOf(tuple[1]), String.valueOf(int16));
                    assertEquals(String.valueOf(tuple[2]), String.valueOf(int32));
                    assertEquals(String.valueOf(tuple[3]), String.valueOf(int64));
                    assertEquals(String.valueOf(tuple[4]), String.valueOf(int128));
                    assertEquals(String.valueOf(tuple[5]), String.valueOf(int256));
                    assertFalse(rs.next());
                }
            }
        }
    }



    @Test(groups = { "integration" })
    public void testJSONWritingAsString() throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check("(,24.8]")) {
            return; // JSON was introduced in 24.10
        }

        Properties createProperties = new Properties();
        createProperties.put(ClientConfigProperties.serverSetting("allow_experimental_json_type"), "1");
        runQuery("CREATE TABLE test_json (order Int8, "
                + "json JSON"
                + ") ORDER BY ()", createProperties);
        waitForTableOnAllReplicas("test_json");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        double key1 =  rand.nextDouble();
        int key2 =  rand.nextInt();
        final String json = "{\"key1\": \"" + key1 + "\", \"key2\": " + key2 + ", \"key3\": [1000, \"value3\", 400000]}";
        final String serverJson = "{\"key1\":\"" + key1 + "\",\"key2\":\"" + key2 + "\",\"key3\":[\"1000\",\"value3\",\"400000\"]}";
        insertData(String.format("INSERT INTO test_json VALUES ( 1, '%s' )", json));

        // Check the results
        Properties props = new Properties();
        props.setProperty(
                ClientConfigProperties.serverSetting(ServerSettings.OUTPUT_FORMAT_BINARY_WRITE_JSON_AS_STRING),
                "1");
        props.setProperty(ClientConfigProperties.serverSetting("output_format_json_quote_64bit_integers"), "1");
        try (Connection conn = getJdbcConnection(props)) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_json ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString("json"), serverJson);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testReadingJSONBinary() throws SQLException {
        if (ClickHouseVersion.of(getServerVersion()).check("(,24.8]")) {
            return; // JSON was introduced in 24.10
        }

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.serverSetting("allow_experimental_json_type"), "1");
        try (Connection conn = getJdbcConnection(properties);
             Statement stmt = conn.createStatement()) {

            final String json = "{\"count\": 1000, \"event\": { \"name\": \"start\", \"value\": 0.10} }";
            String sql = String.format("SELECT %1$s::JSON(), %1$s::JSON(count Int16)", SQLUtils.enquoteLiteral(json));
            try (ResultSet rs = stmt.executeQuery(sql)) {
                rs.next();

                Map<String, Object> val1 = (Map<String, Object>) rs.getObject(1);
                assertEquals(val1.get("count"), 1000L);
                Map<String, Object> val2 = (Map<String, Object>) rs.getObject(2);
                assertEquals(val2.get("count"), (short)1000);
            }
        }
    }


        @Test(groups = { "integration" }, enabled = false)
    public void testGeometricTypesSimpleStatement() throws SQLException {
        // TODO: add LineString and MultiLineString support
        runQuery("CREATE TABLE test_geometric (order Int8, "
                + "point Point, ring Ring, linestring LineString, multilinestring MultiLineString, polygon Polygon, multipolygon MultiPolygon"
                + ") ORDER BY ()");
        waitForTableOnAllReplicas("test_geometric");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        String point = "(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")";
        String ring = "[(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + "),(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + "),(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")]";
        String linestring = "[(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + "),(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + "),(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")]";
        String multilinestring = "[[(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + "),(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")],[(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + "),(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")]]";
        String polygon = "[[(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")],[(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + "),(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")]]";
        String multipolygon = "[[[(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")],[(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + "),(" + rand.nextInt(1000) + "," + rand.nextInt(1000) + ")]]]";

        insertData(String.format("INSERT INTO test_geometric VALUES ( 1, %s, %s, %s, %s, %s, %s )",
                point, ring, linestring, multilinestring, polygon, multipolygon));

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_geometric ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString("point"), point);
                    assertEquals(rs.getString("linestring"), linestring);
                    assertEquals(rs.getString("polygon"), polygon);
                    assertEquals(rs.getString("multilinestring"), multilinestring);
                    assertEquals(rs.getString("multipolygon"), multipolygon);
                    assertEquals(rs.getString("ring"), ring);

                    assertFalse(rs.next());
                }
            }
        }
    }


    @Test(groups = { "integration" })
    public void testDynamicTypesSimpleStatement() throws SQLException {
        if (earlierThan(24, 8)) {
            return;
        }

        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_dynamic_type"), "1");
        runQuery("CREATE TABLE test_dynamic (order Int8, "
                + "dynamic Dynamic"
                + ") ORDER BY ()",
                properties);
        waitForTableOnAllReplicas("test_dynamic");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        String dynamic = "string" + rand.nextInt(1000);
        int dynamic2 = rand.nextInt(256) - 128;
        double dynamic3 = rand.nextDouble();

        String sql = String.format("INSERT INTO test_dynamic VALUES ( 1, '%s' )", dynamic);
        insertData(sql);

        sql = String.format("INSERT INTO test_dynamic VALUES ( 2, %d )", dynamic2);
        insertData(sql);

        sql = String.format("INSERT INTO test_dynamic VALUES ( 3, %s )", dynamic3);
        insertData(sql);

        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_dynamic ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString("dynamic"), dynamic);

                    assertTrue(rs.next());
                    assertEquals(rs.getInt("dynamic"), dynamic2);

                    assertTrue(rs.next());
                    assertEquals(rs.getDouble("dynamic"), dynamic3);

                    assertFalse(rs.next());
                }
            }
        }
    }


    @Test(groups = { "integration" })
    public void testTypeConversions() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT 1, 'true', '1.0', " +
                        "toDate('2024-12-01'), toDateTime('2024-12-01 12:34:56'), toDateTime64('2024-12-01 12:34:56.789', 3), toDateTime64('2024-12-01 12:34:56.789789', 6), toDateTime64('2024-12-01 12:34:56.789789789', 9)")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt(1), 1);
                    assertEquals(String.valueOf(rs.getObject(1)), "1");
                    assertEquals(rs.getObject(1, Integer.class), 1);
                    assertEquals(rs.getObject(1, Long.class), 1L);
                    assertEquals(String.valueOf(rs.getObject(1, new HashMap<String, Class<?>>(){{put(JDBCType.INTEGER.getName(), Integer.class);}})), "1");

                    assertTrue(rs.getBoolean(2));
                    assertEquals(String.valueOf(rs.getObject(2)), "true");
                    assertEquals(rs.getObject(2, Boolean.class), true);
                    assertEquals(String.valueOf(rs.getObject(2, new HashMap<String, Class<?>>(){{put(JDBCType.BOOLEAN.getName(), Boolean.class);}})), "true");

                    assertEquals(rs.getFloat(3), 1.0f);
                    assertEquals(String.valueOf(rs.getObject(3)), "1.0");
                    assertEquals(rs.getObject(3, Float.class), 1.0f);
                    assertEquals(rs.getObject(3, Double.class), 1.0);
                    assertEquals(String.valueOf(rs.getObject(3, new HashMap<String, Class<?>>(){{put(JDBCType.FLOAT.getName(), Float.class);}})), "1.0");

                    assertEquals(rs.getDate(4), Date.valueOf("2024-12-01"));
                    assertTrue(rs.getObject(4) instanceof Date);
                    assertEquals(rs.getObject(4), Date.valueOf("2024-12-01"));
                    assertEquals(rs.getString(4), "2024-12-01");//Underlying object is ZonedDateTime
                    assertEquals(rs.getObject(4, LocalDate.class), LocalDate.of(2024, 12, 1));
                    assertThrows(SQLException.class, () -> rs.getObject(4, ZonedDateTime.class)); // Date cannot be presented as time
                    assertEquals(String.valueOf(rs.getObject(4, new HashMap<String, Class<?>>(){{put(JDBCType.DATE.getName(), LocalDate.class);}})), "2024-12-01");

                    assertEquals(rs.getTimestamp(5).toString(), "2024-12-01 12:34:56.0");
                    assertTrue(rs.getObject(5) instanceof Timestamp);
                    assertEquals(rs.getObject(5), Timestamp.valueOf("2024-12-01 12:34:56"));
                    assertEquals(rs.getString(5), "2024-12-01 12:34:56");
                    assertEquals(rs.getObject(5, LocalDateTime.class), LocalDateTime.of(2024, 12, 1, 12, 34, 56));
                    assertEquals(rs.getObject(5, ZonedDateTime.class), ZonedDateTime.of(2024, 12, 1, 12, 34, 56, 0, ZoneId.of("UTC")));
                    assertEquals(String.valueOf(rs.getObject(5, new HashMap<String, Class<?>>(){{put(JDBCType.TIMESTAMP.getName(), LocalDateTime.class);}})), "2024-12-01T12:34:56");

                    assertEquals(rs.getTimestamp(6).toString(), "2024-12-01 12:34:56.789");
                    assertTrue(rs.getObject(6) instanceof Timestamp);
                    assertEquals(rs.getObject(6), Timestamp.valueOf("2024-12-01 12:34:56.789"));
                    assertEquals(rs.getString(6), "2024-12-01 12:34:56.789");
                    assertEquals(rs.getObject(6, LocalDateTime.class), LocalDateTime.of(2024, 12, 1, 12, 34, 56, 789000000));
                    assertEquals(String.valueOf(rs.getObject(6, new HashMap<String, Class<?>>(){{put(JDBCType.TIMESTAMP.getName(), LocalDateTime.class);}})), "2024-12-01T12:34:56.789");

                    assertEquals(rs.getTimestamp(7).toString(), "2024-12-01 12:34:56.789789");
                    assertTrue(rs.getObject(7) instanceof Timestamp);
                    assertEquals(rs.getObject(7), Timestamp.valueOf("2024-12-01 12:34:56.789789"));
                    assertEquals(rs.getString(7), "2024-12-01 12:34:56.789789");
                    assertEquals(rs.getObject(7, LocalDateTime.class), LocalDateTime.of(2024, 12, 1, 12, 34, 56, 789789000));
                    assertEquals(String.valueOf(rs.getObject(7, new HashMap<String, Class<?>>(){{put(JDBCType.TIMESTAMP.getName(), OffsetDateTime.class);}})), "2024-12-01T12:34:56.789789Z");

                    assertEquals(rs.getTimestamp(8).toString(), "2024-12-01 12:34:56.789789789");
                    assertTrue(rs.getObject(8) instanceof Timestamp);
                    assertEquals(rs.getObject(8), Timestamp.valueOf("2024-12-01 12:34:56.789789789"));
                    assertEquals(rs.getString(8), "2024-12-01 12:34:56.789789789");
                    assertEquals(rs.getObject(8, LocalDateTime.class), LocalDateTime.of(2024, 12, 1, 12, 34, 56, 789789789));
                    assertEquals(String.valueOf(rs.getObject(8, new HashMap<String, Class<?>>(){{put(JDBCType.TIMESTAMP.getName(), ZonedDateTime.class);}})), "2024-12-01T12:34:56.789789789Z[UTC]");
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testVariantTypesSimpleStatement() throws SQLException {
        if (earlierThan(24, 8)) {
            return;
        }

        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_variant_type"), "1");
        runQuery("CREATE TABLE test_variant (order Int8, "
                        + "v Variant(String, Int32)"
                        + ") ORDER BY ()",
                properties);
        waitForTableOnAllReplicas("test_variant");

        // Insert random (valid) values
        long seed = System.currentTimeMillis();
        Random rand = new Random(seed);
        log.info("Random seed was: {}", seed);

        String variant1 = "string" + rand.nextInt(1000);
        int variant2 = rand.nextInt(256) - 128;

        String sql = String.format("INSERT INTO test_variant VALUES ( 1, '%s' )", variant1);
        insertData(sql);

        sql = String.format("INSERT INTO test_variant VALUES ( 2, %d )", variant2);
        insertData(sql);


        // Check the results
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_variant ORDER BY order")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString("v"), variant1);
                    assertTrue(rs.getObject("v") instanceof String);

                    assertTrue(rs.next());
                    assertEquals(rs.getInt("v"), variant2);
                    assertTrue(rs.getObject("v") instanceof Number);

                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoPoint1() throws Exception {
        final Double[][] spatialArrayData = new Double[][] {
                {4.837388, 52.38795},
                {4.951513, 52.354582},
                {4.961987, 52.371763},
                {4.870017, 52.334932},
                {4.89813, 52.357238},
                {4.852437, 52.370315},
                {4.901712, 52.369567},
                {4.874112, 52.339823},
                {4.856942, 52.339122},
                {4.870253, 52.360353},
        };

        StringBuilder sql = new StringBuilder();
        sql.append("SELECT \n");
        sql.append("\tcast(arrayJoin([");
        for (int i = 0; i < spatialArrayData.length; i++) {
            sql.append("(" + spatialArrayData[i][0] + ", " + spatialArrayData[i][1] + ")").append(',');
        }
        sql.setLength(sql.length() - 1);
        sql.append("])");
        sql.append("as Point) as Point");


        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery(sql.toString())) {

                ResultSetMetaData metaData = rs.getMetaData();
                assertEquals(metaData.getColumnCount(), 1);
                assertEquals(metaData.getColumnTypeName(1), ClickHouseDataType.Point.name());
                assertEquals(metaData.getColumnType(1), Types.ARRAY);

                int rowCount = 0;
                while (rs.next()) {
                    Object asObject = rs.getObject(1);
                    assertTrue(asObject instanceof double[]);
                    Array asArray = rs.getArray(1);
                    assertEquals(asArray.getArray(), spatialArrayData[rowCount]);
                    assertEquals(asObject, asArray.getArray());
                    rowCount++;
                }
                assertTrue(rowCount > 0);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoPoint() throws Exception {
        final double[] row = new double[] {
            10.123456789,
            11.123456789
        };

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            String table = "test_geo_point";
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table + " (geom Point) ORDER BY ()");
            waitForTableOnAllReplicas(table);

            try (PreparedStatement pstmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?)")) {
                Double[] rowObj = Arrays.stream(row).boxed().toArray(Double[]::new);
                pstmt.setObject(1, conn.createStruct("Tuple(Float64, Float64)", rowObj));
                pstmt.executeUpdate();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int geomColumn = 1;
                ResultSetMetaData rsMd = rs.getMetaData();
                assertEquals(rsMd.getColumnTypeName(geomColumn), ClickHouseDataType.Point.name());
                assertEquals(rsMd.getColumnType(geomColumn), Types.ARRAY);

                rs.next();
                assertTrue(rs.isLast());
                Object asObject = rs.getObject(geomColumn);
                assertTrue(asObject instanceof double[]);
                Array asArray = rs.getArray(geomColumn);
                assertEquals(asArray.getArray(),  row);
                assertEquals(asArray.getBaseTypeName(), ClickHouseDataType.Point.name());
                assertEquals(asArray.getBaseType(), Types.ARRAY);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoRing() throws Exception {
        final Double[][] row = new Double[][] {
                {10.123456789, 11.123456789},
                {12.123456789, 13.123456789},
                {14.123456789, 15.123456789},
                {10.123456789, 11.123456789},
        };

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            final String table = "test_geo_ring";
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table + " (geom Ring) ORDER BY ()");
            waitForTableOnAllReplicas(table);

            try (PreparedStatement pstmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?)")) {
                pstmt.setObject(1, conn.createArrayOf("Array(Point)", row));
                pstmt.executeUpdate();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int geomColumn = 1;
                ResultSetMetaData rsMd = rs.getMetaData();
                assertEquals(rsMd.getColumnTypeName(geomColumn), ClickHouseDataType.Ring.name());
                assertEquals(rsMd.getColumnType(geomColumn), Types.ARRAY);

                rs.next();
                assertTrue(rs.isLast());
                Object asObject = rs.getObject(geomColumn);
                assertTrue(asObject instanceof double[][]);
                Array asArray = rs.getArray(geomColumn);
                assertEquals(asArray.getArray(),  row);
                assertEquals(asArray.getBaseTypeName(), ClickHouseDataType.Ring.name());
                assertEquals(asArray.getBaseType(), Types.ARRAY);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoLineString() throws Exception {
        final Double[][] row = new Double[][] {
                {10.123456789, 11.123456789},
                {12.123456789, 13.123456789},
                {14.123456789, 15.123456789},
                {10.123456789, 11.123456789},
        };

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            final String table = "test_geo_line_string";
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table +" (geom LineString) ORDER BY ()");
            waitForTableOnAllReplicas(table);

            try (PreparedStatement pstmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?)")) {
                pstmt.setObject(1, conn.createArrayOf("Array(Point)", row));
                pstmt.executeUpdate();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int geomColumn = 1;
                ResultSetMetaData rsMd = rs.getMetaData();
                assertEquals(rsMd.getColumnTypeName(geomColumn), ClickHouseDataType.LineString.name());
                assertEquals(rsMd.getColumnType(geomColumn), Types.ARRAY);

                rs.next();
                assertTrue(rs.isLast());
                Object asObject = rs.getObject(geomColumn);
                assertTrue(asObject instanceof double[][]);
                Array asArray = rs.getArray(geomColumn);
                assertEquals(asArray.getArray(),  row);
                assertEquals(asArray.getBaseTypeName(), ClickHouseDataType.LineString.name());
                assertEquals(asArray.getBaseType(), Types.ARRAY);
            }
        }
    }

    private static final String MULTI_POINT_UNSUPPORTED_VERSIONS = "(,26.7]";

    @Test(groups = { "integration" })
    public void testGeoMultiPoint() throws Exception {
        if (ClickHouseVersion.of(getServerVersion()).check(MULTI_POINT_UNSUPPORTED_VERSIONS)) {
            return;
        }

        final Double[][] row = new Double[][] {
                {10.123456789, 11.123456789},
                {12.123456789, 13.123456789},
                {14.123456789, 15.123456789},
        };

        final double[][] expected = new double[][] {
                {10.123456789, 11.123456789},
                {12.123456789, 13.123456789},
                {14.123456789, 15.123456789},
        };

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            final String table = "test_geo_multi_point";
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table
                    + " (rowId Int32, geom MultiPoint, marker Float64) ORDER BY rowId");
            waitForTableOnAllReplicas(table);

            try (PreparedStatement pstmt =
                         conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                pstmt.setInt(1, 1);
                pstmt.setObject(2, conn.createArrayOf("Array(Point)", row));
                pstmt.setDouble(3, 42D);
                pstmt.executeUpdate();
            }
            stmt.executeUpdate("INSERT INTO " + table
                    + " VALUES (2, readWKTMultiPoint('MULTIPOINT(10.123456789 11.123456789, "
                    + "12.123456789 13.123456789, 14.123456789 15.123456789)'), 42)");

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table + " ORDER BY rowId")) {
                int geomColumn = 2;
                ResultSetMetaData rsMd = rs.getMetaData();
                assertEquals(rsMd.getColumnTypeName(geomColumn), ClickHouseDataType.MultiPoint.name());
                assertEquals(rsMd.getColumnType(geomColumn), Types.ARRAY);
                assertEquals(rsMd.getColumnClassName(geomColumn), Array.class.getName());

                int rows = 0;
                while (rs.next()) {
                    rows++;
                    assertEquals(rs.getInt(1), rows);
                    Object asObject = rs.getObject(geomColumn);
                    assertTrue(asObject instanceof double[][]);
                    assertTrue(Arrays.deepEquals((double[][]) asObject, expected));
                    Array asArray = rs.getArray(geomColumn);
                    assertEquals(asArray.getArray(), row);
                    assertEquals(asArray.getBaseTypeName(), ClickHouseDataType.MultiPoint.name());
                    assertEquals(asArray.getBaseType(), Types.ARRAY);
                    assertEquals(rs.getDouble(3), 42D);
                }
                assertEquals(rows, 2);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoMultiLineString() throws Exception {
        final Double[][][] row = new Double[][][] {
                { // LineString 1
                        {10.123456789, 11.123456789},
                        {12.123456789, 13.123456789},
                        {14.123456789, 15.123456789},
                        {10.123456789, 11.123456789},
                },
                {
                        {16.123456789, 17.123456789},
                        {18.123456789, 19.123456789},
                        {20.123456789, 21.123456789},
                        {16.123456789, 17.123456789},
                }
        };

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            final String table = "test_geo_multi_line_string";
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table +" (geom MultiLineString) ORDER BY ()");
            waitForTableOnAllReplicas(table);

            try (PreparedStatement pstmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?)")) {
                pstmt.setObject(1, conn.createArrayOf("Array(Array(Point))", row));
                pstmt.executeUpdate();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int geomColumn = 1;
                ResultSetMetaData rsMd = rs.getMetaData();
                assertEquals(rsMd.getColumnTypeName(geomColumn), ClickHouseDataType.MultiLineString.name());
                assertEquals(rsMd.getColumnType(geomColumn), Types.ARRAY);

                rs.next();
                assertTrue(rs.isLast());
                Object asObject = rs.getObject(geomColumn);
                assertTrue(asObject instanceof double[][][]);
                Array asArray = rs.getArray(geomColumn);
                assertEquals(asArray.getArray(),  row);
                assertEquals(asArray.getBaseTypeName(), ClickHouseDataType.MultiLineString.name());
                assertEquals(asArray.getBaseType(), Types.ARRAY);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoPolygon() throws Exception {
        final Double[][][] row = new Double[][][] {
                { // Ring 1
                        {10.123456789, 11.123456789},
                        {12.123456789, 13.123456789},
                        {14.123456789, 15.123456789},
                        {10.123456789, 11.123456789},
                },
                { // Ring 2
                        {16.123456789, 17.123456789},
                        {18.123456789, 19.123456789},
                        {20.123456789, 21.123456789},
                        {16.123456789, 17.123456789},
                }
        };

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            final String table = "test_geo_polygon";
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table +" (geom Polygon) ORDER BY ()");
            waitForTableOnAllReplicas(table);

            try (PreparedStatement pstmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?)")) {
                pstmt.setObject(1, conn.createArrayOf("Array(Array(Point))", row));
                pstmt.executeUpdate();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int geomColumn = 1;
                ResultSetMetaData rsMd = rs.getMetaData();
                assertEquals(rsMd.getColumnTypeName(geomColumn), ClickHouseDataType.Polygon.name());
                assertEquals(rsMd.getColumnType(geomColumn), Types.ARRAY);

                rs.next();
                assertTrue(rs.isLast());
                Object asObject = rs.getObject(geomColumn);
                assertTrue(asObject instanceof double[][][]);
                Array asArray = rs.getArray(geomColumn);
                assertEquals(asArray.getArray(),  row);
                assertEquals(asArray.getBaseTypeName(), ClickHouseDataType.Polygon.name());
                assertEquals(asArray.getBaseType(), Types.ARRAY);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoMultiPolygon() throws Exception {
        final Double[][][][] row = new Double[][][][] {
                { // Polygon 1
                    { // Ring 1
                            {10.123456789, 11.123456789},
                            {12.123456789, 13.123456789},
                            {14.123456789, 15.123456789},
                            {10.123456789, 11.123456789},
                    },
                    { // Ring 2
                            {16.123456789, 17.123456789},
                            {18.123456789, 19.123456789},
                            {20.123456789, 21.123456789},
                            {16.123456789, 17.123456789},
                    }
                },
                { // Polygon 2
                        { // Ring 1
                                {-10.123456789, -11.123456789},
                                {-12.123456789, -13.123456789},
                                {-14.123456789, -15.123456789},
                                {-10.123456789, -11.123456789},
                        },
                        { // Ring 2
                                {-16.123456789, -17.123456789},
                                {-18.123456789, -19.123456789},
                                {-20.123456789, -21.123456789},
                                {-16.123456789, -17.123456789},
                        }
                }
        };

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            final String table = "test_geo_muti_polygon";
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table +" (geom MultiPolygon) ORDER BY ()");
            waitForTableOnAllReplicas(table);

            try (PreparedStatement pstmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?)")) {
                pstmt.setObject(1, conn.createArrayOf("Array(Array(Array(Point)))", row));
                pstmt.executeUpdate();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table)) {
                int geomColumn = 1;
                ResultSetMetaData rsMd = rs.getMetaData();
                assertEquals(rsMd.getColumnTypeName(geomColumn), ClickHouseDataType.MultiPolygon.name());
                assertEquals(rsMd.getColumnType(geomColumn), Types.ARRAY);

                rs.next();
                assertTrue(rs.isLast());
                Object asObject = rs.getObject(geomColumn);
                assertTrue(asObject instanceof double[][][][]);
                Array asArray = rs.getArray(geomColumn);
                assertEquals(asArray.getArray(),  row);
                assertEquals(asArray.getBaseTypeName(), ClickHouseDataType.MultiPolygon.name());
                assertEquals(asArray.getBaseType(), Types.ARRAY);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoGeometry() throws Exception {
        if (earlierThan(25, 11)) {
            return;
        }

        final Object[] expectedValues = new Object[] {
                new double[] {1D, 2D},
                new double[][] {{1D, 2D}, {3D, 4D}, {1D, 2D}},
                new double[][][] {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                new double[][][][] {
                        {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                        {{{5D, 6D}, {7D, 8D}, {5D, 6D}}}
                }
        };
        final String table = "test_geo_geometry";
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.serverSetting("allow_suspicious_variant_types"), "1");

        try (Connection conn = getJdbcConnection(properties); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table + " (rowId Int32, geom Geometry) ORDER BY ()");
            waitForTableOnAllReplicas(table);
            stmt.executeUpdate("INSERT INTO " + table + " VALUES "
                    + "(0, (1, 2)), "
                    + "(1, [(1, 2), (3, 4), (1, 2)]), "
                    + "(2, [[(1, 2), (3, 4), (1, 2)]]), "
                    + "(3, [[[(1, 2), (3, 4), (1, 2)]], [[(5, 6), (7, 8), (5, 6)]]])");

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table + " ORDER BY rowId")) {
                final int geomColumn = 2;
                ResultSetMetaData rsMd = rs.getMetaData();
                assertEquals(rsMd.getColumnTypeName(geomColumn), ClickHouseDataType.Geometry.name());
                assertEquals(rsMd.getColumnType(geomColumn), Types.ARRAY);

                int rowId = 0;
                while (rs.next()) {
                    assertEquals(rs.getInt("rowId"), rowId);
                    assertFalse(rs.getString("geom").isEmpty());

                    Object asObject = rs.getObject(geomColumn);
                    assertGeometryValue(asObject, expectedValues[rowId]);

                    Array asArray = rs.getArray(geomColumn);
                    assertGeometryValue(asArray.getArray(), expectedValues[rowId]);
                    assertEquals(asArray.getBaseTypeName(), ClickHouseDataType.Geometry.name());
                    assertEquals(asArray.getBaseType(), Types.ARRAY);
                    rowId++;
                }

                assertEquals(rowId, expectedValues.length);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testGeoGeometryPreparedStatement() throws Exception {
        if (earlierThan(25, 11)) {
            return;
        }

        final Object[] expectedValues = new Object[] {
                new double[] {1D, 2D},
                new double[][] {{1D, 2D}, {3D, 4D}, {1D, 2D}},
                new double[][][] {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                new double[][][][] {
                        {{{1D, 2D}, {3D, 4D}, {1D, 2D}}},
                        {{{5D, 6D}, {7D, 8D}, {5D, 6D}}}
                }
        };
        final String table = "test_geo_geometry_ps";
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.serverSetting("allow_suspicious_variant_types"), "1");

        try (Connection conn = getJdbcConnection(properties); Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("DROP TABLE IF EXISTS " + table);
            stmt.executeUpdate("CREATE TABLE " + table + " (rowId Int32, geom Geometry) ORDER BY ()");
            waitForTableOnAllReplicas(table);

            try (PreparedStatement pstmt = conn.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
                for (int i = 0; i < expectedValues.length; i++) {
                    pstmt.setInt(1, i);
                    pstmt.setObject(2, createGeometryParameter(conn, expectedValues[i]));
                    pstmt.addBatch();
                }
                assertEquals(pstmt.executeBatch().length, expectedValues.length);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + table + " ORDER BY rowId")) {
                int rowId = 0;
                while (rs.next()) {
                    assertEquals(rs.getInt("rowId"), rowId);
                    assertFalse(rs.getString("geom").isEmpty());
                    assertGeometryValue(rs.getObject("geom"), expectedValues[rowId]);
                    assertGeometryValue(rs.getArray("geom").getArray(), expectedValues[rowId]);
                    rowId++;
                }

                assertEquals(rowId, expectedValues.length);
            }
        }
    }

    private static Object createGeometryParameter(Connection conn, Object value) throws SQLException {
        if (value instanceof double[]) {
            return conn.createStruct("Tuple(Float32, Float32)", Arrays.stream((double[]) value).boxed().toArray(Double[]::new));
        } else if (value instanceof double[][]) {
            return conn.createArrayOf("Array(Point)", box2d((double[][]) value));
        } else if (value instanceof double[][][]) {
            return conn.createArrayOf("Array(Array(Point))", box3d((double[][][]) value));
        } else if (value instanceof double[][][][]) {
            return conn.createArrayOf("Array(Array(Array(Point)))", box4d((double[][][][]) value));
        }

        throw new SQLException("Unsupported geometry parameter type: " + value.getClass());
    }

    private static Double[][] box2d(double[][] value) {
        Double[][] result = new Double[value.length][];
        for (int i = 0; i < value.length; i++) {
            result[i] = Arrays.stream(value[i]).boxed().toArray(Double[]::new);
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

    private static void assertGeometryValue(Object actual, Object expected) {
        Assert.assertNotNull(actual);
        Assert.assertTrue(actual.getClass().isArray(), "Geometry value should be returned as an array");
        assertGeometryArrayEquals(actual, expected);
    }

    private static void assertGeometryArrayEquals(Object actual, Object expected) {
        int actualLength = java.lang.reflect.Array.getLength(actual);
        int expectedLength = java.lang.reflect.Array.getLength(expected);
        assertEquals(actualLength, expectedLength);

        for (int i = 0; i < expectedLength; i++) {
            Object actualItem = java.lang.reflect.Array.get(actual, i);
            Object expectedItem = java.lang.reflect.Array.get(expected, i);

            if (expectedItem != null && expectedItem.getClass().isArray()) {
                Assert.assertNotNull(actualItem);
                Assert.assertTrue(actualItem.getClass().isArray(),
                        "Expected nested array but found: " + actualItem.getClass());
                assertGeometryArrayEquals(actualItem, expectedItem);
            } else {
                assertEquals(((Number) actualItem).doubleValue(), ((Number) expectedItem).doubleValue());
            }
        }
    }

    private static final HashMap<String, Object> EMPTY_JSON = new HashMap<>();

    @Test(groups = { "integration" }, dataProvider = "testJSONReadDP")
    public void testJSONRead(String json, Object expected) throws Exception {
        if (ClickHouseVersion.of(getServerVersion()).check("(,24.8]")) {
            return; // JSON was introduced in 24.10
        }
        Properties createProperties = new Properties();
        createProperties.put(ClientConfigProperties.serverSetting("allow_experimental_json_type"), "1");
        runQuery("DROP TABLE IF EXISTS test_jdbc_json_read");
        runQuery("CREATE TABLE test_jdbc_json_read (data JSON) ORDER BY ()", createProperties);
        waitForTableOnAllReplicas("test_jdbc_json_read");

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            final String sql = "INSERT INTO test_jdbc_json_read (data) VALUES ('%s'), ('{}')";
            stmt.executeUpdate(String.format(sql, json));

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_jdbc_json_read")) {

                assertTrue(rs.next());
                Object jsonObj = rs.getObject(1);
                assertTrue(jsonObj instanceof Map, "JSON should be read as a Map");
                Map<String, Object> jsonMap = (Map<String, Object>) jsonObj;
                
                if (expected == null) {
                    expected = jsonToClientMap(json);
                }
                Map<String, Object> expectedMap = (Map<String, Object>) expected;
                
                assertEquals(jsonMap, expectedMap);
                for (Map.Entry<String, Object> entry : expectedMap.entrySet()) {
                    assertTrue(jsonMap.containsKey(entry.getKey()), "Map should contain key: " + entry.getKey());
                    assertEquals(jsonMap.get(entry.getKey()), entry.getValue(), "Values should match for key: " + entry.getKey());
                }

                assertTrue(rs.next());
                Object emptyJsonObj = rs.getObject(1);
                assertTrue(emptyJsonObj instanceof Map, "Empty JSON should be returned as Map");
                assertEquals(emptyJsonObj, EMPTY_JSON);
                assertFalse(rs.next());
            }
        }
    }

    private final ObjectMapper objectMapper = new ObjectMapper()
            .enable(DeserializationFeature.USE_LONG_FOR_INTS);

    private HashMap<String, Object> jsonToClientMap(String json) {
        try {
            return objectMapper.readValue(json, new TypeReference<HashMap<String, Object>>() {});
        } catch (IOException e) {
            throw new RuntimeException("Failed to read json to Map<String, Object>", e);
        }
    }

    @DataProvider(name = "testJSONReadDP")
    public Object[][] testJSONReadDP() {
        Map<String, Object> map1 = new HashMap<>();
        map1.put("nested.key", "value");
        Map<String, Object> map2 = new HashMap<>();
        map2.put("nested.numbers",new ArrayList<Long>() {{ add(1L); add(2L); add(3L); }});
        Map<String, Object> map3 = new HashMap<>();
        map3.put("nested.strings", new ArrayList<String>() {{ add("one"); add("two"); add("three"); }});
        Map<String, Object> map4 = new HashMap<>();
        map4.put("array", new ArrayList<HashMap<String,Object>>() {{
            add(new HashMap<String, Object>() {{
                put("nested.key", "value");
            }});
            add(new HashMap<String, Object>() {{
                put("nested.numbers", new ArrayList<Long>() {{
                    add(1L);
                    add(2L);
                    add(3L);
                }});
            }});
        }});
        Map<String, Object> map5 = new HashMap<>();
        map5.put("array", new ArrayList<HashMap<String,Object>>() {{
            add(new HashMap<String, Object>() {{
                put("nested.strings", new ArrayList<String>() {{ add("one"); add("two"); add("three"); }});

            }});
        }});
        Map<String, Object> map6 = new HashMap<>();
        map6.put("level1.level2.level3", "value");

        Map<String, Object> map7 = new HashMap<>();
        map7.put("level1.level2.level3.level4", "value");

        return new Object[][] {
                {"{\"key\": \"value\"}", null}, // Simple object
                {"{\"numbers\":[1, 2, 3]}", null},
                {"{\"strings\":[\"one\", \"two\", \"three\"]}", null},
                {"{\"nested\":{\"key\": \"value\"}}", map1}, // nested objects
                {"{\"nested\":{\"numbers\":[1, 2, 3]}}", map2}, // nested objects
                {"{\"nested\":{\"strings\":[\"one\", \"two\", \"three\"]}}", map3}, // nested objects
                {"{\"array\":[{\"key\": \"value\"},{\"key\": \"value\"}]}", null}, // array of objects
                {"{\"array\":[{\"numbers\":[1, 2, 3]},{\"strings\":[\"one\", \"two\", \"three\"]}]}", null}, // array of objects
                {"{\"array\":[{\"nested\":{\"key\": \"value\"}},{\"nested\":{\"numbers\":[1, 2, 3]}}]}", map4}, // array of objects
                {"{\"array\":[{\"nested\":{\"strings\":[\"one\", \"two\", \"three\"]}}]}", map5}, // array of objects
                {"{\"array\":[{\"nested\":[{\"key\": \"value\"}]}]}", null}, // simple array of objects
                {"{\"level1\": {\"level2\": {\"level3\": \"value\"}}}", map6}, // deep nested objects
                {"{\"level1\": {\"level2\": {\"level3\": {\"level4\": \"value\"}}}}", map7}, // deep nested objects

        };
    }

    /**
     * Tests that both Time and DateTime columns are readable as JDBC TIME type.
     * ClickHouse added Time and Time64 support in version 25.6.
     * On older versions DateTime types were used to emulate TIME.
     * This test ensures compatibility for reading time values from both column types.
     */
    @Test(groups = { "integration" })
    public void testTimeAndDateTimeCompatibleWithJDBCTime() throws Exception {
        boolean hasTimeType = !ClickHouseVersion.of(getServerVersion()).check("(,25.5]");

        Properties createProperties = new Properties();
        if (hasTimeType) {
            createProperties.put(ClientConfigProperties.serverSetting("allow_experimental_time_time64_type"), "1");
        }

        // Create table with DateTime columns (always supported) and Time columns (if available)
        String tableDDL = hasTimeType
                ? "CREATE TABLE test_time_compat (order Int8, "
                  + "time Time, time64 Time64(3), "
                  + "dateTime DateTime('UTC'), dateTime64 DateTime64(3, 'UTC') "
                  + ") ORDER BY ()"
                : "CREATE TABLE test_time_compat (order Int8, "
                  + "dateTime DateTime('UTC'), dateTime64 DateTime64(3, 'UTC') "
                  + ") ORDER BY ()";

        runQuery(tableDDL, createProperties);
        waitForTableOnAllReplicas("test_time_compat");

        // Insert values representing times: 12:34:56 and 23:59:59.999
        String insertSQL = hasTimeType
                ? "INSERT INTO test_time_compat (order, time, time64, dateTime, dateTime64) VALUES "
                  + "(1, '12:34:56', '12:34:56.789', '1970-01-01 12:34:56', '1970-01-01 12:34:56.789'), "
                  + "(2, '23:59:59', '23:59:59.999', '1970-01-01 23:59:59', '1970-01-01 23:59:59.999')"
                : "INSERT INTO test_time_compat (order, dateTime, dateTime64) VALUES "
                  + "(1, '1970-01-01 12:34:56', '1970-01-01 12:34:56.789'), "
                  + "(2, '1970-01-01 23:59:59', '1970-01-01 23:59:59.999')";

        runQuery(insertSQL, createProperties);

        // Expected values for each row: [order, year, month, day, hours, minutes, seconds, milliseconds]
        // Note: month is 1-based (1 = January)
        int[][] expectedValues = {
            {1, 1970, 1, 1, 12, 34, 56, 789},
            {2, 1970, 1, 1, 23, 59, 59, 999}
        };

        Calendar utcCalendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));

        // Check that all columns are readable as java.sql.Time and verify date components
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_time_compat ORDER BY order")) {
                    for (int[] expected : expectedValues) {
                        assertTrue(rs.next());
                        assertEquals(rs.getInt("order"), expected[0]);

                        // Test DateTime columns as Time (always available)
                        verifyTimeValue(rs.getTime("dateTime", utcCalendar), expected[4], expected[5], expected[6], 0, utcCalendar);
                        verifyTimeValue(rs.getTime("dateTime64", utcCalendar), expected[4], expected[5], expected[6], expected[7], utcCalendar);

                        // Verify date components for DateTime columns
                        verifyDateValue(rs.getDate("dateTime", utcCalendar), expected[1], expected[2], expected[3], utcCalendar);
                        verifyDateValue(rs.getDate("dateTime64", utcCalendar), expected[1], expected[2], expected[3], utcCalendar);

                        if (hasTimeType) {
                            // Test Time columns as Time
                            verifyTimeValue(rs.getTime("time", utcCalendar), expected[4], expected[5], expected[6], 0, utcCalendar);
                            verifyTimeValue(rs.getTime("time64", utcCalendar), expected[4], expected[5], expected[6], expected[7], utcCalendar);
                        }
                    }
                    assertFalse(rs.next());
                }
            }
        }
    }

    private static void assertNotNull(Object obj) {
        Assert.assertNotNull(obj);
    }

    private static void verifyTimeValue(Time time, int expectedHours, int expectedMinutes, 
                                       int expectedSeconds, int expectedMillis, Calendar calendar) {
        assertNotNull(time);
        calendar.setTime(time);
        assertEquals(calendar.get(Calendar.HOUR_OF_DAY), expectedHours);
        assertEquals(calendar.get(Calendar.MINUTE), expectedMinutes);
        assertEquals(calendar.get(Calendar.SECOND), expectedSeconds);
        if (expectedMillis > 0) {
            assertEquals(time.getTime() % 1000, expectedMillis);
        }
    }

    private static void verifyDateValue(Date date, int expectedYear, int expectedMonth, 
                                       int expectedDay, Calendar calendar) {
        assertNotNull(date);
        calendar.setTime(date);
        assertEquals(calendar.get(Calendar.YEAR), expectedYear);
        assertEquals(calendar.get(Calendar.MONTH) + 1, expectedMonth); // Calendar.MONTH is 0-based, convert to 1-based
        assertEquals(calendar.get(Calendar.DAY_OF_MONTH), expectedDay);
    }
}
