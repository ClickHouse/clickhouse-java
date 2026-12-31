package com.clickhouse.jdbc.internal;

import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.sql.SQLUtils;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.JDBCType;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.zip.CRC32;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

public class JdbcUtilsTest {


    @Test(groups = {"unit"})
    public void testConvertPrimitiveTypes() throws SQLException {
        assertEquals(JdbcUtils.convert(1, int.class), Integer.valueOf(1));
        assertEquals(JdbcUtils.convert(1L, long.class), Long.valueOf(1));
        assertEquals(JdbcUtils.convert("1", String.class), "1");
        assertEquals(JdbcUtils.convert(1.0f, float.class), Float.valueOf(1));
        assertEquals(JdbcUtils.convert(1.0, double.class), Double.valueOf(1));
        assertEquals(JdbcUtils.convert(true, boolean.class), Boolean.TRUE);
        assertEquals(JdbcUtils.convert((short) 1, short.class), Short.valueOf("1"));
        assertEquals(JdbcUtils.convert((byte) 1, byte.class), Byte.valueOf("1"));
        assertEquals(JdbcUtils.convert(1.0d, BigDecimal.class), new BigDecimal("1.0"));
    }

    @Test(groups = {"unit"})
    public void testConvertEnumValueUsesNumberForBooleanAndNumericTargets() throws SQLException {
        // Member names deliberately disagree with their numbers: conversion must use the number,
        // as getBoolean/getInt do, not the name returned by EnumValue.toString().
        BinaryStreamReader.EnumValue inactive = new BinaryStreamReader.EnumValue("inactive", 0);
        BinaryStreamReader.EnumValue falseNamed = new BinaryStreamReader.EnumValue("false", 1);

        assertEquals(JdbcUtils.convert(inactive, Boolean.class), Boolean.FALSE);
        assertEquals(JdbcUtils.convert(inactive, boolean.class), Boolean.FALSE);
        assertEquals(JdbcUtils.convert(falseNamed, Boolean.class), Boolean.TRUE);

        assertEquals(JdbcUtils.convert(inactive, Integer.class), Integer.valueOf(0));
        assertEquals(JdbcUtils.convert(falseNamed, Byte.class), Byte.valueOf((byte) 1));
        assertEquals(JdbcUtils.convert(falseNamed, Short.class), Short.valueOf((short) 1));
        assertEquals(JdbcUtils.convert(falseNamed, Long.class), Long.valueOf(1L));
        assertEquals(JdbcUtils.convert(falseNamed, Float.class), Float.valueOf(1.0f));
        assertEquals(JdbcUtils.convert(falseNamed, Double.class), Double.valueOf(1.0d));
        assertEquals(JdbcUtils.convert(falseNamed, BigDecimal.class), BigDecimal.valueOf(1L));
        assertEquals(JdbcUtils.convert(falseNamed, BigInteger.class), BigInteger.valueOf(1L));

        // String target keeps returning the member name.
        assertEquals(JdbcUtils.convert(inactive, String.class), "inactive");
        assertEquals(JdbcUtils.convert(falseNamed, String.class), "false");
    }


    @Test(groups = {"unit"})
    public void testConvertToArray() throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("arr", "Array(Int32)");
        BinaryStreamReader.ArrayValue arrayValue = new BinaryStreamReader.ArrayValue(int.class, 2);
        arrayValue.set(0, 1);
        arrayValue.set(1, 2);
        java.sql.Array array = (java.sql.Array) JdbcUtils.convert(arrayValue, java.sql.Array.class, column);
        Object arr = array.getArray();
        assertEquals(array.getBaseTypeName(), "Int32");
        assertEquals(arr.getClass().getComponentType(), Integer.class);
        Integer[] arrs = (Integer[]) arr;
        assertEquals(arrs[0], 1);
        assertEquals(arrs[1], 2);
    }


    @Test(groups = {"unit"})
    public void testConvertArray() throws Exception {
        // primitive classes are unwrapped
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, Boolean.class, 1), new Boolean[] { false, true });
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, Byte.class, 1), new Byte[] { 0, 1 });
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, Short.class, 1), new Short[] { 0, 1 });
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, Integer.class, 1), new Integer[] { 0, 1 });
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, Long.class, 1), new Long[] { 0L, 1L });
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, Float.class, 1), new Float[] { 0.0f, 1.0f });
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, Double.class, 1), new Double[] { 0.0, 1.0 });
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, String.class, 1), new String[] { "0", "1" });
        assertEquals(JdbcUtils.convertArray(new Object[] { 0, 1 }, BigDecimal.class, 1), new BigDecimal[] { BigDecimal.valueOf(0), BigDecimal.valueOf(1) });
        assertEquals(JdbcUtils.convertArray(new Object[][] { new Object[] {1, 2, 3}, new Object[] { 4, 5, 6} }, String.class, 2),
                new String[][] { new String[] {"1", "2", "3"}, new String[] {"4", "5", "6"} });

        assertNull(JdbcUtils.convertArray(null, Integer.class, 1));

        Assert.assertThrows(IllegalArgumentException.class, () -> JdbcUtils.convertArray(new Object[0], String.class, 0 ));
        Assert.assertThrows(IllegalStateException.class, () -> JdbcUtils.convertArray(new Object[] { new Object[] { 1, 2, 3}}, String.class, 1 ));
    }


    @Test(groups = {"unit"})
    public void testConvertList() throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("arr", "Array(Int32)");
        List<Integer> src = Arrays.asList(1, 2, 3);
        Integer[] dst = JdbcUtils.convertList(src, Integer.class, 1);
        assertEquals(dst.length, src.size());
        assertEquals(dst[0], src.get(0));
        assertEquals(dst[1], src.get(1));
        assertEquals(dst[2], src.get(2));

        assertNull(JdbcUtils.convertList(null, Integer.class, 1));

        Assert.assertThrows(IllegalArgumentException.class, () -> JdbcUtils.convertList(Collections.emptyList(), String.class, 0));
        Assert.assertThrows(IllegalStateException.class, () -> JdbcUtils.convertList(Arrays.asList(Collections.singletonList(1)), String.class, 1));
    }


    @Test(groups = {"unit"})
    public void testConvertToInetAddress() throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("ip", "IPv4");
        assertEquals(JdbcUtils.convert(java.net.InetAddress.getByName("192.168.0.1"), java.net.Inet6Address.class, column).toString(), "/0:0:0:0:0:ffff:c0a8:1");
    }

    @DataProvider(name = "timeZones")
    public Object[][] timeZones() {
        return new Object[][] {
                { ZoneId.of("UTC") },
                { ZoneId.of("Europe/Paris") },
        };
    }

    @Test(groups = {"unit"})
    public void testConvertToJavaTimeInstant() throws Exception {
        Instant timestamp = Instant.parse("2016-06-07T21:30:00Z");
        assertEquals(JdbcUtils.convert(timestamp.atZone(ZoneId.of("UTC")), Instant.class), timestamp);
        assertEquals(JdbcUtils.convert(timestamp.atZone(ZoneId.of("UTC+7")), Instant.class), timestamp);
    }

    @Test(groups = {"unit"})
    public void testAllDataTypesMapped() {
        for (ClickHouseDataType dt : ClickHouseDataType.values()) {
            Assert.assertNotNull(JdbcUtils.convertToJavaClass(dt), "Data type " + dt + " has no mapping to java class");
        }
    }

    @Test(groups = {"unit"})
    public void testConvertToUnhexExpression() throws Exception {
        // Load binary file from test resources
        byte[] originalBytes;
        try (InputStream is = getClass().getResourceAsStream("/ch_logo.png")) {
            Assert.assertNotNull(is, "ch_logo.png not found in test resources");
            originalBytes = is.readAllBytes();
        }

        // Calculate checksum of original bytes
        CRC32 originalChecksum = new CRC32();
        originalChecksum.update(originalBytes);
        long expectedChecksum = originalChecksum.getValue();

        // Convert to unhex expression
        String unhexExpr = JdbcUtils.convertToUnhexExpression(originalBytes);
        Assert.assertTrue(unhexExpr.startsWith("unhex('"), "Expression should start with unhex('");
        Assert.assertTrue(unhexExpr.endsWith("')"), "Expression should end with ')");

        // Extract hex string and decode back to bytes
        String hexString = unhexExpr.substring("unhex('".length(), unhexExpr.length() - "')".length());
        assertEquals(hexString.length(), originalBytes.length * 2, "Hex string length should be twice the byte array length");

        byte[] decodedBytes = JdbcUtils.decodeHexString(hexString);

        // Verify checksum of decoded bytes matches original
        CRC32 decodedChecksum = new CRC32();
        decodedChecksum.update(decodedBytes);
        assertEquals(decodedChecksum.getValue(), expectedChecksum, "Checksum of decoded bytes should match original");
    }

    @DataProvider(name = "stringLiteralBytes")
    public static Object[][] stringLiteralBytes() {
        return new Object[][] {
                {new byte[0], "''"},
                {null, "''"},
                {"a'b\\c\0\n".getBytes(StandardCharsets.UTF_8), "'a\\'b\\\\c\0\n'"},
                {"żółw😀".getBytes(StandardCharsets.UTF_8), "'żółw😀'"},
                {bytes(0x00, 0xFF, 0x80, 0x41), "'\0\\xFF\\x80A'"},
                {bytes(0xC5, 0xBC, 0xC3), "'ż\\xC3'"},
                {bytes(0xC0, 0xAF, 0xE0, 0x80, 0x80), "'\\xC0\\xAF\\xE0\\x80\\x80'"},
                {bytes(0xED, 0xA0, 0x80, 0xED, 0x9F, 0xBF), "'\\xED\\xA0\\x80\uD7FF'"},
                {bytes(0xF4, 0x8F, 0xBF, 0xBF, 0xF4, 0x90, 0x80, 0x80, 0xF5), "'\uDBFF\uDFFF\\xF4\\x90\\x80\\x80\\xF5'"},
        };
    }

    private static byte[] bytes(int... values) {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = (byte) values[i];
        }
        return bytes;
    }

    @Test(groups = {"unit"}, dataProvider = "stringLiteralBytes")
    public void testConvertToStringLiteral(byte[] bytes, String expected) {
        assertEquals(JdbcUtils.convertToStringLiteral(bytes), expected);
    }

    @Test(groups = {"unit"})
    public void testConvertToStringLiteralOfTextIsStringLiteral() {
        String text = "Some text with ' and \\ and żółw 😀 \t";
        assertEquals(JdbcUtils.convertToStringLiteral(text.getBytes(StandardCharsets.UTF_8)),
                "'" + SQLUtils.escapeSingleQuotes(text) + "'");
    }

    @Test(groups = {"unit"})
    public void testClickHouseToSqlType() {
        assertEquals(JdbcUtils.convertToSqlType(ClickHouseDataType.Int128), JDBCType.NUMERIC);
        assertEquals(JdbcUtils.convertToSqlType(ClickHouseDataType.Int256), JDBCType.NUMERIC);
        assertEquals(JdbcUtils.convertToSqlType(ClickHouseDataType.UInt64), JDBCType.NUMERIC);
        assertEquals(JdbcUtils.convertToSqlType(ClickHouseDataType.UInt128), JDBCType.NUMERIC);
        assertEquals(JdbcUtils.convertToSqlType(ClickHouseDataType.UInt256), JDBCType.NUMERIC);
    }

    @Test(groups = {"unit"})
    public void testClickHouseToJavaClass() {
        assertEquals(JdbcUtils.convertToJavaClass(ClickHouseDataType.Int128), BigInteger.class);
        assertEquals(JdbcUtils.convertToJavaClass(ClickHouseDataType.Int256), BigInteger.class);
        assertEquals(JdbcUtils.convertToJavaClass(ClickHouseDataType.UInt64), BigInteger.class);
        assertEquals(JdbcUtils.convertToJavaClass(ClickHouseDataType.UInt128), BigInteger.class);
        assertEquals(JdbcUtils.convertToJavaClass(ClickHouseDataType.UInt256), BigInteger.class);
    }
}
