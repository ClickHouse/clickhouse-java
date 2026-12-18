package com.clickhouse.jdbc.types;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.URL;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.NClob;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

@Test(groups = {"unit"})
public class ArrayResultSetTest {

    @Test
    void testCursorNavigation() throws SQLException {
        Integer[] array = {1, 2, 3, 4, 5};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Int32)").get(0));

        assertEquals(rs.getFetchDirection(), ResultSet.FETCH_FORWARD);
        rs.setFetchDirection(ResultSet.FETCH_REVERSE);
        assertEquals(rs.getFetchDirection(), ResultSet.FETCH_REVERSE);
        assertThrows(SQLException.class, () -> rs.setFetchDirection(123));
        assertEquals(rs.getType(), ResultSet.TYPE_SCROLL_INSENSITIVE);
        assertEquals(rs.getConcurrency(), ResultSet.CONCUR_READ_ONLY);
        rs.setFetchSize(10000);
        assertEquals(rs.getFetchSize(), 10000);
        assertEquals(expectThrows(SQLException.class, () -> rs.setFetchSize(-1)).getMessage(),
                "Number of rows should be a positive integer");
        assertEquals(rs.getFetchSize(), 10000);
        rs.setFetchSize(0);
        assertEquals(rs.getFetchSize(), 0);
        assertEquals(rs.getHoldability(), ResultSet.HOLD_CURSORS_OVER_COMMIT);
        assertFalse(rs.isClosed());

        assertTrue(rs.isBeforeFirst());
        assertFalse(rs.isAfterLast());
        assertFalse(rs.isFirst());
        assertFalse(rs.isLast());
        assertThrows(SQLException.class, () -> rs.getShort(2));

        rs.next();

        assertFalse(rs.isBeforeFirst());
        assertFalse(rs.isAfterLast());
        assertTrue(rs.isFirst());
        assertFalse(rs.isLast());

        assertEquals(rs.getShort(1), 1); // INDEX
        assertEquals(rs.getShort(2), array[0].shortValue()); // VALUE
        assertEquals(rs.getInt(1), rs.getRow());

        assertTrue(rs.relative(2));
        assertEquals(rs.getRow(), 3); // INDEX
        assertEquals(rs.getShort(2), array[2].shortValue()); // VALUE

        assertTrue(rs.previous());
        assertEquals(rs.getRow(), 2); // INDEX
        assertEquals(rs.getShort(2), array[1].shortValue()); // VALUE


        assertTrue(rs.absolute(array.length)); // INDEX - last element
        assertEquals(rs.getRow(), array.length); // INDEX
        assertEquals(rs.getShort(2), array[array.length - 1].shortValue()); // VALUE
        assertFalse(rs.isBeforeFirst());
        assertFalse(rs.isAfterLast());
        assertFalse(rs.isFirst());
        assertTrue(rs.isLast());


        assertFalse(rs.relative(2));
        assertEquals(rs.getRow(), 0); // INDEX
        assertFalse(rs.isBeforeFirst());
        assertTrue(rs.isAfterLast());
        assertFalse(rs.isFirst());
        assertFalse(rs.isLast());

        rs.first();
        assertEquals(rs.getRow(), 1); // INDEX
        assertEquals(rs.getShort(2), array[0].shortValue()); // VALUE
        assertFalse(rs.isBeforeFirst());
        assertFalse(rs.isAfterLast());
        assertTrue(rs.isFirst());
        assertFalse(rs.isLast());

        rs.last();
        assertEquals(rs.getRow(), array.length); // INDEX
        assertEquals(rs.getShort(2), array[array.length - 1].shortValue()); // VALUE
        assertFalse(rs.isBeforeFirst());
        assertFalse(rs.isAfterLast());
        assertFalse(rs.isFirst());
        assertTrue(rs.isLast());

        rs.beforeFirst();
        assertEquals(rs.getRow(), 0); // INDEX
        assertTrue(rs.isBeforeFirst());
        assertFalse(rs.isAfterLast());
        assertFalse(rs.isFirst());
        assertFalse(rs.isLast());

        rs.afterLast();
        assertEquals(rs.getRow(), 0); // INDEX
        assertTrue(rs.isAfterLast());
        assertFalse(rs.isBeforeFirst());
        assertFalse(rs.isFirst());
        assertFalse(rs.isLast());

        assertFalse(rs.next());
        assertThrows(SQLException.class, () -> rs.getShort(2));

        assertFalse(rs.rowDeleted());
        assertFalse(rs.rowInserted());
        assertFalse(rs.rowUpdated());

        rs.close();
        assertTrue(rs.isClosed());
    }

    @Test
    void testNullValues() throws SQLException {
        Integer[] array = {null, 1, null, 3, 4, 5};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Int32)").get(0));

        rs.next();
        assertEquals(rs.getInt(2), 0);
        assertTrue(rs.wasNull());
        assertTrue(rs.wasNull());

        rs.next();
        assertTrue(rs.wasNull());
        assertEquals(rs.getInt(2), array[1]);
        assertFalse(rs.wasNull());
        assertFalse(rs.wasNull());

        rs.next();
        assertFalse(rs.wasNull());
        assertEquals(rs.getInt(2), 0);
        assertTrue(rs.wasNull());
        assertTrue(rs.wasNull());
    }

    @Test
    void testIndexReadClearsWasNull() throws Throwable {
        String[] array = {null, "b", "c"};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Nullable(String))").get(0));
        assertTrue(rs.next());

        Assert.ThrowingRunnable[] indexReads = new Assert.ThrowingRunnable[]{
                () -> assertEquals(rs.getByte(1), (byte) 1),
                () -> assertEquals(rs.getShort(1), (short) 1),
                () -> assertEquals(rs.getInt(1), 1),
                () -> assertEquals(rs.getLong(1), 1L),
                () -> assertEquals(rs.getFloat(1), 1.0f),
                () -> assertEquals(rs.getDouble(1), 1.0d),
                () -> assertEquals(rs.getBigDecimal(1, 0), BigDecimal.valueOf(1)),
                () -> assertEquals(rs.getString(1), "1"),
                () -> assertEquals(rs.getNString(1), "1"),
                () -> assertEquals(rs.getObject(1), 1),
                () -> assertEquals(rs.getObject(1, String.class), "1"),
                () -> assertEquals(rs.getByte("INDEX"), (byte) 1),
                () -> assertEquals(rs.getShort("INDEX"), (short) 1),
                () -> assertEquals(rs.getInt("INDEX"), 1),
                () -> assertEquals(rs.getLong("INDEX"), 1L),
                () -> assertEquals(rs.getFloat("INDEX"), 1.0f),
                () -> assertEquals(rs.getDouble("INDEX"), 1.0d),
                () -> assertEquals(rs.getBigDecimal("INDEX", 0), BigDecimal.valueOf(1)),
                () -> assertEquals(rs.getString("INDEX"), "1"),
                () -> assertEquals(rs.getNString("INDEX"), "1"),
                () -> assertEquals(rs.getObject("INDEX"), 1),
                () -> assertEquals(rs.getObject("INDEX", Integer.class), 1),
        };

        for (Assert.ThrowingRunnable indexRead : indexReads) {
            assertNull(rs.getString(2));
            assertTrue(rs.wasNull());
            indexRead.run();
            assertFalse(rs.wasNull(), "wasNull() must be false after an INDEX read");
        }
    }

    @Test
    void testWasNullTracksIndexAndValueReads() throws SQLException {
        String[] array = {null, "b", "c"};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Nullable(String))").get(0));

        while (rs.next()) {
            int index = rs.getInt("INDEX");
            assertFalse(rs.wasNull());
            assertEquals(index, rs.getRow());
            assertEquals(rs.getString("VALUE"), array[index - 1]);
            if (array[index - 1] == null) {
                assertTrue(rs.wasNull());
            } else {
                assertFalse(rs.wasNull());
            }
        }

        rs.absolute(1);
        assertNull(rs.getObject(2));
        assertTrue(rs.wasNull());
        assertEquals(rs.getInt(1), 1);
        assertFalse(rs.wasNull());
        assertEquals(rs.getObject(1), 1);
        assertFalse(rs.wasNull());

        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 2);
        assertFalse(rs.wasNull());
        assertEquals(rs.getString("VALUE"), "b");
        assertFalse(rs.wasNull());
    }

    @Test(dataProvider = "testPrimitiveValues")
    void testPrimitiveValues(Object array, ClickHouseColumn column) throws SQLException {
        ArrayResultSet rs = new ArrayResultSet(array, column);

        expectThrows(SQLException.class, () -> rs.findColumn("something"));
        String valueColumn = rs.getMetaData().getColumnLabel(2);
        int len = java.lang.reflect.Array.getLength(array);
        Class<?> itemClass = array.getClass().getComponentType();
        for (int i = 0; i < len; i++) {
            rs.next();
            Object value = Array.get(array, i);
            Object actualValue = rs.getObject(valueColumn);
            assertEquals(actualValue, value, "Actual value is " + actualValue.getClass() + " but expected " + value.getClass());
            if (itemClass.isPrimitive() && (itemClass != Boolean.class && itemClass != boolean.class)) {
                Number number = ((Number) value);
                assertEquals(rs.getByte(valueColumn), number.byteValue());
                assertEquals(rs.getShort(valueColumn), number.shortValue());
                assertEquals(rs.getInt(valueColumn), number.intValue());
                assertEquals(rs.getLong(valueColumn), number.longValue());
                assertEquals(rs.getFloat(valueColumn), number.floatValue());
                assertEquals(rs.getDouble(valueColumn), number.doubleValue());
                assertEquals(rs.getString(valueColumn), String.valueOf(value));
            } else if (Number.class.isAssignableFrom(itemClass)) {
                Number number = ((Number) value);
                assertEquals(rs.getByte(valueColumn), number.byteValue());
                assertEquals(rs.getShort(valueColumn), number.shortValue());
                assertEquals(rs.getInt(valueColumn), number.intValue());
                assertEquals(rs.getLong(valueColumn), number.longValue());
                assertEquals(rs.getFloat(valueColumn), number.floatValue());
                assertEquals(rs.getDouble(valueColumn), number.doubleValue());
                assertEquals(rs.getBigDecimal(valueColumn), expectedBigDecimal(number));
            } else if (itemClass == Boolean.class || itemClass == boolean.class) {
                Number number = ((Boolean) value) ? 1 : 0;
                assertEquals(rs.getBoolean(valueColumn), ((Boolean) value));
                assertEquals(rs.getByte(valueColumn), number.byteValue());
                assertEquals(rs.getShort(valueColumn), number.shortValue());
                assertEquals(rs.getInt(valueColumn), number.intValue());
                assertEquals(rs.getLong(valueColumn), number.longValue());
                assertEquals(rs.getFloat(valueColumn), number.floatValue());
                assertEquals(rs.getDouble(valueColumn), number.doubleValue());
            }

            String indexColumn = rs.getMetaData().getColumnName(1);
            assertEquals(rs.getByte(indexColumn), i + 1);
            assertEquals(rs.getShort(indexColumn), i + 1);
            assertEquals(rs.getInt(indexColumn), i + 1);
            assertEquals(rs.getLong(indexColumn), i + 1);
            assertEquals(rs.getFloat(indexColumn), i + 1);
            assertEquals(rs.getDouble(indexColumn), i + 1);
        }
    }

    private static BigDecimal expectedBigDecimal(Number number) {
        if (number instanceof Byte || number instanceof Short || number instanceof Integer || number instanceof Long) {
            return BigDecimal.valueOf(number.longValue());
        } else if (number instanceof Float || number instanceof Double) {
            return BigDecimal.valueOf(number.doubleValue());
        }

        return new BigDecimal(number.toString());
    }

    @DataProvider
    static Object[][] testPrimitiveValues() {
        return new Object[][]{
                {(Object) new boolean[]{true, false, true}, ClickHouseColumn.parse("v Array(Bool)").get(0)},
                {(Object) new byte[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Int8)").get(0)},
                {(Object) new short[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Int16)").get(0)},
                {(Object) new int[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Int32)").get(0)},
                {(Object) new long[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Int64)").get(0)},
                {(Object) new double[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Float64)").get(0)},
                {(Object) new float[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Float32)").get(0)},
                {(Object) new String[]{"a", "b", "c"}, ClickHouseColumn.parse("v Array(String)").get(0)},
                {(Object) new Boolean[]{true, false, true}, ClickHouseColumn.parse("v Array(Bool)").get(0)},
                {(Object) new Byte[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Int8)").get(0)},
                {(Object) new Short[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Int16)").get(0)},
                {(Object) new Integer[]{1, 2, 3}, ClickHouseColumn.parse("v Array(Int32)").get(0)},
                {(Object) new Long[]{1L, 2L, 3L}, ClickHouseColumn.parse("v Array(Int64)").get(0)},
                {(Object) new Float[]{1.0F, 2.0F, 3.0F}, ClickHouseColumn.parse("v Array(Float32)").get(0)},
                {(Object) new Double[]{1.0D, 2.0D, 3.0D}, ClickHouseColumn.parse("v Array(Float64)").get(0)},
                {(Object) new String[]{"a", "b", "c"}, ClickHouseColumn.parse("v Array(String)").get(0)},
        };
    }

    @Test(dataProvider = "testPrimitiveMultiDimensionalValues")
    void testPrimitiveMultiDimensionalValues(Object array, ClickHouseColumn column) throws SQLException {
        ArrayResultSet rs = new ArrayResultSet(array, column);

        int len = java.lang.reflect.Array.getLength(array);
        final String valueColumn = rs.getMetaData().getColumnName(2);
        for (int i = 0; i < len; i++) {
            rs.next();
            Object value = Array.get(array, i);
            java.sql.Array sqlArray = (java.sql.Array) rs.getObject(valueColumn);
            assertEquals(sqlArray.getArray(), value);
            java.sql.Array sqlArray2 = rs.getArray(valueColumn);
            assertEquals(sqlArray2.getArray(), value);

            ArrayResultSet nestedRs = (ArrayResultSet) sqlArray.getResultSet();
            for (int j = 0; j < len; j++) {
                nestedRs.next();
                Object nestedValue = Array.get(value, j);
                assertEquals(nestedRs.getObject(2), nestedValue);
            }
        }
    }

    @DataProvider
    static Object[][] testPrimitiveMultiDimensionalValues() {
        return new Object[][]{
                {(Object) new boolean[][]{new boolean[]{true, false, true}, new boolean[]{true, false, true}}, ClickHouseColumn.parse("v Array(Array(Bool))").get(0)},
                {(Object) new byte[][]{new byte[]{1, 2, 3}, new byte[]{1, 2, 3}}, ClickHouseColumn.parse("v Array(Array(Int8))").get(0)},
                {(Object) new short[][]{new short[]{1, 2, 3}, new short[]{1, 2, 3}}, ClickHouseColumn.parse("v Array(Array(Int16))").get(0)},

                {(Object) new int[][]{new int[]{1, 2, 3}, new int[]{1, 2, 3}}, ClickHouseColumn.parse("v Array(Array(Int32))").get(0)},
                {(Object) new long[][]{new long[]{1, 2, 3}, new long[]{1, 2, 3}}, ClickHouseColumn.parse("v Array(Array(Int64))").get(0)},
                {(Object) new float[][]{new float[]{1, 2, 3}, new float[]{1, 2, 3}}, ClickHouseColumn.parse("v Array(Array(Float32))").get(0)},
                {(Object) new double[][]{new double[]{1, 2, 3}, new double[]{1, 2, 3}}, ClickHouseColumn.parse("v Array(Array(Float64))").get(0)},
        };
    }

    @Test
    void testStringValues() throws SQLException {
        String[] array = new String[] {"a", null, "c"};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Nullable(String))").get(0));

        final String valueColumn = rs.getMetaData().getColumnLabel(2);
        int len = java.lang.reflect.Array.getLength(array);
        for (int i = 0; i < len; i++) {
            rs.next();
            String value = array[i];
            assertEquals(rs.getString(valueColumn), value);
            assertEquals(rs.getObject(valueColumn), value);
            assertEquals(rs.getNString(valueColumn), value);
            if (value == null) {
                assertTrue(rs.wasNull());
            } else {
                assertEquals(rs.getBytes(valueColumn), value.getBytes());
            }
        }
    }

    @Test
    void testInetAddressValues() throws Exception {
        InetAddress[] array = new InetAddress[] {
                InetAddress.getByName("2001:db8::1"), InetAddress.getByName("10.0.0.1"), null};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Nullable(IPv6))").get(0));

        assertEquals(rs.getMetaData().getColumnClassName(2), InetAddress.class.getName());
        for (InetAddress value : array) {
            assertTrue(rs.next());
            assertEquals(rs.getObject(2), value);
            assertEquals(rs.getObject(2, InetAddress.class), value);
            assertEquals(rs.getObject(2, Object.class), value);
        }

        rs.absolute(1);
        expectThrows(SQLException.class, () -> rs.getObject(2, Inet4Address.class));
    }

    @Test
    void testEmptyArray() throws SQLException {
        ArrayResultSet rs = new ArrayResultSet(new Object[0], ClickHouseColumn.parse("v Array(Int32)").get(0));

        Assert.assertTrue(rs.isBeforeFirst());
        Assert.assertFalse(rs.isAfterLast());
        Assert.assertFalse(rs.isLast());
        Assert.assertFalse(rs.isFirst());

        assertFalse(rs.next());

        Assert.assertFalse(rs.isBeforeFirst());
        Assert.assertTrue(rs.isAfterLast());
        Assert.assertFalse(rs.isLast());
        Assert.assertFalse(rs.isFirst());
        Assert.assertEquals(rs.getRow(), 0);

        Assert.assertThrows(SQLException.class, () -> rs.getString("col1"));
        Assert.assertThrows(SQLException.class, () -> rs.getObject("col1"));
        Assert.assertThrows(SQLException.class, () -> rs.getInt("col1"));
    }

    @Test
    public void testReadOnlyException() throws Throwable {
        Integer[] array = {1, null, 3, 4, 5};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Int32)").get(0));

        rs.next();
        final String valueColumn = rs.getMetaData().getColumnName(2);
        Assert.ThrowingRunnable[] rsUnsupportedMethods = new Assert.ThrowingRunnable[]{
                rs::moveToCurrentRow,
                rs::moveToInsertRow,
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
                () -> rs.updateArray(1, (java.sql.Array) null),
                () -> rs.updateArray("col1", (java.sql.Array) null),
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
                () -> rs.getCharacterStream(valueColumn),
                () -> rs.getBinaryStream(valueColumn),
                () -> rs.getUnicodeStream(valueColumn),
                () -> rs.getAsciiStream(valueColumn),
                () -> rs.getNCharacterStream(valueColumn),
                () -> rs.getNClob(valueColumn),
                () -> rs.getClob(valueColumn),
                () -> rs.getBlob(valueColumn),
                () -> rs.getSQLXML(valueColumn),
                () -> rs.getRef(valueColumn),
                () -> rs.getRowId(valueColumn),
                () -> rs.getSQLXML(valueColumn),
        };

        for (Assert.ThrowingRunnable op : rsUnsupportedMethods) {
            Assert.assertThrows(SQLException.class, op);
        }
    }

    @Test
    void testIndexColumn() throws Exception {
        Integer[] array = {1, null, 3, 4, 5};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Int32)").get(0));

        final String indexColumn = rs.getMetaData().getColumnName(1);
        Assert.assertEquals(indexColumn, "INDEX");
        rs.next();
        assertEquals(rs.getObject(indexColumn), 1);
        assertEquals(rs.getObject(indexColumn, String.class), "1");
        assertEquals(rs.getObject(indexColumn, Long.class), 1L);
        assertEquals(rs.getObject(indexColumn, Integer.class), 1);
        assertEquals(rs.getObject(indexColumn, Short.class), (short) 1);
        assertEquals(rs.getObject(indexColumn, Byte.class), (byte) 1);
    }

    @Test
    void testDateColumn() throws Exception {
        Date[] array = {Date.valueOf("2020-01-01"), null, Date.valueOf("2020-01-02")};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Date)").get(0));

        final String dateColumn = rs.getMetaData().getColumnName(2);
        Assert.assertEquals(dateColumn, "VALUE");
        rs.next();
        assertEquals(rs.getObject(dateColumn), Date.valueOf("2020-01-01"));
        assertEquals(rs.getObject(dateColumn, String.class), "2020-01-01");
        assertEquals(rs.getDate(dateColumn), rs.getObject(dateColumn, Date.class));
        assertEquals(rs.getDate(dateColumn, new GregorianCalendar()), rs.getObject(dateColumn, Date.class));
    }

    @Test
    void testTimeColumn() throws Exception {
        Time[] array = {Time.valueOf("12:34:56"), null, Time.valueOf("12:34:57")};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Time)").get(0));

        final String timeColumn = rs.getMetaData().getColumnName(2);
        Assert.assertEquals(timeColumn, "VALUE");
        rs.next();
        assertEquals(rs.getObject(timeColumn), Time.valueOf("12:34:56"));
        assertEquals(rs.getObject(timeColumn, String.class), "12:34:56");
        assertEquals(rs.getTime(timeColumn), rs.getObject(timeColumn, Time.class));
        assertEquals(rs.getTime(timeColumn, new GregorianCalendar()), rs.getObject(timeColumn, Time.class));
    }

    @Test
    void testTimestampColumn() throws Exception {
        Timestamp[] array = {Timestamp.valueOf("2020-01-01 12:34:56.789123"), null, Timestamp.valueOf("2020-01-01 12:34:56.789124")};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Timestamp)").get(0));

        final String timestampColumn = rs.getMetaData().getColumnName(2);
        Assert.assertEquals(timestampColumn, "VALUE");
        rs.next();
        assertEquals(rs.getObject(timestampColumn), Timestamp.valueOf("2020-01-01 12:34:56.789123"));
        assertEquals(rs.getObject(timestampColumn, String.class), "2020-01-01 12:34:56.789123");
        assertEquals(rs.getTimestamp(timestampColumn), rs.getObject(timestampColumn, Timestamp.class));
        assertEquals(rs.getTimestamp(timestampColumn, new GregorianCalendar()), rs.getObject(timestampColumn, Timestamp.class));
    }

    @Test
    void testStringColumn() throws Exception {
        String[] array = {"123", null, "456"};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(String)").get(0));

        final String stringColumn = rs.getMetaData().getColumnName(2);
        Assert.assertEquals(stringColumn, "VALUE");
        rs.next();
        assertEquals(rs.getObject(stringColumn), "123");
        assertEquals(rs.getObject(stringColumn, String.class), "123");
        assertEquals(rs.getString(stringColumn), rs.getObject(stringColumn, String.class));
        assertEquals(rs.getByte(stringColumn), 123);
        assertEquals(rs.getShort(stringColumn), (short) 123);
        assertEquals(rs.getInt(stringColumn), 123);
        assertEquals(rs.getLong(stringColumn), 123L);
        assertEquals(rs.getFloat(stringColumn), 123.0f);
        assertEquals(rs.getDouble(stringColumn), 123.0);
    }

    @Test
    void testStringToURL() throws Exception {
        String[] array = {"http://test.com", null, "https://test.com"};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(String)").get(0));

        final String stringColumn = rs.getMetaData().getColumnName(2);
        Assert.assertEquals(stringColumn, "VALUE");
        rs.next();
        assertEquals(rs.getObject(stringColumn), "http://test.com");
        assertEquals(rs.getObject(stringColumn, String.class), "http://test.com");
        assertEquals(rs.getString(stringColumn), rs.getObject(stringColumn, String.class));
        assertEquals(rs.getURL(stringColumn), rs.getObject(stringColumn, URL.class));
    }

    @Test
    void testInvalidStringConverts() throws Exception {
        String[] array = {"abc"};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(String)").get(0));

        final String stringColumn = rs.getMetaData().getColumnName(2);
        rs.next();
        Assert.assertThrows(SQLException.class, () -> rs.getByte(stringColumn));
        Assert.assertThrows(SQLException.class, () -> rs.getShort(stringColumn));
        Assert.assertThrows(SQLException.class, () -> rs.getInt(stringColumn));
        Assert.assertThrows(SQLException.class, () -> rs.getLong(stringColumn));
        Assert.assertThrows(SQLException.class, () -> rs.getFloat(stringColumn));
        Assert.assertThrows(SQLException.class, () -> rs.getDouble(stringColumn));
    }

    @Test
    void testNextIterationCount() throws SQLException {
        Integer[] array = {10, 20, 30};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Int32)").get(0));

        int count = 0;
        while (rs.next()) {
            assertEquals(rs.getInt(2), array[count]);
            count++;
        }
        assertEquals(count, array.length, "next() should return true exactly array.length times");
        assertFalse(rs.next(), "next() should keep returning false after exhaustion");
    }

    @Test
    void testNextEmptyArray() throws SQLException {
        Integer[] array = {};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Int32)").get(0));

        assertFalse(rs.next(), "next() should return false immediately for an empty array");
        assertTrue(rs.isAfterLast(), "next() should move an empty array after-last");
        assertFalse(rs.next(), "next() should keep returning false on subsequent calls");
        assertTrue(rs.isAfterLast(), "next() should keep the cursor after-last");
    }

    @Test
    void testNextSingleElement() throws SQLException {
        Integer[] array = {42};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Int32)").get(0));

        assertTrue(rs.next());
        assertEquals(rs.getInt(2), 42);
        assertFalse(rs.next(), "next() should return false after the only element");
        assertTrue(rs.isAfterLast());
        assertFalse(rs.isLast());
        assertEquals(rs.getRow(), 0);
        assertTrue(rs.previous());
        assertEquals(rs.getInt(2), 42);
    }

    @Test
    void testArrayOfObjects() throws Exception {
        Object[] array = {null, 2, 3};
        ArrayResultSet rs = new ArrayResultSet(array, ClickHouseColumn.parse("v Array(Nullable(UInt32))").get(0));

        final String valueColumn = rs.getMetaData().getColumnName(2);
        rs.next();
        assertEquals(rs.getObject(valueColumn), null);
        assertTrue(rs.wasNull());

        rs.next();
        assertEquals(rs.getInt(valueColumn), 2);
        assertEquals(rs.getObject(valueColumn, String.class), "2");
        assertEquals(rs.getString(valueColumn), rs.getObject(valueColumn, String.class));
    }

    @Test
    public void testGetUrlOfNullElement() throws Exception {
        ArrayResultSet rs = new ArrayResultSet(new String[]{"https://clickhouse.com", null},
                ClickHouseColumn.parse("v Array(Nullable(String))").get(0));
        assertTrue(rs.next());
        assertEquals(rs.getURL("VALUE"), new URL("https://clickhouse.com"));
        assertFalse(rs.wasNull());
        assertTrue(rs.next());
        Assert.assertNull(rs.getURL("VALUE"));
        assertTrue(rs.wasNull());
    }

    @Test
    public void testInvalidArgumentsThrowSQLException() throws SQLException {
        ArrayResultSet rs = new ArrayResultSet(new Integer[]{1}, ClickHouseColumn.parse("v Array(Int32)").get(0));
        assertTrue(rs.next());
        expectThrows(SQLException.class, () -> rs.findColumn(null));
        expectThrows(SQLException.class, () -> rs.getString(null));
        expectThrows(SQLException.class, () -> rs.getObject(2, (Map<String, Class<?>>) null));
        expectThrows(SQLException.class, () -> rs.getObject("VALUE", (Map<String, Class<?>>) null));
        expectThrows(SQLException.class, () -> rs.getArray("VALUE"));
        assertEquals(expectThrows(SQLException.class, () -> rs.getObject(2, (Class<?>) null)).getMessage(),
                "Type cannot be null");
        assertEquals(expectThrows(SQLException.class, () -> rs.getObject("INDEX", (Class<?>) null)).getMessage(),
                "Type cannot be null");
        for (SQLException e : Arrays.asList(expectThrows(SQLException.class, () -> rs.findColumn("no_such_column")),
                expectThrows(SQLException.class, () -> rs.getString("no_such_column")))) {
            assertEquals(e.getMessage(), "Column \"no_such_column\" does not exist.");
            assertEquals(e.getSQLState(), ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        for (int index : new int[]{0, 3}) {
            SQLException e = expectThrows(SQLException.class, () -> rs.getString(index));
            assertEquals(e.getMessage(), "Column index out of range: " + index);
            assertEquals(e.getSQLState(), ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        }
        assertEquals(rs.getObject("value"), 1);
        assertEquals(rs.getObject(2, Collections.emptyMap()), 1);
        assertEquals(rs.getObject(2, Collections.singletonMap("Int32", Long.class)), 1L);

        ArrayResultSet nulls = new ArrayResultSet(new Integer[]{null}, ClickHouseColumn.parse("v Array(Nullable(Int32))").get(0));
        assertTrue(nulls.next());
        assertEquals(expectThrows(SQLException.class, () -> nulls.getObject("VALUE", (Class<?>) null)).getMessage(),
                "Type cannot be null");
    }
}
