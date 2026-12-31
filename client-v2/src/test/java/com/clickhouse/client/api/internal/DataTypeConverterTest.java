package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.data.ClickHouseColumn;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

@Test(groups = {"unit"})
public class DataTypeConverterTest {

    @Test
    public void testArrayToString() {
        DataTypeConverter converter = new DataTypeConverter();

        ClickHouseColumn intColumn = ClickHouseColumn.of("v", "Array(Int32)");
        assertEquals(converter.convertToString(new byte[]{1, 2, 3}, intColumn), "[1, 2, 3]");
        assertEquals(converter.convertToString(new short[]{1, 2, 3}, intColumn), "[1, 2, 3]");
        assertEquals(converter.convertToString(new int[]{1, 2, 3}, intColumn), "[1, 2, 3]");
        assertEquals(converter.convertToString(new long[]{1L, 2L, 3L}, intColumn), "[1, 2, 3]");
        assertEquals(converter.convertToString(new float[]{1.0f, 2.0f, 3.0f}, intColumn), "[1.0, 2.0, 3.0]");
        assertEquals(converter.convertToString(new double[]{1.0d, 2.0d, 3.0d}, intColumn), "[1.0, 2.0, 3.0]");
        assertEquals(converter.convertToString(new boolean[]{true, false, true}, intColumn), "[true, false, true]");


        ClickHouseColumn strColumn = ClickHouseColumn.of("v", "Array(String)");
        assertEquals(converter.convertToString(new String[][]{{"a", null}, {"b", "c"}}, strColumn), "[['a', NULL], ['b', 'c']]");
        assertEquals(converter.convertToString(new int[][]{{1, 2}, {3, 4}}, intColumn), "[[1, 2], [3, 4]]");
        assertEquals(converter.convertToString(new int[][][]{{{1, 2}, {3, 4}}, {{5, 6}}}, intColumn), "[[[1, 2], [3, 4]], [[5, 6]]]");
        assertEquals(converter.convertToString(new char[]{'a', 'b', 'c'}, strColumn), "['a', 'b', 'c']");
    }

    @Test
    public void testQBitToString() {
        DataTypeConverter converter = new DataTypeConverter();

        assertEquals(converter.convertToString(new float[] {1.0f, 2.0f, 3.0f},
                ClickHouseColumn.of("v", "QBit(Float32, 3)")), "[1.0, 2.0, 3.0]");
        assertEquals(converter.convertToString(new double[] {1.0d, 2.0d, 3.0d},
                ClickHouseColumn.of("v", "QBit(Float64, 3)")), "[1.0, 2.0, 3.0]");
    }

    @Test
    public void testListToString() {
        DataTypeConverter converter = new DataTypeConverter();
        ClickHouseColumn column = ClickHouseColumn.of("field", "Array(Int32)");
        assertEquals(converter.convertToString(Collections.emptyList(), column), "[]");
        assertEquals(converter.convertToString(Arrays.asList(1, 2, 3), column), "[1, 2, 3]");
        assertEquals(converter.convertToString(Arrays.asList(1, null, 3), column), "[1, NULL, 3]");
        assertEquals(converter.convertToString(Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3, 4)), column), "[[1, 2], [3, 4]]");
        assertEquals(converter.convertToString(Arrays.asList(Arrays.asList(Arrays.asList(1, 2), Arrays.asList(3, 4)), Arrays.asList(Arrays.asList(5, 6))), column), "[[[1, 2], [3, 4]], [[5, 6]]]");
        assertEquals(converter.convertToString(Arrays.asList(null, null, null), column), "[NULL, NULL, NULL]");
    }

    @DataProvider(name = "stringValues")
    public static Object[][] stringValues() {
        return new Object[][] {
                {"abc", "String", "abc"},
                {"", "String", ""},
                {new StringBuilder("abc"), "String", "abc"},
                {"abc".getBytes(StandardCharsets.UTF_8), "String", "abc"},
                {42, "String", "42"},
                {"abc", "Array(String)", "'abc'"},
                {new StringBuilder("abc"), "Array(String)", "'abc'"},
                {"abc".getBytes(StandardCharsets.UTF_8), "Array(String)", "'abc'"},
                {42, "Array(String)", "'42'"},
        };
    }

    @Test(dataProvider = "stringValues")
    public void testStringToString(Object value, String columnType, String expected) {
        assertEquals(new DataTypeConverter().stringToString(value, ClickHouseColumn.of("v", columnType)), expected);
    }

    @Test
    public void testDateToString() {
        DataTypeConverter converter = new DataTypeConverter();
        ClickHouseColumn column = ClickHouseColumn.of("field", "Date");
        assertEquals(converter.convertToString(LocalDate.of(2022, 1, 1), column), "2022-01-01");
        assertEquals(converter.convertToString(LocalDate.of(2022, 1, 2), column), "2022-01-02");
        assertEquals(converter.convertToString(LocalDate.of(2022, 1, 3), column), "2022-01-03");

        Date date = Date.from(ZonedDateTime.of(2022, 1, 4, 12, 34, 56, 0, ZoneId.of("Asia/Shanghai")).toInstant());
        assertEquals(converter.convertToString(date, column), "2022-01-04");
        Date sqlDate = java.sql.Date.valueOf("2022-01-04");
        assertEquals(converter.convertToString(sqlDate, column), "2022-01-04");
        java.sql.Time sqlTime = java.sql.Time.valueOf("12:34:56");
        assertEquals(converter.convertToString(sqlTime, column), "1970-01-01");
    }


    @Test
    public void testTimeToString() {
        DataTypeConverter converter = new DataTypeConverter();
        ClickHouseColumn column = ClickHouseColumn.of("field", "Time");
        assertEquals(converter.timeToString(LocalTime.of(12, 34, 56), column), "12:34:56");
        assertEquals(converter.timeToString(LocalTime.of(23, 59, 59), column), "23:59:59");
        Date sqlDate = java.sql.Date.valueOf("2022-01-04");
        assertEquals(converter.convertToString(sqlDate, column), "00:00:00");
        Date date = Date.from(ZonedDateTime.of(2022, 1, 4, 12, 34, 56, 0, ZoneId.of("Asia/Shanghai")).toInstant());
        assertEquals(converter.convertToString(date, column), "04:34:56");
        java.sql.Time sqlTime = java.sql.Time.valueOf("12:34:56");// 12:34:56 in ms
        assertEquals(converter.convertToString(sqlTime, column), "12:34:56");
    }


    @Test
    public void testDateTimeToString() {
        DataTypeConverter converter = new DataTypeConverter();
        ClickHouseColumn column = ClickHouseColumn.of("field", "DateTime");
        assertEquals(converter.dateTimeToString(LocalDateTime.of(2022, 1, 1, 12, 34, 56), column), "2022-01-01 12:34:56");
        assertEquals(converter.dateTimeToString(LocalDateTime.of(2022, 1, 2, 23, 59, 59), column), "2022-01-02 23:59:59");

        Date date = Date.from(ZonedDateTime.of(2022, 1, 4, 12, 34, 56, 0, ZoneId.of("Asia/Shanghai")).toInstant());
        assertEquals(converter.convertToString(date, column), "2022-01-04 04:34:56");
        Date sqlDate = java.sql.Date.valueOf("2022-01-04");
        assertEquals(converter.convertToString(sqlDate, column), "1970-01-01 00:00:00");
        java.sql.Time sqlTime = java.sql.Time.valueOf("12:34:56");
        assertEquals(converter.convertToString(sqlTime, column), "1970-01-01 12:34:56");
    }

    @Test
    public void testEnumToString() {
        DataTypeConverter converter = new DataTypeConverter();
        ClickHouseColumn column = ClickHouseColumn.of("field", "Enum8('a' = 1, 'b' = 2)");
        assertEquals(converter.convertToString("a", column), "a");
        assertNull(converter.convertToString(null, column));
        assertEquals(converter.convertToString(1, column), "a");
        assertEquals(converter.convertToString("1234567", column), "1234567");

        column = ClickHouseColumn.of("field", "Enum8('a' = 1, 'b' = 2)");
        assertEquals(converter.convertToString("a", column), "a");
        assertNull(converter.convertToString(null, column));
        assertEquals(converter.convertToString(1, column), "a");
        assertEquals(converter.convertToString("1234567", column), "1234567");

        column = ClickHouseColumn.of("field", "Enum8('a' = 1, 'b' = 2)");
        assertEquals(converter.convertToString("a", column), "a");
        assertNull(converter.convertToString(null, column));
        assertEquals(converter.convertToString(2, column), "b");
        assertEquals(converter.convertToString("1234567", column), "1234567");

        column = ClickHouseColumn.of("field", "Variant(Enum8('a' = 1, 'b' = 2))");
        assertEquals(converter.convertToString("a", column), "a");
        assertEquals(converter.convertToString(null, column), null);
        assertEquals(converter.convertToString(1, column), "1");
        assertEquals(converter.convertToString("1234567", column), "1234567");
        assertEquals(converter.convertToString(2, column), "2");
    }

    @Test
    public void testGeoToString() {
        DataTypeConverter converter = new DataTypeConverter();

        assertEquals(converter.convertToString(new double[] {1D, 2D}, ClickHouseColumn.of("field", "Point")), "(1.0,2.0)");
        assertEquals(converter.convertToString(new double[][] {{1D, 2D}, {3D, 4D}}, ClickHouseColumn.of("field", "Ring")),
                "[(1.0,2.0),(3.0,4.0)]");
        assertEquals(converter.convertToString(new double[][][] {{{1D, 2D}, {3D, 4D}}}, ClickHouseColumn.of("field", "Polygon")),
                "[[(1.0,2.0),(3.0,4.0)]]");
        assertEquals(
                converter.convertToString(new double[][][][] {{{{1D, 2D}, {3D, 4D}}}}, ClickHouseColumn.of("field", "MultiPolygon")),
                "[[[(1.0,2.0),(3.0,4.0)]]]");
        assertEquals(converter.convertToString(new double[] {1D, 2D}, ClickHouseColumn.of("field", "Geometry")), "(1.0,2.0)");
    }

    @Test
    public void testVariantOrDynamicGeoToString() {
        DataTypeConverter converter = new DataTypeConverter();

        assertEquals(converter.convertToString(new double[] {1D, 2D}, ClickHouseColumn.of("field", "Variant(String, Point)")),
                "(1.0,2.0)");
        assertEquals(
                converter.convertToString(new double[][] {{1D, 2D}, {3D, 4D}}, ClickHouseColumn.of("field", "Dynamic")),
                "[(1.0,2.0),(3.0,4.0)]");
        assertEquals(
                converter.convertToString(new double[][][] {{{1D, 2D}, {3D, 4D}}}, ClickHouseColumn.of("field", "Variant(String, Polygon)")),
                "[[(1.0,2.0),(3.0,4.0)]]");
        assertEquals(
                converter.convertToString(new double[][][][] {{{{1D, 2D}, {3D, 4D}}}}, ClickHouseColumn.of("field", "Dynamic")),
                "[[[(1.0,2.0),(3.0,4.0)]]]");
        assertEquals(
                converter.convertToString(new int[] {1, 2, 3}, ClickHouseColumn.of("field", "Variant(String, Array(Int32))")),
                "[1, 2, 3]");
        assertEquals(
                converter.convertToString(new double[][] {{1D, 2D, 3D}}, ClickHouseColumn.of("field", "Dynamic")),
                "[[1.0, 2.0, 3.0]]");
    }

    @Test
    public void testVariantTwoDimensionalGeoToString() {
        DataTypeConverter converter = new DataTypeConverter();
        double[][] value = new double[][] {{1D, 2D}, {3D, 4D}};

        // every two dimensional geo type is written as a point sequence
        assertEquals(converter.convertToString(value, ClickHouseColumn.of("field", "Variant(String, Ring)")),
                "[(1.0,2.0),(3.0,4.0)]");
        assertEquals(converter.convertToString(value, ClickHouseColumn.of("field", "Variant(String, LineString)")),
                "[(1.0,2.0),(3.0,4.0)]");
        assertEquals(converter.convertToString(value, ClickHouseColumn.of("field", "Variant(String, MultiPoint)")),
                "[(1.0,2.0),(3.0,4.0)]");

        // no variant matches the two dimensional shape, thus the value keeps the plain array form
        assertEquals(converter.convertToString(value, ClickHouseColumn.of("field", "Variant(String, Polygon)")),
                "[[1.0, 2.0], [3.0, 4.0]]");
    }

    @DataProvider(name = "qbitVectors")
    public static Object[][] qbitVectors() {
        BinaryStreamReader.ArrayValue doubles = new BinaryStreamReader.ArrayValue(double.class, 2);
        doubles.set(0, 0.1);
        doubles.set(1, -2.0);
        return new Object[][] {
                {doubles, float.class, new float[] {0.1f, -2f}},
                {new double[] {Math.nextUp((double) Float.MAX_VALUE), -0.0}, float.class,
                        new float[] {Float.MAX_VALUE, -0f}},
                {Arrays.asList(1.5f, Float.NaN), double.class, new double[] {1.5, Double.NaN}},
                {new byte[] {-128, 127}, double.class, new double[] {-128, 127}},
                {Arrays.asList((byte) -1, (byte) 2), float.class, new float[] {-1f, 2f}},
                {new Object[] {Double.NEGATIVE_INFINITY}, float.class, new float[] {Float.NEGATIVE_INFINITY}},
        };
    }

    @Test(dataProvider = "qbitVectors")
    public void testQBitToPrimitiveArray(Object vector, Class<?> componentType, Object expected) {
        Object actual = DataTypeConverter.INSTANCE.qbitToPrimitiveArray(vector, componentType);
        assertEquals(actual.getClass(), expected.getClass());
        // Arrays.equals compares the bits, so NaN and -0.0 are checked exactly
        boolean equal = expected instanceof float[] ? Arrays.equals((float[]) actual, (float[]) expected)
                : Arrays.equals((double[]) actual, (double[]) expected);
        assertTrue(equal, Arrays.deepToString(new Object[] {actual, expected}));
    }

    @Test
    public void testQBitToPrimitiveArrayKeepsArrayOfTheComponentType() {
        float[] vector = {1f, 2f};
        assertTrue(DataTypeConverter.INSTANCE.qbitToPrimitiveArray(vector, float.class) == vector);
    }

    @DataProvider(name = "qbitVectorsNotConverted")
    public static Object[][] qbitVectorsNotConverted() {
        return new Object[][] {
                {new double[] {1.0, 1e39}},
                {new double[] {-Double.MAX_VALUE}},
                {Arrays.asList("1", "2")},
                {"[1,2]"},
        };
    }

    @Test(dataProvider = "qbitVectorsNotConverted", expectedExceptions = ClientException.class)
    public void testQBitToPrimitiveArrayRejects(Object vector) {
        DataTypeConverter.INSTANCE.qbitToPrimitiveArray(vector, float.class);
    }

    @DataProvider(name = "arrayContainers")
    public static Object[][] arrayContainers() {
        return new Object[][] {
                {(Function<Object[], Object>) Arrays::asList},
                {(Function<Object[], Object>) items -> items},
                {(Function<Object[], Object>) items -> {
                    BinaryStreamReader.ArrayValue array = new BinaryStreamReader.ArrayValue(Object.class, items.length);
                    for (int i = 0; i < items.length; i++) {
                        array.set(i, items[i]);
                    }
                    return array;
                }},
        };
    }

    @Test(dataProvider = "arrayContainers")
    public void testArrayToStringWithSharedInstanceInParallel(Function<Object[], Object> container) throws Exception {
        DataTypeConverter converter = DataTypeConverter.INSTANCE;
        BlockingValue first = new BlockingValue("1");
        BlockingValue second = new BlockingValue("b");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<String> intArray = executor.submit(() -> converter.convertToString(
                    container.apply(new Object[] {first, 2}), ClickHouseColumn.of("v", "Array(Int32)")));
            first.awaitEntered();
            Future<String> strArray = executor.submit(() -> converter.convertToString(
                    container.apply(new Object[] {second, "c"}), ClickHouseColumn.of("v", "Array(String)")));
            second.awaitEntered();

            first.release();
            assertEquals(intArray.get(10, TimeUnit.SECONDS), "[1, 2]");
            second.release();
            assertEquals(strArray.get(10, TimeUnit.SECONDS), "['b', 'c']");
        } finally {
            executor.shutdownNow();
        }
    }

    /** Array element whose conversion waits until the test releases it, to interleave two conversions. */
    private static final class BlockingValue {
        private final String text;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        BlockingValue(String text) {
            this.text = text;
        }

        void awaitEntered() throws InterruptedException {
            assertTrue(entered.await(10, TimeUnit.SECONDS), "conversion did not start");
        }

        void release() {
            released.countDown();
        }

        @Override
        public String toString() {
            entered.countDown();
            try {
                if (!released.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("value was not released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return text;
        }
    }

    @DataProvider(name = "queryParameters")
    public static Object[][] queryParameters() {
        return new Object[][] {
                // --- Scalars: bare, UNQUOTED text form. The server reads a scalar {name:Type} value
                // verbatim, so quoting it (e.g. '2026-05-13' for a Date) is rejected. ---
                {LocalDate.of(2026, 5, 13), "2026-05-13"},
                {LocalDateTime.of(2026, 11, 19, 0, 0), "2026-11-19 00:00:00"},
                {LocalDateTime.of(2026, 11, 19, 12, 34, 56), "2026-11-19 12:34:56"},
                {LocalDateTime.of(2026, 11, 19, 12, 34, 0, 500_000_000), "2026-11-19 12:34:00.5"},
                {LocalTime.of(9, 0), "09:00:00"},
                {LocalTime.of(12, 34, 56), "12:34:56"},
                {LocalTime.of(12, 34, 0, 500_000_000), "12:34:00.5"},
                {"hello", "hello"},
                {42, "42"},
                {new BigDecimal("1.50"), "1.50"},
                // A scalar null is sent as the \N sentinel, which the server accepts for a scalar
                // Nullable(T) placeholder; the literal "null" is rejected with BAD_QUERY_PARAMETER.
                {null, "\\N"},

                // --- Scalar String special characters: the server parses a {name:String} value with
                // deserializeTextEscaped, so the client escapes the three characters that reader treats
                // as structural. A raw tab or newline previously failed with BAD_QUERY_PARAMETER and a
                // raw backslash silently corrupted the value. ---
                {"hello\tworld", "hello\\tworld"},
                {"line1\nline2", "line1\\nline2"},
                {"a\\tb", "a\\\\tb"},
                {"x\ty\nz\\w", "x\\ty\\nz\\\\w"},
                // Contrast: characters the server reads verbatim are NOT escaped. Over-escaping (e.g. the
                // single quote) would corrupt values that are already valid server text, such as a
                // pre-formatted Array literal or an Identifier passed as a String.
                {"", ""},                                                  // empty string: boundary
                {"a\rb", "a\rb"},                                          // carriage return: not a delimiter
                {"O'Brien", "O'Brien"},                                    // single quote: not a delimiter
                {"['COLLATIONS','ENGINES']", "['COLLATIONS','ENGINES']"},  // pre-formatted Array literal
                {"`db`.`tbl`", "`db`.`tbl`"},                              // Identifier-style value

                // --- Array/List with String/temporal leaves: single-quoted so the server's array
                // text parser accepts them (previously emitted e.g. [2026-05-13] -> HTTP 400). ---
                {Arrays.asList(LocalDate.of(2026, 5, 13), LocalDate.of(2026, 5, 14)), "['2026-05-13','2026-05-14']"},
                {Arrays.asList("a", "b"), "['a','b']"},
                {Collections.singletonList(LocalDateTime.of(2026, 5, 13, 16, 10, 0)), "['2026-05-13 16:10:00']"},
                {new LocalDate[] {LocalDate.of(2026, 5, 13)}, "['2026-05-13']"},

                // --- Primitive arrays are detected via getClass().isArray() and iterated reflectively
                // (Array.get autoboxes), so they are no longer mis-rendered as a scalar "[I@..". ---
                {new int[] {1, 2, 3}, "[1,2,3]"},
                {new double[] {1.0d, 2.5d}, "[1.0,2.5]"},
                {new boolean[] {true, false}, "[true,false]"},
                // byte[] has no declared type here, so it is treated as a numeric array (Array(Int8)).
                {new byte[] {1, 2, 3}, "[1,2,3]"},

                // --- Nested containers, including a nested primitive array (List<int[]>). ---
                {Collections.singletonList(Collections.singletonList(LocalDate.of(2026, 5, 13))), "[['2026-05-13']]"},
                {Collections.singletonList(new int[] {1, 2}), "[[1,2]]"},

                // --- Map: {k:v} (no spaces), keys/values formatted like array leaves. ---
                {Collections.singletonMap("k", LocalDate.of(2026, 5, 13)), "{'k':'2026-05-13'}"},

                // --- Escaping and null leaves. ---
                {Collections.singletonList("a'b"), "['a\\'b']"},
                {Arrays.asList(LocalDate.of(2026, 5, 13), null), "['2026-05-13',NULL]"},

                // --- Contrast: numeric containers must stay UNQUOTED (quoting an Array(Int32)/
                // Array(Decimal) element causes the server to reject it with CANNOT_READ_ARRAY_FROM_TEXT). ---
                {Arrays.asList(1, 2, 3), "[1,2,3]"},
                {Collections.singletonList(new BigDecimal("1.50")), "[1.50]"},

                // --- Boundary: empty containers. ---
                {Collections.emptyList(), "[]"},
                {Collections.emptyMap(), "{}"},
        };
    }

    @Test(dataProvider = "queryParameters")
    public void testConvertParameterToString(Object value, String expected) {
        assertEquals(new DataTypeConverter().convertParameterToString(value), expected);
    }

    @DataProvider(name = "identifierParameters")
    private Object[][] identifierParameters() {
        String raw = "a\\b\tc\nd";
        String escaped = "a\\\\b\\tc\\nd";
        return new Object[][] {
                {"SELECT 1 AS {p:Identifier}", raw, raw},
                {"SELECT 1 AS { p : Identifier }", raw, raw},
                {"SELECT {p:Identifier} FROM t ORDER BY {p:Identifier}", raw, raw},
                {"SELECT {q:String} AS {p:Identifier}", raw, raw},
                {"SELECT 1 AS {p:Identifier}", "plain", "plain"},

                {"SELECT {p:String}", raw, escaped},
                {"SELECT {p:String} AS {q:Identifier}", raw, escaped},
                {"SELECT {pp:Identifier}, {p:String}", raw, escaped},
                {"SELECT '{p:Identifier}', {p:String}", raw, escaped},
                {"SELECT {p:LowCardinality(Nullable(String))}", raw, escaped},
                {"SELECT 1", raw, escaped},

                {"SELECT 1 AS {p:Identifier}", null, "\\N"},
                {"SELECT {p:Array(String)}", Collections.singletonList("a\\b"), "['a\\\\b']"},
        };
    }

    @Test(dataProvider = "identifierParameters")
    public void testConvertIdentifierParameterToString(String sqlQuery, Object value, String expected) {
        assertEquals(new DataTypeConverter().convertParameterToString("p", value, sqlQuery), expected);
    }

    @Test
    public void testConvertDeeplyNestedParameterDoesNotOverflow() {
        // convertParameterContainer uses an explicit work stack (not recursion), so a deeply nested
        // container must format correctly without a StackOverflowError. Recursion overflowed here.
        int depth = 20_000;
        Object nested = LocalDate.of(2026, 5, 13);
        for (int i = 0; i < depth; i++) {
            nested = Collections.singletonList(nested);
        }

        StringBuilder expected = new StringBuilder(depth * 2 + 12);
        for (int i = 0; i < depth; i++) {
            expected.append('[');
        }
        expected.append("'2026-05-13'");
        for (int i = 0; i < depth; i++) {
            expected.append(']');
        }

        assertEquals(new DataTypeConverter().convertParameterToString(nested), expected.toString());
    }
}
