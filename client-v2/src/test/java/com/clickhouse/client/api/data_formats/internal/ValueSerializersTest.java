package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.value.ClickHouseGeoMultiPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoPointValue;
import com.clickhouse.data.value.ClickHouseGeoPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoRingValue;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;

/**
 * Unit tests for {@link ValueSerializers}.
 *
 * Two complementary styles are used:
 *  - golden-byte tests: assert the exact RowBinary bytes (independent of the reader, so a
 *    failure always points at the serializer);
 *  - round-trip tests: serialize, read back with BinaryStreamReader and compare using a
 *    tolerant comparison (see {@link #comparable(Object)}) so that boxing width
 *    (Short vs Integer ...) or temporal representation (ZonedDateTime vs LocalDateTime)
 *    returned by the reader does not cause false failures.
 *
 * No static mocking, reflection or dependence on private serializer classes.
 */
@Test(groups = {"unit"})
public class ValueSerializersTest {

    private static final TimeZone UTC_TZ = TimeZone.getTimeZone("UTC");

    private BinaryStreamReader newReader(byte[] data) {
        return new BinaryStreamReader(
                new ByteArrayInputStream(data),
                UTC_TZ,
                null,
                new BinaryStreamReader.DefaultByteBufferAllocator(),
                false,
                null,
                false);
    }

    private byte[] serialize(String typeName, Object value) throws Exception {
        return serialize(ClickHouseColumn.of("v", typeName), value);
    }

    private byte[] serialize(ClickHouseColumn column, Object value) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ValueSerializers.forRowColumn(column).serialize(out, value);
        return out.toByteArray();
    }

    private byte[] serializeData(String typeName, Object value) throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("v", typeName);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, value, column);
        return out.toByteArray();
    }

    private void assertRoundTrip(String typeName, Object expected) throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("v", typeName);
        Object actual = newReader(serialize(column, expected)).readValue(column);
        Assert.assertEquals(comparable(actual), comparable(expected), "Failed for " + typeName);
    }

    private static byte[] bytes(int... values) {
        byte[] result = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            result[i] = (byte) values[i];
        }
        return result;
    }

    private static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.write(part, 0, part.length);
        }
        return out.toByteArray();
    }

    private static byte[] le(long value, int size) {
        byte[] result = new byte[size];
        for (int i = 0; i < size; i++) {
            result[i] = (byte) (i < 8 ? (value >>> (8 * i)) : (value >> 63));
        }
        return result;
    }

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @SuppressWarnings("unchecked")
    private static Object comparable(Object value) {
        if (value instanceof BinaryStreamReader.ArrayValue) {
            return comparableList(((BinaryStreamReader.ArrayValue) value).asList());
        } else if (value instanceof Object[]) {
            return comparableList(Arrays.asList((Object[]) value));
        } else if (value instanceof List) {
            return comparableList((List<Object>) value);
        } else if (value instanceof Map) {
            Map<Object, Object> result = new LinkedHashMap<>();
            ((Map<Object, Object>) value).forEach(
                    (key, mapValue) -> result.put(comparable(key), comparable(mapValue)));
            return result;
        } else if (value instanceof Byte || value instanceof Short
                || value instanceof Integer || value instanceof Long) {
            return BigInteger.valueOf(((Number) value).longValue());
        } else if (value instanceof ZonedDateTime) {
            return ((ZonedDateTime) value).withZoneSameInstant(ZoneOffset.UTC).toLocalDateTime();
        } else if (value instanceof LocalDate) {
            return ((LocalDate) value).atStartOfDay();
        } else if (value instanceof byte[]) {
            return new String((byte[]) value, StandardCharsets.UTF_8);
        }
        return value;
    }

    private static List<Object> comparableList(List<Object> values) {
        List<Object> result = new ArrayList<>(values.size());
        for (Object value : values) {
            result.add(comparable(value));
        }
        return result;
    }

    @Test(dataProvider = "primitiveWireFormats")
    public void testPrimitiveSerializersWireFormat(String typeName, Object value, byte[] expected)
            throws Exception {
        Assert.assertEquals(serialize(typeName, value), expected, "Failed for " + typeName);
    }

    @DataProvider(name = "primitiveWireFormats")
    public Object[][] primitiveWireFormats() throws Exception {
        LocalDateTime dateTime = LocalDateTime.of(2024, 1, 2, 3, 4, 5);
        LocalDateTime dateTimeMillis = LocalDateTime.of(2024, 1, 2, 3, 4, 5, 123_000_000);
        UUID uuid = UUID.fromString("61f0c404-5cb3-11e7-907b-a6006ad3dba0");
        LocalDate date = LocalDate.of(2024, 2, 29);
        LocalDate date32 = LocalDate.of(1960, 1, 2);
        return new Object[][] {
                {"Int8", (byte) -12, le(-12, 1)},
                {"Int16", (short) -1234, le(-1234, 2)},
                {"Int32", -123456, le(-123456, 4)},
                {"Int64", -1234567890123L, le(-1234567890123L, 8)},
                {"Int128", BigInteger.valueOf(-2), le(-2, 16)},
                {"Int256", BigInteger.valueOf(-2), le(-2, 32)},
                {"UInt8", (short) 250, le(250, 1)},
                {"UInt16", 65000, le(65000, 2)},
                {"UInt32", 4_000_000_000L, le(4_000_000_000L, 4)},
                {"UInt64", new BigInteger("18446744073709551615"), le(-1, 8)},
                {"UInt128", BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE), le(-1, 16)},
                {"UInt256", BigInteger.ONE, le(1, 32)},
                {"Float32", 1.25f, le(Float.floatToIntBits(1.25f), 4)},
                {"Float64", -123.5d, le(Double.doubleToLongBits(-123.5d), 8)},
                {"BFloat16", 1.0f, bytes(0x80, 0x3F)},
                {"Bool", true, bytes(1)},
                {"Bool", false, bytes(0)},
                {"String", "hello", concat(bytes(5), ascii("hello"))},
                {"String", "", bytes(0)},
                {"String", "\u00e9", bytes(2, 0xC3, 0xA9)},
                {"FixedString(5)", "hello", ascii("hello")},
                {"Date", date, le(date.toEpochDay(), 2)},
                {"Date32", date32, le(date32.toEpochDay(), 4)},
                {"DateTime('UTC')", dateTime, le(dateTime.toEpochSecond(ZoneOffset.UTC), 4)},
                {"DateTime64(3, 'UTC')", dateTimeMillis,
                        le(dateTimeMillis.toEpochSecond(ZoneOffset.UTC) * 1000L + 123L, 8)},
                {"UUID", uuid, concat(le(uuid.getMostSignificantBits(), 8), le(uuid.getLeastSignificantBits(), 8))},
                {"IPv4", InetAddress.getByName("1.2.3.4"), bytes(4, 3, 2, 1)},
                {"IPv6", InetAddress.getByName("2001:db8::1"), InetAddress.getByName("2001:db8::1").getAddress()},
                {"Decimal32(2)", new BigDecimal("123.45"), le(12345, 4)},
                {"Decimal64(4)", new BigDecimal("123456.7890"), le(1234567890L, 8)},
                {"Decimal(10, 2)", new BigDecimal("1.50"), le(150, 8)},
                {"Decimal128(3)", new BigDecimal("0.001"), le(1, 16)},
                {"Decimal256(3)", new BigDecimal("0.001"), le(1, 32)},
                {"Enum8('A' = 1, 'B' = 2)", "B", bytes(2)},
                {"Enum16('A' = 1000, 'B' = 2000)", "A", le(1000, 2)},
                {"Time", 3661, le(3661, 4)},
        };
    }

    @Test
    public void testStringSerializerUsesTwoByteLengthPrefixForLongStrings() throws Exception {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 128; i++) {
            sb.append('a');
        }
        Assert.assertEquals(
                serialize("String", sb.toString()),
                concat(bytes(0x80, 0x01), ascii(sb.toString())));
    }

    @Test
    public void testIntegerSerializersAcceptDifferentNumberTypes() throws Exception {
        Assert.assertEquals(serialize("Int32", 5L), serialize("Int32", 5));
        Assert.assertEquals(serialize("Int64", 5), serialize("Int64", 5L));
        Assert.assertEquals(serialize("UInt64", 5L), serialize("UInt64", BigInteger.valueOf(5)));
        Assert.assertEquals(serialize("Float64", 1.5f), serialize("Float64", 1.5d));
    }

    @Test
    public void testUuidSerializerAcceptsString() throws Exception {
        String text = "61f0c404-5cb3-11e7-907b-a6006ad3dba0";
        Assert.assertEquals(serialize("UUID", text), serialize("UUID", UUID.fromString(text)));
    }

    @Test
    public void testStringSerializerPreservesByteArray() throws Exception {
        byte[] value = {(byte) 0xDE, (byte) 0xAD, 0, (byte) 0xBE, (byte) 0xEF};
        Assert.assertEquals(
                serialize("String", value),
                new byte[] {5, (byte) 0xDE, (byte) 0xAD, 0, (byte) 0xBE, (byte) 0xEF});
    }

    @Test
    public void testStringSerializerAcceptsStringValue() throws Exception {
        byte[] value = "hello".getBytes(StandardCharsets.UTF_8);
        Assert.assertEquals(
                serialize("String", new StringValue(value)),
                serialize("String", value));
    }

    @Test
    public void testFixedStringSerializerPadsString() throws Exception {
        // shorter input is zero padded to the declared length
        Assert.assertEquals(
                serialize("FixedString(5)", "abc"),
                new byte[] {'a', 'b', 'c', 0, 0});
    }

    @Test
    public void testFixedStringSerializerPadsByteArray() throws Exception {
        Assert.assertEquals(
                serialize("FixedString(5)", new byte[] {1, 2, 3}),
                new byte[] {1, 2, 3, 0, 0});
    }

    @Test
    public void testFixedStringSerializerAcceptsStringValue() throws Exception {
        Assert.assertEquals(
                serialize("FixedString(4)", new StringValue(new byte[] {1, 2})),
                new byte[] {1, 2, 0, 0});
    }

    @Test
    public void testDateTimeWithoutTimezoneDefaultsToUtc() throws Exception {
        LocalDateTime value = LocalDateTime.of(2024, 1, 2, 3, 4, 5);
        Assert.assertEquals(
                serialize("DateTime", value),
                le(value.toEpochSecond(ZoneOffset.UTC), 4));
    }

    @Test
    public void testDateTimeUsesColumnTimezoneForLocalDateTime() throws Exception {
        LocalDateTime local = LocalDateTime.of(2024, 1, 2, 3, 4, 5);
        long expected = local.atZone(ZoneId.of("Asia/Kolkata")).toEpochSecond();
        Assert.assertEquals(
                serialize("DateTime('Asia/Kolkata')", local),
                le(expected, 4));
        Assert.assertNotEquals(
                serialize("DateTime('Asia/Kolkata')", local),
                serialize("DateTime('UTC')", local));
    }

    @Test
    public void testDateTimeSerializesZonedDateTimeByInstant() throws Exception {
        ZonedDateTime utc = ZonedDateTime.of(2024, 1, 2, 3, 4, 5, 0, ZoneOffset.UTC);
        ZonedDateTime kolkata = utc.withZoneSameInstant(ZoneId.of("Asia/Kolkata"));
        Assert.assertEquals(
                serialize("DateTime('UTC')", kolkata),
                serialize("DateTime('UTC')", utc));
    }

    @Test
    public void testDateTime64HonorsScale() throws Exception {
        LocalDateTime value = LocalDateTime.of(2024, 1, 2, 3, 4, 5, 123_456_000);
        long micros = value.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + 123_456L;
        Assert.assertEquals(serialize("DateTime64(6, 'UTC')", value), le(micros, 8));

        long nanos = value.toEpochSecond(ZoneOffset.UTC) * 1_000_000_000L + 123_456_000L;
        Assert.assertEquals(serialize("DateTime64(9, 'UTC')", value), le(nanos, 8));
    }

    @Test(dataProvider = "primitiveRoundTrips")
    public void testPrimitiveSerializersRoundTrip(String typeName, Object value) throws Exception {
        assertRoundTrip(typeName, value);
    }

    @DataProvider(name = "primitiveRoundTrips")
    public Object[][] primitiveRoundTrips() throws Exception {
        return new Object[][] {
                {"Int8", (byte) -12},
                {"Int16", (short) -1234},
                {"Int32", -123456},
                {"Int64", -1234567890123L},
                {"Int128", new BigInteger("-123456789012345678901234567890")},
                {"Int256", new BigInteger("-1234567890123456789012345678901234567890")},
                {"UInt8", (short) 250},
                {"UInt16", 65000},
                {"UInt32", 4_000_000_000L},
                {"UInt64", new BigInteger("18446744073709551615")},
                {"UInt128", new BigInteger("340282366920938463463374607431768211455")},
                {"UInt256", new BigInteger("12345678901234567890123456789012345678901234567890")},
                {"Float32", 1.25f},
                {"Float64", -123.5d},
                {"Bool", true},
                {"String", "hello"},
                // NOTE: FixedString is padded with \0 up to its length, so a short value would not
                // round-trip to the same string. Use an exact-length value here; padding is covered
                // by testFixedStringSerializerPadsString.
                {"FixedString(5)", "hello"},
                {"Date", LocalDate.of(2024, 2, 29)},
                {"Date32", LocalDate.of(1960, 1, 2)},
                {"DateTime('UTC')", LocalDateTime.of(2024, 1, 2, 3, 4, 5)},
                {"DateTime64(3, 'UTC')", LocalDateTime.of(2024, 1, 2, 3, 4, 5, 123_000_000)},
                {"UUID", UUID.fromString("61f0c404-5cb3-11e7-907b-a6006ad3dba0")},
                {"IPv4", InetAddress.getByName("1.2.3.4")},
                {"IPv6", InetAddress.getByName("2001:db8::1")},
                {"Decimal32(2)", new BigDecimal("123.45")},
                {"Decimal64(4)", new BigDecimal("123456.7890")},
                // Enum8/Enum16 are intentionally NOT here: the reader returns an enum value object,
                // not a String, so they are asserted at byte level in testPrimitiveSerializersWireFormat.
        };
    }

    @Test(dataProvider = "containerRoundTrips")
    public void testContainerSerializersRoundTrip(String typeName, Object value) throws Exception {
        assertRoundTrip(typeName, value);
    }

    @DataProvider(name = "containerRoundTrips")
    public Object[][] containerRoundTrips() {
        Map<Object, Object> map = new LinkedHashMap<>();
        map.put("one", 1);
        map.put("two", 2);
        return new Object[][] {
                {"Array(Int32)", Arrays.asList(1, 2, 3)},
                {"Tuple(String, Int32)", Arrays.asList("x", 7)},
                {"Map(String, Int32)", map},
                {"Nested(name String, score Int32)",
                        Arrays.asList(Arrays.asList("a", 1), Arrays.asList("b", 2))},
                {"SimpleAggregateFunction(sum, UInt64)", BigInteger.valueOf(42)}
        };
    }

    @Test
    public void testArrayWireFormat() throws Exception {
        Assert.assertEquals(
                serialize("Array(Int32)", Arrays.asList(1, 2, 3)),
                concat(bytes(3), le(1, 4), le(2, 4), le(3, 4)));
        Assert.assertEquals(serialize("Array(Int32)", new ArrayList<Integer>()), bytes(0));
    }

    @Test
    public void testArrayOfNullableWritesMarkerPerElement() throws Exception {
        Assert.assertEquals(
                serialize("Array(Nullable(Int32))", Arrays.asList(1, null)),
                concat(bytes(2), bytes(0), le(1, 4), bytes(1)));
    }

    @Test
    public void testTupleWireFormat() throws Exception {
        Assert.assertEquals(
                serialize("Tuple(String, Int32)", Arrays.asList("x", 7)),
                concat(bytes(1, 'x'), le(7, 4)));
    }

    @Test
    public void testMapWireFormatInterleavesKeysAndValues() throws Exception {
        Map<Object, Object> map = new LinkedHashMap<>();
        map.put("one", 1);
        map.put("two", 2);
        Assert.assertEquals(
                serialize("Map(String, Int32)", map),
                concat(bytes(2),
                        bytes(3), ascii("one"), le(1, 4),
                        bytes(3), ascii("two"), le(2, 4)));
    }

    @Test
    public void testNestedWireFormatIsArrayOfTuples() throws Exception {
        Assert.assertEquals(
                serialize("Nested(name String, score Int32)",
                        Arrays.asList(Arrays.asList("a", 1), Arrays.asList("b", 2))),
                concat(bytes(2),
                        bytes(1, 'a'), le(1, 4),
                        bytes(1, 'b'), le(2, 4)));
    }

    @Test
    public void testSimpleAggregateFunctionWithPlainUnderlyingHasNoMarker() throws Exception {
        Assert.assertEquals(
                serialize("SimpleAggregateFunction(sum, UInt64)", BigInteger.valueOf(42)),
                le(42, 8));
    }

    @Test
    public void testSimpleAggregateFunctionWithNullableUnderlyingWritesPresentMarker()
            throws Exception {
        Assert.assertEquals(
                serialize("SimpleAggregateFunction(anyLast, Nullable(String))", "value"),
                new byte[] {0, 5, 'v', 'a', 'l', 'u', 'e'});
    }

    @Test
    public void testSimpleAggregateFunctionWithNullableUnderlyingWritesNullMarker()
            throws Exception {
        Assert.assertEquals(
                serialize("SimpleAggregateFunction(anyLast, Nullable(String))", null),
                new byte[] {1});
    }

    @Test
    public void testSimpleAggregateFunctionWritesMarkerThatTopLevelNullableLeavesToPreamble()
            throws Exception {
        // A top-level Nullable(String) gets its marker from writeValuePreamble, so serializeData
        // yields the payload only. SimpleAggregateFunction is non-nullable at the top level, so it
        // must write the underlying marker itself: marker (0 = present) + the Nullable payload.
        Assert.assertEquals(
                serializeData("SimpleAggregateFunction(anyLast, Nullable(String))", "value"),
                concat(bytes(0), serializeData("Nullable(String)", "value")));
        // null: marker only (1 = null)
        Assert.assertEquals(
                serializeData("SimpleAggregateFunction(anyLast, Nullable(String))", null),
                bytes(1));
    }

    @Test
    public void testNullableColumnUsesUnderlyingSerializerForPayload() throws Exception {
        // the null marker is not the serializer's job - it only writes the payload
        Assert.assertEquals(serialize("Nullable(Int32)", 7), serialize("Int32", 7));
    }

    @Test
    public void testSerializeDataOfNullableColumnWritesPayloadOnly() throws Exception {
        // The top-level null marker is written by SerializerUtils.writeValuePreamble,
        // not by serializeData, so only the payload is expected here.
        Assert.assertEquals(serializeData("Nullable(Int32)", 7), le(7, 4));
    }

    @Test
    public void testLowCardinalityStringSerializesAsString() throws Exception {
        Assert.assertEquals(serialize("LowCardinality(String)", "hello"), serialize("String", "hello"));
    }

    @Test(dataProvider = "dynamicValues")
    public void testDynamicSerializerUsesInferredTypeWireFormat(Object value) throws Exception {
        ClickHouseColumn inferred = SerializerUtils.valueToColumnForDynamicType(value);
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        SerializerUtils.writeDynamicTypeTag(expected, inferred);
        SerializerUtils.serializeData(expected, value, inferred);
        Assert.assertEquals(serialize("Dynamic", value), expected.toByteArray());
    }

    @DataProvider(name = "dynamicValues")
    public Object[][] dynamicValues() {
        Map<Object, Object> map = new LinkedHashMap<>();
        map.put("k", 7L);
        return new Object[][] {
                {null},
                {42},
                {42L},
                {"value"},
                {new BigDecimal("12.34")},
                {Arrays.asList(1, 2, 3)},
                {map}
        };
    }

    @Test
    public void testQBitMatchesArrayWireFormatAtExactDimension() throws Exception {
        float[] value = {1f, 2f, 3f, 4f};
        Assert.assertEquals(
                serialize("QBit(Float32, 4)", value),
                serialize("Array(Float32)", value));
    }

    @Test
    public void testQBitRejectsWrongDimensionWithoutWritingBytes() {
        ClickHouseColumn column = ClickHouseColumn.of("vec", "QBit(Float32, 4)");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        IllegalArgumentException error = Assert.expectThrows(
                IllegalArgumentException.class,
                () -> ValueSerializers.forRowColumn(column)
                        .serialize(out, new float[] {1f, 2f}));
        Assert.assertTrue(error.getMessage().contains("vec"));
        Assert.assertTrue(error.getMessage().contains("4"));
        Assert.assertEquals(out.size(), 0);
    }

    private static List<Double> pt(double x, double y) {
        return Arrays.asList(x, y);
    }

    private static byte[] ptBytes(double x, double y) {
        return concat(le(Double.doubleToLongBits(x), 8), le(Double.doubleToLongBits(y), 8));
    }

    private static List<List<Double>> ring() {
        return Arrays.asList(pt(0, 0), pt(1, 0), pt(1, 1));
    }

    private static byte[] ringBytes() {
        return concat(bytes(3), ptBytes(0, 0), ptBytes(1, 0), ptBytes(1, 1));
    }

    @Test
    public void testPointWireFormat() throws Exception {
        Assert.assertEquals(serialize("Point", pt(1.5, 2.5)), ptBytes(1.5, 2.5));
    }

    @Test
    public void testRingWireFormat() throws Exception {
        Assert.assertEquals(serialize("Ring", ring()), ringBytes());
    }

    @Test
    public void testPolygonWireFormat() throws Exception {
        Assert.assertEquals(
                serialize("Polygon", Arrays.asList(ring())),
                concat(bytes(1), ringBytes()));
    }

    @Test
    public void testMultiPolygonWireFormat() throws Exception {
        Assert.assertEquals(
                serialize("MultiPolygon", Arrays.asList(Arrays.asList(ring()))),
                concat(bytes(1), bytes(1), ringBytes()));
    }

    @Test
    public void testGeoAliasesShareWireFormat() throws Exception {
        // LineString and MultiPoint are Array(Point), like Ring
        Assert.assertEquals(serialize("LineString", ring()), serialize("Ring", ring()));
        Assert.assertEquals(serialize("MultiPoint", ring()), serialize("Ring", ring()));
        // MultiLineString is Array(Array(Point)), like Polygon
        Assert.assertEquals(
                serialize("MultiLineString", Arrays.asList(ring())),
                serialize("Polygon", Arrays.asList(ring())));
    }

    @Test
    public void testGeoSerializersUnwrapClickHouseGeoValues() throws Exception {
        double[][] ringValue = {{0, 0}, {1, 0}, {1, 1}};

        Assert.assertEquals(
                serialize("Point", ClickHouseGeoPointValue.of(null, new double[] {1.5, 2.5})),
                ptBytes(1.5, 2.5));
        Assert.assertEquals(
                serialize("Ring", ClickHouseGeoRingValue.of(null, ringValue)),
                ringBytes());
        Assert.assertEquals(
                serialize("Polygon", ClickHouseGeoPolygonValue.of(null, new double[][][] {ringValue})),
                concat(bytes(1), ringBytes()));
        Assert.assertEquals(
                serialize("MultiPolygon",
                        ClickHouseGeoMultiPolygonValue.of(null, new double[][][][] {{ringValue}})),
                concat(bytes(1), bytes(1), ringBytes()));
    }

    @Test
    public void testNothingSerializerWritesNoBytes() throws Exception {
        Assert.assertEquals(serialize("Nothing", null), new byte[0]);
        Assert.assertEquals(serialize("Nothing", "ignored"), new byte[0]);
    }

    @Test
    public void testUnsupportedTypeThrowsUsefulException() {
        ClickHouseColumn column = ClickHouseColumn.of("v", "Object('json')");
        UnsupportedOperationException error = Assert.expectThrows(
                UnsupportedOperationException.class,
                () -> ValueSerializers.forRowColumn(column)
                        .serialize(new ByteArrayOutputStream(), "{}"));
        Assert.assertTrue(error.getMessage().contains(column.getDataType().name()));
    }

    @Test
    public void testFactoryReturnsFreshSerializerForStatefulColumnConfiguration() {
        ClickHouseColumn first = ClickHouseColumn.of("a", "FixedString(3)");
        ClickHouseColumn second = ClickHouseColumn.of("b", "FixedString(5)");
        Assert.assertNotSame(
                ValueSerializers.forRowColumn(first),
                ValueSerializers.forRowColumn(second));
    }

    @Test
    public void testFactoryReusesStatelessPrimitiveSerializer() {
        Assert.assertSame(
                ValueSerializers.forRowColumn(ClickHouseColumn.of("a", "Int32")),
                ValueSerializers.forRowColumn(ClickHouseColumn.of("b", "Int32")));
        Assert.assertSame(
                ValueSerializers.forRowColumn(ClickHouseColumn.of("a", "String")),
                ValueSerializers.forRowColumn(ClickHouseColumn.of("b", "String")));
        Assert.assertSame(
                ValueSerializers.forRowColumn(ClickHouseColumn.of("a", "Point")),
                ValueSerializers.forRowColumn(ClickHouseColumn.of("b", "Point")));
    }

    @Test
    public void testFactoryBuildsDistinctSerializersForDifferentTimezones() {
        Assert.assertNotSame(
                ValueSerializers.forRowColumn(ClickHouseColumn.of("a", "DateTime('UTC')")),
                ValueSerializers.forRowColumn(ClickHouseColumn.of("b", "DateTime('Asia/Kolkata')")));
    }
}