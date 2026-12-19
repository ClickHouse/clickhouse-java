package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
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
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;
import java.util.function.Supplier;

@Test(groups = {"unit"})
public class SerializerUtilsTest {
    private BinaryStreamReader newReader(byte[] data) {
        return new BinaryStreamReader(new ByteArrayInputStream(data), TimeZone.getTimeZone("UTC"), null,
                new BinaryStreamReader.DefaultByteBufferAllocator(), false, null, false);
    }

    @Test
    public void testWriteDateTime64RejectsOutOfRangeValues() throws Exception {
        // In-range boundary values still write.
        SerializerUtils.writeDateTime64(new ByteArrayOutputStream(),
                Instant.parse("2262-04-11T23:47:16Z"), 9, ZoneId.of("UTC"));
        SerializerUtils.writeDateTime64(new ByteArrayOutputStream(),
                Instant.parse("1677-09-21T00:12:44Z"), 9, ZoneId.of("UTC"));

        // Values whose tick count does not fit in Int64 must not wrap silently.
        Assert.assertThrows(IllegalArgumentException.class, () ->
                SerializerUtils.writeDateTime64(new ByteArrayOutputStream(),
                        Instant.parse("2263-01-01T00:00:00Z"), 9, ZoneId.of("UTC")));
        Assert.assertThrows(IllegalArgumentException.class, () ->
                SerializerUtils.writeDateTime64(new ByteArrayOutputStream(),
                        Instant.parse("1600-01-01T00:00:00Z"), 9, ZoneId.of("UTC")));
        Assert.assertThrows(IllegalArgumentException.class, () ->
                SerializerUtils.writeDateTime64(new ByteArrayOutputStream(),
                        Instant.parse("9999-12-31T23:59:59Z"), 8, ZoneId.of("UTC")));
    }

    @Test
    public void testGeometryRoundTrip() throws Exception {
        ClickHouseColumn geometry = ClickHouseColumn.of("v", "Geometry");
        double[] point = new double[] {1.5D, 2.5D};

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, point, geometry);

        Object value = newReader(out.toByteArray()).readValue(geometry);
        Assert.assertEquals((double[]) value, point);
    }

    @Test
    public void testGeometryRoundTripWithBoxedArray() throws Exception {
        ClickHouseColumn geometry = ClickHouseColumn.of("v", "Geometry");
        Double[][] ring = new Double[][] {{1D, 2D}, {3D, 4D}};

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, ring, geometry);

        Object value = newReader(out.toByteArray()).readValue(geometry);
        Assert.assertTrue(Arrays.deepEquals((double[][]) value, new double[][] {{1D, 2D}, {3D, 4D}}));
    }

    @Test
    public void testGeometryRoundTripWithPointList() throws Exception {
        ClickHouseColumn geometry = ClickHouseColumn.of("v", "Geometry");
        List<Double> point = Arrays.asList(1.5D, 2.5D);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, point, geometry);

        Object value = newReader(out.toByteArray()).readValue(geometry);
        Assert.assertEquals((double[]) value, new double[] {1.5D, 2.5D});
    }

    @Test
    public void testGeometryRoundTripWithPolygonList() throws Exception {
        ClickHouseColumn geometry = ClickHouseColumn.of("v", "Geometry");
        List<List<List<Double>>> polygon = Arrays.asList(
                Arrays.asList(
                        Arrays.asList(1D, 2D),
                        Arrays.asList(3D, 4D),
                        Arrays.asList(1D, 2D)));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, polygon, geometry);

        Object value = newReader(out.toByteArray()).readValue(geometry);
        Assert.assertTrue(Arrays.deepEquals((double[][][]) value, new double[][][] {{{1D, 2D}, {3D, 4D}, {1D, 2D}}}));
    }

    @Test
    public void testGeometryRoundTripWithMultiPolygonArray() throws Exception {
        ClickHouseColumn geometry = ClickHouseColumn.of("v", "Geometry");
        double[][][][] multiPolygon = new double[][][][] {{{{1D, 2D}, {3D, 4D}}}};

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, multiPolygon, geometry);

        Object value = newReader(out.toByteArray()).readValue(geometry);
        Assert.assertTrue(Arrays.deepEquals((double[][][][]) value, multiPolygon));
    }

    @Test
    public void testGeometryArrayDimensions() {
        Assert.assertEquals(SerializerUtils.getArrayDimensions(new Double[] {1D, 2D}), 1);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(new Double[][] {{1D, 2D}}), 2);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(new Double[][][] {{{1D, 2D}}}), 3);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(new Double[][][][] {{{{1D, 2D}}}}), 4);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(new Object[] {new Double[] {1D, 2D}}), 2);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(new Object[] {null, new Object[] {new Double[] {1D, 2D}}}), 3);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(new Object[] {null, null}), 1);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(Arrays.asList(1D, 2D)), 1);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(Arrays.asList(Arrays.asList(1D, 2D))), 2);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(Arrays.asList(null, Arrays.asList(Arrays.asList(1D, 2D)))), 3);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(Arrays.asList()), 1);
        Assert.assertEquals(SerializerUtils.getArrayDimensions("not an array"), -1);
        Assert.assertEquals(SerializerUtils.getArrayDimensions(null), -1);
    }

    @Test
    public void testDynamicWithGeoCustomTypeRoundTrip() throws Exception {
        ClickHouseColumn dynamic = ClickHouseColumn.of("v", "Dynamic");
        double[][][] polygon = new double[][][] {{{1D, 2D}, {3D, 4D}}};

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, ClickHouseGeoPolygonValue.of(polygon), dynamic);

        Object value = newReader(out.toByteArray()).readValue(dynamic);
        Assert.assertTrue(Arrays.deepEquals((double[][][]) value, polygon));
    }

    @Test
    public void testDynamicTypeTagUsesCustomEncodingForGeoTypes() throws Exception {
        assertCustomGeoTypeTag("LineString");
        assertCustomGeoTypeTag("MultiLineString");
        assertCustomGeoTypeTag("MultiPoint");
        assertCustomGeoTypeTag("Geometry");
    }

    @Test
    public void testMultiPointRoundTrip() throws Exception {
        ClickHouseColumn multiPoint = ClickHouseColumn.of("v", "MultiPoint");
        double[][] points = new double[][] {{1D, 2D}, {3D, 4D}, {5D, 6D}};

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, ClickHouseGeoRingValue.of(points), multiPoint);

        // Identical wire representation to Ring: a var-uint point count followed by two Float64 per point.
        ByteArrayOutputStream ring = new ByteArrayOutputStream();
        SerializerUtils.serializeData(ring, ClickHouseGeoRingValue.of(points), ClickHouseColumn.of("v", "Ring"));
        Assert.assertEquals(out.toByteArray(), ring.toByteArray());

        Object value = newReader(out.toByteArray()).readValue(multiPoint);
        Assert.assertTrue(Arrays.deepEquals((double[][]) value, points));
    }

    @Test
    public void testGeometrySerializationRejectsUnsupportedValue() {
        Assert.assertThrows(IllegalArgumentException.class,
                () -> SerializerUtils.serializeData(new ByteArrayOutputStream(), "not-geometry",
                        ClickHouseColumn.of("v", "Geometry")));
    }

    @Test
    public void testGeometrySerializationRejectsMalformedList() {
        Assert.assertThrows(IllegalArgumentException.class,
                () -> SerializerUtils.serializeData(new ByteArrayOutputStream(),
                        Arrays.asList(Arrays.asList(1D, 2D, 3D)),
                        ClickHouseColumn.of("v", "Geometry")));
    }

    @Test(dataProvider = "qbitWrongDimension")
    public void testQBitSerializationRejectsWrongDimension(String typeName, Object value, int actualLength) {
        ClickHouseColumn column = ClickHouseColumn.of("vec", typeName);

        IllegalArgumentException ex = Assert.expectThrows(IllegalArgumentException.class,
                () -> SerializerUtils.serializeData(new ByteArrayOutputStream(), value, column));
        String message = ex.getMessage();
        Assert.assertTrue(message.contains("vec"), "Message should name the column: " + message);
        Assert.assertTrue(message.contains("8"), "Message should state the expected dimension: " + message);
        Assert.assertTrue(message.contains("got " + actualLength),
                "Message should state the actual length: " + message);
    }

    @DataProvider(name = "qbitWrongDimension")
    private Object[][] qbitWrongDimension() {
        // A QBit(E, 8) column requires exactly 8 elements: empty, too-short, and too-long vectors are
        // all invalid, for both the Java-array and List representations and every element type.
        return new Object[][] {
                {"QBit(Float32, 8)", new float[0], 0},
                {"QBit(Float32, 8)", new float[] {1f, 2f, 3f, 4f, 5f}, 5},
                {"QBit(Float32, 8)", new float[] {1f, 2f, 3f, 4f, 5f, 6f, 7f, 8f, 9f, 10f}, 10},
                {"QBit(Float64, 8)", new double[] {1d, 2d, 3d, 4d, 5d}, 5},
                {"QBit(BFloat16, 8)", new float[] {1f, 2f, 3f}, 3},
                {"QBit(Float32, 8)", Arrays.asList(1f, 2f, 3f), 3},
        };
    }

    @Test(dataProvider = "qbitWrongType")
    public void testQBitSerializationRejectsNonArrayValue(Object value) {
        // A non-null QBit value that is neither a Java array nor a List cannot carry a vector. It must
        // be rejected up-front: otherwise it falls through to the Array serializer, which writes no
        // bytes for the column, desynchronizing the RowBinary stream and corrupting the following
        // columns. Writing into a byte sink so any (wrongly) emitted payload would be observable.
        ClickHouseColumn column = ClickHouseColumn.of("vec", "QBit(Float32, 8)");
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        IllegalArgumentException ex = Assert.expectThrows(IllegalArgumentException.class,
                () -> SerializerUtils.serializeData(out, value, column));
        Assert.assertTrue(ex.getMessage().contains("vec"),
                "Message should name the column: " + ex.getMessage());
        Assert.assertEquals(out.size(), 0,
                "Nothing should be written to the stream when the value is rejected");
    }

    @DataProvider(name = "qbitWrongType")
    private Object[][] qbitWrongType() {
        // Values that are neither a Java array nor a List: a String, boxed scalars of the element
        // type, and a Map. None of these can represent a QBit(E, N) vector.
        return new Object[][] {
                {"not-a-vector"},
                {3.14f},
                {42d},
                {newMap("k", "v")},
        };
    }

    @Test
    public void testQBitSerializationAcceptsExactDimensionAndMatchesArray() throws Exception {
        float[] vec = {1f, -2f, 3.5f, 4f, 5f, 6f, 7f, 8f};

        ByteArrayOutputStream qbitOut = new ByteArrayOutputStream();
        SerializerUtils.serializeData(qbitOut, vec, ClickHouseColumn.of("vec", "QBit(Float32, 8)"));

        // A correctly-sized QBit passes validation and is serialized byte-for-byte identically to
        // Array(element_type), which is the wire contract the reader relies on.
        ByteArrayOutputStream arrayOut = new ByteArrayOutputStream();
        SerializerUtils.serializeData(arrayOut, vec, ClickHouseColumn.of("vec", "Array(Float32)"));
        Assert.assertEquals(qbitOut.toByteArray(), arrayOut.toByteArray());
    }

    @Test
    public void testQBitSerializationRejectsNull() {
        // A QBit has a fixed dimension, so a null value cannot satisfy it. A top-level null
        // non-nullable QBit is already rejected by RowBinaryFormatSerializer.writeValuePreamble, but a
        // QBit nested inside a Tuple/Map/Array is serialized through serializeNestedData, which does
        // NOT route a non-nullable element through that preamble. Without an explicit guard the null
        // would delegate to the Array serializer and be written as a zero-length vector (var-int 0),
        // desynchronizing the RowBinary stream and corrupting the following columns. Writing into a
        // byte sink so any (wrongly) emitted payload would be observable.
        ClickHouseColumn column = ClickHouseColumn.of("vec", "QBit(Float32, 8)");
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        IllegalArgumentException ex = Assert.expectThrows(IllegalArgumentException.class,
                () -> SerializerUtils.serializeData(out, null, column));
        Assert.assertTrue(ex.getMessage().contains("vec"),
                "Message should name the column: " + ex.getMessage());
        Assert.assertTrue(ex.getMessage().contains("null"),
                "Message should state the value cannot be null: " + ex.getMessage());
        Assert.assertEquals(out.size(), 0,
                "Nothing should be written to the stream when a null QBit is rejected");
    }

    @Test
    public void testQBitNestedInTupleRejectsNullElement() throws Exception {
        // Exercises the production-reachable path for the null guard: a non-nullable QBit nested in a
        // Tuple is written through serializeNestedData, which does NOT apply the top-level
        // writeValuePreamble null-into-non-nullable check to a non-nullable element. Without the guard
        // in serializeQBitData the null element would be written as a zero-length vector (var-int 0),
        // desynchronizing the stream and corrupting the rest of the row.
        ClickHouseColumn tuple = ClickHouseColumn.of("t", "Tuple(QBit(Float32, 8))");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        List<Object> tupleValue = Arrays.asList((Object) null);

        IllegalArgumentException ex = Assert.expectThrows(IllegalArgumentException.class,
                () -> SerializerUtils.serializeData(out, tupleValue, tuple));
        Assert.assertTrue(ex.getMessage().contains("cannot be null"),
                "Message should explain the null QBit is rejected: " + ex.getMessage());
        Assert.assertEquals(out.size(), 0,
                "Nothing should be written when the nested null QBit element is rejected");
    }

    @Test
    public void testDynamicTypeTagRejectsQBit() {
        // A QBit type tag inside a Dynamic/Variant/JSON column must be encoded as
        // 0x36 <element_type_encoding> <var_uint dimension> to round-trip with
        // BinaryStreamReader.readDynamicData. The client never infers a QBit from a Java value
        // (valueToColumnForDynamicType only yields Array/Map/scalar types), so this write path is
        // unreachable through the public API; reject it explicitly rather than fall through to the
        // switch default and emit a bare 0x36 tag that the reader cannot parse (which would
        // desynchronize the RowBinary stream). Reading a server-sent QBit inside a Dynamic column
        // IS supported (see BinaryStreamReader.readDynamicData / testQBitInDynamicColumn).
        ClickHouseColumn qbit = ClickHouseColumn.of("v", "QBit(Float32, 8)");
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> SerializerUtils.writeDynamicTypeTag(out, qbit));
        Assert.assertTrue(ex.getMessage().contains("QBit"),
                "Message should name QBit: " + ex.getMessage());
        Assert.assertEquals(out.size(), 0,
                "No tag bytes should be written when a QBit Dynamic tag is rejected");
    }

    @DataProvider(name = "simpleAggregateFunctionDynamicTypes")
    private Object[][] simpleAggregateFunctionDynamicTypes() {
        return new Object[][] {
                {"SimpleAggregateFunction(sum, UInt64)"},
                {"SimpleAggregateFunction(anyLast, Nullable(String))"},
                {"SimpleAggregateFunction(groupArrayArray, Array(UInt64))"},
        };
    }

    @Test(dataProvider = "simpleAggregateFunctionDynamicTypes")
    public void testDynamicTypeTagRejectsSimpleAggregateFunction(String typeName) {
        ClickHouseColumn column = ClickHouseColumn.of("v", typeName);
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> SerializerUtils.writeDynamicTypeTag(out, column));
        Assert.assertTrue(ex.getMessage().contains(ClickHouseDataType.SimpleAggregateFunction.name()),
                "Message should name the rejected type: " + ex.getMessage());
        Assert.assertEquals(out.size(), 0,
                "No tag bytes should be written when the type tag is rejected");
    }

    @DataProvider(name = "nestedSimpleAggregateFunctionDynamicTypes")
    private Object[][] nestedSimpleAggregateFunctionDynamicTypes() {
        return new Object[][] {
                // The Array and Map arms recurse into writeDynamicTypeTag for the element, key and
                // value types, so the rejection must hold in each of those positions too.
                {"Array(SimpleAggregateFunction(sum, UInt64))"},
                {"Array(Array(SimpleAggregateFunction(sum, UInt64)))"},
                {"Map(String, SimpleAggregateFunction(sum, UInt64))"},
                {"Map(SimpleAggregateFunction(anyLast, String), UInt64)"},
        };
    }

    @Test(dataProvider = "nestedSimpleAggregateFunctionDynamicTypes")
    public void testDynamicTypeTagRejectsNestedSimpleAggregateFunction(String typeName) {
        ClickHouseColumn column = ClickHouseColumn.of("v", typeName);

        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> SerializerUtils.writeDynamicTypeTag(new ByteArrayOutputStream(), column));
        Assert.assertTrue(ex.getMessage().contains(ClickHouseDataType.SimpleAggregateFunction.name()),
                "Message should name the rejected type: " + ex.getMessage());
    }

    @Test
    public void testDynamicTypeTagKeepsAggregateFunctionRejectionMessage() {
        // AggregateFunction has no binary tag assigned, so it is rejected earlier by the binTag == -1
        // branch and keeps its own message.
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> SerializerUtils.writeDynamicTypeTag(out, ClickHouseColumn.of("v", "AggregateFunction(uniq, UInt64)")));
        Assert.assertEquals(ex.getMessage(),
                "Type AggregateFunction serialization is not supported for Dynamic column");
        Assert.assertEquals(out.size(), 0,
                "No tag bytes should be written when the type tag is rejected");
    }

    @DataProvider(name = "unchangedDynamicTypeTags")
    private Object[][] unchangedDynamicTypeTags() {
        return new Object[][] {
                {"UInt64", new byte[] {0x04}},
                {"String", new byte[] {0x15}},
                {"Array(UInt64)", new byte[] {0x1E, 0x04}},
                {"Nullable(String)", new byte[] {0x23, 0x15}},
        };
    }

    @Test(dataProvider = "unchangedDynamicTypeTags")
    public void testDynamicTypeTagUnaffectedBySimpleAggregateFunctionRejection(String typeName, byte[] expected)
            throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.writeDynamicTypeTag(out, ClickHouseColumn.of("v", typeName));
        Assert.assertEquals(out.toByteArray(), expected);
    }

    @Test
    public void testQBitReadRejectsWrongDimension() throws Exception {
        // Over RowBinary a QBit(Float32, 8) is a var-int element count followed by that many floats.
        // Craft a stream whose element count (3) does NOT match the declared dimension (8) by
        // serializing an Array(Float32) of 3 elements, then read it back AS a QBit(Float32, 8). The
        // read must reject the mismatch — a defensive, symmetric counterpart to the write-side
        // dimension check (serializeQBitData) — rather than return a wrong-length vector. (The read
        // itself cannot misalign the stream: readArray consumes exactly the length-prefixed count.)
        float[] threeElements = {1f, 2f, 3f};
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, threeElements, ClickHouseColumn.of("vec", "Array(Float32)"));

        ClickHouseColumn qbit = ClickHouseColumn.of("vec", "QBit(Float32, 8)");
        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> newReader(out.toByteArray()).readValue(qbit));
        // readValue wraps a read-side failure, so the dimension detail is carried on the cause.
        Throwable detail = ex.getCause() != null ? ex.getCause() : ex;
        Assert.assertTrue(detail.getMessage().contains("vec"),
                "Message should name the column: " + detail.getMessage());
        Assert.assertTrue(detail.getMessage().contains("8"),
                "Message should state the expected dimension: " + detail.getMessage());
    }

    @DataProvider(name = "dynamicDecimalTypeInference")
    public Object[][] dynamicDecimalTypeInference() {
        return new Object[][]{
                // value, inferred width, inferred scale. The width must hold integerDigits + scale,
                // and the scale is kept as wide as the width allows (maxScale - integerDigits).
                {new BigDecimal("0.5"), ClickHouseDataType.Decimal32, 9},                 // sub-1, unchanged
                {new BigDecimal("19.99"), ClickHouseDataType.Decimal32, 7},               // integer part 2
                {new BigDecimal("-19.99"), ClickHouseDataType.Decimal32, 7},              // sign is irrelevant
                {new BigDecimal("1000"), ClickHouseDataType.Decimal32, 5},                // integer, scale 0
                {new BigDecimal("1E3"), ClickHouseDataType.Decimal32, 5},                 // negative scale (-3)
                {new BigDecimal("0"), ClickHouseDataType.Decimal32, 8},
                {new BigDecimal("1.23456789"), ClickHouseDataType.Decimal32, 8},          // required precision == 9 boundary
                {new BigDecimal("0.0123456789"), ClickHouseDataType.Decimal64, 18},       // scale 10 > Decimal32 max
                {new BigDecimal("123456789.123456789"), ClickHouseDataType.Decimal64, 9},
                {new BigDecimal("0.00012345678901234567"), ClickHouseDataType.Decimal128, 38}, // scale 20 > Decimal64 max
                {new BigDecimal("12345678901234567890.12345678901234567890"), ClickHouseDataType.Decimal256, 56}, // 20 int + 20 frac
                {new BigDecimal("0.12345678901234567890123456789012345678901"), ClickHouseDataType.Decimal256, 76}, // scale 41
                // Numerically-zero values whose implied width exceeds Decimal256 still fit: zero rounds
                // to zero at any scale with no loss, so they map to the widest band, not a rejection.
                {new BigDecimal("0E-77"), ClickHouseDataType.Decimal256, 76},             // zero, scale 77 > max scale
                {new BigDecimal("0E+100"), ClickHouseDataType.Decimal256, 0},             // zero, 101 integer digits > max
                {new BigDecimal(BigInteger.ZERO, Integer.MAX_VALUE), ClickHouseDataType.Decimal256, 76}, // zero, maximal scale
        };
    }

    @Test(dataProvider = "dynamicDecimalTypeInference")
    public void testValueToColumnForDynamicTypeSizesDecimal(BigDecimal value, ClickHouseDataType expectedType, int expectedScale) {
        ClickHouseColumn column = SerializerUtils.valueToColumnForDynamicType(value);
        Assert.assertEquals(column.getDataType(), expectedType);
        Assert.assertEquals(column.getScale(), expectedScale);
    }

    @DataProvider(name = "oversizedDecimalValues")
    public Object[][] oversizedDecimalValues() {
        return new Object[][]{
                // Non-zero values that genuinely exceed Decimal256: fail loudly, never truncate. The
                // zero-fits-any-width relaxation must NOT let these through — they carry real digits.
                {new BigDecimal(BigInteger.TEN.pow(76))},  // 10^76: 77 integer digits, one past the width
                {new BigDecimal(BigInteger.ONE, 77)},      // 1E-77: scale 77, one past the max scale
        };
    }

    @Test(dataProvider = "oversizedDecimalValues")
    public void testValueToColumnForDynamicTypeRejectsOversizedDecimal(BigDecimal value) {
        Assert.assertThrows(ClientException.class,
                () -> SerializerUtils.valueToColumnForDynamicType(value));
    }

    @DataProvider(name = "dynamicValuesThatContainThemselves")
    public Object[][] dynamicValuesThatContainThemselves() {
        Object[] array = new Object[1];
        array[0] = array;
        List<Object> list = new ArrayList<>();
        list.add(list);
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("self", map);
        Object[] arrayInList = new Object[1];
        List<Object> listInArray = new ArrayList<>();
        arrayInList[0] = listInArray;
        listInArray.add(arrayInList);
        Map<String, Object> outerMap = new LinkedHashMap<>();
        Map<String, Object> innerMap = new LinkedHashMap<>();
        outerMap.put("inner", innerMap);
        innerMap.put("outer", outerMap);
        // Test reports print the parameters, and two maps that hold each other cannot be printed,
        // so each value is passed as a supplier.
        return new Object[][]{
                {(Supplier<?>) () -> array, Object[].class},
                {(Supplier<?>) () -> list, ArrayList.class},
                {(Supplier<?>) () -> map, LinkedHashMap.class},
                {(Supplier<?>) () -> arrayInList, Object[].class},
                {(Supplier<?>) () -> outerMap, LinkedHashMap.class},
                {(Supplier<?>) () -> Collections.singletonList(array), Object[].class},
                {(Supplier<?>) () -> Collections.singletonMap("map", map), LinkedHashMap.class},
        };
    }

    @Test(dataProvider = "dynamicValuesThatContainThemselves", timeOut = 10000)
    public void testValueToColumnForDynamicTypeRejectsValueThatContainsItself(Supplier<?> value, Class<?> repeatedClass) {
        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> SerializerUtils.valueToColumnForDynamicType(value.get()));
        Assert.assertEquals(ex.getMessage(),
                "Cannot serialize " + repeatedClass + " into a Dynamic column because it contains itself");
    }

    @DataProvider(name = "dynamicValuesWithSharedContainers")
    public Object[][] dynamicValuesWithSharedContainers() {
        Object[] array = {1};
        List<Integer> list = Arrays.asList(1, 2);
        Object[] arrayOfEmptyArray = {new Object[0]};
        Map<String, Integer> map = new LinkedHashMap<>();
        map.put("a", 1);
        Map<Map<String, Integer>, Map<String, Integer>> mapOfMaps = new LinkedHashMap<>();
        mapOfMaps.put(map, map);
        return new Object[][]{
                {new Object[]{array, array}, "Array(Array(Int32))"},
                {Arrays.asList(list, list), "Array(Array(Int32))"},
                // The shared array is read twice before a value is found
                {new Object[]{new Object[]{new Object[]{1}}, arrayOfEmptyArray, arrayOfEmptyArray}, "Array(Array(Array(Int32)))"},
                {mapOfMaps, "Map(Map(String, Int32), Map(String, Int32))"},
        };
    }

    @Test(dataProvider = "dynamicValuesWithSharedContainers")
    public void testValueToColumnForDynamicTypeAcceptsSharedContainers(Object value, String expectedType) {
        Assert.assertEquals(SerializerUtils.valueToColumnForDynamicType(value).getOriginalTypeName(), expectedType);
    }

    @Test(dataProvider = "nonNullableEnumTypes")
    public void testNullIntoNonNullableEnumThrowsIllegalArgument(String typeName) {
        ClickHouseColumn column = ClickHouseColumn.of("bs_flag", typeName);

        IllegalArgumentException ex = Assert.expectThrows(IllegalArgumentException.class,
                () -> SerializerUtils.serializeData(new ByteArrayOutputStream(), null, column));
        String message = ex.getMessage();
        Assert.assertTrue(message.contains("Cannot write NULL into non-nullable Enum column"),
                "Unexpected message: " + message);
        Assert.assertTrue(message.contains("bs_flag"),
                "Message should name the offending column: " + message);
        Assert.assertTrue(message.contains(typeName),
                "Message should include the enum type: " + message);
    }

    @DataProvider(name = "nonNullableEnumTypes")
    private Object[][] nonNullableEnumTypes() {
        return new Object[][] {
                {"Enum8('B' = 1, 'S' = 2)"},
                {"Enum16('B' = 1, 'S' = 2)"},
        };
    }

    @Test
    public void testEnumSerializationUnaffectedByNullGuard() throws Exception {
        // A Nullable(Enum) with null still takes the early null-marker path and never reaches
        // enum serialization, so a single null-marker byte is written.
        ByteArrayOutputStream nullableOut = new ByteArrayOutputStream();
        SerializerUtils.serializeData(nullableOut, null,
                ClickHouseColumn.of("v", "Nullable(Enum8('B' = 1, 'S' = 2))"));
        Assert.assertEquals(nullableOut.toByteArray(), new byte[] {1});

        // A present value in a non-nullable Enum column still serializes to its mapped numeric value.
        ByteArrayOutputStream valueOut = new ByteArrayOutputStream();
        SerializerUtils.serializeData(valueOut, "S", ClickHouseColumn.of("v", "Enum8('B' = 1, 'S' = 2)"));
        Assert.assertEquals(valueOut.toByteArray(), new byte[] {2});
    }

    @Test(dataProvider = "nestedNullableData")
    public void testNestedNullableRoundTrip(String typeName, Object value) throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("v", typeName);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, value, column);

        Object actual = newReader(out.toByteArray()).readValue(column);
        Assert.assertEquals(normalize(actual), normalize(value));
    }

    @DataProvider(name = "nestedNullableData")
    private Object[][] nestedNullableData() throws Exception {
        UUID uuid = UUID.fromString("61f0c404-5cb3-11e7-907b-a6006ad3dba0");
        InetAddress ipv4 = InetAddress.getByName("1.2.3.4");
        return new Object[][] {
                // Each present Nullable element sits in the MIDDLE of the schema: a non-nullable
                // leading column, the Nullable, then a trailing non-nullable Float64. If the
                // present-marker byte is dropped, every following byte shifts and the trailing
                // Float64 reads a wrong value, so a faulty serialization is detected positionally
                // rather than only by running out of bytes. The assertion compares the whole row.
                {"Tuple(Int32, Nullable(String), Float64)", Arrays.asList(7, "opt", 9.5d)},
                {"Tuple(Int32, Nullable(FixedString(3)), Float64)", Arrays.asList(7, "abc", 9.5d)},
                {"Tuple(Int32, Nullable(Int8), Float64)", Arrays.asList(7, (byte) -5, 9.5d)},
                {"Tuple(Int32, Nullable(UInt8), Float64)", Arrays.asList(7, (short) 200, 9.5d)},
                {"Tuple(Int32, Nullable(Int16), Float64)", Arrays.asList(7, (short) -1600, 9.5d)},
                {"Tuple(Int32, Nullable(UInt16), Float64)", Arrays.asList(7, 40000, 9.5d)},
                {"Tuple(Int32, Nullable(Int32), Float64)", Arrays.asList(7, 42, 9.5d)},
                {"Tuple(Int32, Nullable(UInt32), Float64)", Arrays.asList(7, 4_000_000_000L, 9.5d)},
                {"Tuple(Int32, Nullable(Int64), Float64)", Arrays.asList(7, -64L, 9.5d)},
                {"Tuple(Int32, Nullable(UInt64), Float64)", Arrays.asList(7, BigInteger.valueOf(64), 9.5d)},
                {"Tuple(Int32, Nullable(Float32), Float64)", Arrays.asList(7, 1.5f, 9.5d)},
                {"Tuple(Int32, Nullable(Float64), Float64)", Arrays.asList(7, 2.5d, 9.5d)},
                {"Tuple(Int32, Nullable(Bool), Float64)", Arrays.asList(7, true, 9.5d)},
                {"Tuple(Int32, Nullable(UUID), Float64)", Arrays.asList(7, uuid, 9.5d)},
                {"Tuple(Int32, Nullable(Date), Float64)", Arrays.asList(7, LocalDate.of(2021, 2, 3), 9.5d)},
                {"Tuple(Int32, Nullable(Decimal64(4)), Float64)", Arrays.asList(7, new BigDecimal("1.2345"), 9.5d)},
                {"Tuple(Int32, Nullable(IPv4), Float64)", Arrays.asList(7, ipv4, 9.5d)},

                // A Tuple value given as a Java array (not a List) takes the other branch of
                // serializeTupleData, which is routed through the same nested-marker path, for
                // both a present value and a null.
                {"Tuple(Int32, Nullable(String), Float64)", new Object[] {7, "opt", 9.5d}},
                {"Tuple(Int32, Nullable(String), Float64)", new Object[] {7, null, 9.5d}},

                // The Map value path: the Nullable map value sits between the key and a trailing
                // Float64, so a dropped value-marker misaligns the float.
                {"Tuple(Int32, Map(String, Nullable(String)), Float64)", Arrays.asList(7, newMap("k", "v"), 9.5d)},
                {"Tuple(Int32, Map(String, Nullable(Int32)), Float64)", Arrays.asList(7, newMap("k", 32), 9.5d)},
                {"Tuple(Int32, Map(String, Nullable(Float64)), Float64)", Arrays.asList(7, newMap("k", 2.5d), 9.5d)},
                {"Tuple(Int32, Map(String, Nullable(UUID)), Float64)", Arrays.asList(7, newMap("k", uuid), 9.5d)},

                // Null elements/values still serialize a single null-marker byte; the trailing
                // Float64 confirms the following data stays aligned.
                {"Tuple(Int32, Nullable(String), Float64)", Arrays.asList(7, null, 9.5d)},
                {"Tuple(Int32, Nullable(Int32), Nullable(String), Float64)", Arrays.asList(7, null, null, 9.5d)},
                {"Tuple(Int32, Map(String, Nullable(String)), Float64)", Arrays.asList(7, newMap("k", null), 9.5d)},

                // Containers compose: marker handling threads through nested Tuple/Map/Array,
                // including Array(Tuple(Nullable)) which is how Nested columns are encoded. A
                // trailing Float64 after each nested container detects misalignment.
                {"Array(Tuple(Int32, Nullable(String), Float64))",
                        Arrays.asList(Arrays.asList(7, "a", 9.5d), Arrays.asList(7, null, 8.5d))},
                {"Tuple(String, Map(String, Nullable(Int32)), Float64)",
                        Arrays.asList("id", newMap("k1", 7, "k2", null), 9.5d)},
                {"Tuple(Array(Nullable(Int32)), Float64)", Arrays.asList(Arrays.asList(1, null, 3), 9.5d)},

                // Contrast: non-nullable nested elements must keep serializing without a marker,
                // so these rows round-trip identically with or without the fix.
                {"Tuple(Int32, String, Float64)", Arrays.asList(7, "tail", 9.5d)},
                {"Tuple(Int32, Map(String, String), Float64)", Arrays.asList(7, newMap("k", "v"), 9.5d)},
        };
    }

    @Test(dataProvider = "rowBinaryTypeData")
    public void testRowBinaryTypeRoundTrip(String typeName, Object value) throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("v", typeName);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, value, column);

        Object actual = newReader(out.toByteArray()).readValue(column);
        Assert.assertEquals(normalize(actual), normalize(value));
    }

    @Test(dataProvider = "simpleAggregateFunctionData")
    public void testSimpleAggregateFunctionRoundTrip(String typeName, Object value) throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("v", typeName);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, value, column);

        Object actual = newReader(out.toByteArray()).readValue(column);
        Assert.assertEquals(normalize(actual), normalize(value));
    }

    @DataProvider(name = "rowBinaryTypeData")
    private Object[][] rowBinaryTypeData() {
        return new Object[][] {
                // A Nested(...) column has the same RowBinary layout as Array(Tuple(...)): a
                // var-uint row count followed by that many tuples. Two rows detect a wrong count
                // or a dropped field byte, which would shift every following tuple.
                {"Nested(a Int32, b String)",
                        Arrays.asList(Arrays.asList(1, "x"), Arrays.asList(2, "y"))},

                // Same value as arrays instead of Lists: an Object[][] of Object[] rows (a
                // "matrix" array). convertArrayValueToList takes the array branch and each row is
                // serialized by serializeTupleData's array branch, producing the same bytes as the
                // List-shaped case above.
                {"Nested(a Int32, b String)",
                        new Object[][] {{1, "x"}, {2, "y"}}},

                // A Nullable field in the MIDDLE of the nested tuple, with a trailing fixed-width
                // Float64: a dropped null-marker byte misaligns the Float64 and is caught. The
                // second row exercises the null branch of that field.
                {"Nested(a Int32, b Nullable(String), c Float64)",
                        Arrays.asList(Arrays.asList(7, "opt", 9.5d), Arrays.asList(7, null, 8.5d))},

                // An empty Nested serializes as a zero-length array.
                {"Nested(a Int32, b String)", Arrays.asList()},
        };
    }

    @DataProvider(name = "simpleAggregateFunctionData")
    private Object[][] simpleAggregateFunctionData() {
        return new Object[][] {
                // Top-level SAF columns - the exact shape reported in the bug, reached directly
                // through the serializeData switch's SimpleAggregateFunction case.
                {"SimpleAggregateFunction(sum, UInt64)", BigInteger.valueOf(42)},
                {"SimpleAggregateFunction(anyLast, Nullable(String))", "present"},

                // A SimpleAggregateFunction(func, T) value serializes byte-identically to its
                // underlying type T. Each SAF below sits in the MIDDLE of the schema between a
                // leading Int32 and a trailing Float64, so a dropped or extra byte (such as a
                // wrongly written null-marker) shifts the trailing Float64 and is detected
                // positionally. The assertion compares the whole row.

                // Non-nullable fixed-width underlying: no null-marker byte precedes the value.
                {"Tuple(Int32, SimpleAggregateFunction(sum, UInt64), Float64)",
                        Arrays.asList(7, BigInteger.valueOf(42), 9.5d)},
                // Non-nullable variable-length underlying: still no marker. This is the contrast
                // case - it would misalign if the SAF branch unconditionally wrote a marker.
                {"Tuple(Int32, SimpleAggregateFunction(anyLast, String), Float64)",
                        Arrays.asList(7, "kept", 9.5d)},
                // Nullable underlying, value present: a single present-marker (0x00) precedes it.
                {"Tuple(Int32, SimpleAggregateFunction(anyLast, Nullable(String)), Float64)",
                        Arrays.asList(7, "opt", 9.5d)},
                // Nullable underlying, value null: a single null-marker (0x01) and no value.
                {"Tuple(Int32, SimpleAggregateFunction(anyLast, Nullable(String)), Float64)",
                        Arrays.asList(7, null, 9.5d)},
        };
    }

    // Normalizes Tuple (Object[]) and Array (ArrayValue / List) results to nested Lists so
    // round-tripped values compare structurally regardless of the container representation the
    // reader returns.
    @SuppressWarnings("unchecked")
    private static Object normalize(Object value) {
        if (value instanceof BinaryStreamReader.ArrayValue) {
            return normalizeList(((BinaryStreamReader.ArrayValue) value).asList());
        } else if (value instanceof Object[]) {
            return normalizeList(Arrays.asList((Object[]) value));
        } else if (value instanceof List) {
            return normalizeList((List<Object>) value);
        } else if (value instanceof Map) {
            Map<Object, Object> result = new LinkedHashMap<>();
            ((Map<Object, Object>) value).forEach((k, v) -> result.put(k, normalize(v)));
            return result;
        }
        return value;
    }

    private static List<Object> normalizeList(List<Object> values) {
        List<Object> result = new ArrayList<>(values.size());
        for (Object v : values) {
            result.add(normalize(v));
        }
        return result;
    }

    private static Map<Object, Object> newMap(Object... kv) {
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            map.put(kv[i], kv[i + 1]);
        }
        return map;
    }

    @Test
    public void testReadNestedReadsArrayOfTuples() throws Exception {
        ClickHouseColumn nested = ClickHouseColumn.of("n", "Nested(a String, b Int32)");
        List<ClickHouseColumn> fields = nested.getNestedColumns();

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.writeVarInt(out, 2);
        SerializerUtils.serializeData(out, "x", fields.get(0));
        SerializerUtils.serializeData(out, 1, fields.get(1));
        SerializerUtils.serializeData(out, "y", fields.get(0));
        SerializerUtils.serializeData(out, 2, fields.get(1));

        BinaryStreamReader.ArrayValue array = newReader(out.toByteArray()).readNested(nested);
        Assert.assertEquals(array.length(), 2);
        Assert.assertEquals((Object[]) array.get(0), new Object[]{"x", 1});
        Assert.assertEquals((Object[]) array.get(1), new Object[]{"y", 2});
    }

    @Test
    public void testReadNestedEmpty() throws Exception {
        ClickHouseColumn nested = ClickHouseColumn.of("n", "Nested(a String, b Int32)");

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.writeVarInt(out, 0);

        BinaryStreamReader.ArrayValue array = newReader(out.toByteArray()).readNested(nested);
        Assert.assertEquals(array.length(), 0);
    }

    @Test
    public void testReadValueOnNestedColumnReturnsArrayOfTuples() throws Exception {
        ClickHouseColumn nested = ClickHouseColumn.of("n", "Nested(a String, b Int32)");
        List<ClickHouseColumn> fields = nested.getNestedColumns();

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.writeVarInt(out, 1);
        SerializerUtils.serializeData(out, "only", fields.get(0));
        SerializerUtils.serializeData(out, 42, fields.get(1));

        Object value = newReader(out.toByteArray()).readValue(nested);
        Assert.assertTrue(value instanceof BinaryStreamReader.ArrayValue,
                "Nested column must read back as an ArrayValue");
        BinaryStreamReader.ArrayValue array = (BinaryStreamReader.ArrayValue) value;
        Assert.assertEquals(array.length(), 1);
        Assert.assertEquals((Object[]) array.get(0), new Object[]{"only", 42});
    }

    @Test
    public void testWriteFixedStringBytesPadsShorterValue() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.writeFixedStringBytes(out, new byte[]{1, 2}, 5);
        Assert.assertEquals(out.toByteArray(), new byte[]{1, 2, 0, 0, 0});
    }

    @Test
    public void testWriteFixedStringBytesWritesExactLength() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.writeFixedStringBytes(out, new byte[]{1, 2, 3}, 3);
        Assert.assertEquals(out.toByteArray(), new byte[]{1, 2, 3});
    }

    @Test
    public void testWriteFixedStringBytesEmptyValueIsAllPadding() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.writeFixedStringBytes(out, new byte[0], 3);
        Assert.assertEquals(out.toByteArray(), new byte[]{0, 0, 0});
    }

    @Test
    public void testWriteFixedStringBytesRejectsValueLongerThanLength() {
        Assert.assertThrows(IllegalArgumentException.class,
                () -> SerializerUtils.writeFixedStringBytes(new ByteArrayOutputStream(),
                        new byte[]{1, 2, 3, 4}, 3));
    }

    // stringValueToString / stringValueToByteArray are invoked from the bytecode generated for POJO setters.
    // They are exercised end-to-end in StringValueTests, but these unit tests pin every input branch directly
    // so the behaviour is locked in even if the set of column types that reach them is extended later.

    @Test
    public void testStringValueToStringPassesThroughNull() {
        Assert.assertNull(SerializerUtils.stringValueToString(null));
    }

    @Test
    public void testStringValueToStringDecodesStringValue() {
        StringValue value = new StringValue("héllo".getBytes(StandardCharsets.UTF_8));
        Assert.assertEquals(SerializerUtils.stringValueToString(value), "héllo");
    }

    @Test
    public void testStringValueToStringReturnsPlainStringAsIs() {
        String value = "plain";
        Assert.assertSame(SerializerUtils.stringValueToString(value), value);
    }

    @Test
    public void testStringValueToByteArrayPassesThroughNull() {
        Assert.assertNull(SerializerUtils.stringValueToByteArray(null));
    }

    @Test
    public void testStringValueToByteArrayPreservesStringValueBytes() {
        // Non-UTF-8 bytes must survive without re-encoding.
        byte[] binary = {(byte) 0xDE, (byte) 0xAD, (byte) 0x00, (byte) 0xBE, (byte) 0xEF};
        StringValue value = new StringValue(binary);
        Assert.assertEquals(SerializerUtils.stringValueToByteArray(value), binary);
    }

    @Test
    public void testStringValueToByteArrayEncodesStringAsUtf8() {
        Assert.assertEquals(SerializerUtils.stringValueToByteArray("héllo"),
                "héllo".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    public void testStringValueToByteArrayPassesThroughByteArray() {
        // This is the branch that lets future string-backed columns (e.g. Array(UInt8)) reuse the helper:
        // a value that is already a byte[] must be returned unchanged, not re-wrapped or copied.
        byte[] bytes = {1, 2, 3};
        Assert.assertSame(SerializerUtils.stringValueToByteArray(bytes), bytes);
    }

    @Test(dataProvider = "nonArrayValuesForArrayColumns", expectedExceptions = ClientException.class)
    public void testSerializeArrayDataRejectsNonArrayValue(String typeName, Object value) throws Exception {
        SerializerUtils.serializeData(new ByteArrayOutputStream(), value, ClickHouseColumn.of("v", typeName));
    }

    @DataProvider(name = "nonArrayValuesForArrayColumns")
    private Object[][] nonArrayValuesForArrayColumns() {
        return new Object[][] {
                {"Array(String)", "not-an-array"},
                {"Array(UInt32)", 42},
                {"Array(Array(String))", "not-an-array"},
                {"Ring", "not-an-array"},
                {"LineString", "not-an-array"},
                {"MultiPoint", "not-an-array"},
                {"Polygon", "not-an-array"},
                {"MultiLineString", "not-an-array"},
                {"MultiPolygon", "not-an-array"},
        };
    }

    @Test
    public void testSerializeArrayDataWritesNothingBeforeRejecting() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, 1, ClickHouseColumn.of("id", "UInt32"));
        int afterId = out.size();

        Assert.assertThrows(ClientException.class, () ->
                SerializerUtils.serializeData(out, "not-an-array", ClickHouseColumn.of("val", "Array(String)")));

        Assert.assertEquals(out.size(), afterId);
    }

    @Test
    public void testSerializeArrayDataKeepsFollowingColumnAligned() throws Exception {
        ClickHouseColumn id = ClickHouseColumn.of("id", "UInt32");
        ClickHouseColumn val = ClickHouseColumn.of("val", "Array(String)");
        ClickHouseColumn tail = ClickHouseColumn.of("tail", "String");

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, 1, id);
        SerializerUtils.serializeData(out, Arrays.asList("a", "b"), val);
        SerializerUtils.serializeData(out, "TAIL", tail);

        BinaryStreamReader reader = newReader(out.toByteArray());
        reader.readValue(id);
        reader.readValue(val);
        Assert.assertEquals(reader.readValue(tail), "TAIL");
    }

    @Test
    public void testSerializeArrayDataWritesEmptyLengthForNull() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.serializeData(out, null, ClickHouseColumn.of("v", "Array(String)"));

        Assert.assertEquals(out.toByteArray(), new byte[] {0});
    }

    private void assertCustomGeoTypeTag(String typeName) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SerializerUtils.writeDynamicTypeTag(out, ClickHouseColumn.of("v", typeName));

        ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
        Assert.assertEquals(in.read(), ClickHouseDataType.CUSTOM_TYPE_BIN_TAG & 0xFF);
        Assert.assertEquals(BinaryStreamReader.readString(in), typeName);
    }
}
