package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.format.BinaryStreamUtils;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.TimeZone;

import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class BinaryStreamReaderTests {

    private ZoneId tzLAX;
    private ZoneId tzBER;

    @BeforeClass
    void beforeClass() {
        tzLAX = ZoneId.of("America/Los_Angeles");
        tzBER = ZoneId.of("Europe/Berlin");
    }

    @Test
    public void testCachedByteAllocator() {
        BinaryStreamReader.CachingByteBufferAllocator allocator = new BinaryStreamReader.CachingByteBufferAllocator();

        for (int i = 0; i < 6; i++) {
            int size = (int) Math.pow(2, i);
            byte[] firstAllocation = allocator.allocate(size);
            byte[] nextAllocation = allocator.allocate(size);
            Assert.assertTrue(firstAllocation == nextAllocation, "Should be the same buffer for size " + size);
        }

        for (int i = 6; i < 16; i++) {
            int size = (int) Math.pow(2, i);
            byte[] firstAllocation = allocator.allocate(size);
            byte[] nextAllocation = allocator.allocate(size);
            Assert.assertNotSame(firstAllocation, nextAllocation);
        }
    }

    @Test(dataProvider = "dateTestData")
    void readDateZonedDateTimeNoTimeZone(ZonedDateTime zdt, ZoneId writeTZ, ZoneId readTZ,
        ZonedDateTime expectedZDT) throws IOException
    {
        /*
         * Date is number of days since 1970-01-01 (unsigned)
         * ... The date value is stored without the time zone.
         */

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SerializerUtils.writeDate(baos, zdt, writeTZ);
        byte[] bytes = baos.toByteArray();
        Assert.assertEquals(
            BinaryStreamReader.readDate(
                new ByteArrayInputStream(bytes),
                bytes,
                TimeZone.getTimeZone(readTZ)),
            expectedZDT);
    }

    @Test(dataProvider = "dateTestData")
    void readDateOffsetDateTimeNoTimeZone(ZonedDateTime zdt, ZoneId writeTZ, ZoneId readTZ,
        ZonedDateTime expectedZDT) throws IOException
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SerializerUtils.writeDate(baos, zdt.toOffsetDateTime(), writeTZ);
        byte[] bytes = baos.toByteArray();
        Assert.assertEquals(
            BinaryStreamReader.readDate(
                new ByteArrayInputStream(bytes),
                bytes,
                TimeZone.getTimeZone(readTZ)).toOffsetDateTime(),
            expectedZDT.toOffsetDateTime());
    }

    @DataProvider(name = "dateTestData")
    private Object[][] provideDateTestData() {
        ZonedDateTime zdtLAX = ZonedDateTime.of(
            2025, 7, 20, 22, 23, 1, 232323232, tzLAX);
        ZonedDateTime zdtBER = zdtLAX.withZoneSameInstant(tzBER);
        return new Object[][] {
            // no conversion at all
            { zdtLAX, tzLAX, tzLAX, zdtLAX.truncatedTo(ChronoUnit.DAYS) },

            // write using Berlin local date -> next day
            { zdtLAX, tzBER, tzBER, zdtLAX.plusDays(1L).withZoneSameLocal(tzBER)
                .truncatedTo(ChronoUnit.DAYS) },

            // read using different time zone: local date same as original
            { zdtLAX, tzLAX, tzBER, zdtLAX.withZoneSameLocal(tzBER)
                .truncatedTo(ChronoUnit.DAYS) },

            // write using different time zone: local date same as original
            { zdtBER, tzLAX, tzBER, zdtLAX.withZoneSameLocal(tzBER)
                .truncatedTo(ChronoUnit.DAYS) }
        };

    }

    @Test(dataProvider = "dateTimeTestData")
    void readDateTime32ZonedDateTime(ZonedDateTime zdt, ZoneId writeTZ, ZoneId readTZ,
        ZonedDateTime expectedZDT) throws IOException
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SerializerUtils.writeDateTime32(baos, zdt, writeTZ);
        byte[] bytes = baos.toByteArray();
        Assert.assertEquals(
            BinaryStreamReader.readDateTime32(
                new ByteArrayInputStream(bytes),
                bytes,
                TimeZone.getTimeZone(readTZ)),
            expectedZDT.truncatedTo(ChronoUnit.SECONDS));
    }

    @Test(dataProvider = "dateTimeTestData")
    void readDateTime32OffsetDateTime(ZonedDateTime zdt, ZoneId writeTZ, ZoneId readTZ,
        ZonedDateTime expectedZDT) throws IOException
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SerializerUtils.writeDateTime32(baos, zdt.toOffsetDateTime(), writeTZ);
        byte[] bytes = baos.toByteArray();
        Assert.assertEquals(
            BinaryStreamReader.readDateTime32(
                new ByteArrayInputStream(bytes),
                bytes,
                TimeZone.getTimeZone(readTZ)).toOffsetDateTime(),
            expectedZDT.toOffsetDateTime().truncatedTo(ChronoUnit.SECONDS));
    }

    @Test(dataProvider = "dateTimeTestData")
    void readDateTime32Instant(ZonedDateTime zdt, ZoneId writeTZ, ZoneId readTZ,
        ZonedDateTime expectedZDT) throws IOException
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SerializerUtils.writeDateTime32(baos, zdt.toInstant(), writeTZ);
        byte[] bytes = baos.toByteArray();
        Assert.assertEquals(
            BinaryStreamReader.readDateTime32(
                new ByteArrayInputStream(bytes),
                bytes,
                TimeZone.getTimeZone(readTZ)),
            expectedZDT.truncatedTo(ChronoUnit.SECONDS));
    }

    @Test(dataProvider = "dateTimeTestData")
    void readDateTime64Instant(ZonedDateTime zdt, ZoneId writeTZ, ZoneId readTZ,
        ZonedDateTime expectedZDT) throws IOException
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SerializerUtils.writeDateTime64(baos, zdt.toInstant(), 9, writeTZ);
        byte[] bytes = baos.toByteArray();
        Assert.assertEquals(
            BinaryStreamReader.readDateTime64(
                new ByteArrayInputStream(bytes),
                bytes,
                9,
                TimeZone.getTimeZone(readTZ)),
            expectedZDT);
    }

    @DataProvider(name = "dateTimeTestData")
    private Object[][] provideDateTimeTestData() {
        ZonedDateTime zdtLAX = ZonedDateTime.of(
            2025, 7, 20, 22, 23, 1, 232323232, tzLAX);
        ZonedDateTime zdtBER = zdtLAX.withZoneSameInstant(tzBER);
        return new Object[][] {
            { zdtLAX, tzLAX, tzLAX, zdtLAX },
            { zdtLAX, tzBER, tzLAX, zdtLAX },
            { zdtLAX, tzLAX, tzBER, zdtBER },
            { zdtBER, tzLAX, tzBER, zdtBER }
        };
    }

    @Test
    public void testArrayValue() throws Exception {
        BinaryStreamReader.ArrayValue array = new BinaryStreamReader.ArrayValue(int.class, 10);

        for (int i = 0; i < array.length(); i++) {
            array.set(i, i);
        }

        int[] array1 = (int[]) array.getArray();
        Object[] array2 = array.getArrayOfObjects();
        Assert.assertEquals(array1.length, array2.length);
    }

    @Test(dataProvider = "emptyArrayComponentTypes")
    public void testEmptyArrayComponentType(String columnType, Class<?> componentType) throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("v", columnType);

        ByteArrayOutputStream row = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(row, 0);
        BinaryStreamUtils.writeInt32(row, 7);
        BinaryStreamReader rowReader = binaryReader(row.toByteArray());
        BinaryStreamReader.ArrayValue fromRow = (BinaryStreamReader.ArrayValue) rowReader.readValue(column);
        Assert.assertEquals(fromRow.getArray().getClass().getComponentType(), componentType, columnType);
        Assert.assertEquals(rowReader.readValue(ClickHouseColumn.of("trail", "Int32")), Integer.valueOf(7));
    }

    @DataProvider(name = "emptyArrayComponentTypes")
    public static Object[][] emptyArrayComponentTypes() {
        return new Object[][] {
                {"Array(Int32)", int.class},
                {"Array(Nullable(Int32))", int.class},
                {"Array(Nullable(Float64))", double.class},
                {"Array(Nullable(String))", String.class},
                {"Array(Nullable(UInt64))", long.class},
                {"Array(Nullable(DateTime64(6, 'UTC')))", LocalDateTime.class},
                {"Array(Variant(Int32, String))", List.class},
        };
    }

    @Test
    public void testReadArrayOfNullableTuple() throws Exception {
        ClickHouseColumn leadColumn = ClickHouseColumn.of("lead", "Int32");
        ClickHouseColumn arrayColumn = ClickHouseColumn.of(
                "v", "Array(Nullable(Tuple(months Int32, days Int32, nanos Int64)))");
        ClickHouseColumn trailColumn = ClickHouseColumn.of("trail", "Int64");

        ByteArrayOutputStream row = new ByteArrayOutputStream();
        BinaryStreamUtils.writeInt32(row, 1);
        BinaryStreamUtils.writeVarInt(row, 3);
        row.write(0);
        BinaryStreamUtils.writeInt32(row, 1);
        BinaryStreamUtils.writeInt32(row, 30);
        BinaryStreamUtils.writeInt64(row, 500L);
        row.write(1);
        row.write(0);
        BinaryStreamUtils.writeInt32(row, 4);
        BinaryStreamUtils.writeInt32(row, 5);
        BinaryStreamUtils.writeInt64(row, 6L);
        BinaryStreamUtils.writeInt64(row, 777L);

        BinaryStreamReader reader = binaryReader(row.toByteArray());
        Assert.assertEquals(reader.readValue(leadColumn), Integer.valueOf(1));

        BinaryStreamReader.ArrayValue array =
                (BinaryStreamReader.ArrayValue) reader.readValue(arrayColumn);
        Assert.assertEquals(array.getArray().getClass().getComponentType(), Object.class);
        Assert.assertEquals((Object[]) array.get(0), new Object[] {1, 30, 500L});
        Assert.assertNull(array.get(1));
        Assert.assertEquals((Object[]) array.get(2), new Object[] {4, 5, 6L});

        Assert.assertEquals(reader.readValue(trailColumn), Long.valueOf(777L));
    }

    @Test
    public void testDynamicSimpleAggregateFunctionConsumesWholeTypeEncoding() throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(ClickHouseDataType.SimpleAggregateFunction.getBinTag());
        BinaryStreamUtils.writeString(baos, "sum");
        BinaryStreamUtils.writeVarInt(baos, 0);
        BinaryStreamUtils.writeVarInt(baos, 1);
        baos.write(ClickHouseDataType.UInt64.getBinTag());
        BinaryStreamUtils.writeUnsignedInt64(baos, 42);
        BinaryStreamUtils.writeInt32(baos, 4242);

        BinaryStreamReader reader = new BinaryStreamReader(
                new ByteArrayInputStream(baos.toByteArray()),
                TimeZone.getTimeZone("UTC"),
                null,
                new BinaryStreamReader.CachingByteBufferAllocator(),
                false,
                null,
                false);

        Assert.assertEquals(reader.readValue(ClickHouseColumn.of("v", "Dynamic")), BigInteger.valueOf(42));
        Assert.assertEquals(reader.readValue(ClickHouseColumn.of("guard", "Int32")), Integer.valueOf(4242));
    }

    @Test(expectedExceptions = ClientException.class)
    public void testDynamicParameterizedSimpleAggregateFunctionRejected() throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(ClickHouseDataType.SimpleAggregateFunction.getBinTag());
        BinaryStreamUtils.writeString(baos, "sum");
        BinaryStreamUtils.writeVarInt(baos, 1);

        BinaryStreamReader reader = new BinaryStreamReader(
                new ByteArrayInputStream(baos.toByteArray()),
                TimeZone.getTimeZone("UTC"),
                null,
                new BinaryStreamReader.CachingByteBufferAllocator(),
                false,
                null,
                false);

        reader.readValue(ClickHouseColumn.of("v", "Dynamic"));
    }

    @Test
    public void testReadNullVariantReturnsNull() throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("v", "Variant(Int32, String)");
        BinaryStreamReader reader = new BinaryStreamReader(
                new ByteArrayInputStream(new byte[]{(byte) 0xFF}),
                TimeZone.getTimeZone("UTC"),
                null,
                new BinaryStreamReader.CachingByteBufferAllocator(),
                false,
                null,
                false);

        Assert.assertNull(reader.readValue(column));
    }

    // Native-format QBit column payloads captured from ClickHouse 26.5.1 (the block header stripped,
    // leaving the Tuple(FixedString) bit-plane bytes readQBitNative consumes) paired with the vector the
    // server encoded. Pins the decode against the server's real layout as a unit test, because the QBit
    // integration tests skip on the coverage build's older server.
    @DataProvider(name = "qbitNativeGoldenBytes")
    public static Object[][] qbitNativeGoldenBytes() {
        return new Object[][] {
                {"Float32 dim 3", "QBit(Float32, 3)", 1,
                        "0206010101010101010404000000000000000000000000000000000000000000",
                        false, new Object[] {new float[] {1f, -2f, 3.5f}}},
                {"Float32 dim 8 (full single-byte plane)", "QBit(Float32, 8)", 1,
                        "02fe010101010181796454000000000000000000000000000000000000000000",
                        false, new Object[] {new float[] {1f, -2f, 3.5f, 4f, 5f, 6f, 7f, 8f}}},
                {"Float32 dim 10 (two-byte plane, partial last byte)", "QBit(Float32, 10)", 1,
                        "02aa03fe000100010001000100010381007900640254010000000000000000000000000000000000000000000000000000000000000000000000000000000000",
                        false, new Object[] {new float[] {1f, -2f, 3.5f, -4f, 5f, -6f, 7f, -8f, 9f, -10f}}},
                {"Float32 dim 1", "QBit(Float32, 1)", 1,
                        "0001000000000100000001000100010000000000000000000000000000000000",
                        false, new Object[] {new float[] {42.5f}}},
                {"Float64 dim 3 (64 bit planes)", "QBit(Float64, 3)", 1,
                        "02060101010101010101010104040000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
                        true, new Object[] {new double[] {1d, -2d, 3.5d}}},
                {"BFloat16 dim 8 (16 bit planes)", "QBit(BFloat16, 8)", 1,
                        "00fe01010101e1995500000000000000",
                        false, new Object[] {new float[] {1f, 2f, 4f, 8f, 16f, 32f, 64f, 128f}}},
                {"Float32 dim 3, three rows (column-major slicing)", "QBit(Float32, 3)", 3,
                        "000000060707010000010000010000010000010000010006010701040401000201000004000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
                        false, new Object[] {
                                new float[] {1f, 2f, 3f}, new float[] {4f, 5f, 6f}, new float[] {7f, 8f, 9f}}},
        };
    }

    @Test(dataProvider = "qbitNativeGoldenBytes")
    public void testReadQBitNativeDecodesGoldenBytes(String label, String columnType, int nRows,
            String columnDataHex, boolean isDouble, Object[] expectedRows) throws Exception {
        List<Object> rows = qbitReader(fromHex(columnDataHex))
                .readQBitNative(ClickHouseColumn.of("vec", columnType), nRows);

        Assert.assertEquals(rows.size(), nRows, label);
        for (int r = 0; r < nRows; r++) {
            Object vector = ((BinaryStreamReader.ArrayValue) rows.get(r)).getArray();
            if (isDouble) {
                Assert.assertEquals((double[]) vector, (double[]) expectedRows[r], label + " row " + r);
            } else {
                Assert.assertEquals((float[]) vector, (float[]) expectedRows[r], label + " row " + r);
            }
        }
    }

    // Int8 and strided QBit(element_type, dimension, stride) column payloads captured from ClickHouse 26.10. A strided
    // column has the bit planes of each stride group in turn, each plane ceil(stride / 8) bytes per row.
    @DataProvider(name = "qbitNativeInt8AndStridedGoldenBytes")
    public static Object[][] qbitNativeInt8AndStridedGoldenBytes() {
        float[] f32Row0 = new float[16];
        float[] f32Row1 = new float[16];
        byte[] int8Strided = new byte[16];
        for (int j = 0; j < 16; j++) {
            f32Row0[j] = j;
            f32Row1[j] = j + 100;
            int8Strided[j] = (byte) (j - 8);
        }
        return new Object[][] {
                {"Int8 dim 5 (8 bit planes)", "QBit(Int8, 5)", 1, "0a06060606060605",
                        new Object[] {new byte[] {1, -2, 127, -128, 0}}},
                {"Int8 dim 16 stride 8 (2 groups)", "QBit(Int8, 16, 8)", 1, "fffffffffff0ccaa0000000000f0ccaa",
                        new Object[] {int8Strided}},
                {"Float32 dim 16 stride 8, two rows (2 groups, column-major slicing)", "QBit(Float32, 16, 8)", 2,
                        "0000fcff020002000200020002ff0200f2ffc8ffa00000f0000f00cc00aa0000000000000000"
                                + "00000000000000000000000000000000000000000000000000000000ffff000000000000000000ff"
                                + "ff0000fff0ffccf0aa0f000f00cc00aa000000000000000000000000000000000000000000000000"
                                + "00000000000000000000",
                        new Object[] {f32Row0, f32Row1}},
        };
    }

    @Test(dataProvider = "qbitNativeInt8AndStridedGoldenBytes")
    public void testReadQBitNativeDecodesInt8AndStridedGoldenBytes(String label, String columnType, int nRows,
            String columnDataHex, Object[] expectedRows) throws Exception {
        List<Object> rows = qbitReader(fromHex(columnDataHex))
                .readQBitNative(ClickHouseColumn.of("vec", columnType), nRows);

        Assert.assertEquals(rows.size(), nRows, label);
        for (int r = 0; r < nRows; r++) {
            Assert.assertEquals(((BinaryStreamReader.ArrayValue) rows.get(r)).getArray(), expectedRows[r],
                    label + " row " + r);
        }
    }

    // Strides that the server does not allow: one that does not divide the dimension, and ones that are smaller
    // than the dimension and not a multiple of 8.
    @DataProvider(name = "qbitStridesNotAllowed")
    public static Object[][] qbitStridesNotAllowed() {
        return new Object[][] {
                {"QBit(Float32, 12, 8)"},
                {"QBit(Float32, 4, 2)"},
                {"QBit(Int8, 16, 4)"},
                {"QBit(Float64, 24, 12)"},
        };
    }

    @Test(dataProvider = "qbitStridesNotAllowed")
    public void testReadQBitNativeRejectsStrideThatServerDoesNotAllow(String columnType) {
        ClickHouseColumn column = ClickHouseColumn.of("vec", columnType);
        // The stream has enough zero bytes for every plane, so only the stride check can fail the read.
        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> qbitReader(new byte[4096]).readQBitNative(column, 1));
        Assert.assertTrue(ex.getMessage().contains("stride"), columnType + ": " + ex.getMessage());
    }

    @Test
    public void testReadQBitNativeDecodesSpecialFloatValues() throws Exception {
        // NaN, +Inf, -Inf and -0.0 must survive the bit-plane transpose bit-for-bit.
        float[] vector = (float[]) ((BinaryStreamReader.ArrayValue) qbitReader(fromHex(
                "0c07070707070707070100000000000000000000000000000000000000000000"))
                .readQBitNative(ClickHouseColumn.of("vec", "QBit(Float32, 4)"), 1).get(0)).getArray();

        float[] expected = {Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, -0.0f};
        Assert.assertEquals(vector.length, expected.length);
        for (int j = 0; j < expected.length; j++) {
            Assert.assertEquals(Float.floatToRawIntBits(vector[j]), Float.floatToRawIntBits(expected[j]),
                    "element " + j);
        }
    }

    @Test
    public void testReadQBitNativeRejectsUnsupportedElementType() {
        // readQBitNative reconstructs only the Int8, BFloat16, Float32 and Float64 element types; another
        // element type is rejected by its own guard (the Native reader also filters these earlier), which
        // fires before any read.
        ClickHouseColumn column = ClickHouseColumn.of("vec", "QBit(Int16, 3)");
        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> qbitReader(new byte[0]).readQBitNative(column, 1));
        Assert.assertTrue(ex.getMessage().contains("Float32"),
                "Expected an unsupported-element-type message, got: " + ex.getMessage());
    }

    @Test
    public void testReadQBitNativeRejectsIntOverflowPlaneSize() {
        // nRows * ceil(dimension/8) per bit plane must not overflow a 32-bit int; the reader rejects it
        // before allocating or reading, so an empty stream is sufficient (200000 -> 25000 bytes/plane,
        // 90000 rows -> 2_250_000_000 bytes > Integer.MAX_VALUE).
        ClickHouseColumn column = ClickHouseColumn.of("vec", "QBit(Float32, 200000)");
        ClientException ex = Assert.expectThrows(ClientException.class,
                () -> qbitReader(new byte[0]).readQBitNative(column, 90000));
        Assert.assertTrue(ex.getMessage().contains("too large"),
                "Expected an overflow rejection message, got: " + ex.getMessage());
    }

    @Test
    public void testDynamicDecimalKeepsPrecisionAndScaleInsideArray() throws Exception {
        // 0x2x <precision> <scale>: the precision and the scale belong to the type, so a parent
        // encoding (here Array) must keep them, otherwise the value is read back unscaled.
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(ClickHouseDataType.Array.getBinTag());
        baos.write(ClickHouseDataType.Decimal64.getBinTag());
        BinaryStreamUtils.writeInt8(baos, 18); // precision
        BinaryStreamUtils.writeInt8(baos, 4); // scale
        BinaryStreamUtils.writeVarInt(baos, 2);
        BinaryStreamUtils.writeInt64(baos, 12500);
        BinaryStreamUtils.writeInt64(baos, -35000);
        BinaryStreamUtils.writeInt32(baos, 4242);

        BinaryStreamReader reader = dynamicReader(baos);
        Object[] values = ((BinaryStreamReader.ArrayValue) reader.readValue(ClickHouseColumn.of("v", "Dynamic"))).getArrayOfObjects();
        Assert.assertEquals(values, new Object[]{new BigDecimal("1.2500"), new BigDecimal("-3.5000")});
        Assert.assertEquals(reader.readValue(ClickHouseColumn.of("guard", "Int32")), Integer.valueOf(4242));
    }

    @Test
    public void testDynamicEnum8KeepsConstantsAndReadsThemSigned() throws Exception {
        // The constants belong to the type as well, and an Enum8 constant is a signed byte.
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(ClickHouseDataType.Array.getBinTag());
        baos.write(ClickHouseDataType.Enum8.getBinTag());
        BinaryStreamUtils.writeVarInt(baos, 2);
        BinaryStreamUtils.writeString(baos, "a'b");
        BinaryStreamUtils.writeInt8(baos, -1);
        BinaryStreamUtils.writeString(baos, "c");
        BinaryStreamUtils.writeInt8(baos, 2);
        BinaryStreamUtils.writeVarInt(baos, 2);
        BinaryStreamUtils.writeInt8(baos, -1);
        BinaryStreamUtils.writeInt8(baos, 2);
        BinaryStreamUtils.writeInt32(baos, 4242);

        BinaryStreamReader reader = dynamicReader(baos);
        Object[] values = ((BinaryStreamReader.ArrayValue) reader.readValue(ClickHouseColumn.of("v", "Dynamic"))).getArrayOfObjects();
        assertEnumValue(values[0], "a'b", -1);
        assertEnumValue(values[1], "c", 2);
        Assert.assertEquals(reader.readValue(ClickHouseColumn.of("guard", "Int32")), Integer.valueOf(4242));
    }

    @Test
    public void testDynamicEnum16TakesConstantWidthFromTag() throws Exception {
        // The width of a constant is defined by the tag (Enum16 -> Int16), not by the number of
        // constants: an Enum16 with less than 128 constants desynchronizes the stream otherwise.
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(ClickHouseDataType.Array.getBinTag());
        baos.write(ClickHouseDataType.Enum16.getBinTag());
        BinaryStreamUtils.writeVarInt(baos, 2);
        BinaryStreamUtils.writeString(baos, "a");
        BinaryStreamUtils.writeInt16(baos, -1000);
        BinaryStreamUtils.writeString(baos, "b");
        BinaryStreamUtils.writeInt16(baos, 2000);
        BinaryStreamUtils.writeVarInt(baos, 1);
        BinaryStreamUtils.writeInt16(baos, -1000);
        BinaryStreamUtils.writeInt32(baos, 4242);

        BinaryStreamReader reader = dynamicReader(baos);
        Object[] values = ((BinaryStreamReader.ArrayValue) reader.readValue(ClickHouseColumn.of("v", "Dynamic"))).getArrayOfObjects();
        assertEnumValue(values[0], "a", -1000);
        Assert.assertEquals(reader.readValue(ClickHouseColumn.of("guard", "Int32")), Integer.valueOf(4242));
    }

    @Test
    public void testDynamicNestedConsumesElementTypeEncodings() throws Exception {
        // Nested is encoded as a named tuple: every element name is followed by the type encoding
        // of that element, which has to be consumed as well - including the parameters of that
        // element type (here the precision and the scale of the decimal).
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(ClickHouseDataType.Nested.getBinTag());
        BinaryStreamUtils.writeVarInt(baos, 2);
        BinaryStreamUtils.writeString(baos, "a");
        baos.write(ClickHouseDataType.Decimal64.getBinTag());
        BinaryStreamUtils.writeInt8(baos, 18); // precision
        BinaryStreamUtils.writeInt8(baos, 4); // scale
        BinaryStreamUtils.writeString(baos, "b");
        baos.write(ClickHouseDataType.String.getBinTag());
        BinaryStreamUtils.writeVarInt(baos, 1);
        BinaryStreamUtils.writeInt64(baos, 12500);
        BinaryStreamUtils.writeString(baos, "x");
        BinaryStreamUtils.writeInt32(baos, 4242);

        BinaryStreamReader reader = dynamicReader(baos);
        Object[] rows = ((BinaryStreamReader.ArrayValue) reader.readValue(ClickHouseColumn.of("v", "Dynamic"))).getArrayOfObjects();
        Assert.assertEquals(rows.length, 1);
        Assert.assertEquals((Object[]) rows[0], new Object[]{new BigDecimal("1.2500"), "x"});
        Assert.assertEquals(reader.readValue(ClickHouseColumn.of("guard", "Int32")), Integer.valueOf(4242));
    }

    @Test
    public void testDynamicVariantIsNotWrappedTwice() throws Exception {
        // A variant rebuilt as Variant(Variant(...)) has a single element, so the discriminator
        // selects the wrong alternative.
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        baos.write(ClickHouseDataType.Array.getBinTag());
        baos.write(ClickHouseDataType.Variant.getBinTag());
        BinaryStreamUtils.writeVarInt(baos, 2);
        baos.write(ClickHouseDataType.Int32.getBinTag());
        baos.write(ClickHouseDataType.String.getBinTag());
        BinaryStreamUtils.writeVarInt(baos, 2);
        BinaryStreamUtils.writeInt8(baos, 1); // discriminator of String
        BinaryStreamUtils.writeString(baos, "a");
        BinaryStreamUtils.writeInt8(baos, 0); // discriminator of Int32
        BinaryStreamUtils.writeInt32(baos, 1);
        BinaryStreamUtils.writeInt32(baos, 4242);

        BinaryStreamReader reader = dynamicReader(baos);
        Object[] values = ((BinaryStreamReader.ArrayValue) reader.readValue(ClickHouseColumn.of("v", "Dynamic"))).getArrayOfObjects();
        Assert.assertEquals(values, new Object[]{"a", 1});
        Assert.assertEquals(reader.readValue(ClickHouseColumn.of("guard", "Int32")), Integer.valueOf(4242));
    }

    private static void assertEnumValue(Object actual, String expectedName, int expectedValue) {
        BinaryStreamReader.EnumValue value = (BinaryStreamReader.EnumValue) actual;
        Assert.assertEquals(value.getName(), expectedName);
        Assert.assertEquals(value.intValue(), expectedValue);
    }

    private static BinaryStreamReader dynamicReader(ByteArrayOutputStream columnData) {
        return new BinaryStreamReader(new ByteArrayInputStream(columnData.toByteArray()),
                TimeZone.getTimeZone("UTC"), null, new BinaryStreamReader.CachingByteBufferAllocator(),
                false, null, false);
    }

    private static BinaryStreamReader binaryReader(byte[] data) {
        return new BinaryStreamReader(new ByteArrayInputStream(data), TimeZone.getTimeZone("UTC"),
                null, new BinaryStreamReader.CachingByteBufferAllocator(), false, null, false);
    }

    private static BinaryStreamReader qbitReader(byte[] columnData) {
        return new BinaryStreamReader(new ByteArrayInputStream(columnData), TimeZone.getTimeZone("UTC"),
                null, new BinaryStreamReader.CachingByteBufferAllocator(), false, null, false);
    }

    private static byte[] fromHex(String hex) {
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
