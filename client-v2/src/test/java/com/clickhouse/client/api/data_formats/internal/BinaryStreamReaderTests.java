package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.format.BinaryStreamUtils;
import com.sun.management.ThreadMXBean;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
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

    @DataProvider(name = "truncatedHugeStringLengths")
    public static Object[][] truncatedHugeStringLengths() {
        return new Object[][] {
                {Integer.MAX_VALUE},
                {1 << 30},
        };
    }

    @Test(dataProvider = "truncatedHugeStringLengths")
    public void testTruncatedHugeStringReadThrowsEofWithoutLargeAllocation(int claimedLength) throws Exception {
        ByteArrayOutputStream prefixedOut = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(prefixedOut, claimedLength);
        prefixedOut.write(new byte[] {'a', 'b'});
        byte[] prefixed = prefixedOut.toByteArray();
        byte[] truncatedPayload = new byte[] {'a', 'b'};

        assertBoundedAllocation(() -> Assert.expectThrows(EOFException.class,
                () -> BinaryStreamReader.readNBytes(new ByteArrayInputStream(truncatedPayload), claimedLength)));
        assertBoundedAllocation(() -> Assert.expectThrows(EOFException.class,
                () -> BinaryStreamReader.readString(new ByteArrayInputStream(prefixed))));
        assertBoundedAllocation(() -> Assert.expectThrows(EOFException.class,
                () -> binaryReader(prefixed).readString()));
        assertBoundedAllocation(() -> Assert.expectThrows(EOFException.class,
                () -> binaryReader(prefixed).readStringValue()));

        ClickHouseColumn fixedStringColumn = ClickHouseColumn.of("s", "FixedString(" + claimedLength + ")");
        assertBoundedAllocation(() -> Assert.expectThrows(EOFException.class,
                () -> binaryReader(truncatedPayload).readValue(fixedStringColumn)));
        assertBoundedAllocation(() -> Assert.expectThrows(EOFException.class,
                () -> binaryReader(truncatedPayload, true).readValue(fixedStringColumn)));
    }

    @DataProvider(name = "stringReadLengths")
    public static Object[][] stringReadLengths() {
        return new Object[][] {
                {0},
                {5},
                {1024},
                {1025},
                {65536},
                {65537},
                {200000},
        };
    }

    @Test(dataProvider = "stringReadLengths")
    public void testReadStringAndBytesAcrossSizeBoundaries(int length) throws Exception {
        byte[] payload = new byte[length];
        for (int i = 0; i < length; i++) {
            payload[i] = (byte) ('a' + (i % 26));
        }
        String expected = new String(payload, StandardCharsets.UTF_8);

        ByteArrayOutputStream prefixedOut = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(prefixedOut, length);
        prefixedOut.write(payload);
        BinaryStreamUtils.writeInt32(prefixedOut, 0x12345678);
        byte[] prefixed = prefixedOut.toByteArray();

        BinaryStreamReader reader = binaryReader(chunkedStream(prefixed, 1000), false);
        Assert.assertEquals(reader.readString(), expected);
        Assert.assertEquals(reader.readIntLE(), 0x12345678);

        BinaryStreamReader valueReader = binaryReader(chunkedStream(prefixed, 1000), true);
        Assert.assertEquals(valueReader.readStringValue().toByteArray(), payload);
        Assert.assertEquals(valueReader.readIntLE(), 0x12345678);

        InputStream staticIn = chunkedStream(prefixed, 1000);
        Assert.assertEquals(BinaryStreamReader.readString(staticIn), expected);
        Assert.assertEquals(BinaryStreamReader.readIntLE(staticIn, new byte[4]), 0x12345678);

        ByteArrayOutputStream rawOut = new ByteArrayOutputStream();
        rawOut.write(payload);
        BinaryStreamUtils.writeInt32(rawOut, 0x12345678);
        InputStream rawIn = chunkedStream(rawOut.toByteArray(), 1000);
        Assert.assertEquals(BinaryStreamReader.readNBytes(rawIn, length), payload);
        Assert.assertEquals(BinaryStreamReader.readIntLE(rawIn, new byte[4]), 0x12345678);
    }

    @Test
    public void testReadNBytesRejectsNegativeLength() {
        Assert.expectThrows(IllegalArgumentException.class,
                () -> BinaryStreamReader.readNBytes(new ByteArrayInputStream(new byte[0]), -1));
    }

    private static void assertBoundedAllocation(Runnable action) {
        java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        if (bean instanceof ThreadMXBean && ((ThreadMXBean) bean).isThreadAllocatedMemorySupported()
                && ((ThreadMXBean) bean).isThreadAllocatedMemoryEnabled()) {
            ThreadMXBean sunBean = (ThreadMXBean) bean;
            long threadId = Thread.currentThread().getId();
            long before = sunBean.getThreadAllocatedBytes(threadId);
            action.run();
            long allocated = sunBean.getThreadAllocatedBytes(threadId) - before;
            Assert.assertTrue(allocated < 4 * 1024 * 1024,
                    "Expected bounded allocation (< 4 MiB) on truncated stream, allocated " + allocated + " bytes");
        } else {
            action.run();
        }
    }

    private static InputStream chunkedStream(byte[] data, int maxChunk) {
        return new FilterInputStream(new ByteArrayInputStream(data)) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                return super.read(b, off, Math.min(len, maxChunk));
            }
        };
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
        return binaryReader(data, false);
    }

    private static BinaryStreamReader binaryReader(byte[] data, boolean binaryStringSupport) {
        return binaryReader(new ByteArrayInputStream(data), binaryStringSupport);
    }

    private static BinaryStreamReader binaryReader(InputStream input, boolean binaryStringSupport) {
        return new BinaryStreamReader(input, TimeZone.getTimeZone("UTC"),
                null, new BinaryStreamReader.CachingByteBufferAllocator(), false, null, binaryStringSupport);
    }
}
