package com.clickhouse.client.api.data_formats.stream;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.internal.CompressedBlockInputStream;
import com.clickhouse.client.api.internal.CompressedBlockOutputStream;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.format.BinaryStreamUtils;
import net.jpountz.lz4.LZ4Factory;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class RowBinaryPrimitiveReaderTest extends BaseIntegrationTest {

    private static final LZ4Factory LZ4_FACTORY = LZ4Factory.fastestInstance();

    private Client client;

    private interface Read {
        Object from(RowBinaryPrimitiveReader in) throws IOException;
    }

    @BeforeClass(groups = {"integration"})
    public void setUp() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        client = new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isCloud())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .build();
    }

    @AfterClass(groups = {"integration"})
    public void tearDown() {
        client.close();
    }

    @DataProvider(name = "wireValues")
    public static Object[][] wireValues() throws Exception {
        Map<String, Integer> map = new LinkedHashMap<>();
        map.put("a", 1);
        map.put("b", 2);
        return new Object[][] {
                {"toInt8(-8)", "Int8", (Read) RowBinaryPrimitiveReader::readByte, (byte) -8},
                {"true", "Bool", (Read) RowBinaryPrimitiveReader::readByte, (byte) 1},
                {"CAST('b' AS Enum8('a' = 1, 'b' = -2))", "Enum8('b' = -2, 'a' = 1)",
                        (Read) RowBinaryPrimitiveReader::readByte, (byte) -2},
                {"toUInt8(200)", "UInt8", (Read) RowBinaryPrimitiveReader::readUnsignedByte, (short) 200},
                {"toInt16(-300)", "Int16", (Read) RowBinaryPrimitiveReader::readShortLE, (short) -300},
                {"CAST('y' AS Enum16('x' = 1, 'y' = -1000))", "Enum16('y' = -1000, 'x' = 1)",
                        (Read) RowBinaryPrimitiveReader::readShortLE, (short) -1000},
                {"toUInt16(65000)", "UInt16", (Read) RowBinaryPrimitiveReader::readUnsignedShortLE, 65000},
                {"toDate('2024-02-29')", "Date", (Read) RowBinaryPrimitiveReader::readUnsignedShortLE,
                        (int) LocalDate.of(2024, 2, 29).toEpochDay()},
                {"toInt32(-70000)", "Int32", (Read) RowBinaryPrimitiveReader::readIntLE, -70000},
                {"toDate32('1900-01-01')", "Date32", (Read) RowBinaryPrimitiveReader::readIntLE,
                        (int) LocalDate.of(1900, 1, 1).toEpochDay()},
                {"toDecimal32('-123.45', 2)", "Decimal(9, 2)", (Read) RowBinaryPrimitiveReader::readIntLE, -12345},
                {"toUInt32(4000000000)", "UInt32", (Read) RowBinaryPrimitiveReader::readUnsignedIntLE, 4000000000L},
                {"toDateTime('2024-02-29 12:34:56', 'UTC')", "DateTime('UTC')",
                        (Read) RowBinaryPrimitiveReader::readUnsignedIntLE,
                        LocalDateTime.of(2024, 2, 29, 12, 34, 56).toEpochSecond(ZoneOffset.UTC)},
                {"toIPv4('192.168.1.2')", "IPv4", (Read) RowBinaryPrimitiveReader::readUnsignedIntLE, 0xC0A80102L},
                {"toInt64(-9000000000)", "Int64", (Read) RowBinaryPrimitiveReader::readLongLE, -9000000000L},
                {"toUInt64(18446744073709551615)", "UInt64", (Read) RowBinaryPrimitiveReader::readLongLE, -1L},
                {"toDateTime64('2024-02-29 12:34:56.789', 3, 'UTC')", "DateTime64(3, 'UTC')",
                        (Read) RowBinaryPrimitiveReader::readLongLE,
                        LocalDateTime.of(2024, 2, 29, 12, 34, 56).toEpochSecond(ZoneOffset.UTC) * 1000 + 789},
                {"toDecimal64('-12345.678901', 6)", "Decimal(18, 6)", (Read) RowBinaryPrimitiveReader::readLongLE,
                        -12345678901L},
                {"toUUID('00112233-4455-6677-8899-aabbccddeeff')", "UUID",
                        (Read) in -> new UUID(in.readLongLE(), in.readLongLE()),
                        UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")},
                {"toInt128('-170141183460469231731687303715884105728')", "Int128",
                        (Read) in -> readWords(in, 2, false),
                        new BigInteger("-170141183460469231731687303715884105728")},
                {"toUInt128('340282366920938463463374607431768211455')", "UInt128",
                        (Read) in -> readWords(in, 2, true),
                        new BigInteger("340282366920938463463374607431768211455")},
                {"toDecimal128('-1234567890123456789.123456789', 9)", "Decimal(38, 9)",
                        (Read) in -> readWords(in, 2, false), new BigInteger("-1234567890123456789123456789")},
                {"toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564819968')",
                        "Int256", (Read) in -> readWords(in, 4, false), BigInteger.ONE.shiftLeft(255).negate()},
                {"toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639935')",
                        "UInt256", (Read) in -> readWords(in, 4, true),
                        BigInteger.ONE.shiftLeft(256).subtract(BigInteger.ONE)},
                {"toDecimal256('-12345678901234567890123456789012345678901234567890.123456789', 9)",
                        "Decimal(76, 9)", (Read) in -> readWords(in, 4, false),
                        new BigInteger("-12345678901234567890123456789012345678901234567890123456789")},
                {"toFloat32(1.5)", "Float32", (Read) RowBinaryPrimitiveReader::readFloatLE, 1.5f},
                {"toFloat64(-2.25)", "Float64", (Read) RowBinaryPrimitiveReader::readDoubleLE, -2.25d},
                {"'héllo'", "String", (Read) RowBinaryPrimitiveReaderTest::readString, "héllo"},
                {"toFixedString('ab', 4)", "FixedString(4)",
                        (Read) in -> new String(in.readBytes(4), StandardCharsets.UTF_8), "ab\0\0"},
                {"toIPv6('2001:db8::1')", "IPv6", (Read) in -> InetAddress.getByAddress(in.readBytes(16)),
                        InetAddress.getByName("2001:db8::1")},
                {"CAST(NULL AS Nullable(Int32))", "Nullable(Int32)",
                        (Read) in -> in.readByte() == 1 ? null : in.readIntLE(), null},
                {"CAST(5 AS Nullable(Int32))", "Nullable(Int32)",
                        (Read) in -> in.readByte() == 1 ? null : in.readIntLE(), 5},
                {"CAST([1, 2, 65535] AS Array(UInt16))", "Array(UInt16)",
                        (Read) in -> readItems(in, RowBinaryPrimitiveReader::readUnsignedShortLE),
                        Arrays.asList(1, 2, 65535)},
                {"CAST([NULL, 'a'] AS Array(Nullable(String)))", "Array(Nullable(String))",
                        (Read) in -> readItems(in, item -> item.readByte() == 1 ? null : readString(item)),
                        Arrays.asList(null, "a")},
                {"CAST(map('a', 1, 'b', 2) AS Map(String, Int32))", "Map(String, Int32)", (Read) in -> {
                    Map<String, Integer> items = new LinkedHashMap<>();
                    for (int i = in.readVarInt(); i > 0; i--) {
                        items.put(readString(in), in.readIntLE());
                    }
                    return items;
                }, map},
                {"CAST((7, 'x') AS Tuple(Int32, String))", "Tuple(Int32, String)",
                        (Read) in -> Arrays.<Object>asList(in.readIntLE(), readString(in)),
                        Arrays.<Object>asList(7, "x")},
                {"toLowCardinality('lc')", "LowCardinality(String)", (Read) RowBinaryPrimitiveReaderTest::readString,
                        "lc"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "wireValues")
    public void testReadsWireValue(String expression, String type, Read read, Object expected) throws Exception {
        String sql = "SELECT toInt32(-1) AS head, " + expression + " AS v, toFloat64(2.5) AS tail";
        try (QueryResponse response = client.query(sql).get(30, TimeUnit.SECONDS)) {
            RowBinaryPrimitiveReader in = client.createRowBinaryPrimitiveReader(response);
            Assert.assertEquals(names(in), Arrays.asList("head", "v", "tail"));
            Assert.assertEquals(types(in), Arrays.asList("Int32", type, "Float64"));
            Assert.assertFalse(in.isAtEnd());
            Assert.assertEquals(in.readIntLE(), -1);
            Assert.assertEquals(read.from(in), expected);
            Assert.assertEquals(in.readDoubleLE(), 2.5d);
            Assert.assertTrue(in.isAtEnd());
        }
    }

    @Test(groups = {"integration"})
    public void testResultWithNoRowsHasSchemaAndIsAtEnd() throws Exception {
        try (QueryResponse response = client.query("SELECT toInt32(1) AS a, 'x' AS b WHERE 0")
                .get(30, TimeUnit.SECONDS)) {
            RowBinaryPrimitiveReader in = client.createRowBinaryPrimitiveReader(response);
            Assert.assertEquals(names(in), Arrays.asList("a", "b"));
            Assert.assertEquals(types(in), Arrays.asList("Int32", "String"));
            Assert.assertTrue(in.isAtEnd());
        }
    }

    @Test(groups = {"integration"})
    public void testRejectsResponseOfOtherFormat() throws Exception {
        QuerySettings settings = new QuerySettings().setFormat(ClickHouseFormat.RowBinary);
        try (QueryResponse response = client.query("SELECT 1", settings).get(30, TimeUnit.SECONDS)) {
            Assert.expectThrows(IllegalArgumentException.class, () -> client.createRowBinaryPrimitiveReader(response));
        }
    }

    @DataProvider(name = "buffersAndStreams")
    public static Object[][] buffersAndStreams() {
        // size of the buffer, bytes that the stream gives in one read, what available() of the stream returns
        return new Object[][] {
                {8, 1, Available.ZERO},
                {8, 3, Available.COUNT},
                {8, 2, Available.FLAG},
                {16, 5, Available.ZERO},
                {64, 1000, Available.COUNT},
                {RowBinaryPrimitiveReader.DEFAULT_BUFFER_SIZE, 7, Available.COUNT},
                {RowBinaryPrimitiveReader.DEFAULT_BUFFER_SIZE, Integer.MAX_VALUE, Available.ZERO},
                {RowBinaryPrimitiveReader.DEFAULT_BUFFER_SIZE, Integer.MAX_VALUE, Available.FLAG},
        };
    }

    @Test(dataProvider = "buffersAndStreams")
    public void testReadsValuesSplitBetweenReads(int bufferSize, int pieceSize, Available available)
            throws IOException {
        byte[] text = "héllo wörld, stream reader".getBytes(StandardCharsets.UTF_8);
        int rows = 40;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header("number", "Int8", "text", "String"));
        for (int i = 0; i < rows; i++) {
            BinaryStreamUtils.writeInt8(out, -8);
            BinaryStreamUtils.writeUnsignedInt8(out, 200);
            BinaryStreamUtils.writeInt16(out, -300);
            BinaryStreamUtils.writeUnsignedInt16(out, 65000);
            BinaryStreamUtils.writeInt32(out, -70000 - i);
            BinaryStreamUtils.writeUnsignedInt32(out, 4000000000L);
            BinaryStreamUtils.writeInt64(out, Long.MIN_VALUE + i);
            BinaryStreamUtils.writeFloat32(out, 1.5f);
            BinaryStreamUtils.writeFloat64(out, -2.25d);
            BinaryStreamUtils.writeVarInt(out, 300 + i);
            BinaryStreamUtils.writeString(out, text);
            out.write(text, 0, 3);
        }

        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(
                new PiecewiseStream(out.toByteArray(), pieceSize, available, null), bufferSize);
        Assert.assertEquals(names(in), Arrays.asList("number", "text"));
        for (int i = 0; i < rows; i++) {
            Assert.assertFalse(in.isAtEnd());
            Assert.assertEquals(in.readByte(), (byte) -8);
            Assert.assertEquals(in.readUnsignedByte(), (short) 200);
            Assert.assertEquals(in.readShortLE(), (short) -300);
            Assert.assertEquals(in.readUnsignedShortLE(), 65000);
            Assert.assertEquals(in.readIntLE(), -70000 - i);
            Assert.assertEquals(in.readUnsignedIntLE(), 4000000000L);
            Assert.assertEquals(in.readLongLE(), Long.MIN_VALUE + i);
            Assert.assertEquals(in.readFloatLE(), 1.5f);
            Assert.assertEquals(in.readDoubleLE(), -2.25d);
            Assert.assertEquals(in.readVarInt(), 300 + i);
            Assert.assertEquals(in.readBytes(in.readVarInt()), text);
            byte[] destination = new byte[5];
            in.readBytes(destination, 1, 3);
            Assert.assertEquals(destination, new byte[] {0, text[0], text[1], text[2], 0});
        }
        Assert.assertTrue(in.isAtEnd());
        Assert.assertTrue(in.isAtEnd());
    }

    @Test
    public void testAsksStreamWithCountOfHeldBytesOnlyForHeldOrNeededBytes() throws IOException {
        byte[] header = header("id", "Int64", "text", "String");
        byte[] text = new byte[100_000];
        Arrays.fill(text, (byte) 'x');
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header);
        BinaryStreamUtils.writeInt64(out, 1);
        BinaryStreamUtils.writeString(out, text);
        BinaryStreamUtils.writeInt64(out, 2);

        // A value starts in one piece of 1000 bytes and ends in the next piece. The text is longer than the buffer.
        PiecewiseStream stream = new PiecewiseStream(out.toByteArray(), 1000, Available.COUNT, null);
        stream.neededBytes = header.length;
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(stream);
        stream.neededBytes = Long.BYTES;
        Assert.assertEquals(in.readLongLE(), 1);
        stream.neededBytes = 3;
        int length = in.readVarInt();
        stream.neededBytes = length;
        Assert.assertEquals(in.readBytes(length), text);
        stream.neededBytes = Long.BYTES;
        Assert.assertEquals(in.readLongLE(), 2);
        stream.neededBytes = 1;
        Assert.assertTrue(in.isAtEnd());
        Assert.assertEquals(stream.largestRequestBeyondHeldAndNeeded, 0);
    }

    @DataProvider(name = "streamsWithNoCountOfHeldBytes")
    public static Object[][] streamsWithNoCountOfHeldBytes() {
        return new Object[][] {{Available.ZERO}, {Available.FLAG}};
    }

    @Test(dataProvider = "streamsWithNoCountOfHeldBytes")
    public void testAsksStreamWithNoCountOfHeldBytesForFullBuffer(Available available) throws IOException {
        int rows = 1000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header("id", "Int64"));
        for (int i = 0; i < rows; i++) {
            BinaryStreamUtils.writeInt64(out, i);
        }

        PiecewiseStream stream = new PiecewiseStream(out.toByteArray(), Integer.MAX_VALUE, available, null);
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(stream, 1024);
        for (int i = 0; i < rows; i++) {
            Assert.assertEquals(in.readLongLE(), i);
        }
        Assert.assertTrue(in.isAtEnd());
        // 8010 bytes come in reads of the free bytes of the buffer of 1024 bytes, not in one read for each value.
        Assert.assertTrue(stream.reads <= 12, "The reader read " + stream.reads + " times from the stream");
    }

    @DataProvider(name = "cutValues")
    public static Object[][] cutValues() {
        return new Object[][] {
                {new byte[0], (Read) RowBinaryPrimitiveReader::readByte},
                {new byte[1], (Read) RowBinaryPrimitiveReader::readShortLE},
                {new byte[3], (Read) RowBinaryPrimitiveReader::readIntLE},
                {new byte[7], (Read) RowBinaryPrimitiveReader::readLongLE},
                {new byte[] {(byte) 0x80}, (Read) RowBinaryPrimitiveReader::readVarInt},
                {new byte[3], (Read) in -> in.readBytes(4)},
                // more bytes than the buffer holds
                {new byte[3], (Read) in -> in.readBytes(2 * RowBinaryPrimitiveReader.DEFAULT_BUFFER_SIZE)},
        };
    }

    @Test(dataProvider = "cutValues")
    public void testEndOfStreamInValueFails(byte[] startOfValue, Read read) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header("v", "Int64"));
        out.write(startOfValue);
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(new ByteArrayInputStream(out.toByteArray()));

        EOFException failure = Assert.expectThrows(EOFException.class, () -> read.from(in));
        Assert.assertSame(Assert.expectThrows(EOFException.class, in::isAtEnd), failure);
        Assert.assertSame(Assert.expectThrows(EOFException.class, in::readByte), failure);
    }

    @Test
    public void testStreamFailureIsKept() throws IOException {
        IOException failure = new IOException("connection reset");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header("v", "Int32"));
        BinaryStreamUtils.writeInt32(out, 1);
        out.write(new byte[] {2, 0});
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(
                new PiecewiseStream(out.toByteArray(), Integer.MAX_VALUE, Available.COUNT, failure));

        Assert.assertEquals(in.readIntLE(), 1);
        Assert.assertSame(Assert.expectThrows(IOException.class, in::readIntLE), failure);
        Assert.assertSame(Assert.expectThrows(IOException.class, in::isAtEnd), failure);
        Assert.assertSame(Assert.expectThrows(IOException.class, in::readByte), failure);
    }

    @DataProvider(name = "cutsOfSecondBlock")
    public static Object[][] cutsOfSecondBlock() {
        // number of bytes of the second compressed block that the stream has: a part of its header of 25 bytes,
        // the header only, the header and a part of the data
        return new Object[][] {{10}, {25}, {30}};
    }

    @Test(dataProvider = "cutsOfSecondBlock")
    public void testCutCompressedBlockIsNotEndOfResult(int bytesOfSecondBlock) throws IOException {
        ByteArrayOutputStream plain = new ByteArrayOutputStream();
        plain.write(header("x", "Int32"));
        for (int i = 0; i < 50; i++) {
            BinaryStreamUtils.writeInt32(plain, i);
        }
        // Blocks of 49 bytes: the first block holds the header of 9 bytes and 10 rows.
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (OutputStream lz4 = new CompressedBlockOutputStream.LZ4OutputStream(compressed,
                LZ4_FACTORY.fastCompressor(), 49)) {
            lz4.write(plain.toByteArray());
        }
        byte[] blocks = compressed.toByteArray();
        int firstBlock = 16 + ByteBuffer.wrap(blocks, 17, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        InputStream cut = new CompressedBlockInputStream(
                new ByteArrayInputStream(Arrays.copyOf(blocks, firstBlock + bytesOfSecondBlock)),
                LZ4_FACTORY.fastDecompressor(), 64 * 1024);

        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(cut);
        for (int i = 0; i < 10; i++) {
            Assert.assertFalse(in.isAtEnd());
            Assert.assertEquals(in.readIntLE(), i);
        }
        IOException failure = Assert.expectThrows(IOException.class, in::isAtEnd);
        Assert.assertFalse(failure instanceof EOFException);
    }

    @DataProvider(name = "varInts")
    public static Object[][] varInts() {
        return new Object[][] {{0}, {1}, {127}, {128}, {16383}, {16384}, {2097151}, {2097152}, {268435455},
                {268435456}, {Integer.MAX_VALUE}};
    }

    @Test(dataProvider = "varInts")
    public void testReadsVarInt(int value) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header("v", "String"));
        BinaryStreamUtils.writeVarInt(out, value);
        BinaryStreamUtils.writeInt8(out, 42);
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(new ByteArrayInputStream(out.toByteArray()));

        Assert.assertEquals(in.readVarInt(), value);
        Assert.assertEquals(in.readByte(), (byte) 42);
        Assert.assertTrue(in.isAtEnd());
    }

    @DataProvider(name = "varIntsOutOfRange")
    public static Object[][] varIntsOutOfRange() {
        return new Object[][] {
                // 2^31
                {new byte[] {(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x08}},
                // more than 5 bytes
                {new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x01}},
        };
    }

    @Test(dataProvider = "varIntsOutOfRange")
    public void testVarIntOutOfRangeFails(byte[] varInt) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header("v", "String"));
        out.write(varInt);
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(new ByteArrayInputStream(out.toByteArray()));

        IOException failure = Assert.expectThrows(IOException.class, in::readVarInt);
        Assert.assertEquals(failure.getMessage(), "VarInt is too large for int");
    }

    @Test
    public void testReadsHeader() throws IOException {
        byte[] header = header("id", "UInt64", "naïve name", "Array(Nullable(String))", "t",
                "Tuple(a Int8, b String)");
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(new ByteArrayInputStream(header), 8);
        Assert.assertEquals(names(in), Arrays.asList("id", "naïve name", "t"));
        Assert.assertEquals(types(in), Arrays.asList("UInt64", "Array(Nullable(String))", "Tuple(a Int8, b String)"));
        Assert.assertTrue(in.isAtEnd());

        for (int length = 1; length < header.length; length++) {
            byte[] cut = Arrays.copyOf(header, length);
            Assert.expectThrows(EOFException.class, () -> new RowBinaryPrimitiveReader(new ByteArrayInputStream(cut)));
        }
        Assert.expectThrows(IllegalArgumentException.class,
                () -> new RowBinaryPrimitiveReader(new ByteArrayInputStream(header("v", "NoSuchType"))));
    }

    @DataProvider(name = "headersThatCannotBeRead")
    public static Object[][] headersThatCannotBeRead() throws IOException {
        byte[] header = header("id", "UInt64");
        return new Object[][] {
                {Arrays.copyOf(header, header.length - 1), EOFException.class},
                {header("v", "NoSuchType"), IllegalArgumentException.class},
        };
    }

    @Test(dataProvider = "headersThatCannotBeRead")
    public void testClientReportsHeaderThatCannotBeRead(byte[] header, Class<?> cause) {
        QueryResponse response = Mockito.mock(QueryResponse.class);
        Mockito.when(response.getFormat()).thenReturn(ClickHouseFormat.RowBinaryWithNamesAndTypes);
        Mockito.when(response.getInputStream()).thenReturn(new ByteArrayInputStream(header));

        try (Client offlineClient = new Client.Builder().addEndpoint("http://localhost:8123")
                .setUsername("default").setPassword("").build()) {
            ClientException failure = Assert.expectThrows(ClientException.class,
                    () -> offlineClient.createRowBinaryPrimitiveReader(response));
            Assert.assertEquals(failure.getCause().getClass(), cause);
        }
    }

    @Test
    public void testStreamWithNoBytesHasNoColumns() throws IOException {
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(new ByteArrayInputStream(new byte[0]));
        Assert.assertTrue(in.getSchema().getColumns().isEmpty());
        Assert.assertTrue(in.isAtEnd());
    }

    @Test
    public void testRejectsInvalidArguments() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header("v", "Int8"));
        out.write(7);
        RowBinaryPrimitiveReader in = new RowBinaryPrimitiveReader(new ByteArrayInputStream(out.toByteArray()));

        Assert.expectThrows(IllegalArgumentException.class, () -> in.readBytes(-1));
        Assert.expectThrows(IndexOutOfBoundsException.class, () -> in.readBytes(new byte[4], 2, 3));
        Assert.expectThrows(IndexOutOfBoundsException.class, () -> in.readBytes(new byte[4], -1, 1));
        Assert.expectThrows(IllegalArgumentException.class,
                () -> new RowBinaryPrimitiveReader(new ByteArrayInputStream(new byte[0]), 7));
        Assert.assertEquals(in.readByte(), (byte) 7);
    }

    private static byte[] header(String... namesAndTypes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(out, namesAndTypes.length / 2);
        for (int offset = 0; offset < 2; offset++) {
            for (int i = offset; i < namesAndTypes.length; i += 2) {
                BinaryStreamUtils.writeString(out, namesAndTypes[i]);
            }
        }
        return out.toByteArray();
    }

    private static List<String> names(RowBinaryPrimitiveReader in) {
        return in.getSchema().getColumns().stream().map(ClickHouseColumn::getColumnName).collect(Collectors.toList());
    }

    private static List<String> types(RowBinaryPrimitiveReader in) {
        return in.getSchema().getColumns().stream().map(ClickHouseColumn::getOriginalTypeName)
                .collect(Collectors.toList());
    }

    private static String readString(RowBinaryPrimitiveReader in) throws IOException {
        return new String(in.readBytes(in.readVarInt()), StandardCharsets.UTF_8);
    }

    private static List<Object> readItems(RowBinaryPrimitiveReader in, Read item) throws IOException {
        List<Object> items = new ArrayList<>();
        for (int i = in.readVarInt(); i > 0; i--) {
            items.add(item.from(in));
        }
        return items;
    }

    // A value of 128 or 256 bits is 2 or 4 words, the low word first.
    private static BigInteger readWords(RowBinaryPrimitiveReader in, int words, boolean unsigned) throws IOException {
        ByteBuffer bigEndian = ByteBuffer.allocate(words * Long.BYTES);
        for (int i = words - 1; i >= 0; i--) {
            bigEndian.putLong(i * Long.BYTES, in.readLongLE());
        }
        return unsigned ? new BigInteger(1, bigEndian.array()) : new BigInteger(bigEndian.array());
    }

    /**
     * What {@link InputStream#available()} of a stream returns: the count of the bytes that the stream holds, 0 at
     * all times, or 1 while the stream has not ended.
     */
    private enum Available { COUNT, ZERO, FLAG }

    /**
     * Gives the data in pieces. Before the first read from a piece the stream holds no bytes; after it, the stream
     * holds the rest of the piece. At the end of the data, the stream ends or throws {@code failure}.
     */
    private static final class PiecewiseStream extends InputStream {

        private final byte[] data;
        private final int pieceSize;
        private final Available available;
        private final IOException failure;

        private int position;
        private int held;
        private int reads;
        // number of bytes that the current value needs; a test sets it
        private int neededBytes = Integer.MAX_VALUE;
        private int largestRequestBeyondHeldAndNeeded;

        PiecewiseStream(byte[] data, int pieceSize, Available available, IOException failure) {
            this.data = data;
            this.pieceSize = pieceSize;
            this.available = available;
            this.failure = failure;
        }

        @Override
        public int available() {
            switch (available) {
                case COUNT:
                    return held;
                case FLAG:
                    return position < data.length ? 1 : 0;
                default:
                    return 0;
            }
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            reads++;
            largestRequestBeyondHeldAndNeeded = Math.max(largestRequestBeyondHeldAndNeeded,
                    len - Math.max(held, neededBytes));
            if (position == data.length) {
                if (failure != null) {
                    throw failure;
                }
                return -1;
            }
            if (held == 0) {
                held = Math.min(pieceSize, data.length - position);
            }
            int count = Math.min(len, held);
            System.arraycopy(data, position, b, off, count);
            position += count;
            held -= count;
            return count;
        }
    }
}
