package com.clickhouse.client.api.data_formats;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.format.BinaryStreamUtils;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Tests for {@link NativeFormatReader}.
 * <p>
 * The QBit tests are driven by Native-format blocks captured from ClickHouse 26.5.1 and 26.10, and by minimal
 * hand-built block headers. These run without a live server, so the block-level routing (decode the supported
 * QBit shapes, reject the other shapes) stays covered on servers that skip the QBit integration tests.
 */
public class NativeFormatReaderTest extends BaseIntegrationTest {

    @Test(groups = {"integration"})
    public void testReadsEveryRowAcrossBlocks() throws Exception {
        // Small blocks put several block boundaries in a short result. The row count was right even when the
        // rows around each boundary were lost, so every value is checked.
        String sql = "SELECT toInt32(number) AS n FROM numbers(25) SETTINGS max_block_size = 10";
        List<Object> expected = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            expected.add(i);
        }

        try (Client client = newClient().build();
             QueryResponse response = client.query(sql, new QuerySettings().setFormat(ClickHouseFormat.Native))
                     .get(30, TimeUnit.SECONDS)) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            List<Object> values = new ArrayList<>();
            List<Object> fromGetters = new ArrayList<>();
            Map<String, Object> row;
            while ((row = reader.next()) != null) {
                values.add(row.get("n"));
                fromGetters.add(reader.getInteger("n"));
            }
            Assert.assertEquals(values, expected);
            Assert.assertEquals(fromGetters, expected);
            Assert.assertFalse(reader.hasNext());
        }
    }

    // 0 rows: the server sends an empty stream. 25 rows with max_block_size = 10: three blocks.
    @DataProvider(name = "rowCounts")
    public static Object[][] rowCounts() {
        return new Object[][] {{0}, {1}, {25}};
    }

    @Test(groups = {"integration"}, dataProvider = "rowCounts")
    public void testHasNextIsIdempotent(int rows) throws Exception {
        try (Client client = newClient().build();
             QueryResponse response = queryNative(client, rows)) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            List<Object> values = new ArrayList<>();
            List<Object> fromGetters = new ArrayList<>();
            while (reader.hasNext()) {
                Assert.assertTrue(reader.hasNext());
                Map<String, Object> row = reader.next();
                // After the last row of a block, this reads the next block.
                reader.hasNext();
                values.add(row.get("n"));
                fromGetters.add(reader.getInteger("n"));
            }
            Assert.assertEquals(values, sequence(rows));
            Assert.assertEquals(fromGetters, sequence(rows));
            Assert.assertFalse(reader.hasNext());
            Assert.assertNull(reader.next());
        }
    }

    @Test(groups = {"integration"}, dataProvider = "rowCounts")
    public void testReadRecordReadsEveryRow(int rows) throws Exception {
        try (Client client = newClient().build();
             QueryResponse response = queryNative(client, rows)) {
            NativeFormatReader reader = (NativeFormatReader) client.newBinaryFormatReader(response);
            List<Object> values = new ArrayList<>();
            Map<String, Object> record = new HashMap<>();
            while (reader.readRecord(record)) {
                values.add(record.get("n"));
            }
            Assert.assertEquals(values, sequence(rows));
            Assert.assertFalse(reader.readRecord(record));
        }
    }

    private static QueryResponse queryNative(Client client, int rows) throws Exception {
        return client.query("SELECT toInt32(number) AS n FROM numbers(" + rows + ") SETTINGS max_block_size = 10",
                new QuerySettings().setFormat(ClickHouseFormat.Native)).get(30, TimeUnit.SECONDS);
    }

    private static List<Object> sequence(int rows) {
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            values.add(i);
        }
        return values;
    }

    // Row count of each block in the stream. No blocks: an empty stream.
    @DataProvider(name = "blockRowCounts")
    public static Object[][] blockRowCounts() {
        return new Object[][] {{new int[0]}, {new int[] {0}}, {new int[] {0, 2}}, {new int[] {2, 0, 1}},
                {new int[] {2, 0}}};
    }

    @Test(dataProvider = "blockRowCounts")
    public void testSkipsBlocksWithoutRows(int[] blockRows) throws IOException {
        ByteArrayOutputStream stream = new ByteArrayOutputStream();
        List<Object> expected = new ArrayList<>();
        for (int rows : blockRows) {
            stream.write(nativeBlock(Arrays.asList("n", "Int32"), rows));
            expected.addAll(sequence(rows));
        }

        NativeFormatReader reader = nativeReader(stream.toByteArray());
        List<Object> fromNext = new ArrayList<>();
        Map<String, Object> row;
        while ((row = reader.next()) != null) {
            fromNext.add(row.get("n"));
        }
        Assert.assertEquals(fromNext, expected);

        reader = nativeReader(stream.toByteArray());
        List<Object> fromReadRecord = new ArrayList<>();
        Map<String, Object> record = new HashMap<>();
        while (reader.readRecord(record)) {
            fromReadRecord.add(record.get("n"));
        }
        Assert.assertEquals(fromReadRecord, expected);
    }

    @Test
    public void testReadsBlocksWithManyColumns() throws IOException {
        List<String> columns = new ArrayList<>();
        for (int i = 0; i < 130; i++) {
            columns.add("c" + i);
            columns.add("Int32");
        }
        ByteArrayOutputStream stream = new ByteArrayOutputStream();
        stream.write(nativeBlock(columns, 1));
        stream.write(nativeBlock(columns, 2));
        NativeFormatReader reader = nativeReader(stream.toByteArray());

        Assert.assertEquals(reader.getSchema().getColumns().size(), 130);
        List<Object> values = new ArrayList<>();
        Map<String, Object> row;
        while ((row = reader.next()) != null) {
            values.add(row.get("c129"));
        }
        Assert.assertEquals(values, Arrays.asList(0, 0, 1));
    }

    // A later block with other columns than the first block cannot come from the server: the reader is not at a
    // block boundary. A null cause marks these cases.
    @DataProvider(name = "brokenSecondBlocks")
    public static Object[][] brokenSecondBlocks() throws IOException {
        byte[] block = nativeBlock(Arrays.asList("n", "Int32"), 1);
        return new Object[][] {
                {"no columns", nativeBlock(Collections.emptyList(), 3), null},
                {"other column count", nativeBlock(Arrays.asList("n", "Int32", "m", "Int32"), 1), null},
                {"other name", nativeBlock(Arrays.asList("m", "Int32"), 1), null},
                {"other type", nativeBlock(Arrays.asList("n", "UInt32"), 1), null},
                {"end after the column count", new byte[] {1}, EOFException.class},
                {"end inside the values", Arrays.copyOf(block, block.length - 1), EOFException.class},
        };
    }

    @Test(dataProvider = "brokenSecondBlocks")
    public void testFailsOnBrokenBlock(String label, byte[] secondBlock, Class<?> cause) throws IOException {
        ByteArrayOutputStream stream = new ByteArrayOutputStream();
        stream.write(nativeBlock(Arrays.asList("n", "Int32"), 2));
        stream.write(secondBlock);
        NativeFormatReader reader = nativeReader(stream.toByteArray());

        Assert.assertEquals(reader.next().get("n"), 0, label);
        Assert.assertEquals(reader.next().get("n"), 1, label);
        ClientException ex = Assert.expectThrows(ClientException.class, reader::hasNext);
        Assert.assertEquals(ex.getCause() == null ? null : ex.getCause().getClass(), cause, label);
        Assert.assertTrue(ex.getMessage().startsWith("Failed to read block")
                && (cause != null || ex.getMessage().endsWith("not at a block boundary, see the Javadoc of "
                        + NativeFormatReader.class.getName())), label + ": " + ex.getMessage());
        Assert.assertFalse(reader.hasNext(), label);
        Assert.assertNull(reader.next(), label);
    }

    private Client.Builder newClient() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isCloud())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase());
    }

    // Full single-row Native blocks (SELECT CAST(<vec> AS QBit(<type>)) FORMAT Native), one per decodable
    // element type, with the vector each encodes.
    @DataProvider(name = "decodableQBitBlocks")
    public static Object[][] decodableQBitBlocks() {
        return new Object[][] {
                {"Float32",
                        "010103766563105142697428466c6f617433322c2033290206010101010101010404000000000000000000000000000000000000000000",
                        false, new float[] {1f, -2f, 3.5f}, null},
                {"Float64",
                        "010103766563105142697428466c6f617436342c20332902060101010101010101010104040000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
                        true, null, new double[] {1d, -2d, 3.5d}},
                {"BFloat16",
                        "01010376656311514269742842466c6f617431362c20382900fe01010101e1995500000000000000",
                        false, new float[] {1f, 2f, 4f, 8f, 16f, 32f, 64f, 128f}, null},
        };
    }

    @Test(dataProvider = "decodableQBitBlocks")
    public void testDecodesPlainQBitColumn(String label, String blockHex, boolean isDouble,
            float[] expectedFloat, double[] expectedDouble) {
        NativeFormatReader reader = nativeReader(fromHex(blockHex));

        Assert.assertNotNull(reader.next(), label);
        if (isDouble) {
            Assert.assertEquals(reader.getDoubleArray("vec"), expectedDouble, label);
        } else {
            Assert.assertEquals(reader.getFloatArray("vec"), expectedFloat, label);
        }
        Assert.assertNull(reader.next(), label);
    }

    // Three-row Native blocks captured from ClickHouse 26.10: a Nullable QBit column (null map, then a placeholder
    // vector for the null row), and a QBit column as the element of a one-level Array (offsets, then the QBit column
    // of all elements), with a non-empty, an empty and a one-element row.
    @DataProvider(name = "decodableQBitContainerBlocks")
    public static Object[][] decodableQBitContainerBlocks() {
        return new Object[][] {
                {"Nullable(QBit(Float32, 3))",
                        "0103037665631a4e756c6c61626c65285142697428466c6f617433322c203329290001000202"
                                + "02060707010000010000010000010000010000010000010000040505040404000000000000000000"
                                + "00000000000000000000000000000000000000000000000000000000000000000000000000000000"
                                + "0000000000000000000000000000",
                        Arrays.asList(Arrays.asList(1f, -2f, 3.5f), null, Arrays.asList(3f, -2f, 3.5f))},
                {"Array(QBit(Float32, 3))",
                        "010303766563174172726179285142697428466c6f617433322c203329290200000000000000"
                                + "02000000000000000300000000000000000000060707010000010000010000010000010000010006"
                                + "01070104040100020100000400000000000000000000000000000000000000000000000000000000"
                                + "0000000000000000000000000000000000000000000000000000000000000000",
                        Arrays.asList(
                                Arrays.asList(Arrays.asList(1f, 2f, 3f), Arrays.asList(4f, 5f, 6f)),
                                Collections.emptyList(),
                                Collections.singletonList(Arrays.asList(7f, 8f, 9f)))},
                {"Array(Nullable(QBit(Float32, 3)))",
                        "010303766563214172726179284e756c6c61626c65285142697428466c6f617433322c203329"
                                + "29290200000000000000020000000000000003000000000000000001010000000600000100000100"
                                + "00010000010000010000010000010000040000000000000000000000000000000000000000000000"
                                + "00000000000000000000000000000000000000000000000000000000000000000000000000000000"
                                + "0000000000",
                        Arrays.asList(
                                Arrays.asList(Arrays.asList(1f, 2f, 3f), null),
                                Collections.emptyList(),
                                Collections.singletonList(null))},
        };
    }

    @Test(dataProvider = "decodableQBitContainerBlocks")
    public void testDecodesQBitInNullableAndArray(String label, String blockHex, List<Object> expectedRows) {
        NativeFormatReader reader = nativeReader(fromHex(blockHex));

        for (int r = 0; r < expectedRows.size(); r++) {
            Assert.assertNotNull(reader.next(), label + " row " + r);
            Assert.assertEquals(reader.getList("vec"), expectedRows.get(r), label + " row " + r);
        }
        Assert.assertNull(reader.next(), label);
    }

    // Native-format QBit column payloads captured from ClickHouse 26.5.1 (the block header stripped, leaving the
    // Tuple(FixedString) bit-plane bytes of the column) paired with the vector the server encoded. Each test puts a
    // payload into a one-column block with qbitBlock. Pins the decode against the server's real layout as a unit
    // test, because the QBit integration tests skip on older servers.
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
        List<Object> rows = readQBitRows(columnType, nRows, fromHex(columnDataHex));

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
        List<Object> rows = readQBitRows(columnType, nRows, fromHex(columnDataHex));

        Assert.assertEquals(rows.size(), nRows, label);
        for (int r = 0; r < nRows; r++) {
            Assert.assertEquals(((BinaryStreamReader.ArrayValue) rows.get(r)).getArray(), expectedRows[r],
                    label + " row " + r);
        }
    }

    // Strides that the server does not allow: one that does not divide the dimension, and ones that are smaller
    // than the dimension and not a multiple of 8; and a dimension that is not positive.
    @DataProvider(name = "qbitDimensionsAndStridesNotAllowed")
    public static Object[][] qbitDimensionsAndStridesNotAllowed() {
        return new Object[][] {
                {"QBit(Float32, 12, 8)", "Got stride 8"},
                {"QBit(Float32, 4, 2)", "Got stride 2"},
                {"QBit(Int8, 16, 4)", "Got stride 4"},
                {"QBit(Float64, 24, 12)", "Got stride 12"},
                {"QBit(Float32, 0, 8)", "Got dimension 0"},
        };
    }

    @Test(dataProvider = "qbitDimensionsAndStridesNotAllowed")
    public void testReadQBitNativeRejectsDimensionOrStrideThatServerDoesNotAllow(String columnType, String messageEnd)
            throws IOException {
        // The block has enough zero bytes for every plane, so only the dimension or stride check can fail the read.
        byte[] block = qbitBlock(columnType, 1, new byte[4096]);
        ClientException ex = Assert.expectThrows(ClientException.class, () -> nativeReader(block));
        Assert.assertTrue(ex.getMessage().endsWith(messageEnd), columnType + ": " + ex.getMessage());
    }

    @Test
    public void testReadQBitNativeDecodesSpecialFloatValues() throws Exception {
        // NaN, +Inf, -Inf and -0.0 must survive the bit-plane transpose bit-for-bit.
        float[] vector = (float[]) ((BinaryStreamReader.ArrayValue) readQBitRows("QBit(Float32, 4)", 1,
                fromHex("0c07070707070707070100000000000000000000000000000000000000000000")).get(0)).getArray();

        float[] expected = {Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, -0.0f};
        Assert.assertEquals(vector.length, expected.length);
        for (int j = 0; j < expected.length; j++) {
            Assert.assertEquals(Float.floatToRawIntBits(vector[j]), Float.floatToRawIntBits(expected[j]),
                    "element " + j);
        }
    }

    @Test
    public void testReadQBitNativeRejectsIntOverflowPlaneSize() throws IOException {
        // nRows * ceil(dimension/8) per bit plane must not overflow a 32-bit int; the reader rejects it
        // before allocating or reading, so an empty stream is sufficient (200000 -> 25000 bytes/plane,
        // 90000 rows -> 2_250_000_000 bytes > Integer.MAX_VALUE).
        byte[] block = qbitBlock("QBit(Float32, 200000)", 90000, new byte[0]);
        ClientException ex = Assert.expectThrows(ClientException.class, () -> nativeReader(block));
        Assert.assertTrue(ex.getMessage().contains("too large"),
                "Expected an overflow rejection message, got: " + ex.getMessage());
    }

    // QBit shapes the Native reader cannot decode: inside a Tuple, Map or multi-level Array, in LowCardinality,
    // with an element type other than Int8, BFloat16, Float32 and Float64, or with a stride that ClickHouse does
    // not allow (it must divide the dimension, and be a multiple of 8 when it is smaller than the dimension). Each
    // must be rejected up front instead of misreading the block.
    @DataProvider(name = "undecodableQBitTypes")
    public static Object[][] undecodableQBitTypes() {
        return new Object[][] {
                {"m", "Map(String, QBit(Float32, 3))"},
                {"vec", "QBit(Float32, 4, 2)"},
                {"vec", "QBit(Float32, 8, 16)"},
                {"vec", "Nullable(QBit(Float32, 12, 4))"},
                {"a", "Array(QBit(Int8, 16, 4))"},
                {"a", "Array(Nullable(QBit(Float32, 12, 4)))"},
                {"t", "Tuple(Int32, QBit(Float32, 3))"},
                {"a", "Array(Array(QBit(Float32, 3)))"},
                {"vec", "LowCardinality(QBit(Float32, 3))"},
                {"vec", "QBit(Int16, 3)"},
                {"a", "Array(QBit(Int16, 3))"},
        };
    }

    @Test(dataProvider = "undecodableQBitTypes")
    public void testRejectsUndecodableQBitColumn(String colName, String colType) throws IOException {
        // Only the block header (column name + type) is needed: readBlock rejects the column before reading
        // any payload.
        byte[] block = nativeBlockHeader(colName, colType);
        ClientException ex = Assert.expectThrows(ClientException.class, () -> nativeReader(block));
        Assert.assertTrue(ex.getMessage().contains("QBit") && ex.getMessage().contains("Native")
                        && ex.getMessage().contains("'" + colName + "'"), colType + ": " + ex.getMessage());
    }

    @Test
    public void testRejectsDecreasingQBitArrayOffsets() throws IOException {
        // Two rows of Array(QBit(Int8, 3)) with the offsets 2 and 1, and no element bytes after them. The offsets must
        // be rejected before the elements are read: a read of the elements would end the stream first.
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(out, 1); // one column
        BinaryStreamUtils.writeVarInt(out, 2); // two rows
        BinaryStreamUtils.writeString(out, "vec");
        BinaryStreamUtils.writeString(out, "Array(QBit(Int8, 3))");
        out.write(new byte[] {2, 0, 0, 0, 0, 0, 0, 0}); // UInt64 offset of row 0
        out.write(new byte[] {1, 0, 0, 0, 0, 0, 0, 0}); // UInt64 offset of row 1
        byte[] block = out.toByteArray();

        ClientException ex = Assert.expectThrows(ClientException.class, () -> nativeReader(block));
        Assert.assertTrue(ex.getMessage().contains("'vec'") && ex.getMessage().contains("row 1"), ex.getMessage());
    }

    @DataProvider(name = "truncatedHugeStringLengths")
    public static Object[][] truncatedHugeStringLengths() {
        return new Object[][] {
                {Integer.MAX_VALUE},
                {1 << 30},
        };
    }

    @Test(dataProvider = "truncatedHugeStringLengths")
    public void testTruncatedHugeStringInNativeBlockThrowsClientException(int claimedLength) throws IOException {
        // Truncated String value (18-byte Native response)
        ByteArrayOutputStream valueOut = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(valueOut, 1);
        BinaryStreamUtils.writeVarInt(valueOut, 1);
        BinaryStreamUtils.writeString(valueOut, "s");
        BinaryStreamUtils.writeString(valueOut, "String");
        BinaryStreamUtils.writeVarInt(valueOut, claimedLength);
        valueOut.write(new byte[] {'a', 'b'});
        ClientException valueEx = Assert.expectThrows(ClientException.class, () -> nativeReader(valueOut.toByteArray()));
        Assert.assertTrue(valueEx.getCause() instanceof EOFException, "Unexpected cause: " + valueEx.getCause());

        // Truncated column name
        ByteArrayOutputStream nameOut = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(nameOut, 1);
        BinaryStreamUtils.writeVarInt(nameOut, 1);
        BinaryStreamUtils.writeVarInt(nameOut, claimedLength);
        nameOut.write(new byte[] {'a', 'b'});
        ClientException nameEx = Assert.expectThrows(ClientException.class, () -> nativeReader(nameOut.toByteArray()));
        Assert.assertTrue(nameEx.getCause() instanceof EOFException, "Unexpected cause: " + nameEx.getCause());

        // Truncated column type
        ByteArrayOutputStream typeOut = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(typeOut, 1);
        BinaryStreamUtils.writeVarInt(typeOut, 1);
        BinaryStreamUtils.writeString(typeOut, "s");
        BinaryStreamUtils.writeVarInt(typeOut, claimedLength);
        typeOut.write(new byte[] {'a', 'b'});
        ClientException typeEx = Assert.expectThrows(ClientException.class, () -> nativeReader(typeOut.toByteArray()));
        Assert.assertTrue(typeEx.getCause() instanceof EOFException, "Unexpected cause: " + typeEx.getCause());
    }

    @Test
    public void testReadsLargeStringInNativeBlockWithTrailingColumn() throws IOException {
        byte[] payload = new byte[200000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) ('a' + (i % 26));
        }
        String expected = new String(payload, StandardCharsets.UTF_8);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(out, 2);
        BinaryStreamUtils.writeVarInt(out, 1);
        BinaryStreamUtils.writeString(out, "s");
        BinaryStreamUtils.writeString(out, "String");
        BinaryStreamUtils.writeVarInt(out, payload.length);
        out.write(payload);
        BinaryStreamUtils.writeString(out, "trail");
        BinaryStreamUtils.writeString(out, "Int32");
        BinaryStreamUtils.writeInt32(out, 4242);

        NativeFormatReader reader = nativeReader(out.toByteArray());
        Assert.assertNotNull(reader.next());
        Assert.assertEquals(reader.getString("s"), expected);
        Assert.assertEquals(reader.getInteger("trail"), 4242);
        Assert.assertNull(reader.next());
    }

    private static NativeFormatReader nativeReader(byte[] block) {
        return new NativeFormatReader(new ByteArrayInputStream(block),
                new QuerySettings().setUseTimeZone("UTC"),
                new BinaryStreamReader.CachingByteBufferAllocator());
    }

    /**
     * @return a Native block with one QBit column {@code vec} of {@code nRows} rows and the given column payload
     */
    private static byte[] qbitBlock(String columnType, int nRows, byte[] columnData) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(out, 1); // one column
        BinaryStreamUtils.writeVarInt(out, nRows);
        BinaryStreamUtils.writeString(out, "vec");
        BinaryStreamUtils.writeString(out, columnType);
        out.write(columnData);
        return out.toByteArray();
    }

    /**
     * @return the values of all rows of the QBit column {@code vec}, read from a {@link #qbitBlock}
     */
    private static List<Object> readQBitRows(String columnType, int nRows, byte[] columnData) throws IOException {
        NativeFormatReader reader = nativeReader(qbitBlock(columnType, nRows, columnData));
        List<Object> rows = new ArrayList<>();
        while (reader.next() != null) {
            rows.add(reader.readValue("vec"));
        }
        return rows;
    }

    private static byte[] nativeBlockHeader(String columnName, String columnType) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(out, 1); // one column
        BinaryStreamUtils.writeVarInt(out, 1); // one row
        BinaryStreamUtils.writeString(out, columnName);
        BinaryStreamUtils.writeString(out, columnType);
        return out.toByteArray();
    }

    /**
     * Builds a Native block with {@code Int32} values 0, 1, ... in each column.
     *
     * @param columns column names and types, in pairs
     */
    private static byte[] nativeBlock(List<String> columns, int rows) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(out, columns.size() / 2);
        BinaryStreamUtils.writeVarInt(out, rows);
        for (int i = 0; i < columns.size(); i += 2) {
            BinaryStreamUtils.writeString(out, columns.get(i));
            BinaryStreamUtils.writeString(out, columns.get(i + 1));
            for (int row = 0; row < rows; row++) {
                BinaryStreamUtils.writeInt32(out, row);
            }
        }
        return out.toByteArray();
    }

    private static byte[] fromHex(String hex) {
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
