package com.clickhouse.client.api.internal;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.StreamCorruptedException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Random;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.CompressionMethod;
import com.clickhouse.client.api.data_formats.RowBinaryFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseByteUtils;
import com.clickhouse.data.ClickHouseCityHash;
import com.clickhouse.data.ClickHouseColumn;
import com.github.luben.zstd.Zstd;
import net.jpountz.lz4.LZ4Factory;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class CompressedBlockInputStreamTest {

    private static final LZ4Factory LZ4_FACTORY = LZ4Factory.fastestInstance();

    @Test
    public void reportsActualByteCountsForTruncatedHeader() {
        byte[] truncatedHeader = new byte[10];
        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(truncatedHeader),
                LZ4_FACTORY.fastDecompressor(),
                8192);

        IOException exception = Assert.expectThrows(IOException.class,
                () -> input.read(new byte[1], 0, 1));

        Assert.assertFalse(exception instanceof EOFException);
        Assert.assertEquals(exception.getMessage(), "Incomplete read: 10 of 25");
    }

    @Test
    public void eofExceptionBeforeAnyByteIsWrappedInIOException() {
        EOFException eof = new EOFException("end");
        CompressedBlockInputStream input = new CompressedBlockInputStream(
                streamThatThrows(eof, new byte[0]),
                LZ4_FACTORY.fastDecompressor(),
                64);

        IOException ex = Assert.expectThrows(IOException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertFalse(ex instanceof EOFException);
        Assert.assertEquals(ex.getMessage(), "Incomplete read: 0 of 25");
        Assert.assertSame(ex.getCause(), eof);
    }

    @Test
    public void eofExceptionAfterABlockIsWrappedInIOException() throws IOException {
        byte[] payload = "abc".getBytes(StandardCharsets.UTF_8);
        byte[] block = createBlock(CompressedBlockInputStream.MAGIC_NONE, payload);
        EOFException eof = new EOFException("end");
        CompressedBlockInputStream input = new CompressedBlockInputStream(
                streamThatThrows(eof, block),
                LZ4_FACTORY.fastDecompressor(),
                64);

        byte[] read = new byte[payload.length];
        Assert.assertEquals(input.read(read), payload.length);
        Assert.assertEquals(read, payload);
        IOException ex = Assert.expectThrows(IOException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertFalse(ex instanceof EOFException);
        Assert.assertEquals(ex.getMessage(), "Incomplete read: 0 of 25");
        Assert.assertSame(ex.getCause(), eof);
    }

    @Test
    public void eofExceptionAfterAPartialHeaderIsAnIncompleteRead() {
        byte[] prefix = new byte[10];
        EOFException eof = new EOFException("end");
        CompressedBlockInputStream input = new CompressedBlockInputStream(
                streamThatThrows(eof, prefix),
                LZ4_FACTORY.fastDecompressor(),
                64);

        IOException ex = Assert.expectThrows(IOException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertFalse(ex instanceof EOFException);
        Assert.assertEquals(ex.getMessage(), "Incomplete read: 10 of 25");
        Assert.assertSame(ex.getCause(), eof);
    }

    @Test
    public void eofExceptionAtBlockPayloadIsWrappedInIOException() {
        byte[] block = createBlock(CompressedBlockInputStream.MAGIC_NONE, generateData(32));
        byte[] header = Arrays.copyOf(block, CompressedBlockInputStream.HEADER_LENGTH);
        CompressedBlockInputStream input = new CompressedBlockInputStream(
                streamThatThrows(new EOFException("end"), header),
                LZ4_FACTORY.fastDecompressor(),
                64);

        IOException ex = Assert.expectThrows(IOException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertFalse(ex instanceof EOFException);
        Assert.assertEquals(ex.getMessage(), "Incomplete read: 0 of 32");
        Assert.assertTrue(ex.getCause() instanceof EOFException);
    }

    @Test
    public void propagatesNonEofSourceIOExceptionUnchanged() {
        SocketTimeoutException timeout = new SocketTimeoutException("read timed out");
        InputStream failing = new InputStream() {
            @Override
            public int read() throws IOException {
                throw timeout;
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                throw timeout;
            }
        };
        CompressedBlockInputStream input = new CompressedBlockInputStream(
                failing, LZ4_FACTORY.fastDecompressor(), 64);

        SocketTimeoutException ex = Assert.expectThrows(SocketTimeoutException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertSame(ex, timeout);
    }

    @DataProvider(name = "compressionAlgorithms")
    public static Object[][] compressionAlgorithms() {
        return new Object[][] {
                { CompressedBlockInputStream.MAGIC_LZ4 },
                { CompressedBlockInputStream.MAGIC_ZSTD_3 },
                { CompressedBlockInputStream.MAGIC_NONE }
        };
    }

    @Test(dataProvider = "compressionAlgorithms")
    public void testBlockDecompression(byte magic) throws IOException {
        byte[] payload = "Hello ClickHouse, testing LZ4, ZSTD and uncompressed blocks!".getBytes(StandardCharsets.UTF_8);
        byte[] block = createBlock(magic, payload);

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(block),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[11];
        int n;
        while ((n = input.read(buf, 0, buf.length)) != -1) {
            out.write(buf, 0, n);
        }

        Assert.assertEquals(out.toByteArray(), payload);
    }

    @Test(dataProvider = "compressionAlgorithms")
    public void testReadByteByByte(byte magic) throws IOException {
        byte[] payload = generateData(256);
        byte[] block = createBlock(magic, payload);

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(block),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int b;
        while ((b = input.read()) != -1) {
            out.write(b);
        }

        Assert.assertEquals(out.toByteArray(), payload);
    }

    @Test(dataProvider = "compressionAlgorithms")
    public void testMultiBlockStream(byte magic) throws IOException {
        byte[] part1 = generateData(500);
        byte[] part2 = generateData(700);

        ByteArrayOutputStream combined = new ByteArrayOutputStream();
        combined.write(createBlock(magic, part1));
        combined.write(createBlock(magic, part2));

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(combined.toByteArray()),
                LZ4_FACTORY.fastDecompressor(),
                256);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[64];
        int n;
        while ((n = input.read(buf, 0, buf.length)) != -1) {
            out.write(buf, 0, n);
        }

        byte[] expected = new byte[part1.length + part2.length];
        System.arraycopy(part1, 0, expected, 0, part1.length);
        System.arraycopy(part2, 0, expected, part1.length, part2.length);

        Assert.assertEquals(out.toByteArray(), expected);
    }

    @Test
    public void testRoundTripWithOutputStream() throws IOException {
        byte[] payload = generateData(4096);

        // LZ4
        ByteArrayOutputStream lz4Out = new ByteArrayOutputStream();
        try (CompressedBlockOutputStream out = new CompressedBlockOutputStream.LZ4OutputStream(
                lz4Out, LZ4_FACTORY.fastCompressor(), 1024)) {
            out.write(payload);
        }
        try (CompressedBlockInputStream in = new CompressedBlockInputStream(
                new ByteArrayInputStream(lz4Out.toByteArray()), LZ4_FACTORY.fastDecompressor(), 512)) {
            ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
            byte[] buf = new byte[128];
            int n;
            while ((n = in.read(buf)) != -1) {
                decompressed.write(buf, 0, n);
            }
            Assert.assertEquals(decompressed.toByteArray(), payload);
        }

        // ZSTD
        ByteArrayOutputStream zstdOut = new ByteArrayOutputStream();
        try (CompressedBlockOutputStream out = new CompressedBlockOutputStream.ZSTDOutputStream(zstdOut, 1024)) {
            out.write(payload);
        }
        try (CompressedBlockInputStream in = new CompressedBlockInputStream(
                new ByteArrayInputStream(zstdOut.toByteArray()), LZ4_FACTORY.fastDecompressor(), 512)) {
            ByteArrayOutputStream decompressed = new ByteArrayOutputStream();
            byte[] buf = new byte[128];
            int n;
            while ((n = in.read(buf)) != -1) {
                decompressed.write(buf, 0, n);
            }
            Assert.assertEquals(decompressed.toByteArray(), payload);
        }
    }

    @Test
    public void testInvalidMagicByte() {
        byte[] payload = generateData(32);
        byte[] block = createBlock((byte) 0x7F, payload);

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(block),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        StreamCorruptedException ex = Assert.expectThrows(StreamCorruptedException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertTrue(ex.getMessage().contains("Invalid LZ4 magic byte"));
    }

    @Test(dataProvider = "compressionAlgorithms")
    public void testChecksumMismatch(byte magic) {
        byte[] payload = generateData(64);
        byte[] block = createBlock(magic, payload);
        block[block.length - 1] ^= 0xFF;

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(block),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        StreamCorruptedException ex = Assert.expectThrows(StreamCorruptedException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertTrue(ex.getMessage().contains("checksum mismatch"));
    }

    @Test(dataProvider = "compressionAlgorithms")
    public void testUnexpectedEndOfStreamInBlock(byte magic) {
        byte[] payload = generateData(64);
        byte[] block = createBlock(magic, payload);
        byte[] truncated = Arrays.copyOf(block, 25); // header only, 0 bytes of payload

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(truncated),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        IOException ex = Assert.expectThrows(IOException.class, () -> input.read(new byte[1], 0, 1));
        Assert.assertFalse(ex instanceof EOFException);
        Assert.assertEquals(ex.getMessage(), "Unexpected end of stream");
    }

    @Test(dataProvider = "compressionAlgorithms")
    public void testIncompleteReadInBlockPayload(byte magic) {
        byte[] payload = generateData(64);
        byte[] block = createBlock(magic, payload);
        byte[] truncated = Arrays.copyOf(block, block.length - 5);

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(truncated),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        IOException ex = Assert.expectThrows(IOException.class, () -> input.read(new byte[1], 0, 1));
        Assert.assertFalse(ex instanceof EOFException);
        Assert.assertTrue(ex.getMessage().startsWith("Incomplete read:"));
    }

    @Test(dataProvider = "compressionAlgorithms")
    public void testTruncatedSecondBlockFailsBinaryReaderInsteadOfSilentEndOfStream(byte magic) throws Exception {
        byte[] block1Payload = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putInt(42).putInt(99).array();
        byte[] row3 = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(123).array();
        byte[] block1 = createBlock(magic, block1Payload);
        byte[] block2HeaderOnly = Arrays.copyOf(createBlock(magic, row3), CompressedBlockInputStream.HEADER_LENGTH);

        ByteArrayOutputStream combined = new ByteArrayOutputStream();
        combined.write(block1);
        combined.write(block2HeaderOnly);

        TableSchema schema = new TableSchema(Collections.singletonList(ClickHouseColumn.of("id", "Int32")));
        try (CompressedBlockInputStream compressed = new CompressedBlockInputStream(
                new ByteArrayInputStream(combined.toByteArray()), LZ4_FACTORY.fastDecompressor(), 64);
             RowBinaryFormatReader reader = new RowBinaryFormatReader(
                     compressed, new QuerySettings().setUseTimeZone("UTC"), schema,
                     new BinaryStreamReader.DefaultByteBufferAllocator())) {
            Map<String, Object> first = reader.next();
            Assert.assertNotNull(first);
            Assert.assertEquals(first.get("id"), Integer.valueOf(42));

            ClientException failure = Assert.expectThrows(ClientException.class, reader::next);
            Assert.assertTrue(failure.getCause() instanceof IOException);
            Assert.assertFalse(failure.getCause() instanceof EOFException);
        }
    }

    @Test
    public void testConstructorAndReadBoundsValidation() throws IOException {
        ByteArrayInputStream bais = new ByteArrayInputStream(new byte[0]);
        Assert.expectThrows(NullPointerException.class,
                () -> new CompressedBlockInputStream(null, LZ4_FACTORY.fastDecompressor(), 1024));
        Assert.expectThrows(NullPointerException.class,
                () -> new CompressedBlockInputStream(bais, null, 1024));
        Assert.expectThrows(IllegalArgumentException.class,
                () -> new CompressedBlockInputStream(bais, LZ4_FACTORY.fastDecompressor(), 0));
        Assert.expectThrows(IllegalArgumentException.class,
                () -> new CompressedBlockInputStream(bais, LZ4_FACTORY.fastDecompressor(), -1));
        Assert.expectThrows(IllegalArgumentException.class,
                () -> new CompressedBlockInputStream(
                        bais, LZ4_FACTORY.fastDecompressor(), 64, 0));
        Assert.expectThrows(IllegalArgumentException.class,
                () -> new CompressedBlockInputStream(
                        bais, LZ4_FACTORY.fastDecompressor(), 64,
                        CompressedBlockInputStream.MAX_UNCOMPRESSED_BLOCK_SIZE + 1));

        try (CompressedBlockInputStream in = new CompressedBlockInputStream(
                bais, LZ4_FACTORY.fastDecompressor(), 64, 1)) {
            byte[] buf = new byte[10];
            Assert.expectThrows(NullPointerException.class, () -> in.read(null, 0, 1));
            Assert.expectThrows(IndexOutOfBoundsException.class, () -> in.read(buf, -1, 1));
            Assert.expectThrows(IndexOutOfBoundsException.class, () -> in.read(buf, 0, -1));
            Assert.expectThrows(IndexOutOfBoundsException.class, () -> in.read(buf, 5, 6));
            Assert.assertEquals(in.read(buf, 0, 0), 0);
        }
    }

    @DataProvider(name = "invalidBlockHeaders")
    public static Object[][] invalidBlockHeaders() {
        return new Object[][] {
                { CompressedBlockInputStream.MAGIC_LZ4, 0, 64, "invalid compressed block size" },
                { CompressedBlockInputStream.MAGIC_LZ4, 8, 64, "invalid compressed block size" },
                { CompressedBlockInputStream.MAGIC_ZSTD_3, -10, 64, "invalid compressed block size" },
                { CompressedBlockInputStream.MAGIC_LZ4, 25, -1, "invalid uncompressed block size" },
                { CompressedBlockInputStream.MAGIC_LZ4,
                        CompressedBlockInputStream.MAX_COMPRESSED_BLOCK_SIZE + 1, 64,
                        "invalid compressed block size" },
                { CompressedBlockInputStream.MAGIC_LZ4, 25,
                        CompressedBlockInputStream.MAX_UNCOMPRESSED_BLOCK_SIZE + 1,
                        "invalid uncompressed block size" },
        };
    }

    @Test(dataProvider = "invalidBlockHeaders")
    public void testCorruptedHeaderSizes(byte magic, int compressedSizeWithHeader, int uncompressedSize,
                                         String expectedMessagePart) {
        byte[] header = new byte[CompressedBlockInputStream.HEADER_LENGTH];
        header[CompressedBlockInputStream.MAGIC_NUM_POS] = magic;
        CompressedBlockInputStream.setInt32(header, 17, compressedSizeWithHeader);
        CompressedBlockInputStream.setInt32(header, 21, uncompressedSize);

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(header),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        StreamCorruptedException ex = Assert.expectThrows(StreamCorruptedException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertTrue(ex.getMessage().contains(expectedMessagePart), "Unexpected message: " + ex.getMessage());
    }

    @Test(dataProvider = "compressionAlgorithms")
    public void testConfiguredBlockSizeLimit(byte magic) throws IOException {
        int oneMiB = 1024 * 1024;
        byte[] incompressible = new byte[oneMiB];
        new Random(7).nextBytes(incompressible);
        byte[] validBlock = createBlock(magic, incompressible);
        Assert.assertTrue(validBlock.length - 16 > oneMiB, "compressedSizeWithHeader must exceed 1 MiB");

        try (CompressedBlockInputStream in = new CompressedBlockInputStream(
                new ByteArrayInputStream(validBlock), LZ4_FACTORY.fastDecompressor(), 8192, oneMiB)) {
            ByteArrayOutputStream decompressed = new ByteArrayOutputStream(oneMiB);
            byte[] buf = new byte[16384];
            int n;
            while ((n = in.read(buf)) != -1) {
                decompressed.write(buf, 0, n);
            }
            Assert.assertEquals(decompressed.toByteArray(), incompressible);
        }

        int maxBlockSize = 1024;
        byte[] overUncompressedHeader = new byte[CompressedBlockInputStream.HEADER_LENGTH];
        overUncompressedHeader[CompressedBlockInputStream.MAGIC_NUM_POS] = magic;
        CompressedBlockInputStream.setInt32(overUncompressedHeader, 17, 64);
        CompressedBlockInputStream.setInt32(overUncompressedHeader, 21, maxBlockSize + 1);
        CompressedBlockInputStream overUncompressed = new CompressedBlockInputStream(
                new ByteArrayInputStream(overUncompressedHeader), LZ4_FACTORY.fastDecompressor(), 64, maxBlockSize);
        StreamCorruptedException ex1 = Assert.expectThrows(StreamCorruptedException.class,
                () -> overUncompressed.read(new byte[1], 0, 1));
        Assert.assertTrue(ex1.getMessage().contains("exceeds configured limit"), ex1.getMessage());

        int maxCompressedWithHeader = CompressedBlockInputStream.maxCompressedSizeWithHeader(magic, maxBlockSize);
        byte[] overCompressedHeader = new byte[CompressedBlockInputStream.HEADER_LENGTH];
        overCompressedHeader[CompressedBlockInputStream.MAGIC_NUM_POS] = magic;
        CompressedBlockInputStream.setInt32(overCompressedHeader, 17, maxCompressedWithHeader + 1);
        CompressedBlockInputStream.setInt32(overCompressedHeader, 21, maxBlockSize);
        CompressedBlockInputStream overCompressed = new CompressedBlockInputStream(
                new ByteArrayInputStream(overCompressedHeader), LZ4_FACTORY.fastDecompressor(), 64, maxBlockSize);
        StreamCorruptedException ex2 = Assert.expectThrows(StreamCorruptedException.class,
                () -> overCompressed.read(new byte[1], 0, 1));
        Assert.assertTrue(ex2.getMessage().contains("exceeds limit"), ex2.getMessage());
    }

    @DataProvider(name = "corruptedCodecPayloads")
    public static Object[][] corruptedCodecPayloads() {
        byte[] garbage = new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF };
        return new Object[][] {
                { CompressedBlockInputStream.MAGIC_LZ4, garbage, 64, "LZ4 decompression failed" },
                { CompressedBlockInputStream.MAGIC_ZSTD_3, garbage, 64, "ZSTD decompression failed" },
        };
    }

    @Test(dataProvider = "corruptedCodecPayloads")
    public void testCorruptedCodecPayloadThrowsStreamCorruptedException(
            byte magic, byte[] badPayload, int uncompressedSize, String expectedMessage) {
        byte[] block = createBlockWithCustomUncompressedSize(magic, badPayload, uncompressedSize);
        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(block), LZ4_FACTORY.fastDecompressor(), 1024);

        StreamCorruptedException ex = Assert.expectThrows(StreamCorruptedException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertTrue(ex.getMessage().contains(expectedMessage), ex.getMessage());
    }

    @Test
    public void testUncompressedBlockSizeMismatch() {
        byte[] payload = generateData(32);
        // Header claims uncompressedSize is 64, while payload (and remaining) is 32
        byte[] block = createBlockWithCustomUncompressedSize(CompressedBlockInputStream.MAGIC_NONE, payload, 64);

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(block),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        StreamCorruptedException ex = Assert.expectThrows(StreamCorruptedException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertTrue(ex.getMessage().contains("uncompressed block size mismatch"),
                "Unexpected message: " + ex.getMessage());
    }

    @Test
    public void testZstdDecompressedSizeMismatch() {
        byte[] payload = generateData(32);
        byte[] compressedPayload = Zstd.compress(payload, 3);
        // Header claims uncompressedSize is 64, while ZSTD frame decompresses to 32 bytes
        byte[] block = createBlockWithCustomUncompressedSize(CompressedBlockInputStream.MAGIC_ZSTD_3, compressedPayload, 64);

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(block),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        StreamCorruptedException ex = Assert.expectThrows(StreamCorruptedException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertTrue(ex.getMessage().contains("ZSTD decompressed size mismatch"),
                "Unexpected message: " + ex.getMessage());
    }

    @Test
    public void testLz4CompressedSizeMismatch() {
        byte[] payload = generateData(32);
        byte[] compressedPayload = LZ4_FACTORY.fastCompressor().compress(payload);
        compressedPayload = Arrays.copyOf(compressedPayload, compressedPayload.length + 1);
        byte[] block = createBlockWithCustomUncompressedSize(
                CompressedBlockInputStream.MAGIC_LZ4, compressedPayload, payload.length);

        CompressedBlockInputStream input = new CompressedBlockInputStream(
                new ByteArrayInputStream(block),
                LZ4_FACTORY.fastDecompressor(),
                1024);

        StreamCorruptedException ex = Assert.expectThrows(StreamCorruptedException.class,
                () -> input.read(new byte[1], 0, 1));
        Assert.assertTrue(ex.getMessage().contains("LZ4 compressed size mismatch"),
                "Unexpected message: " + ex.getMessage());
    }

    @DataProvider
    public Object[][] lz4ResponseLengths() {
        return new Object[][] {
                {32, null},
                {31, "LZ4 decompression failed"},
                {33, "LZ4 decompressed size mismatch"}
        };
    }

    @Test(dataProvider = "lz4ResponseLengths")
    public void validatesDecompressedSizeOfLz4Responses(int declaredLength, String error) throws IOException {
        byte[] payload = generateData(32);
        byte[] compressed = LZ4_FACTORY.fastCompressor().compress(payload);
        byte[] block = createBlockWithCustomUncompressedSize(
                CompressedBlockInputStream.MAGIC_LZ4, compressed, declaredLength);
        CompressedBlockEntity entity = new CompressedBlockEntity(new ByteArrayEntity(block, null),
                false, true, false, 64, 1024, true, LZ4_FACTORY, CompressionMethod.LZ4);
        try (InputStream input = entity.getContent()) {
            if (error == null) {
                byte[] actual = new byte[payload.length];
                Assert.assertEquals(input.read(actual), actual.length);
                Assert.assertEquals(actual, payload);
                Assert.assertEquals(input.read(), -1);
            } else {
                StreamCorruptedException ex = Assert.expectThrows(StreamCorruptedException.class, input::read);
                Assert.assertTrue(ex.getMessage().contains(error), ex.getMessage());
            }
        }
    }

    private static InputStream streamThatThrows(EOFException eof, byte[] prefix) {
        return new InputStream() {
            private int position;

            @Override
            public int read() throws IOException {
                byte[] one = new byte[1];
                int n = read(one, 0, 1);
                return n < 0 ? -1 : one[0] & 0xFF;
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (position >= prefix.length) {
                    throw eof;
                }
                int n = Math.min(len, prefix.length - position);
                System.arraycopy(prefix, position, b, off, n);
                position += n;
                return n;
            }
        };
    }

    private static byte[] generateData(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) ('A' + (i % 26));
        }
        return data;
    }

    private static byte[] createBlock(byte magic, byte[] payload) {
        int uncompressedSize = payload.length;
        byte[] compressedPayload;
        if (magic == CompressedBlockInputStream.MAGIC_LZ4) {
            compressedPayload = LZ4_FACTORY.fastCompressor().compress(payload);
        } else if (magic == CompressedBlockInputStream.MAGIC_ZSTD_3) {
            compressedPayload = Zstd.compress(payload, 3);
        } else if (magic == CompressedBlockInputStream.MAGIC_NONE) {
            compressedPayload = payload;
        } else {
            compressedPayload = payload;
        }

        return createBlockWithCustomUncompressedSize(magic, compressedPayload, uncompressedSize);
    }

    private static byte[] createBlockWithCustomUncompressedSize(byte magic, byte[] compressedPayload, int uncompressedSize) {
        int compressedSizeWithHeader = compressedPayload.length + 9;
        byte[] block = new byte[compressedSizeWithHeader];
        block[0] = magic;
        CompressedBlockInputStream.setInt32(block, 1, compressedSizeWithHeader);
        CompressedBlockInputStream.setInt32(block, 5, uncompressedSize);
        System.arraycopy(compressedPayload, 0, block, 9, compressedPayload.length);

        long[] checksum = ClickHouseCityHash.cityHash128(block, 0, compressedSizeWithHeader);

        byte[] rawBlock = new byte[16 + compressedSizeWithHeader];
        ClickHouseByteUtils.setInt64(rawBlock, 0, checksum[0]);
        ClickHouseByteUtils.setInt64(rawBlock, 8, checksum[1]);
        System.arraycopy(block, 0, rawBlock, 16, compressedSizeWithHeader);
        return rawBlock;
    }
}
