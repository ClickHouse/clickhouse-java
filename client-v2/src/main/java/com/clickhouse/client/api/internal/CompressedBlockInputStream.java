package com.clickhouse.client.api.internal;

import com.clickhouse.data.ClickHouseByteUtils;
import com.clickhouse.data.ClickHouseCityHash;
import com.github.luben.zstd.Zstd;
import net.jpountz.lz4.LZ4FastDecompressor;
import net.jpountz.lz4.LZ4SafeDecompressor;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.StreamCorruptedException;
import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * {@link InputStream} that decodes ClickHouse native compressed blocks (LZ4, ZSTD, and uncompressed).
 * <p>
 * As a stream codec, this class throws {@link IOException} (never {@code ClickHouseException}):
 * <ul>
 *     <li>Clean EOF before the next block header returns {@code -1}.</li>
 *     <li>Truncated headers or payloads throw {@link IOException} (never {@link EOFException}, so binary format
 *     readers do not treat a truncated compressed block as clean end-of-result).</li>
 *     <li>Invalid magic bytes, out-of-range block sizes, checksum mismatches, and codec errors throw
 *     {@link StreamCorruptedException}.</li>
 *     <li>Other {@link IOException}s from the underlying stream (such as {@code SocketTimeoutException}) propagate
 *     unchanged.</li>
 * </ul>
 */
public class CompressedBlockInputStream extends InputStream {

    @FunctionalInterface
    private interface Lz4Decoder {
        void decompress(byte[] block, int offset, int length, byte[] output, int outputLength) throws IOException;
    }

    private final Lz4Decoder decompressor;

    private final InputStream in;

    private ByteBuffer buffer;

    private final byte[] tmpBuffer = new byte[1];

    private final int maxBlockSize;

    public CompressedBlockInputStream(InputStream in, LZ4FastDecompressor decompressor, int bufferSize) {
        this(in, decompressor, bufferSize, DEFAULT_MAX_BLOCK_SIZE);
    }

    public CompressedBlockInputStream(InputStream in, LZ4FastDecompressor decompressor, int bufferSize,
                                      int maxBlockSize) {
        this(in, bufferSize, maxBlockSize, fastDecoder(decompressor));
    }

    CompressedBlockInputStream(InputStream in, LZ4SafeDecompressor decompressor, int bufferSize, int maxBlockSize) {
        this(in, bufferSize, maxBlockSize, safeDecoder(decompressor));
    }

    private CompressedBlockInputStream(InputStream in, int bufferSize, int maxBlockSize, Lz4Decoder decompressor) {
        Objects.requireNonNull(in, "in is null");
        if (bufferSize <= 0) {
            throw new IllegalArgumentException("bufferSize must be greater than 0");
        }
        if (maxBlockSize < 1 || maxBlockSize > MAX_UNCOMPRESSED_BLOCK_SIZE) {
            throw new IllegalArgumentException("Invalid maxBlockSize: " + maxBlockSize);
        }
        this.decompressor = decompressor;
        this.in = in;
        this.maxBlockSize = maxBlockSize;
        this.buffer = ByteBuffer.allocate(bufferSize);
        this.buffer.limit(0);
    }

    private static Lz4Decoder fastDecoder(LZ4FastDecompressor decompressor) {
        Objects.requireNonNull(decompressor, "decompressor is null");
        return (block, offset, length, output, outputLength) -> {
            int consumed = decompressor.decompress(block, offset, output, 0, outputLength);
            if (consumed != length) {
                throw new StreamCorruptedException("Corrupted stream: LZ4 compressed size mismatch (expected "
                        + length + ", consumed " + consumed + ")");
            }
        };
    }

    private static Lz4Decoder safeDecoder(LZ4SafeDecompressor decompressor) {
        Objects.requireNonNull(decompressor, "decompressor is null");
        return (block, offset, length, output, outputLength) -> {
            int written = decompressor.decompress(block, offset, length, output, 0, outputLength);
            if (written != outputLength) {
                throw new StreamCorruptedException("Corrupted stream: LZ4 decompressed size mismatch (expected "
                        + outputLength + ", got " + written + ")");
            }
        };
    }

    @Override
    public int read() throws IOException {
        int n = read(tmpBuffer, 0, 1);
        return n == -1 ? -1 : tmpBuffer[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (b == null) {
            throw new NullPointerException("b is null");
        } else if (off < 0) {
            throw new IndexOutOfBoundsException("off is negative");
        } else if (len < 0) {
            throw new IndexOutOfBoundsException("len is negative");
        } else if (off + len > b.length) {
            throw new IndexOutOfBoundsException("off + len is greater than b.length");
        } else if (len == 0) {
            return 0;
        }

        int readBytes = 0;
        do {
            int remaining = Math.min(len - readBytes, buffer.remaining());
            buffer.get(b, off + readBytes, remaining);
            readBytes += remaining;
        } while (readBytes < len && refill() != -1);

        return readBytes == 0 ? -1 : readBytes;
    }

    static final byte MAGIC_LZ4 = (byte) 0x82;
    static final byte MAGIC_ZSTD_3 = (byte) 0x90;
    static final byte MAGIC_NONE = (byte) 0x02;
    static final int HEADER_LENGTH = 25;
    static final int MAGIC_NUM_POS = 16;
    // ClickHouse DBMS_MAX_COMPRESSED_SIZE (CompressionInfo.h): exactly 1 GiB (2^30).
    // The server accepts this value and rejects one byte more, for both the compressed-size
    // and the decompressed-size fields. This is the protocol ceiling, not a normal block
    // (HTTP response compression uses DBMS_DEFAULT_BUFFER_SIZE, 1 MiB).
    // Both fields are UInt32 and are read here as a signed int, so a value >= 2 GiB arrives
    // negative and fails the < 0 check. If the server raises DBMS_MAX_COMPRESSED_SIZE, raise
    // these caps as well; a valid larger block would otherwise be rejected as corrupted.
    // A limit >= 2 GiB also requires reading the fields as unsigned.
    static final int MAX_COMPRESSED_BLOCK_SIZE = 0x40000000;
    static final int MAX_UNCOMPRESSED_BLOCK_SIZE = 0x40000000;
    static final int DEFAULT_MAX_BLOCK_SIZE = 64 * 1024 * 1024;

    final byte[] headerBuff = new byte[HEADER_LENGTH];
    private int headerBytesRead;

    /**
     * Method ensures to read all bytes from the input stream.
     * In case of network connection it may be a case when not all bytes are read at once.
     * @throws IOException
     */
    private boolean readFully(byte[] b, int off, int len) throws IOException {
        int n = 0;
        if (b == headerBuff) {
            headerBytesRead = 0;
        }
        while (n < len) {
            int count;
            try {
                count = in.read(b, off + n, len - n);
            } catch (EOFException ex) {
                throw new IOException("Incomplete read: " + n + " of " + len, ex);
            }
            if (count < 0) {
                if (n == 0) {
                    return false;
                }
                throw new IOException("Incomplete read: " + n + " of " + len);
            }
            n += count;
            if (b == headerBuff) {
                headerBytesRead = n;
            }
        }

        return true;
    }

    public byte[] getHeaderBuffer() {
        return headerBuff;
    }

    public int getHeaderBytesRead() {
        return headerBytesRead;
    }

    public InputStream getInputStream() {
        return in;
    }

    private int refill() throws IOException {

        // read header
        boolean readFully = readFully(headerBuff, 0, HEADER_LENGTH);
        if (!readFully) {
            return -1;
        }

        byte magicNumber = headerBuff[MAGIC_NUM_POS];
        switch (magicNumber) {
            case MAGIC_LZ4:
            case MAGIC_ZSTD_3:
            case MAGIC_NONE:
                break;
            default:
                throw new StreamCorruptedException("Invalid LZ4 magic byte: '" + magicNumber + "'");
        }

        // 4 bytes - size of the compressed data including 9 bytes of the header
        int compressedSizeWithHeader = getInt32(headerBuff, 17);
        // 4 bytes - size of uncompressed data
        int uncompressedSize = getInt32(headerBuff, 21);

        int offset = 9;
        if (compressedSizeWithHeader < offset || compressedSizeWithHeader > MAX_COMPRESSED_BLOCK_SIZE) {
            throw new StreamCorruptedException("Corrupted stream: invalid compressed block size " + compressedSizeWithHeader);
        }
        if (uncompressedSize < 0 || uncompressedSize > MAX_UNCOMPRESSED_BLOCK_SIZE) {
            throw new StreamCorruptedException("Corrupted stream: invalid uncompressed block size " + uncompressedSize);
        }
        if (uncompressedSize > maxBlockSize) {
            throw new StreamCorruptedException("Corrupted stream: uncompressed block size " + uncompressedSize
                    + " exceeds configured limit " + maxBlockSize);
        }
        int maxCompressedSize = maxCompressedSizeWithHeader(magicNumber, maxBlockSize);
        if (compressedSizeWithHeader > maxCompressedSize) {
            throw new StreamCorruptedException("Corrupted stream: compressed block size " + compressedSizeWithHeader
                    + " exceeds limit " + maxCompressedSize + " for maxBlockSize " + maxBlockSize);
        }

        final byte[] block =  new byte[compressedSizeWithHeader];
        block[0] = magicNumber;
        setInt32(block, 1, compressedSizeWithHeader);
        setInt32(block, 5, uncompressedSize);
        // compressed data: compressed_size - 9 bytes
        int remaining = compressedSizeWithHeader - offset;

        readFully = readFully(block, offset, remaining);
        if (!readFully) {
            throw new IOException("Unexpected end of stream");
        }

        long[] real = ClickHouseCityHash.cityHash128(block, 0, compressedSizeWithHeader);
        if (real[0] != getInt64(headerBuff, 0) || real[1] != ClickHouseByteUtils.getInt64(headerBuff, 8)) {
            throw new StreamCorruptedException("Corrupted stream: checksum mismatch");
        }

        if (buffer.capacity() < uncompressedSize) {
            buffer = ByteBuffer.allocate(uncompressedSize);
        }

        switch (magicNumber) {
            case MAGIC_LZ4:
                try {
                    decompressor.decompress(block, offset, remaining, buffer.array(), uncompressedSize);
                } catch (RuntimeException e) {
                    throw streamCorrupted("Corrupted stream: LZ4 decompression failed", e);
                }
                break;
            case MAGIC_ZSTD_3: {
                long decompressed;
                try {
                    decompressed = Zstd.decompressByteArray(buffer.array(), 0, uncompressedSize, block, offset, remaining);
                } catch (RuntimeException e) {
                    throw streamCorrupted("Corrupted stream: ZSTD decompression failed", e);
                }
                if (Zstd.isError(decompressed)) {
                    throw new StreamCorruptedException("Corrupted stream: ZSTD decompression failed ("
                            + Zstd.getErrorName(decompressed) + ")");
                }
                if (decompressed != uncompressedSize) {
                    throw new StreamCorruptedException("Corrupted stream: ZSTD decompressed size mismatch (expected "
                            + uncompressedSize + ", got " + decompressed + ")");
                }
                break;
            }
            case MAGIC_NONE:
                if (remaining != uncompressedSize) {
                    throw new StreamCorruptedException("Corrupted stream: uncompressed block size mismatch (expected "
                            + uncompressedSize + ", got " + remaining + ")");
                }
                // block is not compressed - just put it.
                System.arraycopy(block, offset, buffer.array(), 0, uncompressedSize);
                break;
            default:
                throw new AssertionError("Unexpected magic byte: " + magicNumber);
        }
        buffer.position(0);
        buffer.limit(uncompressedSize);
        return uncompressedSize;
    }

    private static StreamCorruptedException streamCorrupted(String message, Throwable cause) {
        StreamCorruptedException ex = new StreamCorruptedException(message);
        ex.initCause(cause);
        return ex;
    }

    static int maxCompressedSizeWithHeader(byte magicNumber, int maxUncompressedSize) {
        long bound;
        switch (magicNumber) {
            case MAGIC_LZ4:
                bound = 9L + maxUncompressedSize + (maxUncompressedSize / 255) + 16L;
                break;
            case MAGIC_ZSTD_3:
                long zstdBound = Zstd.compressBound(maxUncompressedSize);
                bound = Zstd.isError(zstdBound) ? MAX_COMPRESSED_BLOCK_SIZE : 9L + zstdBound;
                break;
            case MAGIC_NONE:
                bound = 9L + maxUncompressedSize;
                break;
            default:
                bound = MAX_COMPRESSED_BLOCK_SIZE;
                break;
        }
        return (int) Math.min(bound, (long) MAX_COMPRESSED_BLOCK_SIZE);
    }

    /**
     * Read int32 Little Endian
     * @param bytes
     * @param offset
     * @return
     */
    static int getInt32(byte[] bytes, int offset) {
        return (0xFF & bytes[offset]) | ((0xFF & bytes[offset + 1]) << 8) | ((0xFF & bytes[offset + 2]) << 16)
                | ((0xFF & bytes[offset + 3]) << 24);
    }

    /**
     * Read int64 Little Endian
     * @param bytes
     * @param offset
     * @return
     */
    static long getInt64(byte[] bytes, int offset) {
        return (0xFFL & bytes[offset]) | ((0xFFL & bytes[offset + 1]) << 8) | ((0xFFL & bytes[offset + 2]) << 16)
                | ((0xFFL & bytes[offset + 3]) << 24) | ((0xFFL & bytes[offset + 4]) << 32)
                | ((0xFFL & bytes[offset + 5]) << 40) | ((0xFFL & bytes[offset + 6]) << 48)
                | ((0xFFL & bytes[offset + 7]) << 56);
    }

    static void setInt32(byte[] bytes, int offset, int value) {
        bytes[offset] = (byte) (0xFF & value);
        bytes[offset + 1] = (byte) (0xFF & (value >> 8));
        bytes[offset + 2] = (byte) (0xFF & (value >> 16));
        bytes[offset + 3] = (byte) (0xFF & (value >> 24));
    }

    @Override
    public void close() throws IOException {
        in.close();
    }
}
