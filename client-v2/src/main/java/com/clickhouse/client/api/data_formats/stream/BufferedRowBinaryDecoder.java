package com.clickhouse.client.api.data_formats.stream;

import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Decodes the values of a {@code RowBinaryWithNamesAndTypes} stream. See {@link ClickHouseRowBinaryDecoder} for the
 * calls and for the ClickHouse types that each call reads.
 *
 * <p>The constructor reads the header. The caller then reads the values of each row in the order of the columns of
 * {@link #getSchema()}:</p>
 * <ul>
 * <li>{@code Nullable(T)}: {@link #readByte()} gives the flag (1 = null). Read {@code T} if the flag is 0.</li>
 * <li>{@code Array(T)}, {@code Map(K, V)}: {@link #readVarInt()} gives the item count. Then read each {@code T},
 *     or each {@code K} and {@code V}.</li>
 * <li>{@code Tuple(...)}: read its fields in order. {@code LowCardinality(T)}: read it as {@code T}.</li>
 * <li>Other types ({@code JSON}, {@code Variant}, {@code Dynamic} and others):
 *     {@link com.clickhouse.client.api.data_formats.RowBinaryObjectReader} reads the value as a Java object.</li>
 * </ul>
 *
 * <p>The decoder takes the values from a buffer of {@link #DEFAULT_BUFFER_SIZE} bytes, or of the size given to the
 * constructor. With ClickHouse compression of the response (the default), a read of the stream returns only when it
 * has a full buffer or the result ends. Thus the rows can arrive later than with the record readers, and a smaller
 * buffer makes this wait shorter. If the stream fails during a read, the decoder throws the failure and does not
 * return the rows of that read. A stream that ends in a value causes an {@link EOFException}.</p>
 *
 * <p>The decoder does not close the stream. It is not thread-safe.</p>
 */
public final class BufferedRowBinaryDecoder implements ClickHouseRowBinaryDecoder {

    /**
     * Default size of the buffer in bytes.
     */
    // 64 KiB was the fastest size in a rough timing with ClickHouse LZ4 blocks, and a larger buffer gave no gain.
    // A smaller buffer makes the decoder slower, and the wait for the stream shorter.
    public static final int DEFAULT_BUFFER_SIZE = 64 * 1024;

    // The buffer must hold the widest fixed-width value.
    private static final int MIN_BUFFER_SIZE = Long.BYTES;

    private static final String END_OF_STREAM = "End of stream reached before reading all data";

    private final InputStream input;

    private final byte[] buffer;

    // Little-endian view of the buffer.
    private final ByteBuffer view;

    private final TableSchema schema;

    // The bytes from position to limit are read from the stream and not given to the caller yet.
    private int position;

    private int limit;

    private boolean endOfStream;

    private IOException failure;

    /**
     * Creates a decoder with a buffer of {@link #DEFAULT_BUFFER_SIZE} bytes and reads the header.
     *
     * @param input stream of the {@code RowBinaryWithNamesAndTypes} format
     * @throws IOException              if the header cannot be read
     * @throws IllegalArgumentException if the header has a column type that the client does not know
     */
    public BufferedRowBinaryDecoder(InputStream input) throws IOException {
        this(input, DEFAULT_BUFFER_SIZE);
    }

    /**
     * Creates a decoder and reads the header. A stream with no bytes is a result with no columns and no rows.
     *
     * @param input      stream of the {@code RowBinaryWithNamesAndTypes} format
     * @param bufferSize size of the buffer in bytes, at least 8
     * @throws IOException              if the header cannot be read
     * @throws IllegalArgumentException if the buffer is too small, or the header has a column type that the
     *                                  client does not know
     */
    public BufferedRowBinaryDecoder(InputStream input, int bufferSize) throws IOException {
        this.input = Objects.requireNonNull(input, "input");
        if (bufferSize < MIN_BUFFER_SIZE) {
            throw new IllegalArgumentException("Buffer size " + bufferSize + " is less than " + MIN_BUFFER_SIZE);
        }
        this.buffer = new byte[bufferSize];
        this.view = ByteBuffer.wrap(buffer).order(ByteOrder.LITTLE_ENDIAN);
        this.schema = readHeader();
    }

    @Override
    public TableSchema getSchema() {
        return schema;
    }

    @Override
    public boolean isAtEnd() throws IOException {
        return position == limit && !fill(1);
    }

    @Override
    public byte readByte() throws IOException {
        if (position == limit) {
            require(1);
        }
        return buffer[position++];
    }

    @Override
    public short readUnsignedByte() throws IOException {
        return (short) (readByte() & 0xFF);
    }

    @Override
    public short readShortLE() throws IOException {
        if (limit - position < Short.BYTES) {
            require(Short.BYTES);
        }
        short value = view.getShort(position);
        position += Short.BYTES;
        return value;
    }

    @Override
    public int readUnsignedShortLE() throws IOException {
        return readShortLE() & 0xFFFF;
    }

    @Override
    public int readIntLE() throws IOException {
        if (limit - position < Integer.BYTES) {
            require(Integer.BYTES);
        }
        int value = view.getInt(position);
        position += Integer.BYTES;
        return value;
    }

    @Override
    public long readUnsignedIntLE() throws IOException {
        return readIntLE() & 0xFFFFFFFFL;
    }

    @Override
    public long readLongLE() throws IOException {
        if (limit - position < Long.BYTES) {
            require(Long.BYTES);
        }
        long value = view.getLong(position);
        position += Long.BYTES;
        return value;
    }

    @Override
    public float readFloatLE() throws IOException {
        return Float.intBitsToFloat(readIntLE());
    }

    @Override
    public double readDoubleLE() throws IOException {
        return Double.longBitsToDouble(readLongLE());
    }

    @Override
    public int readVarInt() throws IOException {
        if (position < limit) {
            byte b = buffer[position];
            if (b >= 0) {
                position++;
                return b;
            }
        }
        return readVarIntOfManyBytes();
    }

    @Override
    public byte[] readBytes(int length) throws IOException {
        if (length < 0) {
            throw new IllegalArgumentException("Negative length: " + length);
        }
        byte[] bytes = new byte[length];
        readBytes(bytes, 0, length);
        return bytes;
    }

    @Override
    public void readBytes(byte[] destination, int offset, int length) throws IOException {
        if (offset < 0 || length < 0 || length > destination.length - offset) {
            throw new IndexOutOfBoundsException("offset " + offset + ", length " + length
                    + ", array length " + destination.length);
        }
        if (length <= limit - position) {
            System.arraycopy(buffer, position, destination, offset, length);
            position += length;
        } else {
            readBytesAcrossBuffer(destination, offset, length);
        }
    }

    private TableSchema readHeader() throws IOException {
        // The column count is not trusted: the lists grow with the items that the stream really has.
        List<ClickHouseColumn> columns = new ArrayList<>();
        if (!isAtEnd()) {
            int count = readVarInt();
            List<String> names = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                names.add(readString());
            }
            for (int i = 0; i < count; i++) {
                columns.add(ClickHouseColumn.of(names.get(i), readString()));
            }
        }
        return new TableSchema(columns);
    }

    private String readString() throws IOException {
        int length = readVarInt();
        if (length <= limit - position) {
            String value = new String(buffer, position, length, StandardCharsets.UTF_8);
            position += length;
            return value;
        }
        return new String(readBytes(length), StandardCharsets.UTF_8);
    }

    private int readVarIntOfManyBytes() throws IOException {
        int value = 0;
        for (int shift = 0; shift < 28; shift += 7) {
            byte b = readByte();
            value |= (b & 0x7F) << shift;
            if (b >= 0) {
                return value;
            }
        }
        // The fifth byte holds the bits 28 to 30 of an int.
        byte last = readByte();
        if ((last & 0xF8) != 0) {
            throw fail(new IOException("VarInt is too large for int"));
        }
        return value | last << 28;
    }

    private void readBytesAcrossBuffer(byte[] destination, int offset, int length) throws IOException {
        int done = limit - position;
        System.arraycopy(buffer, position, destination, offset, done);
        position = 0;
        limit = 0;
        while (done < length) {
            int missing = length - done;
            if (missing >= buffer.length) {
                // All these bytes are for the caller: read them into the array of the caller.
                done += readFromStream(destination, offset + done, missing);
            } else {
                if (!readIntoBuffer()) {
                    throw fail(new EOFException(END_OF_STREAM));
                }
                int copied = Math.min(missing, limit);
                System.arraycopy(buffer, 0, destination, offset + done, copied);
                done += copied;
                if (copied == limit) {
                    limit = 0;
                } else {
                    position = copied;
                }
            }
        }
    }

    private void require(int count) throws IOException {
        if (!fill(count)) {
            throw fail(new EOFException(END_OF_STREAM));
        }
    }

    /**
     * Moves the bytes that are not read yet to the start of the buffer, then reads from the stream until the buffer
     * holds {@code count} bytes. {@code count} is not more than the size of the buffer.
     *
     * @return {@code false} if the stream ends before
     */
    private boolean fill(int count) throws IOException {
        if (position > 0) {
            limit -= position;
            System.arraycopy(buffer, position, buffer, 0, limit);
            position = 0;
        }
        while (limit < count) {
            if (!readIntoBuffer()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Reads one time from the stream into the free part of the buffer. The read returns the bytes that the stream
     * has, which can be fewer than the free part.
     *
     * @return {@code false} at the end of the stream
     */
    private boolean readIntoBuffer() throws IOException {
        if (failure != null) {
            throw failure;
        }
        if (endOfStream) {
            return false;
        }
        int read;
        try {
            read = input.read(buffer, limit, buffer.length - limit);
        } catch (IOException e) {
            throw fail(e);
        }
        if (read < 0) {
            endOfStream = true;
            return false;
        }
        limit += read;
        return true;
    }

    /**
     * Reads one time from the stream into the array of the caller.
     *
     * @return number of bytes read, 0 or more
     */
    private int readFromStream(byte[] destination, int offset, int length) throws IOException {
        if (failure != null) {
            throw failure;
        }
        int read = -1;
        if (!endOfStream) {
            try {
                read = input.read(destination, offset, length);
            } catch (IOException e) {
                throw fail(e);
            }
        }
        if (read < 0) {
            endOfStream = true;
            throw fail(new EOFException(END_OF_STREAM));
        }
        return read;
    }

    // After a failure the buffer is empty, so each subsequent call comes to the stream and throws the failure.
    private IOException fail(IOException e) {
        failure = e;
        position = 0;
        limit = 0;
        return e;
    }
}
