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
 * Reads the values of a {@code RowBinaryWithNamesAndTypes} stream as Java primitives.
 *
 * <p>This is the stream layer of the binary readers. Each call returns one value as it is in the stream: epoch
 * days, seconds or ticks, unscaled decimals, raw {@code UInt64} bits. The reader creates no Java object for a
 * value, does not convert types and does not use a time zone. The record layer
 * ({@link com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader}) returns converted Java objects
 * instead. This package does not use the record layer.</p>
 *
 * <p>The caller owns the column order and the type conversion. The constructor reads the header. The caller makes
 * one read function for each column of {@link #getSchema()}, one time for a stream, and calls these functions in
 * the header order for each row:</p>
 * <pre>{@code
 * RowBinaryPrimitiveReader in = client.createRowBinaryPrimitiveReader(response);
 * ColumnReader[] plan = plan(in.getSchema());           // application code
 * while (!in.isAtEnd()) {
 *     for (int i = 0; i < plan.length; i++) {
 *         plan[i].read(in, row, i);
 *     }
 *     emit(row);
 * }
 * // one plan entry, DateTime64(3) to microseconds:
 * ColumnReader ts = (in, row, i) -> row.setLong(i, in.readLongLE() * 1000);
 * }</pre>
 *
 * <table>
 * <caption>Call for each ClickHouse type</caption>
 * <tr><th>Call</th><th>Java type</th><th>ClickHouse types</th></tr>
 * <tr><td>{@link #readByte()}</td><td>{@code byte}</td>
 *     <td>{@code Int8}, {@code Bool} (0 or 1), {@code Enum8} (code), {@code Nullable} flag (1 = null)</td></tr>
 * <tr><td>{@link #readUnsignedByte()}</td><td>{@code short}</td><td>{@code UInt8}</td></tr>
 * <tr><td>{@link #readShortLE()}</td><td>{@code short}</td><td>{@code Int16}, {@code Enum16} (code)</td></tr>
 * <tr><td>{@link #readUnsignedShortLE()}</td><td>{@code int}</td><td>{@code UInt16}, {@code Date} (days)</td></tr>
 * <tr><td>{@link #readIntLE()}</td><td>{@code int}</td>
 *     <td>{@code Int32}, {@code Date32} (days), {@code Decimal} with precision 1 to 9 (unscaled)</td></tr>
 * <tr><td>{@link #readUnsignedIntLE()}</td><td>{@code long}</td>
 *     <td>{@code UInt32}, {@code DateTime} (seconds), {@code IPv4}</td></tr>
 * <tr><td>{@link #readLongLE()}</td><td>{@code long}</td>
 *     <td>{@code Int64}, {@code UInt64} (raw bits), {@code DateTime64(p)} (ticks of 10<sup>-p</sup> s),
 *     {@code Decimal} with precision 10 to 18 (unscaled), {@code UUID} (2 calls: high bits, then low bits)</td></tr>
 * <tr><td>2 or 4 calls of {@link #readLongLE()}</td><td>{@code long} for each word, low word first</td>
 *     <td>{@code Int128}, {@code UInt128}, {@code Decimal} with precision 19 to 38 (2 words);
 *     {@code Int256}, {@code UInt256}, {@code Decimal} with precision 39 to 76 (4 words)</td></tr>
 * <tr><td>{@link #readFloatLE()}</td><td>{@code float}</td><td>{@code Float32}</td></tr>
 * <tr><td>{@link #readDoubleLE()}</td><td>{@code double}</td><td>{@code Float64}</td></tr>
 * <tr><td>{@link #readVarInt()}</td><td>{@code int}</td>
 *     <td>{@code String} length, {@code Array} and {@code Map} item count</td></tr>
 * <tr><td>{@link #readBytes(int)}, {@link #readBytes(byte[], int, int)}</td><td>{@code byte[]}</td>
 *     <td>{@code String}, {@code FixedString(N)}, {@code IPv6} (16 bytes, big-endian)</td></tr>
 * </table>
 *
 * <p>All values are little-endian, except {@code IPv6}. A call for an unsigned type returns the next wider Java
 * type, so its result is not negative. {@code UInt64} has no wider primitive type: a value of
 * 2<sup>63</sup> or more is negative.</p>
 * <ul>
 * <li>{@code Nullable(T)}: the flag, then {@code T} if the flag is 0.</li>
 * <li>{@code Array(T)}, {@code Map(K, V)}: {@link #readVarInt()} gives the item count. Then read each {@code T},
 *     or each {@code K} and {@code V}.</li>
 * <li>{@code Tuple(...)}: its fields in order. {@code LowCardinality(T)}: the same as {@code T}.</li>
 * <li>Other types ({@code JSON}, {@code Variant}, {@code Dynamic}, {@code Time}, geo types, and others):
 *     {@link com.clickhouse.client.api.data_formats.RowBinaryObjectDecoder} reads the value from this reader and
 *     returns a Java object.</li>
 * </ul>
 *
 * <p>The stream ends correctly only between two rows, and {@link #isAtEnd()} is the only signal of this end. A
 * stream that ends in a value causes an {@link EOFException}. After a call throws an {@link IOException}, the
 * reader cannot continue: each subsequent call that needs bytes of the stream throws the same exception.</p>
 *
 * <p>The reader decodes the values from a buffer, which it fills from the stream. With the stream of a
 * {@link com.clickhouse.client.api.query.QueryResponse} that has no compression or ClickHouse compression (the
 * default), the reader does not wait for, and does not fail on, bytes that the caller did not ask for: a row
 * that the stream has is available to the caller before the stream waits or fails. With other streams (for
 * example, with HTTP compression), the reader asks the stream for a full buffer, as a
 * {@link java.io.BufferedInputStream} does.</p>
 *
 * <p>The reader keeps only its buffer and the schema. A returned array belongs to the caller. The reader does not
 * close the stream. It is not thread-safe.</p>
 */
public final class RowBinaryPrimitiveReader {

    /**
     * Default size of the buffer in bytes.
     */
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

    // available() of the stream gave a count of the bytes that the stream holds; see readIntoBuffer.
    private boolean streamCountsHeldBytes;

    private boolean streamWasRead;

    /**
     * Creates a reader with a buffer of {@link #DEFAULT_BUFFER_SIZE} bytes and reads the header.
     *
     * @param input stream of the {@code RowBinaryWithNamesAndTypes} format
     * @throws IOException              if the header cannot be read
     * @throws IllegalArgumentException if the header has a column type that the client does not know
     */
    public RowBinaryPrimitiveReader(InputStream input) throws IOException {
        this(input, DEFAULT_BUFFER_SIZE);
    }

    /**
     * Creates a reader and reads the header. A stream with no bytes is a result with no columns and no rows.
     *
     * @param input      stream of the {@code RowBinaryWithNamesAndTypes} format
     * @param bufferSize size of the buffer in bytes, at least 8
     * @throws IOException              if the header cannot be read
     * @throws IllegalArgumentException if the buffer is too small, or the header has a column type that the
     *                                  client does not know
     */
    public RowBinaryPrimitiveReader(InputStream input, int bufferSize) throws IOException {
        this.input = Objects.requireNonNull(input, "input");
        if (bufferSize < MIN_BUFFER_SIZE) {
            throw new IllegalArgumentException("Buffer size " + bufferSize + " is less than " + MIN_BUFFER_SIZE);
        }
        this.buffer = new byte[bufferSize];
        this.view = ByteBuffer.wrap(buffer).order(ByteOrder.LITTLE_ENDIAN);
        this.schema = readHeader();
    }

    /**
     * Returns the columns of the header, in the order of the values of each row.
     *
     * @return schema of the stream
     */
    public TableSchema getSchema() {
        return schema;
    }

    /**
     * Tells if the stream has no more bytes. Call it only between two rows: there, {@code true} is the correct end
     * of the result. The call can wait for the next byte of the stream.
     *
     * @return {@code true} if the stream ended
     * @throws IOException if the stream fails
     */
    public boolean isAtEnd() throws IOException {
        return position == limit && !fill(1);
    }

    /**
     * Reads 1 byte: {@code Int8}, {@code Bool} (0 or 1), {@code Enum8} (code), {@code Nullable} flag (1 = null).
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    public byte readByte() throws IOException {
        if (position == limit) {
            require(1);
        }
        return buffer[position++];
    }

    /**
     * Reads 1 byte as an unsigned value: {@code UInt8}.
     *
     * @return value from 0 to 255
     * @throws IOException if the stream ends or fails
     */
    public short readUnsignedByte() throws IOException {
        return (short) (readByte() & 0xFF);
    }

    /**
     * Reads 2 bytes: {@code Int16}, {@code Enum16} (code).
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    public short readShortLE() throws IOException {
        if (limit - position < Short.BYTES) {
            require(Short.BYTES);
        }
        short value = view.getShort(position);
        position += Short.BYTES;
        return value;
    }

    /**
     * Reads 2 bytes as an unsigned value: {@code UInt16}, {@code Date} (days since 1970-01-01).
     *
     * @return value from 0 to 65535
     * @throws IOException if the stream ends or fails
     */
    public int readUnsignedShortLE() throws IOException {
        return readShortLE() & 0xFFFF;
    }

    /**
     * Reads 4 bytes: {@code Int32}, {@code Date32} (days since 1970-01-01), {@code Decimal} with precision 1 to 9
     * (unscaled value).
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    public int readIntLE() throws IOException {
        if (limit - position < Integer.BYTES) {
            require(Integer.BYTES);
        }
        int value = view.getInt(position);
        position += Integer.BYTES;
        return value;
    }

    /**
     * Reads 4 bytes as an unsigned value: {@code UInt32}, {@code DateTime} (seconds since 1970-01-01 00:00:00 UTC),
     * {@code IPv4}.
     *
     * @return value from 0 to 4294967295
     * @throws IOException if the stream ends or fails
     */
    public long readUnsignedIntLE() throws IOException {
        return readIntLE() & 0xFFFFFFFFL;
    }

    /**
     * Reads 8 bytes: {@code Int64}, {@code UInt64} (raw bits), {@code DateTime64(p)} (ticks of 10<sup>-p</sup>
     * seconds), {@code Decimal} with precision 10 to 18 (unscaled value), {@code UUID} (2 calls: high bits, then
     * low bits), and each word of a 128-bit or 256-bit value (low word first).
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    public long readLongLE() throws IOException {
        if (limit - position < Long.BYTES) {
            require(Long.BYTES);
        }
        long value = view.getLong(position);
        position += Long.BYTES;
        return value;
    }

    /**
     * Reads 4 bytes: {@code Float32}.
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    public float readFloatLE() throws IOException {
        return Float.intBitsToFloat(readIntLE());
    }

    /**
     * Reads 8 bytes: {@code Float64}.
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    public double readDoubleLE() throws IOException {
        return Double.longBitsToDouble(readLongLE());
    }

    /**
     * Reads an unsigned variable-length integer of 1 to 5 bytes: the length of a {@code String}, the item count of
     * an {@code Array} or a {@code Map}.
     *
     * @return value from 0 to {@link Integer#MAX_VALUE}
     * @throws IOException if the value does not fit in an {@code int}, or the stream ends or fails
     */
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

    /**
     * Reads {@code length} bytes into a new array: {@code String}, {@code FixedString(N)}, {@code IPv6} (16 bytes,
     * big-endian). The array belongs to the caller.
     *
     * @param length number of bytes
     * @return new array of {@code length} bytes
     * @throws IOException if the stream ends or fails
     */
    public byte[] readBytes(int length) throws IOException {
        if (length < 0) {
            throw new IllegalArgumentException("Negative length: " + length);
        }
        byte[] bytes = new byte[length];
        readBytes(bytes, 0, length);
        return bytes;
    }

    /**
     * Reads {@code length} bytes into the array of the caller.
     *
     * @param destination array that receives the bytes
     * @param offset      index of the first byte in {@code destination}
     * @param length      number of bytes
     * @throws IOException if the stream ends or fails
     */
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
                if (!readIntoBuffer(missing)) {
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
            if (!readIntoBuffer(count - limit)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Reads one time from the stream into the free part of the buffer.
     *
     * <p>A stream of ClickHouse compressed blocks fills one read from as many blocks as the read asks for. Thus
     * a read that asks for more than the current block waits for the next block, and loses the bytes of the
     * current block if the next block fails. For such a stream, {@link InputStream#available()} is the count of
     * the bytes of the current block. For other streams, the number can be 0 at all times, or only a flag: 1 while
     * the stream has not ended. The reader takes a number larger than the {@code needed} bytes as a count:</p>
     * <ul>
     * <li>The stream holds more than the {@code needed} bytes: the read asks for the bytes that it holds.</li>
     * <li>If not, and the stream gave a count before: the stream must get bytes from its source. The read asks only
     *     for the {@code needed} bytes. The first read does the same, because a stream holds no bytes before
     *     it.</li>
     * <li>If not, and the stream gave no count until now: the read asks for all the free bytes of the buffer, as a
     *     {@link java.io.BufferedInputStream} does. A read of such a stream returns when it has some bytes.</li>
     * </ul>
     *
     * @return {@code false} at the end of the stream
     */
    private boolean readIntoBuffer(int needed) throws IOException {
        if (failure != null) {
            throw failure;
        }
        if (endOfStream) {
            return false;
        }
        int read;
        try {
            int free = buffer.length - limit;
            int held = input.available();
            int length;
            if (held > needed) {
                streamCountsHeldBytes = true;
                length = Math.min(held, free);
            } else if (streamCountsHeldBytes || !streamWasRead) {
                length = needed;
            } else {
                length = free;
            }
            streamWasRead = true;
            read = input.read(buffer, limit, length);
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
