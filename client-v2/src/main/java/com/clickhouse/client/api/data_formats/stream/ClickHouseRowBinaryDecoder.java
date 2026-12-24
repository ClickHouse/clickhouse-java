package com.clickhouse.client.api.data_formats.stream;

import com.clickhouse.client.api.metadata.TableSchema;

import java.io.IOException;

/**
 * Reads the values of a {@code RowBinaryWithNamesAndTypes} stream as Java primitives.
 *
 * <p>Each call returns one value as it is in the stream, with no Java object for the value and no type conversion.
 * The caller reads the values of each row in the order of the columns of {@link #getSchema()} and converts them.
 * {@link #isAtEnd()} is the only signal of the end of the stream. After a call throws an {@link IOException}, the
 * decoder cannot continue: each subsequent call that needs bytes of the stream throws the same exception.</p>
 *
 * <p>The description of each method names the ClickHouse types that the method reads. {@link BufferedRowBinaryDecoder}
 * implements this interface and reads the stream through a buffer. Its description shows how to read
 * {@code Nullable}, {@code Array}, {@code Map} and {@code Tuple} values.
 * {@link com.clickhouse.client.api.Client#createRowBinaryDecoder} returns this type.</p>
 */
public interface ClickHouseRowBinaryDecoder {

    /**
     * Returns the columns of the header, in the order of the values of each row.
     *
     * @return schema of the stream
     */
    TableSchema getSchema();

    /**
     * Tells if the stream has no more bytes. Call it only between two rows: there, {@code true} is the correct end
     * of the result. The call can wait for the next byte of the stream.
     *
     * @return {@code true} if the stream ended
     * @throws IOException if the stream fails
     */
    boolean isAtEnd() throws IOException;

    /**
     * Reads 1 byte: {@code Int8}, {@code Bool} (0 or 1), {@code Enum8} (code), {@code Nullable} flag (1 = null).
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    byte readByte() throws IOException;

    /**
     * Reads 1 byte as an unsigned value: {@code UInt8}.
     *
     * @return value from 0 to 255
     * @throws IOException if the stream ends or fails
     */
    short readUnsignedByte() throws IOException;

    /**
     * Reads 2 bytes: {@code Int16}, {@code Enum16} (code).
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    short readShortLE() throws IOException;

    /**
     * Reads 2 bytes as an unsigned value: {@code UInt16}, {@code Date} (days since 1970-01-01).
     *
     * @return value from 0 to 65535
     * @throws IOException if the stream ends or fails
     */
    int readUnsignedShortLE() throws IOException;

    /**
     * Reads 4 bytes: {@code Int32}, {@code Date32} (days since 1970-01-01), {@code Decimal} with precision 1 to 9
     * (unscaled value).
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    int readIntLE() throws IOException;

    /**
     * Reads 4 bytes as an unsigned value: {@code UInt32}, {@code DateTime} (seconds since 1970-01-01 00:00:00 UTC),
     * {@code IPv4}.
     *
     * @return value from 0 to 4294967295
     * @throws IOException if the stream ends or fails
     */
    long readUnsignedIntLE() throws IOException;

    /**
     * Reads 8 bytes: {@code Int64}, {@code UInt64} (raw bits), {@code DateTime64(p)} (ticks of 10<sup>-p</sup>
     * seconds), {@code Decimal} with precision 10 to 18 (unscaled value), {@code UUID} (2 calls: high bits, then
     * low bits), and each word of a 128-bit or 256-bit value (low word first).
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    long readLongLE() throws IOException;

    /**
     * Reads 4 bytes: {@code Float32}.
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    float readFloatLE() throws IOException;

    /**
     * Reads 8 bytes: {@code Float64}.
     *
     * @return value
     * @throws IOException if the stream ends or fails
     */
    double readDoubleLE() throws IOException;

    /**
     * Reads an unsigned variable-length integer of 1 to 5 bytes: the length of a {@code String}, the item count of
     * an {@code Array} or a {@code Map}.
     *
     * @return value from 0 to {@link Integer#MAX_VALUE}
     * @throws IOException if the value does not fit in an {@code int}, or the stream ends or fails
     */
    int readVarInt() throws IOException;

    /**
     * Reads {@code length} bytes into a new array: {@code String}, {@code FixedString(N)}, {@code IPv6} (16 bytes,
     * big-endian). The array belongs to the caller.
     *
     * @param length number of bytes
     * @return new array of {@code length} bytes
     * @throws IOException if the stream ends or fails
     */
    byte[] readBytes(int length) throws IOException;

    /**
     * Reads {@code length} bytes into the array of the caller.
     *
     * @param destination array that receives the bytes
     * @param offset      index of the first byte in {@code destination}
     * @param length      number of bytes
     * @throws IOException if the stream ends or fails
     */
    void readBytes(byte[] destination, int offset, int length) throws IOException;
}
