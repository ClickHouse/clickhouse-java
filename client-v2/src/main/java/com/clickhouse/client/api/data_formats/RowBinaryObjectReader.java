package com.clickhouse.client.api.data_formats;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.data_formats.internal.AbstractBinaryFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.data_formats.stream.ClickHouseRowBinaryDecoder;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

/**
 * Reads one value of a {@link ClickHouseRowBinaryDecoder} as a Java object.
 *
 * <p>This is the part of the record layer for a caller of the stream layer. A caller reads the values of most
 * columns as primitives from the {@link ClickHouseRowBinaryDecoder}. For a value that the caller does not decode
 * ({@code JSON}, {@code Variant}, {@code Dynamic}, {@code Time}, geo types, and others), {@link #readValue} reads
 * that one value from the same decoder, at its current position, and returns the Java object that
 * {@link ClickHouseBinaryFormatReader#readValue(int)} returns for this column type. Then the next value starts at
 * the position of the decoder:</p>
 * <pre>{@code
 * ClickHouseRowBinaryDecoder in = client.createRowBinaryDecoder(response);
 * RowBinaryObjectReader objects = new RowBinaryObjectReader(response.getSettings());
 * ClickHouseColumn payloadColumn = in.getSchema().getColumnByName("payload");
 * while (!in.isAtEnd()) {
 *     long id = in.readLongLE();                            // Int64: the caller reads it
 *     Object payload = objects.readValue(in, payloadColumn); // JSON: this class builds an object
 *     long ts = in.readLongLE();                            // DateTime64: starts immediately after the JSON value
 * }
 * }</pre>
 *
 * <p>This class holds the settings that only the building of objects uses: the time zone, the type hints, the
 * layout of {@code JSON} values ({@code output_format_binary_write_json_as_string}), and binary string support
 * ({@code binary_string_support}). An instance can read from more than one {@link ClickHouseRowBinaryDecoder}. It is
 * not thread-safe.</p>
 */
public final class RowBinaryObjectReader {

    private final DecoderInputStream input = new DecoderInputStream();

    private final BinaryStreamReader valueReader;

    /**
     * Creates a reader with no type hints.
     *
     * @param settings settings of the query that gave the values, usually
     *                 {@link com.clickhouse.client.api.query.QueryResponse#getSettings()}
     * @throws ClientException if the settings give no time zone
     */
    public RowBinaryObjectReader(QuerySettings settings) {
        this(settings, AbstractBinaryFormatReader.NO_TYPE_HINT_MAPPING);
    }

    /**
     * Creates a reader.
     *
     * @param settings        settings of the query that gave the values, usually
     *                        {@link com.clickhouse.client.api.query.QueryResponse#getSettings()}
     * @param typeHintMapping Java class to return for a ClickHouse type, as in
     *                        {@link com.clickhouse.client.api.Client.Builder#typeHintMapping(Map)}
     * @throws ClientException if the settings give no time zone
     */
    public RowBinaryObjectReader(QuerySettings settings, Map<ClickHouseDataType, Class<?>> typeHintMapping) {
        this.valueReader = AbstractBinaryFormatReader.createBinaryStreamReader(input, settings,
                new BinaryStreamReader.DefaultByteBufferAllocator(), typeHintMapping);
    }

    /**
     * Reads the value of {@code column} that starts at the current position of {@code in}. For a
     * {@code Nullable} column, the value includes the null flag.
     *
     * <p>After this method throws an exception, do not read from {@code in} again: its position can be in the
     * value.</p>
     *
     * @param in     decoder positioned at the start of the value
     * @param column column of the value, from {@link ClickHouseRowBinaryDecoder#getSchema()}
     * @param <T>    Java type of the value
     * @return the value, or {@code null} for a null value
     * @throws IOException     if the stream ends in the value or fails; {@code in} throws the same exception
     *                         from then on
     * @throws ClientException if the bytes are not a value of the column that the client can read
     */
    public <T> T readValue(ClickHouseRowBinaryDecoder in, ClickHouseColumn column) throws IOException {
        input.decoder = in;
        try {
            return valueReader.readValue(column);
        } catch (IOException | RuntimeException e) {
            if (input.failure != null) {
                // The stream ended or failed. The value reader can wrap this failure; the caller gets it as the
                // decoder throws it.
                throw input.failure;
            }
            if (e instanceof ClientException) {
                throw (ClientException) e;
            }
            // Bytes that are not a value, for example a length that is too large for an int.
            throw new ClientException("Failed to read value for column " + column.getColumnName(), e);
        } finally {
            input.decoder = null;
            input.failure = null;
        }
    }

    /**
     * Gives the bytes of a {@link ClickHouseRowBinaryDecoder}, from its current position, as an {@link InputStream}.
     * A read takes from the decoder exactly the bytes that it returns. The stream has no end: a value that the
     * decoder cannot give is a failure of the decoder, which the decoder keeps.
     */
    private static final class DecoderInputStream extends InputStream {

        private ClickHouseRowBinaryDecoder decoder;

        private IOException failure;

        @Override
        public int read() throws IOException {
            try {
                return decoder.readByte() & 0xFF;
            } catch (IOException e) {
                failure = e;
                throw e;
            }
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            try {
                decoder.readBytes(b, off, len);
                return len;
            } catch (IOException e) {
                failure = e;
                throw e;
            }
        }
    }
}
