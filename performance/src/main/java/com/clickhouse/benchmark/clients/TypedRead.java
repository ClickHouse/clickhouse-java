package com.clickhouse.benchmark.clients;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.data_formats.RowBinaryWithNamesAndTypesFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseFormat;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.infra.Blackhole;

import java.io.InputStream;
import java.util.List;

/**
 * Reads all rows with client V2 and takes each value one time, with the getter of its type
 * ({@code getLong}, {@code getDouble}, {@code getString} and so on) and never with {@code readValue}.
 * An application that knows its columns reads a result this way.
 *
 * <p>{@link QueryClient#queryV2} takes each value as an object. {@link QueryClient#queryV2WithTypes} takes each
 * value two times: as an object and with the getter. This benchmark is the case between them.</p>
 *
 * <p>{@link #queryV2} reads the response of a query. {@link #decodeV2} reads the same response from memory,
 * without the network and the server. Its stream has no lock: the {@code read} methods of
 * {@link java.io.ByteArrayInputStream} are synchronized, and the reader calls them for each value.</p>
 */
public class TypedRead extends BenchmarkBase {

    private static final int BYTE = 0;
    private static final int SHORT = 1;
    private static final int INTEGER = 2;
    private static final int LONG = 3;
    private static final int BIG_INTEGER = 4;
    private static final int FLOAT = 5;
    private static final int DOUBLE = 6;
    private static final int STRING = 7;
    private static final int LOCAL_DATE = 8;
    private static final int ZONED_DATE_TIME = 9;

    @State(Scope.Benchmark)
    public static class ResponseState {
        byte[] response;

        // Iteration level so it runs after the environment and the tables are created at trial level.
        @Setup(Level.Iteration)
        public void setup(DataState dataState) throws Exception {
            if (response != null) {
                return;
            }
            try (Client client = getClientV2IncludeDb(false);
                 QueryResponse queryResponse = client.query(getSelectQuery(dataState.tableNameFilled),
                         new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes)).get()) {
                response = queryResponse.getInputStream().readAllBytes();
            }
        }
    }

    @Benchmark
    public void queryV2(DataState dataState, Blackhole blackhole) throws Exception {
        try (QueryResponse response = clientV2.query(getSelectQuery(dataState.tableNameFilled)).get()) {
            readAll(clientV2.newBinaryFormatReader(response), blackhole);
        }
    }

    @Benchmark
    public void decodeV2(ResponseState state, Blackhole blackhole) throws Exception {
        readAll(new RowBinaryWithNamesAndTypesFormatReader(new ArrayInput(state.response),
                new QuerySettings()
                        .setUseTimeZone("UTC")
                        .setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes),
                new BinaryStreamReader.DefaultByteBufferAllocator()), blackhole);
    }

    private static void readAll(ClickHouseBinaryFormatReader reader, Blackhole blackhole) {
        final int[] getters = gettersOf(reader.getSchema().getColumns());
        while (reader.next() != null) {
            for (int i = 0; i < getters.length; i++) {
                final int index = i + 1;
                switch (getters[i]) {
                    case BYTE: blackhole.consume(reader.getByte(index)); break;
                    case SHORT: blackhole.consume(reader.getShort(index)); break;
                    case INTEGER: blackhole.consume(reader.getInteger(index)); break;
                    case LONG: blackhole.consume(reader.getLong(index)); break;
                    case BIG_INTEGER: blackhole.consume(reader.getBigInteger(index)); break;
                    case FLOAT: blackhole.consume(reader.getFloat(index)); break;
                    case DOUBLE: blackhole.consume(reader.getDouble(index)); break;
                    case STRING: blackhole.consume(reader.getString(index)); break;
                    case LOCAL_DATE: blackhole.consume(reader.getLocalDate(index)); break;
                    case ZONED_DATE_TIME: blackhole.consume(reader.getZonedDateTime(index)); break;
                    default: throw new IllegalStateException();
                }
            }
        }
    }

    /**
     * Chooses the getter of each column one time for a response, so that the loop over the values
     * does not look at the column again.
     */
    private static int[] gettersOf(List<ClickHouseColumn> columns) {
        final int[] getters = new int[columns.size()];
        for (int i = 0; i < getters.length; i++) {
            final ClickHouseColumn column = columns.get(i);
            switch (column.getDataType()) {
                case Int8: getters[i] = BYTE; break;
                case Int16:
                case UInt8: getters[i] = SHORT; break;
                case Int32:
                case UInt16: getters[i] = INTEGER; break;
                case Int64:
                case UInt32: getters[i] = LONG; break;
                case UInt64: getters[i] = BIG_INTEGER; break;
                case Float32: getters[i] = FLOAT; break;
                case Float64: getters[i] = DOUBLE; break;
                case String:
                case FixedString: getters[i] = STRING; break;
                case Date:
                case Date32: getters[i] = LOCAL_DATE; break;
                case DateTime:
                case DateTime32:
                case DateTime64: getters[i] = ZONED_DATE_TIME; break;
                default: throw new IllegalStateException("No getter in this benchmark for "
                        + column.getOriginalTypeName());
            }
        }
        return getters;
    }

    /**
     * Gives the bytes of an array, with no lock.
     */
    private static final class ArrayInput extends InputStream {
        private final byte[] data;
        private int position;

        ArrayInput(byte[] data) {
            this.data = data;
        }

        @Override
        public int read() {
            return position < data.length ? data[position++] & 0xFF : -1;
        }

        @Override
        public int read(byte[] target, int offset, int length) {
            if (length == 0) {
                return 0;
            }
            final int count = Math.min(length, data.length - position);
            if (count <= 0) {
                return -1;
            }
            System.arraycopy(data, position, target, offset, count);
            position += count;
            return count;
        }

        @Override
        public int available() {
            return data.length - position;
        }
    }
}
