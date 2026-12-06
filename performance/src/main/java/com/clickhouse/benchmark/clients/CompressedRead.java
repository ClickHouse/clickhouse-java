package com.clickhouse.benchmark.clients;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.data_formats.RowBinaryWithNamesAndTypesFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.internal.CompressedBlockInputStream;
import com.clickhouse.client.api.internal.CompressedBlockOutputStream;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.internal.net.jpountz.lz4.LZ4Factory;
import com.clickhouse.data.ClickHouseFormat;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.infra.Blackhole;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;

/**
 * Reads all rows of an LZ4 block-compressed response from memory with client V2: the decompression
 * ({@link CompressedBlockInputStream}) and the decoding of each value, without the network and the server.
 *
 * <p>{@link Compression#queryV2NativeLz4} reads the same kind of response but takes the bytes in large pieces
 * and decodes no value. {@link Deserializers#DeserializerOutputStreamV2} decodes the values of a response that
 * is not compressed. This benchmark is the path between them: the binary reader asks the decompressing stream
 * for 1 to 8 bytes at a time.</p>
 *
 * <p>The response is read one time through a client of this benchmark and then compressed in memory with the
 * stream that the client uses for its own requests ({@link CompressedBlockOutputStream}), in blocks of the size
 * that the server sends. The client gives no access to the compressed bytes of a response: it decompresses
 * every response that it asks the server to compress.</p>
 */
public class CompressedRead extends BenchmarkBase {

    private static final LZ4Factory LZ4_FACTORY = LZ4Factory.fastestInstance();

    private static final int BUFFER_SIZE =
            ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getOrDefault(Collections.emptyMap());

    // The server sends a compressed response in blocks of 1 MiB of data.
    private static final int BLOCK_SIZE = 1024 * 1024;

    @State(Scope.Benchmark)
    public static class CompressedState {
        byte[] compressed;

        // Iteration level so it runs after the environment and the tables are created at trial level.
        @Setup(Level.Iteration)
        public void setup(DataState dataState) throws Exception {
            if (compressed != null) {
                return;
            }
            final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (Client client = getClientV2IncludeDb(false);
                 QueryResponse response = client.query(getSelectQuery(dataState.tableNameFilled),
                         new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes)).get();
                 OutputStream out = new CompressedBlockOutputStream.LZ4OutputStream(bytes,
                         LZ4_FACTORY.fastCompressor(), BLOCK_SIZE)) {
                response.getInputStream().transferTo(out);
            }
            compressed = bytes.toByteArray();
        }
    }

    @Benchmark
    public void decodeV2(DataState dataState, CompressedState state, Blackhole blackhole) throws Exception {
        try (InputStream input = new CompressedBlockInputStream(new ByteArrayInputStream(state.compressed),
                LZ4_FACTORY.fastDecompressor(), BUFFER_SIZE);
             RowBinaryWithNamesAndTypesFormatReader reader = new RowBinaryWithNamesAndTypesFormatReader(input,
                     new QuerySettings()
                             .setUseTimeZone("UTC")
                             .setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes),
                     new BinaryStreamReader.DefaultByteBufferAllocator())) {
            final int columnCount = dataState.dataSet.getSchema().getColumns().size();
            while (reader.next() != null) {
                for (int i = 1; i <= columnCount; i++) {
                    blackhole.consume(reader.readValue(i));
                }
            }
        }
    }
}
