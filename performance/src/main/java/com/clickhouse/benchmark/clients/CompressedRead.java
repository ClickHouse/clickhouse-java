package com.clickhouse.benchmark.clients;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.data_formats.RowBinaryWithNamesAndTypesFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.internal.CompressedBlockInputStream;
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
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

import static com.clickhouse.benchmark.TestEnvironment.DB_NAME;
import static com.clickhouse.benchmark.TestEnvironment.getHost;
import static com.clickhouse.benchmark.TestEnvironment.getPassword;
import static com.clickhouse.benchmark.TestEnvironment.getPort;
import static com.clickhouse.benchmark.TestEnvironment.getUsername;
import static com.clickhouse.benchmark.TestEnvironment.isSsl;

/**
 * Reads all rows of an LZ4 block-compressed response from memory with client V2: the decompression
 * ({@link CompressedBlockInputStream}) and the decoding of each value, without the network and the server.
 *
 * <p>{@link Compression#queryV2NativeLz4} reads the same kind of response but takes the bytes in large pieces
 * and decodes no value. {@link Deserializers#DeserializerOutputStreamV2} decodes the values of a response that
 * is not compressed. This benchmark is the path between them: the binary reader asks the decompressing stream
 * for 1 to 8 bytes at a time.</p>
 *
 * <p>The bytes are the body that the server sends for {@code compress=1}. They are read one time, with a plain
 * HTTP request, because the client decompresses every response that it asks the server to compress.</p>
 */
public class CompressedRead extends BenchmarkBase {

    private static final LZ4Factory LZ4_FACTORY = LZ4Factory.fastestInstance();

    private static final int BUFFER_SIZE =
            ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getOrDefault(Collections.emptyMap());

    @State(Scope.Benchmark)
    public static class CompressedState {
        byte[] compressed;

        // Iteration level so it runs after the environment and the tables are created at trial level.
        @Setup(Level.Iteration)
        public void setup(DataState dataState) throws Exception {
            if (compressed != null) {
                return;
            }
            URL url = new URL((isSsl() ? "https" : "http") + "://" + getHost() + ":" + getPort()
                    + "/?database=" + DB_NAME + "&compress=1&network_compression_method=lz4");
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();
            connection.setRequestMethod("POST");
            connection.setDoOutput(true);
            connection.setRequestProperty("X-ClickHouse-User", getUsername());
            connection.setRequestProperty("X-ClickHouse-Key", getPassword());
            String query = getSelectQuery(dataState.tableNameFilled) + " FORMAT "
                    + ClickHouseFormat.RowBinaryWithNamesAndTypes.name();
            try (OutputStream out = connection.getOutputStream()) {
                out.write(query.getBytes(StandardCharsets.UTF_8));
            }
            if (connection.getResponseCode() != HttpURLConnection.HTTP_OK) {
                throw new IllegalStateException("The server answered " + connection.getResponseCode());
            }
            try (InputStream in = connection.getInputStream()) {
                compressed = in.readAllBytes();
            }
            connection.disconnect();
        }
    }

    @Benchmark
    public void decodeV2(DataState dataState, CompressedState state, Blackhole blackhole) throws Exception {
        InputStream input = new CompressedBlockInputStream(new ByteArrayInputStream(state.compressed),
                LZ4_FACTORY.fastDecompressor(), BUFFER_SIZE);
        RowBinaryWithNamesAndTypesFormatReader reader = new RowBinaryWithNamesAndTypesFormatReader(input,
                new QuerySettings()
                        .setUseTimeZone("UTC")
                        .setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes),
                new BinaryStreamReader.DefaultByteBufferAllocator());
        final int columnCount = dataState.dataSet.getSchema().getColumns().size();
        while (reader.next() != null) {
            for (int i = 1; i <= columnCount; i++) {
                blackhole.consume(reader.readValue(i));
            }
        }
    }
}
