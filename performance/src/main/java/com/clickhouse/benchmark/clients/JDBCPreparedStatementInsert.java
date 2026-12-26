package com.clickhouse.benchmark.clients;

import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.CompressionMethod;
import com.clickhouse.jdbc.ClickHouseDriver;
import com.clickhouse.jdbc.DriverProperties;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.TearDown;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

import static com.clickhouse.benchmark.TestEnvironment.DB_NAME;
import static com.clickhouse.benchmark.TestEnvironment.getPassword;
import static com.clickhouse.benchmark.TestEnvironment.getServer;
import static com.clickhouse.benchmark.TestEnvironment.getUsername;
import static com.clickhouse.benchmark.TestEnvironment.isSsl;

/**
 * Benchmarks SQL-based {@link PreparedStatement} batch inserts comparing legacy SQL String assembly
 * ({@code jdbc_streaming_prepared_statement=false}) against streaming {@link PreparedStatement}
 * ({@code jdbc_streaming_prepared_statement=true}) and JDBC V1 across compression modes.
 */
public class JDBCPreparedStatementInsert extends BenchmarkBase {

    private Connection jdbcV2StreamUncompressed;
    private Connection jdbcV2StreamNativeLz4;
    private Connection jdbcV2StreamNativeZstd;
    private Connection jdbcV2StreamHttpLz4;
    private Connection jdbcV2StreamHttpZstd;

    private Connection jdbcV2StringUncompressed;
    private Connection jdbcV2StringNativeLz4;
    private Connection jdbcV2StringNativeZstd;
    private Connection jdbcV2StringHttpLz4;
    private Connection jdbcV2StringHttpZstd;

    private List<Connection> preparedConnections;

    @Setup(Level.Iteration)
    public void setUpPreparedStatementConnections() throws SQLException {
        jdbcV2StreamUncompressed = getJdbcV2PreparedStatement(false, false, null, null, true);
        jdbcV2StreamNativeLz4 = getJdbcV2PreparedStatement(true, false, CompressionMethod.LZ4, null, true);
        jdbcV2StreamNativeZstd = getJdbcV2PreparedStatement(true, false, CompressionMethod.ZSTD, null, true);
        jdbcV2StreamHttpLz4 = getJdbcV2PreparedStatement(true, true, null, "lz4", true);
        jdbcV2StreamHttpZstd = getJdbcV2PreparedStatement(true, true, null, "zstd", true);

        jdbcV2StringUncompressed = getJdbcV2PreparedStatement(false, false, null, null, false);
        jdbcV2StringNativeLz4 = getJdbcV2PreparedStatement(true, false, CompressionMethod.LZ4, null, false);
        jdbcV2StringNativeZstd = getJdbcV2PreparedStatement(true, false, CompressionMethod.ZSTD, null, false);
        jdbcV2StringHttpLz4 = getJdbcV2PreparedStatement(true, true, null, "lz4", false);
        jdbcV2StringHttpZstd = getJdbcV2PreparedStatement(true, true, null, "zstd", false);

        preparedConnections = Arrays.asList(
                jdbcV2StreamUncompressed, jdbcV2StreamNativeLz4, jdbcV2StreamNativeZstd,
                jdbcV2StreamHttpLz4, jdbcV2StreamHttpZstd,
                jdbcV2StringUncompressed, jdbcV2StringNativeLz4, jdbcV2StringNativeZstd,
                jdbcV2StringHttpLz4, jdbcV2StringHttpZstd
        );
    }

    @TearDown(Level.Iteration)
    public void tearDownPreparedStatementConnections() {
        if (preparedConnections == null) {
            return;
        }
        for (Connection connection : preparedConnections) {
            if (connection != null) {
                try {
                    connection.close();
                } catch (SQLException ignored) {
                }
            }
        }
    }

    @TearDown(Level.Invocation)
    public void verifyRowsInsertedAndCleanup(DataState dataState) {
        boolean success;
        int count = 0;
        do {
            success = verifyCount(dataState.tableNameEmpty, dataState.dataSet.getSize());
            if (!success) {
                try {
                    Thread.sleep(2500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while verifying inserted rows", e);
                }
            }
        } while (!success && count++ < 10);
        if (!success) {
            throw new RuntimeException("Failed to verify rows inserted");
        }
        truncateTable(dataState.tableNameEmpty);
    }

    static Connection getJdbcV2PreparedStatement(boolean isCompressed, boolean useHttpCompression,
                                                 CompressionMethod compressionMethod, String httpEncoding,
                                                 boolean streamingPreparedStatement) throws SQLException {
        Properties properties = new Properties();
        properties.put(ClientConfigProperties.USER.getKey(), getUsername());
        properties.put(ClientConfigProperties.PASSWORD.getKey(), getPassword());
        properties.put(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "false");
        properties.put(DriverProperties.STREAMING_PREPARED_STATEMENT.getKey(), String.valueOf(streamingPreparedStatement));
        if (isCompressed) {
            properties.put(ClientConfigProperties.COMPRESS_CLIENT_REQUEST.getKey(), "true");
            properties.put(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), "true");
            properties.put(ClientConfigProperties.USE_HTTP_COMPRESSION.getKey(), String.valueOf(useHttpCompression));
            if (compressionMethod != null) {
                properties.put(ClientConfigProperties.COMPRESSION_METHOD.getKey(), compressionMethod.name());
            }
            if (useHttpCompression && httpEncoding != null) {
                properties.put(ClientConfigProperties.httpHeader("Content-Encoding"), httpEncoding);
                properties.put(ClientConfigProperties.httpHeader("Accept-Encoding"), httpEncoding);
            }
        }
        properties.put(ClientConfigProperties.CLIENT_NETWORK_BUFFER_SIZE.getKey(), String.valueOf(10 * 1024 * 1024));
        properties.put(ClientConfigProperties.DATABASE.getKey(), DB_NAME);

        ClickHouseNode node = getServer();
        String jdbcURL = isSsl()
                ? String.format("jdbc:clickhouse:https://%s:%s?ssl=true", node.getHost(), node.getPort())
                : String.format("jdbc:clickhouse://%s:%s", node.getHost(), node.getPort());
        return new ClickHouseDriver().connect(jdbcURL, properties);
    }

    private void insertDataAsSqlValues(Connection connection, DataState dataState) throws SQLException {
        int size = dataState.dataSet.getSchema().getColumns().size();
        // Wrap the first placeholder with identity(?) so jdbc-v1 uses SqlBasedPreparedStatement
        // instead of its automatic RowBinary InputBasedPreparedStatement path.
        StringBuilder values = new StringBuilder(size * 2 + 12);
        for (int i = 0; i < size; i++) {
            if (i > 0) {
                values.append(',');
            }
            values.append(i == 0 ? "identity(?)" : "?");
        }
        String sql = String.format("INSERT INTO `%s` VALUES (%s)", dataState.tableNameEmpty, values);
        try (PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            for (List<Object> data : dataState.dataSet.getRowsOrdered()) {
                for (int j = 0; j < size; j++) {
                    preparedStatement.setObject(j + 1, data.get(j));
                }
                preparedStatement.addBatch();
            }
            preparedStatement.executeBatch();
        }
    }

    @Benchmark
    public void insertJDBCStringV1(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV1RowBinary, dataState);
    }

    @Benchmark
    public void insertJDBCStringCompressedV1(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV1Compressed, dataState);
    }

    @Benchmark
    public void insertJDBCStringV2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StringUncompressed, dataState);
    }

    @Benchmark
    public void insertJDBCStringCompressedLz4V2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StringNativeLz4, dataState);
    }

    @Benchmark
    public void insertJDBCStringCompressedZstdV2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StringNativeZstd, dataState);
    }

    @Benchmark
    public void insertJDBCStringHttpLz4V2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StringHttpLz4, dataState);
    }

    @Benchmark
    public void insertJDBCStringHttpZstdV2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StringHttpZstd, dataState);
    }

    @Benchmark
    public void insertJDBCStreamV2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StreamUncompressed, dataState);
    }

    @Benchmark
    public void insertJDBCStreamCompressedLz4V2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StreamNativeLz4, dataState);
    }

    @Benchmark
    public void insertJDBCStreamCompressedZstdV2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StreamNativeZstd, dataState);
    }

    @Benchmark
    public void insertJDBCStreamHttpLz4V2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StreamHttpLz4, dataState);
    }

    @Benchmark
    public void insertJDBCStreamHttpZstdV2(DataState dataState) throws SQLException {
        insertDataAsSqlValues(jdbcV2StreamHttpZstd, dataState);
    }
}
