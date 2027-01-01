package com.clickhouse.benchmark.clients;

import com.clickhouse.client.api.CompressionMethod;
import com.clickhouse.data.ClickHouseColumn;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.infra.Blackhole;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.StringJoiner;

/**
 * Benchmarks parameterized {@link PreparedStatement} queries comparing JDBC V1, V2 legacy String
 * ({@code jdbc_streaming_prepared_statement=false}), and V2 streaming ({@code jdbc_streaming_prepared_statement=true}).
 */
public class JDBCPreparedStatementQuery extends BenchmarkBase {

    private static final int PREPARED_FILTER_PARAMS = 1000;

    private Connection jdbcV2StreamUncompressed;
    private Connection jdbcV2StreamCompressed;
    private Connection jdbcV2StringUncompressed;
    private Connection jdbcV2StringCompressed;
    private List<Connection> preparedConnections;

    @Setup(Level.Iteration)
    public void setUpPreparedStatementConnections() throws SQLException {
        jdbcV2StreamUncompressed = JDBCPreparedStatementInsert.getJdbcV2PreparedStatement(
                false, false, null, null, true);
        jdbcV2StreamCompressed = JDBCPreparedStatementInsert.getJdbcV2PreparedStatement(
                true, false, CompressionMethod.LZ4, null, true);
        jdbcV2StringUncompressed = JDBCPreparedStatementInsert.getJdbcV2PreparedStatement(
                false, false, null, null, false);
        jdbcV2StringCompressed = JDBCPreparedStatementInsert.getJdbcV2PreparedStatement(
                true, false, CompressionMethod.LZ4, null, false);
        preparedConnections = Arrays.asList(
                jdbcV2StreamUncompressed, jdbcV2StreamCompressed,
                jdbcV2StringUncompressed, jdbcV2StringCompressed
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

    private void selectPreparedData(Connection connection, DataState dataState, Blackhole blackhole) throws SQLException {
        List<ClickHouseColumn> columns = dataState.dataSet.getSchema().getColumns();
        int nCol = columns.size();
        List<List<Object>> rows = dataState.dataSet.getRowsOrdered();
        List<Object> filterValues = new ArrayList<>(PREPARED_FILTER_PARAMS);
        int step = Math.max(1, rows.size() / PREPARED_FILTER_PARAMS);
        for (int idx = 0; idx < rows.size() && filterValues.size() < PREPARED_FILTER_PARAMS; idx += step) {
            Object val = rows.get(idx).get(0);
            if (val != null) {
                filterValues.add(val);
            }
        }

        String sql;
        if (filterValues.isEmpty()) {
            sql = getSelectQuery(dataState.tableNameFilled) + " LIMIT ?";
        } else {
            StringJoiner placeholders = new StringJoiner(",");
            for (int i = 0; i < filterValues.size(); i++) {
                placeholders.add("?");
            }
            sql = getSelectQuery(dataState.tableNameFilled) + " WHERE `" + columns.get(0).getColumnName()
                    + "` IN (" + placeholders + ") LIMIT ?";
        }

        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            int p = 1;
            for (Object val : filterValues) {
                stmt.setObject(p++, val);
            }
            stmt.setInt(p, dataState.limit);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    for (int i = 1; i <= nCol; i++) {
                        blackhole.consume(rs.getObject(i));
                    }
                }
            }
        }
    }

    @Benchmark
    public void selectJDBCPreparedStatementV1(DataState dataState, Blackhole blackhole) throws SQLException {
        selectPreparedData(jdbcV1RowBinary, dataState, blackhole);
    }

    @Benchmark
    public void selectJDBCPreparedStatementCompressedV1(DataState dataState, Blackhole blackhole) throws SQLException {
        selectPreparedData(jdbcV1Compressed, dataState, blackhole);
    }

    @Benchmark
    public void selectJDBCPreparedStatementStringV2(DataState dataState, Blackhole blackhole) throws SQLException {
        selectPreparedData(jdbcV2StringUncompressed, dataState, blackhole);
    }

    @Benchmark
    public void selectJDBCPreparedStatementStringCompressedV2(DataState dataState, Blackhole blackhole) throws SQLException {
        selectPreparedData(jdbcV2StringCompressed, dataState, blackhole);
    }

    @Benchmark
    public void selectJDBCPreparedStatementStreamV2(DataState dataState, Blackhole blackhole) throws SQLException {
        selectPreparedData(jdbcV2StreamUncompressed, dataState, blackhole);
    }

    @Benchmark
    public void selectJDBCPreparedStatementStreamCompressedV2(DataState dataState, Blackhole blackhole) throws SQLException {
        selectPreparedData(jdbcV2StreamCompressed, dataState, blackhole);
    }
}
