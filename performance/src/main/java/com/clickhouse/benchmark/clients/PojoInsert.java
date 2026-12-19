package com.clickhouse.benchmark.clients;

import com.clickhouse.benchmark.data.DataSetPojo;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.client.api.query.GenericRecord;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.infra.Blackhole;

import java.util.List;

import static com.clickhouse.benchmark.TestEnvironment.DB_NAME;

/**
 * Inserts a list of POJOs with {@code Client.insert(table, list)} of client V2. The client takes each value
 * from the getter of a registered class and writes it in format RowBinary. {@link DataSetPojo} makes that class
 * from the columns of the table.
 *
 * <p>The rows are the rows of the filled table, read one time as POJOs. The rows that the dataset keeps in
 * memory are not used: {@code BenchmarkBase.loadClickHouseRecords} keeps the one record object that client V1
 * uses again for each row, so they are the same row as many times as the table has rows.</p>
 *
 * <p>After each insert the state counts the rows of the table and empties it, with its own client: a new
 * client for each check would add its connection buffers to the allocation of the benchmark. After the first
 * insert it also proves that the table has the content of the filled table.</p>
 */
public class PojoInsert extends BenchmarkBase {

    @State(Scope.Benchmark)
    public static class PojoState {
        Client client;
        String table;
        String source;
        List<?> rows;
        boolean contentProved;

        // Iteration level so it runs after the environment and the tables are created at trial level.
        // The class is registered in a client of this state, because the clients of the base class are
        // made again for each iteration.
        @Setup(Level.Iteration)
        public void setup(DataState dataState) {
            table = dataState.tableNameEmpty;
            source = dataState.tableNameFilled;
            client = getClientV2IncludeDb(false);
            try {
                final TableSchema schema = client.getTableSchema(table);
                // The same columns give the same class in each iteration, so the rows are read one time.
                final DataSetPojo pojo = DataSetPojo.of(schema);
                client.register(pojo.type(), schema);
                if (rows == null) {
                    final TableSchema sourceSchema = client.getTableSchema(source);
                    if (DataSetPojo.of(sourceSchema) != pojo) {
                        throw new IllegalStateException("The tables " + source + " and " + table
                                + " do not have the same columns");
                    }
                    client.register(pojo.type(), sourceSchema);
                    final List<?> read = client.queryAll(getSelectQuery(source), pojo.type(), sourceSchema);
                    pojo.checkFilled(read.subList(0, Math.min(100, read.size())));
                    rows = read;
                }
            } catch (RuntimeException e) {
                // The teardown does not run after a setup that failed.
                client.close();
                throw e;
            }
        }

        @TearDown(Level.Invocation)
        public void verifyRowsInsertedAndCleanup() {
            syncQuery(table);
            final List<GenericRecord> count = client.queryAll(getSelectCountQuery(table));
            final long written = count.get(0).getBigInteger(1).longValue();
            if (written != rows.size()) {
                throw new IllegalStateException("The table " + table + " has " + written + " rows after an insert of "
                        + rows.size() + " rows");
            }
            if (!contentProved) {
                // The number of rows does not say that they are the right rows.
                final String sum = "SELECT toString(sum(cityHash64(*))) AS content FROM `%s`.`%s`";
                final String inserted = client.queryAll(String.format(sum, DB_NAME, table)).get(0).getString("content");
                final String expected = client.queryAll(String.format(sum, DB_NAME, source)).get(0).getString("content");
                if (!inserted.equals(expected)) {
                    throw new IllegalStateException("The table " + table + " does not have the content of " + source
                            + " after the insert");
                }
                contentProved = true;
            }
            client.queryAll(String.format("TRUNCATE TABLE IF EXISTS `%s`.`%s`", DB_NAME, table));
            syncQuery(table);
        }

        @TearDown(Level.Iteration)
        public void tearDown() {
            client.close();
        }
    }

    @Benchmark
    public void insertV2(PojoState state, Blackhole blackhole) throws Exception {
        try (InsertResponse response = state.client.insert(state.table, state.rows).get()) {
            blackhole.consume(response.getWrittenRows());
        }
    }
}
