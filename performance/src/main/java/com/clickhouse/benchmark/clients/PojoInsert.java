package com.clickhouse.benchmark.clients;

import com.clickhouse.benchmark.data.SampleRow;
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

import java.util.ArrayList;
import java.util.List;

import static com.clickhouse.benchmark.TestEnvironment.DB_NAME;

/**
 * Inserts a list of POJOs with {@code Client.insert(table, list)} of client V2. The client takes each value
 * from the getter of a registered class and writes it in format RowBinary.
 *
 * <p>{@link InsertClient#insertV2RowBinary} writes the same rows from lists of values with
 * {@code RowBinaryFormatWriter}. The benchmark needs a dataset made from {@code sample_dataset.sql}.</p>
 *
 * <p>After each insert the state counts the rows of the table and empties it, with its own client: a new
 * client for each check would add its connection buffers to the allocation of the benchmark.</p>
 */
public class PojoInsert extends BenchmarkBase {

    @State(Scope.Benchmark)
    public static class PojoState {
        Client client;
        String table;
        List<SampleRow> rows;

        // Iteration level so it runs after the environment and the tables are created at trial level.
        // The class is registered in a client of this state, because the clients of the base class are
        // made again for each iteration.
        @Setup(Level.Iteration)
        public void setup(DataState dataState) {
            table = dataState.tableNameEmpty;
            client = getClientV2IncludeDb(false);
            final TableSchema schema = client.getTableSchema(table);
            SampleRow.check(schema);
            client.register(SampleRow.class, schema);
            if (rows == null) {
                final List<List<Object>> values = dataState.dataSet.getRowsOrdered();
                final List<SampleRow> made = new ArrayList<>(values.size());
                for (List<Object> row : values) {
                    made.add(SampleRow.of(row));
                }
                rows = made;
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
