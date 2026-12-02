package com.clickhouse.benchmark.clients;

import com.clickhouse.benchmark.data.SampleRow;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.metadata.TableSchema;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.infra.Blackhole;

import java.util.List;

/**
 * Reads a whole result into a list with {@code Client.queryAll} of client V2: one object for each row.
 *
 * <p>{@link #recordsV2} gets a list of {@code GenericRecord}. {@link #pojosV2} gets a list of {@link SampleRow}
 * objects, which the client fills through the setters of a registered class.</p>
 *
 * <p>The other read benchmarks take the values of a row and drop them. Here every row stays in memory until the
 * end of the operation, as it does in an application that calls {@code queryAll}. The benchmark needs a dataset
 * made from {@code sample_dataset.sql}.</p>
 */
public class QueryAll extends BenchmarkBase {

    @State(Scope.Benchmark)
    public static class PojoState {
        Client client;
        TableSchema schema;
        String query;

        // Iteration level so it runs after the environment and the tables are created at trial level.
        // The class is registered in a client of this state, because the clients of the base class are
        // made again for each iteration.
        @Setup(Level.Iteration)
        public void setup(DataState dataState) {
            client = getClientV2IncludeDb(false);
            schema = client.getTableSchema(dataState.tableNameFilled);
            SampleRow.check(schema);
            client.register(SampleRow.class, schema);
            query = getSelectQuery(dataState.tableNameFilled);
            // The client only logs a column that has no setter. Prove one time that it fills the rows.
            final List<SampleRow> rows = client.queryAll(query + " LIMIT 3", SampleRow.class, schema);
            if (rows.isEmpty()) {
                throw new IllegalStateException("The table " + dataState.tableNameFilled + " has no rows");
            }
            for (SampleRow row : rows) {
                if (!row.everyPropertySet()) {
                    throw new IllegalStateException("The client did not set every property of SampleRow");
                }
            }
        }

        @TearDown(Level.Iteration)
        public void tearDown() {
            client.close();
        }
    }

    @Benchmark
    public void recordsV2(DataState dataState, Blackhole blackhole) {
        blackhole.consume(clientV2.queryAll(getSelectQuery(dataState.tableNameFilled)));
    }

    @Benchmark
    public void pojosV2(PojoState state, Blackhole blackhole) {
        blackhole.consume(state.client.queryAll(state.query, SampleRow.class, state.schema));
    }
}
