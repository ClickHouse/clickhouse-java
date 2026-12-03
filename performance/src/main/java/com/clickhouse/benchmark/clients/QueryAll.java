package com.clickhouse.benchmark.clients;

import com.clickhouse.benchmark.data.DataSetPojo;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.metadata.TableSchema;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Reads a whole result into a list with {@code Client.queryAll} of client V2: one object for each row.
 *
 * <p>{@link #recordsV2} gets a list of {@code GenericRecord}. {@link #pojosV2} gets a list of POJOs, which the
 * client fills through the setters of a registered class. {@link DataSetPojo} makes that class from the columns
 * of the table.</p>
 *
 * <p>The other read benchmarks take the values of a row and drop them. Here every row stays in memory until the
 * end of the operation, as it does in an application that calls {@code queryAll}.</p>
 */
public class QueryAll extends BenchmarkBase {

    @State(Scope.Benchmark)
    public static class PojoState {
        Client client;
        TableSchema schema;
        DataSetPojo pojo;
        String query;

        // Iteration level so it runs after the environment and the tables are created at trial level.
        // The class is registered in a client of this state, because the clients of the base class are
        // made again for each iteration.
        @Setup(Level.Iteration)
        public void setup(DataState dataState) {
            client = getClientV2IncludeDb(false);
            try {
                schema = client.getTableSchema(dataState.tableNameFilled);
                pojo = DataSetPojo.of(schema);
                client.register(pojo.type(), schema);
                query = getSelectQuery(dataState.tableNameFilled);
                // The client only logs a column that has no setter. Prove one time that it fills the rows.
                pojo.checkFilled(client.queryAll(query + " LIMIT 100", pojo.type(), schema));
            } catch (RuntimeException e) {
                // The teardown does not run after a setup that failed.
                client.close();
                throw e;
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
        blackhole.consume(state.client.queryAll(state.query, state.pojo.type(), state.schema));
    }
}
