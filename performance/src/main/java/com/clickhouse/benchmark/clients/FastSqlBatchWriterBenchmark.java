package com.clickhouse.benchmark.clients;

import com.clickhouse.jdbc.internal.fastwriter.FastSqlBatchWriter;
import com.clickhouse.jdbc.internal.fastwriter.MultiRowSqlBatchWriter;
import com.clickhouse.jdbc.internal.fastwriter.SqlParameterBinder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.concurrent.TimeUnit;

@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 3, time = 2)
@Fork(1)
public class FastSqlBatchWriterBenchmark {

    private static final String SINGLE_ROW_TEMPLATE =
            "INSERT INTO events (id, name, active) VALUES (?, ?, ?);\n";

    private FastSqlBatchWriter writer;
    private MultiRowSqlBatchWriter multiRowWriter;
    private SqlParameterBinder binder;
    private ByteArrayOutputStream reusableBaos;
    private BufferedOutputStream reusableBos;
    private String sampleName;
    private long counter;

    @Setup
    public void setup() {
        writer = new FastSqlBatchWriter(SINGLE_ROW_TEMPLATE);
        multiRowWriter = new MultiRowSqlBatchWriter(
                "INSERT INTO events (id, name, active) VALUES ",
                "(?, ?, ?)",
                ", ",
                ";\n");
        binder = writer.newBinder();
        reusableBaos = new ByteArrayOutputStream(64 * 1024);
        reusableBos = new BufferedOutputStream(new OutputStream() {
            @Override
            public void write(int b) {
            }

            @Override
            public void write(byte[] b, int off, int len) {
            }
        }, 64 * 1024);
        sampleName = "O'Reilly event payload with café € and 🚀";
        counter = 1_000_000L;
    }

    @Benchmark
    public void writeRowTypedToBaos(Blackhole bh) throws IOException {
        reusableBaos.reset();
        writer.writeRow(reusableBaos, ++counter, sampleName, (counter & 1L) == 0L);
        bh.consume(reusableBaos.size());
    }

    @Benchmark
    public void writeRowBinderToBaos(Blackhole bh) throws IOException {
        reusableBaos.reset();
        long id = ++counter;
        binder.setLong(0, id).setString(1, sampleName).setBoolean(2, (id & 1L) == 0L);
        writer.writeRow(reusableBaos, binder);
        bh.consume(reusableBaos.size());
    }

    @Benchmark
    public void writeRowBinderToBufferedStream(Blackhole bh) throws IOException {
        long id = ++counter;
        binder.setLong(0, id).setString(1, sampleName).setBoolean(2, (id & 1L) == 0L);
        writer.writeRow(reusableBos, binder);
        bh.consume(id);
    }

    @Benchmark
    public void writeMultiRowBatchBinderToBaos(Blackhole bh) throws IOException {
        reusableBaos.reset();
        multiRowWriter.beginBatch(reusableBaos);
        for (int i = 0; i < 100; i++) {
            long id = ++counter;
            binder.setLong(0, id).setString(1, sampleName).setBoolean(2, (id & 1L) == 0L);
            multiRowWriter.writeRow(reusableBaos, binder);
        }
        multiRowWriter.endBatch(reusableBaos);
        bh.consume(reusableBaos.size());
    }

    public static void main(String[] args) throws Exception {
        Options opt = new OptionsBuilder()
                .include(FastSqlBatchWriterBenchmark.class.getSimpleName())
                .addProfiler(GCProfiler.class)
                .build();
        new Runner(opt).run();
    }
}
