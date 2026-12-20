package com.clickhouse.jdbc.internal.fastwriter;

import com.clickhouse.jdbc.internal.ParsedPreparedStatement;
import com.clickhouse.jdbc.internal.SqlParserFacade;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

@Test(groups = {"unit"})
public class FastSqlBatchWriterTest {

    private static final String TEMPLATE_ONE = "VALUES (?)";
    private static final String TEMPLATE_THREE = "INSERT INTO events (id, name, active) VALUES (?, ?, ?);\n";

    @DataProvider
    public Object[][] singleParameterValuesProvider() {
        UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        BigDecimal decimal = new BigDecimal("12345.6789");
        Instant instant = Instant.parse("2026-12-04T12:34:56.789Z");
        return new Object[][]{
                {0, "VALUES (0)"},
                {-1, "VALUES (-1)"},
                {1, "VALUES (1)"},
                {Integer.MAX_VALUE, "VALUES (2147483647)"},
                {Integer.MIN_VALUE, "VALUES (-2147483648)"},
                {0L, "VALUES (0)"},
                {-1L, "VALUES (-1)"},
                {Long.MAX_VALUE, "VALUES (9223372036854775807)"},
                {Long.MIN_VALUE, "VALUES (-9223372036854775808)"},
                {(byte) -5, "VALUES (-5)"},
                {(short) 32000, "VALUES (32000)"},
                {1.5f, "VALUES (1.5)"},
                {3.14159d, "VALUES (3.14159)"},
                {"", "VALUES ('')"},
                {"plain ASCII", "VALUES ('plain ASCII')"},
                {"O'Reilly", "VALUES ('O\\'Reilly')"},
                {"'''", "VALUES ('\\'\\'\\'')"},
                {"'; DROP TABLE users; --", "VALUES ('\\'; DROP TABLE users; --')"},
                {"C:\\temp", "VALUES ('C:\\\\temp')"},
                {"test\\'", "VALUES ('test\\\\\\'')"},
                {"mixed\t'quote'\nand\\backslash", "VALUES ('mixed\t\\'quote\\'\nand\\\\backslash')"},
                {"café", "VALUES ('café')"},
                {"price: €99", "VALUES ('price: €99')"},
                {"launch 🚀 now", "VALUES ('launch 🚀 now')"},
                {"mix 'é' € '🚀'", "VALUES ('mix \\'é\\' € \\'🚀\\'')"},
                {new StringBuilder("sb'value 🚀"), "VALUES ('sb\\'value 🚀')"},
                {"a\uD83Db\uDE80c\uD83D", "VALUES ('a?b?c?')"},
                {null, "VALUES (NULL)"},
                {Boolean.TRUE, "VALUES (TRUE)"},
                {Boolean.FALSE, "VALUES (FALSE)"},
                {uuid, "VALUES ('123e4567-e89b-12d3-a456-426614174000')"},
                {decimal, "VALUES ('12345.6789')"},
                {instant, "VALUES ('2026-12-04T12:34:56.789Z')"},
                {LocalDate.of(2026, 4, 9), "VALUES ('2026-04-09')"},
                {LocalDateTime.of(2026, 6, 7, 8, 32, 0), "VALUES ('2026-06-07 08:32:00')"},
                {LocalDateTime.of(2026, 10, 3, 11, 33, 49, 30_000_000), "VALUES ('2026-10-03 11:33:49.03')"},
                {LocalDateTime.of(2026, 10, 3, 11, 33, 49, 1), "VALUES ('2026-10-03 11:33:49.000000001')"},
        };
    }

    @Test(dataProvider = "singleParameterValuesProvider")
    public void testSingleParameterValues(Object value, String expected) throws Exception {
        FastSqlBatchWriter writer = new FastSqlBatchWriter(TEMPLATE_ONE);
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        writer.writeRow(out, value);
        assertEquals(out.toString(StandardCharsets.UTF_8.name()), expected);

        out.reset();
        SqlParameterBinder binder = writer.newBinder().setObject(0, value);
        writer.writeRow(out, binder);
        assertEquals(out.toString(StandardCharsets.UTF_8.name()), expected);
    }

    @Test
    public void testTypedOverloadAndBinderParity() throws Exception {
        FastSqlBatchWriter writer = new FastSqlBatchWriter(TEMPLATE_THREE);
        assertEquals(writer.getParameterCount(), 3);

        ByteArrayOutputStream typedOut = new ByteArrayOutputStream(256);
        writer.writeRow(typedOut, Long.MIN_VALUE, "O'Reilly 🚀", true);
        writer.writeRow(typedOut, 42L, null, false);

        ByteArrayOutputStream binderOut = new ByteArrayOutputStream(256);
        SqlParameterBinder binder = writer.newBinder();
        binder.setLong(0, Long.MIN_VALUE).setString(1, "O'Reilly 🚀").setBoolean(2, true);
        writer.writeRow(binderOut, binder);
        binder.reset().setLong(0, 42L).setBoolean(2, false);
        writer.writeRow(binderOut, binder);

        String expected = "INSERT INTO events (id, name, active) VALUES (-9223372036854775808, 'O\\'Reilly 🚀', TRUE);\n"
                + "INSERT INTO events (id, name, active) VALUES (42, NULL, FALSE);\n";
        assertEquals(typedOut.toString(StandardCharsets.UTF_8.name()), expected);
        assertEquals(binderOut.toString(StandardCharsets.UTF_8.name()), expected);
    }

    @Test
    public void testZeroParameterTemplate() throws Exception {
        FastSqlBatchWriter writer = new FastSqlBatchWriter("SELECT 1;\n");
        assertEquals(writer.getParameterCount(), 0);
        ByteArrayOutputStream out = new ByteArrayOutputStream(32);
        writer.writeRow(out);
        writer.writeRow(out, writer.newBinder());
        assertEquals(out.toString(StandardCharsets.UTF_8.name()), "SELECT 1;\nSELECT 1;\n");
    }

    @Test
    public void testValidationAndNegativePaths() {
        assertThrows(NullPointerException.class, () -> new FastSqlBatchWriter(null));

        FastSqlBatchWriter writer = new FastSqlBatchWriter(TEMPLATE_THREE);
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        assertThrows(NullPointerException.class, () -> writer.writeRow(null, 1, "a", true));
        assertThrows(IllegalArgumentException.class, () -> writer.writeRow(out, (Object[]) null));
        assertThrows(IllegalArgumentException.class, () -> writer.writeRow(out, 1, "a"));
        assertThrows(IllegalArgumentException.class, () -> writer.writeRow(out, 1, "a", true, "extra"));
        assertThrows(IllegalArgumentException.class, () -> writer.writeRow(out, (SqlParameterBinder) null));
        assertThrows(IllegalArgumentException.class, () -> writer.writeRow(out, new SqlParameterBinder(2)));

        FastSqlBatchWriter oneParam = new FastSqlBatchWriter(TEMPLATE_ONE);
        assertThrows(IllegalArgumentException.class, () -> oneParam.writeRow(out, 1L, "a", true));
        assertThrows(IllegalArgumentException.class, () -> new SqlParameterBinder(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> new SqlParameterBinder(1).setLong(1, 10L));
        assertThrows(NullPointerException.class, () -> new FastSqlBatchWriter(TEMPLATE_ONE, null));
    }

    @DataProvider
    public Object[][] sqlAwareParameterPositionsProvider() {
        return new Object[][]{
                {"SELECT * FROM t WHERE a = '?' AND b = ?", new Object[]{1}, "SELECT * FROM t WHERE a = '?' AND b = 1"},
                {"SELECT `col?` FROM \"tbl?\" WHERE x = ?", new Object[]{"ok"}, "SELECT `col?` FROM \"tbl?\" WHERE x = 'ok'"},
                {"SELECT /* ? */ ? -- ?\n, ? // ?\n, ? # ?\n", new Object[]{1, 2, 3}, "SELECT /* ? */ 1 -- ?\n, 2 // ?\n, 3 # ?\n"},
                {"SELECT $$?$$, $tag$?$tag$, ?", new Object[]{7}, "SELECT $$?$$, $tag$?$tag$, 7"},
                {"SELECT a ? 1 : 2, ?", new Object[]{9}, "SELECT a ? 1 : 2, 9"},
        };
    }

    @Test(dataProvider = "sqlAwareParameterPositionsProvider")
    public void testParameterPositionsMatchSqlParserFacade(String sql, Object[] params, String expected) throws Exception {
        FastSqlBatchWriter writer = new FastSqlBatchWriter(sql);
        assertEquals(writer.getParameterCount(), params.length);
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        writer.writeRow(out, params);
        assertEquals(out.toString(StandardCharsets.UTF_8.name()), expected);

        ParsedPreparedStatement parsed = new ParsedPreparedStatement();
        SqlParserFacade.parseParameters(sql, parsed);
        FastSqlBatchWriter fromParsed = new FastSqlBatchWriter(sql, parsed);
        assertEquals(fromParsed.getParameterCount(), parsed.getArgCount());
        out.reset();
        fromParsed.writeRow(out, params);
        assertEquals(out.toString(StandardCharsets.UTF_8.name()), expected);
    }

    @Test
    public void testMultiRowSqlBatchWriter() throws Exception {
        MultiRowSqlBatchWriter writer = new MultiRowSqlBatchWriter(
                "INSERT INTO events (id, name, active) VALUES ",
                "(?, ?, ?)",
                ", ",
                ";\n");
        assertEquals(writer.getParameterCount(), 3);

        ByteArrayOutputStream out = new ByteArrayOutputStream(256);
        SqlParameterBinder binder = writer.newBinder();

        writer.beginBatch(out);
        assertEquals(writer.getRowCount(), 0);
        writer.writeRow(out, 1L, "first's", true);
        binder.setLong(0, 2L).setString(1, "second €").setBoolean(2, false);
        writer.writeRow(out, binder);
        writer.writeRow(out, (Object) 3, null, Boolean.TRUE);
        assertEquals(writer.getRowCount(), 3);
        writer.endBatch(out);
        assertEquals(writer.getRowCount(), 0);

        // Reuse for a second batch
        writer.beginBatch(out);
        writer.writeRow(out, 4L, "fourth 🚀", true);
        writer.endBatch(out);

        String expected = "INSERT INTO events (id, name, active) VALUES "
                + "(1, 'first\\'s', TRUE), (2, 'second €', FALSE), (3, NULL, TRUE);\n"
                + "INSERT INTO events (id, name, active) VALUES "
                + "(4, 'fourth 🚀', TRUE);\n";
        assertEquals(out.toString(StandardCharsets.UTF_8.name()), expected);
    }

    @Test
    public void testMultiRowSqlBatchWriterStateAndValidationErrors() throws Exception {
        assertThrows(NullPointerException.class, () -> new MultiRowSqlBatchWriter(null, "(?)", ",", ";"));
        assertThrows(NullPointerException.class, () -> new MultiRowSqlBatchWriter("H", null, ",", ";"));
        assertThrows(NullPointerException.class, () -> new MultiRowSqlBatchWriter("H", "(?)", null, ";"));

        MultiRowSqlBatchWriter writer = new MultiRowSqlBatchWriter("VALUES ", "(?, ?)", ", ", ";");
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        assertThrows(IllegalStateException.class, () -> writer.writeRow(out, 1, "a"));
        assertThrows(IllegalStateException.class, () -> writer.endBatch(out));

        writer.beginBatch(out);
        assertThrows(IllegalStateException.class, () -> writer.beginBatch(out));
        writer.writeRow(out, 1, "ok");
        // Mismatched param count after row 0 must not write a stray delimiter
        assertThrows(IllegalArgumentException.class, () -> writer.writeRow(out, 1));
        assertEquals(writer.getRowCount(), 1);
        writer.endBatch(out);
        assertEquals(out.toString(StandardCharsets.UTF_8.name()), "VALUES (1, 'ok');");
    }

    @Test
    public void testSharedCompiledTemplateAcrossThreads() throws Exception {
        FastSqlBatchWriter sharedTemplate = new FastSqlBatchWriter(TEMPLATE_THREE);
        int threads = 4;
        int rowsPerThread = 500;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<String>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int threadId = t;
                Callable<String> task = () -> {
                    FastSqlBatchWriter localWriter = sharedTemplate.newWriter();
                    SqlParameterBinder binder = localWriter.newBinder();
                    ByteArrayOutputStream out = new ByteArrayOutputStream(rowsPerThread * 64);
                    for (int r = 0; r < rowsPerThread; r++) {
                        long id = threadId * 10000L + r;
                        binder.setLong(0, id).setString(1, "t" + threadId + "'r" + r).setBoolean(2, (r & 1) == 0);
                        localWriter.writeRow(out, binder);
                    }
                    return out.toString(StandardCharsets.UTF_8.name());
                };
                futures.add(pool.submit(task));
            }

            for (int t = 0; t < threads; t++) {
                String actual = futures.get(t).get();
                StringBuilder expected = new StringBuilder(rowsPerThread * 64);
                for (int r = 0; r < rowsPerThread; r++) {
                    long id = t * 10000L + r;
                    expected.append("INSERT INTO events (id, name, active) VALUES (")
                            .append(id).append(", 't").append(t).append("\\'r").append(r).append("', ")
                            .append((r & 1) == 0 ? "TRUE" : "FALSE").append(");\n");
                }
                assertEquals(actual, expected.toString());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void testRawSqlUnixTimestampAndPrecomputedPositions() throws Exception {
        FastSqlBatchWriter writer = new FastSqlBatchWriter("(?, ?, ?)", new int[]{1, 4, 7}, 3);
        SqlParameterBinder binder = writer.newBinder()
                .setRawSql(0, "[1, 'a\\'b']")
                .setUnixTimestamp64Nano(1, 1700000000123456789L)
                .setRawSql(2, null);
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        writer.writeRow(out, binder);
        assertEquals(out.toString(StandardCharsets.UTF_8.name()),
                "([1, 'a\\'b'], fromUnixTimestamp64Nano(1700000000123456789), NULL)");

        assertThrows(IllegalArgumentException.class, () -> new FastSqlBatchWriter("(?)", new int[]{5}, 1));
    }
}
