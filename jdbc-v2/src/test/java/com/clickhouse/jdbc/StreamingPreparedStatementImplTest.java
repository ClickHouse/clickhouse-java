package com.clickhouse.jdbc;

import com.clickhouse.client.api.internal.ServerSettings;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Arrays;
import java.util.Map;
import java.util.Properties;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

@Test(groups = {"integration"})
public class StreamingPreparedStatementImplTest extends AbstractPreparedStatementTest {

    @Override
    protected void configureConnectionProperties(Properties properties) {
        properties.setProperty(DriverProperties.STREAMING_PREPARED_STATEMENT.getKey(), "true");
    }

    @Override
    protected Class<? extends PreparedStatementImpl> expectedPreparedStatementClass() {
        return StreamingPreparedStatementImpl.class;
    }

    @Override
    protected String tablePrefix() {
        return "ps_stream_";
    }

    @Test
    public void testIndependentBatchEntries() throws Exception {
        String table = tablePrefix() + "independent_" + System.nanoTime();
        runQuery("CREATE TABLE " + table + " (id Int32, label String) ORDER BY id");
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF));
             PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table + " SELECT ?, ?")) {
            waitForTableOnAllReplicas(table);
            assertEquals(ps.getClass(), expectedPreparedStatementClass());
            ps.setString(2, "short");
            for (int i = 0; i < 10_000; i++) {
                ps.setInt(1, i);
                ps.addBatch();
            }
            ps.clearBatch();

            char[] text = new char[70_000];
            Arrays.fill(text, 'x');
            String[] labels = {"first", new String(text) + "'\u4e2d", "last"};
            for (int i = 0; i < labels.length; i++) {
                ps.setInt(1, i);
                ps.setString(2, labels[i]);
                ps.addBatch();
            }
            assertEquals(ps.executeBatch().length, labels.length);
            try (Statement query = conn.createStatement();
                 ResultSet rows = query.executeQuery("SELECT id, label FROM " + table + " ORDER BY id")) {
                for (int i = 0; i < labels.length; i++) {
                    assertTrue(rows.next());
                    assertEquals(rows.getInt(1), i);
                    assertEquals(rows.getString(2), labels[i]);
                }
                assertFalse(rows.next());
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table + " SYNC");
        }
    }

    @DataProvider
    public Object[][] statementSelectionProvider() {
        return new Object[][]{
                {null, false, "INSERT INTO %s (id, val, label) VALUES (?, abs(?), upper(?))", StreamingPreparedStatementImpl.class},
                {null, false, "INSERT INTO %s (id, val, label) VALUES (?, ?, ?)", StreamingPreparedStatementImpl.class},
                {null, false, "INSERT INTO %s (id, val, label) SELECT ?, ?, ?", StreamingPreparedStatementImpl.class},
                {null, false, "SELECT * FROM %s WHERE id = ?", StreamingPreparedStatementImpl.class},
                {Boolean.FALSE, false, "INSERT INTO %s (id, val, label) VALUES (?, abs(?), upper(?))", PreparedStatementImpl.class},
                {Boolean.FALSE, false, "SELECT * FROM %s WHERE id = ?", PreparedStatementImpl.class},
                {Boolean.TRUE, true, "INSERT INTO %s (id, val, label) VALUES (?, ?, ?)", WriterStatementImpl.class},
                {Boolean.TRUE, true, "INSERT INTO %s (id, val, label) VALUES (?, abs(?), upper(?))", StreamingPreparedStatementImpl.class},
                {Boolean.TRUE, true, "SELECT * FROM %s WHERE id = ?", StreamingPreparedStatementImpl.class},
        };
    }

    @FunctionalInterface
    private interface WrongIndexBinder {
        void bind(PreparedStatement stmt, InputStream binary, Reader chars) throws SQLException;
    }

    @DataProvider(name = "wrongIndexStreamSetters")
    public static Object[][] wrongIndexStreamSetters() {
        return new Object[][] {
                {"setBinaryStream", (WrongIndexBinder) (s, in, r) -> s.setBinaryStream(2, in)},
                {"setBinaryStream(long)", (WrongIndexBinder) (s, in, r) -> s.setBinaryStream(2, in, 3L)},
                {"setAsciiStream(int)", (WrongIndexBinder) (s, in, r) -> s.setAsciiStream(2, in, 3)},
                {"setBlob(long)", (WrongIndexBinder) (s, in, r) -> s.setBlob(2, in, 3L)},
                {"setObject InputStream", (WrongIndexBinder) (s, in, r) -> s.setObject(2, in, Types.VARCHAR, 3)},
                {"setCharacterStream", (WrongIndexBinder) (s, in, r) -> s.setCharacterStream(2, r)},
                {"setClob(long)", (WrongIndexBinder) (s, in, r) -> s.setClob(2, r, 3L)},
                {"setObject Reader", (WrongIndexBinder) (s, in, r) -> s.setObject(2, r, Types.VARCHAR, 3)},
        };
    }

    @Test(dataProvider = "wrongIndexStreamSetters")
    public void testStreamSetterWithWrongIndexLeavesStreamUnread(String setter, WrongIndexBinder binder)
            throws Exception {
        ByteArrayInputStream binary = new ByteArrayInputStream("abc".getBytes(StandardCharsets.UTF_8));
        StringReader chars = new StringReader("abc");
        try (Connection conn = getJdbcConnection();
             PreparedStatement stmt = conn.prepareStatement("SELECT ?")) {
            assertEquals(stmt.getClass(), StreamingPreparedStatementImpl.class);
            SQLException thrown = expectThrows(SQLException.class, () -> binder.bind(stmt, binary, chars));
            assertEquals(thrown.getSQLState(), "HY000", setter);
            assertEquals(binary.available(), 3, setter);
            assertEquals(chars.read(), 'a', setter);
        }
    }

    @Test(dataProvider = "statementSelectionProvider")
    public void testStatementSelection(Boolean streamingEnabled, boolean rowBinaryEnabled, String sqlTemplate,
                                       Class<?> expectedClass) throws Exception {
        String table = "ps_stream_sel_" + System.nanoTime();
        Properties props = new Properties();
        props.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), String.valueOf(rowBinaryEnabled));
        if (streamingEnabled != null) {
            props.setProperty(DriverProperties.STREAMING_PREPARED_STATEMENT.getKey(), streamingEnabled.toString());
        }
        try (Connection conn = getDefaultJdbcConnection(props)) {
            runQuery("CREATE TABLE " + table + " (id Int32, val Int32, label String) ORDER BY id");
            try (PreparedStatement ps = conn.prepareStatement(String.format(sqlTemplate, table))) {
                assertEquals(ps.getClass(), expectedClass);
            } finally {
                runQuery("DROP TABLE IF EXISTS " + table + " SYNC");
            }
        }
    }
}
