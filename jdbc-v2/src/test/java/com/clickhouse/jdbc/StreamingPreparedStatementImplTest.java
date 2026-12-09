package com.clickhouse.jdbc;

import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Properties;

import static org.testng.Assert.assertEquals;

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
