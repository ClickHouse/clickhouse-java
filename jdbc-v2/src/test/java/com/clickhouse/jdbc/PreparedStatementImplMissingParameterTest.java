package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Properties;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

public class PreparedStatementImplMissingParameterTest {

    @DataProvider
    public static Object[][] missingParameterCases() {
        return new Object[][] {
                {"parameter 2 not set", "Parameter at position '2' is not set", (Bind) stmt -> stmt.setInt(1, 1)},
                {"no parameter set", "Parameter at position '1' is not set", (Bind) stmt -> { }},
                {"after clearParameters", "Parameter at position '2' is not set", (Bind) stmt -> {
                    stmt.setInt(1, 1);
                    stmt.setString(2, "x");
                    stmt.clearParameters();
                    stmt.setInt(1, 4);
                }},
        };
    }

    @FunctionalInterface
    private interface Bind {
        void apply(PreparedStatement stmt) throws SQLException;
    }

    @Test(groups = {"unit"}, dataProvider = "missingParameterCases")
    public void addBatchReportsUnsetParameterAsSqlException(String caseName, String expectedMessage, Bind bind) throws Exception {
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), "false");
        properties.setProperty(ClientConfigProperties.SERVER_TIMEZONE.getKey(), "UTC"); // no server info query
        properties.setProperty(DriverProperties.STREAMING_PREPARED_STATEMENT.getKey(), "false");

        try (Connection conn = new ConnectionImpl("jdbc:clickhouse://localhost:8123/default", properties);
             PreparedStatement stmt = conn.prepareStatement("INSERT INTO t VALUES (?, ?)")) {
            assertEquals(stmt.getClass(), PreparedStatementImpl.class);
            bind.apply(stmt);
            SQLException thrown = expectThrows(SQLException.class, stmt::addBatch);
            assertEquals(thrown.getMessage(), expectedMessage, caseName);
        }
    }
}
