package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.jdbc.internal.ParsedPreparedStatement;
import com.clickhouse.jdbc.internal.SqlParserFacade;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Properties;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

@Test(groups = {"unit"})
public class PreparedStatementImplTest {

    private static ConnectionImpl disconnectedConnection() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.SERVER_TIMEZONE.getKey(), "UTC");
        return new ConnectionImpl("jdbc:clickhouse://127.0.0.1:1/default", properties);
    }

    @DataProvider(name = "invalidParameterIndexes")
    public static Object[][] invalidParameterIndexes() {
        return new Object[][] {
                {"SELECT ?", 0},
                {"SELECT ?", -1},
                {"SELECT ?", 2},
                {"INSERT INTO t_idx FORMAT CSV", 1},
                {"INSERT INTO t_idx FORMAT CSV", 0},
        };
    }

    @Test(dataProvider = "invalidParameterIndexes")
    public void testSetterThrowsSQLExceptionForInvalidParameterIndex(String sql, int parameterIndex) throws Exception {
        try (ConnectionImpl connection = disconnectedConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            assertEquals(statement.getClass(), PreparedStatementImpl.class);
            assertInvalidParameterIndex(statement, parameterIndex);
        }
    }

    @Test
    public void testSetterAcceptsValidParameterIndex() throws Exception {
        try (ConnectionImpl connection = disconnectedConnection();
             PreparedStatement statement = connection.prepareStatement("SELECT ?")) {
            statement.setInt(1, 1);
            statement.setString(1, "ok");
        }
    }

    @Test
    public void testWriterSetterThrowsSQLExceptionForInvalidParameterIndex() throws Exception {
        String sql = "INSERT INTO t_idx (a, b) VALUES (?, ?)";
        try (ConnectionImpl connection = disconnectedConnection()) {
            ParsedPreparedStatement parsed = SqlParserFacade
                    .getParser(DriverProperties.SQL_PARSER.getDefaultValue(), connection.getJdbcConfig())
                    .parsePreparedStatement(sql);
            TableSchema schema = new TableSchema("t_idx", "", "default", Arrays.asList(
                    ClickHouseColumn.of("a", "Int32"),
                    ClickHouseColumn.of("b", "String")));
            try (PreparedStatement statement = new WriterStatementImpl(connection, sql, schema, parsed)) {
                statement.setInt(1, 1);
                statement.setString(2, "ok");
                assertInvalidParameterIndex(statement, 0);
                assertInvalidParameterIndex(statement, 3);
            }
        }
    }

    private static void assertInvalidParameterIndex(PreparedStatement statement, int parameterIndex)
            throws SQLException {
        SQLException expected = expectThrows(SQLException.class,
                () -> statement.getParameterMetaData().getParameterType(parameterIndex));
        SQLException fromSetter = expectThrows(SQLException.class, () -> statement.setInt(parameterIndex, 1));
        assertEquals(fromSetter.getMessage(), expected.getMessage());
        assertEquals(fromSetter.getClass(), SQLException.class);
    }
}
