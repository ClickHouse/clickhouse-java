package com.clickhouse.jdbc.internal;


import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlParser;
import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlStatement;
import com.clickhouse.jdbc.internal.parser.javacc.JdbcParseHandler;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Ignore;
import org.testng.annotations.Test;

import java.sql.SQLException;
import java.util.Properties;

//@Ignore
public class JavaCCParserTest extends BaseSqlParserFacadeTest {
    public JavaCCParserTest() throws Exception {
        super(SqlParserFacade.SQLParser.JAVACC.name());
    }

    @Test(dataProvider = "clusterNamesDP")
    public void testClusterName(String sql, String expectedCluster) {
        ClickHouseSqlStatement stmt = ClickHouseSqlParser.parse(sql, JdbcParseHandler.getInstance())[0];
        Assert.assertEquals(stmt.getCluster(), expectedCluster, "Cluster mismatch for: " + sql);
    }

    @Test
    public void testMultipleStatementsThrowSqlException() throws Exception {
        SqlParserFacade parser = SqlParserFacade.getParser(SqlParserFacade.SQLParser.JAVACC.name(),
                new JdbcConfiguration("jdbc:ch:http://localhost:8123", new Properties()));
        try {
            parser.parsedStatement("select 1; select 2;");
            Assert.fail("Expected SQLException for multiple statements");
        } catch (SQLException e) {
            Assert.assertTrue(e.getMessage().contains("More than one SQL statement found"),
                    "Unexpected message: " + e.getMessage());
        }
        try {
            parser.parsePreparedStatement("select 1; select 2;");
            Assert.fail("Expected SQLException for multiple statements");
        } catch (SQLException e) {
            Assert.assertTrue(e.getMessage().contains("More than one SQL statement found"),
                    "Unexpected message: " + e.getMessage());
        }
    }

    @DataProvider
    public static Object[][] clusterNamesDP() {
        return new Object[][] {
                {"ALTER TABLE t ON CLUSTER c DELETE WHERE 1", "c"},
                {"ALTER TABLE t ON CLUSTER 'c''1' DELETE WHERE 1", "c'1"},
                // A heredoc body has no escape sequences
                {"ALTER TABLE t ON CLUSTER $$c''1$$ DELETE WHERE 1", "c''1"},
                {"ALTER TABLE t ON CLUSTER $tag$c$tag$ DELETE WHERE 1", "c"},
        };
    }
}
