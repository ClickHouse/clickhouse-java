package com.clickhouse.jdbc.internal;


import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlParser;
import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlStatement;
import com.clickhouse.jdbc.internal.parser.javacc.JdbcParseHandler;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Ignore;
import org.testng.annotations.Test;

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

    @Test(dataProvider = "unsupportedInsertColumnsDP")
    public void testUnsupportedInsertColumnList(String sql) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), sql);
        Assert.assertTrue(stmt.isInsert(), sql);
        Assert.assertNull(stmt.getInsertColumns(), sql);
        Assert.assertTrue(stmt.isUnsupportedInsertColumns(), sql);
    }

    @DataProvider
    public static Object[][] unsupportedInsertColumnsDP() {
        return new Object[][] {
                {"INSERT INTO t (* EXCEPT b) VALUES (?)"},
                {"INSERT INTO t (COLUMNS('x')) VALUES (?)"},
                {"INSERT INTO t (a + 1, b) VALUES (?, ?)"},
                {"INSERT INTO t (a, b,) VALUES (?, ?)"},
                {"INSERT INTO t ('a') VALUES (?)"},
                {"INSERT INTO t (1) VALUES (?)"},
                // The grammar records the opening parenthesis inside the comment
                {"INSERT INTO t (-- (a,\n c) VALUES (?)"},
                {"INSERT INTO t (# (a,\n c) VALUES (?)"},
        };
    }

    @Test
    public void testInsertWithoutColumnListIsSupported() {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement("INSERT INTO t VALUES (?, ?)");
        Assert.assertNull(stmt.getInsertColumns());
        Assert.assertFalse(stmt.isUnsupportedInsertColumns());
    }
}
