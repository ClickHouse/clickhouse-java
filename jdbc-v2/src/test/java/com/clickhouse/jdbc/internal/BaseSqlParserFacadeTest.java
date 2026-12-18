package com.clickhouse.jdbc.internal;


import com.clickhouse.data.ClickHouseUtils;
import com.clickhouse.jdbc.internal.parser.javacc.ClickHouseSqlUtils;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;

public abstract class BaseSqlParserFacadeTest {

    private SqlParserFacade parser;

    private final boolean javaCcBackend;

    private final boolean grammarParamsBackend;

    public BaseSqlParserFacadeTest(String name) throws Exception {
        parser = SqlParserFacade.getParser(name, new JdbcConfiguration("jdbc:ch:http://localhost:8123", new Properties()));
        javaCcBackend = SqlParserFacade.SQLParser.JAVACC.name().equals(name);
        grammarParamsBackend = SqlParserFacade.SQLParser.ANTLR4_PARAMS_PARSER.name().equals(name);
    }

    @Test
    public void testParseInsertPrepared() throws Exception {
        String sql = "INSERT INTO \n`table` (id, \nnum1, col3) \nVALUES    (?, ?, ?)   ";
        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        System.out.println("table: " + parsed.getTable());
        String dataClause = sql.substring(parsed.getAssignValuesListStartPosition(), parsed.getAssignValuesListStopPosition() + 1);
        System.out.println("data clause: '" + dataClause + "'");

        int[] positions = parsed.getParamPositions();
        int[] paramPositionsInDataClause = new int[parsed.getArgCount()];
        for (int i = 0; i < parsed.getArgCount(); i++) {
            int p = positions[i] - parsed.getAssignValuesListStartPosition();
            paramPositionsInDataClause[i] = p;
            System.out.println("p in clause: " + p);
        }

        long tSBuildingSQL = System.nanoTime();
        StringBuilder insertSql = new StringBuilder(sql.substring(0, parsed.getAssignValuesListStartPosition()));
        for (int i = 0; i < 100_000; i++) {
            StringBuilder valuesClause = new StringBuilder(dataClause);
            int posOffset = 0;
            String val = "value_" + i;
            for (int j = 0; j < parsed.getArgCount(); j++) {
                int p = paramPositionsInDataClause[j] + posOffset;
                valuesClause.replace(p, p+1, val);
                posOffset += val.length() - 1;
            }
            insertSql.append(valuesClause).append(',');
        }
        insertSql.setLength(insertSql.length() -1 );
        long tFBuildingSQL = System.nanoTime();
        System.out.println("built in " + (tFBuildingSQL - tSBuildingSQL) + " ns " + ((tFBuildingSQL - tSBuildingSQL)/1000_000f) + " ms");
//        System.out.println("insertSQL: " + insertSql);

        System.out.println("-------");
        StringBuilder compiledSql = new StringBuilder(sql);
        int posOffset = 0;
        String val = "test";
        for (int i = 0; i < parsed.getArgCount(); i++) {
            int p = positions[i] + posOffset;

            System.out.println("p: " + p);
            compiledSql.replace(p, p+1, val);
            posOffset += val.length() - 1;
        }

        System.out.println(compiledSql);
    }

    @Test
    public void testParseSelectPrepared() throws Exception {
        // development test

        String sql = "SELECT c1, c2, (true ? 1 : 0 ) as foo FROM tab1 WHERE c3 = ? AND c4 = abs(?)";
        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        System.out.println("table: " + parsed.getTable());

        System.out.println("-------");
        StringBuilder compiledSql = new StringBuilder(sql);
        int posOffset = 0;
        String val = "test";
        int[] positions = parsed.getParamPositions();
        for (int i = 0; i < parsed.getArgCount(); i++) {
            int p = positions[i] + posOffset;

            System.out.println("p: " + p);
            compiledSql.replace(p, p+1, val);
            posOffset += val.length() - 1;
        }

        System.out.println(sql);
        System.out.println(compiledSql);
    }

    @Test
    public void testPreparedStatementCreateSQL() {
        String sql = "CREATE TABLE IF NOT EXISTS `with_complex_id` (`v?``1` Int32, " +
                "\"v?\"\"2\" Int32,`v?\\`3` Int32, \"v?\\\"4\" Int32) ENGINE MergeTree ORDER BY ();";
        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        // TODO: extend test expecting no errors
        assertFalse(parsed.isInsert());

        sql = "CREATE TABLE IF NOT EXISTS `test_stmt_split2` (v1 Int32, v2 String) ENGINE MergeTree ORDER BY (); ";
        parsed = parser.parsePreparedStatement(sql);
        assertFalse(parsed.isInsert());
    }


    @Test(dataProvider = "testPreparedStatementInsertSQLDP")
    public void testPreparedStatementInsertSQL(String sql, int assignGroups, boolean insertWithSelect, int args) {

        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        // TODO: extend test expecting no errors
        assertTrue(parsed.isInsert(), "Should be of insert type");
        assertFalse(parsed.isHasResultSet(), "Should not have result set");
        assertEquals(parsed.isInsertWithSelect(), insertWithSelect, "Insert with select attribute does not match");
        assertEquals(parsed.getAssignValuesGroups(), assignGroups, "Assign values groups do not match");
        assertEquals(parsed.getArgCount(), args, "Args do not match");
    }

    @DataProvider
    public static Object[][] testPreparedStatementInsertSQLDP() {
        return new Object[][] {
                {"-- line comment1 ?\n"
                        + "# line comment2 ?\n"
                        + "#! line comment3 ?\n"
                        + "/* block comment ? \n */"
                        + "INSERT INTO `with_complex_id`(`v?``1`, \"v?\"\"2\",`v?\\`3`, \"v?\\\"4\") VALUES (?, ?, ?, ?);", 1, false, 4},
                {"-- line comment1 ?\n"
//                        + "# line comment2 ?\n"
//                        + "#! line comment3 ?\n"
                        + "/* block comment ? \n */"
                        + "INSERT INTO `with_complex_id`(`v?``1`, \"v?\"\"2\",`v?\\`3`, \"v?\\\"4\") VALUES (?, ?, ?, ?);", 1, false, 4},
                { "INSERT INTO `test_stmt_split2` VALUES (1, 'abc'), (2, '?'), (3, '?')", 3, false, 0 },
                { "INSERT INTO `with_complex_id`(`v?``1`, \"v?\"\"2\",`v?\\`3`, \"v?\\\"4\") VALUES (?, ?, ?, ?);", 1, false, 4},
                { "INSERT INTO tt SELECT now(), 10, 20.0, 30", 0, true, 0 },
                { "INSERT INTO `users` (`name`, `last_login`, `password`, `id`) VALUES\n" +
                        " (?, `parseDateTimeBestEffort`(?, ?), ?, 1)\n", 1, false, 4 },
        };
    }

    @Test(dataProvider = "testValuesListPositionsDP")
    public void testValuesListPositions(String sql, boolean positionsExpected) {
        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        assertTrue(parsed.isInsert(), "Should be of insert type");

        int start = parsed.getAssignValuesListStartPosition();
        int stop = parsed.getAssignValuesListStopPosition();
        if (parsed.getAssignValuesGroups() == 1 && start > -1 && stop > -1) {
            assertTrue(stop > start, "Values list should stop after it starts, but got [" + start + ", " + stop + "]");
            assertTrue(stop < sql.length(), "Values list should stop within the statement, but got " + stop
                    + " for a statement of " + sql.length() + " characters");
            assertEquals(sql.charAt(start), '(', "Values list should start with an opening parenthesis");
            assertEquals(sql.charAt(stop), ')', "Values list should end with a closing parenthesis");

            int[] paramPositions = parsed.getParamPositions();
            for (int i = 0; i < parsed.getArgCount(); i++) {
                assertTrue(paramPositions[i] > start && paramPositions[i] < stop, "Parameter " + (i + 1)
                        + " at position " + paramPositions[i] + " should be inside the values list '"
                        + sql.substring(start, stop + 1) + "'");
            }
        }

        if (javaCcBackend) {
            assertEquals(start > -1 && stop > -1, positionsExpected,
                    "Values list positions should " + (positionsExpected ? "" : "not ") + "be reported");
        }
    }

    @Test(dataProvider = "testInsertWithUnsupportedValuesListDP")
    public void testInsertWithUnsupportedValuesList(String sql) {
        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        assertTrue(parsed.isInsert(), "Should be of insert type");

        int start = parsed.getAssignValuesListStartPosition();
        int stop = parsed.getAssignValuesListStopPosition();
        assertEquals(start > -1, stop > -1, "Values list start and stop positions should be both set or both unset");
        if (start > -1) {
            assertTrue(stop > start, "Values list should stop after it starts");
            assertEquals(sql.charAt(start), '(', "Values list should start with an opening parenthesis");
            assertEquals(sql.charAt(stop), ')', "Values list should end with a closing parenthesis");
        } else {
            assertNotEquals(parsed.getAssignValuesGroups(), 1, "A values list of unknown extent should not be "
                    + "reported as a single complete group: consumers of a single group, like the RowBinary "
                    + "writer, take only the bound parameters and drop the literals of the list");
        }
    }

    @DataProvider
    public static Object[][] testInsertWithUnsupportedValuesListDP() {
        return new Object[][] {
                { "INSERT INTO t VALUES ($$?$$, ?)" },
                { "INSERT INTO t VALUES ($$a@b$$, ?)" },
                { "INSERT INTO t VALUES ($$a@b$$, ?);" },
                { "INSERT INTO t VALUES (?, )" },
                { "INSERT INTO t VALUES (@@, ?)" },
                { "INSERT INTO t VALUES (1, ?), (@@, ?)" },
                { "INSERT INTO t VALUES (?, 'a' 'b')" },
        };
    }

    @Test(dataProvider = "testInsertValuesListPositionsDP")
    public void testInsertValuesListPositions(String sql, int start, int stop) {
        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        assertEquals(parsed.getAssignValuesListStartPosition(), start, "Values list start position does not match");
        assertEquals(parsed.getAssignValuesListStopPosition(), stop, "Values list stop position does not match");
    }

    @DataProvider
    public static Object[][] testInsertValuesListPositionsDP() {
        return new Object[][] {
                { "INSERT INTO t VALUES (?, ?)", 21, 26 },
                { "INSERT INTO t (a, b) VALUES (1, ?)", 28, 33 },
                { "INSERT INTO t VALUES ($$x$$, ?)", 21, 30 },
        };
    }

    @Test(dataProvider = "testValuesListOfUnsupportedSyntaxDP")
    public void testValuesListOfUnsupportedSyntax(String sql, boolean parseable, int valueGroups, int args) {
        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        assertTrue(parsed.isInsert(), "Should be of insert type");

        int reportedValueGroups = parsed.getAssignValuesGroups();
        int start = parsed.getAssignValuesListStartPosition();
        int stop = parsed.getAssignValuesListStopPosition();
        if (parseable) {
            assertEquals(reportedValueGroups, valueGroups, "Value groups do not match");
            assertEquals(parsed.getArgCount(), args, "Args do not match");
            if (valueGroups == 1) {
                assertTrue(start > -1 && stop > -1,
                        "Values list positions should be reported, but got [" + start + ", " + stop + "]");
            }
        } else if (valueGroups > 1) {
            assertNotEquals(reportedValueGroups, 1, "Should not report a single value group");
        }
        if (reportedValueGroups != 1 || start < 0 || stop < 0) {
            return; // the positions are only used to slice the statement of a single value group
        }

        assertTrue(stop > start && stop < sql.length(), "Values list should stop after it starts and within the "
                + "statement of " + sql.length() + " characters, but got [" + start + ", " + stop + "]");
        assertEquals(sql.charAt(start), '(', "Values list should start with an opening parenthesis");
        assertEquals(stop, indexOfClosingParenthesis(sql, start),
                "Values list should stop where the value group opened at " + start + " is closed");

        int[] paramPositions = parsed.getParamPositions();
        for (int i = 0; i < parsed.getArgCount(); i++) {
            assertTrue(paramPositions[i] > start && paramPositions[i] < stop, "Parameter " + (i + 1)
                    + " at position " + paramPositions[i] + " should be inside the values list '"
                    + sql.substring(start, stop + 1) + "'");
        }
    }

    @DataProvider
    public static Object[][] testValuesListPositionsDP() {
        return new Object[][] {
                { "INSERT INTO t (a, b) VALUES (1, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1, ?);", true },
                { "INSERT INTO t (a, b) VALUES ('a)b', ?)", true },
                { "INSERT INTO t (a, b) VALUES (1 /* ) */, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1 -- )\n, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1 // )\n, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1 # )\n, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1 #! )\n, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1 --\n, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1 /* ( */, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1 /* ? */, ?)", true },
                { "INSERT INTO t (a, b) VALUES (1, ? /* ) */)", true },
                { "INSERT INTO t (a, b) VALUES (toDate({d '2024-01-01'}), ?)", true },
                { "INSERT INTO t (a, b) VALUES (toDateTime({ts '2024-01-01 00:00:00'}) /* ) */, ?)", false },
                { "INSERT INTO t (a, b) VALUES (toDateTime({ts '2024-01-01 00:00:00'}), ?)", false },
                { "INSERT INTO t (a, b) VALUES (toTime({t '10:20:30'}), ?)", false },
                { "INSERT INTO t (a, b) VALUES (toInt32({d:Int32}), ?)", false },
                { "INSERT INTO t (a, b) VALUES (?, toDate({d  '2024-01-01'}))", false },
                { "INSERT INTO t (a, b) VALUES (?, toString({tt 'temp'}))", false },
        };
    }

    @DataProvider
    public static Object[][] testValuesListOfUnsupportedSyntaxDP() {
        return new Object[][] {
                { "INSERT INTO t (a, b) VALUES (?, hex(x'AB'))", false, 1, 1 },
                { "INSERT INTO t (a, b) VALUES (?, toDate({d '2024-01-01'}))", false, 1, 1 },
                { "INSERT INTO t (a, b) VALUES (?, hex(x'AB')), (?, hex(x'CD'))", false, 2, 2 },
                { "INSERT INTO t (a, b) VALUES (?, hex('AB'))", true, 1, 1 },
                { "INSERT INTO t (a, b) VALUES (?, 'a)b')", true, 1, 1 },
                { "INSERT INTO t (a, b) VALUES (?, hex('AB')) ;", true, 1, 1 },
                { "INSERT INTO t (a, b) VALUES (?, ?), (?, ?)", true, 2, 4 },
        };
    }

    private static int indexOfClosingParenthesis(String sql, int openingPosition) {
        int depth = 0;
        for (int i = openingPosition; i < sql.length(); i++) {
            char ch = sql.charAt(i);
            if (ClickHouseUtils.isQuote(ch)) {
                i = ClickHouseUtils.skipQuotedString(sql, i, sql.length(), ch) - 1;
            } else if (ch == '(') {
                depth++;
            } else if (ch == ')' && --depth == 0) {
                return i;
            }
        }
        return -1;
    }

    @Test
    public void testStmtWithCasts() {
        String sql = "SELECT ?::integer, ?, '?:: integer' FROM table WHERE v = ?::integer"; // CAST(?, INTEGER)
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertEquals(stmt.getArgCount(), 3);
    }

    @Test
    public void testStmtWithFunction() {
        String sql = "SELECT `parseDateTimeBestEffort`(?, ?) as dt FROM table WHERE v > `parseDateTimeBestEffort`(?, ?)  ";
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertEquals(stmt.getArgCount(), 4);
    }

    @Test
    public void testStmtWithUUID() {
        String sql = "select sum(value) from `uuid_filter_db`.`uuid_filter_table` where uuid = ?";
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertEquals(stmt.getArgCount(), 1);
        Assert.assertFalse(stmt.isHasErrors());
    }

    @Test
    public void testMultiDotNotation() {
        // Test with three parts: a.b.c where a.b is database and c is table
        String sql1 = "SELECT * FROM a.b.c WHERE id = ?";
        ParsedPreparedStatement stmt1 = parser.parsePreparedStatement(sql1);
        Assert.assertEquals(stmt1.getArgCount(), 1);
        Assert.assertFalse(stmt1.isHasErrors());
        Assert.assertEquals(stmt1.getTable(), "a.b.c");
        
        // Test with quoted identifiers
        String sql2 = "SELECT * FROM `db.part1`.`table` WHERE id = ?";
        ParsedPreparedStatement stmt2 = parser.parsePreparedStatement(sql2);
        Assert.assertEquals(stmt2.getArgCount(), 1);
        Assert.assertFalse(stmt2.isHasErrors());
        Assert.assertEquals(stmt2.getTable(), "db.part1.table");
        
        // Test INSERT with multi-dot notation
        String sql3 = "INSERT INTO a.b.c (col1, col2) VALUES (?, ?)";
        ParsedPreparedStatement stmt3 = parser.parsePreparedStatement(sql3);
        Assert.assertEquals(stmt3.getArgCount(), 2);
        Assert.assertFalse(stmt3.isHasErrors());
        Assert.assertTrue(stmt3.isInsert());
        Assert.assertEquals(stmt3.getTable(), "a.b.c");
    }

    @Test
    public void testQuotedIdentifiersWithDots() {
        /*
         * Comprehensive test for quoted identifiers containing dots.
         * These cases are all valid in ClickHouse with MySQL-style backtick quoting.
         */

        // Case 1: Unquoted database + unquoted table
        testCase("SELECT * FROM db.table WHERE id = ?", "db.table");

        // Case 2: Quoted database + quoted table
        testCase("SELECT * FROM `db`.`table` WHERE id = ?", "db.table");

        // Case 3: Dots inside quoted table name
        testCase("SELECT * FROM db.`table.name` WHERE id = ?", "db.table.name");

        // Case 4: Dots inside quoted database name
        testCase("SELECT * FROM `db.part1`.`table` WHERE id = ?", "db.part1.table");

        // Case 5: Mixed quoted/unquoted identifiers
        testCase("SELECT * FROM db.`table.name` WHERE id = ?", "db.table.name");

        // Case 6: Mixed quoted/unquoted (reverse)
        testCase("SELECT * FROM `db.part1`.table WHERE id = ?", "db.part1.table");

        // Case 7: Escaped backticks inside quoted identifier
        testCase("SELECT * FROM db.`tab``le` WHERE id = ?", "db.tab`le");

        // Case 8: Weird characters inside quoted identifiers (spaces, symbols)
        testCase("SELECT * FROM `my db`.`table name!@#` WHERE id = ?", "my db.table name!@#");

        // Case 9: Alias on table identifier
        testCase("SELECT * FROM `db.part1`.`table.name` AS t WHERE id = ?", "db.part1.table.name");

        // Case 10: Quoted table name containing multiple dots
        testCase("SELECT * FROM db.`a.b.c.d` WHERE id = ?", "db.a.b.c.d");

        // Case 11: Quoted database name containing multiple dots
        testCase("SELECT * FROM `db.part1.part2`.`table` WHERE id = ?", "db.part1.part2.table");

        // Case 12: Multi-part unquoted chain (3-part identifier)
        testCase("SELECT * FROM db.part1.table2 WHERE id = ?", "db.part1.table2");

        // Case 13: Multi-part quoted chain
        testCase("SELECT * FROM `db.part1`.`part2`.`table` WHERE id = ?", "db.part1.part2.table");

        // Case 14: Mixed multi-part unquoted + quoted
        testCase("SELECT * FROM db.part1.`table.name` WHERE id = ?", "db.part1.table.name");

        // Case 15: Mixed multi-part quoted + unquoted
        testCase("SELECT * FROM `db.part1`.part2.table3 WHERE id = ?", "db.part1.part2.table3");
    }

    private void testCase(String sql, String expectedTableName) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertEquals(stmt.getTable(), expectedTableName, "Table name mismatch for: " + sql);
    }

    @DataProvider(name = "insertTargetWithSourceTablesDP")
    public static Object[][] insertTargetWithSourceTablesDP() {
        return new Object[][] {
                {"INSERT INTO dst WITH r AS (SELECT 1 AS n) SELECT n FROM r", null, "dst"},
                {"INSERT INTO dst SELECT * FROM src", null, "dst"},
                {"INSERT INTO db1.dst SELECT * FROM db2.src", "db1", "db1.dst"},
                {"INSERT INTO dst WITH r AS (SELECT 1 AS n) SELECT n FROM r JOIN other USING (n)", null, "dst"},
                {"INSERT INTO dst VALUES (?, (SELECT max(x) FROM src))", null, "dst"},
                {"INSERT INTO dst (a) VALUES (?)", null, "dst"},
                {"INSERT INTO dst SELECT 1", null, "dst"},
                // not an insert: the table read is the only table name
                {"SELECT * FROM src", null, "src"},
                {"WITH r AS (SELECT 1 AS n) SELECT n FROM r", null, "r"},
        };
    }

    @Test(dataProvider = "insertTargetWithSourceTablesDP")
    public void testInsertTargetIsNotReplacedBySourceTable(String sql, String expectedDatabase, String expectedTable) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertEquals(stmt.getTable(), expectedTable, "Table name mismatch for: " + sql);
        if (!javaCcBackend) {
            // JavaCC reports the database only as part of the table name
            Assert.assertEquals(stmt.getDatabase(), expectedDatabase, "Database mismatch for: " + sql);
        }
    }

    @DataProvider(name = "insertTableIdentifierDP")
    public static Object[][] insertTableIdentifierDP() {
        return new Object[][] {
                {"INSERT INTO t VALUES (?)", "t"},
                {"INSERT INTO db.t VALUES (?)", "db.t"},
                {"INSERT INTO TABLE db . `t` (a) VALUES (?)", "db.`t`"},
                {"INSERT INTO `my-db`.`t?q` VALUES (?)", "`my-db`.`t?q`"},
                {"INSERT INTO \"my-db\".\"t\"\"q\" VALUES (?)", "\"my-db\".\"t\"\"q\""},
                {"INSERT INTO `a.b` VALUES (?)", "`a.b`"},
                {"INSERT INTO `a\\x41b` VALUES (?)", "`a\\x41b`"},
                {"INSERT INTO db1.dst SELECT * FROM db2.src", "db1.dst"},
        };
    }

    @Test(dataProvider = "insertTableIdentifierDP")
    public void testInsertTableIdentifierIsWrittenAsInStatement(String sql, String expectedIdentifier) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertEquals(stmt.getTableIdentifier(), expectedIdentifier, "Table identifier mismatch for: " + sql);
    }

    @Test(dataProvider = "antlr4HeredocStatementsDP")
    public void testHeredocStatementsAntlr4Only(String sql, boolean insert, String expectedTable,
                                                String expectedValuesList, int expectedArgCount) {
        // These expectations are pinned for the ANTLR4 backends only.
        if (javaCcBackend) {
            return;
        }
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertEquals(stmt.isInsert(), insert, "Insert type mismatch for: " + sql);
        Assert.assertEquals(stmt.isHasResultSet(), !insert, "Result set flag mismatch for: " + sql);
        Assert.assertEquals(stmt.getTable(), expectedTable, "Table name mismatch for: " + sql);
        Assert.assertEquals(stmt.getArgCount(), expectedArgCount, "Parameter count mismatch for: " + sql);
        if (expectedValuesList == null) {
            Assert.assertEquals(stmt.getAssignValuesListStartPosition(), -1, "Should have no values list: " + sql);
        } else {
            Assert.assertEquals(sql.substring(stmt.getAssignValuesListStartPosition(),
                            stmt.getAssignValuesListStopPosition() + 1), expectedValuesList,
                    "Values list mismatch for: " + sql);
        }
    }

    @Test(dataProvider = "heredocStatementsDP")
    public void testHeredocStatements(String sql, boolean insert, String expectedTable, String expectedValuesList) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertEquals(stmt.isInsert(), insert, "Insert type mismatch for: " + sql);
        Assert.assertEquals(stmt.isHasResultSet(), !insert, "Result set flag mismatch for: " + sql);
        Assert.assertEquals(stmt.getTable(), expectedTable, "Table name mismatch for: " + sql);
        if (expectedValuesList == null) {
            Assert.assertEquals(stmt.getAssignValuesListStartPosition(), -1, "Should have no values list: " + sql);
        } else {
            Assert.assertEquals(sql.substring(stmt.getAssignValuesListStartPosition(),
                            stmt.getAssignValuesListStopPosition() + 1), expectedValuesList,
                    "Values list mismatch for: " + sql);
        }
    }

    @DataProvider
    public static Object[][] heredocStatementsDP() {
        return new Object[][] {
                // A heredoc body is opaque: characters that are not valid SQL tokens on their own
                // must not break the statement classification
                {"INSERT INTO t VALUES ($$a!b$$, 1)", true, "t", "($$a!b$$, 1)"},
                {"INSERT INTO t VALUES ($$a&b$$, 1)", true, "t", "($$a&b$$, 1)"},
                {"INSERT INTO t VALUES ($$a|b$$, 1)", true, "t", "($$a|b$$, 1)"},
                {"INSERT INTO t VALUES ($$a~b$$, 1)", true, "t", "($$a~b$$, 1)"},
                {"INSERT INTO t VALUES ($$a@b$$, 1)", true, "t", "($$a@b$$, 1)"},
                // Tagged form and a body with whitespace
                {"INSERT INTO t (c1, c2) VALUES ($tag_1$a!b$tag_1$, 1)", true, "t", "($tag_1$a!b$tag_1$, 1)"},
                {"INSERT INTO t VALUES ($$a b$$, 1)", true, "t", "($$a b$$, 1)"},
                // A single '$' in the body is data, not a tag delimiter (the server reads
                // $$a$b$$ as a$b), so the statement must keep its classification
                {"INSERT INTO t VALUES ($$a$b$$, 1)", true, "t", "($$a$b$$, 1)"},
                {"INSERT INTO t VALUES ($tag$a$b$tag$, 1)", true, "t", "($tag$a$b$tag$, 1)"},
                {"SELECT $$a$b$$ AS x FROM t", false, "t", null},
                // Parentheses and commas in a body must not shift the values list positions
                {"INSERT INTO t VALUES ($$a(b,c)$$, 1)", true, "t", "($$a(b,c)$$, 1)"},
                // Two heredocs in one values list are two separate literals
                {"INSERT INTO t VALUES ($$a!b$$, $$c!d$$)", true, "t", "($$a!b$$, $$c!d$$)"},
                // A heredoc is a value expression anywhere a string literal is accepted
                {"SELECT $$a!b$$ AS x FROM t", false, "t", null},
                // Contrast: an unterminated tag is not a heredoc and stays an identifier
                {"SELECT $foo$bar FROM t", false, "t", null},
                {"SELECT a$b FROM t", false, "t", null},
                // Contrast: a quoted string literal keeps its existing handling
                {"INSERT INTO t VALUES ('a!b', 1)", true, "t", "('a!b', 1)"},
                // Multiline bodies: a heredoc is the only ClickHouse string that can hold raw line
                // breaks, so neither the line break nor what follows it may end the literal
                {"INSERT INTO t VALUES ($$line1\nline2$$, 1)", true, "t", "($$line1\nline2$$, 1)"},
                {"INSERT INTO t VALUES ($tag$line1\nline2$tag$, 1)", true, "t", "($tag$line1\nline2$tag$, 1)"},
                {"INSERT INTO t VALUES ($$line1\r\nline2$$, 1)", true, "t", "($$line1\r\nline2$$, 1)"},
                {"INSERT INTO t VALUES ($$a!b\nc|d$$, 1)", true, "t", "($$a!b\nc|d$$, 1)"},
                {"INSERT INTO t\nVALUES\n($$a\nb$$,\n1)", true, "t", "($$a\nb$$,\n1)"},
                // A comment opener inside a multiline body is data, not a comment
                {"INSERT INTO t VALUES ($$-- still data\nmore data$$, 1)", true, "t",
                        "($$-- still data\nmore data$$, 1)"},
                {"INSERT INTO t VALUES ($$/* still data\n*/$$, 1)", true, "t", "($$/* still data\n*/$$, 1)"},
                {"SELECT $$line1\nline2$$ AS x FROM t", false, "t", null},
                // A heredoc is an interval string, like a quoted string literal
                {"SELECT now() + INTERVAL $$1 day$$ AS d FROM t", false, "t", null},
                {"SELECT now() + INTERVAL $tag$1 day$tag$ AS d FROM t", false, "t", null},
                {"INSERT INTO t VALUES (now() - INTERVAL $$1 day$$, 1)", true, "t", "(now() - INTERVAL $$1 day$$, 1)"},
        };
    }

    @Test(dataProvider = "malformedHeredocStatementsDP")
    public void testMalformedHeredocStatementsAreHandledGracefully(String sql) {
        // Invalid heredoc strings (unterminated, mismatched or empty tags) must not make the parser
        // throw: the driver relies on the returned statement to decide how to run the query. The
        // backends classify these differently, so only the shared contract is pinned here.
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertNotNull(stmt, "Parser should return a statement for: " + sql);
        int start = stmt.getAssignValuesListStartPosition();
        int stop = stmt.getAssignValuesListStopPosition();
        if (start >= 0 || stop >= 0) {
            Assert.assertTrue(start >= 0 && stop >= start && stop < sql.length(),
                    "Values list positions should address the SQL or stay unset, got start=" + start
                            + " stop=" + stop + " for: " + sql);
        }
    }

    @DataProvider
    public static Object[][] malformedHeredocStatementsDP() {
        return new Object[][] {
                // Unterminated heredoc: the closing tag never arrives
                {"INSERT INTO t VALUES ($$abc, 1)"},
                {"INSERT INTO t VALUES ($tag$abc, 1)"},
                {"SELECT $$abc"},
                {"SELECT $tag$"},
                {"SELECT $$"},
                // A single unpaired dollar cannot close a heredoc
                {"INSERT INTO t VALUES ($$abc$, 1)"},
                // Mismatched opening and closing tags
                {"INSERT INTO t VALUES ($tag$abc$other$, 1)"},
                // A tag cannot hold whitespace, so this is not a heredoc at all
                {"INSERT INTO t VALUES ($ $a$ $, 1)"},
                // Two heredocs with no separator between them
                {"INSERT INTO t VALUES ($$a!b$$$$c!d$$, 1)"},
                {"SELECT $$abc$$$$def"},
                // The statement is cut off inside the values list
                {"INSERT INTO t VALUES ($$a!b$$"},
        };
    }

    @Test(dataProvider = "recursiveCteStatementsDP")
    public void testRecursiveCteStatements(String sql, boolean insert, String expectedTable) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertEquals(stmt.isInsert(), insert, "Insert type mismatch for: " + sql);
        Assert.assertEquals(stmt.isHasResultSet(), !insert, "Result set flag mismatch for: " + sql);
        if (expectedTable != null) {
            Assert.assertEquals(stmt.getTable(), expectedTable, "Table name mismatch for: " + sql);
        }
    }

    @DataProvider
    public static Object[][] recursiveCteStatementsDP() {
        return new Object[][] {
                {"WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 5)"
                        + " SELECT sum(n) FROM t", false, "t"},
                // The keyword is case insensitive
                {"with recursive t as (select 1 as n union all select n + 1 from t where n < 5)"
                        + " select sum(n) from t", false, "t"},
                // A recursive CTE next to a plain one, in both orders
                {"WITH RECURSIVE a AS (SELECT 1 AS n), b AS (SELECT 2 AS n) SELECT n FROM a", false, "a"},
                {"WITH RECURSIVE 1 AS x, a AS (SELECT 1 AS n) SELECT n + x FROM a", false, "a"},
                // A recursive CTE also prefixes the SELECT of an INSERT. The backends disagree on the
                // reported table of an INSERT with a CTE, so the target is not pinned here.
                {"INSERT INTO dst WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3)"
                        + " SELECT n FROM r", true, null},
                // A recursive CTE inside a subquery
                {"SELECT sum(n) FROM (WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r"
                        + " WHERE n < 3) SELECT n FROM r)", false, null},
                // Contrast: a non-recursive CTE keeps its existing handling
                {"WITH t AS (SELECT 1 AS n) SELECT n FROM t", false, "t"},
                // Contrast: recursive is still an ordinary identifier elsewhere
                {"SELECT recursive FROM t", false, "t"},
                {"SELECT n AS recursive FROM t", false, "t"},
                {"SELECT n FROM recursive", false, "recursive"},
                {"WITH RECURSIVE recursive AS (SELECT 1 AS n) SELECT n FROM recursive", false, "recursive"},
                {"WITH recursive AS (SELECT 1 AS n) SELECT n FROM recursive", false, "recursive"},
        };
    }

    @Test(dataProvider = "javaCcHeredocStatementsDP")
    public void testHeredocStatementsJavaCcOnly(String sql, String expectedValuesList) {
        // The ANTLR4 grammars do not accept these two heredoc bodies yet, so the expectations only
        // hold for the JavaCC backend.
        if (!javaCcBackend) {
            return;
        }
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertTrue(stmt.isInsert(), "Should be an INSERT: " + sql);
        Assert.assertEquals(sql.substring(stmt.getAssignValuesListStartPosition(),
                        stmt.getAssignValuesListStopPosition() + 1), expectedValuesList,
                "Values list mismatch for: " + sql);
    }

    @DataProvider
    public static Object[][] javaCcHeredocStatementsDP() {
        return new Object[][] {
                // A statement separator inside a heredoc body must not split the statement
                {"INSERT INTO t VALUES ($$a;b$$, 1)", "($$a;b$$, 1)"},
                // Empty body
                {"INSERT INTO t VALUES ($$$$, 1)", "($$$$, 1)"},
        };
    }

    @Test(dataProvider = "javaCcHeredocClusterNameDP")
    public void testHeredocClusterNameJavaCcOnly(String sql, String expectedTable) {
        // The ANTLR4 grammars do not accept a heredoc cluster name yet, so the expectations only hold
        // for the JavaCC backend.
        if (!javaCcBackend) {
            return;
        }
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertFalse(stmt.isInsert(), "Should not be an INSERT: " + sql);
        Assert.assertFalse(stmt.isHasResultSet(), "Should have no result set: " + sql);
        Assert.assertEquals(stmt.getTable(), expectedTable, "Table name mismatch for: " + sql);
    }

    @DataProvider
    public static Object[][] javaCcHeredocClusterNameDP() {
        return new Object[][] {
                // A heredoc is a cluster name, like a quoted string literal
                {"ALTER TABLE t ON CLUSTER $$c$$ DELETE WHERE 1", "t"},
                {"ALTER TABLE t ON CLUSTER $tag$c$tag$ ADD COLUMN b Int", "t"},
                {"UPDATE t ON CLUSTER $$c$$ SET a = 1 WHERE 1", "t"},
                // Contrast: a quoted string literal keeps its existing handling
                {"ALTER TABLE t ON CLUSTER 'c' DELETE WHERE 1", "t"},
        };
    }

    @DataProvider
    public static Object[][] antlr4HeredocStatementsDP() {
        return new Object[][] {
                // A heredoc body is opaque: a statement separator in it must not end the statement
                {"INSERT INTO t VALUES ($$a;b$$, 1)", true, "t", "($$a;b$$, 1)", 0},
                // Empty body
                {"INSERT INTO t VALUES ($$$$, 1)", true, "t", "($$$$, 1)", 0},
                // The untagged form ends at the first '$$', so a single '$' is part of the body
                {"INSERT INTO t VALUES ($$a$b$$, 1)", true, "t", "($$a$b$$, 1)", 0},
                // Tagged form
                {"INSERT INTO t (c1, c2) VALUES ($tag_1$a;b$tag_1$, 1)", true, "t", "($tag_1$a;b$tag_1$, 1)", 0},
                // Parentheses and commas in a body must not shift the values list positions
                {"INSERT INTO t VALUES ($$a(b,c)$$, 1)", true, "t", "($$a(b,c)$$, 1)", 0},
                // Two heredocs in one values list are two separate literals
                {"INSERT INTO t VALUES ($$a;b$$, $$c;d$$)", true, "t", "($$a;b$$, $$c;d$$)", 0},
                // A heredoc value next to a parameter placeholder
                {"INSERT INTO t VALUES ($$a;b$$, ?)", true, "t", "($$a;b$$, ?)", 1},
                // A body may span lines
                {"INSERT INTO t VALUES ($$line1\nline2$$, 1)", true, "t", "($$line1\nline2$$, 1)", 0},
                // Several value groups
                {"INSERT INTO t VALUES ($$a;b$$, 1), ($$c;d$$, 2)", true, "t", "($$c;d$$, 2)", 0},
                // A heredoc is a value expression anywhere a string literal is accepted
                {"SELECT $$a;b$$ AS x FROM t", false, "t", null, 0},
                // Contrast: an unterminated tag is not a heredoc and stays an identifier
                {"SELECT $foo$bar FROM t", false, "t", null, 0},
                {"SELECT 1 AS a$b FROM t", false, "t", null, 0},
                // Contrast: a tag that continues an identifier belongs to that identifier
                {"SELECT 1 AS t$$a$$ FROM t", false, "t", null, 0},
                // Contrast: a quoted string literal keeps its existing handling
                {"INSERT INTO t VALUES ('a;b', 1)", true, "t", "('a;b', 1)", 0},
                {"INSERT INTO t VALUES ('a;b', 1), ('c;d', 2)", true, "t", "('c;d', 2)", 0},
        };
    }

    @Test
    public void testInsertColumnNamesAreUnescaped() {
        /*
         * Regression for #2896: INSERT column names must be unescaped before they are matched
         * against the server table schema, exactly as table and database identifiers already are.
         * The canonical wire form of a Nested sub-column is `directory`.`id`, which previously kept
         * its backticks and failed the schema lookup in WriterStatementImpl with NoSuchColumnException.
         */

        // Backtick-quoted Nested sub-columns -> clean compound names (the reported case)
        assertInsertColumns("INSERT INTO t (`directory`.`id`, `directory`.`name`) VALUES (?, ?)",
                "directory.id", "directory.name");

        // Simple backtick-quoted column
        assertInsertColumns("INSERT INTO t (`id`) VALUES (?)", "id");

        // Contrast: already-clean unquoted forms must keep their existing values
        assertInsertColumns("INSERT INTO t (directory.id, name) VALUES (?, ?)", "directory.id", "name");
        assertInsertColumns("INSERT INTO t (id) VALUES (?)", "id");

        // Mixed quoted/unquoted components within one nested name are unescaped per component
        assertInsertColumns("INSERT INTO t (`directory`.id, directory.`name`) VALUES (?, ?)",
                "directory.id", "directory.name");

        // A dot *inside* a single backtick-quoted identifier is part of the name, not a separator
        assertInsertColumns("INSERT INTO t (`a.b`) VALUES (?)", "a.b");

        // Double-quoted identifiers are a valid alternate quoting form and unescape the same way
        assertInsertColumns("INSERT INTO t (\"directory\".\"id\") VALUES (?)", "directory.id");

        // Mixed backtick / double-quote components in one nested name
        assertInsertColumns("INSERT INTO t (`directory`.\"id\") VALUES (?)", "directory.id");

        // Escaped backtick inside a quoted column name collapses to a single backtick,
        // for both the doubled (``) and backslash-escaped (\`) forms
        assertInsertColumns("INSERT INTO t (`od``d`) VALUES (?)", "od`d");
        assertInsertColumns("INSERT INTO t (`od\\`d`) VALUES (?)", "od`d");
    }

    private void assertInsertColumns(String sql, String... expectedColumns) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertTrue(stmt.isInsert(), "Should be an INSERT: " + sql);
        String[] actualColumns = stmt.getInsertColumns();
        // The JavaCC backend does not extract INSERT column names, so null is allowed there. The
        // ANTLR4 backends must extract them, so a null is a regression and must fail the test
        // loudly instead of being silently skipped.
        if (javaCcBackend) {
            return;
        }
        Assert.assertNotNull(actualColumns, "ANTLR4 backend should extract INSERT column names for: " + sql);
        Assert.assertEquals(actualColumns, expectedColumns, "Insert column names mismatch for: " + sql);
    }

    @Test(dataProvider = "insertTargetFunctionDP")
    public void testInsertTargetTableFunctionIsReportedAsFunction(String sql, boolean expectedUseFunction,
                                                                 int expectedValuesGroups) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertTrue(stmt.isInsert(), "Should be an INSERT: " + sql);
        Assert.assertEquals(stmt.isUseFunction(), expectedUseFunction, "useFunction mismatch for: " + sql);
        Assert.assertEquals(stmt.getAssignValuesGroups(), expectedValuesGroups,
                "Values group count mismatch for: " + sql);
    }

    @DataProvider
    public static Object[][] insertTargetFunctionDP() {
        return new Object[][] {
                // An INSERT whose target is a table function has no plain table behind it
                {"INSERT INTO FUNCTION null('id UInt32') VALUES (?)", true, 1},
                {"INSERT INTO TABLE FUNCTION null('id UInt32') VALUES (?)", true, 1},
                {"INSERT INTO FUNCTION remoteSecure('h', 'db', 't', 'u', 'p') (id, name) VALUES (?, ?)", true, 1},
                {"INSERT INTO FUNCTION s3('url', 'key', 'secret', 'CSV') SELECT * FROM t", true, 0},
                {"insert into function null('id UInt32') values (?)", true, 1},
                {"INSERT INTO\n TABLE FUNCTION null('id UInt32')\n VALUES (?)", true, 1},
                {"INSERT INTO /* target */ FUNCTION null('id UInt32') VALUES (?)", true, 1},
                // Contrast: plain table targets, including a table literally named "function"
                {"INSERT INTO t VALUES (?)", false, 1},
                {"INSERT INTO TABLE t VALUES (?)", false, 1},
                {"INSERT INTO db.t VALUES (?)", false, 1},
                {"INSERT INTO function VALUES (?)", false, 1},
                {"INSERT INTO TABLE function VALUES (?)", false, 1},
                {"INSERT INTO function (id) VALUES (?)", false, 1},
                {"INSERT INTO shards VALUES (?)", false, 1},
                // Contrast: a function inside the values list is already reported as a function
                {"INSERT INTO t VALUES (now(), ?)", true, 1},
        };
    }

    @Test(dataProvider = "insertTargetTableNameDP")
    public void testInsertPlainTableTargetKeepsTableName(String sql, String expectedTable) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        Assert.assertEquals(stmt.getTable(), expectedTable, "Table name mismatch for: " + sql);
    }

    @DataProvider
    public static Object[][] insertTargetTableNameDP() {
        return new Object[][] {
                {"INSERT INTO t VALUES (?)", "t"},
                {"INSERT INTO TABLE t VALUES (?)", "t"},
                {"INSERT INTO db.t VALUES (?)", "db.t"},
                {"INSERT INTO function VALUES (?)", "function"},
                {"INSERT INTO TABLE function VALUES (?)", "function"},
                {"INSERT INTO shards VALUES (?)", "shards"},
                {"INSERT INTO shards (segments) VALUES (?)", "shards"},
        };
    }

    @Test(dataProvider = "testCreateStmtDP")
    public void testCreateStatement(String sql) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors());
    }

    @DataProvider
    public static Object[][] testCreateStmtDP() {
        return new Object[][] {
                {"CREATE USER 'user01' IDENTIFIED WITH no_password"},
                {"CREATE USER 'user01' IDENTIFIED WITH plaintext_password BY 'qwerty'"},
                {"CREATE USER 'user01' IDENTIFIED WITH sha256_password BY 'qwerty' or IDENTIFIED BY 'password'"},
                {"CREATE USER 'user01' IDENTIFIED WITH sha256_hash BY 'hash' SALT 'salt'"},
                {"CREATE USER 'user01' IDENTIFIED WITH sha256_hash BY 'hash'"},
                {"CREATE USER 'user01' IDENTIFIED WITH double_sha1_password BY 'qwerty'"},
                {"CREATE USER 'user01' IDENTIFIED WITH double_sha1_hash BY 'hash'"},
                {"CREATE USER 'user01' IDENTIFIED WITH bcrypt_password BY 'qwerty'"},
                {"CREATE USER 'user01' IDENTIFIED WITH bcrypt_hash BY 'hash'"},
                {"CREATE USER 'user01' IDENTIFIED WITH ldap SERVER 'server_name'"},
                {"CREATE USER 'user01' IDENTIFIED WITH kerberos"},
                {"CREATE USER 'user01' IDENTIFIED WITH kerberos REALM 'realm'"},
                {"CREATE USER 'user01' IDENTIFIED WITH ssl_certificate CN 'mysite.com:user'"},
                {"CREATE USER 'user01' IDENTIFIED WITH ssh_key BY KEY 'public_key' TYPE 'ssh-rsa', KEY 'another_public_key' TYPE 'ssh-ed25519'"},
                {"CREATE USER 'user01' IDENTIFIED WITH http SERVER 'http_server' SCHEME 'basic'"},
                {"CREATE USER 'user01' IDENTIFIED WITH http SERVER 'http_server'"},
                {"CREATE USER 'user01' IDENTIFIED BY 'qwerty'"},
        };
    }

    @Test(dataProvider = "testCTEStmtsDP")
    public void testCTEStatements(String sql, int args) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertEquals(stmt.getArgCount(), args, "Args mismatch");
        Assert.assertFalse(stmt.isHasErrors(), "Statement has errors");
        Assert.assertTrue(stmt.isHasResultSet(), "show have a result set");
    }

    @DataProvider
    public static Object[][] testCTEStmtsDP() {
        return new Object[][] {
                {"with 'a' as a select 1, a union with 'b' as a all select 2, a", 0},
                {"with 'a' as a select 1, a union all with 'b' as a select 2, a", 0},
                {"with ? as a, ? as b select a, b -- two CTEs of the first form", 2},
                {"with 'a' as a, 'b' as b select a, b -- two CTEs of the first form", 0},
                {"with a as (select ?), b as (select 2) select * from a, b; -- two CTEs of the second form", 1},
                {"(with a as (select ?) select * from a)", 1},
                {"with a as (select ?) select * from a", 1},
                {"with a as (select 1) select * from a", 0},
                {"(select 1)", 0},
                {"(with ? as a select a)", 1},
                {"(with 'a' as a select a)", 0},
                {"with ? as a select a", 1},
                {"with 'a' as a select a", 0},
                {"select * from ( with x as ( select 9 ) select * from x );", 0},
                {"WITH toDateTime(?) AS target_time SELECT * FROM table", 1},
                {"WITH toDateTime('2025-08-20 12:34:56') AS target_time SELECT * FROM table", 0},
                {"WITH toDate('2025-08-20') as DATE_END, events AS ( SELECT 1 ) SELECT * FROM events", 0},
                {"WITH toDate(?) as DATE_END, events AS ( SELECT 1 ) SELECT * FROM events", 1},
                {"WITH ? as a, ? as b, body as ( select ? ) select a, b, body.* from body", 3},
                {"WITH 'a_value' as a, 'b_value' as b, body as ( select 'html' ) select a, b, body.* from body", 0},
                {"WITH 'a_value' as a, 'b_value' as b, body as ( with 'data' as d select d, 'html' ) select a, b, body.* from body", 0},
                {"with date select date, 1 from (select now() date)", 0 },
                {COMPLEX_CTE, 4},
                {"WITH 'date' as const1, 'time' as const2, Tmp1 as (SELECT 1), Tmp2 as (SELECT * FROM Tmp1) SELECT * FROM Tmp2 ", 0},
                {"WITH query1 AS ( WITH 'a' as date1 SELECT * FROM tracking.event WHERE project='a' AND time>=starting_time AND time<ending_time GROUP BY date, user_id ) SELECT * FROM query1", 0},
                {"WITH a AS (SELECT ?), (SELECT 2) AS b SELECT b, *, c FROM a", 1},
                {"WITH a AS (SELECT ?), (SELECT 2) AS b, c as (SELECT ?) SELECT *, b FROM a, c", 2},
                {"WITH (SELECT 2) AS b, a as (select ?), (select 3) AS c SELECT *, b, c FROM a", 1},
                {"WITH a AS (SELECT 2), (WITH 'a' as b1 SELECT 3, b1) AS b SELECT b, * FROM a", 0},
                {"WITH a AS (SELECT ?), (WITH ? as b1 SELECT 3, b1) AS b SELECT b, * FROM a", 2},
                {"WITH a AS (SELECT 2), (WITH 'a' as b1 SELECT 3, b1) AS b, c AS (SELECT 4) SELECT b, * FROM a, c", 0},

        };
    }

    @Test(dataProvider = "testCommentsAndHeredocsDP")
    public void testCommentsAndHeredocs(String sql, int args) {
        // The ANTLR4_PARAMS_PARSER backend collects placeholders from the grammar, whose lexer has no
        // token for '//' comments and heredocs, so it is not covered by this scan. The other backends
        // must agree with the server on which '?' is a placeholder.
        if (grammarParamsBackend) {
            return;
        }
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertEquals(stmt.getArgCount(), args, "Args mismatch for: " + sql);
    }

    @DataProvider
    public static Object[][] testCommentsAndHeredocsDP() {
        return new Object[][] {
                // '//' line comments
                {"SELECT 1 // ?", 0},
                {"SELECT 1 //", 0},
                {"SELECT ? // ?\n, ?", 2},
                {"SELECT 1 // ? -- ? /* ? */ $$?$$\n, ?", 1},
                // an empty line comment ends at its own newline, so later placeholders are still counted
                {"SELECT ? //\n, ?", 2},
                {"SELECT ? //\n// ?\n, ?", 2},
                {"SELECT ? //\n?", 2},
                {"SELECT ? --\n, ?", 2},
                {"SELECT ? -- ?\n--\n, ?", 2},
                {"SELECT ? #\n, ?", 2},
                {"SELECT ? #!\n, ?", 2},
                {"SELECT ? //\n--\n#\n, ?", 2},
                {"//\nSELECT ?", 1},
                // a comment that is never terminated still ends the scan
                {"SELECT ? //\n", 1},
                {"SELECT ? --", 1},
                // a comment marker inside a string, a heredoc or a block comment does not start a comment
                {"SELECT '--\n' AS v, ?", 1},
                {"SELECT $$//\n$$ AS v, ?", 1},
                {"SELECT ? /* --\n */, ?", 2},
                // heredocs (dollar quoted strings)
                {"SELECT $$?$$ AS v", 0},
                {"SELECT $tag$ ? $tag$ AS v", 0},
                {"SELECT $1$ ? $1$ AS v", 0},
                {"SELECT $$$$ AS v, ?", 1},
                {"SELECT $$a$b$$ AS v, ?", 1},
                {"SELECT $t$ ?\n -- ?\n // ?\n /* ? */ $t$ AS v, ?", 1},
                {"SELECT $$?$$, ?, $$?$$", 1},
                {"SELECT $$it's ?$$ AS v, ?", 1},
                {"SELECT $$ /* ? $$ AS v, ?", 1},
                // '//' and heredoc markers that are not comments or heredocs
                {"SELECT '// ?' AS v, ?", 1},
                {"SELECT '$$?$$' AS v, ?", 1},
                {"SELECT -- '// ?'\n?", 1},
                {"SELECT /* $$?$$ */ ?", 1},
                {"SELECT 4 / 2 AS v, ?", 1},
                {"SELECT ? AS a$b, ? AS c$d, 3", 2},
                {"SELECT ? AS a$x$, ? AS b$x$", 2},
                {"SELECT 1 AS a$x$, ?", 1},
                // a dollar sign is an identifier character too, so a pair of them inside a name does not
                // open a heredoc, even when the same character sequence occurs again later
                {"SELECT ? AS a$$b$, ? AS x$$b$", 2},
                {"SELECT a$$b$, ?, x$$b$ FROM t", 1},
                {"SELECT ? AS a$$b$$c, ? AS x$$b$$c", 2},
                {"SELECT ? AS a$$b$", 1},
                // an identifier ending with a dollar sign does not swallow the heredoc that follows it
                {"SELECT 1 AS a$$b$, $$?$$ AS v, ?", 1},
                {"SELECT 1 AS a$$b$,$$?$$ AS v, ?", 1},
                {"SELECT $$ ? AS v, ?", 2},
                // already supported comment styles keep working
                {"SELECT 1 -- ?", 0},
                {"SELECT 1 # ?", 0},
                {"SELECT 1 #! ?", 0},
                {"SELECT /* ? /* ? */ ? */ ?", 1},
        };
    }

    @Test(dataProvider = "testDoubleSlashLineCommentDp")
    public void testDoubleSlashLineComments(String sql, int args, boolean insert, boolean hasResultSet) {
        ParsedPreparedStatement prepared = parser.parsePreparedStatement(sql);
        Assert.assertFalse(prepared.isHasErrors(), "Statement has errors: " + sql);
        Assert.assertEquals(prepared.isInsert(), insert, "Insert type does not match for: " + sql);
        assertEquals(prepared.isHasResultSet(), hasResultSet, "Result set expectation does not match for: " + sql);
        // Only ANTLR4_PARAMS_PARSER derives placeholders from the grammar. The other two backends
        // use the standalone raw-SQL scan, whose `//` handling is fixed separately.
        if (grammarParamsBackend) {
            assertEquals(prepared.getArgCount(), args, "Args do not match for: " + sql);
        }

        ParsedStatement stmt = parser.parsedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Statement has errors: " + sql);
        assertEquals(stmt.isHasResultSet(), hasResultSet, "Result set expectation does not match for: " + sql);
    }

    @DataProvider
    public Object[][] testDoubleSlashLineCommentDp() {
        return new Object[][]{
                {"// INSERT ? TESTING \n SELECT ? AS num", 1, false, true},
                {"//INSERT ? TESTING \n SELECT ? AS num", 1, false, true},
                {"SELECT 1 // INSERT ? TESTING\n, ? AS num", 1, false, true},
                {" SELECT ?    // INSERT ? TESTING", 1, false, true},
                {"SELECT 1 // INSERT ? TESTING\r\n, ? AS num", 1, false, true},
                {"SELECT 1 //* not a block comment ? */\n, ? AS num", 1, false, true},
                {" SELECT '//?0.1' as f, ? as a\n // this is debug \n FROM table", 1, false, true},
                {"// line comment ?\nINSERT INTO `test_stmt_split2` (v1, v2) VALUES (?, ?)", 2, true, false},
                {"INSERT INTO `test_stmt_split2` (v1, v2) VALUES (1 // inline comment ?\n, ?)", 1, true, false},
        };
    }

    @Test(dataProvider = "testMiscStmtDp")
    public void testMiscStatements(String sql, int args) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertEquals(stmt.getArgCount(), args);
        Assert.assertFalse(stmt.isHasErrors(), "Statement has errors");
    }

    @DataProvider
    public Object[][] testMiscStmtDp() {
        return new Object[][]{
                {"SELECT x, a FROM (SELECT arrayJoin(['Hello', 'Goodbye']) AS x, [1, 2, 3] AS arr) ARRAY JOIN arr AS a", 0},
                {"SELECT quantilesTiming(0.1, 0.5, 0.9)(dummy) FROM remote('127.0.0.{2,3}', 'system', 'one') GROUP BY 1 WITH TOTALS", 0}, // FROM remote issue
                {"SELECT StartDate, sumMerge(Visits) AS Visits, uniqMerge(Users)  AS Users FROM basic_00040 GROUP BY StartDate ORDER BY StartDate", 0}, // keywords
                {"SELECT uniq(URL) FROM test.hits WHERE TraficSourceID IN (7)", 0}, // keywords URL
                {"SELECT INTERVAL '1 day'", 0},
                {"SELECT INTERVAL 1 day", 0},
                {"SET extremes = 1", 0},
                {"CREATE TABLE check_query_log (N UInt32,S String) Engine = Log", 0},
                {"CREATE TABLE log (x UInt8) ENGINE = StripeLog", 0},
                {"CREATE TABLE check_query_log (N UInt32,S String) Engine = MergeTree", 0},
                {"CREATE TABLE check_query_log (N UInt32,S String) Engine = ReplacingMergeTree", 0},
                {"select abs(log(e()) - 1) < 1e-8", 0},
                {"--\nselect count(*) from numbers(10) where number = ?", 1},
                {"select count(*) from (\n--\nselect 1 as a) x where x.a = ?", 1},
                {"select count(*) from ( select * EXCEPT (b), b as c from ( select 1 as a, 2 as b ) ) x where x.a = ?", 1},
                {"SELECT SearchEngineID, ClientIP, count() AS c, sum(Refresh), avg(ResolutionWidth) " +
                        " FROM test.hits_s3 WHERE SearchPhrase != '' GROUP BY SearchEngineID, ClientIP " +
                        "   ORDER BY c DESC LIMIT 10", 0},
                {"SELECT (id % 10) AS key, count() FROM 03279_test_database.test_table_1 GROUP BY key ORDER BY key", 0},
                {"SELECT ?", 1},
                {"(SELECT ?)", 1},
                {"SELECT * FROM table key WHERE ts = ?", 1},
                {"SELECT * FROM table source WHERE ts = ?", 1},
                {"SELECT * FROM table after WHERE ts = ?", 1},
                {"SELECT * FROM table before WHERE ts = ?", 1},
                {"SELECT * FROM table case WHERE ts = ?", 1},
                {"SELECT * FROM table cluster WHERE ts = ?", 1},
                {"SELECT * FROM table current WHERE ts = ?", 1},
                {"SELECT * FROM table index WHERE ts = ?", 1},
                {"SELECT * FROM table tables WHERE ts = ?", 1},
                {"SELECT * FROM table test WHERE ts = ?", 1},
                {"SELECT * FROM table view WHERE ts = ?", 1},
                {"SELECT * FROM table primary WHERE ts = ?", 1},
                {"insert into events (s) values ('a')", 0},
                {"insert into `events` (s) values ('a')", 0},
                {"SELECT COUNT(*) > 0 FROM system.databases WHERE name = ?", 1},
                {"SELECT count(*) > 0 FROM system.databases WHERE c1 = ?", 1},
                {"SELECT COUNT() FROM system.databases WHERE name = ?", 1},
                {"alter table user delete where reg_time = ?", 1},
                {"SELECT * FROM a,b WHERE id > ?", 1},
                {"select ip from myusers where tenant=?", 1},
                {"SELECT myColumn FROM myTable WHERE myColumn in (?, ?, ?)", 3},
                {"DROP USER IF EXISTS default_impersonation_user", 0},
                {"DROP ROLE IF EXISTS `vkonfwxapllzkkgkqdvt`", 0},
                {"CREATE ROLE `kjxrsscptauligukwgmf` ON CLUSTER '{cluster}'", 0},
                {"GRANT SELECT ON `test_data`.`venues` TO `vkonfwxapllzkkgkqdvt`", 0},
                {"GRANT `uqkczgnpmpuktxhwvqqd` TO `default_impersonation_user`", 0},
                {"SET ROLE NONE", 0},
                {"CREATE ROLE IF NOT EXISTS row_a ON CLUSTER '{cluster}'", 0},
                {"CREATE ROW POLICY role_policy_BTABPUVDDLXZPYBCJGGZ ON `test_data`.`products` AS RESTRICTIVE FOR SELECT USING (`id` = 1) TO `annhpwyelooonsmqjldo`", 0},
                {"CREATE ROW POLICY role_policy_BTABPUVDDLXZPYBCJGGZ ON `products` AS RESTRICTIVE FOR SELECT USING (`id` = 1) TO `annhpwyelooonsmqjldo`", 0},
                {"GRANT ON CLUSTER '{cluster}' row_a, row_b, row_c TO metabase_impersonation_test_user", 0},
                {"GRANT ON CLUSTER '{cluster}' SELECT ON metabase_impersonation_test.test_1751397165968 TO metabase_impersonation_test_user", 0},
                {"CREATE ROW POLICY OR REPLACE policy_row_a ON CLUSTER '{cluster}' ON metabase_impersonation_test.test_1751397165968 FOR SELECT USING s = 'a' TO row_a", 0},
                {"CREATE ROW POLICY OR REPLACE policy_row_b ON CLUSTER '{cluster}' ON metabase_impersonation_test.test_1751397165968 FOR SELECT USING s = 'b' TO row_b", 0},
                {"CREATE ROW POLICY OR REPLACE policy_row_c ON CLUSTER '{cluster}' ON metabase_impersonation_test.test_1751397165968 FOR SELECT USING s = 'c' TO row_c", 0},
                {"GRANT SELECT ON `metabase_test_role_db`.`*` TO `metabase_test_role`,`metabase-test-role`", 0},
                {"GRANT SELECT ON `metabase_test_role_db`.* TO `metabase_test_role`,`metabase-test-role`", 0},
                {"GRANT `metabase_test_role`, `metabase-test-role` TO `metabase_test_user`", 0},
                {"GRANT ON CLUSTER '{cluster}' SELECT ON `metabase_test_role_db`.* TO `metabase_test_role`, `metabase-test-role`", 0},
                {"GRANT ON CLUSTER '{cluster}' `metabase_test_role`, `metabase-test-role` TO `metabase_test_user`", 0},
                {"SELECT * FROM `test_data`.`categories` WHERE id = 1::String or id = ?", 1},
                {"SELECT * FROM `test_data`.`categories` WHERE id = cast(1 as String) or id = ?", 1},
                {"select * from test_data.categories WHERE test_data.categories.name = ? limit 4", 1},
                {INSERT_INLINE_DATA, 0},
                {"select sum(value) from `uuid_filter_db`.`uuid_filter_table` WHERE `uuid_filter_db`.`uuid_filter_table`.`uuid` IN (CAST('36f7f85c-d7f4-49e2-af05-f45d5f6636ad' AS UUID))", 0},
                {"SELECT DISTINCT ON (column) FROM table WHERE column > ?", 1},
                {"SELECT * FROM test_table \nUNION\n DISTINCT SELECT * FROM test_table", 0},
                {"SELECT * FROM test_table \nUNION\n ALL SELECT * FROM test_table", 0},
                {"SELECT * FROM test_table1 \nUNION\n SELECT * FROM test_table2 WHERE test_table2.column1 = ?", 1},
                {COMPLEX_CTE, 4},
                {SIMPLE_CTE, 0},
                {CTE_CONSTANT_AS_VARIABLE, 1},
                {"select toYear(dt) year from test WHERE val=?", 1},
                {"select 1 year, 2 hour, 3 minute, 4 second", 0},
                {"select toYear(dt) AS year from test WHERE val=?", 1},
                {"select toYear(dt) AS yearx from test WHERE val=?", 1},
                {"SELECT v FROM t WHERE f in (?)", 1},
                {"SELECT v FROM t WHERE a > 10 AND event NOT IN (?)", 1},
                {"SELECT v FROM t WHERE f in (1, 2, 3)", 0},
                {"with ? as val1, numz as (select val1, number from system.numbers limit 10) select * from numz", 1},
                {"WITH 'hello' REGEXP 'h' AS result SELECT 1", 0},
                {"WITH (select 1) as a, z AS (select 2) SELECT 1", 0},
                {"SELECT result FROM test_view(myParam = ?)", 1},
                {"WITH toDate('2025-08-20') as DATE_END, events AS ( SELECT 1 ) SELECT * FROM events", 0},
                {"select 1 table where 1 = ?", 1},
                {"insert into t (i, t) values (1, timestamp '2010-01-01 00:00:00')", 0},
                {"insert into t (i, t) values (1, date '2010-01-01')", 0},
                {"SELECT timestamp '2010-01-01 00:00:00' as ts, date '2010-01-01' as d", 0},
                {INSERT_WITH_COMMENTS, 4},
                {"    /* INSERT TESTING ?? */\n SELECT ? AS num", 1},
                {"/* SELECT ? TESTING */\n INSERT INTO test_table VALUES (?)", 1},
                {"/* INSERT ? T??ESTING */\n\n\n UPDATE test_table SET num = ?", 1},
                {"-- INSERT ? TESTING */\n SELECT ? AS num", 1},
                {"     -- SELECT ? TESTING \n -- SELECT AGAIN ?\n INSERT INTO test_table VALUES (?)", 1},
                {" SELECT ?    -- INSERT ? TESTING", 1},
                {"#! INSERT ? TESTING \n SELECT ? AS num", 1},
                {"#!INSERT ? TESTING \n SELECT ? AS num", 1},
                {"# INSERT ? TESTING \n SELECT ? AS num", 1},
                {"#INSERT ? TESTING \n SELECT ? AS num", 1},
                {"SELECT 10 / 2 AS d, ? AS num", 1},
                {" SELECT '//?0.1' as f, ? as a FROM table", 1},
                {"SELECT `a//b?` FROM table WHERE c = ?", 1},
                {"\nINSERT INTO TESTING \n SELECT ? AS num", 1},
                {"         \n          INSERT INTO TESTING \n SELECT ? AS num", 1},
                {" SELECT '##?0.1' as f, ? as a\n #this is debug \n FROM table", 1},
                {"WITH '#!?0.1' as f, ? as a\n #this is debug \n SELECT * FROM a", 1},
                {SELECT_WITH_WHERE_CLAUSE_FUNC_WITH_PARAMS, 2},
                {"SELECT arrayFilter(x -> x > 0, [0, 1, 2, -3])", 0},
                {"SELECT [0, 1, 2, -3] arr, arrayFilter(x -> x > 0, arr)", 0},
                {"SELECT arrayFill(x, y, z -> x > y AND x < z, [5, 3, 6, 2], [4, 7, 1, 3], [10, 2, 8, 5]) AS res", 0},
                {"SELECT arrayFilter(x -> x LIKE '%World%', ['Hello', 'abc World']) AS res", 0},
                {"SELECT arrayFilter(x -> not (x is null), ['Hello', 'abc World']) AS res", 0},
                {"SELECT arrayDistinct(arrayFilter(x -> not (x is null), " +
                        "              arrayConcat(t.s.arr1, t.s.arr2)" +
                        "              )" +
                        ")", 0},
                {"select count(*) filter (where 1 = 1)", 0},
                {"select countIf(*, 1 = ?)", 1},
                {"select count(*) filter (where 1 = ?)", 1},
                {WHEN_HAS_ARRAY, 0},
                {EXTEND_JOIN_ALIAS_SYNTAX, 0},
                {"SELECT * FROM t WHERE hasToken(message, 'DDLWorker')", 0},
                {"SELECT * FROM t WHERE hasAllTokens(message, ['peak', 'memory'])", 0},
                {"SELECT * FROM t WHERE hasAnyTokens(message, tokens('01442_merge_detach_attach'))", 0},
                {"SELECT 1 AS shards, 2 AS segments", 0},
                {"SELECT shards, segments FROM t WHERE shards = ?", 1},
                {"SELECT * FROM (SELECT * FROM t shards) WHERE x = ?", 1},
                {"CREATE TABLE shards (segments UInt8) ENGINE = MergeTree ORDER BY segments", 0},
                {"GRANT MOVE PARTITION BETWEEN SHARDS ON *.* TO u", 0},
        };
    }

    private static final String SELECT_WITH_WHERE_CLAUSE_FUNC_WITH_PARAMS = "SELECT `source`.`id` AS `id`, \n" +
            "                      `source`.`val` AS `val` FROM\n" +
            "               (with base as (\n select 1 id, 'abc' val\n) \nselect * from base)\n" +
            "               AS `source`\n" +
            "               WHERE `positionCaseInsensitiveUTF8`(`source`.`val`, ?) > ? LIMIT 2000";

    private static final String INSERT_WITH_COMMENTS = "-- line comment1 ?\n"
            + "# line comment2 ?\n"
            + "#! line comment3 ?\n"
            + "/* block comment ? \n */"
            + "INSERT INTO `with_complex_id`(`v?``1`, \"v?\"\"2\",`v?\\`3`, \"v?\\\"4\") VALUES (?, ?, ?, ?);";

    private static final String INSERT_INLINE_DATA =
            "INSERT INTO `interval_15_XUTLZWBLKMNZZPRZSKRF`.`checkins` (`timestamp`, `id`) " +
                    "VALUES ((`now64`(9) + INTERVAL -225 second), 1)";

    private static final String COMPLEX_CTE = "WITH ? AS starting_time, ? AS ending_time, 0 AS session_timeout, '{start}' AS starting_event, '{end}' AS ending_event, SessionData AS (\n" +
            "    WITH\n" +
            "        date,\n" +
            "        arraySort(\n" +
            "            groupArray(\n" +
            "              (\n" +
            "                  tracking.event.time,\n" +
            "                  tracking.event.event\n" +
            "              )\n" +
            "            )\n" +
            "        ) AS _sorted_events,\n" +
            "        arrayEnumerate(_sorted_events) AS _event_serial,\n" +
            "        arrayDifference(_sorted_events.1) AS _event_time_diff,\n" +
            "        \n" +
            "        arrayFilter(\n" +
            "            (x, y, z) -> y > session_timeout OR z.2 = starting_event,\n" +
            "            _event_serial,\n" +
            "            _event_time_diff,\n" +
            "            _sorted_events\n" +
            "        ) AS _gap_index_1,\n" +
            "\n" +
            "        arrayFilter(\n" +
            "            (x, y) -> y.2 = ending_event,\n" +
            "            _event_serial,\n" +
            "            _sorted_events\n" +
            "        ) AS _gap_index_2_,\n" +
            "        arrayMap(\n" +
            "            x -> x + 1,\n" +
            "            _gap_index_2_\n" +
            "        ) AS _gap_index_2,\n" +
            "\n" +
            "        arrayMap(x -> if (has(_gap_index_1,x) OR has(_gap_index_2,x), 1, 0), _event_serial) AS _session_splitter,\n" +
            "        arraySplit((x, y) -> y, _sorted_events, _session_splitter) AS _session_chain\n" +
            "    SELECT\n" +
            "        date,\n" +
            "        user_id AS user_id,\n" +
            "        arrayJoin(_session_chain) AS event_chain,\n" +
            "        \n" +
            "        arrayCompact(x -> x.2, event_chain) AS event_chain_dedup\n" +
            "    FROM tracking.event\n" +
            "    WHERE\n" +
            "        project=? AND time>=starting_time AND time<ending_time\n" +
            "        AND event NOT IN (?)\n" +
            "    GROUP BY\n" +
            "        date,\n" +
            "        user_id\n" +
            "),\n" +
            "SessionOverallInfo AS (\n" +
            "    SELECT\n" +
            "        date,\n" +
            "        COUNT(*) AS number_of_sessions\n" +
            "    FROM SessionData\n" +
            "    GROUP BY date\n" +
            ")\n" +
            "SELECT\n" +
            "    SessionOverallInfo.date, SessionOverallInfo.number_of_sessions AS number_of_total_sessions\n" +
            "FROM\n" +
            "    SessionOverallInfo\n" +
            "ORDER BY\n" +
            "    SessionOverallInfo.date";

    private static final String SIMPLE_CTE = "WITH cte_numbers AS\n" +
            "(\n" +
            "    SELECT\n" +
            "        num\n" +
            "    FROM generateRandom('num UInt64', NULL)\n" +
            "    LIMIT 1000000\n" +
            ")\n" +
            "SELECT\n" +
            "    count()\n" +
            "FROM cte_numbers\n" +
            "WHERE num IN (SELECT num FROM cte_numbers)";

    private static final String CTE_CONSTANT_AS_VARIABLE = "WITH '2019-08-01 15:23:00' AS ts_upper_bound\n" +
            "SELECT *\n" +
            "FROM hits\n" +
            "WHERE\n" +
            "    EventDate = toDate(?) AND\n" +
            "    EventTime <= ts_upper_bound;";

    private static final String WHEN_HAS_ARRAY = "SELECT\n" +
            "    field1,\n" +
            "    CASE\n" +
            "        WHEN position(field1, 'a') > 0 THEN 'Action1'\n" +
            "        WHEN position(field1, 'b') > 0 THEN 'Action2'\n" +
            "        WHEN\n" +
            "             splitByChar('_', field1)[3] IN ('type1', 'type2')\n" +
            "             AND match(\n" +
            "                 splitByChar('_', field1)[4],\n" +
            "                 '(SUBTYPE1|SUBTYPE2|SUBTYPE3)'\n" +
            "             )\n" +
            "            THEN 'Action3'\n" +
            "        ELSE null\n" +
            "    END AS action_to_do\n" +
            "FROM db.table1";

    private static final String EXTEND_JOIN_ALIAS_SYNTAX = "SELECT *\n" +
            "FROM (SELECT 1) AS t(a)\n" +
            "JOIN (SELECT 1) AS u(b)\n" +
            "ON a = b";

    @Test(dataProvider = "testStatementWithoutResultSetDP")
    public void testStatementsForResultSet(String sql, int args, boolean hasResultSet) {
        System.out.println("sql: " + sql);
        {
            ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
            Assert.assertEquals(stmt.getArgCount(), args);
            assertEquals(stmt.isHasResultSet(), hasResultSet, "Statement result set expectation does not match");
            Assert.assertFalse(stmt.isHasErrors(), "Statement has errors");
        }

        {
            ParsedStatement stmt = parser.parsedStatement(sql);
            assertEquals(stmt.isHasResultSet(), hasResultSet, "Statement result set expectation does not match");
            Assert.assertFalse(stmt.isHasErrors(), "Statement has errors");
        }
    }

    @DataProvider
    public static Object[][] testStatementWithoutResultSetDP() {
        return  new Object[][]{
                /* has result set */
                {"SELECT * FROM test_table", 0, true},
                {"SELECT 1 table WHERE 1 = ?", 1, true},
                {"SELECT * FROM transaction", 0, true},
                {"SHOW CREATE TABLE `db`.`test_table`", 0, true},
                {"SHOW CREATE TEMPORARY TABLE `db1`.`tmp_table`", 0, true},
                {"SHOW CREATE DICTIONARY dict1", 0, true},
                {"SHOW CREATE VIEW view1", 0, true},
                {"SHOW CREATE DATABASE db1", 0, true},
                {"SHOW CREATE TABLE table1 INTO OUTFILE 'table1.sql'", 0, true},
                {"SHOW TABLES ", 0, true},
                {"SHOW TABLES FROM system LIKE '%user%'", 0, true},
                {"SHOW COLUMNS FROM `orders` LIKE 'delivery_%'", 0, true},
                {"SHOW DICTIONARIES FROM db LIKE '%reg%' LIMIT 2", 0, true},
                {"SHOW INDEX FROM `tbl`", 0, true},
                {"SHOW PROCESSLIST", 0, true},
                {"SHOW GRANTS FOR `user01`", 0, true},
                {"SHOW GRANTS FOR `user01` FINAL", 0, true},
                {"SHOW GRANTS FOR `user01` WITH IMPLICIT FINAL", 0, true},
                {"SHOW CREATE USER `user01`", 0, true},
                {"SHOW CREATE USER CURRENT_USER", 0, true},
                {"SHOW CREATE ROLE `role_01`", 0, true},
                {"SHOW CREATE POLICY policy_1 ON `tableA`, `db1`.`tableB`", 0, true},
                {"SHOW CREATE ROW POLICY policy_1 ON `tableA`, `db1`.`tableB`", 0, true},
                {"SHOW CREATE QUOTA CURRENT", 0, true},
                {"SHOW CREATE QUOTA `q1`", 0, true},
                {"SHOW CREATE PROFILE `p1`", 0, true},
                {"SHOW CREATE SETTINGS PROFILE `p3`", 0, true},
                {"SHOW USERS", 0, true},
                {"SHOW CURRENT ROLES", 0, true},
                {"SHOW ENABLED ROLES", 0, true},
                {"SHOW SETTINGS PROFILES", 0, true},
                {"SHOW PROFILES", 0, true},
                {"SHOW POLICIES ON `db`.`table`", 0, true},
                {"SHOW ROW POLICIES ON table1", 0, true},
                {"SHOW QUOTAS", 0, true},
                {"SHOW CURRENT QUOTA", 0, true},
                {"SHOW QUOTA", 0, true},
                {"SHOW ACCESS", 0, true},
                {"SHOW CLUSTER `default`", 0, true},
                {"SHOW CLUSTERS LIKE 'test%' LIMIT 1", 0, true},
                {"SHOW SETTINGS LIKE 'send_timeout'", 0, true},
                {"SHOW SETTINGS ILIKE '%CONNECT_timeout%'", 0, true},
                {"SHOW CHANGED SETTINGS ILIKE '%MEMORY%'", 0, true},
                {"SHOW SETTING `min_insert_block_size_rows`", 0, true},
                {"SHOW FILESYSTEM CACHES", 0, true},
                {"SHOW ENGINES", 0, true},
                {"SHOW FUNCTIONS", 0, true},
                {"SHOW FUNCTIONS LIKE '%max%'", 0, true},
                {"SHOW MERGES", 0, true},
                {"SHOW MERGES LIKE 'your_t%' LIMIT 1", 0, true},
                {"EXPLAIN SELECT sum(number) FROM numbers(10) GROUP BY number", 0, true},
                {"EXPLAIN SELECT 1", 0, true},
                {"EXPLAIN SELECT sum(number) FROM numbers(10) UNION ALL SELECT sum(number) FROM numbers(10) ORDER BY sum(number) ASC FORMAT TSV", 0, true},
                {"DESCRIBE TABLE table", 0, true},
                {"DESCRIBE TABLE (select 1::Uint32)", 0, true},
                {"DESCRIBE (select 1::Uint32)", 0, true},
                {"DESCRIBE (select column.sub_column.field FROM some table)", 0, true},
                {"DESC TABLE table1", 0, true},
                {"EXISTS TABLE `db`.`table01`", 0, true},
                {"CHECK GRANT SELECT(col2) ON table_2", 0, true},
                {"CHECK TABLE test_table", 0, true},
                {"CHECK TABLE t0 PARTITION ID '201003' FORMAT PrettyCompactMonoBlock SETTINGS check_query_single_value_result = 0", 0, true},
                {"select toJSONString(data.^header_index) from database.analyzed limit 1;", 0, true},
                {"select toJSONString(data.^header_index), ? as text from database.analyzed limit 1;", 1, true},

                /* no result set */
                {"INSERT INTO test_table VALUES (1, ?)", 1, false},
                {"CREATE DATABASE `test_db`", 0, false},
                {"CREATE DATABASE `test_db` COMMENT 'for tests'", 0, false},
                {"CREATE DATABASE IF NOT EXISTS `test_db`", 0, false},
                {"CREATE DATABASE IF NOT EXISTS `test_db` ON CLUSTER `cluster`", 0, false},
                {"CREATE DATABASE IF NOT EXISTS `test_db` ON CLUSTER `cluster` ENGINE = Replicated('clickhouse1:9000', 'test_db')", 0, false},
                {"CREATE TABLE `test_table` (id UInt64)", 0, false},
                {"CREATE TABLE IF NOT EXISTS `test_table` (id UInt64)", 0, false},
                {"CREATE TABLE `test_table` (id UInt64) ENGINE = MergeTree ORDER BY (id)", 0, false},
                {"CREATE TABLE `test_table` (id UInt64) ENGINE = Memory", 0, false},
                {"CREATE TABLE `test_table` (id UInt64 NOT NULL ) ENGINE = MergeTree ORDER BY id", 0, false},
                {"CREATE TABLE `test_table` (id UInt64 NULL ) ENGINE = MergeTree() ORDER BY id", 0, false},
                {"CREATE TABLE `test_table` (id UInt64) ENGINE = MergeTree() ORDER BY id ON CLUSTER `cluster`", 0, false},
                {"CREATE TABLE `test_table` (id UInt64) ENGINE = MergeTree() ORDER BY id ON CLUSTER `cluster` ENGINE = Replicated('clickhouse1:9000', 'test_db')", 0, false},
                {"CREATE TABLE `test_table` (id UInt64) ENGINE = MergeTree() ORDER BY id ON CLUSTER `cluster` ENGINE = Replicated('clickhouse1:9000', 'test_db') COMMENT 'for tests'", 0, false},
                {"CREATE TABLE myusers ( id UInt64, ip String, url String, tenant String) ENGINE = MergeTree() PRIMARY KEY (id)", 0, false},
                {"CREATE VIEW `test_db`.`source_table` source AS ( SELECT * FROM source_a UNION SELECT * FROM source_b)", 0, false},
                {"CREATE OR REPLACE VIEW `test_db`.`source_table` source AS ( SELECT * FROM source_a UNION SELECT * FROM source_b)", 0, false},
                {"CREATE OR REPLACE VIEW `test_db`.`source_table` source ON CLUSTER `cluster` AS ( SELECT * FROM source_a UNION SELECT * FROM source_b)", 0, false},
                {"CREATE VIEW `test_db`.`source_table` source AS ( SELECT * FROM source_a UNION SELECT * FROM source_b) ENGINE = MaterializedView", 0, false},
                {"CREATE VIEW `test_db`.`source_table` source AS ( SELECT * FROM source_a UNION SELECT * FROM source_b) ENGINE = MaterializedView()", 0, false},
                {"CREATE VIEW `test_db`.`source_table` source AS ( SELECT * FROM source_a UNION SELECT * FROM source_b) ENGINE = MaterializedView() COMMENT 'for tests'", 0, false},
                {"CREATE DICTIONARY `test_db`.dict1 (k1 UInt64 EXPRESSION(k1 + 1), k2 String DEFAULT 'default', a1 Array(UInt64) DEFAULT []) PRIMARY KEY k1 SOURCE(CLICKHOUSE(db='test_db', table='dict1')) LAYOUT(FLAT()) LIFETIME(MIN 1000 MAX 2000)", 0, false},
                {"CREATE DICTIONARY `test_db`.dict1 (k1 UInt64 (k1 + 1), k2 String DEFAULT 'default', a1 Array(UInt64) DEFAULT []) PRIMARY KEY k1 SOURCE(CLICKHOUSE(db='test_db', table='dict1')) LAYOUT(FLAT()) LIFETIME(MIN 1000 MAX 2000) SETTINGS(cache_size = 1000) COMMENT 'for tests'", 0, false},
                {"CREATE OR REPLACE DICTIONARY IF NOT EXISTS `test_db`.dict1 (k1 UInt64 (k1 + 1), k2 String DEFAULT 'default', a1 Array(UInt64) DEFAULT []) PRIMARY KEY k1 SOURCE(CLICKHOUSE(db='test_db', table='dict1')) LAYOUT(FLAT()) LIFETIME(MIN 1000 MAX 2000) SETTINGS(cache_size = 1000, v='123') COMMENT 'for tests'", 0, false},
                {"CREATE FUNCTION test_func AS () -> 10", 0, false},
                {"CREATE FUNCTION test_func AS (x) -> 10 * x", 0, false},
                {"CREATE FUNCTION test_func AS (x, y) -> y * x", 0, false},
                {"CREATE FUNCTION test_func ON CLUSTER `cluster` AS (x, y) -> y * x", 0, false},
                {"CREATE USER IF NOT EXISTS `user`", 0, false},
                {"CREATE USER IF NOT EXISTS `user` ON CLUSTER `cluster`", 0, false},
                {"CREATE ROLE IF NOT EXISTS `role1` ON CLUSTER 'cluster'", 0, false},
                {"CREATE ROW POLICY pol1 ON mydb.table1 USING b=1 TO mira, peter", 0, false},
                {"CREATE ROW POLICY pol2 ON mydb.table1 USING c=2 TO peter, antonio", 0, false},
                {"CREATE ROW POLICY pol2 ON mydb.table1 USING c=2 AS RESTRICTIVE TO peter, antonio", 0, false},
                {"CREATE QUOTA qA FOR INTERVAL 15 month MAX queries = 123 TO role1, role2", 0, false},
                {"CREATE QUOTA qA FOR INTERVAL 15 month MAX queries = 123 TO ALL EXCEPT role3", 0, false},
                {"CREATE QUOTA qA FOR INTERVAL 15 month MAX queries = 123 TO CURRENT_USER", 0, false},
                {"CREATE QUOTA qB FOR INTERVAL 30 minute MAX execution_time = 0.5, FOR INTERVAL 5 quarter MAX queries = 321, errors = 10 TO default", 0, false},
                {"CREATE SETTINGS PROFILE max_memory_usage_profile SETTINGS max_memory_usage = 100000001 MIN 90000000 MAX 110000000 TO robin", 0, false},
                {"CREATE NAMED COLLECTION foobar AS a = '1', b = '2' OVERRIDABLE", 0, false},
                {"CREATE TABLE IF NOT EXISTS statistics.vast_event_v2 (ip UInt32, url String) ENGINE = ReplacingMergeTree()", 0, false},
                {"CREATE TABLE IF NOT EXISTS `statistics`.vast_event_v2 (ip UInt32, url String) ENGINE = ReplacingMergeTree()", 0, false},
                {"alter table t2 alter column v type Int32", 0, false},
                {"alter table t alter column j default 1", 0, false},
                {"ALTER TABLE t MODIFY COLUMN j default 1", 0, false},
                {"ALTER TABLE t MODIFY COMMENT 'comment'", 0, false},
                {"ALTER TABLE t ADD COLUMN id Int32 AFTER v", 0, false},
                {"ALTER TABLE t ADD COLUMN id Int32 FIRST", 0, false},
                {"DELETE FROM db.table1 ON CLUSTER `default` WHERE max(a, 10) > ?", 1, false},
                {"DELETE FROM table WHERE a = ?", 1, false},
                {"DELETE FROM table WHERE a = ? AND b = ?", 2, false},
                {"DELETE FROM hits WHERE Title LIKE '%hello%';", 0, false},
                {"DELETE FROM t WHERE true", 0, false},
                {"SYSTEM START FETCHES", 0, false},
                {"SYSTEM RELOAD DICTIONARIES", 0, false},
                {"SYSTEM RELOAD DICTIONARIES ON CLUSTER `default`", 0, false},
                {"GRANT SELECT ON db.* TO john", 0, false},
                {"GRANT ON CLUSTER `default` SELECT(a, b) ON db1.tableA TO `user` WITH GRANT OPTION WITH REPLACE OPTION", 0, false},
                {"GRANT SELECT ON db.* TO user01 WITH REPLACE OPTION", 0, false},
                {"GRANT ON CLUSTER `default` role1, role2 TO `user01` WITH ADMIN OPTION WITH REPLACE OPTION", 0, false},
                {"GRANT role1, role2 TO `user01` WITH ADMIN OPTION WITH REPLACE OPTION", 0, false},
                {"GRANT CURRENT GRANTS TO user01", 0, false},
                {"REVOKE SELECT(a,b) ON db1.tableA FROM `user01`", 0, false},
                {"REVOKE SELECT ON db1.* FROM ALL", 0, false},
                {"REVOKE SELECT ON db1.* FROM ALL EXCEPT `admin01`", 0, false},
                {"REVOKE SELECT ON db1.* FROM ALL EXCEPT CURRENT USER", 0, false},
                {"REVOKE ON CLUSTER `default` SELECT ON db1.* FROM ALL EXCEPT CURRENT USER", 0, false},
                {"REVOKE ON CLUSTER `blaster` ADMIN OPTION FOR role1, role3 FROM `user01`", 0, false},
                {"REVOKE ON CLUSTER `blaster` role1, role3 FROM ALL EXCEPT CURRENT USER", 0, false},
                {"REVOKE ON CLUSTER `blaster` role1, role3 FROM ALL EXCEPT `very_nice_user`", 0, false},
                {"UPDATE db.table01 ON CLUSTER `default` SET col1 = ?, col2 = ? WHERE col3 > ?", 3, false},
                {"UPDATE hits SET Title = 'Updated Title' WHERE EventDate = today()", 0, false},
                {"ATTACH TABLE test FROM '01188_attach/test' (s String, n UInt8) ENGINE = File(TSV)", 0, false},
                {"ATTACH TABLE test AS REPLICATED", 0, false},
                {"DETACH TABLE test", 0, false},
                {"ATTACH DICTIONARY IF NOT EXISTS db.dict1 ON CLUSTER `default`", 0, false},
                {"ATTACH DATABASE IF NOT EXISTS db1 ENGINE=MergeTree ON CLUSTER `default`", 0, false},
                {"DROP DATABASE `db1`",0, false},
                {"DROP TABLE `db1`.`table01`", 0, false},
                {"DROP DICTIONARY `dict1`", 0, false},
                {"DROP ROLE IF EXISTS `role01`", 0 , false},
                {"DROP POLICY IF EXISTS `pol1` ON db1.table1 ON CLUSTER `default` FROM `test`", 0, false},
                {"DROP POLICY IF EXISTS `pol1` ON db1.table1 ON CLUSTER `default`", 0, false},
                {"DROP POLICY IF EXISTS `pol1` ON table1", 0, false},
                {"DROP QUOTA IF EXISTS q1", 0, false},
                {"DROP SETTINGS PROFILE IF EXISTS `profile1` ON CLUSTER `default`", 0, false},
                {"DROP VIEW view1 ON CLUSTER `default` SYNC", 0, false},
                {"DROP FUNCTION linear_equation", 0, false},
                {"DROP NAMED COLLECTION foobar", 0, false},
                {"KILL QUERY WHERE query_id='2-857d-4a57-9ee0-327da5d60a90'", 0, false},
                {"KILL QUERY WHERE user='username' SYNC", 0, false},
                {"KILL QUERY ON CLUSTER `default` WHERE user='username' SYNC", 0, false},
                {"KILL QUERY ON CLUSTER `default` WHERE user='username' ASYNC", 0, false},
                {"KILL QUERY ON CLUSTER `default` WHERE user='username' TEST", 0, false},
                {"KILL MUTATION WHERE database = 'default' AND table = 'table'", 0, false},
                {"KILL MUTATION WHERE database = 'default' AND table = 'table' AND mutation_id = 'mutation_3.txt'", 0, false},
                {"OPTIMIZE TABLE table DEDUPLICATE BY colX,colY,colZ", 0, false},
                {"OPTIMIZE TABLE table DEDUPLICATE BY * EXCEPT colX", 0, false},
                {"OPTIMIZE TABLE table DEDUPLICATE BY * EXCEPT (colX, colY)", 0, false},
                {"OPTIMIZE TABLE table DEDUPLICATE BY COLUMNS('column-matched-by-regex')", 0, false},
                {"OPTIMIZE TABLE table DEDUPLICATE BY COLUMNS('column-matched-by-regex') EXCEPT colX", 0, false},
                {"OPTIMIZE TABLE table DEDUPLICATE BY COLUMNS('column-matched-by-regex') EXCEPT (colX, colY)", 0, false},
                {"OPTIMIZE TABLE table DEDUPLICATE", 0, false},
                {"OPTIMIZE TABLE table DEDUPLICATE BY *", 0, false},
                {"RENAME TABLE table_A TO table_A_bak, table_B TO table_B_bak", 0, false},
                {"RENAME TABLE table_A TO table_A_bak, table_B TO table_B_bak ON CLUSTER `default`", 0, false},
                {"RENAME DICTIONARY dictA TO dictB ON CLUSTER `default`", 0, false},
                {"EXCHANGE TABLES table1 AND table2", 0, false},
                {"EXCHANGE TABLES table1 AND table2 ON CLUSTER `default`", 0, false},
                {"EXCHANGE DICTIONARIES dict1 AND dict2", 0, false},
                {"EXCHANGE DICTIONARIES dict1 AND dict2 ON CLUSTER `default`", 0, false},
                {"SET profile = 'profile-name-from-the-settings-file'", 0, false},
                {"SET setting_1 = 'some value'", 0, false},
                {"SET use_some_feature_flag", 0, false},
                {"SET use_some_feature_flag = 'true'", 0, false},
                {"SET ROLE role1", 0, false},
                {"SET DEFAULT ROLE role1 TO user", 0, false},
                {"SET DEFAULT ROLE NONE TO user", 0, false},
                {"SET DEFAULT ROLE ALL EXCEPT role1, role2 TO user", 0, false},
                {"TRUNCATE TABLE IF EXISTS `db1`.`table1` ON CLUSTER `default` SYNC", 0, false},
                {"TRUNCATE TABLE `db1`.`table1` ON CLUSTER `default` SYNC", 0, false},
                {"TRUNCATE TABLE `db1`.`table1` ON CLUSTER `default`", 0, false},
                {"TRUNCATE TABLE `db1`.`table1`", 0, false},
                {"TRUNCATE TEMPORARY TABLE t", 0, false},
                {"TRUNCATE DATABASE IF EXISTS db ON CLUSTER `cluster`", 0, false},
                {"TRUNCATE DATABASE IF EXISTS db", 0, false},
                {"TRUNCATE DATABASE `db`", 0, false},
                {"TRUNCATE ALL TABLES FROM IF EXISTS `db` NOT LIKE 'tmp%' ON CLUSTER `cluster`", 0, false},
                {"TRUNCATE ALL TABLES FROM IF EXISTS `db` NOT LIKE 'tmp%'", 0, false},
                {"TRUNCATE ALL TABLES FROM `db` NOT LIKE 'tmp%' ON CLUSTER `cluster`", 0, false},
                {"TRUNCATE TABLES FROM `db` LIKE 'tmp%' ON CLUSTER `cluster`", 0, false},
                {"TRUNCATE TABLES FROM `db` LIKE 'tmp%'", 0, false},
                {"USE test_db", 0, false},
                {"MOVE USER test TO local_directory", 0, false},
                {"MOVE ROLE test TO memory", 0, false},
                {"UNDROP TABLE tab", 0, false},
                {"UNDROP TABLE db.tab ON CLUSTER `default`", 0, false},
                {"UNDROP TABLE db.tab UUID '857d-4a57-9ee0-327da5d60a90' ON CLUSTER `default`", 0, false},

        };
    }

    @Test(dataProvider = "testBlockCommentNestingDP")
    public void testBlockCommentNesting(String sql, int[] paramPositions, boolean insert, boolean hasResultSet) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Statement has errors: " + sql);
        assertEquals(stmt.getArgCount(), paramPositions.length, "Args do not match for: " + sql);
        assertEquals(Arrays.copyOf(stmt.getParamPositions(), stmt.getArgCount()), paramPositions,
                "Parameter positions do not match for: " + sql);
        assertEquals(stmt.isInsert(), insert, "Insert type does not match for: " + sql);
        assertEquals(stmt.isHasResultSet(), hasResultSet, "Result set expectation does not match for: " + sql);
    }

    @DataProvider
    public static Object[][] testBlockCommentNestingDP() {
        StringBuilder deeplyNested = new StringBuilder("SELECT ");
        for (int i = 0; i < 64; i++) {
            deeplyNested.append("/*");
        }
        deeplyNested.append(" x ");
        for (int i = 0; i < 64; i++) {
            deeplyNested.append("*/");
        }
        deeplyNested.append(" ?");

        return new Object[][]{
                // nested block comments
                {"SELECT 1 /* ) /* ) */ ) */, ?", new int[]{28}, false, true},
                {"SELECT /* a /* b */ c */ ?", new int[]{25}, false, true},
                {"SELECT /* ? /* ? */ ? */ ?", new int[]{25}, false, true},
                {"SELECT /* a\n/* b\n*/ c\n*/ ?", new int[]{25}, false, true},
                {"SELECT /* /* /* x */ */ */ ?", new int[]{27}, false, true},
                {"SELECT 1 /* ; /* ; */ ; */, ?", new int[]{28}, false, true},
                {"/* a /* ? */ b */ SELECT ? /* c /* ? */ d */", new int[]{25}, false, true},
                {"SELECT ? FROM t WHERE a = /* x /* ? */ y */ ? AND b = 1", new int[]{7, 44}, false, true},
                {deeplyNested.toString(), new int[]{deeplyNested.length() - 1}, false, true},
                {"INSERT INTO t (a, b) VALUES (1 /* ) /* ) */ ) */, ?)", new int[]{50}, true, false},
                {"INSERT INTO t /* c1 /* c2 */ c3 */ (a) VALUES (?)", new int[]{47}, true, false},

                // not nested - existing behaviour that must stay unchanged
                {"SELECT /* plain comment ? */ ?", new int[]{29}, false, true},
                {"SELECT /**/ ?", new int[]{12}, false, true},
                {"SELECT 1 /*/ 2 */, ?", new int[]{19}, false, true},
                {"SELECT '/* not a comment */' AS a, ?", new int[]{35}, false, true},
                {"INSERT INTO t (a, b) VALUES (1 /* plain */, ?)", new int[]{44}, true, false},
        };
    }

    /**
     * Reads SQL keywords from the resource file.
     * Keywords are listed one per line, comments start with #.
     */
    private List<String> loadKeywords(String resourceName) throws Exception {
        List<String> keywords = new ArrayList<>();
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(resourceName);
             BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {

            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                // Skip empty lines and comments
                if (!line.isEmpty() && !line.startsWith("#")) {
                    keywords.add(line);
                }
            }
        }
        return keywords;
    }

    /**
     * Test that keywords allowed as aliases can be used as table names and aliases.
     */
    @Test
    public void testKeywordAliasesAsTableNames() throws Exception {
        List<String> keywords = new ArrayList<>(
                ClickHouseSqlUtils.getKeywordGroup(ClickHouseSqlUtils.KEYWORD_GROUP_ALLOWED_ALIASES));
        Assert.assertFalse(keywords.isEmpty(), "Keywords list should not be empty");

        List<String> failedKeywords = new ArrayList<>();

        for (String keyword : keywords) {

            // Test 1: SELECT * FROM table AS <keyword>
            String sql3 = "SELECT * FROM table AS " + keyword;
            ParsedPreparedStatement stmt3 = parser.parsePreparedStatement(sql3);
            if (stmt3.isHasErrors()) {
                failedKeywords.add(keyword + " (test: SELECT * FROM table AS " + keyword + ")");
            }


            // Test 2: SELECT * FROM table <keyword> (implicit alias)
            String sql4 = "SELECT * FROM table " + keyword;
            ParsedPreparedStatement stmt4 = parser.parsePreparedStatement(sql4);
            if (stmt4.isHasErrors()) {
                failedKeywords.add(keyword + " (test: SELECT * FROM table " + keyword + ")");
            }

        }

        // Report all failures at once
        if (!failedKeywords.isEmpty()) {
            String failureMessage = "The following keywords caused parsing errors:\n" +
                    failedKeywords.stream().collect(Collectors.joining("\n"));
            Assert.fail(failureMessage);
        }
    }

    @DataProvider
    public static Object[][] keywordColumnNamesDP() {
        // lexer keywords that were missing from the grammar's `keyword` rule, so they could not be used
        // as unquoted identifiers; several are common column names (CLIENT, SCHEMA, MODEL, CONDITION, PAGE)
        return Arrays.stream(new String[] {
                "ALLOW", "ARBITRARY", "ASYNCHRONOUS", "BLOCKING", "CANCEL", "CLIENT", "COLLECTIONS", "COMPILED",
                "CONDITION", "CONFIG", "CUSTOM", "DNS", "EMBEDDED", "FAILPOINT", "FUZZER", "GRPC", "HIVE", "HTTPS",
                "INTROSPECTION", "JDBC", "JEMALLOC", "KAFKA", "LISTEN", "LOAD", "LOADING", "MANAGEMENT", "MARK",
                "MMAP", "MODEL", "MONGO", "MOVES", "MYSQL", "NATS", "ODBC", "PAGE", "POLICIES", "POSTGRES",
                "POSTGRESQL", "PROMETHEUS", "PROXY", "PULLING", "QUEUE", "QUEUES", "QUOTAS", "RABBITMQ",
                "READINESS", "REDIS", "REDUCE", "REPLICAS", "REPLICATION", "RESTART", "SCHEMA", "SECRETS",
                "SECURE", "SHARDS", "SHUTDOWN", "SOURCES", "SQLITE", "TCP", "UNCOMPRESSED", "UNLOAD", "VIEWS",
                "VIRTUAL", "WAIT"
        }).map(k -> new Object[] {k}).toArray(Object[][]::new);
    }

    /**
     * A keyword used as an unquoted column name must not break parsing: with errors the VALUES list is
     * discarded and PreparedStatement#executeBatch sends one INSERT per row instead of a single INSERT.
     */
    @Test(dataProvider = "keywordColumnNamesDP")
    public void testKeywordAsColumnName(String keyword) {
        String insert = "INSERT INTO t (id, " + keyword + ", v) VALUES (?, ?, now())";
        ParsedPreparedStatement parsedInsert = parser.parsePreparedStatement(insert);
        assertFalse(parsedInsert.isHasErrors(), insert);
        assertTrue(parsedInsert.isInsert(), insert);
        assertEquals(parsedInsert.getArgCount(), 2, insert);
        assertEquals(parsedInsert.getAssignValuesGroups(), 1, insert);
        assertTrue(parsedInsert.getAssignValuesListStartPosition() > -1, insert);
        assertTrue(parsedInsert.getAssignValuesListStopPosition() > -1, insert);

        String lowerInsert = "insert into t (id, " + keyword.toLowerCase() + ") values (?, ?)";
        ParsedPreparedStatement parsedLowerInsert = parser.parsePreparedStatement(lowerInsert);
        assertFalse(parsedLowerInsert.isHasErrors(), lowerInsert);
        assertEquals(parsedLowerInsert.getAssignValuesGroups(), 1, lowerInsert);

        String select = "SELECT id, " + keyword + " FROM t WHERE " + keyword + " = ?";
        ParsedPreparedStatement parsedSelect = parser.parsePreparedStatement(select);
        assertFalse(parsedSelect.isHasErrors(), select);
        assertEquals(parsedSelect.getArgCount(), 1, select);
    }

    @Test
    public void testKeywordColumnNameInBrokenInsert() {
        // still an error when the statement itself is malformed: the column list is never closed
        String sql = "INSERT INTO t (id, CLIENT VALUES (?, ?)";
        ParsedPreparedStatement parsed = parser.parsePreparedStatement(sql);
        assertTrue(parsed.isHasErrors(), sql);
        assertEquals(parsed.getAssignValuesListStartPosition(), -1, sql);
    }

    /**
     * Test that keywords allowed as table names can be used as table names.
     */
    @Test
    public void testAllowedTableKeywords() throws Exception {
        List<String> keywords = loadKeywords("allowed_keyword_tablenames.txt");
        Assert.assertFalse(keywords.isEmpty());
        List<String> failedKeywords = new ArrayList<>();

        for (String keyword : keywords) {
            // Test 1: SELECT * FROM <keyword>
            String sql1 = "SELECT * FROM " + keyword;
            ParsedPreparedStatement stmt1 = parser.parsePreparedStatement(sql1);
            if (stmt1.isHasErrors()) {
                failedKeywords.add(keyword + " (test: SELECT * FROM " + keyword + ")");
            }

            // Test 1: SELECT * FROM <keyword> WHERE col = ?
            String sql2 = "SELECT * FROM " + keyword + " WHERE col = ?";
            ParsedPreparedStatement stmt2 = parser.parsePreparedStatement(sql2);
            if (stmt2.isHasErrors()) {
                failedKeywords.add(keyword + " (test: SELECT * FROM " + keyword + " WHERE col = ?)");
            }
            Assert.assertEquals(stmt2.getArgCount(), 1, "Should have 1 parameter for: " + sql2);

            // Test 2: INSERT INTO <keyword> VALUES (?)
            String sql5 = "INSERT INTO " + keyword + " VALUES (?)";
            ParsedPreparedStatement stmt5 = parser.parsePreparedStatement(sql5);
            if (stmt5.isHasErrors()) {
                failedKeywords.add(keyword + " (test: INSERT INTO " + keyword + " VALUES (?))");
            }
            Assert.assertEquals(stmt5.getArgCount(), 1, "Should have 1 parameter for: " + sql5);
            if (!stmt5.getTable().equalsIgnoreCase(keyword)) {
                failedKeywords.add(keyword + " (test: INSERT INTO " + keyword + " VALUES (?)) table name check failed");
            }
        }

        // Report all failures at once
        if (!failedKeywords.isEmpty()) {
            String failureMessage = "The following keywords caused parsing errors:\n" +
                    failedKeywords.stream().collect(Collectors.joining("\n"));
            Assert.fail(failureMessage);
        }
    }

    @Test(dataProvider = "testParametersInUnparsableExpressionsDP")
    public void testParametersInUnparsableExpressions(String sql, int args) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        assertEquals(stmt.getArgCount(), args, "Args do not match for: " + sql);
        int[] positions = stmt.getParamPositions();
        int expectedPosition = -1;
        for (int i = 0; i < args; i++) {
            expectedPosition = sql.indexOf('?', expectedPosition + 1);
            assertEquals(positions[i], expectedPosition, "Position of parameter " + (i + 1) + " for: " + sql);
        }
    }

    @DataProvider
    public static Object[][] testParametersInUnparsableExpressionsDP() {
        return new Object[][] {
                {"INSERT INTO t (v1, v2) VALUES (hex(x'AB'), ?)", 1},
                {"INSERT INTO t (v1, v2) VALUES (?, hex(x'AB')), (?, hex(x'CD'))", 2},
                {"INSERT INTO t (v1, v2) VALUES (hex(x'AB'), ?), (hex(x'CD'), ?)", 2},
                {"SELECT ? FROM t WHERE v1 = hex(x'AB') AND v2 = ?", 2},
                {"INSERT INTO t (v1, v2) VALUES (hex(x'AB'), 'z')", 0},
                {"INSERT INTO t (v1, v2) VALUES (?, ?)", 2},
        };
    }

    @Test(dataProvider = "testInsertUseFunctionDP")
    public void testInsertUseFunction(String sql, boolean useFunction, boolean parseableByGrammar) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertTrue(stmt.isInsert(), "Statement is not recognized as an insert: " + sql);
        assertEquals(stmt.isUseFunction(), useFunction, "Function usage expectation does not match: " + sql);
        if (!javaCcBackend) {
            assertEquals(stmt.isHasErrors(), !parseableByGrammar, "Parse error expectation does not match: " + sql);
        }
    }

    @DataProvider
    public static Object[][] testInsertUseFunctionDP() {
        return new Object[][]{
                /* values list of placeholders only */
                {"INSERT INTO t (v1, v2) VALUES (?, ?)", false, true},
                {"INSERT INTO t VALUES (?, ?)", false, true},
                {"INSERT INTO t (v1, v2) VALUES (\n  ?,\t? )", false, true},
                /* function call the grammar matches */
                {"INSERT INTO t (v1, v2) VALUES (?, now())", true, true},
                {"INSERT INTO t (v1, v2) VALUES (toString(?), ?)", true, true},
                /* function call with an argument the grammar cannot match */
                {"INSERT INTO t (v1, v2) VALUES (?, hex(x'AB'))", true, false},
                {"INSERT INTO t (v1, v2) VALUES (hex(x'AB'), ?)", true, false},
                {"INSERT INTO t (v1, v2) VALUES (?, ?), (?, hex(x'AB'))", true, false},
                /* values list holding a value that is not a placeholder nor a function call */
                {"INSERT INTO t (v1, v2, v3) VALUES (7, ?, ?)", true, true},
                {"INSERT INTO t (v1, v2, v3) VALUES (?, ?, 7)", true, true},
                {"INSERT INTO t (v1, v2) VALUES ('2020-01-01 00:00:00', ?)", true, true},
                {"INSERT INTO t (v1, v2) VALUES (NULL, ?)", true, true},
                {"INSERT INTO t (v1, v2) VALUES (-7, ?)", true, true},
                {"INSERT INTO t (v1, v2) VALUES (? + 1, ?)", true, true},
                {"INSERT INTO t (v1, v2) VALUES (?::Int32, ?)", true, true},
                {"INSERT INTO t (v1, v2) VALUES ([?, ?], ?)", true, true},
                {"INSERT INTO t (v1, v2) VALUES ({fn now()}, ?)", true, false},
                {"INSERT INTO t (v1, v2) VALUES ({p1:DateTime}, ?)", true, false},
        };
    }

    @Test
    public void testUseFunctionOfUnparseableSelect() {
        if (javaCcBackend) {
            return; // the JavaCC backend reports any function use, not only one in an insert values list
        }
        ParsedPreparedStatement stmt = parser.parsePreparedStatement("SELECT hex(x'AB') WHERE v = ?");
        Assert.assertFalse(stmt.isInsert(), "Statement is recognized as an insert");
        Assert.assertFalse(stmt.isUseFunction(), "Function usage is reported for a statement that is not an insert");
    }

    @Test(dataProvider = "testShuffleClauseDP")
    public void testShuffleClause(String sql, int[] paramPositions, boolean hasResultSet) {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement(sql);
        Assert.assertFalse(stmt.isHasErrors(), "Query should parse without errors: " + sql);
        assertEquals(stmt.getArgCount(), paramPositions.length, "Parameter count for: " + sql);
        assertEquals(Arrays.copyOf(stmt.getParamPositions(), stmt.getArgCount()), paramPositions,
                "Parameter positions for: " + sql);
        assertEquals(stmt.isHasResultSet(), hasResultSet, "Result set flag mismatch for: " + sql);
    }

    @DataProvider
    public static Object[][] testShuffleClauseDP() {
        return new Object[][]{
                {"SELECT * FROM t SHUFFLE", new int[]{}, true},
                {"SELECT * FROM t SHUFFLE LIMIT ?", new int[]{30}, true},
                {"SELECT * FROM t WHERE a = ? SHUFFLE LIMIT ?", new int[]{26, 42}, true},
                {"SELECT a, count() FROM t GROUP BY a SHUFFLE LIMIT ? OFFSET ?", new int[]{50, 59}, true},
                {"SELECT DISTINCT a FROM t SHUFFLE LIMIT 5 SETTINGS allow_experimental_shuffle_query = 1", new int[]{}, true},
                {"SELECT 1 AS shuffle", new int[]{}, true},
                {"INSERT INTO dst SELECT * FROM src SHUFFLE LIMIT ?", new int[]{48}, false},
                /* a placeholder inside a string literal is not a parameter */
                {"SELECT '?' AS q FROM t SHUFFLE LIMIT ?", new int[]{37}, true},
        };
    }

    @Test
    public void testShuffleIsNotTakenAsTable() {
        ParsedPreparedStatement stmt = parser.parsePreparedStatement("SELECT * FROM t SHUFFLE LIMIT ?");
        Assert.assertFalse(stmt.isHasErrors());
        assertEquals(stmt.getTable(), "t");
    }
}
