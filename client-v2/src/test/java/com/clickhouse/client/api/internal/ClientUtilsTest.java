package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.ServerException;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.Closeable;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

public class ClientUtilsTest {

    @Test(groups = {"unit"})
    public void testQuietCloseSwallowsExceptionAndLogs() throws IOException {
        Logger log = Mockito.mock(Logger.class);
        IOException failure = new IOException("close failed");
        Closeable closeable = Mockito.mock(Closeable.class);
        Mockito.doThrow(failure).when(closeable).close();

        // Should not propagate the exception thrown by close()
        ClientUtils.quietClose(closeable, log);

        Mockito.verify(closeable).close();
        Mockito.verify(log).debug(Mockito.eq("Failed to close object of type " + closeable.getClass().getName()),
                Mockito.eq(failure));
        Mockito.verifyNoMoreInteractions(log);
    }

    @Test(groups = {"unit"})
    public void testQuietCloseClosesSuccessfully() throws IOException {
        Logger log = Mockito.mock(Logger.class);
        Closeable closeable = Mockito.mock(Closeable.class);

        ClientUtils.quietClose(closeable, log);

        Mockito.verify(closeable).close();
        Mockito.verifyNoInteractions(log);
    }

    @Test(groups = {"unit"})
    public void testQuietCloseWithNull() {
        Logger log = Mockito.mock(Logger.class);

        // Should be a no-op and not throw on a null closeable
        ClientUtils.quietClose(null, log);

        Mockito.verifyNoInteractions(log);
        Assert.assertTrue(true);
    }

    @DataProvider(name = "rootCauseClassName")
    public static Object[][] rootCauseClassName() {
        IOException root = new IOException("secret");
        return new Object[][] {
                {null, "none"},
                {root, IOException.class.getName()},
                {new RuntimeException("outer", new IllegalStateException("middle", root)), IOException.class.getName()},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "rootCauseClassName")
    public void testRootCauseClassName(Throwable throwable, String expected) {
        Assert.assertEquals(ClientUtils.rootCauseClassName(throwable), expected);
    }

    @Test(groups = {"unit"}, dataProvider = "putIfAbsentIgnoreCase")
    public void testPutIfAbsentIgnoreCase(String[] existingKeys, String key, String expectedMap) {
        Map<String, String> map = new LinkedHashMap<>();
        for (String existingKey : existingKeys) {
            map.put(existingKey, "set");
        }

        ClientUtils.putIfAbsentIgnoreCase(map, key, "added");

        Assert.assertEquals(map.toString(), expectedMap);
    }

    @DataProvider(name = "putIfAbsentIgnoreCase")
    public static Object[][] putIfAbsentIgnoreCaseData() {
        return new Object[][]{
                {new String[]{}, "os", "{os=added}"},
                {new String[]{"os"}, "lv", "{os=set, lv=added}"},
                {new String[]{"os"}, "os", "{os=set}"},
                {new String[]{"os"}, "OS", "{os=set}"},
                {new String[]{"OS"}, "os", "{OS=set}"},
                {new String[]{"api", "OS"}, "os", "{api=set, OS=set}"},
        };
    }

    @Test(groups = {"unit"})
    public void testPutIfAbsentIgnoreCaseNullKey() {
        Map<String, String> map = new LinkedHashMap<>();

        Assert.expectThrows(NullPointerException.class, () -> ClientUtils.putIfAbsentIgnoreCase(map, null, "added"));
        Assert.assertTrue(map.isEmpty());
    }

    @Test(groups = {"unit"}, dataProvider = "findCause")
    public void testFindCause(int wrappers, Integer maxDepth, boolean found) {
        ServerException target = new ServerException(ServerException.NOTHING_TO_KILL, "No query to kill", 500, "q1");
        Throwable throwable = target;
        for (int i = 0; i < wrappers; i++) {
            throwable = new RuntimeException("wrapper " + i, throwable);
        }

        ServerException actual = maxDepth == null
                ? ClientUtils.findCause(throwable, ServerException.class)
                : ClientUtils.findCause(throwable, ServerException.class, maxDepth);

        Assert.assertSame(actual, found ? target : null);
    }

    @DataProvider(name = "findCause")
    public static Object[][] findCauseData() {
        return new Object[][]{
                {0, null, true},
                {3, null, true},
                {4, null, false},
                {0, 0, true},
                {1, 0, false},
                {5, 5, true},
        };
    }

    @Test(groups = {"unit"})
    public void testFindCauseReturnsNearestMatch() {
        IllegalArgumentException outer = new IllegalArgumentException("outer", new IllegalStateException("inner"));

        Assert.assertSame(ClientUtils.findCause(new Exception(outer), RuntimeException.class), outer);
    }

    @Test(groups = {"unit"}, timeOut = 10000)
    public void testFindCauseWithoutMatch() {
        Exception first = new Exception("first");
        Exception second = new Exception("second", first);
        first.initCause(second);

        Assert.assertNull(ClientUtils.findCause(null, ServerException.class));
        Assert.assertNull(ClientUtils.findCause(new RuntimeException(new IOException()), ServerException.class));
        Assert.assertNull(ClientUtils.findCause(first, ServerException.class, 10));
    }

    @Test(groups = {"unit"}, dataProvider = "isReadStatement")
    public void testIsReadStatement(String sql, boolean expected) {
        Assert.assertEquals(ClientUtils.isReadStatement(sql), expected, sql);
    }

    @DataProvider(name = "isReadStatement")
    public static Object[][] isReadStatementData() {
        return new Object[][]{
                {"SELECT 1", true},
                {"select count() FROM t WHERE query LIKE '%INSERT%'", true},
                {"  \n(SELECT 1) UNION ALL (SELECT 2);  ", true},
                {"WITH x AS (SELECT 1) SELECT * FROM x", true},
                {"SHOW TABLES", true},
                {"DESCRIBE TABLE t", true},
                {"desc t", true},
                {"EXISTS TABLE t", true},
                {"EXPLAIN SELECT 1", true},
                {"-- INSERT INTO t\nSELECT 1", true},
                {"# note\nSELECT 1", true},
                {"SELECT 1 // INSERT", true},
                {"/* a /* nested */ INSERT */ SELECT 1", true},
                {"SELECT 'it''s', 'a\\'b', \"INSERT\", `PARALLEL WITH` FROM t", true},
                {"SELECT 1 /* PARALLEL */ WITH TOTALS", true},
                {"SELECT {p:String}", true},
                {"SELECT insert_quorum FROM t", true},
                {"SELECT 23 AS insert", true},
                {"SELECT insert FROM (SELECT 1 AS insert)", true},
                {"EXPLAIN SYNTAX INSERT INTO t VALUES (1)", true},
                {"explain ast WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", true},
                {"INSERT INTO t VALUES (1)", false},
                {"ALTER TABLE t UPDATE v = v + 1 WHERE 1", false},
                {"CREATE TABLE t (id Int32) ENGINE = Memory", false},
                {"OPTIMIZE TABLE t", false},
                {"SET max_threads = 1", false},
                {"WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", false},
                {"WITH x AS (SELECT 1) insert /* c */ into t SELECT * FROM x", false},
                {"WITH 1 AS x\u000BINSERT\tINTO t SELECT x", false},
                {"EXPLAIN SELECT 1 PARALLEL WITH CREATE TABLE t2 (id Int32) ENGINE = Memory", false},
                {"EXPLAIN PIPELINE INSERT INTO t SELECT 1", false},
                {"EXPLAIN (SYNTAX) INSERT INTO t SELECT 1", false},
                {"SELECT 1 PARALLEL WITH CREATE TABLE t2 (id Int32) ENGINE = Memory", false},
                {"SELECT 1 PARALLEL/* c */WITH SELECT 2", false},
                {"SELECT 1; INSERT INTO t VALUES (1)", false},
                {"WITH $$ ' $$ AS x INSERT INTO t SELECT x", false},
                {"SELECT 'unclosed", false},
                {"SELECT 1 /* unclosed", false},
                {"SELECT #1", false},
                {"/* SELECT */ INSERT INTO t VALUES (1)", false},
                {"WITH x AS (SELECT 1) // it's\nINSERT INTO t SELECT * FROM x -- it's", false},
                {"WITH x AS (SELECT 1)\u00A0INSERT INTO t SELECT * FROM x", false},
                {"WITH \u2018it's\u2019 AS a INSERT INTO t SELECT 1 -- it's", false},
                {"'SELECT'", false},
                {"", false},
                {"  -- only a comment", false},
                {null, false},
        };
    }

    @Test(groups = {"unit"})
    public void testFindCauseInvalidArguments() {
        Throwable throwable = new RuntimeException();

        Assert.expectThrows(NullPointerException.class, () -> ClientUtils.findCause(throwable, null));
        Assert.expectThrows(IllegalArgumentException.class,
                () -> ClientUtils.findCause(throwable, RuntimeException.class, -1));
    }
}
