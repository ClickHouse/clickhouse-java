package com.clickhouse.jdbc;

import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.RetryAnalyzer;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.Session;
import com.clickhouse.client.api.data_formats.GsonJsonParserFactory;
import com.clickhouse.client.api.data_formats.JacksonJsonParserFactory;
import com.clickhouse.client.api.data_formats.JsonParserFactory;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.data.ClickHouseVersion;
import com.clickhouse.jdbc.internal.SqlParserFacade;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.http.Fault;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import org.apache.commons.lang3.RandomStringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.sql.*;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.testng.Assert.*;


@Test(groups = {"integration"})
public class StatementTest extends JdbcIntegrationTest {
    private static final Logger log = LoggerFactory.getLogger(StatementTest.class);

    @Test(groups = {"integration"})
    public void testExecuteQuerySimpleNumbers() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                Assert.assertThrows(SQLException.class, () -> stmt.setFetchDirection(100));
                stmt.setFetchDirection(ResultSet.FETCH_REVERSE);
                assertEquals(stmt.getFetchDirection(), ResultSet.FETCH_FORWARD); // we support only this direction
                try (ResultSet rs = stmt.executeQuery("SELECT 1 AS num")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getByte(1), 1);
                    assertEquals(rs.getByte("num"), 1);
                    assertEquals(rs.getShort(1), 1);
                    assertEquals(rs.getShort("num"), 1);
                    assertEquals(rs.getInt(1), 1);
                    assertEquals(rs.getInt("num"), 1);
                    assertEquals(rs.getLong(1), 1);
                    assertEquals(rs.getLong("num"), 1);
                    assertFalse(rs.next());
                }
                Assert.assertFalse(((StatementImpl) stmt).getLastQueryId().isEmpty());
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteQuerySimpleFloats() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT 1.1 AS num")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getFloat(1), 1.1f);
                    assertEquals(rs.getFloat("num"), 1.1f);
                    assertEquals(rs.getDouble(1), 1.1);
                    assertEquals(rs.getDouble("num"), 1.1);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteQueryBooleans() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT true AS flag")) {
                    assertTrue(rs.next());
                    assertTrue(rs.getBoolean(1));
                    assertTrue(rs.getBoolean("flag"));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteQueryStrings() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT 'Hello' AS words")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "Hello");
                    assertEquals(rs.getString("words"), "Hello");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteQueryNulls() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT NULL AS nothing")) {
                    assertTrue(rs.next());
                    assertNull(rs.getObject(1));
                    assertNull(rs.getObject("nothing"));
                    assertNull(rs.getString(1));
                    assertNull(rs.getString("nothing"));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteQueryDates() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT toDate('2020-01-01') AS date, toDateTime('2020-01-01 10:11:12', 'Asia/Istanbul') AS datetime")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1).toString(), Date.valueOf("2020-01-01").toString());
                    assertEquals(rs.getDate("date").toString(), Date.valueOf("2020-01-01").toString());
                    assertEquals(rs.getString(1), "2020-01-01");
                    assertEquals(rs.getString("date"), "2020-01-01");
                    assertEquals(rs.getDate(2).toString(), "2020-01-01");
                    assertEquals(rs.getDate("datetime").toString(), "2020-01-01");
                    assertEquals(rs.getString(2), "2020-01-01 10:11:12");
                    assertEquals(rs.getString("datetime"), "2020-01-01 10:11:12");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteUpdateSimpleNumbers() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                assertEquals(stmt.executeUpdate("CREATE TABLE IF NOT EXISTS " + getDatabase() + ".simpleNumbers (num UInt8) ORDER BY ()"), 0);
                waitForTableOnAllReplicas("simpleNumbers");
                assertEquals(stmt.executeUpdate("INSERT INTO " + getDatabase() + ".simpleNumbers VALUES (1), (2), (3)"), 3);
                try (ResultSet rs = stmt.executeQuery("SELECT num FROM " + getDatabase() + ".simpleNumbers ORDER BY num")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 1);
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 2);
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 3);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteUpdateSimpleFloats() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                assertEquals(stmt.executeUpdate("CREATE TABLE IF NOT EXISTS " + getDatabase() + ".simpleFloats (num Float32) ORDER BY ()"), 0);
                waitForTableOnAllReplicas("simpleFloats");
                assertEquals(stmt.executeUpdate("INSERT INTO " + getDatabase() + ".simpleFloats VALUES (1.1), (2.2), (3.3)"), 3);
                try (ResultSet rs = stmt.executeQuery("SELECT num FROM " + getDatabase() + ".simpleFloats ORDER BY num")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getFloat(1), 1.1f);
                    assertTrue(rs.next());
                    assertEquals(rs.getFloat(1), 2.2f);
                    assertTrue(rs.next());
                    assertEquals(rs.getFloat(1), 3.3f);
                    assertFalse(rs.next());
                }
                assertEquals(stmt.getUpdateCount(), -1);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteUpdateBooleans() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                assertEquals(stmt.executeUpdate("CREATE TABLE IF NOT EXISTS " + getDatabase() + ".booleans (id UInt8, flag Boolean) ORDER BY ()"), 0);
                waitForTableOnAllReplicas("booleans");
                assertEquals(stmt.executeUpdate("INSERT INTO " + getDatabase() + ".booleans VALUES (0, true), (1, false), (2, true)"), 3);
                try (ResultSet rs = stmt.executeQuery("SELECT flag FROM " + getDatabase() + ".booleans ORDER BY id")) {
                    assertTrue(rs.next());
                    assertTrue(rs.getBoolean(1));
                    assertTrue(rs.next());
                    assertFalse(rs.getBoolean(1));
                    assertTrue(rs.next());
                    assertTrue(rs.getBoolean(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteUpdateStrings() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                assertEquals(stmt.executeUpdate("CREATE TABLE IF NOT EXISTS " + getDatabase() + ".strings (id UInt8, words String) ORDER BY ()"), 0);
                waitForTableOnAllReplicas("strings");
                assertEquals(stmt.executeUpdate("INSERT INTO " + getDatabase() + ".strings VALUES (0, 'Hello'), (1, 'World'), (2, 'ClickHouse')"), 3);
                try (ResultSet rs = stmt.executeQuery("SELECT words FROM " + getDatabase() + ".strings ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "Hello");
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "World");
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "ClickHouse");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteUpdateNulls() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                assertEquals(stmt.executeUpdate("CREATE TABLE IF NOT EXISTS " + getDatabase() + ".nulls (id UInt8, nothing Nullable(String)) ORDER BY ()"), 0);
                waitForTableOnAllReplicas("nulls");
                assertEquals(stmt.executeUpdate("INSERT INTO " + getDatabase() + ".nulls VALUES (0, 'Hello'), (1, NULL), (2, 'ClickHouse')"), 3);
                try (ResultSet rs = stmt.executeQuery("SELECT nothing FROM " + getDatabase() + ".nulls ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "Hello");
                    assertTrue(rs.next());
                    assertNull(rs.getString(1));
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "ClickHouse");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteUpdateDates() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                assertEquals(stmt.executeUpdate("CREATE TABLE IF NOT EXISTS " + getDatabase() + ".dates (id UInt8, date Nullable(Date), datetime Nullable(DateTime)) ORDER BY ()"), 0);
                waitForTableOnAllReplicas("dates");
                assertEquals(stmt.executeUpdate("INSERT INTO " + getDatabase() + ".dates VALUES (0, '2020-01-01', '2020-01-01 10:11:12'), (1, NULL, '2020-01-01 12:10:07'), (2, '2020-01-01', NULL)"), 3);
                try (ResultSet rs = stmt.executeQuery("SELECT date, datetime FROM " + getDatabase() + ".dates ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1).toString(), "2020-01-01");
                    assertEquals(rs.getDate(2).toString(), "2020-01-01");
                    assertTrue(rs.next());
                    assertNull(rs.getDate(1));
                    assertEquals(rs.getDate(2).toString(), "2020-01-01");
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1).toString(), "2020-01-01");
                    assertNull(rs.getDate(2));
                    assertFalse(rs.next());
                }
            }
        }
    }

    private static final int ASYNC_INSERT_SETTINGS_DP_ROWS = 100_000;

    @DataProvider(name = "asyncInsertSettingsDP")
    public static Object[][] asyncInsertSettingsDP() {
        return new Object[][]{
                // asyncInsert, waitAsyncInsert, expectedUpdateCount, expectedSelectCount, should fail
                {ServerSettings.OFF, ServerSettings.OFF, ASYNC_INSERT_SETTINGS_DP_ROWS, ASYNC_INSERT_SETTINGS_DP_ROWS, true},
                {ServerSettings.OFF, ServerSettings.ON, ASYNC_INSERT_SETTINGS_DP_ROWS, ASYNC_INSERT_SETTINGS_DP_ROWS, true},
                {ServerSettings.ON, ServerSettings.OFF, 0, -1, false}, // return immediately
                {ServerSettings.ON, ServerSettings.ON, ASYNC_INSERT_SETTINGS_DP_ROWS, ASYNC_INSERT_SETTINGS_DP_ROWS, true}
        };
    }

    @Test(groups = {"integration"}, dataProvider = "asyncInsertSettingsDP")
    public void testInsertWithAsyncInsert(String asyncInsert, String waitAsyncInsert, int expectedUpdateCount, int expectedSelectCount, boolean fails) throws Exception {
        String tableName = "test_async_insert_param_" + asyncInsert + "_" + waitAsyncInsert + "_" + UUID.randomUUID().toString().replace("-", "_");

        Properties props = new Properties();
        props.setProperty(ClientConfigProperties.serverSetting(ServerSettings.ASYNC_INSERT), asyncInsert);
        props.setProperty(ClientConfigProperties.serverSetting(ServerSettings.WAIT_ASYNC_INSERT), waitAsyncInsert);
        // Wait end of query off for isolation of this logic
        props.setProperty(ClientConfigProperties.serverSetting(ServerSettings.WAIT_END_OF_QUERY), ServerSettings.OFF);

        if (waitAsyncInsert.equals(ServerSettings.ON)) {
            // make it flush to disk to check that we get result. If buffer is bigger server may wait flushing to disk.
            props.setProperty(ClientConfigProperties.serverSetting("async_insert_max_data_size"), "3488890");
        }

        StringBuilder sb = new StringBuilder("INSERT INTO " + getDatabase() + "." + tableName + " FORMAT TSV\n");
        for (int i = 0; i < ASYNC_INSERT_SETTINGS_DP_ROWS; i++) {
            sb.append(i).append("\t")
                    .append("name_").append(i).append("\t")
                    .append(i * 1.1).append("\t")
                    .append(i % 2).append("\t")
                    .append("2023-01-01 10:11:12").append("\n");
        }
        final String insertStatement = sb.toString();

        try (Connection conn = getJdbcConnection(props)) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE IF NOT EXISTS " + getDatabase() + "." + tableName + " (id UInt32, name String, value Float64, status Int8, timestamp DateTime) ORDER BY id");
                waitForTableOnAllReplicas(tableName);
                stmt.execute("TRUNCATE TABLE " + getDatabase() + "." + tableName);

                int updateCount = stmt.executeUpdate(insertStatement);

                assertEquals(updateCount, expectedUpdateCount);

                try (ResultSet rs = stmt.executeQuery("SELECT count() FROM " + getDatabase() + "." + tableName)) {
                    assertTrue(rs.next());
                    int count = rs.getInt(1);
                    if (expectedSelectCount == -1) {
                        assertTrue(count < ASYNC_INSERT_SETTINGS_DP_ROWS, "Expected count to be < " + ASYNC_INSERT_SETTINGS_DP_ROWS + ", but was: " + count);
                    } else {
                        assertEquals(count, expectedSelectCount);
                    }
                }

                // verify error scenario
                final String failingInsertStatement = insertStatement
                        + "some\t1invalid\trow\t10\n";

                try {
                    stmt.executeUpdate(failingInsertStatement);
                    assertFalse(fails, "should fail");
                } catch (Exception e) {
                    assertTrue(fails, "should not fail");
                }
            }
        }
    }


    @Test(groups = {"integration"})
    public void testExecuteUpdateBatch() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                assertEquals(stmt.executeUpdate("CREATE TABLE IF NOT EXISTS " + getDatabase() + ".batch (id UInt8, num UInt8) ORDER BY ()"), 0);
                waitForTableOnAllReplicas("batch");
                stmt.addBatch("INSERT INTO " + getDatabase() + ".batch VALUES (0, 1)");
                stmt.addBatch("INSERT INTO " + getDatabase() + ".batch VALUES (1, 2)");
                stmt.addBatch("INSERT INTO " + getDatabase() + ".batch VALUES (2, 3), (3, 4)");
                int[] counts = stmt.executeBatch();
                assertEquals(counts.length, 3);
                assertEquals(counts[0], 1);
                assertEquals(counts[1], 1);
                assertEquals(counts[2], 2);
                try (ResultSet rs = stmt.executeQuery("SELECT num FROM " + getDatabase() + ".batch ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 1);
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 2);
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 3);
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 4);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteUpdateBatchReuse() throws Exception {
        String tableClause = getDatabase() + ".batch_reuse";
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                assertEquals(stmt.executeUpdate("CREATE TABLE IF NOT EXISTS " + tableClause + " (id UInt8, num UInt8) ORDER BY ()"), 0);
                waitForTableOnAllReplicas("batch_reuse");
                // add and execute first invalid batch
                stmt.addBatch("INSERT INTO " + tableClause + " VALUES (0, 'invalid')");
                assertThrows(SQLException.class, stmt::executeBatch);

                // add and execute second batch, which should fail due to the previous batch data.
                stmt.addBatch("INSERT INTO " + tableClause + " VALUES (1, 2)");
                assertThrows(SQLException.class, stmt::executeBatch);

                // add and execute third batch, which should not fail
                stmt.clearBatch();
                stmt.addBatch("INSERT INTO " + tableClause + " VALUES (0, 1)");
                stmt.addBatch("INSERT INTO " + tableClause + " VALUES (1, 2)");
                assertEquals(stmt.executeBatch(), new int[]{1, 1});

                stmt.addBatch("INSERT INTO " + tableClause + " VALUES (2, 3), (3, 4)");
                assertEquals(stmt.executeBatch(), new int[]{2});

                try (ResultSet rs = stmt.executeQuery("SELECT num FROM " + tableClause + " ORDER BY id")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 1);
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 2);
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 3);
                    assertTrue(rs.next());
                    assertEquals(rs.getShort(1), 4);
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testJdbcEscapeSyntax() throws Exception {
        if (ClickHouseVersion.of(getServerVersion()).check("(,23.8]")) {
            return; // there is no `timestamp` function TODO: fix in JDBC
        }
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT {d '2021-11-01'} AS D, {ts '2021-08-01 12:34:56'} AS TS, " +
                        "toInt32({fn ABS(-1)}) AS FNABS, {fn CONCAT('Hello', 'World')} AS FNCONCAT, {fn UCASE('hello')} AS FNUPPER, " +
                        "{fn LCASE('HELLO')} AS FNLOWER, {fn LTRIM('  Hello  ')} AS FNLTRIM, {fn RTRIM('  Hello  ')} AS FNRTRIM, " +
                        "toInt32({fn LENGTH('Hello')}) AS FNLENGTH, toInt32({fn POSITION('Hello', 'l')}) AS FNPOSITION, toInt32({fn MOD(10, 3)}) AS FNMOD, " +
                        "{fn SQRT(9)} AS FNSQRT, {fn SUBSTRING('Hello', 3, 2)} AS FNSUBSTRING")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getDate(1), Date.valueOf(LocalDate.of(2021, 11, 1)));
                    //assertEquals(rs.getTimestamp(2), java.sql.Timestamp.valueOf(LocalDateTime.of(2021, 11, 1, 12, 34, 56)));
                    assertEquals(rs.getInt(3), 1);
                    assertEquals(rs.getInt("FNABS"), 1);
                    assertEquals(rs.getString(4), "HelloWorld");
                    assertEquals(rs.getString("FNCONCAT"), "HelloWorld");
                    assertEquals(rs.getString(5), "HELLO");
                    assertEquals(rs.getString("FNUPPER"), "HELLO");
                    assertEquals(rs.getString(6), "hello");
                    assertEquals(rs.getString("FNLOWER"), "hello");
                    assertEquals(rs.getString(7), "Hello  ");
                    assertEquals(rs.getString("FNLTRIM"), "Hello  ");
                    assertEquals(rs.getString(8), "  Hello");
                    assertEquals(rs.getString("FNRTRIM"), "  Hello");
                    assertEquals(rs.getInt(9), 5);
                    assertEquals(rs.getInt("FNLENGTH"), 5);
                    assertEquals(rs.getInt(10), 3);
                    assertEquals(rs.getInt("FNPOSITION"), 3);
                    assertEquals(rs.getInt(11), 1);
                    assertEquals(rs.getInt("FNMOD"), 1);
                    assertEquals(rs.getDouble(12), 3);
                    assertEquals(rs.getDouble("FNSQRT"), 3);
                    assertEquals(rs.getString(13), "ll");
                    assertEquals(rs.getString("FNSUBSTRING"), "ll");
                    assertThrows(SQLException.class, () -> rs.getString(14));
                    assertFalse(rs.next());
                }
            }

            try (Statement stmt = conn.createStatement()) {
                stmt.setEscapeProcessing(false);
                try (ResultSet rs = stmt.executeQuery("SELECT {d '2021-11-01'} AS D")) {
                    fail("Expected to fail");
                } catch (SQLException e) {
                    // ignore
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteQueryTimeoutAsyncOperation() throws Exception {
        Properties config = new Properties();
        config.setProperty(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), "true");
        try (Connection conn = getJdbcConnection(config)) {
            try (Statement stmt = conn.createStatement()) {
                long woTimeoutStart = System.currentTimeMillis();
                final String query = "SELECT count(), sum(sipHash64(number)) " +
                        "FROM numbers(1000000000) " +
                        "SETTINGS max_threads = 1;";
                try (ResultSet rs = stmt.executeQuery(query)) {
                    assertTrue(rs.next());
                }
                long woTimeoutTime = System.currentTimeMillis() - woTimeoutStart;

                int queryTimeoutMs = (int) (woTimeoutTime * 0.75);
                stmt.setQueryTimeout((int) TimeUnit.MILLISECONDS.toSeconds(queryTimeoutMs));

                long wTimeoutStart = System.currentTimeMillis();
                expectThrows(SQLTimeoutException.class, () -> {
                    try (ResultSet rs = stmt.executeQuery(query)) {
                        assertTrue(rs.next());
                    }
                });
                long wTimeoutTime = System.currentTimeMillis() - wTimeoutStart;
                assertTrue(Math.abs(wTimeoutTime - queryTimeoutMs) < 1000);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteQueryTimeoutServerTimeout() throws Exception {

        long woTimeoutTime;
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                long woTimeoutStart = System.currentTimeMillis();
                final String query = "SELECT count(), sum(sipHash64(number)) " +
                        "FROM numbers(1000000000) " +
                        "SETTINGS max_threads = 1;";
                try (ResultSet rs = stmt.executeQuery(query)) {
                    assertTrue(rs.next());
                }
                woTimeoutTime = System.currentTimeMillis() - woTimeoutStart;
            }
        }

        int queryTimeoutMs = (int) (woTimeoutTime * 0.75);
        Properties config = new Properties();
        config.setProperty(ClientConfigProperties.serverSetting("max_execution_time"), String.valueOf(TimeUnit.MILLISECONDS.toSeconds(queryTimeoutMs)));
        try (Connection conn = getJdbcConnection(config)) {
            try (Statement stmt = conn.createStatement()) {
                final String query = "SELECT count(), sum(sipHash64(number)) " +
                        "FROM numbers(1000000000) " +
                        "SETTINGS max_threads = 1;";

                long wTimeoutStart = System.currentTimeMillis();
                expectThrows(SQLTimeoutException.class, () -> {
                    try (ResultSet rs = stmt.executeQuery(query)) {
                        assertTrue(rs.next());
                    }
                });
                long wTimeoutTime = System.currentTimeMillis() - wTimeoutStart;
                assertTrue(Math.abs(wTimeoutTime - queryTimeoutMs) < 1000);
            }
        }

        // test async because it wraps exceptions
        config = new Properties();
        config.setProperty(ClientConfigProperties.serverSetting("max_execution_time"), String.valueOf(TimeUnit.MILLISECONDS.toSeconds(queryTimeoutMs)));
        config.setProperty(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), "true");
        try (Connection conn = getJdbcConnection(config)) {
            try (Statement stmt = conn.createStatement()) {
                final String query = "SELECT count(), sum(sipHash64(number)) " +
                        "FROM numbers(1000000000) " +
                        "SETTINGS max_threads = 1;";

                long wTimeoutStart = System.currentTimeMillis();
                expectThrows(SQLTimeoutException.class, () -> {
                    try (ResultSet rs = stmt.executeQuery(query)) {
                        assertTrue(rs.next());
                    }
                });
                long wTimeoutTime = System.currentTimeMillis() - wTimeoutStart;
                assertTrue(Math.abs(wTimeoutTime - queryTimeoutMs) < 1000);
            }
        }
    }

    @DataProvider(name = "testSettingRolesDP")
    public static Object[][] testSettingRolesDP() {
        return new Object[][] {
                {SqlParserFacade.SQLParser.JAVACC},
                {SqlParserFacade.SQLParser.ANTLR4_PARAMS_PARSER},
                {SqlParserFacade.SQLParser.ANTLR4},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "testSettingRolesDP", dataProviderClass = StatementTest.class)
    public void testSettingRole(SqlParserFacade.SQLParser parser) throws SQLException {
        if (earlierThan(24, 4)) {//Min version is 24.4
            return;
        }

        String suffix = "_" + RandomStringUtils.insecure().next(8, true, true);
        String user = "some_user" + suffix;
        String role1 = "role1" + suffix;
        String role2 = "role2" + suffix;
        String role3 = "role3" + suffix;
        List<String> roles = Arrays.asList(role1, role2, role3);
        String roleNames = "'" + String.join("','", roles) + "'";

        final String userPass = "^1A" + RandomStringUtils.random(12, true, true) + "3B$";
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser.name());
        try (ConnectionImpl adminConn = (ConnectionImpl) getJdbcConnection(properties);
             Statement adminStmt = adminConn.createStatement()) {
            try {
                adminStmt.execute("CREATE ROLE " + String.join(", ", roles));
                adminStmt.execute("CREATE USER " + user + " IDENTIFIED BY '" + userPass + "'");
                waitForAllReplicas("roles", "name IN (" + roleNames + ")", roles.size());
                waitForAllReplicas("users", "name = '" + user + "'", 1);
                adminStmt.execute("GRANT " + String.join(", ", roles) + " TO " + user);
                adminStmt.execute("SET DEFAULT ROLE NONE TO " + user);
                waitForAllReplicas("role_grants", "user_name = '" + user + "' AND granted_role_is_default = 0",
                        roles.size());

                Properties info = new Properties();
                info.setProperty("user", user);
                info.setProperty("password", userPass);
                info.setProperty(DriverProperties.SQL_PARSER.getKey(), parser.name());
                try (ConnectionImpl conn = new ConnectionImpl(getEndpointString(), info)) {
                    GenericRecord dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 0);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE " + role1);
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 1);
                    assertEquals(dataRecord.getList(1).get(0), role1);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE " + role2);
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 1);
                    assertEquals(dataRecord.getList(1).get(0), role2);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE NONE");
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 0);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE \"" + role1 + "\",\"" + role2 + "\"");
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 2);
                    assertEquals(dataRecord.getList(1).get(0), role1);
                    assertEquals(dataRecord.getList(1).get(1), role2);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE \"" + role1 + "\",\"" + role2 + "\",\"" + role3 + "\"");
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 3);
                    assertEquals(dataRecord.getList(1).get(0), role1);
                    assertEquals(dataRecord.getList(1).get(1), role2);
                    assertEquals(dataRecord.getList(1).get(2), role3);
                }


                Properties disableSavingRoles = new Properties();
                disableSavingRoles.setProperty("user", user);
                disableSavingRoles.setProperty("password", userPass);
                disableSavingRoles.setProperty(DriverProperties.REMEMBER_LAST_SET_ROLES.getKey(), "false");
                disableSavingRoles.setProperty(DriverProperties.SQL_PARSER.getKey(), parser.name());
                try (ConnectionImpl conn = new ConnectionImpl(getEndpointString(), disableSavingRoles)) {
                    GenericRecord dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 0);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE " + role1);
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 0);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE " + role2);
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 0);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE NONE");
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 0);


                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE \"" + role1 + "\",\"" + role2 + "\"");
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 0);

                    try (Statement stmt = conn.createStatement()) {
                        stmt.execute("SET ROLE \"" + role1 + "\",\"" + role2 + "\",\"" + role3 + "\"");
                    }

                    dataRecord = conn.getClient().queryAll("SELECT currentRoles()").get(0);
                    assertEquals(dataRecord.getList(1).size(), 0);
                }
            } finally {
                adminStmt.execute("DROP USER IF EXISTS " + user);
                adminStmt.execute("DROP ROLE IF EXISTS " + String.join(", ", roles));
            }
        }
    }

    @Test
    public void testGettingArrays() throws Exception {
        try (ConnectionImpl conn = (ConnectionImpl) getJdbcConnection();
             Statement stmt = conn.createStatement()) {

            ResultSet rs = stmt.executeQuery("SELECT [] as empty_array, [1, 2, 3] as number_array, " +
                    " ['val1', 'val2', 'val3'] as str_array");

            assertTrue(rs.next());
            Array emptyArray = rs.getArray("empty_array");
            assertEquals(((Object[]) emptyArray.getArray()).length, 0);
            Array numberArray = rs.getArray("number_array");
            assertEquals(((Object[]) numberArray.getArray()).length, 3);
            System.out.println(((Object[]) numberArray.getArray())[0].getClass().getName());
            assertEquals(numberArray.getArray(), new short[]{1, 2, 3});
            Array stringArray = rs.getArray("str_array");
            assertEquals(((Object[]) stringArray.getArray()).length, 3);
            assertEquals(Arrays.stream(((Object[]) stringArray.getArray())).toList(), Arrays.asList("val1", "val2", "val3"));
        }
    }

    @Test(groups = {"integration"})
    public void testConnectionExhaustion() throws Exception {
        int maxNumConnections = 3;
        Properties properties = new Properties();
        properties.put(ClientConfigProperties.HTTP_MAX_OPEN_CONNECTIONS.getKey(), "" + maxNumConnections);
        properties.put(ClientConfigProperties.CONNECTION_REQUEST_TIMEOUT.getKey(), "" + 1000); // 1 sec connection req timeout

        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                for (int i = 0; i < maxNumConnections * 2; i++) {
                    stmt.executeQuery("SELECT number FROM system.numbers LIMIT 100");
                }
            }
        }

        properties.put(DriverProperties.RESULTSET_AUTO_CLOSE.getKey(), "false");
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                try {
                    for (int i = 0; i < maxNumConnections * 2; i++) {
                        stmt.executeQuery("SELECT number FROM system.numbers LIMIT 100");
                    }
                    fail("Exception expected");
                } catch (SQLException e) {
                    // ignore
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testCancelOnCluster() throws Exception {
        // Generate non-existing cluster name to cause error
        String testCluster = "test_cluster_" + RandomStringUtils.randomAlphanumeric(10);
        Properties p = new Properties();
        p.setProperty(DriverProperties.CLUSTER_NAME.getKey(), testCluster);
        try (Connection conn = getJdbcConnection(p)) {
            try (StatementImpl stmt = (StatementImpl) conn.createStatement();
                    ResultSet rs = stmt.executeQuery("SELECT 1")) { // to fill queryId
                try {
                    stmt.cancel();
                    fail("Should have thrown an exception for missing cluster");
                } catch (SQLException e) {
                    assertTrue(e.getMessage().contains(testCluster), "Exception should mention the missing cluster");
                }
            }
        }

        // no cluster set - check no exception. actual cancelation is tested elsewhere
        try (Connection conn = getJdbcConnection()) {
            try (StatementImpl stmt = (StatementImpl) conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1")) { // to fill queryId
                stmt.cancel();
            }
        }
    }

    @Test(groups = {"integration"})
    public void testConcurrentCancel() throws Exception {
        int maxNumConnections = 3;
        Properties p = new Properties();
        p.put(ClientConfigProperties.HTTP_MAX_OPEN_CONNECTIONS.getKey(), String.valueOf(maxNumConnections));
        try (Connection conn = getJdbcConnection()) {
            try (StatementImpl stmt = (StatementImpl) conn.createStatement()) {
                stmt.executeQuery("SELECT number FROM system.numbers LIMIT 1000000");
                stmt.cancel();
            }
            for (int i = 0; i < maxNumConnections; i++) {
                try (StatementImpl stmt = (StatementImpl) conn.createStatement()) {
                    final int threadNum = i;
                    log.info("Starting thread {}", threadNum);
                    final CountDownLatch latch = new CountDownLatch(1);
                    Thread t = new Thread(() -> {
                        try {
                            latch.countDown();
                            ResultSet rs = stmt.executeQuery("SELECT number FROM system.numbers LIMIT 10000000");
                        } catch (SQLException e) {
                            log.error("Error in thread {}", threadNum, e);
                        }
                    });
                    t.start();

                    latch.await();
                    stmt.cancel();
                }
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testCancelWhenQueryIsNotRunningDP")
    public void testCancelWhenQueryIsNotRunning(boolean asyncOperations) throws Exception {
        Properties p = new Properties();
        p.setProperty(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), String.valueOf(asyncOperations));
        if (isVersionMatch("[26.10,)")) {
            p.setProperty(ClientConfigProperties.serverSetting("kill_throw_if_noop"), "1");
        }
        try (Connection conn = getJdbcConnection(p);
             Statement stmt = conn.createStatement()) {
            stmt.cancel();

            try (ResultSet rs = stmt.executeQuery("SELECT 1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 1);
            }
            stmt.cancel();

            try (ResultSet rs = stmt.executeQuery("SELECT 2")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 2);
            }
        }

        String testCluster = "test_cluster_" + RandomStringUtils.randomAlphanumeric(10);
        p.setProperty(DriverProperties.CLUSTER_NAME.getKey(), testCluster);
        try (Connection conn = getJdbcConnection(p);
             Statement stmt = conn.createStatement()) {
            SQLException e = expectThrows(SQLException.class, stmt::cancel);
            assertTrue(e.getMessage().contains(testCluster), "Exception should mention the missing cluster");
        }
    }

    @DataProvider
    public static Object[][] testCancelWhenQueryIsNotRunningDP() {
        return new Object[][] {
                {false},
                {true},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "testCancelWhenQueryIsNotRunningDP")
    public void testCancelIgnoresNothingToKillError(boolean asyncOperations) throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();
        try {
            // Response of a server with `kill_throw_if_noop` enabled
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withRequestBody(WireMock.matching("KILL QUERY WHERE .*"))
                    .willReturn(WireMock.serverError()
                            .withHeader("X-ClickHouse-Exception-Code", String.valueOf(ServerException.NOTHING_TO_KILL))
                            .withBody("Code: 785. DB::Exception: No query to kill. (NOTHING_TO_KILL)"))
                    .build());

            Properties p = new Properties();
            p.setProperty(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), "false");
            p.setProperty(ClientConfigProperties.SERVER_TIMEZONE.getKey(), "UTC"); // no server info query
            p.setProperty(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), String.valueOf(asyncOperations));
            try (Connection conn = new ConnectionImpl("jdbc:clickhouse://localhost:" + mockServer.port() + "/default", p);
                 Statement stmt = conn.createStatement()) {
                stmt.cancel();
            }
            mockServer.verify(1, WireMock.postRequestedFor(WireMock.anyUrl())
                    .withRequestBody(WireMock.matching("KILL QUERY WHERE .*")));
        } finally {
            mockServer.stop();
        }
    }

    @DataProvider(name = "testStatementAfterNoResponseDP")
    public static Object[][] testStatementAfterNoResponseDP() {
        return new Object[][] {
                {"INSERT INTO t VALUES (1)", false, false, false},
                {"INSERT INTO t VALUES (?)", true, false, false},
                {"INSERT INTO t VALUES (?)", true, true, false},
                {"SELECT 41 + ?", true, false, true},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "testStatementAfterNoResponseDP")
    public void testStatementIsSentAgainAfterNoResponseOnlyForRead(String sql, boolean prepared, boolean batch,
                                                                    boolean sentAgain) throws Exception {
        String requestSql = sql.replace("?", "1");
        // RowBinaryWithNamesAndTypes: one column `x Int32` and one row with the value 42
        byte[] result = {1, 1, 'x', 5, 'I', 'n', 't', '3', '2', 42, 0, 0, 0};
        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().dynamicPort().notifier(new ConsoleNotifier(false)));
        mockServer.start();
        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withRequestBody(WireMock.containing(requestSql))
                    .inScenario("NoResponse")
                    .whenScenarioStateIs(Scenario.STARTED)
                    .willSetStateTo("Failed")
                    .willReturn(WireMock.aResponse().withFault(Fault.EMPTY_RESPONSE))
                    .build());
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withRequestBody(WireMock.containing(requestSql))
                    .inScenario("NoResponse")
                    .whenScenarioStateIs("Failed")
                    .willReturn(WireMock.aResponse()
                            .withHeader("X-ClickHouse-Summary", "{ \"written_rows\": \"1\"}")
                            .withBody(result))
                    .build());

            Properties p = new Properties();
            p.setProperty(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), "false");
            p.setProperty(ClientConfigProperties.SERVER_TIMEZONE.getKey(), "UTC"); // no server info query
            try (Connection conn = new ConnectionImpl("jdbc:clickhouse://localhost:" + mockServer.port() + "/default", p)) {
                if (!prepared) {
                    try (Statement stmt = conn.createStatement()) {
                        assertThrows(SQLException.class, () -> stmt.executeUpdate(sql));
                    }
                } else {
                    try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                        stmt.setInt(1, 1);
                        if (sentAgain) {
                            try (ResultSet rs = stmt.executeQuery()) {
                                assertTrue(rs.next());
                                assertEquals(rs.getInt(1), 42);
                            }
                        } else if (batch) {
                            stmt.addBatch();
                            assertThrows(SQLException.class, stmt::executeBatch);
                        } else {
                            assertThrows(SQLException.class, stmt::executeUpdate);
                        }
                    }
                }
            }
            mockServer.verify(sentAgain ? 2 : 1, WireMock.postRequestedFor(WireMock.anyUrl())
                    .withRequestBody(WireMock.containing(requestSql)));
        } finally {
            mockServer.stop();
        }
    }

    /**
     * Waits until the given query id appears in {@code system.processes}, so we know the operation has actually
     * started on the server before attempting to cancel it. Uses a dedicated connection (no session) to observe.
     */
    private boolean waitForQueryToStart(String queryId, int timeoutSeconds) throws Exception {
        if (queryId == null) {
            return false;
        }
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(timeoutSeconds);
        while (System.currentTimeMillis() < deadline) {
            try (Connection conn = getJdbcConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT count() FROM system.processes WHERE query_id = '" + queryId + "'")) {

                if (rs.next() && rs.getLong(1) > 0) {
                    return true;
                }
            }
            Thread.sleep(200);
        }
        return false;
    }

    private String waitForQueryId(StatementImpl stmt, int timeoutSeconds) throws Exception {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(timeoutSeconds);
        while (System.currentTimeMillis() < deadline) {
            String queryId = stmt.getLastQueryId();
            if (queryId != null && !queryId.isEmpty()) {
                return queryId;
            }
            Thread.sleep(50);
        }
        return null;
    }

    @Test(groups = {"integration"})
    public void testCancelQueryWithSession() throws Exception {
        if (isCloud() || ClickHouseServerForTest.isCluster()) {
            throw new SkipException("Cloud + HTTP doesn't work well. Enough to test locally");
        }

        String sessionId = "test-session-" + UUID.randomUUID();
        Properties properties = new Properties();
        Session session = new Session();
        session.setSessionId(sessionId);
        session.applyTo(properties);
        try (Connection conn = getJdbcConnection(properties)) {
            testCancelQueryWithSessionValidation(conn, sessionId);
        }

        // Test case when session id is in custom_http_header
        properties = new Properties();
        properties.put(DriverProperties.CUSTOM_HTTP_PARAMS.getKey(), "session_id=" + sessionId);
        try (Connection conn = getJdbcConnection(properties)) {
            testCancelQueryWithSessionValidation(conn, sessionId);
        }
    }

    private void testCancelQueryWithSessionValidation(Connection conn, String sessionId) throws Exception {
        try (StatementImpl stmt = (StatementImpl) conn.createStatement()) {
            stmt.getLocalSettings().setSessionId(sessionId);
            stmt.setQueryTimeout(30); // safety net so a failed cancel cannot hang the test

            final AtomicReference<Throwable> threadError = new AtomicReference<>();
            final CountDownLatch started = new CountDownLatch(1);
            Thread worker = new Thread(() -> {
                started.countDown();
                // Long-running query that only completes when killed.
                try (ResultSet rs = stmt.executeQuery("SELECT count() FROM system.numbers_mt")) {
                    rs.next();
                } catch (Throwable t) {
                    System.out.println("Error: " + t.getMessage());
                    threadError.set(t);
                }
            });
            worker.start();
            started.await();

            String queryId = waitForQueryId(stmt, 15);
            assertNotNull(queryId, "Query id was not assigned in time");
            assertTrue(waitForQueryToStart(queryId, 15), "Query did not start on the server in time");

            // Cancel from the main thread - must not throw SESSION_IS_LOCKED.
            stmt.cancel();

            worker.join(TimeUnit.SECONDS.toMillis(20));
            assertFalse(worker.isAlive(), "Query was not cancelled and is still running");
        }
    }

    @Test(groups = {"integration"})
    public void testCancelInsertWithSession() throws Exception {
        if (isCloud() || ClickHouseServerForTest.isCluster()) {
            throw new SkipException("Cloud + HTTP doesn't work well. Enough to test locally");
        }
        // Regression test for #2690 covering a long-running INSERT executed inside a session.
        String tableName = getDatabase() + ".cancel_insert_with_session";
        String sessionId = "test-session-" + UUID.randomUUID();
        Properties properties = new Properties();
        properties.put(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        Session session = new Session();
        session.setSessionId(sessionId);
        session.applyTo(properties);
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement setup = conn.createStatement()) {
                setup.execute("DROP TABLE IF EXISTS " + tableName);
                setup.execute("CREATE TABLE " + tableName + " (num UInt64) ORDER BY ()");
            }

            try (StatementImpl stmt = (StatementImpl) conn.createStatement()) {
                stmt.getLocalSettings().setSessionId(sessionId);
                stmt.setQueryTimeout(30); // safety net so a failed cancel cannot hang the test

                final AtomicReference<Throwable> threadError = new AtomicReference<>();
                final CountDownLatch started = new CountDownLatch(1);
                Thread worker = new Thread(() -> {
                    started.countDown();
                    // Long-running insert that only completes when killed.
                    try {
                        stmt.executeUpdate("INSERT INTO " + tableName + " SELECT number FROM system.numbers_mt");
                    } catch (Throwable t) {
                        threadError.set(t);
                    }
                });
                worker.start();
                started.await();

                String queryId = waitForQueryId(stmt, 15);
                assertNotNull(queryId, "Query id was not assigned in time");
                assertTrue(waitForQueryToStart(queryId, 15), "Insert did not start on the server in time");

                // Cancel from the main thread - must not throw SESSION_IS_LOCKED.
                stmt.cancel();

                worker.join(TimeUnit.SECONDS.toMillis(20));
                assertFalse(worker.isAlive(), "Insert was not cancelled and is still running");
            } finally {
                try (Statement cleanup = conn.createStatement()) {
                    cleanup.execute("DROP TABLE IF EXISTS " + tableName);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testUnsupportedFormat() throws Exception {
        Properties config1 = new Properties();
        config1.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "");
        try (Connection conn = getJdbcConnection(config1);
             Statement stmt = conn.createStatement()) {
            SQLException ex = Assert.expectThrows(SQLException.class, () -> stmt.executeQuery("SELECT 1 FORMAT JSON"));
            assertTrue(ex.getMessage().contains("received format 'JSON'"), "Unexpected message: " + ex.getMessage());
            assertTrue(ex.getMessage().contains("'format' property configuration"), "Unexpected message: " + ex.getMessage());
        }

        Properties config2 = new Properties();
        config2.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), ClickHouseFormat.CSV.name());
        try (Connection conn = getJdbcConnection(config2);
             Statement stmt = conn.createStatement()) {
            SQLException ex = Assert.expectThrows(SQLException.class, () -> stmt.executeQuery("SELECT 1"));
            assertTrue(ex.getMessage().contains("received format 'CSV'"), "Unexpected message: " + ex.getMessage());
            assertTrue(ex.getMessage().contains("'format' property configuration"), "Unexpected message: " + ex.getMessage());
        }
    }

    @Test(groups = {"integration"})
    public void testEmptyFormatConfigurationBehavior() throws Exception {
        Properties config = new Properties();
        config.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "");
        try (Connection conn = getJdbcConnection(config);
             Statement stmt = conn.createStatement()) {

            stmt.execute("CREATE TABLE IF NOT EXISTS test_empty_format_tb (id Int32, name String) ENGINE = Memory");
            try {
                int updateCount = stmt.executeUpdate("INSERT INTO test_empty_format_tb VALUES (1, 'hello')");
                assertEquals(updateCount, 1);

                SQLException exQuery = Assert.expectThrows(SQLException.class, () -> stmt.executeQuery("SELECT 1"));
                assertTrue(exQuery.getMessage().contains("received format 'TabSeparated'"), "Unexpected message: " + exQuery.getMessage());

                SQLException exExec = Assert.expectThrows(SQLException.class, () -> stmt.execute("SELECT 1"));
                assertTrue(exExec.getMessage().contains("received format 'TabSeparated'"), "Unexpected message: " + exExec.getMessage());

                try (ResultSet rsMeta = conn.getMetaData().getTables(null, conn.getSchema(), "test_empty_format_tb", null)) {
                    assertTrue(rsMeta.next());
                    assertEquals(rsMeta.getString("TABLE_NAME"), "test_empty_format_tb");
                }

                try (ResultSet rs = stmt.executeQuery("SELECT 1 AS num FORMAT RowBinaryWithNamesAndTypes")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt("num"), 1);
                    assertFalse(rs.next());
                }
            } finally {
                stmt.execute("DROP TABLE IF EXISTS test_empty_format_tb");
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testJSONEachRowFormatDP")
    public void testJSONEachRowFormat(Class<JsonParserFactory> parserFactory) throws Exception {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JSON_PARSER_FACTORY.getKey(), parserFactory.getName());
        properties.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "JSONEachRow");
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT 1 AS num, 'test' AS str")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt("num"), 1);
                    assertEquals(rs.getString("str"), "test");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testJSONEachRowFormatDP")
    public void testJSONEachRowFormatWithSqlClause(Class<JsonParserFactory> parserFactory) throws Exception {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.JSON_PARSER_FACTORY.getKey(), parserFactory.getName());
        properties.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "");
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT 1 AS num, 'test' AS str FORMAT JSONEachRow")) {
                    assertTrue(rs.next());
                    assertEquals(rs.getInt("num"), 1);
                    assertEquals(rs.getString("str"), "test");
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testJSONEachRowFormatRequiresParserFactory() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "JSONEachRow");
        try (Connection conn = getJdbcConnection(properties);
             Statement stmt = conn.createStatement()) {
            try {
                stmt.executeQuery("SELECT 1 AS num");
                fail("Expected SQLException");
            } catch (SQLException e) {
                assertTrue(e.getMessage().contains(DriverProperties.JSON_PARSER_FACTORY.getKey()),
                        "Unexpected message: " + e.getMessage());
            }
        }
    }

    @DataProvider
    public static Object[][] testJSONEachRowFormatDP() {
        return new Object[][] {
                {JacksonJsonParserFactory.class},
                {GsonJsonParserFactory.class},
        };
    }

    @Test(groups = "integration")
    void testWithClause() throws Exception {
        int count = 0;
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("with data as (SELECT number FROM numbers(100)) select * from data");
                ResultSet rs = stmt.getResultSet();
                while (rs.next()) {
                    count++;
                }
            }
        }
        assertEquals(count, 100);
    }

    @Test(groups = {"integration"})
    public void testSwitchDatabase() throws Exception {
        String databaseName = getDatabase() + "_test_switch";
        String createSql = "CREATE TABLE IF NOT EXISTS switchDatabaseWithUse (id UInt8, words String) ORDER BY ()";
        String createSqlInDb = "CREATE TABLE IF NOT EXISTS switchDatabaseWithUse" + onCluster() + " (id UInt8, words String) ORDER BY ()";
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("DROP TABLE IF EXISTS switchDatabaseWithUse");
                assertEquals(stmt.executeUpdate(createSql), 0);
                assertEquals(stmt.executeUpdate("CREATE DATABASE IF NOT EXISTS \"" + databaseName + "\"" + onCluster()), 0);
                assertFalse(stmt.execute("USE \"" + databaseName + "\""));
                assertEquals(stmt.executeUpdate(createSqlInDb), 0);
            }

            try {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("USE system");
                    ResultSet rs = stmt.executeQuery("SELECT name FROM settings LIMIT 1;");
                    assertTrue(rs.next());
                    assertNotNull(rs.getString(1));
                    assertFalse(rs.next());
                    stmt.execute("USE \"" + databaseName + "\"");
                    rs = stmt.executeQuery("SHOW TABLES LIMIT 1");
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "switchDatabaseWithUse");
                    assertFalse(rs.next());
                }
            } finally {
                try (Statement stmt = conn.createStatement()) {
                    stmt.executeUpdate("DROP DATABASE IF EXISTS \"" + databaseName + "\"" + onCluster());
                    stmt.executeUpdate("DROP TABLE IF EXISTS switchDatabaseWithUse");
                }
            }
        }
    }


    @Test(groups = {"integration"})
    public void testNewLineSQLParsing() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("DROP TABLE IF EXISTS balance");
            }
            String engine = ClickHouseServerForTest.isCluster() ? "ReplicatedReplacingMergeTree" : "ReplacingMergeTree";
            String sqlCreate = "CREATE TABLE balance ( `id` UUID, `currency` String, `amount` Decimal(64, 18), `create_time` DateTime64(6), `_version` UInt64, `_sign` UInt8 ) ENGINE = " + engine + " PRIMARY KEY id ORDER BY id;";
            try (Statement stmt = conn.createStatement()) {
                int r = stmt.executeUpdate(sqlCreate);
                assertEquals(r, 0);
            }
            try {
                waitForTableOnAllReplicas("balance");
                try (Statement stmt = conn.createStatement()) {
                    String sqlInsert = "INSERT INTO balance VALUES (generateUUIDv4(), 'EUR', '42.42', now(), 144, 255);";
                    int r = stmt.executeUpdate(sqlInsert);
                    assertEquals(r, 1);
                }
                try (Statement stmt = conn.createStatement()) {
                    String sqlSelect = new StringBuilder("-- SELECT amount FROM balance FINAL;\n")
                            .append("SELECT amount FROM balance FINAL;").toString();
                    ResultSet rs = stmt.executeQuery(sqlSelect);
                    assertTrue(rs.next());
                }
            try (Statement stmt = conn.createStatement()) {
                String sqlSelect = new StringBuilder("-- SELECT * FROM balance\n")
                        .append("\n")
                        .append("WITH balance_cte AS (\n")
                        .append("SELECT\n")
                        .append("id, currency, amount\n")
                        .append("FROM balance\n")
                        .append("LIMIT 10\n")
                        .append(")\n")
                        .append("SELECT * FROM balance_cte;").toString();
                ResultSet rs = stmt.executeQuery(sqlSelect);
                assertTrue(rs.next());
                assertFalse(rs.next());
            }
            try (Statement stmt = conn.createStatement()) {
                String sqlSelect = new StringBuilder("-- SELECT amount FROM balance FINAL;\n")
                        .append("\n")
                        .append("SELECT amount FROM balance FINAL;").toString();
                ResultSet rs = stmt.executeQuery(sqlSelect);
                assertTrue(rs.next());
            }
            try (Statement stmt = conn.createStatement()) {
                String sqlSelect = new StringBuilder("-- SELECT amount FROM balance FINAL;\n")
                        .append("\n")
                        .append("SELECT amount /* test */FROM balance FINAL;").toString();
                ResultSet rs = stmt.executeQuery(sqlSelect);
                assertTrue(rs.next());
            }
            try (Statement stmt = conn.createStatement()) {
                String sqlSelect = new StringBuilder("-- SELECT amount FROM balance FINAL;\n")
                        .append("\n")
                        .append("SELECT amount FROM balance FINAL; /* test */").toString();
                ResultSet rs = stmt.executeQuery(sqlSelect);
                assertTrue(rs.next());
            }
            try (Statement stmt = conn.createStatement()) {
                String sqlSelect = new StringBuilder("-- SELECT amount FROM balance FINAL;\n")
                        .append("\n")
                        .append("SELECT amount FROM balance FINAL; /* test */ -- SELECT 1").toString();
                ResultSet rs = stmt.executeQuery(sqlSelect);
                assertTrue(rs.next());
            }
            } finally {
                try (Statement stmt = conn.createStatement()) {
                    stmt.executeUpdate("DROP TABLE IF EXISTS balance");
                }
            }
        }
    }


    @Test(groups = {"integration"})
    public void testNullableFixedStringType() throws Exception {
        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF))) {
            try (Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("DROP TABLE IF EXISTS `data_types`");
            }
            String sqlCreate = "CREATE TABLE `data_types` (`f1` FixedString(4),`f2` LowCardinality(FixedString(4)), `f3` Nullable(FixedString(4)), `f4` LowCardinality(Nullable(FixedString(4))) ) ORDER BY ();";
            try (Statement stmt = conn.createStatement()) {
                int r = stmt.executeUpdate(sqlCreate);
                assertEquals(r, 0);
            }
            try {
                waitForTableOnAllReplicas("data_types");
                try (Statement stmt = conn.createStatement()) {
                    String sqlInsert = "INSERT INTO `data_types` VALUES ('val1', 'val2', 'val3', 'val4')";
                    int r = stmt.executeUpdate(sqlInsert);
                    assertEquals(r, 1);
                }
                try (Statement stmt = conn.createStatement()) {
                    String sqlSelect = "SELECT * FROM `data_types`";
                    ResultSet rs = stmt.executeQuery(sqlSelect);
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "val1");
                    assertEquals(rs.getString(2), "val2");
                    assertEquals(rs.getString(3), "val3");
                    assertEquals(rs.getString(4), "val4");
                    assertFalse(rs.next());
                }
                try (Statement stmt = conn.createStatement()) {
                    String sqlSelect = "SELECT f4 FROM `data_types`";
                    ResultSet rs = stmt.executeQuery(sqlSelect);
                    assertTrue(rs.next());
                    assertEquals(rs.getString(1), "val4");
                }
            } finally {
                try (Statement stmt = conn.createStatement()) {
                    stmt.executeUpdate("DROP TABLE IF EXISTS `data_types`");
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testWasNullFlagArray() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            String sql = "SELECT NULL, ['value1', 'value2']";
            Statement stmt = conn.createStatement();
            stmt.executeQuery(sql);
            ResultSet rs = stmt.getResultSet();
            assertTrue(rs.next());
            int val = rs.getInt(1);
            assertTrue(rs.wasNull());
            Array arr = rs.getArray(2);
            assertFalse(rs.wasNull());
            assertNotNull(arr);
            Object[] values = (Object[]) arr.getArray();
            assertNotNull(values);
            assertEquals(values.length, 2);
            assertEquals(values[0], "value1");
            assertEquals(values[1], "value2");
        }

        try (Connection conn = getJdbcConnection()) {
            String sql = "SELECT NULL, ['value1', 'value2'] AS array";
            Statement stmt = conn.createStatement();
            stmt.executeQuery(sql);
            ResultSet rs = stmt.getResultSet();
            assertTrue(rs.next());
            int val = rs.getInt(1);
            assertTrue(rs.wasNull());
            Array arr = rs.getArray("array");
            assertFalse(rs.wasNull());
            assertNotNull(arr);
            Object[] values = (Object[]) arr.getArray();
            assertNotNull(values);
            assertEquals(values.length, 2);
            assertEquals(values[0], "value1");
            assertEquals(values[1], "value2");
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testMaxRowsDP")
    public void testMaxRows(Map<String, String> props, Long maxRows, boolean exactMatch) throws Exception {
        Properties p = new Properties();
        p.putAll(props);
        try (Connection conn = getJdbcConnection(p)) {
            try (Statement stmt = conn.createStatement()) {
                if (maxRows != null) {
                    stmt.setMaxRows(maxRows.intValue());
                    assertEquals(stmt.getMaxRows(), maxRows.intValue());
                    assertEquals(stmt.getLargeMaxRows(), maxRows);
                }

                for (int i = 0; i < 3; i++) { // to check that subsequent queries are not affected
                    int count = 0;
                    try (ResultSet rs = stmt.executeQuery("SELECT * FROM generate_series(0, 100000)")) {
                        int lastRow = 0;
                        while (rs.next()) {
                            count++;
                            if (rs.isLast()) {
                                lastRow = rs.getRow();
                            }
                        }

                        int expectedRows = maxRows == null || maxRows == 0L ? 100001 : maxRows.intValue();

                        if (exactMatch) {
                            assertEquals(lastRow, expectedRows);
                            assertEquals(count, expectedRows);
                        } else {
                            // MaxRows limits the number of row with rounding to the size of the block
                            // https://clickhouse.com/docs/en/operations/settings/query-complexity#setting-max_result_rows
                            // https://clickhouse.com/docs/en/operations/settings/query-complexity#result-overflow-mode
                            assertTrue(count > 0 && count < 100001);
                        }
                    }
                }

                // check that settings can be reset
                {
                    int expectedRows = 100001;
                    stmt.setMaxRows(0);
                    try (ResultSet rs = stmt.executeQuery("SELECT * FROM generate_series(0, 100000)")) {
                        int lastRow = 0;
                        int count = 0;
                        while (rs.next()) {
                            count++;
                            if (rs.isLast()) {
                                lastRow = rs.getRow();
                            }
                        }

                        if (props.containsKey(ClientConfigProperties.serverSetting(ServerSettings.MAX_RESULT_ROWS))) {
                            assertTrue(count > 0 && count < expectedRows);
                        } else {
                            assertEquals(lastRow, expectedRows);
                            assertEquals(count, expectedRows);
                        }
                    }
                }
            }
        }
    }

    @DataProvider(name = "testMaxRowsDP")
    static Object[][] testMaxRowsDP() {
        Map<String, String> userDefinedMaxResultRows = new HashMap<>();
        userDefinedMaxResultRows.put(ClientConfigProperties.serverSetting(ServerSettings.MAX_RESULT_ROWS), "1000");
        userDefinedMaxResultRows.put(ClientConfigProperties.serverSetting(ServerSettings.RESULT_OVERFLOW_MODE), ServerSettings.RESULT_OVERFLOW_MODE_BREAK);


        return new Object[][] {
                {Collections.emptyMap(), null, true},
                {Collections.emptyMap(), 0L, true},
                {Collections.emptyMap(), 100L, true},
                {userDefinedMaxResultRows, 2000L, false },
                {userDefinedMaxResultRows, 500L, true },
        };
    }

    @Test(groups = {"integration"})
    public void testMaxRowsWithOverflowMode() throws Exception {
        Properties props = new Properties();
        props.put(ClientConfigProperties.serverSetting(ServerSettings.MAX_RESULT_ROWS), "1000");
        props.put(ClientConfigProperties.serverSetting(ServerSettings.RESULT_OVERFLOW_MODE), ServerSettings.RESULT_OVERFLOW_MODE_THROW);
        props.put(DriverProperties.USE_MAX_RESULT_ROWS.getKey(), "true");
        try (Connection conn = getJdbcConnection(props)) {
            assertThrows(() -> conn.createStatement().executeQuery("SELECT * FROM generate_series(0, 100000)"));

            try (Statement stmt = conn.createStatement()) {
                stmt.setMaxRows(1000);
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM generate_series(0, 100000)")) {
                    int count = 0;
                    while (rs.next()) {
                        count++;
                    }
                    assertEquals(count, 1000);
                }
                stmt.setMaxRows(0);
                try (ResultSet rs = stmt.executeQuery("SELECT * FROM generate_series(0, 1000)")) {
                    int count = 0;
                    while (rs.next()) {
                        count++;
                    }
                    assertEquals(count, 1001);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testDDLStatements() throws Exception {
        if (isCloud()) {
            return; // skip because we do not want to create extra on cloud instance
        }
        String user = "user011_" + RandomStringUtils.insecure().next(8, true, true);
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                try {
                    Assert.assertFalse(stmt.execute("CREATE USER IF NOT EXISTS '" + user + "' IDENTIFIED BY 'password'"));
                    waitForAllReplicas("users", "name = '" + user + "'", 1);

                    try (ResultSet rs = stmt.executeQuery("SHOW USERS")) {
                        boolean found = false;
                        while (rs.next()) {
                            if (rs.getString("name").equals(user)) {
                                found = true;
                            }
                        }
                        Assert.assertTrue(found);
                    }
                } finally {
                    stmt.execute("DROP USER IF EXISTS '" + user + "'");
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testEnquoteLiteral() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            String[] literals = {"test literal", "with single '", "with double ''", "with triple '''"};
            for (String literal : literals) {
                try (ResultSet rs = stmt.executeQuery("SELECT " + stmt.enquoteLiteral(literal))) {
                    Assert.assertTrue(rs.next());
                    assertEquals(rs.getString(1), literal);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testEnquoteIdentifier() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            Object[][] identifiers = {{"simple_identifier", false}, {"complex identified", true}};
            for (Object[] aCase : identifiers) {
                stmt.enquoteIdentifier((String) aCase[0], (boolean) aCase[1]);
            }
        }
    }

    @DataProvider(name = "ncharLiteralTestData")
    public Object[][] ncharLiteralTestData() {
        return new Object[][]{
                // input, expected output
                {"test", "N'test'"},
                {"O'Reilly", "N'O''Reilly'"},
                {"", "N''"},
                {"test\nnew line", "N'test\nnew line'"},
                {"unicode: こんにちは", "N'unicode: こんにちは'"},
                {"emoji: 😊", "N'emoji: 😊'"},
                {"quote: \"", "N'quote: \"'"}
        };
    }

    @Test(dataProvider = "ncharLiteralTestData")
    public void testEnquoteNCharLiteral(String input, String expected) throws SQLException {
        try (Statement stmt = getJdbcConnection().createStatement()) {
            assertEquals(stmt.enquoteNCharLiteral(input), expected);
        }
    }

    @Test
    public void testEnquoteNCharLiteral_NullInput() throws SQLException {
        try (Statement stmt = getJdbcConnection().createStatement()) {
            Assert.assertThrows(NullPointerException.class, () -> stmt.enquoteNCharLiteral(null));
        }
    }

    @Test(groups = {"integration"})
    public void testIsSimpleIdentifier() throws Exception {
        Object[][] identifiers = new Object[][]{
                // identifier, expected result
                {"Hello", true},
                {"hello_world", true},
                {"Hello123", true},
                {"H", true},  // minimum length
                {"a".repeat(128), true},  // maximum length

                // Test cases from requirements
                {"G'Day", false},
                {"\"\"Bruce Wayne\"\"", false},
                {"GoodDay$", false},
                {"Hello\"\"World", false},
                {"\"\"Hello\"\"World\"\"", false},

                // Additional test cases
                {"", false},  // empty string
                {"123test", false},  // starts with number
                {"_test", false},  // starts with underscore
                {"test-name", false},  // contains hyphen
                {"test name", false},  // contains space
                {"test\"name", false},  // contains quote
                {"test.name", false},  // contains dot
                {"a".repeat(129), false},  // exceeds max length
                {"testName", true},
                {"TEST_NAME", true},
                {"test123", true},
                {"t123", true},
                {"t", true}
        };
        try (Statement stmt = getJdbcConnection().createStatement()) {
            for (int i = 0; i < identifiers.length; i++) {
                assertEquals(stmt.isSimpleIdentifier((String) identifiers[i][0]), identifiers[i][1]);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testExecuteQueryWithNoResultSetWhenExpected() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            Assert.expectThrows(SQLException.class, () ->
                    stmt.executeQuery("CREATE TABLE test_empty_table (id String) Engine Memory"));
        }
    }

    @Test(groups = {"integration"})
    public void testUpdateQueryWithResultSet() throws Exception {
        Properties props = new Properties();
        props.setProperty(DriverProperties.RESULTSET_AUTO_CLOSE.getKey(), "false");
        props.setProperty(ClientConfigProperties.HTTP_MAX_OPEN_CONNECTIONS.getKey(), "1");
        props.setProperty(ClientConfigProperties.CONNECTION_REQUEST_TIMEOUT.getKey(), "500");
        try (Connection conn = getJdbcConnection(props); Statement stmt = conn.createStatement()) {
            stmt.setQueryTimeout(1);
            ResultSet rs = stmt.executeQuery("SELECT 1");
            boolean failedOnTimeout = false;
            try {
                stmt.executeQuery("SELECT 1");
            } catch (SQLException ignore) {
                failedOnTimeout = true;
            }
            assertTrue(failedOnTimeout, "Connection seems closed when should not");
            // no exception expected. Response should be closed automatically
            rs.close();
            stmt.executeUpdate("SELECT 1");
            stmt.executeUpdate("SELECT 1");
        }
    }

    @Test(groups = {"integration"})
    public void testCloseOnCompletion() throws Exception {
        try (Connection conn = getJdbcConnection();) {
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs = stmt.executeQuery("SELECT 1")) {
                    rs.next();
                }
                Assert.assertFalse(stmt.isClosed());
                Assert.assertFalse(stmt.isCloseOnCompletion());
                stmt.closeOnCompletion();
                Assert.assertTrue(stmt.isCloseOnCompletion());

                try (ResultSet rs = stmt.executeQuery("SELECT 1")) {
                    rs.next();
                }
                Assert.assertTrue(stmt.isClosed());
            }

            try (Statement stmt = conn.createStatement()) {
                stmt.closeOnCompletion();
                try (ResultSet rs = stmt.executeQuery("CREATE TABLE test_empty_table (id String) Engine Memory")) {
                } catch (Exception ex) {
                    ex.printStackTrace();
                }

                Assert.assertTrue(stmt.isClosed());
            }
        }
    }

    @Test(groups = {"integration"})
    public void testMaxFieldSize() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            Assert.assertThrows(SQLException.class, () -> stmt.setMaxFieldSize(-1));
            stmt.setMaxFieldSize(300);
            Assert.assertEquals(stmt.getMaxFieldSize(), 300);
            stmt.setMaxFieldSize(4);
            ResultSet rs = stmt.executeQuery("SELECT 'long_string'");
            rs.next();
//            Assert.assertEquals(rs.getString(1).length(), 4);
//            Assert.assertEquals(rs.getString(1), "long");
        }
    }


    @Test(groups = {"integration"})
    public void testVariousSimpleMethods() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            Assert.assertEquals(stmt.getQueryTimeout(), 0);
            stmt.setQueryTimeout(100);
            Assert.assertEquals(stmt.getQueryTimeout(), 100);
            stmt.setFetchSize(100);
            Assert.assertEquals(stmt.getFetchSize(), 100); // we ignore this hint
            Assert.assertEquals(stmt.getResultSetConcurrency(), ResultSet.CONCUR_READ_ONLY);
            Assert.assertEquals(stmt.getResultSetType(), ResultSet.TYPE_FORWARD_ONLY);
            Assert.assertNotNull(stmt.getConnection());
            Assert.assertEquals(stmt.getResultSetHoldability(), ResultSet.HOLD_CURSORS_OVER_COMMIT);
            assertFalse(stmt.isPoolable());
            stmt.setPoolable(true);
            assertTrue(stmt.isPoolable());
        }
    }

    @Test(groups = {"integration"})
    public void testExecute() throws Exception {
        // This test verifies multi-resultset scenario (we may have only one resultset at a time)
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            // has result set and no update count
            Assert.assertTrue(stmt.execute("SELECT 1"));
            ResultSet rs = stmt.getResultSet();
            Assert.assertTrue(rs.next());
            assertEquals(rs.getInt(1), 1);
            ResultSet rs2 = stmt.getResultSet();
            assertSame(rs, rs2);
            Assert.assertFalse(rs.next());
            Assert.assertFalse(rs2.next());
            Assert.assertEquals(stmt.getUpdateCount(), -1);
            assertFalse(rs.isClosed());
            Assert.assertFalse(stmt.getMoreResults());
            assertTrue(rs.isClosed());
            Assert.assertNull(stmt.getResultSet());
        }

        try (Connection conn = getJdbcConnection(Map.of(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF)); Statement stmt = conn.createStatement()) {
            // no result set and update count
            Assert.assertFalse(stmt.execute("CREATE TABLE test_multi_result (id Int32) ORDER BY ()"));
            Assert.assertNull(stmt.getResultSet());
            Assert.assertEquals(stmt.getUpdateCount(), 0);
            Assert.assertFalse(stmt.getMoreResults());
            waitForTableOnAllReplicas("test_multi_result");

            // no result set and has update count
            Assert.assertFalse(stmt.execute("INSERT INTO test_multi_result VALUES (1), (2), (3)"));
            Assert.assertNull(stmt.getResultSet());
            Assert.assertEquals(stmt.getUpdateCount(), 3);
            Assert.assertFalse(stmt.getMoreResults());
            Assert.assertEquals(stmt.getUpdateCount(), -1);
        }

        // keep current resultset
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            // has result set and no update count
            Assert.assertTrue(stmt.execute("SELECT 1"));
            ResultSet rs = stmt.getResultSet();
            Assert.assertEquals(stmt.getUpdateCount(), -1);
            assertFalse(rs.isClosed());
            Assert.assertFalse(stmt.getMoreResults(Statement.KEEP_CURRENT_RESULT));
            Assert.assertNull(stmt.getResultSet());
            assertFalse(rs.isClosed());
            assertTrue(rs.next());
            assertEquals(rs.getInt(1), 1);
        }
    }

    @Test(groups = {"integration"})
    public void testSetConnectionSchema() throws Exception {
        String db1 = getDatabase() + "_schema1";
        String db2 = getDatabase() + "_schema2";
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE IF NOT EXISTS " + db1 + onCluster());
            stmt.execute("CREATE DATABASE IF NOT EXISTS " + db2 + onCluster());
        }

        try (Connection conn = getJdbcConnection()) {
            conn.setSchema(db1);

            try  (Statement stmt = conn.createStatement()) {
                assertEquals(getDBName(stmt), db1);
                conn.setSchema(db2);
                assertEquals(getDBName(stmt), db1);
            }

        } finally {
            try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
                stmt.execute("DROP DATABASE IF EXISTS " + db1 + onCluster());
                stmt.execute("DROP DATABASE IF EXISTS " + db2 + onCluster());
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testUnsupportedOperationsDP")
    public void testUnsupportedOperations(Properties props, boolean shouldThrow) throws Exception {
        try (Connection conn = getJdbcConnection(props); Statement stmt = conn.createStatement()) {
            List<Assert.ThrowingRunnable> unsupportedOperations = Arrays.asList(
                    () -> stmt.execute("SELECT 1", Statement.RETURN_GENERATED_KEYS),
                    () -> stmt.execute("SELECT 1", new int[] {1}),
                    () -> stmt.execute("SELECT 1", new String[] {"1"}),
                    () -> stmt.executeUpdate("CREATE TABLE IF NOT EXISTS test_unsupported_01 (id Int32) ORDER BY ()", Statement.RETURN_GENERATED_KEYS),
                    () -> stmt.executeUpdate("CREATE TABLE IF NOT EXISTS test_unsupported_02 (id Int32) ORDER BY ()", new int[] {1}),
                    () -> stmt.executeUpdate("CREATE TABLE IF NOT EXISTS test_unsupported_03 (id Int32) ORDER BY ()", new String[] {"1"}),
                    () -> stmt.executeLargeUpdate("CREATE TABLE IF NOT EXISTS test_unsupported_01 (id Int32) ORDER BY ()", Statement.RETURN_GENERATED_KEYS),
                    () -> stmt.executeLargeUpdate("CREATE TABLE IF NOT EXISTS test_unsupported_02 (id Int32) ORDER BY ()", new int[] {1}),
                    () -> stmt.executeLargeUpdate("CREATE TABLE IF NOT EXISTS test_unsupported_03 (id Int32) ORDER BY ()", new String[] {"1"}),
                    () -> stmt.setCursorName("CURSOR_NAME_IGNORED")
            );

            stmt.execute("SELECT 1", Statement.NO_GENERATED_KEYS); // supported
            stmt.executeUpdate("CREATE TABLE IF NOT EXISTS test_unsupported_04 (id Int32) ORDER BY ()", Statement.NO_GENERATED_KEYS); // supported
            stmt.executeLargeUpdate("CREATE TABLE IF NOT EXISTS test_unsupported_04 (id Int32) ORDER BY ()", Statement.NO_GENERATED_KEYS); // supported

            assertNull(stmt.getGeneratedKeys());


            for (Assert.ThrowingRunnable op : unsupportedOperations) {
                if (shouldThrow) {
                    assertThrows(SQLException.class, op);
                } else {
                    try {
                        op.run();
                    } catch (Throwable e) {
                        fail(e.getMessage(), e);
                    }
                }
            }
        }
    }

    @DataProvider(name = "testUnsupportedOperationsDP")
    public static Object[][] testUnsupportedOperationsDP() {
        Properties props1 = new Properties();
        Properties props2 = new Properties();
        props2.put(DriverProperties.IGNORE_UNSUPPORTED_VALUES.getKey(), "true");
        Properties props3 = new Properties();
        props3.put(DriverProperties.IGNORE_UNSUPPORTED_VALUES.getKey(), "false");
        return new Object[][] {
                {props1, true},
                {props2, false},
                {props3, true}
        };
    }

    @Test(groups = {"integration"})
    public void testSetFetchSize() throws Exception {
        try (Connection conn = getJdbcConnection()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.setFetchSize(10000);
                Assert.assertEquals(stmt.getFetchSize(), 10000);
                stmt.setFetchSize(0);
                Assert.assertEquals(stmt.getFetchSize(), 0);
                Assert.assertThrows(SQLException.class, () -> stmt.setFetchSize(-1));
            }
        }
    }

    @Test(groups = {"integration"})
    public void testResponseWithDuplicateColumns() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {


            try (ResultSet rs = stmt.executeQuery("SELECT 'a', 'a'")) {
                ResultSetMetaData metaData = rs.getMetaData();
                Assert.assertEquals(metaData.getColumnCount(), 2);
                Assert.assertEquals(metaData.getColumnName(1), "'a'");
                Assert.assertEquals(metaData.getColumnName(2), "'a'");
            }

            {
                stmt.execute("DROP TABLE IF EXISTS test_jdbc_duplicate_column_names1");
                stmt.execute("DROP TABLE IF EXISTS test_jdbc_duplicate_column_names2");
                stmt.execute("CREATE TABLE test_jdbc_duplicate_column_names1 (name String ) ORDER BY ()");
                waitForTableOnAllReplicas("test_jdbc_duplicate_column_names1");
                stmt.execute("INSERT INTO test_jdbc_duplicate_column_names1 VALUES ('some name')");
                stmt.execute("CREATE TABLE test_jdbc_duplicate_column_names2 (name String ) ORDER BY ()");
                waitForTableOnAllReplicas("test_jdbc_duplicate_column_names2");
                stmt.execute("INSERT INTO test_jdbc_duplicate_column_names2 VALUES ('another name')");

                try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_jdbc_duplicate_column_names1, test_jdbc_duplicate_column_names2")) {
                    ResultSetMetaData metaData = rs.getMetaData();
                    Assert.assertEquals(metaData.getColumnCount(), 2);
                    Assert.assertEquals(metaData.getColumnName(1), "name");
                    Assert.assertEquals(metaData.getColumnName(2), "test_jdbc_duplicate_column_names2.name");

                    rs.next();
                    Assert.assertEquals(rs.getString("name"), "some name");
                    Assert.assertEquals(rs.getString("test_jdbc_duplicate_column_names2.name"), "another name");
                    Assert.assertEquals(rs.getString(1), "some name");
                    Assert.assertEquals(rs.getString(2), "another name");

                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testDescribeStatement() throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            boolean isResultSet = stmt.execute("DESCRIBE table (SELECT 10, 'message', 30)");
            Assert.assertTrue(isResultSet);
            try (ResultSet rs = stmt.getResultSet()) {
                Object[][] expected = new Object[][] {
                        {"10", "UInt8"},
                        {"'message'", "String"},
                        {"30", "UInt8"},
                };

                for (Object[] objects : expected) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getString("name"), objects[0]);
                    Assert.assertEquals(rs.getString("type"), objects[1]);
                }
            }
        }

        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement()) {
            boolean isResultSet = stmt.execute("DESCRIBE TABLE (SELECT numbers.number FROM system.numbers)");
            Assert.assertTrue(isResultSet);
            try (ResultSet rs = stmt.getResultSet()) {
                Object[][] expected = new Object[][] {
                        {"number", "UInt64"},
                };

                for (Object[] objects : expected) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getString("name"), objects[0]);
                    Assert.assertEquals(rs.getString("type"), objects[1]);
                }
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testUnknownStatementTest_DP")
    public void testUnknownStatement(String parserName) throws Exception {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parserName);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection conn = getJdbcConnection(properties)) {

            try (Statement stmt = conn.createStatement()) {
                Assert.assertTrue(stmt.execute("SELECT number, FROM system.numbers LIMIT 3"));

                try (ResultSet rs = stmt.getResultSet()) {
                    for (int i = 0; i < 3; i++) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(rs.getLong(1), i);
                    }
                }


                stmt.execute("DROP TABLE IF EXISTS test_unknown_statement_test");
                stmt.execute("CREATE TABLE test_unknown_statement_test (v Int32) ORDER BY ()");
                waitForTableOnAllReplicas("test_unknown_statement_test");

                // INSERT via execute(...) must not produce a ResultSet and should return false
                boolean hasResultSet = stmt.execute("INSERT INTO test_unknown_statement_test VALUES (1);");
                assertFalse(hasResultSet);
                assertEquals(stmt.getUpdateCount(), 1);

                stmt.executeUpdate("INSERT INTO test_unknown_statement_test VALUES (2);");
                assertEquals(stmt.getUpdateCount(), 1);

                assertThrows(SQLException.class,
                        () -> stmt.executeQuery("INSERT INTO test_unknown_statement_test VALUES (3);"));

            }
        }
    }

    @DataProvider
    public static Object[][] testUnknownStatementTest_DP() {
        return new Object[][] {
                {SqlParserFacade.SQLParser.ANTLR4.name()},
                {SqlParserFacade.SQLParser.ANTLR4_PARAMS_PARSER.name()},
                {SqlParserFacade.SQLParser.JAVACC.name()},
        };
    }

    @DataProvider
    public static Object[][] escapedSQLToNativeDP() {
        return new Object[][] {
                // JDBC escape sequences outside of quoted text are still translated
                {"SELECT {fn UCASE(name)} FROM t", "SELECT UCASE(name) FROM t"},
                {"SELECT {fn CONCAT('Hello', 'World')}", "SELECT CONCAT('Hello', 'World')"},
                {"SELECT {fn ABS({fn MOD(10, 3)})}", "SELECT ABS(MOD(10, 3))"},
                {"SELECT {d '2024-01-02'}, {ts '2024-01-02 02:01:01'}", "SELECT toDate('2024-01-02'), timestamp('2024-01-02 02:01:01')"},
                {"SELECT {d ?}", "SELECT {d ?}"},
                {"SELECT {p1:String}", "SELECT {p1:String}"},
                {"SELECT {fn toString({p1:Int32})}", "SELECT toString({p1:Int32})"},
                {"SELECT {fn CONCAT({d '2024-01-02'}, 'x')}", "SELECT CONCAT(toDate('2024-01-02'), 'x')"},
                {"SELECT 1} AS a", "SELECT 1} AS a"},
                {"", ""},
                // an escape sequence that is never closed is left as it was written
                {"SELECT {fn UCASE(x", "SELECT {fn UCASE(x"},
                {"SELECT {fn a(, {fn b(", "SELECT {fn a(, {fn b("},
                // quoted text is data, never syntax: it must be passed through verbatim
                {"INSERT INTO t VALUES ({'k':'Z!F3{fn '})", "INSERT INTO t VALUES ({'k':'Z!F3{fn '})"},
                {"SELECT 'a{fn b' AS x, 'c}d' AS y", "SELECT 'a{fn b' AS x, 'c}d' AS y"},
                {"SELECT 'a\\'b{fn c' AS x, '}' AS y", "SELECT 'a\\'b{fn c' AS x, '}' AS y"},
                {"SELECT '{d ''2024-01-02''}' AS x", "SELECT '{d ''2024-01-02''}' AS x"},
                {"SELECT 1 AS \"a{fn \", 2 AS \"b}\"", "SELECT 1 AS \"a{fn \", 2 AS \"b}\""},
                {"SELECT 1 AS `a{fn `, 2 AS `b}`", "SELECT 1 AS `a{fn `, 2 AS `b}`"},
                {"SELECT '{fn UCASE(name)}' AS x", "SELECT '{fn UCASE(name)}' AS x"},
                {"SELECT 'unterminated {fn ", "SELECT 'unterminated {fn "},
                {"SELECT 'a\\\\' AS x, {fn UCASE(y)}", "SELECT 'a\\\\' AS x, UCASE(y)"},
                {"SELECT 1 AS \"a\"\"}b\", {fn UCASE(y)}", "SELECT 1 AS \"a\"\"}b\", UCASE(y)"},
                // comments are not syntax either
                {"SELECT 1 -- it's {fn \n, {fn UCASE(y)}", "SELECT 1 -- it's {fn \n, UCASE(y)"},
                {"SELECT /* it's {fn */ {fn UCASE(y)}", "SELECT /* it's {fn */ UCASE(y)"},
                {"SELECT 1 # don't {fn ", "SELECT 1 # don't {fn "},
        };
    }

    @Test(dataProvider = "escapedSQLToNativeDP")
    public void testEscapedSQLToNative(String sql, String expected) {
        assertEquals(StatementImpl.escapedSQLToNative(sql), expected);
    }


    private void assertQueryTimeout(Statement stmt, int expectedTimeoutSec) {
        assertQueryTimeout(stmt, expectedTimeoutSec, "");
    }

    private void assertQueryTimeout(Statement stmt, int expectedTimeoutSec, String extraSettings) {
        final String slowQuery = "SELECT count(), sum(sipHash64(number)) FROM numbers(5000000000) " +
                "SETTINGS max_threads = 1" + extraSettings + ";";
        long start = System.currentTimeMillis();
        expectThrows(SQLTimeoutException.class, () -> {
            try (ResultSet rs = stmt.executeQuery(slowQuery)) {
                assertTrue(rs.next());
            }
        });
        long elapsed = System.currentTimeMillis() - start;
        long expectedMs = expectedTimeoutSec * 1000L;
        assertTrue(Math.abs(elapsed - expectedMs) < 1000,
                "Expected timeout ~" + expectedMs + "ms, but execution took " + elapsed + "ms");
    }

    @Test(groups = {"integration"}, retryAnalyzer = RetryAnalyzer.class)
    public void testConnectionLevelExecutionTimeoutOverriddenByStatement() throws Exception {
        Properties config = new Properties();
        final int connExecTimeout = 7;
        config.setProperty(ClientConfigProperties.serverSetting(ServerSettings.MAX_EXECUTION_TIME), String.valueOf(connExecTimeout));
        try (Connection conn = getJdbcConnection(config);
             StatementImpl stmt = (StatementImpl) conn.createStatement()) {
            assertEquals(stmt.connectionLvlExecTimeout, Integer.valueOf(connExecTimeout));
            assertEquals(stmt.getLocalSettings().getMaxExecutionTime(), connExecTimeout);
            assertEquals(stmt.getQueryTimeout(), 0);
            assertQueryTimeout(stmt, connExecTimeout);

            final int stmtExecTimeout = 5;
            stmt.setQueryTimeout(stmtExecTimeout);
            assertEquals(stmt.getQueryTimeout(), stmtExecTimeout);
            assertEquals(stmt.getLocalSettings().getMaxExecutionTime(), stmtExecTimeout);
            assertQueryTimeout(stmt, stmtExecTimeout);

            // reset back to connection
            stmt.setQueryTimeout(0);
            assertEquals(stmt.getQueryTimeout(), 0);
            assertEquals(stmt.getLocalSettings().getMaxExecutionTime(), connExecTimeout);
        }

        config = new Properties();
        config.setProperty(DriverProperties.DEFAULT_QUERY_SETTINGS.getKey(), "max_execution_time=" + connExecTimeout);
        try (Connection conn = getJdbcConnection(config);
             StatementImpl stmt = (StatementImpl) conn.createStatement()) {
            assertEquals(stmt.connectionLvlExecTimeout, connExecTimeout);
            assertEquals(stmt.getLocalSettings().getMaxExecutionTime(), connExecTimeout);
        }
    }

    @Test(groups = {"integration"}, retryAnalyzer = RetryAnalyzer.class)
    public void testAsyncOperationsEnabledTimeout() throws Exception {
        Properties config = new Properties();
        config.setProperty(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), "true");
        try (Connection conn = getJdbcConnection(config);
             StatementImpl stmt = (StatementImpl) conn.createStatement()) {
            assertNull(stmt.connectionLvlExecTimeout);
            assertNull(stmt.getLocalSettings().getMaxExecutionTime());
            assertEquals(stmt.getQueryTimeout(), 0);

            final int stmtExecTimeout = 5;
            stmt.setQueryTimeout(stmtExecTimeout);
            assertEquals(stmt.getQueryTimeout(), stmtExecTimeout);
            assertNull(stmt.getLocalSettings().getMaxExecutionTime());
            assertQueryTimeout(stmt, stmtExecTimeout, ", max_execution_time = 10");

            stmt.setQueryTimeout(0);
            assertEquals(stmt.getQueryTimeout(), 0);
            assertNull(stmt.getLocalSettings().getMaxExecutionTime());
        }
    }

    @Test(groups = {"integration"}, retryAnalyzer = RetryAnalyzer.class)
    public void testAsyncOperationsEnabledWithConnectionLevelTimeout() throws Exception {
        Properties config = new Properties();
        final int connExecTimeout = 7;
        config.setProperty(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), "true");
        config.setProperty(ClientConfigProperties.serverSetting(ServerSettings.MAX_EXECUTION_TIME), String.valueOf(connExecTimeout));
        try (Connection conn = getJdbcConnection(config);
             StatementImpl stmt = (StatementImpl) conn.createStatement()) {
            assertEquals(stmt.connectionLvlExecTimeout, connExecTimeout);
            assertEquals(stmt.getLocalSettings().getMaxExecutionTime(), connExecTimeout);
            assertEquals(stmt.getQueryTimeout(), 0);

            assertQueryTimeout(stmt, connExecTimeout);

            int stmtExecTimeout = 5;
            stmt.setQueryTimeout(stmtExecTimeout);
            assertEquals(stmt.getQueryTimeout(), stmtExecTimeout);
            assertEquals(stmt.getLocalSettings().getMaxExecutionTime(), connExecTimeout);
            assertQueryTimeout(stmt, stmtExecTimeout);

            stmt.setQueryTimeout(0);
            assertEquals(stmt.getQueryTimeout(), 0);
            assertEquals(stmt.getLocalSettings().getMaxExecutionTime(), connExecTimeout);
        }
    }

    @Test(groups = {"integration"}, retryAnalyzer = RetryAnalyzer.class)
    public void testNoConnectionLevelTimeoutOverriddenAndReset() throws Exception {
        try (Connection conn = getJdbcConnection();
             StatementImpl stmt = (StatementImpl) conn.createStatement()) {
            assertNull(stmt.connectionLvlExecTimeout);
            assertNull(stmt.getLocalSettings().getMaxExecutionTime());
            assertEquals(stmt.getQueryTimeout(), 0);

            stmt.setQueryTimeout(1);
            assertEquals(stmt.getQueryTimeout(), 1);
            assertEquals(stmt.getLocalSettings().getMaxExecutionTime(), Integer.valueOf(1));
            assertQueryTimeout(stmt, 1);

            stmt.setQueryTimeout(0);
            assertEquals(stmt.getQueryTimeout(), 0);
            assertNull(stmt.getLocalSettings().getMaxExecutionTime());

            assertThrows(SQLException.class, () -> stmt.setQueryTimeout(-1));
        }
    }

    private static String getDBName(Statement stmt) throws SQLException {
        try (ResultSet rs = stmt.executeQuery("SELECT database()")) {
            rs.next();
            return rs.getString(1);
        }
    }
}
