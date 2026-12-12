package com.clickhouse.jdbc;


import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.internal.ServerSettings;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.sql.Array;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.Properties;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;

@Test(groups = {"integration"})
public class JDBCDateTimeTests extends JdbcIntegrationTest {


    @Test(groups = {"integration"})
    void testDaysBeforeBirthdayParty() throws SQLException {

        LocalDate now = LocalDate.now();
        int daysBeforeParty = 10;
        LocalDate birthdate = now.plusDays(daysBeforeParty);
        Instant birthdateInstant = birthdate.atStartOfDay(ZoneOffset.systemDefault()).toInstant();

        Object[] dataset = new Object[]{
                birthdate,
                java.sql.Date.valueOf(birthdate),
                birthdate.format(DataTypeUtils.DATE_FORMATTER)
        };


        Properties props = new Properties();
        props.put(ClientConfigProperties.USE_TIMEZONE.getKey(), "Asia/Tokyo");
        props.put(ClientConfigProperties.serverSetting("session_timezone"), "Asia/Tokyo");
        props.put(ClientConfigProperties.serverSetting(ServerSettings.WAIT_END_OF_QUERY), "1");
        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE TABLE test_days_before_birthday_party (id Int32, birthdate Date32) ORDER BY (id)");
            waitForTableOnAllReplicas("test_days_before_birthday_party");


            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO test_days_before_birthday_party VALUES (?, ?)")) {
                for (int i = 0; i < dataset.length; i++) {
                    ps.setInt(1, i + 1);
                    ps.setObject(2, dataset[i]);
                    ps.addBatch();
                }

                ps.executeBatch();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT id, birthdate, birthdate::String, timezone() FROM test_days_before_birthday_party ORDER BY id")) {

                for (int i = 0; i < dataset.length; i++) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), i + 1);

                    java.sql.Date sqlDate = rs.getDate(2);
//                    Instant sqlDateInstant = sqlDate.toInstant(); // throws "operation not supported". why then getTime() ok?!
                    long sqlDateTime = sqlDate.getTime();
                    Assert.assertEquals(sqlDateTime, birthdateInstant.toEpochMilli());

                    LocalDate ld = rs.getObject(2, LocalDate.class);
                    Assert.assertEquals(ld, birthdate);
                    String dateStr = rs.getObject(2, String.class);
                    Assert.assertEquals(dateStr, birthdate.format(DataTypeUtils.DATE_FORMATTER));
                }
            }
        }
    }

    @DataProvider
    public static Object[][] rowBinaryDateInsertOrder() {
        return new Object[][] {{"JAVACC", false}, {"ANTLR4", true}};
    }

    @Test(groups = {"integration"}, dataProvider = "rowBinaryDateInsertOrder")
    void testRowBinarySetObjectWithSqlDate(String parser, boolean explicitColumns) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        String table = "test_row_binary_sql_date_" + parser;
        String columns = explicitColumns ? " (id, d, d32, nullable_date, tail)" : "";
        try (Connection connection = getJdbcConnection(properties);
             Statement statement = connection.createStatement()) {
            statement.executeUpdate("CREATE TABLE " + table
                    + " (id Int32, d Date, d32 Date32, nullable_date Nullable(Date32), tail Int32) ORDER BY id");

            try (PreparedStatement insert = connection.prepareStatement(
                    "INSERT INTO " + table + columns + " VALUES (?, ?, ?, ?, ?)")) {
                Assert.assertTrue(insert instanceof WriterStatementImpl);
                insert.setInt(1, 1);
                insert.setObject(2, Date.valueOf("2013-07-15"));
                insert.setObject(3, Date.valueOf("1965-12-31"));
                insert.setObject(4, Date.valueOf("1999-12-31"));
                insert.setInt(5, 42);
                insert.addBatch();

                insert.setInt(1, 2);
                insert.setDate(2, Date.valueOf("2013-07-15"));
                insert.setDate(3, Date.valueOf("1965-12-31"));
                insert.setObject(4, null);
                insert.setInt(5, 43);
                insert.addBatch();
                insert.executeBatch();
            }

            try (ResultSet rows = statement.executeQuery(
                    "SELECT id, toString(d), toString(d32), toString(nullable_date), tail "
                    + "FROM " + table + " ORDER BY id")) {
                Assert.assertTrue(rows.next());
                Assert.assertEquals(rows.getInt(1), 1);
                Assert.assertEquals(rows.getString(2), "2013-07-15");
                Assert.assertEquals(rows.getString(3), "1965-12-31");
                Assert.assertEquals(rows.getString(4), "1999-12-31");
                Assert.assertEquals(rows.getInt(5), 42);
                Assert.assertTrue(rows.next());
                Assert.assertEquals(rows.getInt(1), 2);
                Assert.assertEquals(rows.getString(2), "2013-07-15");
                Assert.assertEquals(rows.getString(3), "1965-12-31");
                Assert.assertNull(rows.getString(4));
                Assert.assertEquals(rows.getInt(5), 43);
                Assert.assertFalse(rows.next());
            }
        }
    }

    @DataProvider
    public static Object[][] rowBinaryParsers() {
        return new Object[][] {{"JAVACC"}, {"ANTLR4"}, {"ANTLR4_PARAMS_PARSER"}};
    }

    @Test(groups = {"integration"}, dataProvider = "rowBinaryParsers")
    void testRowBinarySetObjectRejectsSqlDateWithReorderedColumns(String parser) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        String table = "test_row_binary_reordered_date_" + parser;
        try (Connection connection = getJdbcConnection(properties);
             Statement statement = connection.createStatement()) {
            statement.executeUpdate("CREATE TABLE " + table
                    + " (id Int32, first_date Date32, second_date Date32, tail Int32) ORDER BY id");
            try (PreparedStatement insert = connection.prepareStatement("INSERT INTO "
                    + table + " (id, second_date, first_date, tail) VALUES (?, ?, ?, ?)")) {
                Assert.assertTrue(insert instanceof WriterStatementImpl);
                insert.setInt(1, 1);
                insert.setObject(2, Date.valueOf("1965-12-31"));
                insert.setObject(3, Date.valueOf("2013-07-15"));
                insert.setInt(4, 42);
                Assert.expectThrows(SQLException.class, insert::addBatch);
            }
            try (ResultSet rows = statement.executeQuery("SELECT count() FROM " + table)) {
                Assert.assertTrue(rows.next());
                Assert.assertEquals(rows.getInt(1), 0);
            }
        }
    }

    @Test(groups = {"integration"})
    void testRowBinarySetObjectRejectsSqlDateBeforeGeneratedColumn() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        String table = "test_row_binary_generated_date";
        runQuery("CREATE TABLE " + table + " (d Date32, generated Int32 MATERIALIZED 99, "
                + "first_number Int32, second_number Int32 DEFAULT -1) ORDER BY d");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement insert = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
            Assert.assertTrue(insert instanceof WriterStatementImpl);
            insert.setObject(1, Date.valueOf("1965-12-31"));
            insert.setInt(2, 41);
            insert.setInt(3, 42);
            Assert.expectThrows(SQLException.class, insert::addBatch);
        }
    }

    @Test(groups = {"integration"})
    void testDateWithTimezone() throws Exception {

        // 2026-02-01 Midnight in Tokyo as utc timestamp
        long utcTsForDayInTokyo = (1769904000000L) - TimeUnit.HOURS.toMillis(9);
        java.sql.Date dateInTokyo = new Date(utcTsForDayInTokyo);

        java.sql.Date dateToWrite = Date.valueOf("2026-02-01"); // local date
        Calendar tokyoCal = Calendar.getInstance(TimeZone.getTimeZone(ZoneId.of("Asia/Tokyo")));

        LocalDate ldInTokyo = DataTypeUtils.toLocalDate(dateToWrite, tokyoCal.getTimeZone());

        try (Connection conn = getJdbcConnection()) {
            try (PreparedStatement p = conn.prepareStatement("SELECT toDate(?)")) {
                p.setDate(1, dateToWrite);
                try (ResultSet rs = p.executeQuery()) {
                    Assert.assertTrue(rs.next());

                    // Application MUST use calendar of the same timezone as it for write.
                    java.sql.Date dataFromDb = rs.getDate(1, tokyoCal);

                    // dateToWrite is local date before conversion to Tokyo date.
                    Assert.assertEquals(dataFromDb, dateInTokyo);
                    Assert.assertEquals(dataFromDb.getTime(), utcTsForDayInTokyo);

                    Assert.assertEquals(rs.getObject(1, LocalDate.class), ldInTokyo);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    void testWalkTime() throws Exception {
        if (isVersionMatch("(,25.5]")) {
            return; // time64 was introduced in 25.6
        }
        int hours = 100;
        Duration walkTime = Duration.ZERO.plusHours(hours).plusMinutes(59).plusSeconds(59).plusMillis(300);
        System.out.println(walkTime);

        Properties props = new Properties();
        props.put(ClientConfigProperties.USE_TIMEZONE.getKey(), "Asia/Tokyo");
        props.put(ClientConfigProperties.serverSetting("session_timezone"), "Asia/Tokyo");
        props.put(ClientConfigProperties.serverSetting("allow_experimental_time_time64_type"), "1");
        props.put(ClientConfigProperties.serverSetting(ServerSettings.WAIT_END_OF_QUERY), "1");
        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement()) {

            stmt.executeUpdate("CREATE TABLE test_walk_time (id Int32, walk_time Time64(3)) ORDER BY ()");
            waitForTableOnAllReplicas("test_walk_time");

            final String walkTimeStr = DataTypeUtils.durationToTimeString(walkTime, 3);
            stmt.executeUpdate("INSERT INTO test_walk_time VALUES (1, '" + walkTimeStr + "')");

            try (ResultSet rs = stmt.executeQuery("SELECT id, walk_time, walk_time::String, timezone() FROM test_walk_time")) {
                Assert.assertTrue(rs.next());

                LocalTime dbTime = rs.getObject(2, LocalTime.class);
                Assert.assertEquals(dbTime.getHour(), hours % 24); // LocalTime is only 24 hours and will truncate big hour values
                Assert.assertEquals(dbTime.getMinute(), 59);
                Assert.assertEquals(dbTime.getSecond(), 59);
                Assert.assertEquals(dbTime.getNano(), TimeUnit.MILLISECONDS.toNanos(300));

                LocalDateTime utDateTime = rs.getObject(2, LocalDateTime.class); // LocalDateTime covers all range
                Assert.assertEquals(utDateTime.getYear(), 1970);
                Assert.assertEquals(utDateTime.getMonth(), Month.JANUARY);
                Assert.assertEquals(utDateTime.getDayOfMonth(), 1 + (hours / 24));

                Assert.assertEquals(utDateTime.getHour(), walkTime.toHours() % 24); // LocalTime is only 24 hours and will truncate big hour values
                Assert.assertEquals(utDateTime.getMinute(), 59);
                Assert.assertEquals(utDateTime.getSecond(), 59);
                Assert.assertEquals(utDateTime.getNano(), TimeUnit.MILLISECONDS.toNanos(300));

                Duration dbDuration = rs.getObject(2, Duration.class);
                Assert.assertEquals(dbDuration, walkTime);

                java.sql.Time sqlTime = rs.getTime(2);
                Assert.assertEquals(sqlTime.toLocalTime(), dbTime.truncatedTo(ChronoUnit.SECONDS)); // java.sql.Time accepts milliseconds but converts to LD with seconds precision.
            }
        }
    }

    @Test(groups = {"integration"})
    void testLapsTime() throws Exception {
        if (isVersionMatch("(,25.5]")) {
            return; // time64 was introduced in 25.6
        }

        Properties props = new Properties();
        props.put(ClientConfigProperties.serverSetting("allow_experimental_time_time64_type"), "1");
        props.put(ClientConfigProperties.serverSetting(ServerSettings.WAIT_END_OF_QUERY), "1");
        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement()) {

            stmt.executeUpdate("CREATE TABLE test_laps_time (racerId Int32, lapId Int32, lapTime Time64(3)) ORDER BY ()");
            waitForTableOnAllReplicas("test_laps_time");

            Object[][] dataset = new Object[][]{
                    {
                            Duration.of(10, ChronoUnit.SECONDS).plusMillis(123).plusMinutes(1),
                            Duration.of(8, ChronoUnit.SECONDS).plusMillis(456).plusMinutes(1),
                    },
                    {
                            LocalTime.of(0, 3, 50),
                            LocalTime.of(0, 3, 59),
                    },
                    {
                            Duration.of(-100, ChronoUnit.HOURS),
                            Duration.of(-100, ChronoUnit.HOURS),
                    }
            };

            try (PreparedStatement p = conn.prepareStatement("INSERT INTO test_laps_time VALUES (?, ?, ?)")) {
                int racerId = 1;

                for (Object[] row : dataset) {
                    int lapId = 1;
                    for (Object time : row) {
                        p.setInt(1, racerId);
                        p.setInt(2, lapId++);
                        p.setObject(3, time);

                        p.addBatch();
                    }
                    racerId++;
                }

                p.executeBatch();
            }

            try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_laps_time ORDER BY racerId, lapId")) {

                int racerId = 1;

                for (Object[] row : dataset) {
                    int lapId = 1;
                    for (Object time : row) {
                        rs.next();
                        Assert.assertEquals(rs.getInt(1), racerId);
                        Assert.assertEquals(rs.getInt(2), lapId++);
                        Object value = rs.getObject(3, time.getClass());
                        Assert.assertEquals(rs.getObject(3, time.getClass()), time);
                    }
                    racerId++;
                }
            }
        }
    }

    @Test(groups = {"integration"})
    void testDateInRange() throws Exception {
        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement())   {

            stmt.executeUpdate("DROP TABLE IF EXISTS test_date_in_range");
            stmt.executeUpdate("CREATE TABLE test_date_in_range ( id UInt32, d Date) ORDER BY ()");
            waitForTableOnAllReplicas("test_date_in_range");
            stmt.executeUpdate("INSERT INTO test_date_in_range VALUES (1, '2025-01-01') , (2, '2025-02-01') , (3, '2025-02-03')");

            try (PreparedStatement pStmt = conn.prepareStatement("SELECT * FROM test_date_in_range WHERE d IN (?) ORDER BY id")){
                pStmt.setDate(1, Date.valueOf("2025-02-01"));
                try (ResultSet rs = pStmt.executeQuery()) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 2);
                    Assert.assertFalse(rs.next());
                }

                pStmt.setObject(1, LocalDate.parse("2025-02-01"));
                try (ResultSet rs = pStmt.executeQuery()) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 2);
                    Assert.assertFalse(rs.next());
                }

                Array range = conn.createArrayOf("Date", new Object[] {Date.valueOf("2025-02-01"),
                        Date.valueOf("2025-02-03")});
                pStmt.setArray(1, range);
                try (ResultSet rs = pStmt.executeQuery()) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 2);
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 3);
                    Assert.assertFalse(rs.next());
                }
            }
        }
    }

    @Test(groups = {"integration"})
    void testTimestampInRange() throws Exception {
        try (Connection conn = getJdbcConnection();
             Statement stmt = conn.createStatement()) {

            stmt.executeUpdate("DROP TABLE IF EXISTS test_timestamp_in_range");
            stmt.executeUpdate("CREATE TABLE test_timestamp_in_range (id UInt32, ts DateTime) ORDER BY ()");
            waitForTableOnAllReplicas("test_timestamp_in_range");
            stmt.executeUpdate("INSERT INTO test_timestamp_in_range VALUES " +
                    "(1, '2025-01-01 08:00:00'), (2, '2025-01-01 12:00:00'), (3, '2025-01-01 18:00:00'), (4, '2025-01-02 00:00:00')");

            ZoneId utc = ZoneId.of("UTC");
            try (PreparedStatement pStmt = conn.prepareStatement("SELECT * FROM test_timestamp_in_range WHERE ts BETWEEN ? AND ? ORDER BY id")) {
                ZonedDateTime start = ZonedDateTime.of(2025, 1, 1, 10, 0, 0, 0, utc);
                ZonedDateTime end = ZonedDateTime.of(2025, 1, 1, 20, 0, 0, 0, utc);
                pStmt.setObject(1, start);
                pStmt.setObject(2, end);
                try (ResultSet rs = pStmt.executeQuery()) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 2);
                    Assert.assertEquals(rs.getObject(2, ZonedDateTime.class), ZonedDateTime.of(2025, 1, 1, 12, 0, 0, 0, utc));
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 3);
                    Assert.assertEquals(rs.getObject(2, ZonedDateTime.class), ZonedDateTime.of(2025, 1, 1, 18, 0, 0, 0, utc));
                    Assert.assertFalse(rs.next());
                }
            }

            try (PreparedStatement pStmt = conn.prepareStatement("SELECT * FROM test_timestamp_in_range WHERE ts BETWEEN ? AND ? ORDER BY id")) {
                pStmt.setObject(1, ZonedDateTime.of(2025, 1, 1, 0, 0, 0, 0, utc));
                pStmt.setObject(2, ZonedDateTime.of(2025, 1, 1, 12, 0, 0, 0, utc));
                try (ResultSet rs = pStmt.executeQuery()) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 1);
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 2);
                    Assert.assertFalse(rs.next());
                }
            }
        }
    }
}
