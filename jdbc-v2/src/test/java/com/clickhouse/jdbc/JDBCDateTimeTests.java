package com.clickhouse.jdbc;


import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.internal.ServerSettings;
import org.testng.Assert;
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

    // Regression for #3386: java.sql.Date passed through setObject on the RowBinary writer
    // (beta.row_binary_for_simple_insert) used to fail with "Cannot convert ... to Long".
    @Test(groups = {"integration"})
    void testSetObjectJavaSqlDateRowBinaryWriter() throws Exception {
        Properties props = new Properties();
        props.put("beta.row_binary_for_simple_insert", "true");
        Date d = Date.valueOf("2013-07-15");
        LocalDate expected = LocalDate.parse("2013-07-15");
        try (Connection conn = getJdbcConnection(props);
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("DROP TABLE IF EXISTS test_set_object_sql_date");
            stmt.executeUpdate("CREATE TABLE test_set_object_sql_date (d Date, d32 Date32, " +
                    "arr Array(Date32), t Tuple(Date32, Int32), n Nullable(Date32), m Map(String, Date32)) ENGINE = Memory");
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO test_set_object_sql_date VALUES (?, ?, ?, ?, ?, ?)")) {
                java.util.Map<String, Object> dateMap = new java.util.HashMap<>();
                dateMap.put("k", d);
                ps.setObject(1, d);                       // Date
                ps.setObject(2, d);                       // Date32
                ps.setObject(3, new Date[] { d, d });     // Array(Date32)
                ps.setObject(4, new Object[] { d, 7 });   // Tuple(Date32, Int32)
                ps.setObject(5, d);                       // Nullable(Date32)
                ps.setObject(6, dateMap);                 // Map(String, Date32)
                ps.addBatch();
                ps.executeBatch();
            }
            try (ResultSet rs = stmt.executeQuery("SELECT d, d32, arrayElement(arr, 1) AS a1, " +
                    "t.1 AS t1, t.2 AS t2, length(arr) AS alen, n, m['k'] AS mk FROM test_set_object_sql_date")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getDate("d").toLocalDate(), expected);
                Assert.assertEquals(rs.getDate("d32").toLocalDate(), expected);
                Assert.assertEquals(rs.getDate("a1").toLocalDate(), expected);
                Assert.assertEquals(rs.getDate("t1").toLocalDate(), expected);
                Assert.assertEquals(rs.getInt("t2"), 7);
                Assert.assertEquals(rs.getInt("alen"), 2);
                Assert.assertEquals(rs.getDate("n").toLocalDate(), expected);
                Assert.assertEquals(rs.getDate("mk").toLocalDate(), expected);
                Assert.assertFalse(rs.next());
            }
            stmt.executeUpdate("DROP TABLE IF EXISTS test_set_object_sql_date");
        }
    }
}
