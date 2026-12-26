package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.clickhouse.jdbc.internal.SqlParserFacade;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import javax.sound.sampled.AudioFormat;
import javax.sound.sampled.AudioInputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.JDBCType;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLXML;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.TimeZone;
import java.util.UUID;
import java.util.function.UnaryOperator;

@Test(groups = {"integration"})
public class WriterStatementImplTest extends JdbcIntegrationTest {


    @FunctionalInterface
    private interface TypedSetter {
        void set(PreparedStatement stmt, int index, Object value, JDBCType type, int scaleOrLength) throws SQLException;
    }

    @DataProvider(name = "typedSetObjectOverloads")
    public static Object[][] typedSetObjectOverloads() {
        return new Object[][] {
                {"int", (TypedSetter) (s, i, v, t, n) -> s.setObject(i, v, t.getVendorTypeNumber())},
                {"int, int", (TypedSetter) (s, i, v, t, n) -> s.setObject(i, v, t.getVendorTypeNumber(), n)},
                {"SQLType", (TypedSetter) (s, i, v, t, n) -> s.setObject(i, v, t)},
                {"SQLType, int", (TypedSetter) (s, i, v, t, n) -> s.setObject(i, v, t, n)},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "typedSetObjectOverloads")
    public void testTypedSetObjectWritesValues(String overload, TypedSetter setter) throws Exception {
        String table = "writer_stmt_typed_set_object_" + UUID.randomUUID().toString().replace('-', '_');
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, d Date, ts DateTime64(3, 'UTC'), "
                        + "dec Decimal(10, 2), s String, n Nullable(Date), tail Int32) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = connection.prepareStatement(
                        "INSERT INTO " + table + " VALUES (?, ?, ?, ?, ?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    setter.set(ps, 1, 1, JDBCType.INTEGER, 0);
                    setter.set(ps, 2, LocalDate.of(2024, 2, 29), JDBCType.DATE, 0);
                    setter.set(ps, 3, LocalDateTime.of(2024, 2, 29, 13, 14, 15, 123_000_000), JDBCType.TIMESTAMP, 0);
                    setter.set(ps, 4, new BigDecimal("12.34"), JDBCType.DECIMAL, 0);
                    setter.set(ps, 5, "abcdef", JDBCType.VARCHAR, 3);
                    setter.set(ps, 6, null, JDBCType.DATE, 0);
                    setter.set(ps, 7, 7, JDBCType.VARCHAR, 0);
                    Assert.assertEquals(ps.executeUpdate(), 1);
                }

                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, toString(d), toString(ts), toString(dec), s, n, tail FROM "
                             + table)) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt(1), 1);
                    Assert.assertEquals(rs.getString(2), "2024-02-29");
                    Assert.assertEquals(rs.getString(3), "2024-02-29 13:14:15.123");
                    Assert.assertEquals(rs.getString(4), "12.34");
                    Assert.assertEquals(rs.getString(5), "abcdef");
                    Assert.assertNull(rs.getObject(6));
                    Assert.assertEquals(rs.getInt(7), 7);
                    Assert.assertFalse(rs.next());
                }
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "typedSetObjectOverloads")
    public void testTypedSetObjectRejectsValueOfOtherType(String overload, TypedSetter setter) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement stmt = connection.prepareStatement("INSERT INTO system.numbers VALUES (?, ?)")) {
            Assert.assertTrue(stmt instanceof WriterStatementImpl);

            SQLException e = Assert.expectThrows(SQLException.class,
                    () -> setter.set(stmt, 1, "2024-02-29", JDBCType.DATE, 0));
            Assert.assertEquals(e.getMessage(), "Cannot convert value of type class java.lang.String to SQL type DATE");
            e = Assert.expectThrows(SQLException.class, () -> setter.set(stmt, 1, "13:14:15", JDBCType.TIME, 0));
            Assert.assertEquals(e.getMessage(), "Cannot convert value of type class java.lang.String to SQL type TIME");
            e = Assert.expectThrows(SQLException.class, () -> setter.set(stmt, 1, 1L, JDBCType.TIMESTAMP, 0));
            Assert.assertEquals(e.getMessage(), "Cannot convert value of type class java.lang.Long to SQL type TIMESTAMP");
        }
    }

    @DataProvider(name = "nonNullableArrayNullTables")
    public static Object[][] nonNullableArrayNullTables() {
        return new Object[][] {
                {"id Int32, arr Array(Int32), tail Int32"},
                {"id Int32, arr Array(Int32), tail Int32 DEFAULT 99"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "nonNullableArrayNullTables")
    public void testWriterNullIntoNonNullableArrayThrows(String columns) throws Exception {
        String table = "writer_stmt_arr_null_" + UUID.randomUUID().toString().replace('-', '_');
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table + " (" + columns + ") ORDER BY id");

        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
            Assert.assertTrue(stmt instanceof WriterStatementImpl);
            stmt.setInt(1, 1);
            stmt.setNull(2, Types.ARRAY);
            stmt.setInt(3, 7);

            SQLException thrown = Assert.expectThrows(SQLException.class, stmt::execute);
            Assert.assertTrue(hasNonNullableColumnMessage(thrown),
                    "Expected a clear non-nullable column error using " + columns + ", but got: " + thrown);
        }
    }

    @DataProvider(name = "nonNullableArrayRoundTrip")
    public static Object[][] nonNullableArrayRoundTrip() {
        return new Object[][] {
                {new ArrayList<Integer>(), 0, ""},
                {Arrays.asList(1, 2, 3), 3, "1,2,3"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "nonNullableArrayRoundTrip")
    public void testWriterNonNullableArrayRoundTrips(List<Integer> arr, int expectedLength, String expectedConcat) throws Exception {
        String table = "writer_stmt_arr_round_trip_" + UUID.randomUUID().toString().replace('-', '_');
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table + " (id Int32, arr Array(Int32), tail Int32) ORDER BY id");
        waitForTableOnAllReplicas(table);

        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
            stmt.setInt(1, 1);
            stmt.setObject(2, arr);
            stmt.setInt(3, 7);
            stmt.execute();
        }

        try (Connection connection = getJdbcConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT toInt32(length(arr)) AS alen, arrayStringConcat(arr, ',') AS acat, tail FROM "
                     + table + " ORDER BY id")) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(rs.getInt("alen"), expectedLength);
            Assert.assertEquals(rs.getString("acat"), expectedConcat);
            Assert.assertEquals(rs.getInt("tail"), 7);
            Assert.assertFalse(rs.next());
        }
    }

    @Test(groups = {"integration"})
    public void testWriterNullIntoDefaultedArrayUsesDefault() throws Exception {
        String table = "writer_stmt_arr_null_default_" + UUID.randomUUID().toString().replace('-', '_');
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table + " (id Int32, arr Array(Int32) DEFAULT [1, 2], tail Int32) ORDER BY id");
        waitForTableOnAllReplicas(table);

        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
            stmt.setInt(1, 1);
            stmt.setNull(2, Types.ARRAY);
            stmt.setInt(3, 7);
            stmt.execute();
        }

        try (Connection connection = getJdbcConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT toInt32(length(arr)) AS alen, arrayStringConcat(arr, ',') AS acat, tail FROM "
                     + table + " ORDER BY id")) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(rs.getInt("alen"), 2);
            Assert.assertEquals(rs.getString("acat"), "1,2");
            Assert.assertEquals(rs.getInt("tail"), 7);
        }
    }

    @FunctionalInterface
    private interface NullSetter {
        void set(PreparedStatement stmt, int index) throws SQLException;
    }

    @DataProvider(name = "nullValueSetters")
    public static Object[][] nullValueSetters() {
        return new Object[][] {
                {"setArray", "v Array(Int32) DEFAULT [1, 2]",
                        (NullSetter) (stmt, index) -> stmt.setArray(index, null), "[1,2]"},
                {"setClob", "v Nullable(String)",
                        (NullSetter) (stmt, index) -> stmt.setClob(index, (Clob) null), null},
                {"setNClob", "v Nullable(String)",
                        (NullSetter) (stmt, index) -> stmt.setNClob(index, (NClob) null), null},
                {"setBlob", "v Nullable(String)",
                        (NullSetter) (stmt, index) -> stmt.setBlob(index, (Blob) null), null},
                {"setSQLXML", "v Nullable(String)",
                        (NullSetter) (stmt, index) -> stmt.setSQLXML(index, (SQLXML) null), null},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "nullValueSetters")
    public void testWriterNullValueSettersStoreNull(String setterName, String column, NullSetter setter,
                                                    String expected) throws Exception {
        String table = "writer_stmt_null_setter_" + UUID.randomUUID().toString().replace('-', '_');
        runQuery("DROP TABLE IF EXISTS " + table);
        runQuery("CREATE TABLE " + table + " (id Int32, " + column + ", tail Int32) ORDER BY id");
        waitForTableOnAllReplicas(table);

        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
            Assert.assertTrue(stmt instanceof WriterStatementImpl, setterName);
            stmt.setInt(1, 1);
            setter.set(stmt, 2);
            stmt.setInt(3, 7);
            Assert.assertEquals(stmt.executeUpdate(), 1, setterName);
        }

        try (Connection connection = getJdbcConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT id, toString(v) AS v, isNull(v) AS v_is_null, tail FROM "
                     + table)) {
            Assert.assertTrue(rs.next(), setterName);
            Assert.assertEquals(rs.getInt("id"), 1, setterName);
            if (expected == null) {
                Assert.assertEquals(rs.getInt("v_is_null"), 1, setterName);
            } else {
                Assert.assertEquals(rs.getString("v"), expected, setterName);
            }
            Assert.assertEquals(rs.getInt("tail"), 7, setterName);
            Assert.assertFalse(rs.next(), setterName);
        }
    }

    @FunctionalInterface
    private interface ParameterSetter {
        void set(PreparedStatement stmt, int index, String value) throws Exception;
    }

    private static InputStream utf8Stream(String value) {
        return value == null ? null : new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
    }

    private static int utf8Length(String value) {
        return value == null ? 0 : value.getBytes(StandardCharsets.UTF_8).length;
    }

    private static Reader reader(String value) {
        return value == null ? null : new StringReader(value);
    }

    private static int charLength(String value) {
        return value == null ? 0 : value.length();
    }

    @SuppressWarnings("deprecation")
    @DataProvider(name = "bytesStreamAndUrlSetters")
    public static Object[][] bytesStreamAndUrlSetters() {
        String[] text = {"abc", "żółw", "", null};
        String[] ascii = {"abc", "def", "", null};
        return new Object[][] {
                {"setBytes", (ParameterSetter) (s, i, v) -> s.setBytes(i, v == null ? null : v.getBytes(StandardCharsets.UTF_8)), text},
                {"setAsciiStream", (ParameterSetter) (s, i, v) -> s.setAsciiStream(i, utf8Stream(v)), ascii},
                {"setAsciiStream(int)", (ParameterSetter) (s, i, v) -> s.setAsciiStream(i, utf8Stream(v), utf8Length(v)), ascii},
                {"setAsciiStream(long)", (ParameterSetter) (s, i, v) -> s.setAsciiStream(i, utf8Stream(v), (long) utf8Length(v)), ascii},
                {"setUnicodeStream", (ParameterSetter) (s, i, v) -> s.setUnicodeStream(i, utf8Stream(v), utf8Length(v)), text},
                {"setBinaryStream", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, utf8Stream(v)), text},
                {"setBinaryStream(int)", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, utf8Stream(v), utf8Length(v)), text},
                {"setBinaryStream(long)", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, utf8Stream(v), (long) utf8Length(v)), text},
                {"setCharacterStream", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, reader(v)), text},
                {"setCharacterStream(int)", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, reader(v), charLength(v)), text},
                {"setCharacterStream(long)", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, reader(v), (long) charLength(v)), text},
                {"setNCharacterStream", (ParameterSetter) (s, i, v) -> s.setNCharacterStream(i, reader(v)), text},
                {"setNCharacterStream(long)", (ParameterSetter) (s, i, v) -> s.setNCharacterStream(i, reader(v), (long) charLength(v)), text},
                {"setURL", (ParameterSetter) (s, i, v) -> s.setURL(i, v == null ? null : new URL(v)),
                        new String[] {"http://example.com/a", "http://example.com/b", null}},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "bytesStreamAndUrlSetters")
    public void testWriterStoresValueOfBytesStreamAndUrlSetters(String setter, ParameterSetter bind, String[] values)
            throws Exception {
        String table = "writer_stmt_setter_" + UUID.randomUUID().toString().replace('-', '_');
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, n Nullable(String), d String DEFAULT 'x', s String, "
                        + "tail Int32) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                List<List<Object>> expected = new ArrayList<>();
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    for (int r = 0; r < values.length; r++) {
                        String v = values[r];
                        String plain = v == null ? values[0] : v;
                        ps.setInt(1, r + 1);
                        bind.set(ps, 2, v);
                        bind.set(ps, 3, v);
                        bind.set(ps, 4, plain);
                        ps.setInt(5, 7);
                        ps.addBatch();
                        expected.add(Arrays.asList(r + 1, v, v == null ? "x" : v, plain, 7));
                    }
                    ps.executeBatch();
                }

                List<List<Object>> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, n, d, s, tail FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getInt(5)));
                    }
                }
                Assert.assertEquals(actual, expected, setter);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testWriterStoresRawBytesAndReadsOnlyStreamLength() throws Exception {
        String table = "writer_stmt_stream_length_" + UUID.randomUUID().toString().replace('-', '_');
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, f FixedString(3), b String, a String, c String, "
                        + "tail Int32) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                byte[] raw = {0x00, (byte) 0xFF, (byte) 0x80, 0x41};
                InputStream binary = new ByteArrayInputStream(raw);
                InputStream ascii = utf8Stream("abcdef");
                Reader chars = reader("żółwik");
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?, ?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    ps.setInt(1, 1);
                    ps.setBytes(2, Arrays.copyOf(raw, 3));
                    ps.setBinaryStream(3, binary, 3L);
                    ps.setAsciiStream(4, ascii, 3);
                    ps.setCharacterStream(5, chars, 4L);
                    ps.setInt(6, 7);
                    Assert.assertEquals(ps.executeUpdate(), 1);
                }
                Assert.assertEquals(binary.read(), 0x41);
                Assert.assertEquals(ascii.read(), 'd');
                Assert.assertEquals(chars.read(), 'i');

                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, hex(f), hex(b), a, c, tail FROM " + table)) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getString(3), rs.getString(4),
                                    rs.getString(5), rs.getInt(6)),
                            Arrays.asList(1, "00FF80", "00FF80", "abc", "żółw", 7));
                    Assert.assertFalse(rs.next());
                }
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @DataProvider(name = "unreadableStreams")
    public static Object[][] unreadableStreams() {
        InputStream failingStream = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("injected read failure");
            }
        };
        Reader failingReader = new Reader() {
            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                throw new IOException("injected read failure");
            }

            @Override
            public void close() {
            }
        };
        InputStream uncheckedFailingStream = new InputStream() {
            @Override
            public int read() {
                throw new IllegalStateException("injected read failure");
            }
        };
        Reader minusTwoReader = new Reader() {
            @Override
            public int read(char[] buffer, int offset, int length) {
                return -2;
            }

            @Override
            public void close() {
            }
        };
        return new Object[][] {
                {"setBinaryStream shorter than length", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, utf8Stream("ab"), 3L), "07000"},
                {"setCharacterStream shorter than length", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, reader("ab"), 3L), "07000"},
                {"setBinaryStream negative length", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, utf8Stream("ab"), -1), "HY000"},
                {"setCharacterStream negative length", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, reader("ab"), -1), "HY000"},
                {"setBinaryStream null with negative length", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, null, -1), "HY000"},
                {"setCharacterStream null with negative length", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, null, -1), "HY000"},
                {"setBinaryStream read failure", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, failingStream), "07000"},
                {"setCharacterStream read failure", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, failingReader), "07000"},
                {"setBinaryStream returns more than requested", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, overReadStream(), 3L), "07000"},
                {"setBinaryStream returns more than requested above buffer size", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, overReadStream(), 10000L), "07000"},
                {"setCharacterStream returns more than requested", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, overReadReader(), 3L), "07000"},
                {"setCharacterStream returns more than requested above buffer size", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, overReadReader(), 10000L), "07000"},
                {"setBinaryStream with no length returns more than requested", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, overReadStream()), "07000"},
                {"setCharacterStream with no length returns more than requested", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, overReadReader()), "07000"},
                {"setBinaryStream unchecked read failure", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, uncheckedFailingStream), "07000"},
                {"setCharacterStream returns less than -1", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, minusTwoReader), "07000"},
                {"setBinaryStream length too large", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, utf8Stream("ab"), (long) Integer.MAX_VALUE), "HY000"},
                {"setBinaryStream length Long.MAX_VALUE", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, utf8Stream("ab"), Long.MAX_VALUE), "HY000"},
        };
    }

    /**
     * Stream that reports one byte more than requested from {@code read(byte[], int, int)}.
     */
    private static InputStream overReadStream() {
        return new InputStream() {
            @Override
            public int read() {
                return 'a';
            }

            @Override
            public int read(byte[] buffer, int offset, int length) {
                return length + 1;
            }
        };
    }

    /**
     * Reader that reports one character more than requested from {@code read(char[], int, int)}.
     */
    private static Reader overReadReader() {
        return new Reader() {
            @Override
            public int read(char[] buffer, int offset, int length) {
                return length + 1;
            }

            @Override
            public void close() {
            }
        };
    }

    @Test(groups = {"integration"}, dataProvider = "unreadableStreams")
    public void testWriterStreamSetterFailsForUnreadableStream(String setter, ParameterSetter bind, String sqlState)
            throws Exception {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement ps = connection.prepareStatement("INSERT INTO system.numbers VALUES (?)")) {
            Assert.assertTrue(ps instanceof WriterStatementImpl);
            SQLException thrown = Assert.expectThrows(SQLException.class, () -> bind.set(ps, 1, null));
            Assert.assertEquals(thrown.getSQLState(), sqlState, setter);
            Assert.assertTrue(thrown.getMessage().contains("parameter 1"), thrown.getMessage());
        }
    }

    /**
     * Stream that gives {@code value} in parts of at most 1000 bytes, then returns 0 from
     * {@code read(byte[], int, int)} instead of -1.
     */
    private static InputStream zeroReadStream(String value) {
        ByteArrayInputStream in = new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
        return new InputStream() {
            @Override
            public int read() {
                return in.read();
            }

            @Override
            public int read(byte[] buffer, int offset, int length) {
                return in.available() == 0 ? 0 : in.read(buffer, offset, Math.min(length, 1000));
            }
        };
    }

    /**
     * Reader that gives {@code value} in parts of at most 1000 characters, then returns 0 from
     * {@code read(char[], int, int)} instead of -1.
     */
    private static Reader zeroReadReader(String value) {
        return new Reader() {
            private int position;

            @Override
            public int read(char[] buffer, int offset, int length) {
                int count = Math.min(Math.min(length, 1000), value.length() - position);
                value.getChars(position, position + count, buffer, offset);
                position += count;
                return count;
            }

            @Override
            public void close() {
            }
        };
    }

    @DataProvider(name = "zeroReadStreamSetters")
    public static Object[][] zeroReadStreamSetters() {
        return new Object[][] {
                {"setBinaryStream", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, zeroReadStream(v))},
                {"setBinaryStream(long)", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, zeroReadStream(v + "tail"), (long) utf8Length(v))},
                {"setCharacterStream", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, zeroReadReader(v))},
                {"setCharacterStream(long)", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, zeroReadReader(v + "tail"), (long) charLength(v))},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "zeroReadStreamSetters", timeOut = 60000)
    public void testWriterReadsStreamUpToLengthOrEnd(String setter, ParameterSetter bind) throws Exception {
        String table = "writer_stmt_zero_read_" + UUID.randomUUID().toString().replace('-', '_');
        char[] chunk = new char[8192];
        Arrays.fill(chunk, 'a');
        String bufferSize = new String(chunk);
        List<String> values = Arrays.asList("", "żółw", bufferSize, bufferSize + "b", bufferSize + bufferSize + "żółw",
                bufferSize.replace('a', 'ż'));
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, s String) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    for (int r = 0; r < values.size(); r++) {
                        ps.setInt(1, r);
                        bind.set(ps, 2, values.get(r));
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }

                List<String> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT s FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(rs.getString(1));
                    }
                }
                Assert.assertEquals(actual, values, setter);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    /**
     * Stream that returns 0 from every second {@code read(byte[], int, int)}, and gives {@code value} in parts of at
     * most 1000 bytes from the others.
     */
    private static InputStream stallingStream(String value) {
        ByteArrayInputStream in = new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
        return new InputStream() {
            private boolean stall = true;

            @Override
            public int read() {
                return in.read();
            }

            @Override
            public int read(byte[] buffer, int offset, int length) {
                stall = !stall;
                return stall ? 0 : in.read(buffer, offset, Math.min(length, 1000));
            }
        };
    }

    /**
     * Reader that returns 0 from every second {@code read(char[], int, int)}, and gives {@code value} in parts of at
     * most 1000 characters from the others.
     */
    private static Reader stallingReader(String value) {
        StringReader in = new StringReader(value);
        return new Reader() {
            private boolean stall = true;

            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                stall = !stall;
                return stall ? 0 : in.read(buffer, offset, Math.min(length, 1000));
            }

            @Override
            public void close() {
            }
        };
    }

    /**
     * Audio stream of 4-byte frames over a stream that gives one byte for each read, so that the audio stream returns
     * 0 until it has a full frame.
     */
    private static InputStream audioStreamOfOneByteReads(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        InputStream oneByteReads = new ByteArrayInputStream(bytes) {
            @Override
            public synchronized int read(byte[] buffer, int offset, int length) {
                return super.read(buffer, offset, Math.min(length, 1));
            }
        };
        return new AudioInputStream(oneByteReads, new AudioFormat(8000, 16, 2, true, false), bytes.length / 4);
    }

    @DataProvider(name = "streamsThatReturnZeroBeforeData")
    public static Object[][] streamsThatReturnZeroBeforeData() {
        return new Object[][] {
                {"setBinaryStream audio", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, audioStreamOfOneByteReads(v))},
                {"setBinaryStream(long) audio", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, audioStreamOfOneByteReads(v), (long) utf8Length(v))},
                {"setBinaryStream", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, stallingStream(v))},
                {"setBinaryStream(long)", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, stallingStream(v), (long) utf8Length(v))},
                {"setCharacterStream", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, stallingReader(v))},
                {"setCharacterStream(long)", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, stallingReader(v), (long) charLength(v))},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "streamsThatReturnZeroBeforeData", timeOut = 60000)
    public void testWriterReadsStreamThatReturnsZeroBeforeData(String setter, ParameterSetter bind) throws Exception {
        String table = "writer_stmt_zero_before_data_" + UUID.randomUUID().toString().replace('-', '_');
        char[] chunk = new char[9000];
        Arrays.fill(chunk, 'a');
        // lengths are whole 4-byte frames of the audio stream
        List<String> values = Arrays.asList("abcd", "abcdefgh", new String(chunk));
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, s String, tail Int32) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    for (int r = 0; r < values.size(); r++) {
                        ps.setInt(1, r);
                        bind.set(ps, 2, values.get(r));
                        ps.setInt(3, -r);
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }

                List<String> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT s, tail FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(rs.getString(1) + "|" + rs.getInt(2));
                    }
                }
                List<String> expected = new ArrayList<>();
                for (int r = 0; r < values.size(); r++) {
                    expected.add(values.get(r) + "|" + (-r));
                }
                Assert.assertEquals(actual, expected, setter);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @DataProvider(name = "shortZeroReadStreams")
    public static Object[][] shortZeroReadStreams() {
        return new Object[][] {
                {"setBinaryStream", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, zeroReadStream("ab"), 3L)},
                {"setBinaryStream above buffer size", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, zeroReadStream("ab"), 10000L)},
                {"setCharacterStream", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, zeroReadReader("ab"), 3L)},
                {"setCharacterStream above buffer size", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, zeroReadReader("ab"), 10000L)},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "shortZeroReadStreams", timeOut = 60000)
    public void testWriterStreamSetterFailsForShortStreamThatReturnsZero(String setter, ParameterSetter bind)
            throws Exception {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement ps = connection.prepareStatement("INSERT INTO system.numbers VALUES (?)")) {
            Assert.assertTrue(ps instanceof WriterStatementImpl);
            SQLException thrown = Assert.expectThrows(SQLException.class, () -> bind.set(ps, 1, null));
            Assert.assertEquals(thrown.getSQLState(), "07000", setter);
            Assert.assertTrue(thrown.getMessage().contains("ended after 2 of"), thrown.getMessage());
        }
    }

    private static WriterStatementImpl writerStatement(Connection connection, String table, String sql,
                                                       int streamBufferSize) throws SQLException {
        ConnectionImpl impl = connection.unwrap(ConnectionImpl.class);
        TableSchema tableSchema = impl.getClient().getTableSchema(table, impl.getSchema());
        return new WriterStatementImpl(impl, sql, tableSchema, impl.getSqlParser().parsePreparedStatement(sql),
                streamBufferSize);
    }

    /**
     * Stream that gives {@code value} and fails the test when a read requests more than 4 bytes.
     */
    private static InputStream fourByteReadStream(String value) {
        ByteArrayInputStream in = new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
        return new InputStream() {
            @Override
            public int read() {
                return in.read();
            }

            @Override
            public int read(byte[] buffer, int offset, int length) {
                Assert.assertTrue(length <= 4, "read of " + length + " bytes");
                return in.read(buffer, offset, length);
            }
        };
    }

    /**
     * Reader that gives {@code value} and fails the test when a read requests more than 4 characters.
     */
    private static Reader fourCharReadReader(String value) {
        StringReader in = new StringReader(value);
        return new Reader() {
            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                Assert.assertTrue(length <= 4, "read of " + length + " characters");
                return in.read(buffer, offset, length);
            }

            @Override
            public void close() {
            }
        };
    }

    @DataProvider(name = "fourUnitReadStreamSetters")
    public static Object[][] fourUnitReadStreamSetters() {
        return new Object[][] {
                {"setBinaryStream", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, fourByteReadStream(v))},
                {"setBinaryStream(long)", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, fourByteReadStream(v + "tail"), (long) utf8Length(v))},
                {"setCharacterStream", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, fourCharReadReader(v))},
                {"setCharacterStream(long)", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, fourCharReadReader(v + "tail"), (long) charLength(v))},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "fourUnitReadStreamSetters", timeOut = 60000)
    public void testWriterReadsStreamWithConfiguredBufferSize(String setter, ParameterSetter bind) throws Exception {
        String table = "writer_stmt_buffer_size_" + UUID.randomUUID().toString().replace('-', '_');
        List<String> values = Arrays.asList("", "abc", "abcd", "abcde", "żółwik", "abcdefghi");
        Properties properties = new Properties();
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, s String) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = writerStatement(connection, table,
                        "INSERT INTO " + table + " VALUES (?, ?)", 4)) {
                    for (int r = 0; r < values.size(); r++) {
                        ps.setInt(1, r);
                        bind.set(ps, 2, values.get(r));
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }

                List<String> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT s FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(rs.getString(1));
                    }
                }
                Assert.assertEquals(actual, values, setter);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @DataProvider(name = "fourCharReadReaderSetters")
    public static Object[][] fourCharReadReaderSetters() {
        return new Object[][] {
                {"setCharacterStream", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, fourCharReadReader(v))},
                {"setCharacterStream(long)", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, fourCharReadReader(v + "tail"), (long) charLength(v))},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "fourCharReadReaderSetters", timeOut = 60000)
    public void testWriterEncodesCharacterStreamAsSetString(String setter, ParameterSetter bind) throws Exception {
        String table = "writer_stmt_char_encoding_" + UUID.randomUUID().toString().replace('-', '_');
        // with a buffer of 4 characters, a read ends after the 4th character
        List<String> values = Arrays.asList("abc\uD83D\uDE00", "abcd\uD83D\uDE00", "abc\uD83D", "abc\uD83Dd", "\uDE00abc");
        Properties properties = new Properties();
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, c String, s String) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                List<List<Object>> expected = new ArrayList<>();
                try (PreparedStatement ps = writerStatement(connection, table,
                        "INSERT INTO " + table + " VALUES (?, ?, ?)", 4)) {
                    for (int r = 0; r < values.size(); r++) {
                        String v = values.get(r);
                        ps.setInt(1, r);
                        bind.set(ps, 2, v);
                        ps.setString(3, v);
                        ps.addBatch();
                        String utf8 = new String(v.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
                        expected.add(Arrays.asList(r, utf8, utf8));
                    }
                    ps.executeBatch();
                }

                List<List<Object>> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, c, s FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getString(3)));
                    }
                }
                Assert.assertEquals(actual, expected, setter);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @DataProvider(name = "textStreamColumnTypes")
    public static Object[][] textStreamColumnTypes() {
        return new Object[][] {
                {"Enum8('a' = 1, 'b' = 2)", "b", "toString(v)", "b"},
                {"UUID", "61f0c404-5cb3-11e7-907b-a6006ad3dba0", "toString(v)", "61f0c404-5cb3-11e7-907b-a6006ad3dba0"},
                {"Int32", "-42", "toString(v)", "-42"},
                {"Decimal(10, 2)", "1.25", "toString(v)", "1.25"},
                {"Dynamic", "żółw", "concat(dynamicType(v), ':', toString(v))", "String:żółw"},
                {"Variant(String, UInt64)", "b", "concat(variantType(v), ':', toString(v))", "String:b"},
                {"FixedString(8)", "żółw", "hex(v)", "C5BCC3B3C5827700"},
                {"LowCardinality(Nullable(String))", "żółw", "toString(v)", "żółw"},
        };
    }

    @SuppressWarnings("deprecation")
    @Test(groups = {"integration"}, dataProvider = "textStreamColumnTypes")
    public void testWriterStoresTextStreamByColumnType(String type, String value, String select, String expected)
            throws Exception {
        boolean experimental = type.startsWith("Dynamic") || type.startsWith("Variant");
        if (experimental && earlierThan(24, 8)) {
            throw new SkipException(type + " needs ClickHouse 24.8 or later");
        }
        String table = "writer_stmt_text_type_" + UUID.randomUUID().toString().replace('-', '_');
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        if (experimental) {
            properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_dynamic_type"), "1");
            properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_variant_type"), "1");
        }
        List<ParameterSetter> setters = Arrays.asList(
                (s, i, v) -> s.setCharacterStream(i, reader(v)),
                (s, i, v) -> s.setCharacterStream(i, reader(v + "tail"), (long) charLength(v)),
                (s, i, v) -> s.setAsciiStream(i, utf8Stream(v)),
                (s, i, v) -> s.setUnicodeStream(i, utf8Stream(v), utf8Length(v)));
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, v " + type + ", tail Int32) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                List<List<Object>> expectedRows = new ArrayList<>();
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    for (int r = 0; r < setters.size(); r++) {
                        ps.setInt(1, r);
                        setters.get(r).set(ps, 2, value);
                        ps.setInt(3, 7);
                        ps.addBatch();
                        expectedRows.add(Arrays.asList(r, expected, 7));
                    }
                    ps.executeBatch();
                }

                List<List<Object>> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, " + select + ", tail FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getInt(3)));
                    }
                }
                Assert.assertEquals(actual, expectedRows, type);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @DataProvider(name = "stringColumnTypes")
    public static Object[][] stringColumnTypes() {
        return new Object[][] {
                {"String"}, {"Nullable(String)"}, {"LowCardinality(String)"}, {"LowCardinality(Nullable(String))"},
                {"FixedString(3)"}, {"SimpleAggregateFunction(anyLast, String)"},
                {"SimpleAggregateFunction(anyLast, Nullable(String))"},
        };
    }

    @SuppressWarnings("deprecation")
    @Test(groups = {"integration"}, dataProvider = "stringColumnTypes")
    public void testWriterStoresTextStreamBytesForStringColumn(String type) throws Exception {
        String table = "writer_stmt_text_bytes_" + UUID.randomUUID().toString().replace('-', '_');
        // not UTF-8: a String column must get the bytes as they are
        byte[] raw = {(byte) 0xFF, (byte) 0x80, 0x41};
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, v " + type + ", tail Int32) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    ps.setInt(1, 1);
                    ps.setAsciiStream(2, new ByteArrayInputStream(raw));
                    ps.setInt(3, 7);
                    ps.addBatch();
                    ps.setInt(1, 2);
                    ps.setUnicodeStream(2, new ByteArrayInputStream(raw), raw.length);
                    ps.setInt(3, 7);
                    ps.addBatch();
                    ps.executeBatch();
                }

                List<List<Object>> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, hex(v), tail FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getInt(3)));
                    }
                }
                Assert.assertEquals(actual, Arrays.asList(Arrays.asList(1, "FF8041", 7), Arrays.asList(2, "FF8041", 7)),
                        type);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    /**
     * Stream that gives {@code value} in whole frames of 3 bytes, as {@code AudioInputStream} does: a read with
     * room for less than one frame returns 0.
     */
    private static InputStream frameStream(String value) {
        ByteArrayInputStream in = new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
        return new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("cannot read a single byte of a 3-byte frame");
            }

            @Override
            public int read(byte[] buffer, int offset, int length) {
                int frames = length - length % 3;
                return frames == 0 ? (in.available() == 0 ? -1 : 0) : in.read(buffer, offset, frames);
            }
        };
    }

    /**
     * Reader that gives {@code value} in whole frames of 3 characters: a read with room for less than one frame
     * returns 0.
     */
    private static Reader frameReader(String value) {
        StringReader in = new StringReader(value);
        int[] left = {value.length()};
        return new Reader() {
            @Override
            public int read(char[] buffer, int offset, int length) throws IOException {
                int frames = length - length % 3;
                if (frames == 0) {
                    return left[0] == 0 ? -1 : 0;
                }
                int read = in.read(buffer, offset, frames);
                left[0] -= Math.max(read, 0);
                return read;
            }

            @Override
            public void close() {
            }
        };
    }

    @DataProvider(name = "frameStreamSetters")
    public static Object[][] frameStreamSetters() {
        return new Object[][] {
                {"setBinaryStream", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, frameStream(v))},
                {"setBinaryStream(long)", (ParameterSetter) (s, i, v) -> s.setBinaryStream(i, frameStream(v), (long) utf8Length(v))},
                {"setCharacterStream", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, frameReader(v))},
                {"setCharacterStream(long)", (ParameterSetter) (s, i, v) -> s.setCharacterStream(i, frameReader(v), (long) charLength(v))},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "frameStreamSetters", timeOut = 60000)
    public void testWriterReadsStreamOfWholeFrames(String setter, ParameterSetter bind) throws Exception {
        String table = "writer_stmt_frames_" + UUID.randomUUID().toString().replace('-', '_');
        StringBuilder text = new StringBuilder();
        while (text.length() < 9000) {
            text.append("abc");
        }
        // the default buffer of 8192 has room for 2730 frames, then 2 bytes or characters
        List<String> values = Arrays.asList("abc", text.toString());
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, s String) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    for (int r = 0; r < values.size(); r++) {
                        ps.setInt(1, r);
                        bind.set(ps, 2, values.get(r));
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }

                List<String> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT s FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(rs.getString(1));
                    }
                }
                Assert.assertEquals(actual, values, setter);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testWriterKeepsSetBytesValueWhenCallerChangesArray() throws Exception {
        String table = "writer_stmt_bytes_copy_" + UUID.randomUUID().toString().replace('-', '_');
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (a String, b String, tail Int32) ORDER BY tail");
            }

            try {
                waitForTableOnAllReplicas(table);
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    byte[] buffer = {'A'};
                    ps.setBytes(1, buffer);
                    buffer[0] = 'B';
                    ps.setBytes(2, buffer);
                    buffer[0] = 'C';
                    ps.setInt(3, 7);
                    Assert.assertEquals(ps.executeUpdate(), 1);
                }

                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT a, b, tail FROM " + table)) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(Arrays.asList(rs.getString(1), rs.getString(2), rs.getInt(3)),
                            Arrays.asList("A", "B", 7));
                    Assert.assertFalse(rs.next());
                }
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testWriterRejectsNonPositiveStreamBufferSize() throws Exception {
        try (Connection connection = getJdbcConnection()) {
            for (int size : new int[] {0, -1}) {
                IllegalArgumentException thrown = Assert.expectThrows(IllegalArgumentException.class,
                        () -> writerStatement(connection, "system.numbers", "INSERT INTO system.numbers VALUES (?)", size));
                Assert.assertEquals(thrown.getMessage(), "Stream buffer size must be positive: " + size);
            }
        }
    }

    private static boolean hasNonNullableColumnMessage(Throwable thrown) {
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains("An attempt to write null into not nullable column")) {
                return true;
            }
        }
        return false;
    }

    @DataProvider(name = "insertColumnListForms")
    Object[][] insertColumnListForms() {
        return new Object[][]{
                {"INSERT INTO %s (`field1`, `field2`, `field3`) VALUES (?, ?, ?)"},
                {"INSERT INTO %s (field1, field2, field3) VALUES (?, ?, ?)"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "insertColumnListForms")
    public void testInsertWithQuotedColumnNames(String sqlTemplate) throws SQLException {
        String table = "bt_writer_cols";
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        // ANTLR4 backend extracts the explicit column list (default JAVACC does not).
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), "ANTLR4");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table +
                        " (field1 String, field2 Int32, field3 String) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }

            try (PreparedStatement ps = connection.prepareStatement(String.format(sqlTemplate, table))) {
                Assert.assertTrue(ps instanceof WriterStatementImpl);
                ps.setString(1, "alpha");
                ps.setInt(2, 42);
                ps.setString(3, "gamma");
                Assert.assertEquals(ps.executeUpdate(), 1);
            }

            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT field1, field2, field3 FROM " + table)) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getString(1), "alpha");
                Assert.assertEquals(rs.getInt(2), 42);
                Assert.assertEquals(rs.getString(3), "gamma");
                Assert.assertFalse(rs.next());
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    /**
     * The writer's cleanup paths must be defensive: if the backing buffer fails to close, both the
     * post-insert reset (in {@code executeUpdate()}'s {@code finally}) and {@link WriterStatementImpl#close()}
     * must swallow the failure after logging it at DEBUG, never surfacing an I/O error from cleanup. A buffer
     * that throws on close is injected to exercise both catch blocks deterministically.
     */
    @Test(groups = {"integration"})
    public void testWriterCleanupSwallowsBufferCloseFailure() throws Exception {
        String table = "bt_writer_cleanup_close_fail";
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (field1 Int32) ORDER BY ()");
            }

            final int[] closeAttempts = {0};
            PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " (field1) VALUES (?)");
            Assert.assertTrue(ps instanceof WriterStatementImpl);

            // Replace the writer's backing buffer with one that fails on close, so both cleanup paths hit
            // their defensive catch blocks: executeUpdate()'s finally -> resetWriter(), and close().
            Field outField = WriterStatementImpl.class.getDeclaredField("out");
            outField.setAccessible(true);
            outField.set(ps, new ByteArrayOutputStream() {
                @Override
                public void close() throws IOException {
                    closeAttempts[0]++;
                    throw new IOException("injected buffer close failure");
                }
            });

            // executeUpdate()'s finally resets the writer, closing the buffer; the injected failure must be
            // swallowed (an empty insert may error server-side, but the close failure must never be the cause).
            try {
                ps.executeUpdate();
            } catch (SQLException e) {
                Assert.assertFalse(hasInjectedCause(e),
                        "resetWriter()'s buffer-close failure must be swallowed, not surfaced: " + e);
            }

            // close() also closes the buffer; it must swallow the failure and not throw.
            ps.close();

            Assert.assertTrue(closeAttempts[0] >= 2,
                    "both executeUpdate()'s resetWriter and close() must attempt to close the writer buffer and "
                            + "swallow the failure; observed close attempts = " + closeAttempts[0]);

            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
            }
        }
    }

    @DataProvider(name = "insertTargetFunctionForms")
    Object[][] insertTargetFunctionForms() {
        return new Object[][]{
                {"JAVACC", "INSERT INTO FUNCTION null('id UInt32') VALUES (?)"},
                {"JAVACC", "INSERT INTO TABLE FUNCTION null('id UInt32') VALUES (?)"},
                {"ANTLR4", "INSERT INTO FUNCTION null('id UInt32') VALUES (?)"},
                {"ANTLR4", "INSERT INTO TABLE FUNCTION null('id UInt32') VALUES (?)"},
                {"ANTLR4_PARAMS_PARSER", "INSERT INTO FUNCTION null('id UInt32') VALUES (?)"},
                {"ANTLR4_PARAMS_PARSER", "INSERT INTO TABLE FUNCTION null('id UInt32') VALUES (?)"},
        };
    }

    /**
     * An INSERT whose target is a table function has no plain table to fetch a schema for, so it must stay
     * on the regular SQL path instead of being routed to the RowBinary writer, which would look the
     * function name up as a table and fail with UNKNOWN_TABLE.
     */
    @Test(groups = {"integration"}, dataProvider = "insertTargetFunctionForms")
    public void testInsertIntoTableFunctionUsesSqlPath(String parser, String sql) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement ps = connection.prepareStatement(sql)) {
            Assert.assertFalse(ps instanceof WriterStatementImpl,
                    "INSERT into a table function must not use the RowBinary writer: " + sql);
            ps.setInt(1, 42);
            Assert.assertEquals(ps.executeUpdate(), 1);
        }
    }

    @DataProvider(name = "insertTargetPlainTableForms")
    Object[][] insertTargetPlainTableForms() {
        return new Object[][]{
                {"JAVACC", "INSERT INTO %s VALUES (?)"},
                {"JAVACC", "INSERT INTO TABLE %s VALUES (?)"},
                {"ANTLR4", "INSERT INTO %s VALUES (?)"},
                {"ANTLR4", "INSERT INTO TABLE %s VALUES (?)"},
                {"ANTLR4_PARAMS_PARSER", "INSERT INTO %s VALUES (?)"},
                {"ANTLR4_PARAMS_PARSER", "INSERT INTO TABLE %s VALUES (?)"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "insertTargetPlainTableForms")
    public void testInsertIntoPlainTableStillUsesWriter(String parser, String sqlTemplate) throws SQLException {
        String table = "bt_writer_plain_table";
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (id Int32) ORDER BY ()");
            }

            try (PreparedStatement ps = connection.prepareStatement(String.format(sqlTemplate, table))) {
                waitForTableOnAllReplicas(table);
                Assert.assertTrue(ps instanceof WriterStatementImpl,
                        "INSERT into a plain table must keep using the RowBinary writer: " + sqlTemplate);
                ps.setInt(1, 42);
                Assert.assertEquals(ps.executeUpdate(), 1);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @DataProvider(name = "insertTargetNames")
    Object[][] insertTargetNames() {
        // {INSERT target, databases, tables (the first one gets the row), the insert succeeds}
        Object[][] targets = {
                {"`wq t?%s`", new String[0], new String[]{"`wq t?%s`"}, true},
                {"`wq-%s`.t", new String[]{"`wq-%s`"}, new String[]{"`wq-%s`.t"}, true},
                {"\"wq-%s\".\"t\"", new String[]{"`wq-%s`"}, new String[]{"`wq-%s`.t"}, true},
                {"`wq_%s.t`", new String[]{"wq_%s"}, new String[]{"`wq_%s.t`", "wq_%s.t"}, true},
                {"wq_%s.t", new String[]{"wq_%s"}, new String[]{"wq_%s.t", "`wq_%s.t`"}, true},
                {"`wq``\\\\%s`", new String[0], new String[]{"`wq``\\\\%s`"}, true},
                {"`wq-\\x41%s`", new String[0], new String[]{"`wq-\\x41%s`", "`wq-x41%s`"}, true},
                {"`wq_т_%s`", new String[0], new String[]{"`wq_т_%s`"}, true},
                {"`wq.d%s`.t", new String[]{"`wq.d%s`"}, new String[]{"`wq.d%s`.t"}, true},
                {"wq.d%s.t", new String[]{"`wq.d%s`"}, new String[]{"`wq.d%s`.t"}, false},
        };
        List<Object[]> rows = new ArrayList<>();
        for (SqlParserFacade.SQLParser parser : SqlParserFacade.SQLParser.values()) {
            for (Object[] target : targets) {
                rows.add(new Object[]{parser.name(), target[0], target[1], target[2], target[3]});
            }
        }
        return rows.toArray(new Object[0][]);
    }

    @Test(groups = {"integration"}, dataProvider = "insertTargetNames")
    public void testInsertIntoTableNamedByStatement(String parser, String target, String[] databases,
                                                    String[] tables, boolean expectInsert) throws SQLException {
        String suffix = UUID.randomUUID().toString().replace('-', '_');
        UnaryOperator<String> name = template -> String.format(template, suffix).replace("wq", getDatabase() + "_wq");
        String sql = "INSERT INTO " + name.apply(target) + " VALUES (?)";
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties); Statement stmt = connection.createStatement()) {
            try {
                for (String database : databases) {
                    stmt.execute("CREATE DATABASE " + name.apply(database) + onCluster());
                }
                int tablesInTestDatabase = 0;
                for (String table : tables) {
                    boolean inOtherDatabase = Arrays.stream(databases).anyMatch(d -> table.startsWith(d + "."));
                    stmt.execute("CREATE TABLE " + name.apply(table) + (inOtherDatabase ? onCluster() : "")
                            + " (id Int32) ORDER BY ()");
                    if (!inOtherDatabase) {
                        tablesInTestDatabase++;
                    }
                }
                if (tablesInTestDatabase > 0) {
                    waitForAllReplicas("replicas", "database = '" + getDatabase() + "' AND position(table, '" + suffix
                            + "') > 0 AND is_readonly = 0", tablesInTestDatabase);
                }

                if (expectInsert) {
                    try (PreparedStatement ps = connection.prepareStatement(sql)) {
                        Assert.assertTrue(ps instanceof WriterStatementImpl, sql);
                        ps.setInt(1, 7);
                        Assert.assertEquals(ps.executeUpdate(), 1, sql);
                    }
                } else {
                    Exception e = Assert.expectThrows(Exception.class, () -> {
                        try (PreparedStatement ps = connection.prepareStatement(sql)) {
                            ps.setInt(1, 7);
                            ps.executeUpdate();
                        }
                    });
                    Assert.assertTrue(e.getMessage().contains("SYNTAX_ERROR"), e.getMessage());
                }

                for (int i = 0; i < tables.length; i++) {
                    String table = name.apply(tables[i]);
                    try (ResultSet rs = stmt.executeQuery("SELECT count() FROM " + table)) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(rs.getLong(1), expectInsert && i == 0 ? 1L : 0L, sql + " -> " + table);
                    }
                }
            } finally {
                for (String table : tables) {
                    if (Arrays.stream(databases).noneMatch(d -> table.startsWith(d + "."))) {
                        stmt.execute("DROP TABLE IF EXISTS " + name.apply(table));
                    }
                }
                for (String database : databases) {
                    stmt.execute("DROP DATABASE IF EXISTS " + name.apply(database) + onCluster());
                }
            }
        }
    }

    @DataProvider(name = "antlr4ParserBackends")
    Object[][] antlr4ParserBackends() {
        return new Object[][]{
                {SqlParserFacade.SQLParser.ANTLR4.name()},
                {SqlParserFacade.SQLParser.ANTLR4_PARAMS_PARSER.name()},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "antlr4ParserBackends")
    public void testInsertWithUnparseableFunctionNotWrittenWithRowBinary(String parserName) throws SQLException {
        String table = "bt_writer_unparseable_function";
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parserName);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (v1 Int32, v2 String) ORDER BY ()");
                waitForTableOnAllReplicas(table);
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO " + table + " (v1, v2) VALUES (?, hex(x'AB'))")) {
                Assert.assertFalse(ps instanceof WriterStatementImpl,
                        "An insert with a function in its values list must not be written with the RowBinary writer");
                ps.setInt(1, 1);
                Assert.assertEquals(ps.executeUpdate(), 1);
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO " + table + " (v1, v2) VALUES (?, ?)")) {
                Assert.assertTrue(ps instanceof WriterStatementImpl);
                ps.setInt(1, 2);
                ps.setString(2, "CD");
                Assert.assertEquals(ps.executeUpdate(), 1);
            }

            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT v1, v2 FROM " + table + " ORDER BY v1")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt(1), 1);
                Assert.assertEquals(rs.getString(2), "AB");
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt(1), 2);
                Assert.assertEquals(rs.getString(2), "CD");
                Assert.assertFalse(rs.next());
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @DataProvider(name = "insertValuesListForms")
    Object[][] insertValuesListForms() {
        Object[][] statements = {
                {"INSERT INTO %s (a, b, c) VALUES (?, ?, ?)", new int[]{7, 20, 30}, true},
                {"INSERT INTO %s (a, b, c) VALUES (7, ?, ?)", new int[]{20, 30}, false},
                {"INSERT INTO %s (a, b, c) VALUES (?, 20, ?)", new int[]{7, 30}, false},
                {"INSERT INTO %s (a, b, c) VALUES (?, ? + 1, ?)", new int[]{7, 19, 30}, false},
                {"INSERT INTO %s (a, b, c) VALUES ({fn ABS(-7)}, ?, ?)", new int[]{20, 30}, false},
        };
        List<Object[]> rows = new ArrayList<>();
        for (SqlParserFacade.SQLParser parser : SqlParserFacade.SQLParser.values()) {
            for (Object[] statement : statements) {
                rows.add(new Object[]{parser.name(), statement[0], statement[1], statement[2]});
            }
        }
        return rows.toArray(new Object[0][]);
    }

    @Test(groups = {"integration"}, dataProvider = "insertValuesListForms")
    public void testInsertUsesWriterOnlyForValuesListOfPlaceholders(String parser, String sqlTemplate, int[] params,
                                                                     boolean expectWriter) throws SQLException {
        String table = "bt_writer_values_list_" + UUID.randomUUID().toString().replace('-', '_');
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (a Int32, b Int32, c Nullable(Int32)) ORDER BY ()");
            }

            try {
                waitForTableOnAllReplicas(table);
                String sql = String.format(sqlTemplate, table);
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    Assert.assertEquals(ps instanceof WriterStatementImpl, expectWriter,
                            "Only a values list of placeholders must use the RowBinary writer: " + sql);
                    for (int i = 0; i < params.length; i++) {
                        ps.setInt(i + 1, params[i]);
                    }
                    Assert.assertEquals(ps.executeUpdate(), 1);
                }

                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT a, b, c FROM " + table)) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getInt("a"), 7);
                    Assert.assertEquals(rs.getInt("b"), 20);
                    Assert.assertEquals(rs.getObject("c"), 30);
                    Assert.assertFalse(rs.next());
                }
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    private interface ValueBinder {
        void bind(PreparedStatement stmt, int index) throws Exception;
    }

    @DataProvider(name = "nonStringValueColumnTypes")
    public static Object[][] nonStringValueColumnTypes() {
        BigInteger maxUInt64 = new BigInteger("18446744073709551615");
        return new Object[][] {
                {"Int8", (ValueBinder) (s, i) -> s.setInt(i, -8), "-8"},
                {"UInt8", (ValueBinder) (s, i) -> s.setInt(i, 200), "200"},
                {"Int16", (ValueBinder) (s, i) -> s.setInt(i, -16), "-16"},
                {"UInt16", (ValueBinder) (s, i) -> s.setInt(i, 60000), "60000"},
                {"Int32", (ValueBinder) (s, i) -> s.setInt(i, -32), "-32"},
                {"UInt32", (ValueBinder) (s, i) -> s.setLong(i, 4000000000L), "4000000000"},
                {"Int64", (ValueBinder) (s, i) -> s.setLong(i, -64L), "-64"},
                {"UInt64", (ValueBinder) (s, i) -> s.setObject(i, maxUInt64), "18446744073709551615"},
                {"Int128", (ValueBinder) (s, i) -> s.setObject(i, BigInteger.valueOf(-128)), "-128"},
                {"UInt128", (ValueBinder) (s, i) -> s.setObject(i, BigInteger.valueOf(128)), "128"},
                {"Int256", (ValueBinder) (s, i) -> s.setObject(i, BigInteger.valueOf(-256)), "-256"},
                {"UInt256", (ValueBinder) (s, i) -> s.setObject(i, BigInteger.valueOf(256)), "256"},
                {"Nullable(UInt64)", (ValueBinder) (s, i) -> s.setObject(i, maxUInt64), "18446744073709551615"},
                {"LowCardinality(Int32)", (ValueBinder) (s, i) -> s.setInt(i, 32), "32"},
                {"SimpleAggregateFunction(max, Nullable(Int64))", (ValueBinder) (s, i) -> s.setLong(i, 64L), "64"},
                {"SimpleAggregateFunction(anyLast, SimpleAggregateFunction(max, UInt32))",
                        (ValueBinder) (s, i) -> s.setLong(i, 32L), "32"},
                {"Float32", (ValueBinder) (s, i) -> s.setFloat(i, 1.5f), "1.5"},
                {"Float64", (ValueBinder) (s, i) -> s.setDouble(i, 2.5), "2.5"},
                {"Decimal(10, 2)", (ValueBinder) (s, i) -> s.setBigDecimal(i, new BigDecimal("1.25")), "1.25"},
                {"Bool", (ValueBinder) (s, i) -> s.setBoolean(i, true), "true"},
                {"Date", (ValueBinder) (s, i) -> s.setObject(i, LocalDate.of(2024, 1, 2)), "2024-01-02"},
                {"DateTime('UTC')", (ValueBinder) (s, i) -> s.setObject(i, LocalDateTime.of(2024, 1, 2, 3, 4, 5)),
                        "2024-01-02 03:04:05"},
                {"UUID", (ValueBinder) (s, i) -> s.setObject(i, UUID.fromString("61f0c404-5cb3-11e7-907b-a6006ad3dba0")),
                        "61f0c404-5cb3-11e7-907b-a6006ad3dba0"},
                {"IPv4", (ValueBinder) (s, i) -> s.setObject(i, InetAddress.getByName("10.0.0.1")), "10.0.0.1"},
                {"Array(String)", (ValueBinder) (s, i) -> s.setObject(i, Arrays.asList("a", "b")), "['a','b']"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "nonStringValueColumnTypes")
    public void testWriterRejectsStringForNonStringColumn(String type, ValueBinder bind, String expected)
            throws Exception {
        String table = "writer_stmt_non_string_" + UUID.randomUUID().toString().replace('-', '_');
        Properties createProperties = new Properties();
        createProperties.setProperty(DriverProperties.serverSetting("allow_suspicious_low_cardinality_types"), "1");
        runQuery("CREATE TABLE " + table + " (id Int32, v " + type + ", tail Int32) ORDER BY id", createProperties);

        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try {
            waitForTableOnAllReplicas(table);
            try (Connection connection = getJdbcConnection(properties);
                 PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                Assert.assertTrue(stmt instanceof WriterStatementImpl);
                stmt.setInt(1, 1);
                bind.bind(stmt, 2);
                List<Assert.ThrowingRunnable> stringSetters = Arrays.asList(
                        () -> stmt.setString(2, "18"),
                        () -> stmt.setNString(2, "18"),
                        () -> stmt.setObject(2, "18"),
                        () -> stmt.setObject(2, "18", Types.VARCHAR),
                        () -> stmt.setObject(2, "18", JDBCType.VARCHAR));
                for (Assert.ThrowingRunnable stringSetter : stringSetters) {
                    SQLException thrown = Assert.expectThrows(SQLException.class, stringSetter);
                    Assert.assertEquals(thrown.getSQLState(), ExceptionUtils.SQL_STATE_DATA_EXCEPTION);
                    Assert.assertEquals(thrown.getMessage(),
                            "Cannot convert a String value to " + type + " for column 'v' (parameter 2)");
                }
                stmt.setInt(3, 7);
                stmt.addBatch();
                stmt.executeBatch();
            }

            try (Connection connection = getJdbcConnection();
                 Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT toString(v), tail FROM " + table + " ORDER BY id")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getString(1), expected);
                Assert.assertEquals(rs.getInt(2), 7);
                Assert.assertFalse(rs.next());
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test(groups = {"integration"})
    public void testWriterRejectsStringForAggregateFunctionColumn() throws Exception {
        String table = "writer_stmt_agg_string_" + UUID.randomUUID().toString().replace('-', '_');
        String type = "AggregateFunction(any, String)";
        runQuery("CREATE TABLE " + table + " (id Int32, v " + type + ") ORDER BY id");

        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
            Assert.assertTrue(stmt instanceof WriterStatementImpl);
            List<Assert.ThrowingRunnable> stringSetters = Arrays.asList(
                    () -> stmt.setString(2, "18"),
                    () -> stmt.setObject(2, "18"));
            for (Assert.ThrowingRunnable stringSetter : stringSetters) {
                SQLException thrown = Assert.expectThrows(SQLException.class, stringSetter);
                Assert.assertEquals(thrown.getSQLState(), ExceptionUtils.SQL_STATE_DATA_EXCEPTION);
                Assert.assertEquals(thrown.getMessage(),
                        "Cannot convert a String value to " + type + " for column 'v' (parameter 2)");
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    @DataProvider(name = "stringValueColumnTypes")
    public static Object[][] stringValueColumnTypes() {
        return new Object[][] {
                {"String", "18", "toString(v)", "18"},
                {"Nullable(String)", "\u017c\u00f3\u0142w", "toString(v)", "\u017c\u00f3\u0142w"},
                {"LowCardinality(Nullable(String))", "abc", "toString(v)", "abc"},
                {"FixedString(4)", "abcd", "toString(v)", "abcd"},
                {"SimpleAggregateFunction(anyLast, Nullable(String))", "28", "toString(v)", "28"},
                {"Enum8('a' = 1, 'b' = 2)", "b", "toString(v)", "b"},
                {"Enum16('a' = 1, 'b' = 1000)", "b", "toString(v)", "b"},
                {"JSON", "{\"a\":\"x\"}", "toString(v)", "{\"a\":\"x\"}"},
                {"Dynamic", "abc", "concat(dynamicType(v), ':', toString(v))", "String:abc"},
                {"Variant(String, UInt64)", "18", "concat(variantType(v), ':', toString(v))", "String:18"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "stringValueColumnTypes")
    public void testWriterAcceptsStringForStringValueColumn(String type, String value, String select, String expected)
            throws Exception {
        boolean experimental = type.startsWith("JSON") || type.startsWith("Dynamic") || type.startsWith("Variant");
        if (experimental && earlierThan(24, 8)) {
            throw new SkipException(type + " needs ClickHouse 24.8 or later");
        }
        String table = "writer_stmt_string_value_" + UUID.randomUUID().toString().replace('-', '_');
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        if (experimental) {
            properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_json_type"), "1");
            properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_dynamic_type"), "1");
            properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_variant_type"), "1");
            properties.setProperty(ClientConfigProperties.serverSetting(
                    ServerSettings.INPUT_FORMAT_BINARY_READ_JSON_AS_STRING), "1");
        }
        List<ParameterSetter> setters = Arrays.asList(
                (s, i, v) -> s.setString(i, v),
                (s, i, v) -> s.setNString(i, v),
                (s, i, v) -> s.setObject(i, v),
                (s, i, v) -> s.setObject(i, v, Types.VARCHAR),
                (s, i, v) -> s.setObject(i, v, JDBCType.VARCHAR));
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, v " + type + ", tail Int32) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                List<List<Object>> expectedRows = new ArrayList<>();
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    for (int r = 0; r < setters.size(); r++) {
                        ps.setInt(1, r);
                        setters.get(r).set(ps, 2, value);
                        ps.setInt(3, 7);
                        ps.addBatch();
                        expectedRows.add(Arrays.asList(r, expected, 7));
                    }
                    ps.executeBatch();
                }

                List<List<Object>> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, " + select + ", tail FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getInt(3)));
                    }
                }
                Assert.assertEquals(actual, expectedRows, type);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testWriterAcceptsNullStringAndBigIntegerForIntegerColumn() throws Exception {
        String table = "writer_stmt_int_null_string_" + UUID.randomUUID().toString().replace('-', '_');
        runQuery("CREATE TABLE " + table + " (id Int32, v Nullable(UInt64), s String,"
                + " a SimpleAggregateFunction(anyLast, String), tail Int32) ORDER BY id");

        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try {
            waitForTableOnAllReplicas(table);
            try (Connection connection = getJdbcConnection(properties);
                 PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?, ?, ?)")) {
                Assert.assertTrue(stmt instanceof WriterStatementImpl);
                stmt.setInt(1, 1);
                stmt.setString(2, null);
                stmt.setString(3, "18");
                stmt.setString(4, "28");
                stmt.setInt(5, 7);
                stmt.addBatch();
                stmt.setInt(1, 2);
                stmt.setObject(2, new BigInteger("18446744073709551615"));
                stmt.setObject(3, "19");
                stmt.setObject(4, "29");
                stmt.setInt(5, 8);
                stmt.addBatch();
                stmt.executeBatch();
            }

            try (Connection connection = getJdbcConnection();
                 Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT toString(v), s, a, tail FROM " + table + " ORDER BY id")) {
                Assert.assertTrue(rs.next());
                Assert.assertNull(rs.getString(1));
                Assert.assertEquals(rs.getString(2), "18");
                Assert.assertEquals(rs.getString(3), "28");
                Assert.assertEquals(rs.getInt(4), 7);
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getString(1), "18446744073709551615");
                Assert.assertEquals(rs.getString(2), "19");
                Assert.assertEquals(rs.getString(3), "29");
                Assert.assertEquals(rs.getInt(4), 8);
                Assert.assertFalse(rs.next());
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    @DataProvider(name = "timeOfDayValues")
    public static Object[][] timeOfDayValues() {
        Time time = Time.valueOf("13:14:15");
        Time timeWithMillis = new Time(time.getTime() + 123);
        Time utcTimeWithMillis = new Time(47_655_123L);
        Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        LocalTime nanos = LocalTime.of(13, 14, 15, 123_456_789);
        return new Object[][] {
                {"Time", (ValueBinder) (s, i) -> s.setTime(i, time), "13:14:15"},
                {"Time", (ValueBinder) (s, i) -> s.setTime(i, utcTimeWithMillis, utc), "13:14:15"},
                {"Time", (ValueBinder) (s, i) -> s.setObject(i, time), "13:14:15"},
                {"Time", (ValueBinder) (s, i) -> s.setObject(i, time, Types.TIME), "13:14:15"},
                {"Time", (ValueBinder) (s, i) -> s.setObject(i, nanos), "13:14:15"},
                {"Time", (ValueBinder) (s, i) -> s.setObject(i, 47655), "13:14:15"},
                {"Nullable(Time)", (ValueBinder) (s, i) -> s.setTime(i, time), "13:14:15"},
                {"SimpleAggregateFunction(anyLast, Time)", (ValueBinder) (s, i) -> s.setObject(i, nanos), "13:14:15"},
                {"Time64(0)", (ValueBinder) (s, i) -> s.setObject(i, nanos), "13:14:15"},
                {"Time64(3)", (ValueBinder) (s, i) -> s.setTime(i, time), "13:14:15.000"},
                {"Time64(3)", (ValueBinder) (s, i) -> s.setTime(i, utcTimeWithMillis, utc), "13:14:15.123"},
                {"Time64(3)", (ValueBinder) (s, i) -> s.setObject(i, nanos, JDBCType.TIME), "13:14:15.123"},
                {"Time64(3)", (ValueBinder) (s, i) -> s.setObject(i, 47_655_123L), "13:14:15.123"},
                {"Time64(3)", (ValueBinder) (s, i) -> s.setObject(i, timeWithMillis), "13:14:15.000"},
                {"Nullable(Time64(6))", (ValueBinder) (s, i) -> s.setObject(i, time), "13:14:15.000000"},
                {"Time64(9)", (ValueBinder) (s, i) -> s.setObject(i, nanos), "13:14:15.123456789"},
                {"String", (ValueBinder) (s, i) -> s.setTime(i, time), "13:14:15"},
                {"String", (ValueBinder) (s, i) -> s.setObject(i, Time.valueOf("13:14:00")), "13:14:00"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "timeOfDayValues")
    public void testWriterStoresTimeOfDay(String type, ValueBinder bind, String expected) throws Exception {
        if (earlierThan(25, 6)) {
            throw new SkipException("Time and Time64 need ClickHouse 25.6 or later");
        }
        Properties properties = new Properties();
        properties.setProperty(ClientConfigProperties.serverSetting("allow_experimental_time_time64_type"), "1");
        assertWriterStoresRows(type, properties, Collections.singletonList(bind), expected);
    }

    @Test(groups = {"integration"})
    public void testWriterRejectsTimeOfDayForIntegerColumn() throws Exception {
        String table = "writer_stmt_time_int_" + UUID.randomUUID().toString().replace('-', '_');
        runQuery("CREATE TABLE " + table + " (id Int32, v Int32, tail Int32) ORDER BY id");
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        try (Connection connection = getJdbcConnection(properties);
             PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
            Assert.assertTrue(stmt instanceof WriterStatementImpl);
            stmt.setInt(1, 1);
            stmt.setObject(2, LocalTime.of(13, 14, 15));
            stmt.setInt(3, 7);
            Assert.expectThrows(SQLException.class, stmt::executeUpdate);
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    @DataProvider(name = "sqlArrayValues")
    public static Object[][] sqlArrayValues() {
        return new Object[][] {
                {"Array(Int32)", "Int32", new Object[] {1, 2}, "[1,2]"},
                {"Array(Nullable(Int32))", "Nullable(Int32)", new Object[] {1, null}, "[1,NULL]"},
                {"Array(Array(Int32))", "Array(Int32)", new Object[] {new Integer[] {1, 2}, new Integer[] {3}},
                        "[[1,2],[3]]"},
                {"Array(String)", "String", new Object[] {"a", "b"}, "['a','b']"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "sqlArrayValues")
    public void testWriterStoresSqlArrayOfSetObject(String type, String elementType, Object[] elements, String expected)
            throws Exception {
        List<ValueBinder> binders = Arrays.asList(
                (s, i) -> s.setObject(i, s.getConnection().createArrayOf(elementType, elements)),
                (s, i) -> s.setObject(i, s.getConnection().createArrayOf(elementType, elements), Types.ARRAY),
                (s, i) -> s.setObject(i, s.getConnection().createArrayOf(elementType, elements), JDBCType.ARRAY),
                (s, i) -> s.setArray(i, s.getConnection().createArrayOf(elementType, elements)));
        assertWriterStoresRows(type, new Properties(), binders, expected);
    }

    @Test(groups = {"integration"})
    public void testWriterStoresTextOfSqlArrayForStringColumn() throws Exception {
        java.sql.Array array = new com.clickhouse.jdbc.types.Array(ClickHouseColumn.of("v", "Int32"),
                new Integer[] {1, 2}) {
            @Override
            public String toString() {
                return "[1,2]";
            }
        };
        assertWriterStoresRows("String", new Properties(),
                Arrays.asList((s, i) -> s.setObject(i, array), (s, i) -> s.setObject(i, array, Types.VARCHAR)), "[1,2]");
    }

    /**
     * Inserts one row for each binder through the writer (a connection with {@code properties}), with the value of
     * the binder in the middle column, and checks the whole rows.
     */
    private void assertWriterStoresRows(String type, Properties properties, List<ValueBinder> binders, String expected)
            throws Exception {
        String table = "writer_stmt_value_" + UUID.randomUUID().toString().replace('-', '_');
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("CREATE TABLE " + table + " (id Int32, v " + type + ", tail Int32) ORDER BY id");
            }

            try {
                waitForTableOnAllReplicas(table);
                List<List<Object>> expectedRows = new ArrayList<>();
                try (PreparedStatement ps = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl);
                    for (int r = 0; r < binders.size(); r++) {
                        ps.setInt(1, r);
                        binders.get(r).bind(ps, 2);
                        ps.setInt(3, 7);
                        ps.addBatch();
                        expectedRows.add(Arrays.asList(r, expected, 7));
                    }
                    ps.executeBatch();
                }

                List<List<Object>> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, toString(v), tail FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(Arrays.asList(rs.getInt(1), rs.getString(2), rs.getInt(3)));
                    }
                }
                Assert.assertEquals(actual, expectedRows, type);
            } finally {
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("DROP TABLE IF EXISTS " + table);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testSqlStatementSendsStringForIntegerColumnToServer() throws Exception {
        String table = "writer_stmt_int_string_sql_" + UUID.randomUUID().toString().replace('-', '_');
        runQuery("CREATE TABLE " + table + " (id Int32, v UInt64, tail Int32) ORDER BY id");

        Properties properties = new Properties();
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try {
            waitForTableOnAllReplicas(table);
            try (Connection connection = getJdbcConnection(properties);
                 PreparedStatement stmt = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?, ?)")) {
                Assert.assertFalse(stmt instanceof WriterStatementImpl);
                stmt.setInt(1, 1);
                stmt.setString(2, "18446744073709551615");
                stmt.setInt(3, 7);
                stmt.execute();
            }

            try (Connection connection = getJdbcConnection();
                 Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT toString(v), tail FROM " + table + " ORDER BY id")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getString(1), "18446744073709551615");
                Assert.assertEquals(rs.getInt(2), 7);
                Assert.assertFalse(rs.next());
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    private static boolean hasInjectedCause(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof IOException && "injected buffer close failure".equals(c.getMessage())) {
                return true;
            }
        }
        return false;
    }

    // --- Tests for issue #3422: RowBinary writer must respect the INSERT column list ---

    @DataProvider(name = "allParsers")
    Object[][] allParsers() {
        return new Object[][]{
                {"JAVACC"},
                {"ANTLR4"},
                {"ANTLR4_PARAMS_PARSER"},
        };
    }

    /**
     * INSERT INTO t (b, a) VALUES (?, ?) must store parameter 1 into column b and parameter 2 into
     * column a, not the other way around. Before the fix, the writer ignored the column list and
     * wrote values in the table's column order.
     */
    @Test(groups = {"integration"}, dataProvider = "allParsers")
    public void testInsertColumnReordering(String parser) throws SQLException {
        String table = "bt_writer_col_reorder_" + parser.toLowerCase();
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (a Int32, b Int32) ORDER BY ()");
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO " + table + " (b, a) VALUES (?, ?)")) {
                Assert.assertTrue(ps instanceof WriterStatementImpl,
                        "Expected WriterStatementImpl for parser " + parser);
                ps.setInt(1, 10); // b = 10
                ps.setInt(2, 20); // a = 20
                Assert.assertEquals(ps.executeUpdate(), 1);
            }

            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT a, b FROM " + table)) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt("a"), 20);
                Assert.assertEquals(rs.getInt("b"), 10);
                Assert.assertFalse(rs.next());
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    /**
     * INSERT INTO t (k, b) VALUES (?, ?) on a table (k Int32, a Nullable(Int32), b Nullable(Int32))
     * must leave column a as NULL.
     */
    @Test(groups = {"integration"}, dataProvider = "allParsers")
    public void testInsertColumnSubset(String parser) throws SQLException {
        String table = "bt_writer_col_subset_" + parser.toLowerCase();
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table +
                        " (k Int32, a Nullable(Int32), b Nullable(Int32)) ORDER BY ()");
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO " + table + " (k, b) VALUES (?, ?)")) {
                Assert.assertTrue(ps instanceof WriterStatementImpl,
                        "Expected WriterStatementImpl for parser " + parser);
                ps.setInt(1, 1);  // k = 1
                ps.setInt(2, 42); // b = 42
                Assert.assertEquals(ps.executeUpdate(), 1);
            }

            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT k, a, b FROM " + table)) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt("k"), 1);
                Assert.assertNull(rs.getObject("a"), "Column a should be NULL");
                Assert.assertEquals(rs.getInt("b"), 42);
                Assert.assertFalse(rs.next());
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    /**
     * executeBatch with a reordered column list must place values in the correct columns.
     */
    @Test(groups = {"integration"}, dataProvider = "allParsers")
    public void testBatchInsertColumnReordering(String parser) throws SQLException {
        String table = "bt_writer_batch_reorder_" + parser.toLowerCase();
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (a Int32, b String) ORDER BY ()");
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO " + table + " (b, a) VALUES (?, ?)")) {
                Assert.assertTrue(ps instanceof WriterStatementImpl,
                        "Expected WriterStatementImpl for parser " + parser);
                ps.setString(1, "row1"); // b
                ps.setInt(2, 1);         // a
                ps.addBatch();
                ps.setString(1, "row2"); // b
                ps.setInt(2, 2);         // a
                ps.addBatch();
                int[] results = ps.executeBatch();
                Assert.assertEquals(results.length, 2);
            }

            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT a, b FROM " + table + " ORDER BY a")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt("a"), 1);
                Assert.assertEquals(rs.getString("b"), "row1");
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt("a"), 2);
                Assert.assertEquals(rs.getString("b"), "row2");
                Assert.assertFalse(rs.next());
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    /**
     * Backtick-quoted column names must be matched to the table schema correctly.
     */
    @Test(groups = {"integration"}, dataProvider = "allParsers")
    public void testInsertQuotedColumnReordering(String parser) throws SQLException {
        String table = "bt_writer_quoted_reorder_" + parser.toLowerCase();
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (a Int32, b Int32) ORDER BY ()");
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO " + table + " (`b`, `a`) VALUES (?, ?)")) {
                Assert.assertTrue(ps instanceof WriterStatementImpl,
                        "Expected WriterStatementImpl for parser " + parser);
                ps.setInt(1, 10); // b = 10
                ps.setInt(2, 20); // a = 20
                Assert.assertEquals(ps.executeUpdate(), 1);
            }

            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT a, b FROM " + table)) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt("a"), 20);
                Assert.assertEquals(rs.getInt("b"), 10);
                Assert.assertFalse(rs.next());
            }
        } finally {
            runQuery("DROP TABLE IF EXISTS " + table);
        }
    }

    /**
     * Preparing a statement with a column name that does not exist in the table schema must throw
     * a {@link SQLException} with SQL state {@code 42703} (UNDEFINED_COLUMN) rather than an NPE.
     */
    @Test(groups = {"integration"}, dataProvider = "allParsers")
    public void testInvalidColumnNameThrowsSqlException(String parser) throws SQLException {
        String table = "bt_writer_invalid_col_" + parser.toLowerCase();
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (a Int32) ORDER BY ()");
            }

            try {
                SQLException thrown = Assert.expectThrows(SQLException.class,
                        () -> connection.prepareStatement(
                                "INSERT INTO " + table + " (nonexistent) VALUES (?)"));
                Assert.assertEquals(thrown.getSQLState(), "42703",
                        "Expected UNDEFINED_COLUMN SQL state for parser " + parser);
            } finally {
                runQuery("DROP TABLE IF EXISTS " + table);
            }
        }
    }

    /**
     * Calling {@code executeUpdate()} multiple times on the same statement must insert each row
     * independently — no row data from a previous call must bleed into the next.
     */
    @Test(groups = {"integration"}, dataProvider = "allParsers")
    public void testStatementReuseIsolatesRows(String parser) throws SQLException {
        String table = "bt_writer_reuse_" + parser.toLowerCase();
        Properties properties = new Properties();
        properties.setProperty(DriverProperties.BETA_ROW_BINARY_WRITER.getKey(), "true");
        properties.setProperty(DriverProperties.SQL_PARSER.getKey(), parser);
        properties.setProperty(ASYNC_INSERT_SETTING_KEY, ServerSettings.OFF);
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + table);
                stmt.execute("CREATE TABLE " + table + " (id Int32, v String) ORDER BY id");
            }

            try {
                try (PreparedStatement ps = connection.prepareStatement(
                        "INSERT INTO " + table + " VALUES (?, ?)")) {
                    Assert.assertTrue(ps instanceof WriterStatementImpl,
                            "Expected WriterStatementImpl for parser " + parser);

                    ps.setInt(1, 1);
                    ps.setString(2, "first");
                    Assert.assertEquals(ps.executeUpdate(), 1, "first executeUpdate");

                    ps.setInt(1, 2);
                    ps.setString(2, "second");
                    Assert.assertEquals(ps.executeUpdate(), 1, "second executeUpdate");

                    ps.setInt(1, 3);
                    ps.setString(2, "third");
                    Assert.assertEquals(ps.executeUpdate(), 1, "third executeUpdate");
                }

                List<String> actual = new ArrayList<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery("SELECT id, v FROM " + table + " ORDER BY id")) {
                    while (rs.next()) {
                        actual.add(rs.getInt(1) + "=" + rs.getString(2));
                    }
                }
                Assert.assertEquals(actual, Arrays.asList("1=first", "2=second", "3=third"),
                        "Row isolation failed for parser " + parser);
            } finally {
                runQuery("DROP TABLE IF EXISTS " + table);
            }
        }
    }
}
