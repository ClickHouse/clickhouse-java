package com.clickhouse.client.api.data_formats;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.data_formats.internal.StringValue;
import com.clickhouse.client.api.data_formats.stream.ClickHouseRowBinaryDecoder;
import com.clickhouse.client.api.data_formats.stream.BufferedRowBinaryDecoder;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseVersion;
import com.clickhouse.data.format.BinaryStreamUtils;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Array;
import java.math.BigInteger;
import java.time.LocalDateTime;
import java.time.Period;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;

public class RowBinaryObjectReaderTest extends BaseIntegrationTest {

    private static final String NO_NEW_TYPES = "(,25.2]";

    private Client client;

    @BeforeClass(groups = {"integration"})
    public void setUp() {
        client = createClientBuilder().build();
    }

    private Client.Builder createClientBuilder() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isCloud())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase());
    }

    @AfterClass(groups = {"integration"})
    public void tearDown() {
        client.close();
    }

    @DataProvider(name = "values")
    public static Object[][] values() {
        // value, settings of the query, Java class of the value, ClickHouse versions that do not have the type
        return new Object[][] {
                {"CAST('{\"a\": {\"b\": 42}, \"c\": [1, 2]}' AS JSON)", new QuerySettings(), HashMap.class,
                        NO_NEW_TYPES},
                {"CAST('{\"a\": 1}' AS JSON)", new QuerySettings()
                        .serverSetting(ServerSettings.OUTPUT_FORMAT_BINARY_WRITE_JSON_AS_STRING, "1"), String.class,
                        NO_NEW_TYPES},
                {"CAST(toInt32(42) AS Variant(Int32, String))", new QuerySettings(), Integer.class, NO_NEW_TYPES},
                {"CAST(NULL AS Variant(Int32, String))", new QuerySettings(), null, NO_NEW_TYPES},
                {"CAST(toDateTime64('2024-02-29 12:34:56.789', 3, 'Europe/Berlin') AS Dynamic)", new QuerySettings(),
                        ZonedDateTime.class, NO_NEW_TYPES},
                {"CAST('12:34:56' AS Time)", new QuerySettings()
                        .serverSetting("allow_experimental_time_time64_type", "1"), LocalDateTime.class, "(,25.5]"},
                {"toIntervalDay(3)", new QuerySettings(), Period.class, null},
                {"CAST((1.5, 2.5) AS Point)", new QuerySettings(), double[].class, null},
                {"CAST([[(0, 0), (10, 0), (10, 10)]] AS Polygon)", new QuerySettings(), double[][][].class, null},
                {"toDateTime('2024-02-29 12:34:56')", new QuerySettings()
                        .setOption(ClientConfigProperties.USE_SERVER_TIMEZONE.getKey(), false)
                        .setOption(ClientConfigProperties.USE_TIMEZONE.getKey(), TimeZone.getTimeZone("Asia/Tokyo")),
                        ZonedDateTime.class, null},
                {"toUInt64(18446744073709551615)", new QuerySettings(), BigInteger.class, null},
                {"CAST([(1, 'a'), (2, NULL)] AS Array(Tuple(Int32, Nullable(String))))", new QuerySettings(),
                        BinaryStreamReader.ArrayValue.class, null},
                {"CAST(NULL AS Nullable(String))", new QuerySettings(), null, null},
                {"CAST('text' AS Nullable(String))", new QuerySettings(), String.class, null},
                {"'text'", new QuerySettings()
                        .setOption(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), true), StringValue.class,
                        null},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "values")
    public void testReadsSameValueAsFormatReader(String expression, QuerySettings settings, Class<?> valueClass,
                                                 String versionsWithoutType) throws Exception {
        if (versionsWithoutType != null && isVersionMatch(versionsWithoutType)) {
            throw new SkipException("ClickHouse " + versionsWithoutType + " cannot return " + expression);
        }
        String sql = "SELECT toInt32(-1) AS head, " + expression + " AS v, toFloat64(2.5) AS tail";

        Object expected;
        try (QueryResponse response = client.query(sql, settings).get(30, TimeUnit.SECONDS)) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());
            expected = reader.readValue("v");
        }
        Assert.assertEquals(expected == null ? null : expected.getClass(), valueClass);

        try (QueryResponse response = client.query(sql, settings).get(30, TimeUnit.SECONDS)) {
            // With a buffer of 8 bytes, the value is in more than one fill of the buffer.
            BufferedRowBinaryDecoder in = new BufferedRowBinaryDecoder(response.getInputStream(), 8);
            RowBinaryObjectReader objects = new RowBinaryObjectReader(response.getSettings());
            ClickHouseColumn column = in.getSchema().getColumnByName("v");

            Assert.assertEquals(in.readIntLE(), -1);
            Object value = objects.readValue(in, column);
            Assert.assertEquals(in.readDoubleLE(), 2.5d);
            Assert.assertTrue(in.isAtEnd());

            Assert.assertEquals(value == null ? null : value.getClass(), valueClass);
            Assert.assertEquals(comparable(value), comparable(expected));
        }
    }

    @Test(groups = {"integration"})
    public void testUsesTypeHints() throws Exception {
        Map<ClickHouseDataType, Class<?>> typeHints = Collections.singletonMap(ClickHouseDataType.Array, List.class);
        String sql = "SELECT CAST([1, 2, 3] AS Array(Int32)) AS v";
        try (Client hintedClient = createClientBuilder().typeHintMapping(typeHints).build()) {
            Object expected;
            try (QueryResponse response = hintedClient.query(sql).get(30, TimeUnit.SECONDS)) {
                ClickHouseBinaryFormatReader reader = hintedClient.newBinaryFormatReader(response);
                Assert.assertNotNull(reader.next());
                expected = reader.readValue("v");
            }

            try (QueryResponse response = hintedClient.query(sql).get(30, TimeUnit.SECONDS)) {
                ClickHouseRowBinaryDecoder in = hintedClient.createRowBinaryDecoder(response);
                Object value = new RowBinaryObjectReader(response.getSettings(), typeHints)
                        .readValue(in, in.getSchema().getColumnByName("v"));
                Assert.assertTrue(in.isAtEnd());
                Assert.assertEquals(value, Arrays.asList(1, 2, 3));
                Assert.assertEquals(value, expected);
            }
        }
    }

    @DataProvider(name = "cutValues")
    public static Object[][] cutValues() {
        // bytes of a Nullable(Int64) value that the stream has: none, the null flag only, the flag and 7 of 8 bytes
        return new Object[][] {{new byte[0]}, {new byte[1]}, {new byte[8]}};
    }

    @Test(dataProvider = "cutValues")
    public void testEndOfStreamInValueFails(byte[] startOfValue) throws IOException {
        BufferedRowBinaryDecoder in = new BufferedRowBinaryDecoder(
                new ByteArrayInputStream(stream("Nullable(Int64)", startOfValue)));
        RowBinaryObjectReader objects = new RowBinaryObjectReader(new QuerySettings().setUseTimeZone("UTC"));

        EOFException failure = Assert.expectThrows(EOFException.class,
                () -> objects.readValue(in, in.getSchema().getColumnByName("v")));
        Assert.assertSame(Assert.expectThrows(EOFException.class, in::isAtEnd), failure);
    }

    @Test
    public void testStreamFailureInValueIsThrownAsIs() throws IOException {
        IOException failure = new IOException("connection reset");
        InputStream stream = new FilterInputStream(new ByteArrayInputStream(stream("Int64", new byte[7]))) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int read = super.read(b, off, len);
                if (read < 0) {
                    throw failure;
                }
                return read;
            }
        };
        BufferedRowBinaryDecoder in = new BufferedRowBinaryDecoder(stream);
        RowBinaryObjectReader objects = new RowBinaryObjectReader(new QuerySettings().setUseTimeZone("UTC"));

        Assert.assertSame(Assert.expectThrows(IOException.class,
                () -> objects.readValue(in, in.getSchema().getColumnByName("v"))), failure);
        Assert.assertSame(Assert.expectThrows(IOException.class, in::isAtEnd), failure);
    }

    @DataProvider(name = "valuesThatCannotBeRead")
    public static Object[][] valuesThatCannotBeRead() throws IOException {
        // Dynamic values of a custom type: a type that the client does not know, and a length of the type name that
        // is too large for an int
        ByteArrayOutputStream unknownType = new ByteArrayOutputStream();
        unknownType.write(ClickHouseDataType.CUSTOM_TYPE_BIN_TAG);
        BinaryStreamUtils.writeString(unknownType, "NoSuchType");
        byte[] nameLengthTooLarge = {ClickHouseDataType.CUSTOM_TYPE_BIN_TAG, (byte) 0x80, (byte) 0x80, (byte) 0x80,
                (byte) 0x80, 0x08};
        return new Object[][] {
                {unknownType.toByteArray(), IllegalArgumentException.class},
                {nameLengthTooLarge, IOException.class},
        };
    }

    @Test(dataProvider = "valuesThatCannotBeRead")
    public void testValueThatCannotBeReadFails(byte[] value, Class<?> cause) throws IOException {
        BufferedRowBinaryDecoder in = new BufferedRowBinaryDecoder(
                new ByteArrayInputStream(stream("Dynamic", value)));
        RowBinaryObjectReader objects = new RowBinaryObjectReader(new QuerySettings().setUseTimeZone("UTC"));

        ClientException failure = Assert.expectThrows(ClientException.class,
                () -> objects.readValue(in, in.getSchema().getColumnByName("v")));
        Assert.assertEquals(failure.getCause().getClass(), cause);
    }

    @Test
    public void testSettingsWithNoTimeZoneFail() {
        Assert.expectThrows(ClientException.class, () -> new RowBinaryObjectReader(new QuerySettings()));
    }

    // A stream with the header of the column v of the given type, and the bytes of rows.
    private static byte[] stream(String type, byte[] rows) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(out, 1);
        BinaryStreamUtils.writeString(out, "v");
        BinaryStreamUtils.writeString(out, type);
        out.write(rows);
        return out.toByteArray();
    }

    private boolean isVersionMatch(String versionExpression) {
        List<GenericRecord> serverVersion = client.queryAll("SELECT version()");
        return ClickHouseVersion.of(serverVersion.get(0).getString(1)).check(versionExpression);
    }

    // The values of arrays and of the holders of the readers have no equals method: compares their items.
    private static Object comparable(Object value) {
        if (value instanceof BinaryStreamReader.ArrayValue) {
            return comparable(((BinaryStreamReader.ArrayValue) value).getArray());
        } else if (value instanceof StringValue) {
            return ((StringValue) value).asString();
        } else if (value instanceof Map) {
            Map<Object, Object> items = new HashMap<>();
            ((Map<?, ?>) value).forEach((key, item) -> items.put(key, comparable(item)));
            return items;
        } else if (value != null && value.getClass().isArray()) {
            List<Object> items = new ArrayList<>();
            for (int i = 0; i < Array.getLength(value); i++) {
                items.add(comparable(Array.get(value, i)));
            }
            return items;
        }
        return value;
    }
}
