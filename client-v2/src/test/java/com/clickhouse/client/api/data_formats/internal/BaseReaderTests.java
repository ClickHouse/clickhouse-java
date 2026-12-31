package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseVersion;
import com.clickhouse.data.ClickHouseDataType;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.clickhouse.client.ClusterTestUtils.waitForTableOnAllReplicas;

@Test(groups = {"integration"})
public class BaseReaderTests extends BaseIntegrationTest {

    private Client client;

    @BeforeMethod(groups = {"integration"})
    public void setUp() {
        client = newClient().build();
    }

    @AfterMethod(groups = {"integration"})
    public void tearDown() {
        if (client != null) {
            client.close();
        }
    }

    @Test(groups = {"integration"})
    public void testReadingLocalDateFromDynamic() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_local_date_from_dynamic";
        final LocalDate expectedDate = LocalDate.of(2025, 7, 15);

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Dynamic"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '" + expectedDate + "'::Date)").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            LocalDate actualDate = reader.getLocalDate("field");
            Assert.assertEquals(actualDate, expectedDate);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        LocalDate actualDate = records.get(0).getLocalDate("field");
        Assert.assertEquals(actualDate, expectedDate);
    }

    @Test(groups = {"integration"})
    public void testReadingLocalDateTimeFromDynamic() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_local_datetime_from_dynamic";
        final LocalDateTime expectedDateTime = LocalDateTime.of(2025, 7, 15, 14, 30, 45);

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Dynamic"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '" + expectedDateTime + "'::DateTime64(3))").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            LocalDateTime actualDateTime = reader.getLocalDateTime("field");
            Assert.assertEquals(actualDateTime, expectedDateTime);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        LocalDateTime actualDateTime = records.get(0).getLocalDateTime("field");
        Assert.assertEquals(actualDateTime, expectedDateTime);
    }

    @Test(groups = {"integration"})
    public void testReadingLocalTimeFromDynamic() throws Exception {
        if (isVersionMatch("(,25.5]")) {
            return;
        }

        final String table = "test_reading_local_time_from_dynamic";
        final LocalTime expectedTime = LocalTime.of(14, 30, 45, 123000000);

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Dynamic"),
                (CommandSettings) new CommandSettings()
                        .serverSetting("allow_experimental_dynamic_type", "1")
                        .serverSetting("allow_experimental_time_time64_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '14:30:45.123'::Time64(3))",
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_time_time64_type", "1")).get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            LocalTime actualTime = reader.getLocalTime("field");
            Assert.assertEquals(actualTime, expectedTime);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        LocalTime actualTime = records.get(0).getLocalTime("field");
        Assert.assertEquals(actualTime, expectedTime);
    }

    @Test(groups = {"integration"})
    public void testReadingZonedDateTimeFromDynamic() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_zoned_datetime_from_dynamic";
        final ZoneId zoneId = ZoneId.of("Europe/Berlin");
        final ZonedDateTime expectedZonedDateTime = ZonedDateTime.of(2025, 7, 15, 14, 30, 45, 0, zoneId);

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Dynamic"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '2025-07-15 14:30:45'::DateTime64(3, 'Europe/Berlin'))").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            ZonedDateTime actualZonedDateTime = reader.getZonedDateTime("field");
            Assert.assertEquals(actualZonedDateTime, expectedZonedDateTime);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        ZonedDateTime actualZonedDateTime = records.get(0).getZonedDateTime("field");
        Assert.assertEquals(actualZonedDateTime, expectedZonedDateTime);
    }

    @Test(groups = {"integration"})
    public void testReadingInstantFromDynamic() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_instant_from_dynamic";
        final Instant expectedInstant = Instant.parse("2025-07-15T12:30:45.123Z");

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Dynamic"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '2025-07-15 12:30:45.123'::DateTime64(3, 'UTC'))").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            Instant actualInstant = reader.getInstant("field");
            Assert.assertEquals(actualInstant, expectedInstant);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        Instant actualInstant = records.get(0).getInstant("field");
        Assert.assertEquals(actualInstant, expectedInstant);
    }

    @Test(groups = {"integration"})
    public void testReadingOffsetDateTimeFromDynamic() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_offset_datetime_from_dynamic";
        final OffsetDateTime expectedOffsetDateTime = OffsetDateTime.of(2025, 7, 15, 14, 30, 45, 0, ZoneOffset.ofHours(2));

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Dynamic"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_dynamic_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '2025-07-15 14:30:45'::DateTime64(3, 'Europe/Berlin'))").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            OffsetDateTime actualOffsetDateTime = reader.getOffsetDateTime("field");
            Assert.assertEquals(actualOffsetDateTime, expectedOffsetDateTime);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        OffsetDateTime actualOffsetDateTime = records.get(0).getOffsetDateTime("field");
        Assert.assertEquals(actualOffsetDateTime, expectedOffsetDateTime);
    }   
    
    
    @Test(groups = {"integration"})
    public void testReadingLocalDateFromVariant() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_local_date_from_variant";
        final LocalDate expectedDate = LocalDate.of(2025, 7, 15);

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Variant(Date, String)"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '" + expectedDate + "'::Date)").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            LocalDate actualDate = reader.getLocalDate("field");
            Assert.assertEquals(actualDate, expectedDate);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        LocalDate actualDate = records.get(0).getLocalDate("field");
        Assert.assertEquals(actualDate, expectedDate);
    }

    @Test(groups = {"integration"})
    public void testReadingLocalDateTimeFromVariant() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_local_datetime_from_variant";
        final LocalDateTime expectedDateTime = LocalDateTime.of(2025, 7, 15, 14, 30, 45);

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Variant(DateTime64(3), String)"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '" + expectedDateTime + "'::DateTime64(3))").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            LocalDateTime actualDateTime = reader.getLocalDateTime("field");
            Assert.assertEquals(actualDateTime, expectedDateTime);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        LocalDateTime actualDateTime = records.get(0).getLocalDateTime("field");
        Assert.assertEquals(actualDateTime, expectedDateTime);
    }

    @Test(groups = {"integration"})
    public void testReadingLocalTimeFromVariant() throws Exception {
        if (isVersionMatch("(,25.5]")) {
            return;
        }

        final String table = "test_reading_local_time_from_variant";
        final LocalTime expectedTime = LocalTime.of(14, 30, 45, 123000000);

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Variant(Time64(3), String)"),
                (CommandSettings) new CommandSettings()
                        .serverSetting("allow_experimental_variant_type", "1")
                        .serverSetting("allow_experimental_time_time64_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '14:30:45.123'::Time64(3))", (CommandSettings) new CommandSettings()
                .serverSetting("allow_experimental_time_time64_type", "1")).get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            LocalTime actualTime = reader.getLocalTime("field");
            Assert.assertEquals(actualTime, expectedTime);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        LocalTime actualTime = records.get(0).getLocalTime("field");
        Assert.assertEquals(actualTime, expectedTime);
    }

    @Test(groups = {"integration"})
    public void testReadingZonedDateTimeFromVariant() throws Exception {
        if (isVersionMatch("(,25.3]")) {
            return;
        }

        final String table = "test_reading_zoned_datetime_from_variant";
        final ZoneId zoneId = ZoneId.of("Europe/Berlin");
        final ZonedDateTime expectedZonedDateTime = ZonedDateTime.of(2025, 7, 15, 14, 30, 45, 0, zoneId);

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Variant(DateTime64(3, 'Europe/Berlin'), String)"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1")
                        .serverSetting("allow_experimental_time_time64_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '2025-07-15 14:30:45'::DateTime64(3, 'Europe/Berlin'))").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            ZonedDateTime actualZonedDateTime = reader.getZonedDateTime("field");
            Assert.assertEquals(actualZonedDateTime, expectedZonedDateTime);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        ZonedDateTime actualZonedDateTime = records.get(0).getZonedDateTime("field");
        Assert.assertEquals(actualZonedDateTime, expectedZonedDateTime);
    }

    @Test(groups = {"integration"})
    public void testReadingInstantFromVariant() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_instant_from_variant";
        final Instant expectedInstant = Instant.parse("2025-07-15T12:30:45.123Z");

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Variant(DateTime64(3, 'UTC'), String)"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '2025-07-15 12:30:45.123'::DateTime64(3, 'UTC'))").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            Instant actualInstant = reader.getInstant("field");
            Assert.assertEquals(actualInstant, expectedInstant);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        Instant actualInstant = records.get(0).getInstant("field");
        Assert.assertEquals(actualInstant, expectedInstant);
    }

    @Test(groups = {"integration"})
    public void testReadingOffsetDateTimeFromVariant() throws Exception {
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_reading_offset_datetime_from_variant";
        final OffsetDateTime expectedOffsetDateTime = OffsetDateTime.of(2025, 7, 15, 14, 30, 45, 0, ZoneOffset.ofHours(2));

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table, "id Int32", "field Variant(DateTime64(3, 'Europe/Berlin'), String)"),
                (CommandSettings) new CommandSettings().serverSetting("allow_experimental_variant_type", "1")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, '2025-07-15 14:30:45'::DateTime64(3, 'Europe/Berlin'))").get();

        // Test with RowBinaryWithNamesAndTypesFormatReader via query()
        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            reader.next();

            OffsetDateTime actualOffsetDateTime = reader.getOffsetDateTime("field");
            Assert.assertEquals(actualOffsetDateTime, expectedOffsetDateTime);
        }

        // Test with GenericRecord via queryAll()
        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        OffsetDateTime actualOffsetDateTime = records.get(0).getOffsetDateTime("field");
        Assert.assertEquals(actualOffsetDateTime, expectedOffsetDateTime);
    }

    @Test(groups = {"integration"})
    public void testGetObjectArrayWithNullableElements() throws Exception {
        final String table = "test_get_object_array_with_nullable_elements";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table,
                "id Int32",
                "arr_nullable Array(Nullable(Int32))",
                "arr2d_nullable Array(Array(Nullable(Int32)))")).get();
        waitForTableOnAllReplicas(client, table);

        client.execute("INSERT INTO " + table + " VALUES (1, [1, NULL, 2], [[1, NULL], [NULL, 3]])").get();

        try (QueryResponse response = client.query("SELECT * FROM " + table).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());

            Object[] arrNullable = reader.getObjectArray("arr_nullable");
            Assert.assertNotNull(arrNullable);
            Assert.assertEquals(arrNullable.length, 3);
            Assert.assertEquals(arrNullable[0], 1);
            Assert.assertNull(arrNullable[1]);
            Assert.assertEquals(arrNullable[2], 2);

            Object[] arr2dNullable = reader.getObjectArray("arr2d_nullable");
            Assert.assertNotNull(arr2dNullable);
            Assert.assertEquals(arr2dNullable.length, 2);
            Assert.assertTrue(arr2dNullable[0] instanceof Object[]);
            Assert.assertTrue(arr2dNullable[1] instanceof Object[]);

            Object[] inner0 = (Object[]) arr2dNullable[0];
            Assert.assertEquals(inner0.length, 2);
            Assert.assertEquals(inner0[0], 1);
            Assert.assertNull(inner0[1]);

            Object[] inner1 = (Object[]) arr2dNullable[1];
            Assert.assertEquals(inner1.length, 2);
            Assert.assertNull(inner1[0]);
            Assert.assertEquals(inner1[1], 3);
        }

        List<GenericRecord> records = client.queryAll("SELECT * FROM " + table);
        Assert.assertEquals(records.size(), 1);
        GenericRecord record = records.get(0);

        Object[] arrNullableRecord = record.getObjectArray("arr_nullable");
        Assert.assertNotNull(arrNullableRecord);
        Assert.assertEquals(arrNullableRecord.length, 3);
        Assert.assertEquals(arrNullableRecord[0], 1);
        Assert.assertNull(arrNullableRecord[1]);
        Assert.assertEquals(arrNullableRecord[2], 2);

        Object[] arr2dNullableRecord = record.getObjectArray("arr2d_nullable");
        Assert.assertNotNull(arr2dNullableRecord);
        Assert.assertEquals(arr2dNullableRecord.length, 2);

        Object[] innerRecord0 = (Object[]) arr2dNullableRecord[0];
        Assert.assertEquals(innerRecord0.length, 2);
        Assert.assertEquals(innerRecord0[0], 1);
        Assert.assertNull(innerRecord0[1]);

        Object[] innerRecord1 = (Object[]) arr2dNullableRecord[1];
        Assert.assertEquals(innerRecord1.length, 2);
        Assert.assertNull(innerRecord1[0]);
        Assert.assertEquals(innerRecord1[1], 3);
    }

    @Test(groups = {"integration"})
    public void testGetObjectArrayWhenValueIsList() throws Exception {
        final String table = "test_get_object_array_when_value_is_list";
        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute(tableDefinition(table,
                "id Int32",
                "arr Array(Int32)",
                "arr2d Array(Array(Int32))")).get();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES (1, [10, 20, 30], [[1, 2], [3]])").get();

        try (Client listClient = newClient()
                .typeHintMapping(Collections.singletonMap(ClickHouseDataType.Array, Object.class))
                .build()) {
            try (QueryResponse response = listClient.query("SELECT * FROM " + table).get()) {
                ClickHouseBinaryFormatReader reader = listClient.newBinaryFormatReader(response);
                Assert.assertNotNull(reader.next());

                Object[] arr = reader.getObjectArray("arr");
                Assert.assertNotNull(arr);
                Assert.assertEquals(arr.length, 3);
                Assert.assertEquals(arr[0], 10);
                Assert.assertEquals(arr[1], 20);
                Assert.assertEquals(arr[2], 30);

                Object[] arr2d = reader.getObjectArray("arr2d");
                Assert.assertNotNull(arr2d);
                Assert.assertEquals(arr2d.length, 2);
                Assert.assertTrue(arr2d[0] instanceof List<?>);
                Assert.assertTrue(arr2d[1] instanceof List<?>);
                Assert.assertEquals((List<?>) arr2d[0], Arrays.asList(1, 2));
                Assert.assertEquals((List<?>) arr2d[1], Collections.singletonList(3));
            }

            List<GenericRecord> records = listClient.queryAll("SELECT * FROM " + table);
            Assert.assertEquals(records.size(), 1);

            Object[] arrRecord = records.get(0).getObjectArray("arr");
            Assert.assertNotNull(arrRecord);
            Assert.assertEquals(arrRecord.length, 3);
            Assert.assertEquals(arrRecord[0], 10);
            Assert.assertEquals(arrRecord[1], 20);
            Assert.assertEquals(arrRecord[2], 30);

            Object[] arr2dRecord = records.get(0).getObjectArray("arr2d");
            Assert.assertNotNull(arr2dRecord);
            Assert.assertEquals(arr2dRecord.length, 2);
            Assert.assertTrue(arr2dRecord[0] instanceof List<?>);
            Assert.assertTrue(arr2dRecord[1] instanceof List<?>);
            Assert.assertEquals((List<?>) arr2dRecord[0], Arrays.asList(1, 2));
            Assert.assertEquals((List<?>) arr2dRecord[1], Collections.singletonList(3));
        }
    }


    public static String tableDefinition(String table, String... columns) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE " + table + " ( ");
        Arrays.stream(columns).forEach(s -> {
            sb.append(s).append(", ");
        });
        sb.setLength(sb.length() - 2);
        sb.append(") ORDER BY ()");
        return sb.toString();
    }


    private boolean isVersionMatch(String versionExpression) {
        List<GenericRecord> serverVersion = client.queryAll("SELECT version()");
        return ClickHouseVersion.of(serverVersion.get(0).getString(1)).check(versionExpression);
    }

    private Client.Builder newClient() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        Client.Builder builder = new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isCloud())
                .setUsername(ClickHouseServerForTest.getUsername())
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase());
        readYourWritesSettings().forEach(builder::serverSetting);
        return builder;
    }

    @Test(groups = {"integration"})
    public void testReadingStringValue() throws Exception {
        final String table = "test_reading_stringvalue";

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute("CREATE TABLE " + table + " (id Int32, s String, fs FixedString(5), e FixedString(1)) ORDER BY id").get();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES (1, 'hello', 'world', 'a'), (2, 'ClickHouse', 'Rocks', 'b')").get();

        Client customClient = newClient()
                .binaryStringSupport(true)
                .build();

        try {
            try (QueryResponse response = customClient.query("SELECT * FROM " + table + " ORDER BY id").get()) {
                ClickHouseBinaryFormatReader reader = customClient.newBinaryFormatReader(response);

                // Test reading multiple strings in a row and check that their content differs
                Assert.assertNotNull(reader.next());
                Assert.assertEquals(reader.getInteger("id"), 1);
                StringValue s1 = (StringValue) reader.readValue("s");
                StringValue fs1 = (StringValue) reader.readValue("fs");
                StringValue e1 = (StringValue) reader.readValue("e");

                Assert.assertEquals(s1.asString(), "hello");
                Assert.assertEquals(fs1.asString(), "world");
                Assert.assertEquals(e1.asString(), "a");

                // Test getting read value multiple times
                Assert.assertSame(s1, reader.readValue("s"), "Consecutive reads for the same row should return the same instance or equal value");
                Assert.assertEquals(reader.getString("s"), "hello");
                // Test reading byte[] from String columns
                Assert.assertEquals(reader.getByteArray("s"), "hello".getBytes());
                Assert.assertEquals(reader.getByteArray("fs"), "world".getBytes());
                Assert.assertEquals(reader.getByteArray("e"), "a".getBytes());

                Assert.assertNotNull(reader.next());
                Assert.assertEquals(reader.getInteger("id"), 2);
                StringValue s2 = (StringValue) reader.readValue("s");
                StringValue fs2 = (StringValue) reader.readValue("fs");
                StringValue e2 = (StringValue) reader.readValue("e");

                Assert.assertEquals(s2.asString(), "ClickHouse");
                Assert.assertEquals(fs2.asString(), "Rocks");
                Assert.assertEquals(e2.asString(), "b");

                Assert.assertNotEquals(s1.asString(), s2.asString());
                Assert.assertNotEquals(fs1.asString(), fs2.asString());
            }

            // test queryAll with string value
            List<GenericRecord> records = customClient.queryAll("SELECT * FROM " + table + " ORDER BY id");
            Assert.assertEquals(records.size(), 2);

            Assert.assertEquals(records.get(0).getInteger("id"), 1);
            Assert.assertEquals(records.get(0).getString("s"), "hello");
            Assert.assertEquals(records.get(0).getString("fs"), "world");
            Assert.assertEquals(records.get(0).getByteArray("s"), "hello".getBytes());
            Assert.assertEquals(records.get(0).getByteArray("fs"), "world".getBytes());
            Assert.assertEquals(records.get(0).getByteArray("e"), "a".getBytes());

            Assert.assertEquals(records.get(1).getInteger("id"), 2);
            Assert.assertEquals(records.get(1).getString("s"), "ClickHouse");
            Assert.assertEquals(records.get(1).getString("fs"), "Rocks");
            Assert.assertEquals(records.get(1).getByteArray("s"), "ClickHouse".getBytes());
            Assert.assertEquals(records.get(1).getByteArray("fs"), "Rocks".getBytes());
            Assert.assertEquals(records.get(1).getByteArray("e"), "b".getBytes());
        } finally {
            customClient.close();
        }
    }

    /**
     * Regression test for https://github.com/ClickHouse/clickhouse-java/issues/1397: a String value that holds
     * arbitrary binary content (here a SHA-512 hash, which is almost never valid UTF-8) must be read back byte
     * for byte instead of being mangled by lossy UTF-8 decoding.
     */
    @Test(groups = {"integration"})
    public void testReadingBinaryStringFromHash() throws Exception {
        final String message = "abc";
        final byte[] expectedHash = java.security.MessageDigest.getInstance("SHA-512")
                .digest(message.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        Assert.assertEquals(expectedHash.length, 64);

        Client customClient = newClient()
                .binaryStringSupport(true)
                .build();

        final String query = "SELECT SHA512('" + message + "') AS hash";
        try {
            try (QueryResponse response = customClient.query(query).get()) {
                ClickHouseBinaryFormatReader reader = customClient.newBinaryFormatReader(response);
                Assert.assertNotNull(reader.next());

                StringValue hash = (StringValue) reader.readValue("hash");
                Assert.assertEquals(hash.size(), expectedHash.length);
                Assert.assertEquals(hash.toByteArray(), expectedHash,
                        "Binary hash bytes must be preserved exactly");
                // getByteArray must agree with the raw StringValue bytes
                Assert.assertEquals(reader.getByteArray("hash"), expectedHash);
            }

            List<GenericRecord> records = customClient.queryAll(query);
            Assert.assertEquals(records.size(), 1);
            Assert.assertEquals(records.get(0).getByteArray("hash"), expectedHash,
                    "Binary hash read via queryAll must match the locally computed digest");
        } finally {
            customClient.close();
        }
    }

    /**
     * String values nested inside a JSON column must be read as plain {@link String} even when
     * {@code binary_string_support} is enabled, consistent with all other container types. Only top-level
     * String/FixedString columns are promoted to {@link StringValue}.
     */
    @Test(groups = {"integration"})
    public void testJsonStringPathsStayStringWithBinaryStringSupport() throws Exception {
        if (isCloud()) {
            return; // TODO: add support on cloud
        }
        if (isVersionMatch("(,24.8]")) {
            return;
        }

        final String table = "test_json_binary_string_support";
        CommandSettings commandSettings = new CommandSettings();
        commandSettings.serverSetting("allow_experimental_json_type", "1");
        client.execute("DROP TABLE IF EXISTS " + table, commandSettings).get();
        client.execute("CREATE TABLE " + table + " (id Int32, json JSON) ORDER BY id", commandSettings).get();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES (1, '{\"name\" : \"hello\"}')", commandSettings).get();

        Client customClient = newClient()
                .binaryStringSupport(true)
                .build();

        try (QueryResponse response = customClient.query("SELECT json FROM " + table + " ORDER BY id").get()) {
            ClickHouseBinaryFormatReader reader = customClient.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());

            Map<String, Object> json = reader.readValue("json");
            Object name = json.get("name");
            Assert.assertTrue(name instanceof String,
                    "String values nested in JSON must stay plain String, but got " +
                            (name == null ? "null" : name.getClass().getName()));
            Assert.assertEquals(name, "hello");
        } finally {
            customClient.close();
        }
    }

    /**
     * Binary string support is resolved per operation from the merged client and query settings, so two reads of the
     * same table issued from the same client must honor each operation's {@code binary_string_support} override
     * independently. The client default is left disabled here; one query opts in while the other relies on the
     * default.
     */
    @Test(groups = {"integration"})
    public void testBinaryStringSupportIsPerOperation() throws Exception {
        final String table = "test_binary_string_support_per_operation";

        client.execute("DROP TABLE IF EXISTS " + table).get();
        client.execute("CREATE TABLE " + table + " (id Int32, s String) ORDER BY id").get();
        waitForTableOnAllReplicas(client, table);
        client.execute("INSERT INTO " + table + " VALUES (1, 'hello')").get();

        // The shared client keeps binary string support disabled (the default).
        final String query = "SELECT s FROM " + table + " ORDER BY id";

        // First operation: opt-in via per-operation QuerySettings -> reads a StringValue.
        QuerySettings enabled = new QuerySettings()
                .setOption(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), true);
        try (QueryResponse response = client.query(query, enabled).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());
            Object value = reader.readValue("s");
            Assert.assertTrue(value instanceof StringValue,
                    "With binary_string_support enabled for the operation, top-level String must be a StringValue, but got " +
                            (value == null ? "null" : value.getClass().getName()));
            Assert.assertEquals(((StringValue) value).asString(), "hello");
        }

        // Second operation on the same table/client without the override -> reads a plain String.
        QuerySettings disabled = new QuerySettings()
                .setOption(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), false);
        try (QueryResponse response = client.query(query, disabled).get()) {
            ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response);
            Assert.assertNotNull(reader.next());
            Object value = reader.readValue("s");
            Assert.assertTrue(value instanceof String,
                    "With binary_string_support disabled for the operation, top-level String must stay a plain String, but got " +
                            (value == null ? "null" : value.getClass().getName()));
            Assert.assertEquals(value, "hello");
        }
    }
}