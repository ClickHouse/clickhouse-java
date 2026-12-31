package com.clickhouse.client.datatypes.readers;

import com.clickhouse.client.BaseIntegrationTest;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.command.CommandSettings;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.datatypes.readers.KnownIssue.Deviation;
import com.clickhouse.client.datatypes.readers.ReaderExpectations.Expected;
import com.clickhouse.client.testdata.DataTypeGenerator;
import com.clickhouse.client.testdata.GenerateTestDataSet;
import com.clickhouse.client.testdata.TestDataSet;
import com.clickhouse.client.testdata.VariantValue;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterTest;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static com.clickhouse.client.ClusterTestUtils.waitForTableOnAllReplicas;

/**
 * Shared integration test harness that populates a table for each storable type in
 * {@link GenerateTestDataSet#getStorableTypes()}, reads it via a concrete reader or record implementation,
 * and checks every accessor against {@link ReaderExpectations} while tracking {@link KnownIssue} entries.
 * The table of a type is created once in the test database and read by every subclass in the run.
 */
public abstract class AbstractAccessorDataSetTest extends BaseIntegrationTest {

    protected static final String VALUE_COLUMN = "value";
    protected static final int VALUE_INDEX = 2;
    protected static final int TIMEOUT_SECONDS = 60;
    private static final Pattern TIME_TYPE = Pattern.compile("(^|[(, ])Time(64)?\\b");
    private static final Logger LOGGER = LoggerFactory.getLogger(AbstractAccessorDataSetTest.class);

    /** Types whose table is ready to read, with the seed of its rows; guarded by the class lock */
    private static final Map<String, Long> SHARED_TABLES = new HashMap<>();
    /** Tables to drop at the end, including the ones whose creation failed; guarded by the class lock */
    private static final Set<String> TABLES_TO_DROP = new HashSet<>();

    private final Set<String> testedTypes = ConcurrentHashMap.newKeySet();
    /** types that the server version does not have, for example QBit: they count as read for the known issue check */
    private final Set<String> unsupportedQBitTypes = ConcurrentHashMap.newKeySet();
    private final Set<KnownIssue> matchedIssues = ConcurrentHashMap.newKeySet();

    private Client client;
    private ClickHouseVersion serverVersion;

    protected Client getClient() {
        return client;
    }

    protected abstract String getSubjectName();

    protected abstract List<KnownIssue> getKnownIssues();

    protected boolean issueApplies(KnownIssue issue) {
        return true;
    }

    /**
     * @param type    column type, or the alternative type for a value of a {@code Variant} column
     * @param variant whether the deviation happened in a {@code Variant} column
     */
    protected boolean issueMatches(KnownIssue issue, String type, boolean variant, DeviationSummary deviation) {
        return issue.matches(null, type, variant, deviation.accessor, deviation.deviation, deviation.nullValue,
                deviation.thrown);
    }

    protected abstract Map<String, DeviationSummary> readAndVerify(TestDataSet dataSet, String table,
            Map<String, String> settings) throws Exception;

    @BeforeClass(groups = {"integration"})
    public void setUp() {
        client = newClient();
        serverVersion = ClickHouseVersion.of(client.queryAll("SELECT version()").get(0).getString(1));
    }

    private Client newClient() {
        ClickHouseNode node = getServer(ClickHouseProtocol.HTTP);
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, node.getHost(), node.getPort(), isCloud())
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .build();
    }

    @AfterClass(groups = {"integration"})
    public void tearDown() {
        if (client != null) {
            client.close();
        }
    }

    @AfterTest(groups = {"integration"}, alwaysRun = true)
    public void dropSharedTables() {
        synchronized (AbstractAccessorDataSetTest.class) {
            if (TABLES_TO_DROP.isEmpty()) {
                return;
            }
            try {
                // On ClickHouse Cloud, the cleanup workflow drops the whole test database
                if (!isCloud()) {
                    try (Client dropClient = newClient()) {
                        for (String table : TABLES_TO_DROP) {
                            dropTable(dropClient, table);
                        }
                    }
                }
            } catch (Exception e) {
                LOGGER.warn("Failed to drop the data set tables {}", TABLES_TO_DROP, e);
            } finally {
                SHARED_TABLES.clear();
                TABLES_TO_DROP.clear();
            }
        }
    }

    @DataProvider
    public Object[][] dataSetTypes() {
        List<String> storableTypes = GenerateTestDataSet.getStorableTypes();
        Object[][] types = new Object[storableTypes.size()][];
        for (int i = 0; i < types.length; i++) {
            types[i] = new Object[] {storableTypes.get(i)};
        }
        return types;
    }

    @Test(groups = {"integration"}, dataProvider = "dataSetTypes")
    public void testReadDataSet(String type) throws Exception {
        if (TIME_TYPE.matcher(type).find() && serverVersion.check("(,25.5]")) {
            throw new SkipException("Time and Time64 types require ClickHouse 25.6+");
        }
        String qbitVersion = GenerateTestDataSet.getMinServerVersion(type);
        if (qbitVersion != null && serverVersion.isOlderThan(qbitVersion)) {
            unsupportedQBitTypes.add(type);
            throw new SkipException(type + " requires ClickHouse " + qbitVersion + "+");
        }
        DataTypeGenerator generator = GenerateTestDataSet.parseType(type);
        TestDataSet dataSet = TestDataSet.of(generator);
        Map<String, String> settings = dataSet.getRequiredSettings();
        String table = sharedTable(client, type, generator, dataSet, settings);

        Map<String, DeviationSummary> deviations = readAndVerify(dataSet, table, settings);
        testedTypes.add(type);
        List<String> failures = new ArrayList<>();
        for (DeviationSummary deviation : deviations.values()) {
            KnownIssue issue = findKnownIssue(type, deviation);
            if (issue == null) {
                failures.add(deviation.toString());
            } else {
                matchedIssues.add(issue);
            }
        }
        if (!failures.isEmpty()) {
            Assert.fail(getSubjectName() + " deviates for " + type + ":\n  " + String.join("\n  ", failures));
        }
    }

    /**
     * Returns the table of the data set of {@code type}. The first call for a type creates and fills the table.
     * The table is registered for later calls only when this succeeds, so that a failure repeats in every subclass.
     */
    private static synchronized String sharedTable(Client client, String type, DataTypeGenerator generator,
            TestDataSet dataSet, Map<String, String> settings) throws Exception {
        String table = "reader_" + GenerateTestDataSet.datasetName(type);
        Long seed = SHARED_TABLES.get(type);
        if (seed != null) {
            if (seed.longValue() != dataSet.getSeed()) {
                throw new IllegalStateException("Table " + table + " has the rows of seed " + seed + ", not of seed "
                        + dataSet.getSeed());
            }
            return table;
        }
        TABLES_TO_DROP.add(table);
        dropTable(client, table);
        client.execute(dataSet.getCreateTableSql(table, null, isCluster()), commandSettings(settings))
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS).close();
        waitForTableOnAllReplicas(client, table);
        if (generator.getType().startsWith("Variant(")) {
            Assert.assertEquals(
                    client.getTableSchema(table).getColumnByName(VALUE_COLUMN).getNestedColumns().size(),
                    ClickHouseColumn.of(VALUE_COLUMN, generator.getType()).getNestedColumns().size(),
                    "The server merged alternatives of " + type + " that are the same type");
        }
        client.execute(dataSet.getInsertSql(table), commandSettings(settings))
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS).close();
        SHARED_TABLES.put(type, dataSet.getSeed());
        return table;
    }

    @Test(groups = {"integration"}, dependsOnMethods = "testReadDataSet", alwaysRun = true)
    public void testKnownIssuesAreCurrent() {
        Set<String> readTypes = new HashSet<>(testedTypes);
        readTypes.addAll(unsupportedQBitTypes);
        if (!readTypes.containsAll(GenerateTestDataSet.getStorableTypes())) {
            throw new SkipException("Not all data sets were read, cannot tell whether known issues still happen");
        }
        List<String> fixed = new ArrayList<>();
        for (KnownIssue issue : getKnownIssues()) {
            if (issueApplies(issue) && !matchedIssues.contains(issue) && !onlyForUnsupportedQBitTypes(issue)) {
                fixed.add(issue.toString());
            }
        }
        Assert.assertTrue(fixed.isEmpty(), "Known issues do not happen anymore, remove them:\n  "
                + String.join("\n  ", fixed));
    }

    /**
     * @return {@code true} for an issue that only types the server version does not have can match
     */
    private boolean onlyForUnsupportedQBitTypes(KnownIssue issue) {
        return unsupportedQBitTypes.stream().anyMatch(issue::appliesToColumnType)
                && testedTypes.stream().noneMatch(issue::appliesToColumnType);
    }

    protected static void verifyRecordAccessors(GenericRecord record, ReaderExpectations expectations, Object[] row,
            Map<String, DeviationSummary> deviations) {
        Object value = row[1];
        for (ReaderAccessor accessor : ReaderAccessor.values()) {
            Expected expected = expectations.expected(accessor, value);
            verify(accessor, expected, row, "index", () -> accessor.get(record, VALUE_INDEX), deviations);
            verify(accessor, expected, row, "name", () -> accessor.get(record, VALUE_COLUMN), deviations);
        }
    }

    protected static void verify(ReaderAccessor accessor, Expected expected, Object[] row, String by,
            Callable<Object> call, Map<String, DeviationSummary> deviations) {
        Object actual;
        try {
            actual = call.call();
        } catch (Exception e) {
            if (!expected.isException()) {
                record(deviations, accessor, Deviation.UNEXPECTED_EXCEPTION, row, by, expected, e);
            } else if (!expected.getException().isInstance(e)) {
                record(deviations, accessor, Deviation.WRONG_EXCEPTION, row, by, expected, e);
            }
            return;
        }
        if (expected.isException()) {
            record(deviations, accessor, Deviation.MISSING_EXCEPTION, row, by, expected, actual);
        } else if (!expected.matches(actual)) {
            record(deviations, accessor, Deviation.WRONG_VALUE, row, by, expected, actual);
        }
    }

    /**
     * Records a deviation; deviations are counted per accessor, kind, {@code NULL} value, exception class and the
     * alternative of a {@code Variant} value.
     */
    protected static void record(Map<String, DeviationSummary> deviations, ReaderAccessor accessor,
            Deviation deviation, Object[] row, String by, Expected expected, Object actual) {
        boolean nullValue = row[1] == null;
        String alternative = row[1] instanceof VariantValue
                ? ((VariantValue) row[1]).getAlternative().getType() : null;
        Class<? extends Throwable> thrown = actual instanceof Throwable ? ((Throwable) actual).getClass() : null;
        String actualText = thrown != null ? actual.toString() : ReaderValues.describe(actual);
        deviations.computeIfAbsent(accessor + " " + deviation + (nullValue ? " on NULL" : "") + " " + thrown
                        + (alternative == null ? "" : " in " + alternative),
                k -> new DeviationSummary(accessor, deviation, nullValue, thrown, alternative, (Integer) row[0],
                        "by " + by + " expected " + expected + " but got " + actualText)).count++;
    }

    protected static DeviationSummary readFailure(int rowCount, Exception e) {
        DeviationSummary failure = new DeviationSummary(null, Deviation.READ_FAILURE, false, null, null, rowCount,
                "reading failed with " + e);
        failure.count = 1;
        return failure;
    }

    private KnownIssue findKnownIssue(String type, DeviationSummary deviation) {
        boolean variant = type.startsWith("Variant(") || type.startsWith("AmbiguousVariant(");
        String issueType = deviation.alternative != null ? deviation.alternative : type;
        for (KnownIssue issue : getKnownIssues()) {
            if (issueMatches(issue, issueType, variant, deviation)) {
                return issue;
            }
        }
        return null;
    }

    private static void dropTable(Client client, String table) throws Exception {
        client.execute("DROP TABLE IF EXISTS " + table + " SYNC")
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS).close();
    }

    private static CommandSettings commandSettings(Map<String, String> settings) {
        CommandSettings commandSettings = new CommandSettings();
        settings.forEach(commandSettings::serverSetting);
        return commandSettings;
    }

    protected static final class DeviationSummary {
        final ReaderAccessor accessor;
        final Deviation deviation;
        final boolean nullValue;
        final Class<? extends Throwable> thrown;
        /** alternative type of the {@code Variant} values, {@code null} for other columns and {@code NULL} */
        final String alternative;
        final int firstRow;
        final String example;
        int count;

        DeviationSummary(ReaderAccessor accessor, Deviation deviation, boolean nullValue,
                Class<? extends Throwable> thrown, String alternative, int firstRow, String example) {
            this.accessor = accessor;
            this.deviation = deviation;
            this.nullValue = nullValue;
            this.thrown = thrown;
            this.alternative = alternative;
            this.firstRow = firstRow;
            this.example = example;
        }

        @Override
        public String toString() {
            return (accessor == null ? "" : accessor + " ") + deviation + (nullValue ? " on NULL" : "")
                    + (alternative == null ? "" : " for " + alternative) + " in " + count
                    + " call(s), first at row " + firstRow + ": " + example;
        }
    }
}
