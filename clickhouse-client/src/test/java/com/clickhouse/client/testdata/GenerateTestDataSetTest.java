package com.clickhouse.client.testdata;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class GenerateTestDataSetTest {

    @DataProvider
    public Object[][] types() {
        return new Object[][] {
                {"Int8", "Int8"},
                {" UInt256 ", "UInt256"},
                {"Decimal(18)", "Decimal(18, 0)"},
                {"Decimal(18,4)", "Decimal(18, 4)"},
                {"Decimal64(3)", "Decimal64(3)"},
                {"BinaryString", "String"},
                {"FixedString(8)", "FixedString(8)"},
                {"Time64(6)", "Time64(6)"},
                {"DateTime", "DateTime('UTC')"},
                {"DateTime('Europe/Berlin')", "DateTime('Europe/Berlin')"},
                {"DateTime64(3)", "DateTime64(3, 'UTC')"},
                {"DateTime64(9, 'Asia/Kolkata')", "DateTime64(9, 'Asia/Kolkata')"},
                {"Enum('a' = 1, 'b' = -2)", "Enum('a' = 1, 'b' = -2)"},
                {"Enum8('a' = 1, 'b,\\'c' = -2)", "Enum8('a' = 1, 'b,\\'c' = -2)"},
                {"Enum8Single", "Enum8('only' = 42)"},
                {"Nullable(Nothing)", "Nullable(Nothing)"},
                {"IntervalDay", "IntervalDay"},
                {"Array(Nullable(String))", "Array(Nullable(String))"},
                {"Tuple(Int32, Map(String, Array(UInt8)))", "Tuple(Int32, Map(String, Array(UInt8)))"},
                {"Tuple(a Int32, b DateTime64(3, 'UTC'))", "Tuple(`a` Int32, `b` DateTime64(3, 'UTC'))"},
                {"Tuple(`a b` Int32, `c\\`` String)", "Tuple(`a b` Int32, `c\\`` String)"},
                {"Nested(id UInt32, name LowCardinality(String))", "Nested(`id` UInt32, `name` LowCardinality(String))"},
                {"MultiPolygon", "MultiPolygon"},
                {"Variant(Int8, Array(String), Tuple(a Int32, b String))",
                        "Variant(Int8, Array(String), Tuple(`a` Int32, `b` String))"},
                {"AmbiguousVariant(Int32, Int64)", "Variant(Int32, Int64)"},
                {"QBit(BFloat16,8)", "QBit(BFloat16, 8)"},
                {"QBit(Int8, 16, 8)", "QBit(Int8, 16, 8)"},
                {"Array(Nullable(QBit(Float64, 3)))", "Array(Nullable(QBit(Float64, 3)))"},
        };
    }

    @Test(dataProvider = "types")
    public void testParseType(String expression, String expectedType) {
        Assert.assertEquals(GenerateTestDataSet.parseType(expression).getType(), expectedType);
    }

    @DataProvider
    public Object[][] invalidTypes() {
        return new Object[][] {{"Foo"}, {"Int8(1)"}, {"Array()"}, {"Array(Int8"}, {"Map(String)"},
                {"Decimal(x)"}, {"DateTime(UTC)"}, {"Tuple(a Int8, Int8)"}, {"Enum8('a')"}, {"IntervalCentury"},
                {"Variant()"}, {"Variant(Nullable(Int8))"}, {"Map(String, Variant(Int8, String))"},
                {"QBit(Int16, 3)"}, {"QBit(Float32)"}, {"QBit(Float32, 0)"}, {"QBit(Float32, 16, 8, 1)"},
                {"QBit(Float32, 4, 2)"}, {"QBit(Int8, 8, 0)"}, {"QBit(Float64, 24, 16)"}, {"QBit(Float32, 8, 16)"}};
    }

    @Test(dataProvider = "invalidTypes", expectedExceptions = IllegalArgumentException.class)
    public void testParseInvalidType(String expression) {
        GenerateTestDataSet.parseType(expression);
    }

    @DataProvider
    public Object[][] datasetNames() {
        return new Object[][] {
                {"Array(Nullable(String))", "array_nullable_string"},
                {"DateTime64(3, 'UTC')", "date_time64_3_utc"},
                {"AmbiguousVariant(Int8, UInt8)", "ambiguous_variant_int8_uint8"},
                {"Variant(Int8, Int16, Int32, Int64, Int128, Int256, UInt8, UInt16, UInt32, UInt64, UInt128, UInt256, "
                        + "Float32, Float64)",
                        "variant_int8_int16_int32_int64_int128_int256_uint8_uint16_uint32_uint64_uint128_uint256_flo_"
                                + "5b834cbf"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "datasetNames")
    public void testDatasetName(String type, String expected) {
        Assert.assertEquals(GenerateTestDataSet.datasetName(type), expected);
        Assert.assertTrue(expected.length() <= 100, expected);
    }

    @DataProvider
    public Object[][] qbitMinServerVersions() {
        return new Object[][] {
                {"Array(Int32)", null},
                {"QBit(Float32, 8)", "25.10"},
                {"Nullable(QBit(BFloat16, 16))", "25.10"},
                {"QBit(Int8, 5)", "26.7"},
                {"Array(QBit(Float32, 16, 8))", "26.7"},
                {"Tuple(QBit(Float32, 3), QBit(Int8, 3))", "26.7"},
                {"QBit(Int8,5)", "26.7"},
                {"Map(String, QBit(BFloat16, 8, 8))", "26.7"},
                {"Tuple(`QBit(Int8, 5)` String)", null},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "qbitMinServerVersions")
    public void testGetQBitMinServerVersion(String type, String expected) {
        Assert.assertEquals(GenerateTestDataSet.getQBitMinServerVersion(type), expected);
    }

    @DataProvider
    public Object[][] minServerVersions() {
        return new Object[][] {
                {"Int256", null},
                {"Decimal(76, 38)", null},
                {"QBit(Int8, 5)", "26.7"},
                {"Int512", "26.12"},
                {"UInt512", "26.12"},
                {"Decimal512(76)", "26.12"},
                {"Decimal(77, 2)", "26.12"},
                {"Array(Nullable(UInt512))", "26.12"},
                {"Tuple(QBit(Int8, 5), Int512)", "26.12"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "minServerVersions")
    public void testGetMinServerVersion(String type, String expected) {
        Assert.assertEquals(GenerateTestDataSet.getMinServerVersion(type), expected);
    }

    @Test
    public void testWriteSql() {
        TestDataSet dataSet = TestDataSet.builder()
                .column("n", GenerateTestDataSet.parseType("Nested(x Int8)"))
                .build();
        StringWriter sql = new StringWriter();
        GenerateTestDataSet.write(dataSet, "sql", "t", new PrintWriter(sql));
        String[] lines = sql.toString().split("\n", 4);
        Assert.assertTrue(lines[0].startsWith("-- TestDataSet(n Nested(`x` Int8))"), lines[0]);
        Assert.assertEquals(lines[1], "SET flatten_nested = 0;");
        Assert.assertEquals(lines[2], dataSet.getCreateTableSql("t") + ";");
        Assert.assertTrue(lines[3].startsWith("INSERT INTO t (id, `n`) VALUES (0, []),"), lines[3]);
    }

    @Test
    public void testWriteTsv() {
        TestDataSet dataSet = TestDataSet.of(GenerateTestDataSet.parseType("Nullable(String)"));
        StringWriter tsv = new StringWriter();
        GenerateTestDataSet.write(dataSet, "tsv", "t", new PrintWriter(tsv));
        Assert.assertEquals(tsv.toString(), dataSet.getTsv());
        Assert.assertTrue(tsv.toString().startsWith("0\t\\N\n1\t\n2\ta\n"), tsv.toString());
    }

    @Test(groups = {"unit"})
    public void testReadDataSetIndex() {
        List<GenerateTestDataSet.DataSetEntry> entries = GenerateTestDataSet.readDataSetIndex();
        List<String> storableTypes = GenerateTestDataSet.getStorableTypes();
        List<String> valuesOnlyTypes = GenerateTestDataSet.getValuesOnlyTypes();

        Assert.assertFalse(entries.isEmpty());
        Assert.assertEquals(entries.size(), storableTypes.size() + valuesOnlyTypes.size());

        Set<String> names = new HashSet<>();
        for (GenerateTestDataSet.DataSetEntry entry : entries) {
            Assert.assertTrue(names.add(entry.getName()), "Duplicate dataset name: " + entry.getName());
            Assert.assertEquals(entry.getName(), GenerateTestDataSet.datasetName(entry.getType()));
            DataTypeGenerator generator = GenerateTestDataSet.parseType(entry.getType());
            Assert.assertEquals(generator.getType(), entry.getClickHouseType());
            Assert.assertEquals(generator.isStorable(), entry.isStorable());
            Assert.assertNotNull(GenerateTestDataSet.class.getResource("/datasets/" + entry.getName() + ".tsv"),
                    "Missing TSV dataset: " + entry.getName());
            if (!entry.isStorable()) {
                Assert.assertNotNull(GenerateTestDataSet.class.getResource("/datasets/" + entry.getName() + ".txt"),
                        "Missing values dataset: " + entry.getName());
            }
        }

        Assert.assertTrue(entries.contains(new GenerateTestDataSet.DataSetEntry(
                "binary_string", "BinaryString", "String", GenerateTestDataSet.KIND_STORABLE)));
        Assert.assertTrue(entries.contains(new GenerateTestDataSet.DataSetEntry(
                "enum8_single", "Enum8Single", "Enum8('only' = 42)", GenerateTestDataSet.KIND_STORABLE)));
        Assert.assertTrue(entries.contains(new GenerateTestDataSet.DataSetEntry(
                "nothing", "Nothing", "Nullable(Nothing)", GenerateTestDataSet.KIND_VALUES_ONLY)));
    }

    @Test(groups = {"unit"})
    public void testReadDataSetIndexFromPath() throws IOException {
        Path tempFile = Files.createTempFile("dataset-index", ".tsv");
        try {
            String content = "name\ttype\tclickhouse_type\tkind\n"
                    + "int8\tInt8\tInt8\tstorable\n"
                    + "interval_day\tIntervalDay\tIntervalDay\tvalues-only\n";
            Files.write(tempFile, content.getBytes(StandardCharsets.UTF_8));
            List<GenerateTestDataSet.DataSetEntry> entries = GenerateTestDataSet.readDataSetIndex(tempFile);
            Assert.assertEquals(entries.size(), 2);
            Assert.assertEquals(entries.get(0), new GenerateTestDataSet.DataSetEntry(
                    "int8", "Int8", "Int8", GenerateTestDataSet.KIND_STORABLE));
            Assert.assertTrue(entries.get(0).isStorable());
            Assert.assertEquals(entries.get(1), new GenerateTestDataSet.DataSetEntry(
                    "interval_day", "IntervalDay", "IntervalDay", GenerateTestDataSet.KIND_VALUES_ONLY));
            Assert.assertFalse(entries.get(1).isStorable());
        } finally {
            Files.deleteIfExists(tempFile);
        }
    }

    @DataProvider
    public Object[][] invalidIndexes() {
        return new Object[][] {
                {""},
                {"wrong\theader\tclickhouse_type\tkind\n"},
                {"name\ttype\tclickhouse_type\tkind\nint8\tInt8\tInt8\n"},
                {"name\ttype\tclickhouse_type\tkind\nint8\t\tInt8\tstorable\n"},
                {"name\ttype\tclickhouse_type\tkind\nint8\tInt8\tInt8\tunknown\n"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "invalidIndexes", expectedExceptions = IllegalArgumentException.class)
    public void testReadInvalidDataSetIndex(String content) throws IOException {
        GenerateTestDataSet.readDataSetIndex(new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)));
    }
}
