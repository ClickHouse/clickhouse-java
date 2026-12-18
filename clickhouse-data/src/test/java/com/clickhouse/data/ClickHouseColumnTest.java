package com.clickhouse.data;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.TimeZone;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import com.clickhouse.data.value.ClickHouseArrayValue;
import com.clickhouse.data.value.ClickHouseGeoMultiPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoPointValue;
import com.clickhouse.data.value.ClickHouseGeoPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoRingValue;
import com.clickhouse.data.value.ClickHouseLongValue;
import com.clickhouse.data.value.UnsignedLong;
import com.clickhouse.data.value.array.ClickHouseLongArrayValue;

public class ClickHouseColumnTest {
    /**
     * Holds independent metadata expectations. Tests assert each field directly rather
     * than compare columns with ClickHouseColumn.equals(), which could hide a parser
     * regression if equality omits or miscompares a field.
     */
    private static final class ExpectedColumn {
        private final ClickHouseDataType type;
        private final int estLength;
        private final boolean fixed;
        private final int precision;
        private int scale;
        private String name;
        private String originalTypeName;
        private String timeZone;
        private int arrayLevel;
        private List<String> parameters;
        private boolean nullable;
        private boolean lowCardinality;
        private boolean jsonPathsPresent;
        private ClickHouseDataType family;
        private ClickHouseDataType valueType;
        private ExpectedColumn[] nested;
        private String[] enumNames;
        private int[] enumValues;
        private String function;

        private ExpectedColumn(ClickHouseDataType type, int estLength, boolean fixed, int precision) {
            this.type = type;
            this.estLength = estLength;
            this.fixed = fixed;
            this.precision = precision;
            this.scale = 0;
            this.name = "";
            this.originalTypeName = type.name();
            this.timeZone = null;
            this.arrayLevel = 0;
            this.parameters = Collections.emptyList();
            this.nullable = false;
            this.lowCardinality = false;
            this.jsonPathsPresent = false;
            this.family = type;
            this.valueType = type;
            this.nested = new ExpectedColumn[0];
            this.enumNames = new String[0];
            this.enumValues = new int[0];
            this.function = null;
        }

        private ExpectedColumn scale(int value) { scale = value; return this; }
        private ExpectedColumn name(String value) { name = value; return this; }
        private ExpectedColumn originalTypeName(String value) { originalTypeName = value; return this; }
        private ExpectedColumn timeZone(String value) { timeZone = value; return this; }
        private ExpectedColumn arrayLevel(int value) { arrayLevel = value; return this; }
        private ExpectedColumn parameters(String... values) {
            parameters = Arrays.asList(values);
            return this;
        }
        private ExpectedColumn nullable() { nullable = true; return this; }
        private ExpectedColumn lowCardinality() { lowCardinality = true; return this; }
        private ExpectedColumn jsonPaths() { jsonPathsPresent = true; return this; }
        private ExpectedColumn family(ClickHouseDataType value) { family = value; return this; }
        private ExpectedColumn valueType(ClickHouseDataType value) { valueType = value; return this; }
        private ExpectedColumn nested(ExpectedColumn... values) { nested = values; return this; }
        private ExpectedColumn enums(String[] names, int[] values) { enumNames = names; enumValues = values; return this; }
        private ExpectedColumn function(String value) { function = value; return this; }
    }

    private static ExpectedColumn fixed(ClickHouseDataType type, int estLength, int precision) {
        return new ExpectedColumn(type, estLength, true, precision);
    }

    private static ExpectedColumn variable(ClickHouseDataType type, int estLength, int precision) {
        return new ExpectedColumn(type, estLength, false, precision);
    }

    private static void assertDefinition(String definition, ExpectedColumn expected) {
        if (expected == null) {
            Assert.assertThrows(IllegalArgumentException.class, () -> ClickHouseColumn.of("v", definition));
            return;
        }
        ClickHouseColumn actual = ClickHouseColumn.of("v", definition);
        assertColumn(actual, expected, "v", definition, definition);
    }

    private static void assertColumn(ClickHouseColumn actual, ExpectedColumn expected, String name,
            String originalTypeName, String definition) {
        Assert.assertEquals(actual.getDataType(), expected.type, definition);
        Assert.assertEquals(actual.getValueDataType(), expected.valueType, definition);
        Assert.assertEquals(actual.getColumnName(), name, definition);
        Assert.assertEquals(actual.getOriginalTypeName(), originalTypeName, definition);
        Assert.assertEquals(actual.getEstimatedLength(), expected.estLength, definition);
        Assert.assertEquals(actual.isFixedLength(), expected.fixed, definition);
        Assert.assertEquals(actual.getColumnCount(), 1, definition);
        Assert.assertEquals(actual.getColumnIndex(), 0, definition);
        Assert.assertFalse(actual.isFirstColumn(), definition);
        Assert.assertTrue(actual.isLastColumn(), definition);
        Assert.assertEquals(actual.getColumnIndexAndName(), "1 (`" + name + "`)", definition);
        Assert.assertFalse(actual.hasDefault(), definition);
        Assert.assertNull(actual.getDefaultValue(), definition);
        Assert.assertNull(actual.getDefaultExpression(), definition);
        Assert.assertEquals(actual.getPrecision(), expected.precision, definition);
        Assert.assertEquals(actual.getScale(), expected.scale, definition);
        Assert.assertEquals(actual.isNullable(), expected.nullable, definition);
        Assert.assertEquals(actual.isLowCardinality(), expected.lowCardinality, definition);
        Assert.assertFalse(actual.isLowCardinalityDisabled(), definition);
        Assert.assertEquals(actual.isArray(), expected.type == ClickHouseDataType.Array, definition);
        Assert.assertEquals(actual.isMap(), expected.type == ClickHouseDataType.Map, definition);
        Assert.assertEquals(actual.isTuple(), expected.type == ClickHouseDataType.Tuple, definition);
        Assert.assertEquals(actual.isNested(), expected.type == ClickHouseDataType.Nested, definition);
        Assert.assertEquals(actual.hasTimeZone(), expected.timeZone != null, definition);
        if (expected.timeZone != null) {
            Assert.assertEquals(actual.getTimeZone().getID(), expected.timeZone, definition);
        } else {
            Assert.assertNull(actual.getTimeZone(), definition);
        }
        Assert.assertEquals(actual.getArrayNestedLevel(), expected.arrayLevel, definition);
        Assert.assertEquals(actual.getParameters(), expected.parameters, definition);
        Assert.assertEquals(actual.getEnumConstants().getNames(), expected.enumNames, definition);
        Assert.assertEquals(actual.getEnumConstants().getValues(), expected.enumValues, definition);
        Assert.assertEquals(actual.getFunction(), expected.function, definition);
        Assert.assertEquals(actual.getAggregateFunction(),
                expected.function == null ? null : ClickHouseAggregateFunction.of(expected.function), definition);
        Assert.assertEquals(actual.getNestedColumns().size(), expected.nested.length, definition);
        Assert.assertEquals(actual.hasNestedColumn(), expected.nested.length > 0, definition);
        if (expected.type == ClickHouseDataType.Map) {
            Assert.assertSame(actual.getKeyInfo(), actual.getNestedColumns().get(0), definition);
            Assert.assertSame(actual.getValueInfo(), actual.getNestedColumns().get(1), definition);
        } else {
            Assert.assertNull(actual.getKeyInfo(), definition);
            Assert.assertNull(actual.getValueInfo(), definition);
        }
        if (expected.arrayLevel > 0) {
            Assert.assertNotNull(actual.getArrayBaseColumn(), definition);
            ExpectedColumn base = expected;
            while (base.type == ClickHouseDataType.Array) {
                base = base.nested[0];
            }
            if (base.type == ClickHouseDataType.QBit) {
                base = base.nested[0];
            }
            Assert.assertEquals(actual.getArrayBaseColumn().getDataType(), base.type, definition);
            Assert.assertEquals(actual.getArrayBaseColumn().isNullable(), base.nullable, definition);
        } else {
            Assert.assertNull(actual.getArrayBaseColumn(), definition);
        }
        if (expected.jsonPathsPresent) {
            Assert.assertNotNull(actual.getJsonPredefinedPaths(), definition);
            Assert.assertEquals(actual.getJsonPredefinedPaths().size(), expected.nested.length, definition);
        } else {
            Assert.assertNull(actual.getJsonPredefinedPaths(), definition);
        }
        for (int i = 0; i < expected.nested.length; i++) {
            ExpectedColumn child = expected.nested[i];
            assertColumn(actual.getNestedColumns().get(i), child, child.name, child.originalTypeName, definition);
            if (expected.type == ClickHouseDataType.JSON) {
                Assert.assertSame(actual.getJsonPredefinedPaths().get(child.name),
                        actual.getNestedColumns().get(i), definition);
            }
        }
    }

    @DataProvider(name = "scalarDefinitions")
    private static Object[][] scalarDefinitions() {
        return new Object[][] {
                { "Bool", fixed(ClickHouseDataType.Bool, 1, 1) },
                { "Date", fixed(ClickHouseDataType.Date, 2, 10) },
                { "Date32", fixed(ClickHouseDataType.Date32, 4, 10) },
                { "Int8", fixed(ClickHouseDataType.Int8, 1, 3) },
                { "UInt8", fixed(ClickHouseDataType.UInt8, 1, 3) },
                { "Int16", fixed(ClickHouseDataType.Int16, 2, 5) },
                { "UInt16", fixed(ClickHouseDataType.UInt16, 2, 5) },
                { "Int32", fixed(ClickHouseDataType.Int32, 4, 10) },
                { "UInt32", fixed(ClickHouseDataType.UInt32, 4, 10) },
                { "Int64", fixed(ClickHouseDataType.Int64, 8, 19) },
                { "UInt64", fixed(ClickHouseDataType.UInt64, 8, 20) },
                { "Int128", fixed(ClickHouseDataType.Int128, 16, 39) },
                { "UInt128", fixed(ClickHouseDataType.UInt128, 16, 39) },
                { "Int256", fixed(ClickHouseDataType.Int256, 32, 77) },
                { "UInt256", fixed(ClickHouseDataType.UInt256, 32, 78) },
                { "BFloat16", fixed(ClickHouseDataType.BFloat16, 2, 3) },
                { "Float32", fixed(ClickHouseDataType.Float32, 4, 12) },
                { "Float64", fixed(ClickHouseDataType.Float64, 8, 22) },
                { "IPv4", fixed(ClickHouseDataType.IPv4, 4, 10) },
                { "IPv6", fixed(ClickHouseDataType.IPv6, 16, 39) },
                { "UUID", fixed(ClickHouseDataType.UUID, 16, 69) },
                { "String", variable(ClickHouseDataType.String, 1, 0) },
                { "Nothing", variable(ClickHouseDataType.Nothing, 0, 0) },
                { "IntervalYear", fixed(ClickHouseDataType.IntervalYear, 8, 19) },
                { "IntervalQuarter", fixed(ClickHouseDataType.IntervalQuarter, 8, 19) },
                { "IntervalMonth", fixed(ClickHouseDataType.IntervalMonth, 8, 19) },
                { "IntervalWeek", fixed(ClickHouseDataType.IntervalWeek, 8, 19) },
                { "IntervalDay", fixed(ClickHouseDataType.IntervalDay, 8, 19) },
                { "IntervalHour", fixed(ClickHouseDataType.IntervalHour, 8, 19) },
                { "IntervalMinute", fixed(ClickHouseDataType.IntervalMinute, 8, 19) },
                { "IntervalSecond", fixed(ClickHouseDataType.IntervalSecond, 8, 19) },
                { "IntervalMicrosecond", fixed(ClickHouseDataType.IntervalMicrosecond, 8, 19) },
                { "IntervalMillisecond", fixed(ClickHouseDataType.IntervalMillisecond, 8, 19) },
                { "IntervalNanosecond", fixed(ClickHouseDataType.IntervalNanosecond, 8, 19) },
                { "Int8(1)", fixed(ClickHouseDataType.Int8, 1, 3).parameters("1") },
                { "UInt64(1)", fixed(ClickHouseDataType.UInt64, 8, 20).parameters("1") },
                { "Int8z", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "scalarDefinitions")
    public void testScalarDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "aliasDefinitions")
    private static Object[][] aliasDefinitions() {
        return new Object[][] {
                { "SIGNED", fixed(ClickHouseDataType.Int64, 8, 19) },
                { "signed", fixed(ClickHouseDataType.Int64, 8, 19) },
                { "UNSIGNED", fixed(ClickHouseDataType.UInt64, 8, 20) },
                { "unsigned", fixed(ClickHouseDataType.UInt64, 8, 20) },
                { "BIGINT SIGNED", fixed(ClickHouseDataType.Int64, 8, 19) },
                { "BIGINT UNSIGNED", fixed(ClickHouseDataType.UInt64, 8, 20) },
                { "TINYINT SIGNED", fixed(ClickHouseDataType.Int8, 1, 3) },
                { "TINYINT UNSIGNED", fixed(ClickHouseDataType.UInt8, 1, 3) },
                { "GEOMETRY", geometry() },
                { "SIGNEDD", null },
                { "BIGINT UNSIGN", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "aliasDefinitions")
    public void testAliasDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "decimalDefinitions")
    private static Object[][] decimalDefinitions() {
        List<Object[]> definitions = new ArrayList<>();
        Collections.addAll(definitions, new Object[][] {
                { "Decimal(9)", variable(ClickHouseDataType.Decimal, 4, 9).parameters("9") },
                { "Decimal", variable(ClickHouseDataType.Decimal, 8, 10) },
                { "Decimal(0, 0)", null }, { "Decimal(77, 2)", null },
                { "Decimal(9, 10)", null }, { "Decimal(9, -1)", null },
                { "Decimal32(10)", null }, { "Decimal64(19)", null },
                { "Decimal128(39)", null }, { "Decimal256(77)", null },
                { "Decimal(9, 2, 3)", null }, { "Decimal32(2, 3)", null },
                { "Decimal(abc)", null }, { "Decimal(-1, 0)", null },
                { "Decimal(76, 77)", null }, { "Decimal(1, 2)", null },
                { "Decimal32(-1)", null }, { "Decimal64(-1)", null },
                { "Decimal128(-1)", null }, { "Decimal256(-1)", null }
        });

        for (int precision = 1; precision <= 76; precision++) {
            int estLength = precision <= 9 ? 4 : precision <= 18 ? 8 : precision <= 38 ? 16 : 32;
            for (int scale = 0; scale <= precision; scale++) {
                String p = Integer.toString(precision);
                String s = Integer.toString(scale);
                definitions.add(new Object[] { "Decimal(" + p + ", " + s + ")",
                        variable(ClickHouseDataType.Decimal, estLength, precision).scale(scale).parameters(p, s) });
            }
        }

        Object[][] sizedDecimals = {
                { ClickHouseDataType.Decimal32, 9, 4 },
                { ClickHouseDataType.Decimal64, 18, 8 },
                { ClickHouseDataType.Decimal128, 38, 16 },
                { ClickHouseDataType.Decimal256, 76, 32 }
        };
        for (Object[] sized : sizedDecimals) {
            ClickHouseDataType type = (ClickHouseDataType) sized[0];
            int precision = (int) sized[1];
            int estLength = (int) sized[2];
            for (int scale = 0; scale <= precision; scale++) {
                String s = Integer.toString(scale);
                definitions.add(new Object[] { type.name() + "(" + s + ")",
                        fixed(type, estLength, precision).scale(scale).parameters(s) });
            }
        }
        return definitions.toArray(new Object[0][]);
    }

    @Test(groups = { "unit" }, dataProvider = "decimalDefinitions")
    public void testDecimalDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "fixedStringDefinitions")
    private static Object[][] fixedStringDefinitions() {
        return new Object[][] {
                { "FixedString(3)", fixed(ClickHouseDataType.FixedString, 3, 3).parameters("3") },
                { "FixedString(4)", fixed(ClickHouseDataType.FixedString, 4, 4).parameters("4") },
                { "FixedString(0)", null }, { "FixedString(-1)", null },
                { "FixedString(16777216)", null }, { "FixedString(3, 4)", null },
                { "FixedString('abc')", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "fixedStringDefinitions")
    public void testFixedStringDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "temporalDefinitions")
    private static Object[][] temporalDefinitions() {
        return new Object[][] {
                { "DateTime", variable(ClickHouseDataType.DateTime, 0, 29) },
                { "DateTime('UTC')", variable(ClickHouseDataType.DateTime, 4, 29)
                        .timeZone("UTC").parameters("'UTC'") },
                { "DateTime32('UTC')", fixed(ClickHouseDataType.DateTime32, 4, 19)
                        .timeZone("UTC").parameters("'UTC'") },
                { "DateTime64(3, 'UTC')", fixed(ClickHouseDataType.DateTime64, 8, 29)
                        .scale(3).timeZone("UTC").parameters("3", "'UTC'") },
                { "Time('UTC')", fixed(ClickHouseDataType.Time, 4, 9)
                        .timeZone("UTC").parameters("'UTC'") },
                { "Time64(3, 'UTC')", fixed(ClickHouseDataType.Time64, 8, 9)
                        .scale(3).timeZone("UTC").parameters("3", "'UTC'") },
                { "DateTime64", fixed(ClickHouseDataType.DateTime64, 8, 29).scale(3) },
                { "Time64", fixed(ClickHouseDataType.Time64, 8, 9).scale(3) },
                { "Time(1)", fixed(ClickHouseDataType.Time64, 8, 9).scale(1).parameters("1") },
                { "DateTime(3)", fixed(ClickHouseDataType.DateTime64, 8, 29).scale(3).parameters("3") },
                { "DateTime(3, 'UTC')", fixed(ClickHouseDataType.DateTime64, 8, 29)
                        .scale(3).timeZone("UTC").parameters("3", "'UTC'") },
                { "Time(0)", fixed(ClickHouseDataType.Time, 4, 9).parameters("0") },
                { "DateTime(0)", variable(ClickHouseDataType.DateTime, 0, 29).parameters("0") },
                { "DateTime('Europe/Ber\\Nlin')", variable(ClickHouseDataType.DateTime, 4, 29)
                        .timeZone("Europe/Berlin").parameters("'Europe/Ber\\Nlin'") },
                { "DateTime64(3, 'Europe\\/Berlin')", fixed(ClickHouseDataType.DateTime64, 8, 29)
                        .scale(3).timeZone("Europe/Berlin").parameters("3", "'Europe\\/Berlin'") },
                { "DateTime('Etc/GMT-3')", variable(ClickHouseDataType.DateTime, 4, 29)
                        .timeZone("Etc/GMT-3").parameters("'Etc/GMT-3'") },
                { "DateTime64(3, 'Etc/GMT+5')", fixed(ClickHouseDataType.DateTime64, 8, 29)
                        .scale(3).timeZone("Etc/GMT+5").parameters("3", "'Etc/GMT+5'") },
                { "DateTime('+03:00')", null },
                { "DateTime('UTC+03:00')", null },
                { "DateTime64(3, '+05:30')", null },
                { "DateTime64(3, 'GMT+03:00')", null },
                { "DateTime64(10)", null }, { "DateTime64(-1)", null },
                { "Time64(10)", null }, { "Time64(-1)", null },
                { "DateTime64(3, 'UTC', 5)", null }, { "DateTime64(3", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "temporalDefinitions")
    public void testTemporalDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "fixedOffsetZoneNames")
    private static Object[][] fixedOffsetZoneNames() {
        return new Object[][] {
                { "DateTime('Etc/GMT-3')", 3 * 60 * 60 * 1000 },
                { "DateTime64(3, 'Etc/GMT+5')", -5 * 60 * 60 * 1000 },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "fixedOffsetZoneNames")
    public void testFixedOffsetZoneNames(String definition, int expectedOffsetMillis) {
        ClickHouseColumn column = ClickHouseColumn.of("v", definition);
        Assert.assertTrue(column.hasTimeZone());
        Assert.assertEquals(column.getTimeZone().getRawOffset(), expectedOffsetMillis);
    }

    @DataProvider(name = "enumDefinitions")
    private static Object[][] enumDefinitions() {
        return new Object[][] {
                { "Enum('one' = 1)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .family(ClickHouseDataType.Enum).enums(new String[] { "one" }, new int[] { 1 })
                        .parameters("'one'=1") },
                { "Enum8('a' = 1, 'b' = 3)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 1, 3 })
                        .parameters("'a'=1", "'b'=3") },
                { "Enum16('a' = 1, 'b' = 3)", fixed(ClickHouseDataType.Enum16, 2, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 1, 3 })
                        .parameters("'a'=1", "'b'=3") },
                { "Enum8('a' = 1, 'b' == 3)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 1, 3 })
                        .parameters("'a'=1", "'b'==3") },
                { "Enum16('a' = 1, 'b'==3)", fixed(ClickHouseDataType.Enum16, 2, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 1, 3 })
                        .parameters("'a'=1", "'b'==3") },
                { "Enum8(x'61' = 5, 'b' = 6)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 5, 6 })
                        .parameters("x'61'=5", "'b'=6") },
                { "Enum8(b'01100001' = 5, 'b' = 6)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 5, 6 })
                        .parameters("b'01100001'=5", "'b'=6") },
                { "Enum8('a' = 0x5, 'b' = 6)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 5, 6 })
                        .parameters("'a'=0x5", "'b'=6") },
                { "Enum8('a' = 0b101, 'b' = 6)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 5, 6 })
                        .parameters("'a'=0b101", "'b'=6") },
                { "Enum8('a' = 1_0, 'b' = 6)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 10, 6 })
                        .parameters("'a'=1_0", "'b'=6") },
                { "Enum8('a', 'b')", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 1, 2 })
                        .parameters("'a'", "'b'") },
                { "Enum16('a' = 1000, 'b')", fixed(ClickHouseDataType.Enum16, 2, 0)
                        .enums(new String[] { "a", "b" }, new int[] { 1000, 1001 })
                        .parameters("'a'=1000", "'b'") },
                { "Enum('a' = 127, 'b')", fixed(ClickHouseDataType.Enum16, 2, 0)
                        .family(ClickHouseDataType.Enum).enums(new String[] { "a", "b" },
                                new int[] { 127, 128 }).parameters("'a'=127", "'b'") },
                { "Enum", null },
                { "Enum8('a' = 5, 'b', 'c' = 10, 'd')", null },
                { "Enum8(aa, 1)", null },
                { "Enum8('a' === 1)", null },
                { "Enum8X('a' = 1)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "enumDefinitions")
    public void testEnumDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    private static ExpectedColumn geometry() {
        return variable(ClickHouseDataType.Geometry, 0, 0).nested(
                variable(ClickHouseDataType.LineString, 0, 0).name("v.LineString"),
                variable(ClickHouseDataType.MultiLineString, 0, 0).name("v.MultiLineString"),
                variable(ClickHouseDataType.MultiPolygon, 0, 0).name("v.MultiPolygon"),
                fixed(ClickHouseDataType.Point, 33, 0).name("v.Point"),
                variable(ClickHouseDataType.Polygon, 0, 0).name("v.Polygon"),
                variable(ClickHouseDataType.Ring, 0, 0).name("v.Ring"),
                variable(ClickHouseDataType.MultiPoint, 0, 0).name("v.MultiPoint"));
    }

    @DataProvider(name = "geoScalarDefinitions")
    private static Object[][] geoScalarDefinitions() {
        return new Object[][] {
                { "Point", fixed(ClickHouseDataType.Point, 33, 0) },
                { "Ring", variable(ClickHouseDataType.Ring, 0, 0) },
                { "LineString", variable(ClickHouseDataType.LineString, 0, 0) },
                { "MultiPoint", variable(ClickHouseDataType.MultiPoint, 0, 0) },
                { "Polygon", variable(ClickHouseDataType.Polygon, 0, 0) },
                { "MultiLineString", variable(ClickHouseDataType.MultiLineString, 0, 0) },
                { "MultiPolygon", variable(ClickHouseDataType.MultiPolygon, 0, 0) },
                { "Point(Int8)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "geoScalarDefinitions")
    public void testGeoScalarDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "geometryDefinitions")
    private static Object[][] geometryDefinitions() {
        return new Object[][] {
                { "Geometry", geometry() },
                { "Geometry(Int8)", null },
                { "GeometryX(Point)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "geometryDefinitions")
    public void testGeometryDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "nullableDefinitions")
    private static Object[][] nullableDefinitions() {
        return new Object[][] {
                { "Nullable(Int32)", variable(ClickHouseDataType.Int32, 1, 10)
                        .nullable().family(ClickHouseDataType.Nullable) },
                { "Nullable(Int8,)", variable(ClickHouseDataType.Int8, 1, 3)
                        .nullable().family(ClickHouseDataType.Nullable) },
                { " Nullable(Int8)", variable(ClickHouseDataType.Int8, 1, 3)
                        .nullable().family(ClickHouseDataType.Nullable) },
                { "Nullable(Decimal(9))", variable(ClickHouseDataType.Decimal, 1, 9)
                        .nullable().parameters("9") },
                { "Nullable(Decimal(19, 2))", variable(ClickHouseDataType.Decimal, 1, 19)
                        .nullable().scale(2).parameters("19", "2") },
                { "Nullable(DateTime('UTC'))", variable(ClickHouseDataType.DateTime, 1, 29)
                        .nullable().timeZone("UTC").parameters("'UTC'") },
                { "Nullable(DateTime(3, 'UTC'))", variable(ClickHouseDataType.DateTime64, 1, 29)
                        .nullable().scale(3).timeZone("UTC").parameters("3", "'UTC'") },
                { "Nullable(DateTime64)", variable(ClickHouseDataType.DateTime64, 1, 29)
                        .nullable().scale(3) },
                { "Nullable(String", null },
                { "Nullable", null },
                { "NullableX(Int8)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "nullableDefinitions")
    public void testNullableDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "lowCardinalityDefinitions")
    private static Object[][] lowCardinalityDefinitions() {
        return new Object[][] {
                { "LowCardinality(String)", variable(ClickHouseDataType.String, 1, 0)
                        .lowCardinality().family(ClickHouseDataType.LowCardinality) },
                { "LowCardinality(Nullable(String))", variable(ClickHouseDataType.String, 1, 0)
                        .nullable().lowCardinality().family(ClickHouseDataType.LowCardinality) },
                { "LowCardinality( Nullable(String))", variable(ClickHouseDataType.String, 1, 0)
                        .nullable().lowCardinality().family(ClickHouseDataType.LowCardinality) },
                { "LowCardinality(String", null },
                { "LowCardinality", null },
                { "LowCardinalityX(Nullable(String))", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "lowCardinalityDefinitions")
    public void testLowCardinalityDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "dynamicDefinitions")
    private static Object[][] dynamicDefinitions() {
        return new Object[][] {
                { "Dynamic", variable(ClickHouseDataType.Dynamic, 0, 0) },
                { "Dynamic(max_types=3)", variable(ClickHouseDataType.Dynamic, 0, 0).parameters("max_types=3") },
                { "Dynamic(max_types=abc)", null },
                { "DynamicX(max_types=3)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "dynamicDefinitions")
    public void testDynamicDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "qbitDefinitions")
    private static Object[][] qbitDefinitions() {
        return new Object[][] {
                { "QBit(Float32, 8)", variable(ClickHouseDataType.QBit, 1, 8).arrayLevel(1)
                        .parameters("Float32", "8").nested(fixed(ClickHouseDataType.Float32, 4, 12)) },
                { "QBit(BFloat16, 4096, 1024)", variable(ClickHouseDataType.QBit, 1, 4096)
                        .arrayLevel(1).parameters("BFloat16", "4096", "1024")
                        .nested(fixed(ClickHouseDataType.BFloat16, 2, 3)) },
                { "QBit(Unknown, 8)", null },
                { "QBit", null },
                { "QBitX(Float32, 8)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "qbitDefinitions")
    public void testQBitDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "arrayDefinitions")
    private static Object[][] arrayDefinitions() {
        return new Object[][] {
                { "Array(Nullable(Int32))", variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                        .nested(variable(ClickHouseDataType.Int32, 1, 10).nullable()
                                .originalTypeName("Nullable(Int32)")) },
                { "Array( Nullable(Int8))", variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                        .nested(variable(ClickHouseDataType.Int8, 1, 3).nullable()
                                .originalTypeName(" Nullable(Int8)")) },
                { "Array( Array(Int8))", variable(ClickHouseDataType.Array, 1, 0).arrayLevel(2)
                        .nested(variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                                .originalTypeName(" Array(Int8)")
                                .nested(fixed(ClickHouseDataType.Int8, 1, 3))) },
                { "Array( Tuple(a Int8))", variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                        .nested(variable(ClickHouseDataType.Tuple, 1, 0).originalTypeName(" Tuple(a Int8)")
                                .nested(fixed(ClickHouseDataType.Int8, 1, 3).name("a"))) },
                { "Array(UNSIGNED)", variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                        .nested(fixed(ClickHouseDataType.UInt64, 8, 20).originalTypeName("UNSIGNED")) },
                { "Array(Time64)", variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                        .nested(fixed(ClickHouseDataType.Time64, 8, 9).scale(3)) },
                { "Array(JSON(`a`.`b` Int64))", variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                        .nested(variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                                .originalTypeName("JSON(`a`.`b` Int64)")
                                .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a.b"))) },
                { "Array(Int32 String)", null },
                { "Array(Int32), String", null },
                { "Array(Int8, UInt8)", null },
                { "Arrayx(Int32)", null },
                { "Array", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "arrayDefinitions")
    public void testArrayDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "mapDefinitions")
    private static Object[][] mapDefinitions() {
        return new Object[][] {
                { "Map(String, Array(UInt8))", variable(ClickHouseDataType.Map, 1, 0).nested(
                        variable(ClickHouseDataType.String, 1, 0),
                        variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                                .originalTypeName("Array(UInt8)")
                                .nested(fixed(ClickHouseDataType.UInt8, 1, 3))) },
                { "Map(LowCardinality(String,), Int8)", variable(ClickHouseDataType.Map, 1, 0).nested(
                        variable(ClickHouseDataType.String, 1, 0).lowCardinality()
                                .originalTypeName("LowCardinality(String,)"),
                        fixed(ClickHouseDataType.Int8, 1, 3)) },
                { "Map(String, Array( Nullable(Int8)))", variable(ClickHouseDataType.Map, 1, 0).nested(
                        variable(ClickHouseDataType.String, 1, 0),
                        variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                                .originalTypeName("Array( Nullable(Int8))")
                                .nested(variable(ClickHouseDataType.Int8, 1, 3).nullable()
                                        .originalTypeName(" Nullable(Int8)"))) },
                { "Map(String Int64, Int32)", null },
                { "Map(Int8)", null },
                { "Map(String, Int8, UInt16)", null },
                { "Map", null },
                { "MapX(String, Int8)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "mapDefinitions")
    public void testMapDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "tupleDefinitions")
    private static Object[][] tupleDefinitions() {
        return new Object[][] {
                { "Tuple(Int32, String)", variable(ClickHouseDataType.Tuple, 5, 0).nested(
                        fixed(ClickHouseDataType.Int32, 4, 10),
                        variable(ClickHouseDataType.String, 1, 0)) },
                { "Tuple(Tuple(Int8, String), Float64)", variable(ClickHouseDataType.Tuple, 10, 0).nested(
                        variable(ClickHouseDataType.Tuple, 2, 0).originalTypeName("Tuple(Int8, String)")
                                .nested(fixed(ClickHouseDataType.Int8, 1, 3),
                                        variable(ClickHouseDataType.String, 1, 0)),
                        fixed(ClickHouseDataType.Float64, 8, 22)) },
                { "Tuple(a Int8, b Tuple(x String, y UInt64))", variable(ClickHouseDataType.Tuple, 10, 0)
                        .nested(fixed(ClickHouseDataType.Int8, 1, 3).name("a"),
                                variable(ClickHouseDataType.Tuple, 9, 0).name("b")
                                        .originalTypeName("Tuple(x String, y UInt64)")
                                        .nested(variable(ClickHouseDataType.String, 1, 0).name("x"),
                                                fixed(ClickHouseDataType.UInt64, 8, 20).name("y"))) },
                { "Tuple(Map(String, Array(Int32)), Tuple(String, Nullable(Float64)))",
                        variable(ClickHouseDataType.Tuple, 3, 0).nested(
                                variable(ClickHouseDataType.Map, 1, 0)
                                        .originalTypeName("Map(String, Array(Int32))")
                                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                                variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                                                        .originalTypeName("Array(Int32)")
                                                        .nested(fixed(ClickHouseDataType.Int32, 4, 10))),
                                variable(ClickHouseDataType.Tuple, 2, 0)
                                        .originalTypeName("Tuple(String, Nullable(Float64))")
                                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                                variable(ClickHouseDataType.Float64, 1, 22).nullable()
                                                        .originalTypeName("Nullable(Float64)"))) },
                { "Tuple(Array(Tuple(Int8, String)), Map(String, Tuple(Bool, UInt32)))",
                        variable(ClickHouseDataType.Tuple, 2, 0).nested(
                                variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                                        .originalTypeName("Array(Tuple(Int8, String))")
                                        .nested(variable(ClickHouseDataType.Tuple, 2, 0)
                                                .originalTypeName("Tuple(Int8, String)")
                                                .nested(fixed(ClickHouseDataType.Int8, 1, 3),
                                                        variable(ClickHouseDataType.String, 1, 0))),
                                variable(ClickHouseDataType.Map, 1, 0)
                                        .originalTypeName("Map(String, Tuple(Bool, UInt32))")
                                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                                variable(ClickHouseDataType.Tuple, 5, 0)
                                                        .originalTypeName("Tuple(Bool, UInt32)")
                                                        .nested(fixed(ClickHouseDataType.Bool, 1, 1),
                                                                fixed(ClickHouseDataType.UInt32, 4, 10)))) },
                { "Tuple(Tuple(Tuple(Int8), UInt16), String)", variable(ClickHouseDataType.Tuple, 4, 0)
                        .nested(variable(ClickHouseDataType.Tuple, 3, 0)
                                .originalTypeName("Tuple(Tuple(Int8), UInt16)")
                                .nested(variable(ClickHouseDataType.Tuple, 1, 0)
                                        .originalTypeName("Tuple(Int8)")
                                        .nested(fixed(ClickHouseDataType.Int8, 1, 3)),
                                        fixed(ClickHouseDataType.UInt16, 2, 5)),
                                variable(ClickHouseDataType.String, 1, 0)) },
                { "Tuple(Variant(String, UInt64), Tuple(Int8, Bool))",
                        variable(ClickHouseDataType.Tuple, 11, 0).nested(
                                variable(ClickHouseDataType.Variant, 9, 0)
                                        .originalTypeName("Variant(String, UInt64)")
                                        .nested(variable(ClickHouseDataType.String, 1, 0).name("v.String"),
                                                fixed(ClickHouseDataType.UInt64, 8, 20).name("v.UInt64")),
                                variable(ClickHouseDataType.Tuple, 2, 0)
                                        .originalTypeName("Tuple(Int8, Bool)")
                                        .nested(fixed(ClickHouseDataType.Int8, 1, 3),
                                                fixed(ClickHouseDataType.Bool, 1, 1))) },
                { "Tuple(a Array(Nullable(Int8)), b Map(String, Tuple(Float32, String)))",
                        variable(ClickHouseDataType.Tuple, 2, 0).nested(
                                variable(ClickHouseDataType.Array, 1, 0).name("a").arrayLevel(1)
                                        .originalTypeName("Array(Nullable(Int8))")
                                        .nested(variable(ClickHouseDataType.Int8, 1, 3).nullable()
                                                .originalTypeName("Nullable(Int8)")),
                                variable(ClickHouseDataType.Map, 1, 0).name("b")
                                        .originalTypeName("Map(String, Tuple(Float32, String))")
                                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                                variable(ClickHouseDataType.Tuple, 5, 0)
                                                        .originalTypeName("Tuple(Float32, String)")
                                                        .nested(fixed(ClickHouseDataType.Float32, 4, 12),
                                                                variable(ClickHouseDataType.String, 1, 0)))) },
                { "Tuple(Int8,)", variable(ClickHouseDataType.Tuple, 1, 0)
                        .nested(fixed(ClickHouseDataType.Int8, 1, 3)) },
                { "Tuple(Nullable(Int8,), String)", variable(ClickHouseDataType.Tuple, 2, 0).nested(
                        variable(ClickHouseDataType.Int8, 1, 3).nullable()
                                .originalTypeName("Nullable(Int8,)"),
                        variable(ClickHouseDataType.String, 1, 0)) },
                { "Tuple(Arrays UInt8, b Array(UInt8))", variable(ClickHouseDataType.Tuple, 2, 0).nested(
                        fixed(ClickHouseDataType.UInt8, 1, 3).name("Arrays"),
                        variable(ClickHouseDataType.Array, 1, 0).name("b").arrayLevel(1)
                                .originalTypeName("Array(UInt8)")
                                .nested(fixed(ClickHouseDataType.UInt8, 1, 3))) },
                { "Tuple(`a\\zb` Int8)", variable(ClickHouseDataType.Tuple, 1, 0)
                        .nested(fixed(ClickHouseDataType.Int8, 1, 3).name("a\\zb")) },
                { "Tuple(a SIGNED)", variable(ClickHouseDataType.Tuple, 8, 0)
                        .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a")
                                .originalTypeName("SIGNED")) },
                { "Tuple(Int32), String)", null },
                { "Tuple(Int32", null },
                { "Tuple(,Int8)", null },
                { "Tuple(Int8,,)", null },
                { "Tuple", null },
                { "TupleX(Int8, String)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "tupleDefinitions")
    public void testTupleDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "nestedDefinitions")
    private static Object[][] nestedDefinitions() {
        return new Object[][] {
                { "Nested(a String, b Int32)", variable(ClickHouseDataType.Nested, 1, 0).nested(
                        variable(ClickHouseDataType.String, 1, 0).name("a"),
                        fixed(ClickHouseDataType.Int32, 4, 10).name("b")) },
                { "Nested(`a b` Int8, c String)", variable(ClickHouseDataType.Nested, 1, 0).nested(
                        fixed(ClickHouseDataType.Int8, 1, 3).name("a b"),
                        variable(ClickHouseDataType.String, 1, 0).name("c")) },
                { "Nested(`x Int8, y` Int8, c String)", variable(ClickHouseDataType.Nested, 1, 0).nested(
                        fixed(ClickHouseDataType.Int8, 1, 3).name("x Int8, y"),
                        variable(ClickHouseDataType.String, 1, 0).name("c")) },
                { "Nested()", null },
                { "Nested(a String", null },
                { "Nested", null },
                { "NestedX(a String, b Int32)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "nestedDefinitions")
    public void testNestedDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "variantDefinitions")
    private static Object[][] variantDefinitions() {
        return new Object[][] {
                { "Variant(String, UInt64)", variable(ClickHouseDataType.Variant, 9, 0).nested(
                        variable(ClickHouseDataType.String, 1, 0).name("v.String"),
                        fixed(ClickHouseDataType.UInt64, 8, 20).name("v.UInt64")) },
                { "Variant(Tuple(Int8, String), UInt16)", variable(ClickHouseDataType.Variant, 4, 0)
                        .nested(variable(ClickHouseDataType.Tuple, 2, 0).name("v.Tuple")
                                .originalTypeName("Tuple(Int8, String)")
                                .nested(fixed(ClickHouseDataType.Int8, 1, 3),
                                        variable(ClickHouseDataType.String, 1, 0)),
                                fixed(ClickHouseDataType.UInt16, 2, 5).name("v.UInt16")) },
                { "Variant(Tuple(Int8, String), Array(Int16), Map(String, UInt8))",
                        variable(ClickHouseDataType.Variant, 4, 0).nested(
                                variable(ClickHouseDataType.Array, 1, 0).name("v.Array").arrayLevel(1)
                                        .originalTypeName("Array(Int16)")
                                        .nested(fixed(ClickHouseDataType.Int16, 2, 5)),
                                variable(ClickHouseDataType.Map, 1, 0).name("v.Map")
                                        .originalTypeName("Map(String, UInt8)")
                                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                                fixed(ClickHouseDataType.UInt8, 1, 3)),
                                variable(ClickHouseDataType.Tuple, 2, 0).name("v.Tuple")
                                        .originalTypeName("Tuple(Int8, String)")
                                        .nested(fixed(ClickHouseDataType.Int8, 1, 3),
                                                variable(ClickHouseDataType.String, 1, 0))) },
                { "Variant(Tuple(Tuple(Int8, String), UInt32), String)",
                        variable(ClickHouseDataType.Variant, 7, 0).nested(
                                variable(ClickHouseDataType.String, 1, 0).name("v.String"),
                                variable(ClickHouseDataType.Tuple, 6, 0).name("v.Tuple")
                                        .originalTypeName("Tuple(Tuple(Int8, String), UInt32)")
                                        .nested(variable(ClickHouseDataType.Tuple, 2, 0)
                                                .originalTypeName("Tuple(Int8, String)")
                                                .nested(fixed(ClickHouseDataType.Int8, 1, 3),
                                                        variable(ClickHouseDataType.String, 1, 0)),
                                                fixed(ClickHouseDataType.UInt32, 4, 10))) },
                { "Variant(Map(String, Array(UInt8)), Tuple(String, Int8))",
                        variable(ClickHouseDataType.Variant, 3, 0).nested(
                                variable(ClickHouseDataType.Map, 1, 0).name("v.Map")
                                        .originalTypeName("Map(String, Array(UInt8))")
                                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                                variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                                                        .originalTypeName("Array(UInt8)")
                                                        .nested(fixed(ClickHouseDataType.UInt8, 1, 3))),
                                variable(ClickHouseDataType.Tuple, 2, 0).name("v.Tuple")
                                        .originalTypeName("Tuple(String, Int8)")
                                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                                fixed(ClickHouseDataType.Int8, 1, 3))) },
                { "Variant(Array(Tuple(Int8, String)), Tuple(Map(String, UInt8), Float32))",
                        variable(ClickHouseDataType.Variant, 6, 0).nested(
                                variable(ClickHouseDataType.Array, 1, 0).name("v.Array").arrayLevel(1)
                                        .originalTypeName("Array(Tuple(Int8, String))")
                                        .nested(variable(ClickHouseDataType.Tuple, 2, 0)
                                                .originalTypeName("Tuple(Int8, String)")
                                                .nested(fixed(ClickHouseDataType.Int8, 1, 3),
                                                        variable(ClickHouseDataType.String, 1, 0))),
                                variable(ClickHouseDataType.Tuple, 5, 0).name("v.Tuple")
                                        .originalTypeName("Tuple(Map(String, UInt8), Float32)")
                                        .nested(variable(ClickHouseDataType.Map, 1, 0)
                                                .originalTypeName("Map(String, UInt8)")
                                                .nested(variable(ClickHouseDataType.String, 1, 0),
                                                        fixed(ClickHouseDataType.UInt8, 1, 3)),
                                                fixed(ClickHouseDataType.Float32, 4, 12))) },
                { "Variant(Decimal(9, 2), Tuple(Int8, Map(String, UInt8)))",
                        variable(ClickHouseDataType.Variant, 6, 0).nested(
                                variable(ClickHouseDataType.Decimal, 4, 9).name("v.Decimal").scale(2)
                                        .parameters("9", "2").originalTypeName("Decimal(9, 2)"),
                                variable(ClickHouseDataType.Tuple, 2, 0).name("v.Tuple")
                                        .originalTypeName("Tuple(Int8, Map(String, UInt8))")
                                        .nested(fixed(ClickHouseDataType.Int8, 1, 3),
                                                variable(ClickHouseDataType.Map, 1, 0)
                                                        .originalTypeName("Map(String, UInt8)")
                                                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                                                fixed(ClickHouseDataType.UInt8, 1, 3)))) },
                { "Variant(DateTime64(3), Tuple(Int16, String))",
                        variable(ClickHouseDataType.Variant, 11, 0).nested(
                                fixed(ClickHouseDataType.DateTime64, 8, 29).name("v.DateTime64").scale(3)
                                        .parameters("3").originalTypeName("DateTime64(3)"),
                                variable(ClickHouseDataType.Tuple, 3, 0).name("v.Tuple")
                                        .originalTypeName("Tuple(Int16, String)")
                                        .nested(fixed(ClickHouseDataType.Int16, 2, 5),
                                                variable(ClickHouseDataType.String, 1, 0))) },
                { "Variant(LowCardinality(String,), Int8)", variable(ClickHouseDataType.Variant, 2, 0).nested(
                        fixed(ClickHouseDataType.Int8, 1, 3).name("v.Int8"),
                        variable(ClickHouseDataType.String, 1, 0).name("v.String").lowCardinality()
                                .originalTypeName("LowCardinality(String,)")) },
                { "Variant(Int32 String)", null },
                { "Variant(String), Int32)", null },
                { "Variant()", null },
                { "Variant", null },
                { "VariantX(String, UInt64)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "variantDefinitions")
    public void testVariantDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "wrappableTypeDefinitions")
    private static Object[][] wrappableTypeDefinitions() {
        List<Object[]> definitions = new ArrayList<>();
        Collections.addAll(definitions, new Object[][] {
                { "Int8", fixed(ClickHouseDataType.Int8, 1, 3) },
                { "Bool", fixed(ClickHouseDataType.Bool, 1, 1) },
                { "String", variable(ClickHouseDataType.String, 1, 0) },
                { "Point", fixed(ClickHouseDataType.Point, 33, 0) },
                { "Nullable(Int8)", variable(ClickHouseDataType.Int8, 1, 3).nullable() },
                { "Decimal(10, 2)", variable(ClickHouseDataType.Decimal, 8, 10)
                        .scale(2).parameters("10", "2") },
                { "DateTime64(3, 'UTC')", fixed(ClickHouseDataType.DateTime64, 8, 29)
                        .scale(3).timeZone("UTC").parameters("3", "'UTC'") },
                { "Enum8('a' = 1, 'b' = 2)", fixed(ClickHouseDataType.Enum8, 1, 0)
                        .parameters("'a'=1", "'b'=2")
                        .enums(new String[] { "a", "b" }, new int[] { 1, 2 }) },
                { "Array(UInt8)", variable(ClickHouseDataType.Array, 1, 0).arrayLevel(1)
                        .nested(fixed(ClickHouseDataType.UInt8, 1, 3)) },
                { "Map(String, Int32)", variable(ClickHouseDataType.Map, 1, 0)
                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                fixed(ClickHouseDataType.Int32, 4, 10)) },
        });
        for (Object[] row : tupleDefinitions()) {
            if (row[1] != null) {
                definitions.add(row);
            }
        }
        for (Object[] row : variantDefinitions()) {
            if (row[1] != null) {
                definitions.add(row);
            }
        }
        for (Object[] row : jsonDefinitions()) {
            if (row[1] != null) {
                definitions.add(row);
            }
        }
        return definitions.toArray(new Object[0][]);
    }

    @Test(groups = { "unit" }, dataProvider = "wrappableTypeDefinitions")
    public void testArrayWithValidElementType(String elementType, ExpectedColumn element) {
        int level = element.type == ClickHouseDataType.Array ? element.arrayLevel + 1 : 1;
        assertDefinition("Array(" + elementType + ")",
                variable(ClickHouseDataType.Array, 1, 0).arrayLevel(level)
                        .nested(element.originalTypeName(elementType)));
    }

    @Test(groups = { "unit" }, dataProvider = "wrappableTypeDefinitions")
    public void testMapWithValidValueType(String valueType, ExpectedColumn value) {
        assertDefinition("Map(String, " + valueType + ")",
                variable(ClickHouseDataType.Map, 1, 0)
                        .nested(variable(ClickHouseDataType.String, 1, 0),
                                value.originalTypeName(valueType)));
    }

    @DataProvider(name = "jsonDefinitions")
    private static Object[][] jsonDefinitions() {
        return new Object[][] {
                { "JSON", variable(ClickHouseDataType.JSON, 1, 0) },
                { "JSON()", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths() },
                { "JSON(max_dynamic_paths=3, a String)", variable(ClickHouseDataType.JSON, 2, 0)
                        .jsonPaths().parameters("max_dynamic_paths=3")
                        .nested(variable(ClickHouseDataType.String, 1, 0).name("a")) },
                { "JSON(max_dynamic_paths = 4, max_dynamic_types=2, a Int64)",
                        variable(ClickHouseDataType.JSON, 2, 0)
                                .jsonPaths().parameters("max_dynamic_paths=4", "max_dynamic_types=2")
                                .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a")) },
                { "JSON(max_dynamic_paths=4, max_dynamic_types = 2, a Int64)",
                        variable(ClickHouseDataType.JSON, 2, 0)
                                .jsonPaths().parameters("max_dynamic_paths=4", "max_dynamic_types=2")
                                .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a")) },
                { "JSON(max_dynamic_paths =4, max_dynamic_types= 2, a Int64)",
                        variable(ClickHouseDataType.JSON, 2, 0)
                                .jsonPaths().parameters("max_dynamic_paths=4", "max_dynamic_types=2")
                                .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a")) },
                { "JSON(`a`.`b` Int64)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a.b")) },
                { "JSON(\"a\".\"b\" Int64)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a.b")) },
                { "JSON(`a`.b Int64)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a.b")) },
                { "JSON(`a\\zb` Int8)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.Int8, 1, 3).name("a\\zb")) },
                { "JSON(SKIPPED String)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(variable(ClickHouseDataType.String, 1, 0).name("SKIPPED")) },
                { "JSON(SKIPPED UInt32)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.UInt32, 4, 10).name("SKIPPED")) },
                { "JSON(max_dynamic_paths_seen UInt32)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.UInt32, 4, 10).name("max_dynamic_paths_seen")) },
                { "JSON(max_dynamic_types_seen UInt32)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.UInt32, 4, 10).name("max_dynamic_types_seen")) },
                { "JSON(`SKIP` UInt32)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.UInt32, 4, 10).name("SKIP")) },
                { "JSON(SHARED a UInt64)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.UInt64, 8, 20).name("a")) },
                { "JSON(SKIP alt_count, a Int64)", variable(ClickHouseDataType.JSON, 2, 0).jsonPaths()
                        .nested(fixed(ClickHouseDataType.Int64, 8, 19).name("a")) },
                { "JSON(max_dynamic_paths=abc)", null },
                { "JSON(a Unknown)", null },
                { "JSONX(a Int8)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "jsonDefinitions")
    public void testJsonDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "aggregateFunctionDefinitions")
    private static Object[][] aggregateFunctionDefinitions() {
        return new Object[][] {
                { "AggregateFunction(max, UInt64)",
                        variable(ClickHouseDataType.AggregateFunction, 1, 0)
                                .valueType(ClickHouseDataType.UInt64).function("max")
                                .parameters("max", "UInt64")
                                .nested(fixed(ClickHouseDataType.UInt64, 8, 20)) },
                { "AggregateFunction(1, uniq, UInt64)",
                        variable(ClickHouseDataType.AggregateFunction, 1, 0)
                                .valueType(ClickHouseDataType.UInt64).function("uniq")
                                .parameters("1", "uniq", "UInt64")
                                .nested(fixed(ClickHouseDataType.UInt64, 8, 20)) },
                { "AggregateFunction(1, quantileDeterministic, UInt64, UInt64)",
                        variable(ClickHouseDataType.AggregateFunction, 1, 0)
                                .valueType(ClickHouseDataType.UInt64).function("quantileDeterministic")
                                .parameters("1", "quantileDeterministic", "UInt64", "UInt64")
                                .nested(fixed(ClickHouseDataType.UInt64, 8, 20),
                                        fixed(ClickHouseDataType.UInt64, 8, 20)) },
                { "AggregateFunction(max)", null },
                { "AggregateFunction", null },
                { "AggregateFunctionX(max, UInt64)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "aggregateFunctionDefinitions")
    public void testAggregateFunctionDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @DataProvider(name = "simpleAggregateFunctionDefinitions")
    private static Object[][] simpleAggregateFunctionDefinitions() {
        return new Object[][] {
                { "SimpleAggregateFunction(max, UInt64)",
                        variable(ClickHouseDataType.SimpleAggregateFunction, 1, 0)
                                .valueType(ClickHouseDataType.UInt64).parameters("max", "UInt64")
                                .nested(fixed(ClickHouseDataType.UInt64, 8, 20)) },
                { "SimpleAggregateFunction(sum, UInt64, String)", null },
                { "SimpleAggregateFunction(sum = UInt64)", null },
                { "SimpleAggregateFunction", null },
                { "SimpleAggregateFunctionX(max, UInt64)", null },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "simpleAggregateFunctionDefinitions")
    public void testSimpleAggregateFunctionDefinitions(String definition, ExpectedColumn expected) {
        assertDefinition(definition, expected);
    }

    @Test(groups = { "unit" })
    public void testDefinitionsCoverNonDeprecatedTypes() {
        Object[][][] groups = {
                scalarDefinitions(), aliasDefinitions(), decimalDefinitions(), fixedStringDefinitions(),
                temporalDefinitions(),
                enumDefinitions(), geoScalarDefinitions(), geometryDefinitions(),
                nullableDefinitions(), lowCardinalityDefinitions(),
                dynamicDefinitions(), qbitDefinitions(), arrayDefinitions(), mapDefinitions(),
                tupleDefinitions(), nestedDefinitions(), variantDefinitions(), jsonDefinitions(),
                aggregateFunctionDefinitions(), simpleAggregateFunctionDefinitions()
        };
        EnumSet<ClickHouseDataType> covered = EnumSet.noneOf(ClickHouseDataType.class);
        for (Object[][] group : groups) {
            boolean hasValid = false;
            boolean hasInvalid = false;
            for (Object[] row : group) {
                ExpectedColumn expected = (ExpectedColumn) row[1];
                if (expected == null) {
                    hasInvalid = true;
                } else {
                    hasValid = true;
                    covered.add(expected.family);
                }
            }
            Assert.assertTrue(hasValid && hasInvalid);
        }
        for (ClickHouseDataType type : ClickHouseDataType.values()) {
            if (!"Object".equals(type.name())) {
                Assert.assertTrue(covered.contains(type), "missing definition for " + type);
            }
        }
    }

    @DataProvider(name = "enumTypesProvider")
    private Object[][] getEnumTypes() {
        return new Object[][] { { "Enum", ClickHouseDataType.Enum8 }, { "Enum8", ClickHouseDataType.Enum8 },
                { "Enum16", ClickHouseDataType.Enum16 } };
    }

    @DataProvider(name = "objectTypesProvider")
    private Object[][] getObjectTypes() {
        return new Object[][] {
                { "Tuple(not NChar Large Object)" },
                { "nchar Large Object" },
                { "Tuple(int Int32)" },
                { "a Tuple(i Int32)" },
                { "b Tuple(i1 Int32)" },
                { "Tuple(i Int32)" },
                { "Tuple(i1 Int32)" },
                { "Tuple(i Int32, a Array(Int32), m Map(LowCardinality(String), Int32))" },
                { "Int8" }, { "TINYINT SIGNED" },
                { "k1 Int8" }, { "k1 TINYINT SIGNED" },
                { "k1 Nullable(Int8)" }, { "k1 Nullable( Int8 )" }, { "k1 TINYINT SIGNED null" },
                { "k1 TINYINT SIGNED not null" },
                { "k1 LowCardinality(Nullable(String))" },
                { "k1 Tuple(k2 Int32, k3 Nullable(String), k4 TINYINT SIGNED not null, k5 Tuple (k6 UInt64))" }
        };
    }

    @Test(groups = { "unit" })
    public void testReadColumn() {
        String args = "AggregateFunction(max, UInt64), cc LowCardinality(Nullable(String)), a UInt8  null";
        List<ClickHouseColumn> list = new LinkedList<>();
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.indexOf("cc") - 2);
        Assert.assertEquals(list.size(), 1);
        Assert.assertFalse(list.get(0).isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(list.get(0).getEstimatedLength(), 1);
        list.clear();
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, args.indexOf("cc") + 3, args.length(), null, list),
                args.lastIndexOf(','));
        list.clear();
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, args.lastIndexOf('U'), args.length(), null, list),
                args.length() - 1);
        Assert.assertEquals(list.size(), 1);
        ClickHouseColumn column = list.get(0);
        Assert.assertNotNull(column);
        Assert.assertFalse(column.isLowCardinality());
        Assert.assertTrue(column.isNullable());
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.UInt8);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
        list.clear();

        args = "INT1 unsigned not null, b DateTime64(3) NULL";
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.indexOf(','));
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertFalse(column.isNullable());
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.UInt8);
        Assert.assertTrue(column.isFixedLength(), "Should have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
        list.clear();

        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, args.indexOf('D'), args.length(), null, list),
                args.length() - 1);
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertTrue(column.isNullable());
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.DateTime64);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
    }

    @Test(groups = { "unit" })
    public void testReadNestedColumn() {
        String args = "Array(Array(Nullable(UInt8)))";
        List<ClickHouseColumn> list = new LinkedList<>();
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.length());
        Assert.assertEquals(list.size(), 1);
        ClickHouseColumn column = list.get(0);
        Assert.assertEquals(column.getNestedColumns().size(), 1);
        Assert.assertEquals(column.getNestedColumns().get(0).getNestedColumns().size(), 1);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
        list.clear();

        args = "Array(FixedString(2))";
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.length());
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertEquals(column.getNestedColumns().size(), 1);
        Assert.assertTrue(column.getArrayBaseColumn() == column.getNestedColumns().get(0),
                "Nested column should be same as base column of the array");
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
        column = column.getNestedColumns().get(0);
        Assert.assertTrue(column.isFixedLength(), "FixedString should have fixed length in byte");
        Assert.assertEquals(column.getNestedColumns().size(), 0);
        Assert.assertEquals(column.getEstimatedLength(), 2);
        list.clear();

        args = "Array(String)";
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.length());
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertEquals(column.getNestedColumns().size(), 1);
        Assert.assertTrue(column.getArrayBaseColumn() == column.getNestedColumns().get(0),
                "Nested column should be same as base column of the array");
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
        column = column.getNestedColumns().get(0);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getNestedColumns().size(), 0);
        Assert.assertEquals(column.getEstimatedLength(), 1);
        list.clear();

        args = " Tuple(Nullable(FixedString(3)), Array(UInt8),String not null) ";
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 1, args.length(), null, list), args.length() - 2);
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertEquals(column.getOriginalTypeName(), args.trim());
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 3);
        list.clear();

        args = "Map(UInt8 , UInt8)";
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.length());
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertEquals(column.getOriginalTypeName(), args);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
        list.clear();

        args = "Map(String, FixedString(233))";
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.length());
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertEquals(column.getOriginalTypeName(), args);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
        list.clear();

        args = "Map(String, Tuple(UInt8, Nullable(String), UInt16 null))";
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.length());
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertEquals(column.getOriginalTypeName(), args);
        Assert.assertEquals(column.getNestedColumns().size(), 2);
        Assert.assertEquals(column.getKeyInfo().getOriginalTypeName(), "String");
        Assert.assertEquals(column.getValueInfo().getOriginalTypeName(), "Tuple(UInt8, Nullable(String), UInt16 null)");
        Assert.assertEquals(column.getValueInfo().getNestedColumns().size(), 3);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
        list.clear();

        args = "Nested(\na Array(Nullable(UInt8)), `b b` LowCardinality(Nullable(DateTime64(3))))";
        Assert.assertEquals(ClickHouseColumn.OldColumnParser.readColumn(args, 0, args.length(), null, list), args.length());
        Assert.assertEquals(list.size(), 1);
        column = list.get(0);
        Assert.assertEquals(column.getOriginalTypeName(), args);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
    }

    @Test(groups = { "unit" })
    public void testParse() {
        Assert.assertThrows(IllegalArgumentException.class,
                () -> ClickHouseColumn.of("arr", "Nullable(Array(Nullable(UInt8))"));

        List<ClickHouseColumn> list = ClickHouseColumn.parse("a String not null, b String null");
        Assert.assertEquals(list.size(), 2);
        list = ClickHouseColumn.parse("a String not null, b Int8");
        Assert.assertEquals(list.size(), 2);
        list = ClickHouseColumn.parse("a String, b String null");
        Assert.assertEquals(list.size(), 2);
        list = ClickHouseColumn.parse("a String default 'cc', b String null");
        Assert.assertEquals(list.size(), 2);
    }

    @DataProvider(name = "columnModifiers")
    private static Object[][] columnModifiers() {
        return new Object[][] {
                { "String", "DEFAULT concat('a,b', 'c')", ClickHouseDataType.String },
                { "String", "MATERIALIZED lower('A,B')", ClickHouseDataType.String },
                { "String", "ALIAS concat('a,b', 'c')", ClickHouseDataType.String },
                { "String", "CODEC(ZSTD(1))", ClickHouseDataType.String },
                { "DateTime", "TTL toDateTime('2027-01-01')", ClickHouseDataType.DateTime },
                { "Int8", "NOT NULL", ClickHouseDataType.Int8 },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "columnModifiers")
    public void testColumnModifiersDoNotConsumeNextColumn(String type, String modifier,
            ClickHouseDataType expectedType) {
        List<ClickHouseColumn> columns = ClickHouseColumn.parse("v " + type + " " + modifier + ", next UInt8");
        Assert.assertEquals(columns.size(), 2);
        Assert.assertEquals(columns.get(0).getColumnName(), "v");
        Assert.assertEquals(columns.get(0).getDataType(), expectedType);
        Assert.assertEquals(columns.get(1).getColumnName(), "next");
        Assert.assertEquals(columns.get(1).getDataType(), ClickHouseDataType.UInt8);
    }

    @DataProvider(name = "invalidNullModifiers")
    private static Object[][] invalidNullModifiers() {
        return new Object[][] {
                { "v Int8 NOT DEFAULT 1", "Expect keyword NULL after NOT" },
                { "v Nullable(Int8) NULL", "Nullable and NULL cannot be used together" },
                { "v Nullable(Int8 NULL", "Nullable and NULL cannot be used together" },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "invalidNullModifiers")
    public void testInvalidNullModifier(String definition, String message) {
        IllegalArgumentException error = Assert.expectThrows(IllegalArgumentException.class,
                () -> ClickHouseColumn.parse(definition));
        Assert.assertEquals(error.getMessage(), message);
    }

    @Test(groups = { "unit" })
    public void testAggregationFunction() {
        ClickHouseColumn column = ClickHouseColumn.of("aggFunc", "AggregateFunction(groupBitmap, UInt32)");
        Assert.assertTrue(column.isAggregateFunction());
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.AggregateFunction);
        Assert.assertEquals(column.getAggregateFunction(), ClickHouseAggregateFunction.groupBitmap);
        Assert.assertEquals(column.getFunction(), "groupBitmap");
        Assert.assertEquals(column.getNestedColumns(), Collections.singletonList(ClickHouseColumn.of("", "UInt32")));
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);

        column = ClickHouseColumn.of("aggFunc", "AggregateFunction(quantiles(0.5, 0.9), Nullable(UInt64))");
        Assert.assertTrue(column.isAggregateFunction());
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.AggregateFunction);
        Assert.assertEquals(column.getAggregateFunction(), ClickHouseAggregateFunction.quantiles);
        Assert.assertEquals(column.getFunction(), "quantiles(0.5,0.9)");
        Assert.assertEquals(column.getNestedColumns(),
                Collections.singletonList(ClickHouseColumn.of("", "Nullable(UInt64)")));
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
    }

    @Test(groups = { "unit" })
    public void testArray() {
        ClickHouseColumn column = ClickHouseColumn.of("arr",
                "Array(Array(Array(Array(Array(Map(LowCardinality(String), Tuple(Array(UInt8),LowCardinality(String))))))))");
        Assert.assertTrue(column.isArray());
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.Array);
        Assert.assertEquals(column.getArrayNestedLevel(), 5);
        Assert.assertEquals(column.getArrayBaseColumn().getOriginalTypeName(),
                "Map(LowCardinality(String), Tuple(Array(UInt8),LowCardinality(String)))");
        Assert.assertFalse(column.getArrayBaseColumn().isArray());

        Assert.assertEquals(column.getArrayBaseColumn().getArrayNestedLevel(), 0);
        Assert.assertEquals(column.getArrayBaseColumn().getArrayBaseColumn(), null);
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);

        ClickHouseColumn c = ClickHouseColumn.of("arr", "Array(LowCardinality(Nullable(String)))");
        Assert.assertTrue(c.isArray());
        Assert.assertEquals(c.getDataType(), ClickHouseDataType.Array);
        Assert.assertEquals(c.getArrayNestedLevel(), 1);
        Assert.assertEquals(c.getArrayBaseColumn().getOriginalTypeName(), "LowCardinality(Nullable(String))");
        Assert.assertFalse(c.getArrayBaseColumn().isArray());
        Assert.assertFalse(column.isFixedLength(), "Should not have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), 1);
    }

    @Test(dataProvider = "enumTypesProvider", groups = { "unit" })
    public void testEnum(String typeName, ClickHouseDataType expectedType) {
        Assert.assertThrows(IllegalArgumentException.class,
                () -> ClickHouseColumn.of("e", typeName + "('Query''Start' = a)"));
        Assert.assertThrows(IllegalArgumentException.class, () -> ClickHouseColumn.of("e", typeName + "(aa,1)"));
        ClickHouseColumn column = ClickHouseColumn.of("e", typeName + "('Query''Start' = 1, 'Query\\'Finish' = 10)");
        Assert.assertTrue(column.isEnum());
        Assert.assertEquals(column.getDataType(), expectedType);
        Assert.assertThrows(IllegalArgumentException.class, () -> column.getEnumConstants().name(2));
        Assert.assertThrows(IllegalArgumentException.class, () -> column.getEnumConstants().value(""));
        Assert.assertEquals(column.getEnumConstants().name(1), "Query'Start");
        Assert.assertEquals(column.getEnumConstants().name(10), "Query'Finish");
        Assert.assertEquals(column.getEnumConstants().value("Query'Start"), 1);
        Assert.assertEquals(column.getEnumConstants().value("Query'Finish"), 10);
        Assert.assertTrue(column.isFixedLength(), "Should have fixed length in byte");
        Assert.assertEquals(column.getEstimatedLength(), column.getDataType().getByteLength());
    }

    @DataProvider(name = "enumWidthProvider")
    private Object[][] getEnumWidths() {
        return new Object[][] {
                { "Enum('a' = -128, 'b' = 127)", ClickHouseDataType.Enum8 },
                { "Enum('a' = 1, 'b' = 128)", ClickHouseDataType.Enum16 },
                { "Enum('a' = -129)", ClickHouseDataType.Enum16 },
                { "enum('a' = 1000)", ClickHouseDataType.Enum16 },
                { "ENUM('a' = 1)", ClickHouseDataType.Enum8 },
                { "Enum8('a' = 1)", ClickHouseDataType.Enum8 },
                { "Enum16('a' = 1)", ClickHouseDataType.Enum16 },
        };
    }

    @Test(dataProvider = "enumWidthProvider", groups = { "unit" })
    public void testEnumWidth(String typeName, ClickHouseDataType expectedType) {
        ClickHouseColumn column = ClickHouseColumn.of("e", typeName);
        Assert.assertEquals(column.getDataType(), expectedType);
        Assert.assertEquals(column.getValueDataType(), expectedType);
        Assert.assertEquals(column.getOriginalTypeName(), typeName);
        Assert.assertTrue(column.isFixedLength());
        Assert.assertEquals(column.getEstimatedLength(), expectedType.getByteLength());

        ClickHouseColumn nullable = ClickHouseColumn.of("e", "Nullable(" + typeName + ")");
        Assert.assertEquals(nullable.getDataType(), expectedType);
        Assert.assertTrue(nullable.isNullable());

        Assert.assertEquals(ClickHouseColumn.of("e", "Array(" + typeName + ")").getArrayBaseColumn().getDataType(),
                expectedType);
        Assert.assertEquals(ClickHouseColumn.of("e", "Map(String, " + typeName + ")").getValueInfo().getDataType(),
                expectedType);
        ClickHouseColumn tuple = ClickHouseColumn.of("e", "Tuple(" + typeName + ", UInt8)");
        Assert.assertEquals(tuple.getNestedColumns().get(0).getDataType(), expectedType);
        Assert.assertEquals(tuple.getNestedColumns().get(1).getDataType(), ClickHouseDataType.UInt8);
        ClickHouseColumn variant = ClickHouseColumn.of("e", "Variant(" + typeName + ", Bool)");
        Assert.assertEquals(variant.getNestedColumns().get(0).getDataType(), ClickHouseDataType.Bool);
        Assert.assertEquals(variant.getNestedColumns().get(1).getDataType(), expectedType);
    }

    @Test(groups = { "unit" })
    public void testBareEnumWidthFromDataType() {
        Assert.assertEquals(ClickHouseColumn.of("e", ClickHouseDataType.Enum, false, false, "'a'=1").getDataType(),
                ClickHouseDataType.Enum8);
        Assert.assertEquals(ClickHouseColumn.of("e", ClickHouseDataType.Enum, false, false, "'a'=1000").getDataType(),
                ClickHouseDataType.Enum16);
    }

    @Test(dataProvider = "objectTypesProvider", groups = { "unit" })
    public void testObjectType(String typeName) {
        ClickHouseColumn.of("o", "Tuple(TINYINT SIGNED null)");
        for (String prefix : new String[] { "Tuple(", "Tuple (", "Tuple ( " }) {
            for (String suffix : new String[] { ")", " )", " ) " }) {
                ClickHouseColumn innerColumn = ClickHouseColumn.of("",
                        typeName + suffix.substring(0, suffix.lastIndexOf(')')));
                ClickHouseColumn column = ClickHouseColumn.of("o", prefix + typeName + suffix);
                Assert.assertTrue(column.isTuple());
                Assert.assertEquals(column.getNestedColumns().get(0), innerColumn);
            }
        }
    }

    @Test(groups = { "unit" })
    public void testSimpleAggregationFunction() {
        ClickHouseColumn c = ClickHouseColumn.of("a", "SimpleAggregateFunction(max, UInt64)");
        Assert.assertEquals(c.getDataType(), ClickHouseDataType.SimpleAggregateFunction);
        Assert.assertEquals(c.getNestedColumns().get(0).getDataType(), ClickHouseDataType.UInt64);

        // https://github.com/ClickHouse/clickhouse-java/issues/1389
        c = ClickHouseColumn.of("a", "SimpleAggregateFunction(anyLast, Nested(a String, b String))");
        Assert.assertEquals(c.getDataType(), ClickHouseDataType.SimpleAggregateFunction);
        Assert.assertEquals(c.getNestedColumns().get(0).getDataType(), ClickHouseDataType.Nested);
        Assert.assertEquals(c.getNestedColumns().get(0).getNestedColumns(),
                ClickHouseColumn.parse("a String, b String"));
        Assert.assertEquals(
                ClickHouseColumn.of("a", "SimpleAggregateFunction ( anyLast ,  Nested ( a String , b String ) )")
                        .getParameters(),
                c.getParameters());
        Assert.assertEquals(
                ClickHouseColumn.of("a",
                        "SimpleAggregateFunction(anyLast,Nested(a String,b String,`c c` Nested(d Int32, e Tuple(UInt32, Nullable(String)))))")
                        .getParameters(),
                ClickHouseColumn.of("a",
                        " SimpleAggregateFunction ( /** test **/anyLast -- test\n ,  Nested ( a String , b String,\n\t `c c` \t Nested(d Int32, e Tuple(UInt32, Nullable(String))) ) )")
                        .getParameters());
    }

    @Test(groups = { "unit" })
    public void testGetObjectClassForArray() {
        ClickHouseDataConfig defaultConfig = new ClickHouseTestDataConfig();
        ClickHouseDataConfig widenUnsignedConfig = new ClickHouseTestDataConfig() {
            @Override
            public boolean isWidenUnsignedTypes() {
                return true;
            };
        };
        ClickHouseDataConfig binStringConfig = new ClickHouseTestDataConfig() {
            @Override
            public boolean isUseBinaryString() {
                return true;
            };
        };
        ClickHouseDataConfig objArrayConfig = new ClickHouseTestDataConfig() {
            @Override
            public boolean isUseObjectsInArray() {
                return true;
            };
        };

        Assert.assertEquals(ClickHouseColumn.of("a", "UInt64").getObjectClassForArray(defaultConfig), long.class);
        Assert.assertEquals(
                ClickHouseColumn.of("a", "Array(UInt64)").getArrayBaseColumn().getObjectClassForArray(defaultConfig),
                long.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "UInt64").getObjectClassForArray(widenUnsignedConfig), long.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "Array(UInt64)").getArrayBaseColumn()
                .getObjectClassForArray(widenUnsignedConfig), long.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "UInt64").getObjectClassForArray(objArrayConfig),
                UnsignedLong.class);
        Assert.assertEquals(
                ClickHouseColumn.of("a", "Array(UInt64)").getArrayBaseColumn().getObjectClassForArray(objArrayConfig),
                UnsignedLong.class);

        Assert.assertEquals(ClickHouseColumn.of("a", "FixedString(2)").getObjectClassForArray(defaultConfig),
                String.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "Array(FixedString(2))").getArrayBaseColumn()
                .getObjectClassForArray(defaultConfig), String.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "FixedString(2)").getObjectClassForArray(binStringConfig),
                Object.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "Array(FixedString(2))").getArrayBaseColumn()
                .getObjectClassForArray(binStringConfig), Object.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "String").getObjectClassForArray(defaultConfig),
                String.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "Array(String)").getArrayBaseColumn()
                .getObjectClassForArray(defaultConfig), String.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "String").getObjectClassForArray(binStringConfig),
                Object.class);
        Assert.assertEquals(ClickHouseColumn.of("a", "Array(String)").getArrayBaseColumn()
                .getObjectClassForArray(binStringConfig), Object.class);
    }

    @Test(groups = { "unit" })
    public void testNewArray() {
        ClickHouseDataConfig config = new ClickHouseTestDataConfig() {
            @Override
            public boolean isWidenUnsignedTypes() {
                return true;
            };
        };
        ClickHouseValue v = ClickHouseColumn.of("a", "Array(UInt32)").newValue(config);
        Assert.assertEquals(v.update(new long[] { 1L }).asObject(), new long[] { 1L });
        v = ClickHouseColumn.of("a", "Array(Nullable(UInt64))").newValue(config);
        Assert.assertEquals(v.update(new Long[] { 1L }).asObject(), new Long[] { 1L });
        v = ClickHouseColumn.of("a", "Array(Array(UInt16))").newValue(config);
        Assert.assertEquals(v.asObject(), new int[0][]);
        v = ClickHouseColumn.of("a", "Array(UInt64)").newValue(config);
        Assert.assertEquals(v.asObject(), new UnsignedLong[0]);
        Assert.assertEquals(((ClickHouseLongArrayValue) v).allocate(1)
                .setValue(0, ClickHouseLongValue.of(1L)).asObject(), new long[] { 1L });
        Assert.assertEquals(((ClickHouseLongArrayValue) v).allocate(1)
                .setValue(0, ClickHouseLongValue.ofUnsigned(1L)).asObject(), new long[] { 1L });
        v = ClickHouseColumn.of("a", "Array(Array(UInt64))").newValue(config);
        Assert.assertEquals(v.asObject(), new long[0][]);
        Assert.assertEquals(((ClickHouseArrayValue<?>) v).allocate(1)
                .setValue(0, ClickHouseLongArrayValue.of(new long[] { 1L })).asObject(), new long[][] { { 1L } });
        v = ClickHouseColumn.of("a", "Array(Array(Array(UInt8)))").newValue(config);
        Assert.assertEquals(v.asObject(), new short[0][][]);
        v = ClickHouseColumn.of("a", "Array(Array(Array(Nullable(UInt8))))").newValue(config);
        Assert.assertEquals(v.update(new Short[][][] { new Short[][] { new Short[] { (short) 1 } } }).asObject(),
                new Short[][][] { new Short[][] { new Short[] { (short) 1 } } });
        v = ClickHouseColumn.of("a", "Array(Array(Array(Array(LowCardinality(String)))))").newValue(config);
        Assert.assertEquals(v.asObject(), new String[0][][][]);

        config = new ClickHouseTestDataConfig() {
            @Override
            public boolean isWidenUnsignedTypes() {
                return false;
            };
        };
        v = ClickHouseColumn.of("", "Array(UInt8)").newValue(config);
        Assert.assertEquals(v.update(new byte[] { Byte.MIN_VALUE, 0, Byte.MAX_VALUE }).asObject(),
                new byte[] { Byte.MIN_VALUE, 0, Byte.MAX_VALUE });
        Assert.assertEquals(v.update(new int[] { -1, 0, 1 }).asObject(), new byte[] { -1, 0, 1 });
        v = ClickHouseColumn.of("", "Array(UInt16)").newValue(config);
        Assert.assertEquals(v.update(new byte[] { -1, 0, 1 }).asObject(), new short[] { 255, 0, 1 });
        Assert.assertEquals(v.update(new int[] { -1, 0, 1 }).asObject(), new short[] { -1, 0, 1 });
        v = ClickHouseColumn.of("", "Array(UInt32)").newValue(config);
        Assert.assertEquals(v.update(new short[] { -1, 0, 1 }).asObject(), new int[] { 65535, 0, 1 });
        Assert.assertEquals(v.update(new int[] { -1, 0, 1 }).asObject(), new int[] { -1, 0, 1 });
        v = ClickHouseColumn.of("", "Array(UInt64)").newValue(config);
        Assert.assertEquals(v.update(new int[] { -1, 0, 1 }).asObject(), new long[] { 4294967295L, 0, 1 });
        Assert.assertEquals(v.update(new long[] { -1L, 0L, 1L }).asObject(), new long[] { -1L, 0L, 1L });
        Assert.assertEquals(
                v.update(new BigInteger[] { new BigInteger("18446744073709551615"), BigInteger.ZERO, BigInteger.ONE })
                        .asObject(),
                new long[] { -1L, 0L, 1L });
    }

    @Test(groups = { "unit" })
    public void testNewBasicValues() {
        ClickHouseDataConfig config = new ClickHouseTestDataConfig() {
            @Override
            public boolean isWidenUnsignedTypes() {
                return true;
            };
        };
        for (ClickHouseDataType type : java.util.EnumSet.allOf(ClickHouseDataType.class)) {
            // skip advanced types
            if (type.isNested() || type == ClickHouseDataType.AggregateFunction
                    || type == ClickHouseDataType.SimpleAggregateFunction || type == ClickHouseDataType.Enum
                    || type == ClickHouseDataType.Nullable || type == ClickHouseDataType.BFloat16 ||
                     type == ClickHouseDataType.Time || type == ClickHouseDataType.Time64 || type == ClickHouseDataType.QBit) {
                continue;
            }

            ClickHouseValue value = ClickHouseColumn.of("", type, false).newValue(config);
            Assert.assertNotNull(value);

            if (type == ClickHouseDataType.Point) {
                Assert.assertEquals(value.asObject(), new double[] { 0D, 0D });
            } else if (type == ClickHouseDataType.Ring) {
                Assert.assertEquals(value.asObject(), new double[0][]);
            } else if (type == ClickHouseDataType.Polygon) {
                Assert.assertEquals(value.asObject(), new double[0][][]);
            } else if (type == ClickHouseDataType.MultiPolygon) {
                Assert.assertEquals(value.asObject(), new double[0][][][]);
            } else {
                Assert.assertNull(value.asObject());
            }
        }
    }

    @DataProvider(name = "newValueTypes")
    private static Object[][] newValueTypes() {
        return new Object[][] {
                { "Int32", "ClickHouseIntegerValue" },
                { "Enum8('ok' = 1)", "ClickHouseEnumValue" },
                { "DateTime64(3, 'UTC')", "ClickHouseOffsetDateTimeValue" },
                { "Time64(3, 'UTC')", "ClickHouseOffsetDateTimeValue" },
                { "Nested(a UInt8)", "ClickHouseNestedValue" },
                { "Geometry", "ClickHouseTupleValue" },
                { "UInt8", "UnsignedByteValue" },
                { "DateTime64(3)", "ClickHouseDateTimeValue" },
                { "Map(String, UInt32)", "ClickHouseMapValue" },
                { "Array(UInt32)", "UnsignedIntArrayValue" },
                { "SimpleAggregateFunction(max, UInt64)", "UnsignedLongValue" },
                { "AggregateFunction(any, UInt64)", "UnsignedLongValue" },
                { "AggregateFunction(groupBitmap, UInt32)", "ClickHouseBitmapValue" },
                { "AggregateFunction(max, UInt64)", "ClickHouseEmptyValue" },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "newValueTypes")
    public void testNewValueTypes(String definition, String valueClass) {
        ClickHouseColumn column = ClickHouseColumn.of("v", definition);
        Assert.assertEquals(column.newValue(new ClickHouseTestDataConfig()).getClass().getSimpleName(), valueClass);
    }

    @Test(groups = { "unit" })
    public void testNewValueCopiesTemplate() {
        ClickHouseColumn column = ClickHouseColumn.of("v", "Int32");
        ClickHouseValue first = column.newValue(null);
        ClickHouseValue second = column.newValue(null);
        Assert.assertNotSame(first, second);
        first.update(42);
        Assert.assertNull(second.asObject());
    }

    @Test(groups = { "unit" }, expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Unsupported data type: QBit")
    public void testNewValueUnsupportedType() {
        ClickHouseColumn.of("v", "QBit(Float32, 8)").newValue(new ClickHouseTestDataConfig());
    }

    @DataProvider(name = "variantRuntimeValues")
    private static Object[][] variantRuntimeValues() {
        return new Object[][] {
                { new byte[] { 1 }, 0 },
                { new byte[][] { { 1 } }, 0 },
                { Arrays.asList((byte) 1), 0 },
                { Arrays.asList(Arrays.asList((byte) 1)), 0 },
                { Collections.singletonMap("k", (short) 2), 1 },
                { Collections.singletonMap(1, (short) 2), -1 },
                { Collections.singletonMap("k", "x"), -1 },
                { "text", 2 },
                { new char[] { 'x' }, -1 },
                { Arrays.asList("x"), -1 },
                { Collections.emptyMap(), -1 },
                { Collections.singletonMap("k", null), -1 },
                { new Object(), -1 },
                { null, -1 },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "variantRuntimeValues")
    public void testVariantOrdinalForRuntimeValue(Object value, int expectedOrdinal) {
        ClickHouseColumn variant = ClickHouseColumn.of("v",
                "Variant(Array(Int8), Map(String, Int16), String)");
        Assert.assertEquals(variant.getVariantOrdNum(value), expectedOrdinal);
    }

    @Test(groups = { "unit" })
    public void testVariantOrdinalWithoutArrayMapping() {
        ClickHouseColumn variant = ClickHouseColumn.of("v", "Variant(Int8, String)");
        Assert.assertEquals(variant.getVariantOrdNum((byte) 1), 0);
        Assert.assertEquals(variant.getVariantOrdNum(new byte[] { 1 }), -1);
        Assert.assertEquals(variant.getVariantOrdNum(Arrays.asList((byte) 1)), -1);
        Assert.assertEquals(ClickHouseColumn.of("plain", "Int8").getVariantOrdNum(new Object()), -1);
    }

    @Test(groups = { "unit" })
    public void testVariantOrdinalWithCompatibleMapValue() {
        ClickHouseColumn variant = ClickHouseColumn.of("v",
                "Variant(Map(Int8, Int8), Map(String, Int32))");
        Assert.assertEquals(variant.getVariantOrdNum(Collections.singletonMap((byte) 1, (byte) 2)), 0);
    }

    @Test(groups = { "unit" })
    public void testVariantOrdinalRejectsIncompatibleMap() {
        ClickHouseColumn variant = ClickHouseColumn.of("v",
                "Variant(Map(Int8, Int8), Map(String, Int32))");
        Assert.assertEquals(variant.getVariantOrdNum(Collections.singletonMap((byte) 1, 2)), -1);
    }

    @DataProvider(name = "variantMembersWithoutJavaClassMapping")
    private static Object[][] variantMembersWithoutJavaClassMapping() {
        return new Object[][] {
                { "Variant(Array(JSON), UInt8)", ClickHouseDataType.Array, new String[] { "{}" } },
                { "Variant(Map(FixedString(3), Int8), UInt8)", ClickHouseDataType.Map, Collections.emptyMap() },
                { "Variant(Map(String, JSON), UInt8)", ClickHouseDataType.Map, Collections.emptyMap() },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "variantMembersWithoutJavaClassMapping")
    public void testVariantMembersWithoutJavaClassMapping(String definition, ClickHouseDataType memberType,
            Object value) {
        ClickHouseColumn variant = ClickHouseColumn.of("v", definition);
        Assert.assertEquals(variant.getNestedColumns().size(), 2);
        Assert.assertEquals(variant.getNestedColumns().get(0).getDataType(), memberType);
        Assert.assertEquals(variant.getVariantOrdNum(value), -1);
    }

    @Test(groups = { "unit" })
    public void testGeometryVariantOrdNumUsesArrayDimensions() {
        ClickHouseColumn geometry = ClickHouseColumn.of("v", "Geometry");

        Assert.assertEquals(geometry.getGeometryVariantOrdNum(1),
                getVariantOrdNum(geometry, ClickHouseDataType.Point));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(2),
                getVariantOrdNum(geometry, ClickHouseDataType.Ring));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(3),
                getVariantOrdNum(geometry, ClickHouseDataType.Polygon));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(4),
                getVariantOrdNum(geometry, ClickHouseDataType.MultiPolygon));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(0), -1);
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(5), -1);
        Assert.assertEquals(geometry.getGeometryVariantOrdNum((Object) null), -1);
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(
                        ClickHouseGeoPointValue.of(new double[] { 1D, 2D })),
                getVariantOrdNum(geometry, ClickHouseDataType.Point));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(
                        ClickHouseGeoRingValue.of(new double[][] { { 1D, 2D }, { 3D, 4D } })),
                getVariantOrdNum(geometry, ClickHouseDataType.Ring));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(
                        ClickHouseGeoPolygonValue.of(new double[][][] { { { 1D, 2D }, { 3D, 4D } } })),
                getVariantOrdNum(geometry, ClickHouseDataType.Polygon));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(
                        ClickHouseGeoMultiPolygonValue.of(new double[][][][] { { { { 1D, 2D }, { 3D, 4D } } } })),
                getVariantOrdNum(geometry, ClickHouseDataType.MultiPolygon));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(new Object()), -1);
    }

    @Test(groups = { "unit" })
    public void testGeometryVariantOrder() {
        ClickHouseColumn geometry = ClickHouseColumn.of("v", "Geometry");

        // The discriminators the server assigns to the Geometry variants. MultiPoint was added in
        // 26.8 after the other six and keeps the last position instead of being ordered by name.
        List<ClickHouseDataType> expected = Arrays.asList(
                ClickHouseDataType.LineString,
                ClickHouseDataType.MultiLineString,
                ClickHouseDataType.MultiPolygon,
                ClickHouseDataType.Point,
                ClickHouseDataType.Polygon,
                ClickHouseDataType.Ring,
                ClickHouseDataType.MultiPoint);

        List<ClickHouseDataType> actual = new LinkedList<>();
        geometry.getNestedColumns().forEach(c -> actual.add(c.getDataType()));
        Assert.assertEquals(actual, expected);

        // MultiPoint shares double[][] with Ring and LineString, so a Java value written to a
        // Geometry column must keep resolving to the variant it resolved to before.
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(2),
                getVariantOrdNum(geometry, ClickHouseDataType.Ring));
        Assert.assertEquals(geometry.getGeometryVariantOrdNum(
                        ClickHouseGeoRingValue.of(new double[][] { { 1D, 2D }, { 3D, 4D } })),
                getVariantOrdNum(geometry, ClickHouseDataType.Ring));
    }

    @Test(groups = { "unit" })
    public void testMultiPointColumn() {
        ClickHouseColumn column = ClickHouseColumn.of("m", "MultiPoint");

        Assert.assertEquals(column.getDataType(), ClickHouseDataType.MultiPoint);
        Assert.assertFalse(column.isNullable());
        Assert.assertTrue(column.newValue(null) instanceof ClickHouseGeoRingValue);
        Assert.assertEquals(ClickHouseColumn.of("m", "Array(MultiPoint)").getArrayBaseColumn().getDataType(),
                ClickHouseDataType.MultiPoint);
    }

    private static int getVariantOrdNum(ClickHouseColumn column, ClickHouseDataType dataType) {
        for (int i = 0; i < column.getNestedColumns().size(); i++) {
            if (column.getNestedColumns().get(i).getDataType() == dataType) {
                return i;
            }
        }

        throw new IllegalArgumentException("No nested variant type found for " + dataType);
    }

    @Test(groups = {"unit"}, dataProvider = "testJSONBinaryFormat_dp")
    public void testJSONBinaryFormat(String jsonDef, int params, List<String> predefinedPaths) throws Exception {
        ClickHouseColumn column = ClickHouseColumn.of("v", jsonDef);
        Assert.assertEquals(column.getNestedColumns().size(), predefinedPaths.size(), "predefined paths count mismatch");
        Assert.assertEquals(column.getParameters().size(), params, "parameters count mismatch");
    }

    @DataProvider
    public Object[][] testJSONBinaryFormat_dp() {

        return new Object[][] {
                {"JSON", 0, Collections.emptyList()},
                {"JSON()", 0, Collections.emptyList()},
                {"JSON(stat.name String, count Int32)", 0, Arrays.asList("stat.name", "count")},
                {"JSON(stat.name String, `comments` String)", 0,  Arrays.asList("stat.name", "comments")},
                {"JSON(max_dynamic_paths=3, stat.name String, count Int8, SKIP alt_count)", 1,  Arrays.asList("stat.name", "count")},
                {"JSON(max_dynamic_paths=3, stat.name String, SKIP REGEXP '^-.*')", 1,  Arrays.asList("stat.name")},
                {"JSON(max_dynamic_paths=3,SKIP REGEXP '^-.*',SKIP ff,   flags Array(Array(Array(Int8))), SKIP alt_count)", 1, Arrays.asList("flags")},
                {"JSON(max_dynamic_types=3,max_dynamic_paths=3, SKIP REGEXP '^-.*',SKIP ff,   flags Array(Array(Array(Int8))), SKIP alt_count)", 2, Arrays.asList("flags")},
        };
    }

    @Test(groups = { "unit" }, dataProvider = "jsonElementProvider")
    public void testJSONElementInContainer(String typeName, String[] expectedElementTypes) {
        ClickHouseColumn column = ClickHouseColumn.of("v", typeName);

        Assert.assertEquals(column.getOriginalTypeName(), typeName);
        assertElementTypes(column, expectedElementTypes);
    }

    @Test(groups = { "unit" })
    public void testJSONElementInNestedContainer() {
        ClickHouseColumn tuple = ClickHouseColumn.of("v", "Tuple(Tuple(JSON, FixedString(3)), Int32)");
        assertElementTypes(tuple, "Tuple(JSON, FixedString(3))", "Int32");
        assertElementTypes(tuple.getNestedColumns().get(0), "JSON", "FixedString(3)");

        ClickHouseColumn map = ClickHouseColumn.of("v", "Map(String, Tuple(JSON, Decimal(10, 2)))");
        assertElementTypes(map, "String", "Tuple(JSON, Decimal(10, 2))");
        assertElementTypes(map.getValueInfo(), "JSON", "Decimal(10, 2)");

        ClickHouseColumn array = ClickHouseColumn.of("v", "Array(Tuple(JSON, FixedString(3)))");
        assertElementTypes(array.getArrayBaseColumn(), "JSON", "FixedString(3)");

        ClickHouseColumn json = ClickHouseColumn.of("v", "JSON(a JSON, b FixedString(3))");
        Assert.assertEquals(json.getJsonPredefinedPaths().keySet(), new HashSet<>(Arrays.asList("a", "b")));
    }

    @Test(groups = { "unit" })
    public void testJSONColumnInColumnList() {
        List<ClickHouseColumn> columns = ClickHouseColumn.parse("a JSON, b FixedString(3)");

        Assert.assertEquals(columns.size(), 2);
        Assert.assertEquals(columns.get(0).getColumnName(), "a");
        Assert.assertEquals(columns.get(0).getDataType(), ClickHouseDataType.JSON);
        Assert.assertEquals(columns.get(1).getColumnName(), "b");
        Assert.assertEquals(columns.get(1).getDataType(), ClickHouseDataType.FixedString);
    }

    private static void assertElementTypes(ClickHouseColumn column, String... expectedElementTypes) {
        List<ClickHouseColumn> nestedColumns = column.getNestedColumns();
        Assert.assertEquals(nestedColumns.size(), expectedElementTypes.length,
                "element count mismatch for " + column.getOriginalTypeName());
        for (int i = 0; i < expectedElementTypes.length; i++) {
            Assert.assertEquals(nestedColumns.get(i).getOriginalTypeName(), expectedElementTypes[i]);
        }
    }

    @DataProvider(name = "jsonElementProvider")
    private static Object[][] jsonElementProvider() {
        return new Object[][] {
                // a parameter list belongs to JSON only when it immediately follows the keyword
                { "Tuple(JSON, FixedString(3))", new String[] { "JSON", "FixedString(3)" } },
                { "Tuple(JSON, Decimal(10, 2))", new String[] { "JSON", "Decimal(10, 2)" } },
                { "Tuple(JSON, FixedString(3), Int32)", new String[] { "JSON", "FixedString(3)", "Int32" } },
                { "Tuple(Int32, JSON, FixedString(3))", new String[] { "Int32", "JSON", "FixedString(3)" } },
                { "Tuple(j JSON, s FixedString(3))", new String[] { "JSON", "FixedString(3)" } },
                { "Tuple(JSON(max_dynamic_paths=8), FixedString(3))",
                        new String[] { "JSON(max_dynamic_paths=8)", "FixedString(3)" } },
                { "Tuple(JSON(a String), Decimal(10, 2))", new String[] { "JSON(a String)", "Decimal(10, 2)" } },
                { "Nested(a JSON, b FixedString(3))", new String[] { "JSON", "FixedString(3)" } },
                // unaffected shapes: JSON last, or followed by a type without parameters
                { "Tuple(Int32, JSON)", new String[] { "Int32", "JSON" } },
                { "Tuple(JSON, Int32)", new String[] { "JSON", "Int32" } },
                { "Tuple(JSON(max_dynamic_paths=8), Int32)",
                        new String[] { "JSON(max_dynamic_paths=8)", "Int32" } },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "jsonParametersProvider")
    public void testJSONElementKeepsOwnParameters(String typeName, int parameters, List<String> predefinedPaths) {
        ClickHouseColumn jsonColumn = ClickHouseColumn.of("v", typeName).getNestedColumns().get(0);

        Assert.assertEquals(jsonColumn.getDataType(), ClickHouseDataType.JSON);
        Assert.assertEquals(jsonColumn.getParameters().size(), parameters, "parameters count mismatch");
        Assert.assertEquals(jsonColumn.getNestedColumns().size(), predefinedPaths.size(),
                "predefined paths count mismatch");
        for (String path : predefinedPaths) {
            Assert.assertNotNull(jsonColumn.getJsonPredefinedPaths().get(path), "missing predefined path: " + path);
        }
    }

    @DataProvider(name = "jsonParametersProvider")
    private static Object[][] jsonParametersProvider() {
        return new Object[][] {
                { "Tuple(JSON, FixedString(3))", 0, Collections.emptyList() },
                { "Tuple(JSON(), FixedString(3))", 0, Collections.emptyList() },
                { "Tuple(JSON(stat.name String, count Int32), FixedString(3))", 0,
                        Arrays.asList("stat.name", "count") },
                { "Tuple(JSON(max_dynamic_paths=3, stat.name String, SKIP alt_count), Decimal(10, 2))", 1,
                        Arrays.asList("stat.name") },
                { "Tuple(JSON (stat.name String), FixedString(3))", 0, Arrays.asList("stat.name") },
        };
    }

    @DataProvider(name = "qbitTypesProvider")
    private static Object[][] qbitTypesProvider() {
        return new Object[][] {
                // typeName, elementType, dimension (see https://clickhouse.com/docs/sql-reference/data-types/qbit)
                { "QBit(Int8, 8)", ClickHouseDataType.Int8, 8 },
                { "QBit(BFloat16, 4)", ClickHouseDataType.BFloat16, 4 },
                { "QBit(Float32, 16)", ClickHouseDataType.Float32, 16 },
                { "QBit(Float64, 1536)", ClickHouseDataType.Float64, 1536 },
                { "QBit(Float32, 4096)", ClickHouseDataType.Float32, 4096 },
                // optional stride (3rd parameter); the dimension is still the 2nd parameter
                { "QBit(BFloat16, 4096, 1024)", ClickHouseDataType.BFloat16, 4096 },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "qbitTypesProvider")
    public void testParseQBit(String typeName, ClickHouseDataType elementType, int dimension) {
        ClickHouseColumn column = ClickHouseColumn.of("vec", typeName);
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.QBit);
        Assert.assertEquals(column.getOriginalTypeName(), typeName);
        // QBit(element_type, dimension) is a one-level array of its element type on the wire.
        Assert.assertEquals(column.getArrayNestedLevel(), 1);
        Assert.assertNotNull(column.getArrayBaseColumn());
        Assert.assertEquals(column.getArrayBaseColumn().getDataType(), elementType);
        Assert.assertEquals(column.getNestedColumns().size(), 1);
        Assert.assertEquals(column.getNestedColumns().get(0).getDataType(), elementType);
        // The fixed vector dimension is retained as the column precision.
        Assert.assertEquals(column.getPrecision(), dimension);
    }

    @Test(groups = { "unit" }, expectedExceptions = IllegalArgumentException.class)
    public void testParseQBitRequiresDimension() {
        ClickHouseColumn.of("vec", "QBit(Float32)");
    }

    @Test(groups = { "unit" }, expectedExceptions = IllegalArgumentException.class)
    public void testParseQBitRejectsTooManyParameters() {
        ClickHouseColumn.of("vec", "QBit(Float32, 8, 8, 8)");
    }

    @Test(groups = { "unit" })
    public void testParseQBitAllowsUndocumentedElementType() {
        // An element type outside the documented set is warned about, not rejected, so that a
        // newer server-side element type keeps parsing without a client code change.
        ClickHouseColumn column = ClickHouseColumn.of("vec", "QBit(Int16, 4)");
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.QBit);
        Assert.assertNotNull(column.getArrayBaseColumn());
        Assert.assertEquals(column.getArrayBaseColumn().getDataType(), ClickHouseDataType.Int16);
        Assert.assertEquals(column.getPrecision(), 4);
    }

    @DataProvider(name = "equalColumnDefinitions")
    private static Object[][] equalColumnDefinitions() {
        return new Object[][] {
                { "Int16" },
                { "Nullable(Int16)" },
                { "LowCardinality(String)" },
                { "Array(Nullable(Int8))" },
                { "Map(String, Tuple(a Int32, b String))" },
                { "Enum8('a' = 1, 'b' = 2)" },
                { "AggregateFunction(max, UInt64)" },
                { "DateTime64(3, 'UTC')" },
                { "JSON(a String)" },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "equalColumnDefinitions")
    public void testEqualsAndHashCodeForEquivalentColumns(String definition) {
        ClickHouseColumn first = ClickHouseColumn.of("v", definition);
        ClickHouseColumn second = ClickHouseColumn.of("v", definition);
        ClickHouseColumn third = ClickHouseColumn.of("v", definition);

        Assert.assertNotSame(first, second);
        Assert.assertTrue(first.equals(first));
        Assert.assertTrue(first.equals(second));
        Assert.assertTrue(second.equals(first));
        Assert.assertTrue(second.equals(third));
        Assert.assertTrue(first.equals(third));
        Assert.assertEquals(first.hashCode(), second.hashCode());
        Assert.assertEquals(second.hashCode(), third.hashCode());
        Assert.assertEquals(first.hashCode(), first.hashCode());
        Assert.assertEquals(new HashSet<>(Arrays.asList(first, second, third)).size(), 1);
    }

    @DataProvider(name = "differentColumnDefinitions")
    private static Object[][] differentColumnDefinitions() {
        return new Object[][] {
                { "v", "Int16", "w", "Int16" },
                { "v", "Int16", "v", "UInt16" },
                { "v", "Int8", "v", "TINYINT SIGNED" },
                { "v", "Int16", "v", "Nullable(Int16)" },
                { "v", "String", "v", "LowCardinality(String)" },
                { "v", "Array(Int8)", "v", "Array(Array(Int8))" },
                { "v", "Tuple(a Int8, b String)", "v", "Tuple(a Int8, c String)" },
                { "v", "DateTime64(3, 'UTC')", "v", "DateTime64(3, 'Europe/Berlin')" },
                { "v", "Enum8('a' = 1)", "v", "Enum8('a' = 2)" },
                { "v", "AggregateFunction(max, UInt64)", "v", "AggregateFunction(min, UInt64)" },
                { "v", "JSON(a String)", "v", "JSON(b String)" },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "differentColumnDefinitions")
    public void testEqualsRejectsDifferentColumns(String leftName, String leftType, String rightName, String rightType) {
        ClickHouseColumn left = ClickHouseColumn.of(leftName, leftType);
        ClickHouseColumn right = ClickHouseColumn.of(rightName, rightType);

        Assert.assertFalse(left.equals(right));
        Assert.assertFalse(right.equals(left));
    }

    @Test(groups = { "unit" })
    public void testEqualsRejectsNullAndOtherClasses() {
        ClickHouseColumn column = ClickHouseColumn.of("v", "Int16");
        Assert.assertFalse(column.equals(null));
        Assert.assertFalse(column.equals("v Int16"));
    }

    @DataProvider(name = "differentColumnMetadata")
    private static Object[][] differentColumnMetadata() {
        return new Object[][] {
                { "precision", ClickHouseColumn.of("v", ClickHouseDataType.Int16, false, 5, 0),
                        ClickHouseColumn.of("v", ClickHouseDataType.Int16, false, 6, 0) },
                { "scale", ClickHouseColumn.of("v", ClickHouseDataType.Decimal64, false, 18, 2),
                        ClickHouseColumn.of("v", ClickHouseDataType.Decimal64, false, 18, 3) },
                { "nullable", ClickHouseColumn.of("v", ClickHouseDataType.Int16, false, 5, 0),
                        ClickHouseColumn.of("v", ClickHouseDataType.Int16, true, 5, 0) },
                { "low cardinality", ClickHouseColumn.of("v", ClickHouseDataType.String, false, false),
                        ClickHouseColumn.of("v", ClickHouseDataType.String, false, true) },
                { "parameters", ClickHouseColumn.of("v", ClickHouseDataType.Dynamic, false, false, "max_types=2"),
                        ClickHouseColumn.of("v", ClickHouseDataType.Dynamic, false, false, "max_types=3") },
                { "nested columns", ClickHouseColumn.tuple("v", false, ClickHouseColumn.of("a", "Int8")),
                        ClickHouseColumn.tuple("v", false, ClickHouseColumn.of("b", "Int8")) },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "differentColumnMetadata")
    public void testEqualsIncludesMetadata(String attribute, ClickHouseColumn left, ClickHouseColumn right) {
        Assert.assertFalse(left.equals(right), attribute);
        Assert.assertFalse(right.equals(left), attribute);
    }

    @Test(groups = { "unit" })
    public void testEqualsIncludesColumnPosition() {
        ClickHouseColumn first = ClickHouseColumn.of("v", "Int16");
        ClickHouseColumn differentCount = ClickHouseColumn.of("v", "Int16");
        differentCount.setColumnIndex(0, 2);
        Assert.assertFalse(first.equals(differentCount));
        Assert.assertFalse(differentCount.equals(first));
        Assert.assertFalse(differentCount.isLastColumn());

        ClickHouseColumn differentIndex = ClickHouseColumn.of("v", "Int16");
        differentIndex.setColumnIndex(1, 2);
        Assert.assertFalse(differentCount.equals(differentIndex));
        Assert.assertFalse(differentIndex.equals(differentCount));
        Assert.assertTrue(differentIndex.isLastColumn());
    }

    @Test(groups = { "unit" })
    public void testHashCodeForEqualPositionedColumns() {
        ClickHouseColumn first = ClickHouseColumn.of("v", "Array(Int16)");
        ClickHouseColumn second = ClickHouseColumn.of("v", "Array(Int16)");
        first.setColumnIndex(1, 3);
        second.setColumnIndex(1, 3);

        Assert.assertEquals(first, second);
        Assert.assertEquals(first.hashCode(), second.hashCode());
    }

    @Test(groups = { "unit" })
    public void testScalarFactories() {
        ClickHouseColumn sized = ClickHouseColumn.of("n", ClickHouseDataType.UInt16, true, 5, 2);
        Assert.assertEquals(sized.getColumnName(), "n");
        Assert.assertEquals(sized.getOriginalTypeName(), "UInt16");
        Assert.assertEquals(sized.getDataType(), ClickHouseDataType.UInt16);
        Assert.assertTrue(sized.isNullable());
        Assert.assertEquals(sized.getPrecision(), 5);
        Assert.assertEquals(sized.getScale(), 2);

        ClickHouseColumn parameterized = ClickHouseColumn.of("d", ClickHouseDataType.Decimal64,
                false, false, "3");
        Assert.assertEquals(parameterized.getDataType(), ClickHouseDataType.Decimal64);
        Assert.assertEquals(parameterized.getParameters(), Collections.singletonList("3"));
        Assert.assertEquals(parameterized.getScale(), 3);
        Assert.assertFalse(parameterized.isLowCardinality());

        ClickHouseColumn lowCardinality = ClickHouseColumn.of("s", ClickHouseDataType.String,
                false, true);
        Assert.assertTrue(lowCardinality.isLowCardinality());
        Assert.assertEquals(lowCardinality.getColumnName(), "s");

        Assert.assertEquals(ClickHouseColumn.of(ClickHouseDataType.Int16).getDataType(),
                ClickHouseDataType.Int16);
        Assert.assertFalse(ClickHouseColumn.of(ClickHouseDataType.Int16).isNullable());
        Assert.assertTrue(ClickHouseColumn.of(ClickHouseDataType.Int16, true).isNullable());
        Assert.assertTrue(ClickHouseColumn.nullable(ClickHouseDataType.Int16).isNullable());
        Assert.assertEquals(ClickHouseColumn.string().getDataType(), ClickHouseDataType.String);
        Assert.assertFalse(ClickHouseColumn.string().isNullable());
        Assert.assertTrue(ClickHouseColumn.string(true).isNullable());
    }

    @Test(groups = { "unit" })
    public void testContainerFactories() {
        ClickHouseColumn element = ClickHouseColumn.of("", "Int8");
        ClickHouseColumn array = ClickHouseColumn.array("v", false, element);
        Assert.assertTrue(array.isArray());
        Assert.assertEquals(array.getArrayNestedLevel(), 1);
        Assert.assertSame(array.getArrayBaseColumn(), element);
        Assert.assertSame(array.getNestedColumns().get(0), element);

        ClickHouseColumn typedArray = ClickHouseColumn.of("v", ClickHouseDataType.Array, false, element);
        Assert.assertEquals(typedArray, array);

        ClickHouseColumn map = ClickHouseColumn.map("v", false, ClickHouseDataType.String, element);
        Assert.assertTrue(map.isMap());
        Assert.assertEquals(map.getKeyInfo().getDataType(), ClickHouseDataType.String);
        Assert.assertSame(map.getValueInfo(), element);

        ClickHouseColumn tuple = ClickHouseColumn.tuple("v", true, element,
                ClickHouseColumn.of("", "String"));
        Assert.assertTrue(tuple.isTuple());
        Assert.assertTrue(tuple.isNullable());
        Assert.assertSame(tuple.getNestedColumns().get(0), element);
        Assert.assertEquals(tuple.getNestedColumns().get(1).getDataType(), ClickHouseDataType.String);
    }

    @Test(groups = { "unit" })
    public void testStringFactoryRejectsNullArguments() {
        Assert.assertThrows(IllegalArgumentException.class, () -> ClickHouseColumn.of(null, "Int8"));
        Assert.assertThrows(IllegalArgumentException.class, () -> ClickHouseColumn.of("v", (String) null));
    }

    @Test(groups = { "unit" })
    public void testQBitFactoryRequiresElementAndDimension() {
        Assert.assertThrows(IllegalArgumentException.class,
                () -> ClickHouseColumn.of("v", ClickHouseDataType.QBit, false, false));
        Assert.assertThrows(IllegalArgumentException.class,
                () -> ClickHouseColumn.of("v", ClickHouseDataType.QBit, false, false, "Float32"));
    }

    @Test(groups = { "unit" })
    public void testArrayLevelAtMaximum() {
        ClickHouseColumn column = ClickHouseColumn.of("item", ClickHouseDataType.Int8, false, false);
        for (int i = 0; i < 255; i++) {
            column = ClickHouseColumn.array("v", false, column);
        }

        Assert.assertEquals(column.getArrayNestedLevel(), 255);
        Assert.assertEquals(column.getArrayBaseColumn().getDataType(), ClickHouseDataType.Int8);
    }

    @DataProvider(name = "defaultMetadata")
    private static Object[][] defaultMetadata() {
        return new Object[][] {
                { ClickHouseColumn.DefaultValue.DEFAULT, "1 + 2" },
                { ClickHouseColumn.DefaultValue.MATERIALIZED, "id * 2" },
                { ClickHouseColumn.DefaultValue.ALIAS, "lower(name)" },
                { ClickHouseColumn.DefaultValue.EPHEMERAL, "defaultValueOfTypeName('String')" },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "defaultMetadata")
    public void testDefaultMetadataSetters(ClickHouseColumn.DefaultValue kind, String expression) {
        ClickHouseColumn column = ClickHouseColumn.of("v", "String");
        Assert.assertFalse(column.hasDefault());
        Assert.assertNull(column.getDefaultValue());
        Assert.assertNull(column.getDefaultExpression());

        column.setHasDefault(true);
        column.setDefaultValue(kind);
        column.setDefaultExpression(expression);
        Assert.assertTrue(column.hasDefault());
        Assert.assertEquals(column.getDefaultValue(), kind);
        Assert.assertEquals(column.getDefaultExpression(), expression);
        Assert.assertEquals(column.getOriginalTypeName(), "String");

        column.setHasDefault(false);
        column.setDefaultValue(null);
        column.setDefaultExpression(null);
        Assert.assertFalse(column.hasDefault());
        Assert.assertNull(column.getDefaultValue());
        Assert.assertNull(column.getDefaultExpression());
    }

    @Test(groups = { "unit" })
    public void testDisableLowCardinality() {
        ClickHouseColumn column = ClickHouseColumn.of("v", "LowCardinality(String)");
        Assert.assertTrue(column.isLowCardinality());
        Assert.assertFalse(column.isLowCardinalityDisabled());

        column.disableLowCardinality();
        Assert.assertFalse(column.isLowCardinality());
        Assert.assertTrue(column.isLowCardinalityDisabled());
        column.disableLowCardinality();
        Assert.assertFalse(column.isLowCardinality());
        Assert.assertEquals(column.getDataType(), ClickHouseDataType.String);
    }

    @DataProvider(name = "timeZoneOrDefault")
    private static Object[][] timeZoneOrDefault() {
        return new Object[][] {
                { "DateTime64(3, 'UTC')", "UTC", true },
                { "DateTime64(3)", "Europe/Berlin", false },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "timeZoneOrDefault")
    public void testTimeZoneOrDefault(String definition, String expectedId, boolean hasColumnTimeZone) {
        ClickHouseColumn column = ClickHouseColumn.of("v", definition);
        TimeZone fallback = TimeZone.getTimeZone("Europe/Berlin");
        TimeZone resolved = column.getTimeZoneOrDefault(fallback);

        Assert.assertEquals(column.hasTimeZone(), hasColumnTimeZone);
        Assert.assertEquals(resolved.getID(), expectedId);
        Assert.assertSame(resolved, hasColumnTimeZone ? column.getTimeZone() : fallback);
        Assert.assertSame(column.getTimeZoneOrDefault(null), hasColumnTimeZone ? column.getTimeZone() : null);
    }

    @DataProvider(name = "nestedTypeFlags")
    private static Object[][] nestedTypeFlags() {
        return new Object[][] {
                { "Array(Int8)", true },
                { "Map(String, Int8)", true },
                { "Tuple(Int8)", true },
                { "Nested(a Int8)", true },
                { "Variant(Int8, String)", true },
                { "JSON", true },
                { "Geometry", true },
                { "Int8", false },
                { "Nullable(Int8)", false },
                { "QBit(Float32, 8)", false },
        };
    }

    @Test(groups = { "unit" }, dataProvider = "nestedTypeFlags")
    public void testIsNestedType(String definition, boolean expected) {
        Assert.assertEquals(ClickHouseColumn.of("v", definition).isNestedType(), expected);
    }
}
