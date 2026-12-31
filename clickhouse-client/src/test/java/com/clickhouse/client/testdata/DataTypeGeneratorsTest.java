package com.clickhouse.client.testdata;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Inet6Address;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.Period;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

import static com.clickhouse.client.testdata.DataTypeGenerators.*;

public class DataTypeGeneratorsTest {

    @DataProvider
    public Object[][] sqlLiterals() throws Exception {
        byte[] mapped = new byte[16];
        mapped[10] = (byte) 0xFF;
        mapped[11] = (byte) 0xFF;
        mapped[12] = 127;
        mapped[15] = 1;
        Map<String, Object> mapValue = new LinkedHashMap<>();
        mapValue.put("k", Arrays.asList((short) 1, (short) 2));
        return new Object[][] {
                {string(), "it's \\ \n", "'it\\'s \\\\ \\x0A'"},
                {binaryString(), new byte[] {0, (byte) 0xFF}, "'\\x00\\xFF'"},
                {fixedString(3), "a\0\0", "'a\\x00\\x00'"},
                {float64(), Double.NaN, "reinterpretAsFloat64(toUInt64(9221120237041090560))"},
                {float32(), Float.NEGATIVE_INFINITY, "reinterpretAsFloat32(toUInt32(4286578688))"},
                {float32(), -0f, "reinterpretAsFloat32(toUInt32(2147483648))"},
                {float64(), -Double.MIN_VALUE, "reinterpretAsFloat64(toUInt64(9223372036854775809))"},
                {decimal(10, 3), new BigDecimal("-1.500"), "-1.500"},
                {uint256(), BigInteger.ONE.shiftLeft(256).subtract(BigInteger.ONE), BigInteger.ONE.shiftLeft(256).subtract(BigInteger.ONE).toString()},
                {date32(), LocalDate.of(1900, 1, 1), "'1900-01-01'"},
                {time64(3), Duration.ofSeconds(3723, 400_000_000).negated(), "'-01:02:03.400'"},
                {time(), Duration.ofSeconds(999 * 3600 + 59 * 60 + 59), "'999:59:59'"},
                {dateTime("Asia/Tokyo"), Instant.ofEpochSecond(1).atZone(ZoneId.of("Asia/Tokyo")), "1"},
                {dateTime64(6, "Asia/Tokyo"), Instant.parse("1900-01-01T00:00:00.000001Z").atZone(ZoneId.of("Asia/Tokyo")),
                        "toDateTime64('1900-01-01 00:00:00.000001', 6, 'UTC')"},
                {ipv6(), Inet6Address.getByAddress(null, mapped, -1), "'::ffff:127.0.0.1'"},
                {enum8(), "quote'", "'quote\\''"},
                {enumeration("Enum16", Collections.singletonMap("a", -1000), true), "a", "-1000"},
                {interval("Quarter"), Period.ofMonths(6), "toIntervalQuarter(2)"},
                {interval("Microsecond"), Duration.ofNanos(-5000), "toIntervalMicrosecond(-5)"},
                {polygon(), new double[][][] {{{1, 0}}},
                        "[[(reinterpretAsFloat64(toUInt64(4607182418800017408)), reinterpretAsFloat64(toUInt64(0)))]]"},
                {nullable(int32()), null, "NULL"},
                {array(nullable(string())), Arrays.asList("a", null), "['a', NULL]"},
                {tuple(int8()), Collections.singletonList((byte) 1), "tuple(1)"},
                {tuple(bool(), uuid()), Arrays.asList(true, new UUID(0, 1)),
                        "(true, '00000000-0000-0000-0000-000000000001')"},
                {map(string(), array(uint8())), mapValue, "map('k', [1, 2])"},
                {variant(int8(), string()), new VariantValue(string(), "a"), "'a'"},
                {variant(int8(), string()), null, "NULL"},
                {qbit(int8(), 3), Arrays.asList((byte) 1, (byte) -2, (byte) 3), "[1, -2, 3]"},
                {qbit(bfloat16(), 2), Arrays.asList(1f, -0f),
                        "[reinterpretAsFloat32(toUInt32(1065353216)), reinterpretAsFloat32(toUInt32(2147483648))]"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "sqlLiterals")
    public void testSqlLiteral(DataTypeGenerator generator, Object value, String expected) {
        Assert.assertEquals(generator.toSqlLiteral(value), expected);
    }

    /**
     * Expected values are the output of ClickHouse 26.10 for {@code SELECT ... FORMAT TSV}.
     */
    @DataProvider
    public Object[][] tsvValues() throws Exception {
        byte[] compatible = new byte[16];
        compatible[12] = 127;
        compatible[15] = 1;
        Map<String, Object> mapValue = new LinkedHashMap<>();
        mapValue.put("k", Arrays.asList((short) 1, (short) 2));
        return new Object[][] {
                {float64(), -0d, "-0", "-0"},
                {float64(), 1e20, "100000000000000000000", "100000000000000000000"},
                {float64(), 1e21, "1e21", "1e21"},
                {float64(), 1e-5, "0.00001", "0.00001"},
                {float64(), 1e-7, "1e-7", "1e-7"},
                {float64(), 0.1 + 0.2, "0.30000000000000004", "0.30000000000000004"},
                {float64(), Double.MIN_VALUE, "5e-324", "5e-324"},
                {float64(), 9.223372036854776e18, "9223372036854776000", "9223372036854776000"},
                {float64(), Double.NEGATIVE_INFINITY, "-inf", "-inf"},
                {float32(), Float.MAX_VALUE, "3.4028235e38", "3.4028235e38"},
                {float32(), 0.1f, "0.1", "0.1"},
                {float32(), Float.MIN_VALUE, "1e-45", "1e-45"},
                {decimal(10, 3), new BigDecimal("1.500"), "1.5", "1.5"},
                {decimal(10, 3), new BigDecimal("0.000"), "0", "0"},
                {decimal(76, 2), new BigDecimal("-99.00"), "-99", "-99"},
                {string(), "a\tb\nc\\d'e\0f\u0001\b\f\r", "a\\tb\\nc\\\\d\\'e\\0f\u0001\\b\\f\\r",
                        "'a\\tb\\nc\\\\d\\'e\\0f\u0001\\b\\f\\r'"},
                {string(), "ж", "Ð¶", "'Ð¶'"},
                {binaryString(), new byte[] {(byte) 0xFF, 0}, "ÿ\\0", "'ÿ\\0'"},
                {fixedString(3), "a\0\0", "a\\0\\0", "'a\\0\\0'"},
                {time(), Duration.ofSeconds(-3723), "-01:02:03", "'-01:02:03'"},
                {time64(9), Duration.ofNanos(-1), "-00:00:00.000000001", "'-00:00:00.000000001'"},
                {dateTime("UTC"), Instant.EPOCH.atZone(ZoneId.of("UTC")), "1970-01-01 00:00:00",
                        "'1970-01-01 00:00:00'"},
                {dateTime64(3, "Asia/Kolkata"), Instant.parse("1900-01-01T00:00:00.5Z").atZone(ZoneId.of("Asia/Kolkata")),
                        "1900-01-01 05:21:10.500", "'1900-01-01 05:21:10.500'"},
                {ipv6(), Inet6Address.getByAddress(null, new byte[16], -1), "::", "'::'"},
                {ipv6(), Inet6Address.getByAddress(null, compatible, -1), "::127.0.0.1", "'::127.0.0.1'"},
                {ipv6(), Inet6Address.getByName("1:0:0:2::3"), "1:0:0:2::3", "'1:0:0:2::3'"},
                {ipv6(), Inet6Address.getByName("1:0:2:3:4:5:6:7"), "1:0:2:3:4:5:6:7", "'1:0:2:3:4:5:6:7'"},
                {ipv6(), Inet6Address.getByName("ABCD::"), "abcd::", "'abcd::'"},
                {uuid(), new UUID(0, 0xABCD), "00000000-0000-0000-0000-00000000abcd",
                        "'00000000-0000-0000-0000-00000000abcd'"},
                {enum8(), "quote'", "quote\\'", "'quote\\''"},
                {interval("Quarter"), Period.ofMonths(-6), "-2", "-2"},
                {nothing(), null, "\\N", "NULL"},
                {point(), new double[] {1.5, -0.0}, "(1.5,-0)", "(1.5,-0)"},
                {nullable(int32()), null, "\\N", "NULL"},
                {lowCardinality(nullable(string())), "x", "x", "'x'"},
                {array(nullable(string())), Arrays.asList("a\t'", null), "['a\\t\\'',NULL]", "['a\\t\\'',NULL]"},
                {tuple(int8()), Collections.singletonList((byte) 1), "(1)", "(1)"},
                {tuple(bool(), date()), Arrays.asList(true, LocalDate.of(2020, 1, 1)), "(true,'2020-01-01')",
                        "(true,'2020-01-01')"},
                {map(string(), array(uint8())), mapValue, "{'k':[1,2]}", "{'k':[1,2]}"},
                {variant(int8(), string()), new VariantValue(string(), "a\t"), "a\\t", "'a\\t'"},
                {variant(int8(), date()), new VariantValue(date(), LocalDate.of(2020, 1, 1)), "2020-01-01",
                        "'2020-01-01'"},
                {ambiguousVariant(int8(), int16()), new VariantValue(int8(), (byte) -1), "-1", "-1"},
                {variant(int8(), string()), null, "\\N", "NULL"},
                {qbit(float64(), 3), Arrays.asList(1.5, -0d, Double.NaN), "[1.5,-0,nan]", "[1.5,-0,nan]"},
                {qbit(bfloat16(), 2), Arrays.asList(Float.intBitsToFloat(0x7F7F0000), 3.140625f),
                        "[3.3895314e38,3.140625]", "[3.3895314e38,3.140625]"},
                {nullable(qbit(float32(), 2)), null, "\\N", "NULL"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "tsvValues")
    public void testTsv(DataTypeGenerator generator, Object value, String expectedTsv, String expectedQuoted) {
        Assert.assertEquals(generator.toTsv(value), expectedTsv);
        Assert.assertEquals(generator.toQuotedText(value), expectedQuoted);
    }

    @DataProvider
    public Object[][] typeNames() {
        Map<String, DataTypeGenerator> fields = new LinkedHashMap<>();
        fields.put("a.b", int32());
        fields.put("we`ird", lowCardinality(string()));
        return new Object[][] {
                {decimal(76, 38), "Decimal(76, 38)"},
                {dateTime64(9, "America/New_York"), "DateTime64(9, 'America/New_York')"},
                {enumeration("Enum8", Collections.singletonMap("a'b", 1), false), "Enum8('a\\'b' = 1)"},
                {enum8Single(), "Enum8('only' = 42)"},
                {enum8Unsorted(), "Enum8('max' = 127, 'min' = -128, 'zero' = 0, 'positive' = 1, 'negative' = -1, "
                        + "'near_max' = 126, 'near_min' = -127)"},
                {map(lowCardinality(string()), nullable(ipv4())), "Map(LowCardinality(String), Nullable(IPv4))"},
                {array(array(nothing())), "Array(Array(Nullable(Nothing)))"},
                {namedTuple(fields), "Tuple(`a.b` Int32, `we\\`ird` LowCardinality(String))"},
                {nested(fields), "Nested(`a.b` Int32, `we\\`ird` LowCardinality(String))"},
                {variant(uuid(), array(string())), "Variant(UUID, Array(String))"},
                {ambiguousVariant(int32(), lowCardinality(string()), string()),
                        "Variant(Int32, LowCardinality(String), String)"},
                {qbit(float32(), 16, 8), "QBit(Float32, 16, 8)"},
                {array(nullable(qbit(bfloat16(), 4))), "Array(Nullable(QBit(BFloat16, 4)))"},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "typeNames")
    public void testTypeName(DataTypeGenerator generator, String expected) {
        Assert.assertEquals(generator.getType(), expected);
    }

    @DataProvider
    public Object[][] expectedValues() {
        long maxTime = 999 * 3600 + 59 * 60 + 59;
        return new Object[][] {
                {uint8(), new Object[] {(short) 0, (short) 255}},
                {int16(), new Object[] {Short.MIN_VALUE, (short) -1, Short.MAX_VALUE}},
                {uint32(), new Object[] {0L, 4294967295L, 2147483648L}},
                {int64(), new Object[] {Long.MIN_VALUE, Long.MAX_VALUE, 0L, -1L, 4294967296L}},
                {uint256(), new Object[] {BigInteger.ZERO, BigInteger.ONE.shiftLeft(256).subtract(BigInteger.ONE)}},
                {float32(), new Object[] {Float.NaN, -0f, Float.MIN_VALUE, Float.MAX_VALUE}},
                {decimal(5, 2), new Object[] {new BigDecimal("999.99"), new BigDecimal("-999.99"), new BigDecimal("0.01")}},
                {decimal(3, 3), new Object[] {new BigDecimal("0.999"), new BigDecimal("-0.001")}},
                {fixedString(3), new Object[] {"a\0\0", "\0\0\0", "Cli"}},
                {date(), new Object[] {LocalDate.of(1970, 1, 1), LocalDate.of(1972, 2, 29), LocalDate.of(2149, 6, 6)}},
                {date32(), new Object[] {LocalDate.of(1900, 1, 1), LocalDate.of(1969, 12, 31), LocalDate.of(2299, 12, 31)}},
                {time(), new Object[] {Duration.ofSeconds(-maxTime), Duration.ofSeconds(maxTime), Duration.ofSeconds(-1)}},
                {time64(9), new Object[] {Duration.ofSeconds(maxTime, 999_999_999), Duration.ofNanos(-1)}},
                {dateTime("UTC"), new Object[] {Instant.EPOCH.atZone(ZoneId.of("UTC")),
                        Instant.ofEpochSecond(4294967295L).atZone(ZoneId.of("UTC"))}},
                {dateTime("America/New_York"), new Object[] {
                        Instant.parse("2021-03-14T07:00:00Z").atZone(ZoneId.of("America/New_York")),
                        Instant.parse("2021-11-07T06:00:00Z").atZone(ZoneId.of("America/New_York"))}},
                {dateTime64(9, "UTC"), new Object[] {Instant.parse("1900-01-01T00:00:00Z").atZone(ZoneId.of("UTC")),
                        Instant.parse("2262-04-11T23:47:16.854775807Z").atZone(ZoneId.of("UTC"))}},
                {dateTime64(2, "UTC"), new Object[] {Instant.parse("2299-12-31T23:59:59.99Z").atZone(ZoneId.of("UTC"))}},
                {nullable(bool()), new Object[] {null, true, false}},
                {enum8(), new Object[] {"min", "v-127", "v-123", "v-64", " padded ", "a=b", "a, b", "", "zero",
                        "quote'", "v122", "v126", "max"}},
                {enum16(), new Object[] {"min", "v-32767", "v-32763", "v-129", "v-128", "v-127", "zero", "v127",
                        "v128", "v129", "v32762", "v32766", "max"}},
                {enum8Single(), new Object[] {"only"}},
                {enum8Unsorted(), new Object[] {"max", "min", "zero", "near_max", "near_min"}},
                {enum16Many(), new Object[] {"v-32768", "v-1000", "v0", "v1000", "v32767"}},
                {enumNearMax8(), new Object[] {"v1", "v126", "v127"}},
                {enumNearMax16(), new Object[] {"v-32768", "v-129", "v-128", "v127", "v128", "v32767"}},
                {array(int8()), new Object[] {Collections.emptyList(), Collections.singletonList(Byte.MIN_VALUE)}},
                {nothing(), new Object[] {null}},
                {bfloat16(), new Object[] {Float.NaN, -0f, Float.POSITIVE_INFINITY, Float.intBitsToFloat(0x7F7F0000),
                        Float.intBitsToFloat(0x00010000), Float.intBitsToFloat(0x80010000)}},
                {qbit(int8(), 5), new Object[] {Arrays.asList((byte) -128, (byte) -127, (byte) -126, (byte) -125,
                        (byte) -124), Arrays.asList((byte) 127, (byte) -128, (byte) -127, (byte) -126, (byte) -125)}},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "expectedValues")
    public void testGeneratedValues(DataTypeGenerator generator, Object[] expected) {
        List<Object> values = generator.generate(new Random(1));
        for (Object value : expected) {
            Assert.assertTrue(values.contains(value), generator + " has no value " + value);
        }
    }

    @DataProvider
    public Object[][] exhaustiveTypes() {
        return new Object[][] {{int8(), 256}, {uint8(), 256}, {int16(), 65536}, {uint16(), 65536}, {bool(), 2},
                {enum8All(), 256}, {enum16All(), 65536}};
    }

    @Test(groups = {"unit"}, dataProvider = "exhaustiveTypes")
    public void testExhaustiveTypes(DataTypeGenerator generator, int expectedSize) {
        Assert.assertEquals(new HashSet<>(generator.generate(new Random(1))).size(), expectedSize);
    }

    @Test(groups = {"unit"})
    public void testEnumVariations() {
        Assert.assertTrue(enum16Many().generate(new Random(1)).size() > 256);
        Assert.assertTrue(enumNearMax8().getType().startsWith("Enum("));
        Assert.assertEquals(enumNearMax8().generate(new Random(1)).size(), 127);
        Assert.assertTrue(enumNearMax16().getType().startsWith("Enum("));
        Assert.assertTrue(enum16All().getRequiredSettings().containsKey("max_query_size"));
        Assert.assertTrue(enum16All().getRequiredSettings().containsKey("max_ast_elements"));
    }

    @Test(groups = {"unit"})
    public void testCompositesCoverAllElementValues() {
        List<Object> elements = int8().generate(new Random(1));
        HashSet<Object> fromArrays = new HashSet<>();
        for (Object array : array(int8()).generate(new Random(1))) {
            fromArrays.addAll((List<?>) array);
        }
        HashSet<Object> fromMaps = new HashSet<>();
        for (Object value : map(int8(), bool()).generate(new Random(1))) {
            fromMaps.addAll(((Map<?, ?>) value).keySet());
        }
        Assert.assertEquals(fromArrays, new HashSet<>(elements));
        Assert.assertEquals(fromMaps, new HashSet<>(elements));
    }

    @Test(groups = {"unit"})
    public void testDataSetSql() {
        Map<String, Integer> constants = new LinkedHashMap<>();
        constants.put("a", 1);
        constants.put("b", 2);
        constants.put("c", 3);
        TestDataSet dataSet = TestDataSet.builder()
                .column("flag", bool())
                .column("e", enumeration("Enum8", constants, false))
                .build();

        Assert.assertEquals(dataSet.getCreateTableSql("t"),
                "CREATE TABLE t (id Int32, `flag` Bool, `e` Enum8('a' = 1, 'b' = 2, 'c' = 3)) ENGINE = MergeTree ORDER BY id");
        Assert.assertEquals(dataSet.getCreateTableSql("t", "c1"),
                "CREATE TABLE t ON CLUSTER `c1` (id Int32, `flag` Bool, `e` Enum8('a' = 1, 'b' = 2, 'c' = 3)) "
                        + "ENGINE = ReplicatedMergeTree ORDER BY id");
        Assert.assertEquals(dataSet.getCreateTableSql("t", null, true),
                "CREATE TABLE t (id Int32, `flag` Bool, `e` Enum8('a' = 1, 'b' = 2, 'c' = 3)) "
                        + "ENGINE = ReplicatedMergeTree ORDER BY id");
        Assert.assertEquals(dataSet.getInsertSql("t"),
                "INSERT INTO t (id, `flag`, `e`) VALUES (0, true, 'a'),\n(1, false, 'b'),\n(2, true, 'c')");
        Assert.assertEquals(dataSet.getTsv(), "0\ttrue\ta\n1\tfalse\tb\n2\ttrue\tc\n");
        Assert.assertTrue(Arrays.deepEquals(dataSet.toDataProvider(),
                new Object[][] {{0, true, "a"}, {1, false, "b"}, {2, true, "c"}}));
    }

    @Test(groups = {"unit"})
    public void testVariantValues() {
        DataTypeGenerator variant = variant(bool(), int8());
        List<Object> values = variant.generate(new Random(1));

        Assert.assertEquals(values.subList(0, 7), Arrays.asList(null, new VariantValue(bool(), true),
                new VariantValue(int8(), Byte.MIN_VALUE), new VariantValue(bool(), false),
                new VariantValue(int8(), (byte) -127), new VariantValue(int8(), (byte) -126), null));
        Assert.assertEquals(values.size(), 2 + 256 + (2 + 256 + NULL_FREQUENCY - 1) / NULL_FREQUENCY);
        Set<Object> int8Values = new HashSet<>();
        for (Object value : values) {
            if (value != null && ((VariantValue) value).getAlternative().getType().equals("Int8")) {
                int8Values.add(((VariantValue) value).getValue());
            }
        }
        Assert.assertEquals(int8Values, new HashSet<>(int8().generate(new Random(1))));
        Assert.assertEquals(variant.getInsertType(values.get(1)), "Bool");
        Assert.assertEquals(variant.getInsertType(null), "Nullable(Nothing)");
        Assert.assertEquals(variant.getRequiredSettings().get("cast_string_to_variant_use_inference"), "0");
        Assert.assertTrue(variant.getRequiredSettings().containsKey("max_query_size"));
        Assert.assertFalse(variant.getRequiredSettings().containsKey("allow_suspicious_variant_types"));
        Assert.assertEquals(ambiguousVariant(int8(), int16()).getRequiredSettings().get("allow_suspicious_variant_types"),
                "1");
        Assert.assertEquals(variant(int8(), time()).getRequiredSettings().get("enable_time_time64_type"), "1");
    }

    @Test(groups = {"unit"})
    public void testVariantDataSetSql() {
        TestDataSet dataSet = TestDataSet.of(variant(bool(), enum8Single()));
        String cast = "CAST(`value`, 'Variant(Bool, Enum8(\\'only\\' = 42))')";

        Assert.assertEquals(dataSet.getInsertSql("t"), "INSERT INTO t (id, `value`) "
                + "SELECT id, " + cast + " FROM format(Values, 'id Int32, `value` Nullable(Nothing)', '(0, NULL)')\n"
                + "UNION ALL\n"
                + "SELECT id, " + cast + " FROM format(Values, 'id Int32, `value` Bool', '(1, true), (3, false)')\n"
                + "UNION ALL\n"
                + "SELECT id, " + cast + " FROM format(Values, 'id Int32, `value` Enum8(\\'only\\' = 42)', "
                + "'(2, \\'only\\')')");
        Assert.assertEquals(dataSet.getTsv(), "0\t\\N\n1\ttrue\n2\tonly\n3\tfalse\n");
        Assert.assertEquals(TestDataSet.of(int8()).getInsertSql("t").substring(0, 46),
                "INSERT INTO t (id, `value`) VALUES (0, -128),\n");
    }

    @Test(groups = {"unit"})
    public void testDataSetIsReproducible() {
        TestDataSet dataSet = TestDataSet.builder().seed(7).column("v", float64()).column("s", string()).build();

        Assert.assertEquals(TestDataSet.builder().seed(7).column("v", float64()).column("s", string()).build()
                .getValuesClause(), dataSet.getValuesClause());
        Assert.assertNotEquals(TestDataSet.builder().seed(8).column("v", float64()).column("s", string()).build()
                .getValuesClause(), dataSet.getValuesClause());
    }

    @Test(groups = {"unit"})
    public void testDataSetRequiredSettings() {
        Map<String, DataTypeGenerator> fields = Collections.singletonMap("t", lowCardinality(nullable(time())));
        TestDataSet dataSet = TestDataSet.of(nested(fields));

        Assert.assertEquals(dataSet.getRequiredSettings().get("enable_time_time64_type"), "1");
        Assert.assertEquals(dataSet.getRequiredSettings().get("allow_suspicious_low_cardinality_types"), "1");
        Assert.assertEquals(dataSet.getRequiredSettings().get("flatten_nested"), "0");
    }

    @Test(groups = {"unit"})
    public void testInvalidUsage() {
        Assert.expectThrows(IllegalStateException.class,
                () -> TestDataSet.of(array(interval("Day"))).getCreateTableSql("t"));
        Assert.expectThrows(IllegalArgumentException.class,
                () -> TestDataSet.builder().column(TestDataSet.ID_COLUMN, int8()));
        Assert.expectThrows(IllegalArgumentException.class, () -> decimal(10, 11));
        Assert.expectThrows(IllegalArgumentException.class, () -> decimal(154, 2));
        Assert.expectThrows(IllegalArgumentException.class, () -> dateTime64(10, "UTC"));
        Assert.expectThrows(IllegalArgumentException.class, () -> interval("Century"));
        Assert.expectThrows(IllegalArgumentException.class, DataTypeGenerators::variant);
        Assert.expectThrows(IllegalArgumentException.class, () -> variant(nullable(int8())));
        Assert.expectThrows(IllegalArgumentException.class, () -> array(variant(int8(), string())));
        Assert.expectThrows(IllegalArgumentException.class, () -> variant(variant(int8(), string())));
        Assert.expectThrows(IllegalArgumentException.class, () -> variant(lowCardinality(nullable(string()))));
        Assert.expectThrows(IllegalArgumentException.class, () -> variant(int8(), string(), int8()));
    }

    @Test(groups = {"unit"})
    public void testUtf8StringsUseReadableText() {
        List<Object> values = string().generate(new Random(1));
        boolean russian = false;
        boolean smile = false;
        boolean longPattern = false;
        for (Object value : values) {
            String text = (String) value;
            if (STRING_EDGES.contains(text)) {
                continue;
            }
            if (text.length() == 10_000) {
                Assert.assertEquals(text, pattern("ClickHouse", 10_000));
                longPattern = true;
            }
            text.codePoints().forEach(cp -> {
                Assert.assertTrue(isReadableText(cp), "unexpected code point U+" + Integer.toHexString(cp));
            });
            russian |= text.codePoints().anyMatch(cp -> Character.UnicodeBlock.of(cp) == Character.UnicodeBlock.CYRILLIC);
            smile |= text.codePoints().anyMatch(DataTypeGeneratorsTest::isSmile);
        }
        Assert.assertTrue(values.contains(pattern("Click", 200)));
        Assert.assertTrue(values.contains(pattern("House", 200)));
        Assert.assertTrue(values.contains(pattern("HouseClick", 200)));
        Assert.assertTrue(russian && smile && longPattern);
    }

    @Test(groups = {"unit"})
    public void testBinaryStringsAreLogoSlices() throws Exception {
        byte[] logo = readLogo();
        List<Object> values = binaryString().generate(new Random(1));
        boolean full = false;
        for (Object value : values) {
            byte[] bytes = (byte[]) value;
            Assert.assertTrue(isSlice(logo, bytes), "binary value is not a slice of clickhouse-logo.png");
            full |= Arrays.equals(bytes, logo);
        }
        Assert.assertTrue(full);
    }

    private static final Set<String> STRING_EDGES = new HashSet<>(Arrays.asList("", "a", " ", " padded ", "'", "''",
            "\\", "\\'", "\"", "`", "\t\n\r", "\0", "a\0b", "NULL", "null"));

    private static boolean isReadableText(int codePoint) {
        if (codePoint == ' ' || codePoint == ',') {
            return true;
        }
        if (codePoint < 128 && "ClickHouse".indexOf(codePoint) >= 0) {
            return true;
        }
        return Character.UnicodeBlock.of(codePoint) == Character.UnicodeBlock.CYRILLIC || isSmile(codePoint);
    }

    private static boolean isSmile(int codePoint) {
        Character.UnicodeBlock block = Character.UnicodeBlock.of(codePoint);
        return block == Character.UnicodeBlock.EMOTICONS
                || block == Character.UnicodeBlock.MISCELLANEOUS_SYMBOLS_AND_PICTOGRAPHS;
    }

    private static String pattern(String unit, int length) {
        StringBuilder value = new StringBuilder(length);
        while (value.length() < length) {
            value.append(unit);
        }
        return value.substring(0, length);
    }

    private static boolean isSlice(byte[] logo, byte[] bytes) {
        if (bytes.length == 0) {
            return true;
        }
        if (bytes.length > logo.length) {
            return false;
        }
        for (int i = 0; i <= logo.length - bytes.length; i++) {
            if (Arrays.equals(Arrays.copyOfRange(logo, i, i + bytes.length), bytes)) {
                return true;
            }
        }
        return false;
    }

    private static byte[] readLogo() throws Exception {
        try (InputStream in = DataTypeGeneratorsTest.class.getResourceAsStream("/clickhouse-logo.png")) {
            Assert.assertNotNull(in, "clickhouse-logo.png");
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[4096];
            int read;
            while ((read = in.read(buffer)) >= 0) {
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        }
    }
}
