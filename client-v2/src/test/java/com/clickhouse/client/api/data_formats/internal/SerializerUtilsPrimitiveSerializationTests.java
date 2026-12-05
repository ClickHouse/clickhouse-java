package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.client.api.data_formats.RowBinaryWithNamesAndTypesFormatReader;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.format.BinaryStreamUtils;
import com.clickhouse.data.value.UnsignedLong;
import org.apache.commons.lang3.math.Fraction;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.TimeZone;
import java.util.concurrent.atomic.DoubleAdder;

public class SerializerUtilsPrimitiveSerializationTests {

    @Test
    public void testSerializeIntegerTargetFromStringValue() throws IOException {
        RowBinaryWithNamesAndTypesFormatReader reader =
                serializeSingleValue("Int32", "123456");

        reader.next();

        Assert.assertEquals(reader.getInteger("value"), Integer.valueOf(123456));
    }

    @Test
    public void testSerializeDecimalTargetFromStringValue() throws IOException {
        RowBinaryWithNamesAndTypesFormatReader reader =
                serializeSingleValue("Decimal64(3)", "123456.789");

        reader.next();

        Assert.assertEquals(reader.getBigDecimal("value"), new BigDecimal("123456.789"));
    }

    @Test
    public void testSerializeDecimalTargetFromGenericNumberValue() throws IOException {
        RowBinaryWithNamesAndTypesFormatReader reader =
                serializeSingleValue("Decimal64(3)", new CustomNumber("987654.321"));

        reader.next();

        Assert.assertEquals(reader.getBigDecimal("value"), new BigDecimal("987654.321"));
    }

    @Test(dataProvider = "floatColumnValues")
    public void testSerializeFloatColumnFromVariousNumberTypes(String type, Object value, double expected)
            throws IOException {
        RowBinaryWithNamesAndTypesFormatReader reader = serializeSingleValue(type, value);

        reader.next();

        Assert.assertEquals(reader.getDouble("value"), expected, 0.0);
    }

    @DataProvider(name = "floatColumnValues")
    private Object[][] floatColumnValues() {
        return new Object[][] {
                // A Double supplied for a Float32 column (and a Float for a Float64 column) used to
                // throw ClassCastException; any Number now narrows through Number#floatValue()/
                // doubleValue(), matching how the Int* branches accept any Number.
                {"Float32", 1.5d, 1.5},
                {"Float32", -2.5d, -2.5},
                {"Float64", 1.5f, 1.5},
                {"Float64", -2.5f, -2.5},

                // Same-type value keeps working unchanged (these already passed before the fix).
                {"Float32", 1.5f, 1.5},
                {"Float64", 2.5d, 2.5},

                // Other Number subtypes are accepted for both float widths.
                {"Float32", 3, 3.0},
                {"Float32", 7L, 7.0},
                {"Float32", (short) 5, 5.0},
                {"Float32", (byte) 2, 2.0},
                {"Float32", BigInteger.valueOf(9), 9.0},
                {"Float32", new BigDecimal("1.5"), 1.5},
                {"Float32", new CustomNumber("2.5"), 2.5},
                {"Float64", 3, 3.0},
                {"Float64", 7L, 7.0},
                {"Float64", (short) 5, 5.0},
                {"Float64", (byte) 2, 2.0},
                {"Float64", BigInteger.valueOf(9), 9.0},
                {"Float64", new BigDecimal("1.25"), 1.25},
                {"Float64", new CustomNumber("2.5"), 2.5},

                // String and Boolean are accepted too, matching the other numeric column branches.
                {"Float32", "1.5", 1.5},
                {"Float32", true, 1.0},
                {"Float32", false, 0.0},
                {"Float64", "1.5", 1.5},
                {"Float64", true, 1.0},
                {"Float64", false, 0.0},

                // Out-of-Float-range values (now reachable through the fix) narrow like a primitive
                // cast: a Double beyond Float range becomes Float32 infinity rather than throwing.
                {"Float32", Double.MAX_VALUE, Double.POSITIVE_INFINITY},
                {"Float32", -Double.MAX_VALUE, Double.NEGATIVE_INFINITY},
        };
    }

    @Test
    public void testSerializeFloatColumnRejectsUnsupportedValue() {
        Assert.assertThrows(IllegalArgumentException.class,
                () -> serializeSingleValue("Float32", new Object()));
        Assert.assertThrows(IllegalArgumentException.class,
                () -> serializeSingleValue("Float64", new Object()));
    }

    @Test(dataProvider = "invalidStringValues", expectedExceptions = IllegalArgumentException.class)
    public void testSerializeStringRejectsInvalidValue(String type, String value) throws IOException {
        serializeSingleValue(type, value);
    }

    @DataProvider(name = "invalidStringValues")
    private Object[][] invalidStringValues() {
        return new Object[][] {
                {"UInt64", "-1"},
                {"UInt64", "18446744073709551616"},
                {"UUID", "not-a-uuid"},
                {"UUID", ""},
        };
    }

    @Test(dataProvider = "outOfRangeIntegerValues")
    public void testSerializeIntegerColumnRejectsOutOfRangeValue(String type, Object value, String message) {
        IllegalArgumentException e = Assert.expectThrows(IllegalArgumentException.class,
                () -> serializeSingleValue(type, value));
        Assert.assertTrue(e.getMessage().contains(message),
                "Unexpected message for " + value + " in " + type + ": " + e.getMessage());
    }

    @DataProvider(name = "outOfRangeIntegerValues")
    private Object[][] outOfRangeIntegerValues() {
        String int8 = "to Int8: the value is out of range [-128, 127]";
        String uint8 = "to UInt8: the value is out of range [0, 255]";
        String int32 = "to Int32: the value is out of range [-2147483648, 2147483647]";
        String uint32 = "to UInt32: the value is out of range [0, 4294967295]";
        String int64 = "to Int64: the value is out of range [-9223372036854775808, 9223372036854775807]";
        return new Object[][] {
                {"Int8", 128, int8},
                {"Int8", (short) -129, int8},
                {"Int8", 4294967296L, int8},
                {"Int8", "-129", int8},
                {"UInt8", 256, uint8},
                {"UInt8", (byte) -1, uint8},
                {"Int16", 32768L, "to Int16: the value is out of range [-32768, 32767]"},
                {"UInt16", -1.5d, "to UInt16: the value is out of range [0, 65535]"},
                {"Int32", 2147483648L, int32},
                {"Int32", "2147483648", int32},
                {"Int32", "1.5", "For input string"},
                {"UInt32", 4294967296L, uint32},
                {"UInt32", -1, uint32},
                {"UInt32", BigInteger.ONE.shiftLeft(64), uint32},
                {"Int64", new BigInteger("9223372036854775808"), int64},
                {"Int64", "9223372036854775808", "For input string"},
                {"Int64", 1.0E19d, int64},
                {"Int64", (double) Long.MAX_VALUE, int64},
                {"Int64", (float) Long.MAX_VALUE, int64},
                {"Int64", new CustomNumber("-9223372036854775809"), int64},
                {"Int64", UnsignedLong.MAX_VALUE, int64},
                {"Int64", new CustomNumber("1e20"), int64},
                {"UInt64", -1L, "to UInt64: the value is out of range [0, 18446744073709551615]"},
                {"UInt64", Double.NaN, "Cannot convert NaN"},
                {"Int128", BigInteger.ONE.shiftLeft(127).toString(),
                        "to Int128: the value is out of range [-170141183460469231731687303715884105728, "},
                {"UInt128", BigInteger.ONE.shiftLeft(128),
                        "to UInt128: the value is out of range [0, 340282366920938463463374607431768211455]"},
                {"Int256", new BigDecimal(BigInteger.ONE.shiftLeft(255).negate().subtract(BigInteger.ONE)),
                        "to Int256: the value is out of range [-578960446186580977117854925043439539266349923328202"},
                {"UInt256", new BigDecimal("9.99E+77"),
                        "to UInt256: the value is out of range [0, 1157920892373161954235709850086879078532699846656405"},
        };
    }

    @Test(dataProvider = "integerTypeBounds")
    public void testSerializeIntegerColumnAcceptsTypeBounds(String type, Number min, Number max) throws IOException {
        RowBinaryWithNamesAndTypesFormatReader reader = serializeColumn(type, new Object[]{min, max});

        reader.next();
        Assert.assertEquals(reader.getBigInteger("value"), new BigInteger(min.toString()));
        reader.next();
        Assert.assertEquals(reader.getBigInteger("value"), new BigInteger(max.toString()));
    }

    @DataProvider(name = "integerTypeBounds")
    private Object[][] integerTypeBounds() {
        return new Object[][] {
                {"Int8", (byte) -128, 127},
                {"UInt8", 0, (short) 255},
                {"Int16", (short) -32768, 32767L},
                {"UInt16", 0L, 65535},
                {"Int32", Integer.MIN_VALUE, 2147483647L},
                {"UInt32", (byte) 0, 4294967295L},
                {"Int64", Long.MIN_VALUE, Long.MAX_VALUE},
                {"UInt64", 0, UnsignedLong.MAX_VALUE},
                {"Int128", BigInteger.ONE.shiftLeft(127).negate(), BigInteger.ONE.shiftLeft(127).subtract(BigInteger.ONE)},
                {"UInt128", 0L, BinaryStreamUtils.U_INT128_MAX},
                {"Int256", BigInteger.ONE.shiftLeft(255).negate(), BigInteger.ONE.shiftLeft(255).subtract(BigInteger.ONE)},
                {"UInt256", (short) 0, BinaryStreamUtils.U_INT256_MAX},
        };
    }

    @Test(dataProvider = "integerValuesWithLargeExponent", timeOut = 10000)
    public void testSerializeIntegerColumnRejectsValueWithLargeExponent(String type, Number value) {
        IllegalArgumentException e = Assert.expectThrows(IllegalArgumentException.class,
                () -> serializeSingleValue(type, value));
        Assert.assertTrue(e.getMessage().contains("integer digits do not fit any integer type"),
                "Unexpected message for " + value + " in " + type + ": " + e.getMessage());
    }

    @DataProvider(name = "integerValuesWithLargeExponent")
    private Object[][] integerValuesWithLargeExponent() {
        return new Object[][] {
                {"Int32", new BigDecimal("1E+500000000")},
                {"Int64", new BigDecimal("-1E+500000000")},
                {"UInt64", new BigDecimal("1E+500000000")},
                {"Int256", new BigDecimal("-1E+500000000")},
                {"UInt256", new BigDecimal("1E+500000000")},
                {"UInt256", new BigDecimal("1E+78")},
                {"Int32", new ScientificNumber("1E+500000000")},
                {"UInt256", new ScientificNumber("1E+500000000")},
        };
    }

    @Test(dataProvider = "integerPartValues", timeOut = 10000)
    public void testSerializeIntegerColumnWritesIntegerPart(String type, Number value, BigInteger expected)
            throws IOException {
        RowBinaryWithNamesAndTypesFormatReader reader = serializeSingleValue(type, value);

        reader.next();

        Assert.assertEquals(reader.getBigInteger("value"), expected);
    }

    @DataProvider(name = "integerPartValues")
    private Object[][] integerPartValues() {
        BigInteger uint256Max = BigInteger.ONE.shiftLeft(256).subtract(BigInteger.ONE);
        BigInteger int256Min = BigInteger.ONE.shiftLeft(255).negate();
        return new Object[][] {
                {"Int32", new BigDecimal("1E-500000000"), BigInteger.ZERO},
                {"Int64", new BigDecimal("-1E-500000000"), BigInteger.ZERO},
                {"UInt256", new BigDecimal("1E-500000000"), BigInteger.ZERO},
                {"Int32", new ScientificNumber("1E-500000000"), BigInteger.ZERO},
                {"Int32", new BigDecimal("0E+500000000"), BigInteger.ZERO},
                {"Int32", new BigDecimal("-12.9"), BigInteger.valueOf(-12)},
                {"UInt256", new BigDecimal("1E+77"), BigInteger.TEN.pow(77)},
                {"UInt256", new BigDecimal(uint256Max).add(new BigDecimal("0.5")), uint256Max},
                {"Int256", new BigDecimal(int256Min).subtract(new BigDecimal("0.5")), int256Min},
                {"UInt64", 1000.75d, BigInteger.valueOf(1000)},
                {"Int64", doubleAdder(Math.nextUp(1e18)), BigInteger.valueOf((long) Math.nextUp(1e18))},
                {"Int32", Fraction.getFraction(-7, 2), BigInteger.valueOf(-3)},
        };
    }

    private static DoubleAdder doubleAdder(double value) {
        DoubleAdder adder = new DoubleAdder();
        adder.add(value);
        return adder;
    }

    @Test
    public void testSerializeBFloat16RoundTripAllValues() throws IOException {
        // Exhaustively round-trip every one of the 2^16 BFloat16 bit patterns. For pattern b the
        // canonical float32 is intBitsToFloat(b << 16); the client writes its high 16 bits and reads
        // them back widened. Every non-NaN pattern - including +/-0, subnormals and +/-Infinity -
        // must round-trip bit-for-bit. NaN inputs collapse to a single NaN because Float#floatToIntBits
        // normalizes the payload on write, so they are only required to read back as a NaN.
        final int count = 1 << 16;
        Object[] inputs = new Object[count];
        for (int b = 0; b < count; b++) {
            inputs[b] = Float.intBitsToFloat(b << 16);
        }

        RowBinaryWithNamesAndTypesFormatReader reader = serializeColumn("BFloat16", inputs);

        for (int b = 0; b < count; b++) {
            Assert.assertNotNull(reader.next(), "missing row for BFloat16 pattern " + hex(b));
            float actual = reader.getFloat("value");
            if (Float.isNaN((Float) inputs[b])) {
                Assert.assertTrue(Float.isNaN(actual), "BFloat16 pattern " + hex(b) + " must read back as NaN");
            } else {
                Assert.assertEquals(Float.floatToRawIntBits(actual), b << 16,
                        "BFloat16 pattern " + hex(b) + " did not round-trip");
            }
        }
        Assert.assertNull(reader.next(), "unexpected extra row after all 65,536 BFloat16 patterns");
    }

    private static String hex(int bFloat16Bits) {
        return String.format("0x%04X", bFloat16Bits);
    }

    private RowBinaryWithNamesAndTypesFormatReader serializeSingleValue(String type, Object value)
            throws IOException {
        return serializeColumn(type, new Object[]{value});
    }

    private RowBinaryWithNamesAndTypesFormatReader serializeColumn(String type, Object[] values)
            throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(out, 1);
        BinaryStreamUtils.writeString(out, "value");
        BinaryStreamUtils.writeString(out, type);
        ClickHouseColumn column = ClickHouseColumn.of("value", type);
        for (Object value : values) {
            SerializerUtils.serializeData(out, value, column);
        }

        return new RowBinaryWithNamesAndTypesFormatReader(
                new ByteArrayInputStream(out.toByteArray()),
                new QuerySettings().setUseTimeZone(TimeZone.getTimeZone("UTC").toZoneId().getId()),
                new BinaryStreamReader.CachingByteBufferAllocator());
    }

    private static final class CustomNumber extends Number {
        private final BigDecimal value;

        private CustomNumber(String value) {
            this.value = new BigDecimal(value);
        }

        @Override
        public int intValue() {
            return value.intValue();
        }

        @Override
        public long longValue() {
            return value.longValue();
        }

        @Override
        public float floatValue() {
            return value.floatValue();
        }

        @Override
        public double doubleValue() {
            return value.doubleValue();
        }

        @Override
        public String toString() {
            return value.toPlainString();
        }
    }

    /** A generic {@link Number} whose text is in scientific notation, such as {@code 1E+500000000}. */
    private static final class ScientificNumber extends Number {
        private final BigDecimal value;

        private ScientificNumber(String value) {
            this.value = new BigDecimal(value);
        }

        @Override
        public int intValue() {
            return value.intValue();
        }

        @Override
        public long longValue() {
            return value.longValue();
        }

        @Override
        public float floatValue() {
            return value.floatValue();
        }

        @Override
        public double doubleValue() {
            return value.doubleValue();
        }

        @Override
        public String toString() {
            return value.toString();
        }
    }
}
