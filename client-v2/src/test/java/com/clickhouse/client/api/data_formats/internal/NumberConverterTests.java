package com.clickhouse.client.api.data_formats.internal;

import org.testng.Assert;
import org.testng.annotations.Test;

import java.math.BigDecimal;
import java.math.BigInteger;

public class NumberConverterTests {

    @Test
    public void testToBigDecimalSupportsGenericNumberValues() {
        Assert.assertEquals(NumberConverter.toBigDecimal(new CustomNumber("1234567890.123456789")),
                new BigDecimal("1234567890.123456789"));
    }

    @Test
    public void testToBigDecimalSupportsStringValues() {
        Assert.assertEquals(NumberConverter.toBigDecimal("98765.4321"), new BigDecimal("98765.4321"));
    }

    @Test
    public void testToBigDecimalPreservesFractionalFloatBoundaries() {
        Assert.assertEquals(NumberConverter.toBigDecimal(0.0001f).compareTo(new BigDecimal("0.0001")), 0);
        Assert.assertEquals(NumberConverter.toBigDecimal(0.0256f).compareTo(new BigDecimal("0.0256")), 0);
        Assert.assertEquals(NumberConverter.toBigDecimal(6.5536f).compareTo(new BigDecimal("6.5536")), 0);
        Assert.assertEquals(NumberConverter.toBigDecimal(838.8608f).compareTo(new BigDecimal("838.8608")), 0);
    }

    @Test
    public void testNarrowingConvertersThrowWhenLowBitsFitButValueDoesNot() {
        // The overflow check must not compare two already narrowed values: both drop the
        // same high bits, so these used to return the low bits (5, -1, 5, 7) silently.
        Assert.assertThrows(ArithmeticException.class, () -> NumberConverter.toShort(4294967301L));
        Assert.assertThrows(ArithmeticException.class, () -> NumberConverter.toShort(4294967295L));
        Assert.assertThrows(ArithmeticException.class, () -> NumberConverter.toByte(65541));
        Assert.assertThrows(ArithmeticException.class,
                () -> NumberConverter.toInt(BigInteger.ONE.shiftLeft(200).add(BigInteger.valueOf(7))));
        Assert.assertThrows(ArithmeticException.class,
                () -> NumberConverter.toLong(BigInteger.ONE.shiftLeft(64).add(BigInteger.valueOf(5))));
        Assert.assertThrows(ArithmeticException.class, () -> NumberConverter.toByte(1e30));
        Assert.assertThrows(ArithmeticException.class, () -> NumberConverter.toInt(Double.NaN));
    }

    @Test
    public void testToBigIntegerDoesNotConvertThroughLong() {
        BigInteger huge = BigInteger.ONE.shiftLeft(200).add(BigInteger.valueOf(7));
        Assert.assertEquals(NumberConverter.toBigInteger(new BigDecimal(huge)), huge);
        Assert.assertEquals(NumberConverter.toBigInteger(1e30),
                new BigInteger("1000000000000000019884624838656"));
    }

    @Test
    public void testNarrowingConvertersKeepInRangeAndTruncationBehaviour() {
        Assert.assertEquals(NumberConverter.toByte(127), (byte) 127);
        Assert.assertEquals(NumberConverter.toByte(new BigDecimal("-128.9")), (byte) -128);
        Assert.assertEquals(NumberConverter.toShort(32767L), (short) 32767);
        Assert.assertEquals(NumberConverter.toInt(-5L), -5);
        Assert.assertEquals(NumberConverter.toLong(BigInteger.valueOf(Long.MAX_VALUE)), Long.MAX_VALUE);
        Assert.assertEquals(NumberConverter.toBigInteger(new BigDecimal("1.9")), BigInteger.ONE);
    }

    @Test
    public void testEnumValueConvertsByOrdinalNotNumericName() {
        // EnumValue.toString() returns the member name; a member named "5" with
        // ordinal 2 must convert as 2, not 5.
        BinaryStreamReader.EnumValue enumValue = new BinaryStreamReader.EnumValue("5", 2);
        Assert.assertEquals(NumberConverter.toInt(enumValue), 2);
        Assert.assertEquals(NumberConverter.toLong(enumValue), 2L);
        Assert.assertEquals(NumberConverter.toBigInteger(enumValue), BigInteger.valueOf(2));
        Assert.assertEquals(NumberConverter.toBigDecimal(enumValue), BigDecimal.valueOf(2));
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
}
