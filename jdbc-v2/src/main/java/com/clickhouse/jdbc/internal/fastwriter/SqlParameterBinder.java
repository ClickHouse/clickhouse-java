package com.clickhouse.jdbc.internal.fastwriter;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;

/**
 * Reusable, mutable row parameter binder for {@link FastSqlBatchWriter} and {@link MultiRowSqlBatchWriter}
 * that stores primitive values without boxing and avoids varargs {@code Object[]} allocations.
 * <p>
 * Instances are stateful and not thread-safe; confine each instance to a single thread and reuse it across rows.
 */
public final class SqlParameterBinder {

    static final byte TYPE_NULL = 0;
    static final byte TYPE_BOOLEAN = 1;
    static final byte TYPE_LONG = 2;
    static final byte TYPE_FLOAT = 3;
    static final byte TYPE_DOUBLE = 4;
    static final byte TYPE_CHAR_SEQUENCE = 5;
    static final byte TYPE_LOCAL_DATE = 6;
    static final byte TYPE_LOCAL_DATE_TIME = 7;
    static final byte TYPE_OBJECT = 8;
    static final byte TYPE_RAW_SQL = 9;
    static final byte TYPE_UNIX_TIMESTAMP_64_NANO = 10;

    private final byte[] types;
    private final long[] longValues;
    private final Object[] refValues;

    public SqlParameterBinder(int parameterCount) {
        if (parameterCount < 0) {
            throw new IllegalArgumentException("parameterCount must be >= 0: " + parameterCount);
        }
        this.types = new byte[parameterCount];
        this.longValues = new long[parameterCount];
        this.refValues = new Object[parameterCount];
    }

    public int size() {
        return types.length;
    }

    public SqlParameterBinder setNull(int index) {
        types[index] = TYPE_NULL;
        refValues[index] = null;
        return this;
    }

    public SqlParameterBinder setBoolean(int index, boolean value) {
        types[index] = TYPE_BOOLEAN;
        longValues[index] = value ? 1L : 0L;
        refValues[index] = null;
        return this;
    }

    public SqlParameterBinder setInt(int index, int value) {
        types[index] = TYPE_LONG;
        longValues[index] = value;
        refValues[index] = null;
        return this;
    }

    public SqlParameterBinder setLong(int index, long value) {
        types[index] = TYPE_LONG;
        longValues[index] = value;
        refValues[index] = null;
        return this;
    }

    public SqlParameterBinder setFloat(int index, float value) {
        types[index] = TYPE_FLOAT;
        longValues[index] = Float.floatToRawIntBits(value);
        refValues[index] = null;
        return this;
    }

    public SqlParameterBinder setDouble(int index, double value) {
        types[index] = TYPE_DOUBLE;
        longValues[index] = Double.doubleToRawLongBits(value);
        refValues[index] = null;
        return this;
    }

    public SqlParameterBinder setLocalDate(int index, LocalDate value) {
        if (value == null) {
            return setNull(index);
        }
        types[index] = TYPE_LOCAL_DATE;
        refValues[index] = value;
        return this;
    }

    public SqlParameterBinder setLocalDateTime(int index, LocalDateTime value) {
        if (value == null) {
            return setNull(index);
        }
        types[index] = TYPE_LOCAL_DATE_TIME;
        refValues[index] = value;
        return this;
    }

    public SqlParameterBinder setRawSql(int index, CharSequence rawSql) {
        if (rawSql == null) {
            return setNull(index);
        }
        types[index] = TYPE_RAW_SQL;
        refValues[index] = rawSql;
        return this;
    }

    public SqlParameterBinder setUnixTimestamp64Nano(int index, long epochNanos) {
        types[index] = TYPE_UNIX_TIMESTAMP_64_NANO;
        longValues[index] = epochNanos;
        refValues[index] = null;
        return this;
    }

    public SqlParameterBinder setString(int index, CharSequence value) {
        return setCharSequence(index, value);
    }

    public SqlParameterBinder setCharSequence(int index, CharSequence value) {
        if (value == null) {
            return setNull(index);
        }
        types[index] = TYPE_CHAR_SEQUENCE;
        refValues[index] = value;
        return this;
    }

    public SqlParameterBinder setObject(int index, Object value) {
        if (value == null) {
            return setNull(index);
        }
        if (value instanceof CharSequence) {
            return setCharSequence(index, (CharSequence) value);
        }
        if (value instanceof Long) {
            return setLong(index, ((Long) value).longValue());
        }
        if (value instanceof Integer) {
            return setInt(index, ((Integer) value).intValue());
        }
        if (value instanceof Boolean) {
            return setBoolean(index, ((Boolean) value).booleanValue());
        }
        if (value instanceof Double) {
            return setDouble(index, ((Double) value).doubleValue());
        }
        if (value instanceof Float) {
            return setFloat(index, ((Float) value).floatValue());
        }
        if (value instanceof Short) {
            return setLong(index, ((Short) value).shortValue());
        }
        if (value instanceof Byte) {
            return setLong(index, ((Byte) value).byteValue());
        }
        if (value instanceof LocalDateTime) {
            return setLocalDateTime(index, (LocalDateTime) value);
        }
        if (value instanceof LocalDate) {
            return setLocalDate(index, (LocalDate) value);
        }
        types[index] = TYPE_OBJECT;
        refValues[index] = value;
        return this;
    }

    public SqlParameterBinder reset() {
        Arrays.fill(types, TYPE_NULL);
        Arrays.fill(refValues, null);
        return this;
    }

    byte typeAt(int index) {
        return types[index];
    }

    long longAt(int index) {
        return longValues[index];
    }

    float floatAt(int index) {
        return Float.intBitsToFloat((int) longValues[index]);
    }

    double doubleAt(int index) {
        return Double.longBitsToDouble(longValues[index]);
    }

    boolean booleanAt(int index) {
        return longValues[index] != 0L;
    }

    Object refAt(int index) {
        return refValues[index];
    }
}
