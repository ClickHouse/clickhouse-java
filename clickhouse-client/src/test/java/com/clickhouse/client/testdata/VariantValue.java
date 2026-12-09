package com.clickhouse.client.testdata;

import java.util.Arrays;
import java.util.Objects;

/**
 * Value of a {@code Variant} column: the generator of the alternative that holds the value and the value itself.
 * Alternatives are compared by their type, values with deep equality.
 */
public final class VariantValue {

    private final DataTypeGenerator alternative;
    private final Object value;

    public VariantValue(DataTypeGenerator alternative, Object value) {
        this.alternative = Objects.requireNonNull(alternative, "alternative");
        this.value = Objects.requireNonNull(value, "value");
    }

    /**
     * @return generator of the alternative type, for example {@code Int64} for a value of
     *         {@code Variant(Int64, String)}
     */
    public DataTypeGenerator getAlternative() {
        return alternative;
    }

    public Object getValue() {
        return value;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof VariantValue)) {
            return false;
        }
        VariantValue that = (VariantValue) o;
        return alternative.getType().equals(that.alternative.getType())
                && Objects.deepEquals(value, that.value);
    }

    @Override
    public int hashCode() {
        return 31 * alternative.getType().hashCode() + Arrays.deepHashCode(new Object[] {value});
    }

    @Override
    public String toString() {
        return alternative.getType() + " " + value;
    }
}
