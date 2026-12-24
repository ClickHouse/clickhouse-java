package com.clickhouse.jdbc.types;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.clickhouse.jdbc.internal.JdbcUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.JDBCType;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Map;

public class Array implements java.sql.Array {
    private static final Logger log = LoggerFactory.getLogger(Array.class);

    private final ClickHouseColumn column;
    private Object[] array;
    private final int type; //java.sql.Types
    private final String elementTypeName;
    private boolean valid;
    private final ClickHouseDataType baseDataType;
    private final boolean multiDimensionalElementType;
    private ArrayResultSet arrayResultSet;
    /** Elements as read from the wire (e.g. {@code LocalDate}), parallel to {@link #array}; may be {@code null}. */
    private Object[] sourceElements;

    public Array(ClickHouseColumn column, Object[] elements) throws SQLException {
        this(column, elements, true);
    }

    /**
     * @param multiDimensionalElementType if {@code true}, {@link #getBaseType()} and {@link #getBaseTypeName()} of a
     *                                    multi-dimensional array return the element type (the next array level);
     *                                    if {@code false}, they return the innermost non-array type. See
     *                                    {@link com.clickhouse.jdbc.DriverProperties#MULTI_DIMENSIONAL_ARRAY_ELEMENT_TYPE}.
     */
    public Array(ClickHouseColumn column, Object[] elements, boolean multiDimensionalElementType) throws SQLException {
        this(column, elements, multiDimensionalElementType, null);
    }

    /**
     * @param sourceElements the elements as read from the wire, before conversion to the JDBC classes (for example
     *                       {@code java.time.LocalDate} for {@code Date32}); same length as {@code elements}. They let
     *                       {@link #getResultSet()} serve {@code getObject(i, LocalDate.class)} without a round trip
     *                       through {@code java.sql.Date}. May be {@code null}.
     */
    public Array(ClickHouseColumn column, Object[] elements, boolean multiDimensionalElementType,
                 Object[] sourceElements) throws SQLException {
        this.sourceElements = sourceElements != null && elements != null && sourceElements.length == elements.length
                ? sourceElements : null;
        this.column = column;
        this.array = elements;
        this.multiDimensionalElementType = multiDimensionalElementType;
        // QBit is not an Array (isArray() == false) but is still a one-level array of its element
        // type, so use the array nesting level (set for both Array and QBit) to find the element column.
        ClickHouseColumn baseColumn = (this.column.getArrayNestedLevel() > 0 ? this.column.getArrayBaseColumn() : this.column);
        this.baseDataType = baseColumn.getDataType();
        // Elements of a multi-dimensional array are arrays of the next level, not values of the base column.
        ClickHouseColumn elementColumn = multiDimensionalElementType && this.column.getArrayNestedLevel() > 1
                ? this.column.getNestedColumns().get(0) : baseColumn;
        this.elementTypeName = elementColumn.getOriginalTypeName();
        this.type = JdbcUtils.CLICKHOUSE_TO_SQL_TYPE_MAP.getOrDefault(elementColumn.getDataType(), JDBCType.OTHER).getVendorTypeNumber();
        this.valid = true;
    }

    public ClickHouseDataType getBaseDataType() {
        return baseDataType;
    }

    public int getNestedLevel() {
        return column.getArrayNestedLevel();
    }

    @Override
    public String getBaseTypeName() throws SQLException {
        ensureValid();
        return elementTypeName;
    }

    @Override
    public int getBaseType() throws SQLException {
        ensureValid();
        return type;
    }

    @Override
    public Object getArray() throws SQLException {
        ensureValid();
        return array;
    }

    @Override
    public Object getArray(Map<String, Class<?>> map) throws SQLException {
        throw new SQLFeatureNotSupportedException("getArray(Map<String, Class<?>>) is not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }

    @Override
    public Object getArray(long index, int count) throws SQLException {
        ensureValid();
        if (index < 0) {
            throw new SQLException("Index cannot be negative");
        }
        if (count < 0) {
            throw new SQLException("Count cannot be negative");
        }
        if (array == null || count > (array.length - index)) {
            throw new SQLException("Not enough elements after index " + index);
        }

        Object[] smallerArray = new Object[count];
        System.arraycopy(array, (int) index, smallerArray, 0, count);
        return smallerArray;
    }

    @Override
    public Object getArray(long index, int count, Map<String, Class<?>> map) throws SQLException {
        throw new SQLFeatureNotSupportedException("getArray(long, int, Map<String, Class<?>>) is not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }

    @Override
    public synchronized ResultSet getResultSet() throws SQLException {
        ensureValid();
        if (arrayResultSet == null) {
            arrayResultSet = new ArrayResultSet(array, column, multiDimensionalElementType, sourceElements);
        }
        return arrayResultSet;
    }

    @Override
    public ResultSet getResultSet(Map<String, Class<?>> map) throws SQLException {
        throw new SQLFeatureNotSupportedException("getResultSet(Map<String, Class<?>>) is not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }

    @Override
    public ResultSet getResultSet(long index, int count) throws SQLException {
        Object[] slice = (Object[]) getArray(index, count);
        Object[] sourceSlice = null;
        if (sourceElements != null) {
            sourceSlice = new Object[count];
            System.arraycopy(sourceElements, (int) index, sourceSlice, 0, count);
        }
        return new ArrayResultSet(slice, column, multiDimensionalElementType, sourceSlice);
    }

    @Override
    public ResultSet getResultSet(long index, int count, Map<String, Class<?>> map) throws SQLException {
        throw new SQLFeatureNotSupportedException("getResultSet(long, int, Map<String, Class<?>>) is not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }

    @Override
    public void free() throws SQLException {
        valid = false;
        array = null;
        sourceElements = null;
    }

    private void ensureValid() throws SQLException {
        if (!valid) {
            throw ExceptionUtils.toSqlState(new SQLFeatureNotSupportedException("Array is not valid. Possible free() was called."));
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        Array other = (Array) obj;
        return type == other.type && java.util.Arrays.equals(array, other.array);
    }
}
