package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;

public class ColumnSerializer {
    private final int index;
    private final boolean nullable;
    private final ClickHouseDataType dataType;
    private final boolean hasDefault;
    private final String name;
    private final ValueSerializer serializer;

    public ColumnSerializer(int index, ClickHouseColumn column) {
        this.index = index;
        this.nullable = column.isNullable();
        this.dataType = column.getDataType();
        this.hasDefault = column.hasDefault();
        this.name = column.getColumnName();
        this.serializer = ValueSerializers.forRowColumn(column);
    }

    public int getIndex() {
        return index;
    }

    public boolean isNullable() {
        return nullable;
    }

    public ClickHouseDataType getDataType() {
        return dataType;
    }

    public boolean isHasDefault() {
        return hasDefault;
    }

    public String getName() {
        return name;
    }

    public ValueSerializer getSerializer() {
        return serializer;
    }
}
