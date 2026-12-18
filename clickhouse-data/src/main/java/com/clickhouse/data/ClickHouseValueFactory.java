package com.clickhouse.data;

import java.lang.reflect.Array;

import com.clickhouse.data.value.ClickHouseArrayValue;
import com.clickhouse.data.value.ClickHouseBigDecimalValue;
import com.clickhouse.data.value.ClickHouseBigIntegerValue;
import com.clickhouse.data.value.ClickHouseBitmapValue;
import com.clickhouse.data.value.ClickHouseBoolValue;
import com.clickhouse.data.value.ClickHouseByteValue;
import com.clickhouse.data.value.ClickHouseDateTimeValue;
import com.clickhouse.data.value.ClickHouseDateValue;
import com.clickhouse.data.value.ClickHouseDoubleValue;
import com.clickhouse.data.value.ClickHouseEmptyValue;
import com.clickhouse.data.value.ClickHouseEnumValue;
import com.clickhouse.data.value.ClickHouseFloatValue;
import com.clickhouse.data.value.ClickHouseGeoMultiPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoPointValue;
import com.clickhouse.data.value.ClickHouseGeoPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoRingValue;
import com.clickhouse.data.value.ClickHouseIntegerValue;
import com.clickhouse.data.value.ClickHouseIpv4Value;
import com.clickhouse.data.value.ClickHouseIpv6Value;
import com.clickhouse.data.value.ClickHouseLongValue;
import com.clickhouse.data.value.ClickHouseMapValue;
import com.clickhouse.data.value.ClickHouseNestedValue;
import com.clickhouse.data.value.ClickHouseOffsetDateTimeValue;
import com.clickhouse.data.value.ClickHouseShortValue;
import com.clickhouse.data.value.ClickHouseStringValue;
import com.clickhouse.data.value.ClickHouseTupleValue;
import com.clickhouse.data.value.ClickHouseUuidValue;
import com.clickhouse.data.value.array.ClickHouseBoolArrayValue;
import com.clickhouse.data.value.array.ClickHouseByteArrayValue;
import com.clickhouse.data.value.array.ClickHouseDoubleArrayValue;
import com.clickhouse.data.value.array.ClickHouseFloatArrayValue;
import com.clickhouse.data.value.array.ClickHouseIntArrayValue;
import com.clickhouse.data.value.array.ClickHouseLongArrayValue;
import com.clickhouse.data.value.array.ClickHouseShortArrayValue;

/**
 * Creates value templates and instances for column types.
 */
final class ClickHouseValueFactory {
    private ClickHouseValueFactory() {
    }

    static ClickHouseValue newTemplate(ClickHouseColumn column) {
        switch (column.getDataType()) {
            case Bool:
                return ClickHouseBoolValue.ofNull();
            case Enum:
            case Enum8:
            case Enum16:
                return ClickHouseEnumValue.ofNull(column.getEnumConstants());
            case Int8:
                return ClickHouseByteValue.ofNull();
            case Int16:
                return ClickHouseShortValue.ofNull();
            case Int32:
                return ClickHouseIntegerValue.ofNull();
            case IntervalYear:
            case IntervalQuarter:
            case IntervalMonth:
            case IntervalWeek:
            case IntervalDay:
            case IntervalHour:
            case IntervalMinute:
            case IntervalSecond:
            case IntervalMicrosecond:
            case IntervalMillisecond:
            case IntervalNanosecond:
            case Int64:
                return ClickHouseLongValue.ofNull(false);
            case UInt64:
                return ClickHouseLongValue.ofUnsignedNull();
            case Int128:
            case UInt128:
            case Int256:
            case UInt256:
                return ClickHouseBigIntegerValue.ofNull();
            case Float32:
                return ClickHouseFloatValue.ofNull();
            case Float64:
                return ClickHouseDoubleValue.ofNull();
            case Date:
            case Date32:
                return ClickHouseDateValue.ofNull();
            case DateTime:
            case DateTime32:
            case Time:
                return column.getParameters().isEmpty() ? null
                        : ClickHouseOffsetDateTimeValue.ofNull(column.getScale(), column.getTimeZone());
            case DateTime64:
            case Time64:
                return column.getParameters().size() < 2 ? null
                        : ClickHouseOffsetDateTimeValue.ofNull(column.getScale(), column.getTimeZone());
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                return ClickHouseBigDecimalValue.ofNull();
            case IPv4:
                return ClickHouseIpv4Value.ofNull();
            case IPv6:
                return ClickHouseIpv6Value.ofNull();
            case FixedString:
            case Object:
            case JSON:
            case String:
                return ClickHouseStringValue.ofNull();
            case UUID:
                return ClickHouseUuidValue.ofNull();
            case Point:
                return ClickHouseGeoPointValue.ofOrigin();
            case Ring:
            case LineString:
            case MultiPoint:
                return ClickHouseGeoRingValue.ofEmpty();
            case Polygon:
            case MultiLineString:
                return ClickHouseGeoPolygonValue.ofEmpty();
            case MultiPolygon:
                return ClickHouseGeoMultiPolygonValue.ofEmpty();
            case Geometry:
            case Tuple:
            case Variant:
                return ClickHouseTupleValue.of();
            case Nested:
                return ClickHouseNestedValue.ofEmpty(column.getNestedColumns());
            case Nothing:
                return ClickHouseEmptyValue.INSTANCE;
            default:
                return null;
        }
    }

    static ClickHouseValue newValue(ClickHouseColumn column, ClickHouseValue template, ClickHouseDataConfig config) {
        if (template != null) {
            return template.copy();
        }

        ClickHouseValue value = null;
        switch (column.getDataType()) {
            case UInt8:
                value = config.isWidenUnsignedTypes() ? ClickHouseShortValue.ofNull()
                        : ClickHouseByteValue.ofUnsignedNull();
                break;
            case UInt16:
                value = config.isWidenUnsignedTypes() ? ClickHouseIntegerValue.ofNull()
                        : ClickHouseShortValue.ofUnsignedNull();
                break;
            case UInt32:
                value = config.isWidenUnsignedTypes() ? ClickHouseLongValue.ofNull()
                        : ClickHouseIntegerValue.ofUnsignedNull();
                break;
            case DateTime:
            case DateTime32:
            case DateTime64:
                value = ClickHouseDateTimeValue.ofNull(column.getScale(), config.getUseTimeZone());
                break;
            case SimpleAggregateFunction:
                value = column.getNestedColumns().get(0).newValue(config);
                break;
            case AggregateFunction:
                value = ClickHouseEmptyValue.INSTANCE;
                switch (column.getAggregateFunction()) {
                    case any:
                        value = column.getNestedColumns().get(0).newValue(config);
                        break;
                    case groupBitmap:
                        value = ClickHouseBitmapValue.ofEmpty(column.getNestedColumns().get(0).getDataType());
                        break;
                    default:
                        break;
                }
                break;
            case Array:
                value = newArrayValue(column, config);
                break;
            case Map:
                value = ClickHouseMapValue.ofEmpty(column.getKeyInfo().getObjectClass(config), // NOSONAR
                        column.getValueInfo().getObjectClass(config)); // NOSONAR
                break;
            default:
                break;
        }

        if (value == null) {
            throw new IllegalArgumentException("Unsupported data type: " + column.getDataType().name());
        }

        return value;
    }

    static ClickHouseArraySequence newArrayValue(ClickHouseColumn column, ClickHouseDataConfig config) {
        int level = column.getArrayNestedLevel();
        ClickHouseColumn arrayBaseColumn = column.getArrayBaseColumn();
        ClickHouseArraySequence value;
        if (level < 1 || arrayBaseColumn == null || arrayBaseColumn.isNullable() || config.isUseObjectsInArray()) {
            value = arrayBaseColumn == null ? ClickHouseArrayValue.ofEmpty()
                    : ClickHouseArrayValue.ofEmpty(arrayBaseColumn.getObjectClass(config));
        } else if (level > 255) {
            throw new IllegalArgumentException(
                    "Nested level of array should be less than or equal to 255 but we got: " + level);
        } else if (level > 1) {
            value = ClickHouseArrayValue
                    .of((Object[]) Array.newInstance(arrayBaseColumn.getPrimitiveClass(config), new int[level]));
        } else { // primitive arrays
            switch (arrayBaseColumn.getDataType()) {
                case Bool:
                    value = ClickHouseBoolArrayValue.ofEmpty();
                    break;
                case Int8:
                    value = ClickHouseByteArrayValue.ofEmpty();
                    break;
                case UInt8:
                    value = config.isWidenUnsignedTypes() ? ClickHouseShortArrayValue.ofEmpty()
                            : ClickHouseByteArrayValue.ofUnsignedEmpty();
                    break;
                case Int16:
                    value = ClickHouseShortArrayValue.ofEmpty();
                    break;
                case UInt16:
                    value = config.isWidenUnsignedTypes() ? ClickHouseIntArrayValue.ofEmpty()
                            : ClickHouseShortArrayValue.ofUnsignedEmpty();
                    break;
                case Int32:
                    value = ClickHouseIntArrayValue.ofEmpty();
                    break;
                case UInt32:
                    value = config.isWidenUnsignedTypes() ? ClickHouseLongArrayValue.ofEmpty()
                            : ClickHouseIntArrayValue.ofUnsignedEmpty();
                    break;
                case Int64:
                    value = ClickHouseLongArrayValue.ofEmpty();
                    break;
                case UInt64:
                    value = ClickHouseLongArrayValue.ofUnsignedEmpty();
                    break;
                case Float32:
                    value = ClickHouseFloatArrayValue.ofEmpty();
                    break;
                case Float64:
                    value = ClickHouseDoubleArrayValue.ofEmpty();
                    break;
                default:
                    value = ClickHouseArrayValue.ofEmpty(arrayBaseColumn.getObjectClass(config));
                    break;
            }
        }
        return value;
    }
}
