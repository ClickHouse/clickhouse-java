package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.format.BinaryStreamUtils;
import com.clickhouse.data.value.ClickHouseGeoMultiPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoPointValue;
import com.clickhouse.data.value.ClickHouseGeoPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoRingValue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.time.ZoneId;
import java.util.UUID;

public final class ValueSerializers {

    private static final ZoneId UTC = ZoneId.of("UTC");

    private static final ClickHouseColumn GEO_POINT_TUPLE = ClickHouseColumn.parse("geopoint Tuple(Float64, Float64)").get(0);
    private static final ClickHouseColumn GEO_RING_ARRAY = ClickHouseColumn.parse("georing Array(Tuple(Float64, Float64))").get(0);
    private static final ClickHouseColumn GEO_POLYGON_ARRAY = ClickHouseColumn.parse("geopolygon Array(Array(Tuple(Float64, Float64)))").get(0);
    private static final ClickHouseColumn GEO_MULTI_POLYGON_ARRAY = ClickHouseColumn.parse("geomultipolygon Array(Array(Array(Tuple(Float64, Float64))))").get(0);

    private ValueSerializers() {
    }

    public static ValueSerializer forRowColumn(ClickHouseColumn column) {
        switch (column.getDataType()) {
            case QBit:
                return new QBitSerializer(column);
            case Array:
                return new ArraySerializer(column);
            case Tuple:
                return new TupleSerializer(column);
            case Map:
                return new MapSerializer(column);
            case Nested:
                return new NestedSerializer(column);
            case SimpleAggregateFunction:
                // A SimpleAggregateFunction(func, T) value serializes identically to its underlying
                // type T. This is a deliberate exception to serializeNestedData's "nested elements
                // only" contract: the SAF wrapper is itself non-nullable, so writeValuePreamble emits
                // no null-marker for a top-level SAF column, yet a Nullable underlying still needs one.
                // serializeNestedData writes that marker iff the underlying is nullable, mirroring
                // BinaryStreamReader's read path.
                return new SimpleAggregateFunctionSerializer(column.getNestedColumns().get(0));
            case AggregateFunction:
                return new AggregateFunctionSerializer(column);
            case Variant:
                return new VariantSerializer(column);
            case Geometry:
                return new GeometrySerializer(column);
            case Point:
                return POINT;
            case Ring:
            case LineString:
            case MultiPoint:
                return RING;
            case Polygon:
            case MultiLineString:
                return POLYGON;
            case MultiPolygon:
                return MULTI_POLYGON;
            case Dynamic:
                return DYNAMIC;
            default:
                return primitive(column);
        }
    }

    private static ValueSerializer primitive(ClickHouseColumn column) {
        switch (column.getDataType()) {
            case Int8:
                return INT8;
            case Int16:
                return INT16;
            case Int32:
                return INT32;
            case Int64:
                return INT64;
            case Int128:
                return INT128;
            case Int256:
                return INT256;
            case UInt8:
                return UINT8;
            case UInt16:
                return UINT16;
            case UInt32:
                return UINT32;
            case UInt64:
                return UINT64;
            case UInt128:
                return UINT128;
            case UInt256:
                return UINT256;
            case BFloat16:
                return BFLOAT16;
            case Float32:
                return FLOAT32;
            case Float64:
                return FLOAT64;
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                return new DecimalSerializer(column.getPrecision(), column.getScale());
            case Bool:
                return BOOL;
            case String:
                return STRING;
            case FixedString:
                return new FixedStringSerializer(column.getPrecision());
            case Date:
                return DATE;
            case Date32:
                return DATE32;
            case DateTime:
                return new DateTimeSerializer(zoneOf(column));
            case DateTime64:
                return new DateTime64Serializer(column.getScale(), zoneOf(column));
            case Time:
                return TIME;
            case Time64:
                return TIME64;
            case UUID:
                return UUID_SERIALIZER;
            case Enum8:
            case Enum16:
                return new EnumSerializer(column);
            case IPv4:
                return IPV4;
            case IPv6:
                return IPV6;
            case JSON:
                return JSON;
            case IntervalNanosecond:
            case IntervalMicrosecond:
            case IntervalMillisecond:
            case IntervalSecond:
            case IntervalMinute:
            case IntervalHour:
            case IntervalDay:
            case IntervalWeek:
            case IntervalMonth:
            case IntervalQuarter:
            case IntervalYear:
                return new IntervalSerializer(column);
            case Nothing:
                return NOTHING;
            default:
                return new Unsupported(column.getDataType());
        }
    }

    private static ZoneId zoneOf(ClickHouseColumn column) {
        return column.getTimeZone() == null ? UTC : column.getTimeZone().toZoneId();
    }

    private static final class QBitSerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        QBitSerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeQBitData(out, value, column);
        }
    }

    private static final class ArraySerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        ArraySerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeArrayData(out, value, column);
        }
    }

    private static final class TupleSerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        TupleSerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeTupleData(out, value, column);
        }
    }

    private static final class MapSerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        MapSerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeMapData(out, value, column);
        }
    }

    private static final class NestedSerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        NestedSerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeNestedTypeData(out, value, column);
        }
    }

    private static final class SimpleAggregateFunctionSerializer extends ValueSerializer {
        private final ClickHouseColumn underlying;

        SimpleAggregateFunctionSerializer(ClickHouseColumn underlying) {
            this.underlying = underlying;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeNestedData(out, value, underlying);
        }
    }

    private static final class AggregateFunctionSerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        AggregateFunctionSerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeAggregateFunction(out, value, column);
        }
    }

    private static final class VariantSerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        VariantSerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializerVariant(out, column, value);
        }
    }

    private static final class GeometrySerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        GeometrySerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializerGeometry(out, column, value);
        }
    }

    private static final ValueSerializer POINT = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            value = value instanceof ClickHouseGeoPointValue ? ((ClickHouseGeoPointValue) value).getValue() : value;
            SerializerUtils.serializeTupleData(out, value, GEO_POINT_TUPLE);
        }
    };

    private static final ValueSerializer RING = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            value = value instanceof ClickHouseGeoRingValue ? ((ClickHouseGeoRingValue) value).getValue() : value;
            SerializerUtils.serializeArrayData(out, value, GEO_RING_ARRAY);
        }
    };

    private static final ValueSerializer POLYGON = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            value = value instanceof ClickHouseGeoPolygonValue ? ((ClickHouseGeoPolygonValue) value).getValue() : value;
            SerializerUtils.serializeArrayData(out, value, GEO_POLYGON_ARRAY);
        }
    };

    private static final ValueSerializer MULTI_POLYGON = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            value = value instanceof ClickHouseGeoMultiPolygonValue ? ((ClickHouseGeoMultiPolygonValue) value).getValue() : value;
            SerializerUtils.serializeArrayData(out, value, GEO_MULTI_POLYGON_ARRAY);
        }
    };

    private static final ValueSerializer DYNAMIC = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            ClickHouseColumn typeColumn = SerializerUtils.valueToColumnForDynamicType(value);
            SerializerUtils.writeDynamicTypeTag(out, typeColumn);
            SerializerUtils.serializeData(out, value, typeColumn);
        }
    };

    private static final ValueSerializer INT8 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInt8(out, SerializerUtils.convertToInteger(value));
        }
    };

    private static final ValueSerializer INT16 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInt16(out, SerializerUtils.convertToInteger(value));
        }
    };

    private static final ValueSerializer INT32 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInt32(out, SerializerUtils.convertToInteger(value));
        }
    };

    private static final ValueSerializer INT64 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInt64(out, SerializerUtils.convertToLong(value));
        }
    };

    private static final ValueSerializer INT128 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInt128(out, NumberConverter.toBigInteger(value));
        }
    };

    private static final ValueSerializer INT256 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInt256(out, NumberConverter.toBigInteger(value));
        }
    };

    private static final ValueSerializer UINT8 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeUnsignedInt8(out, SerializerUtils.convertToInteger(value));
        }
    };

    private static final ValueSerializer UINT16 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeUnsignedInt16(out, SerializerUtils.convertToInteger(value));
        }
    };

    private static final ValueSerializer UINT32 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeUnsignedInt32(out, SerializerUtils.convertToLong(value));
        }
    };

    private static final ValueSerializer UINT64 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeUnsignedInt64(out, NumberConverter.toBigInteger(value));
        }
    };

    private static final ValueSerializer UINT128 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeUnsignedInt128(out, NumberConverter.toBigInteger(value));
        }
    };

    private static final ValueSerializer UINT256 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeUnsignedInt256(out, NumberConverter.toBigInteger(value));
        }
    };

    private static final ValueSerializer BFLOAT16 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeBFloat16(out, (float) value);
        }
    };

    private static final ValueSerializer FLOAT32 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeFloat32(out, NumberConverter.toFloat(value));
        }
    };

    private static final ValueSerializer FLOAT64 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeFloat64(out, NumberConverter.toDouble(value));
        }
    };

    private static final ValueSerializer BOOL = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeBoolean(out, (Boolean) value);
        }
    };

    private static final ValueSerializer STRING = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            if (value instanceof byte[]) {
                BinaryStreamUtils.writeString(out, (byte[]) value);
            } else if (value instanceof StringValue) {
                BinaryStreamUtils.writeString(out, ((StringValue) value).toByteArray());
            } else {
                BinaryStreamUtils.writeString(out, SerializerUtils.convertToString(value));
            }
        }
    };

    private static final ValueSerializer DATE = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.writeDate(out, value, UTC);
        }
    };

    private static final ValueSerializer DATE32 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.writeDate32(out, value, UTC);
        }
    };

    private static final ValueSerializer TIME = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInt32(out, SerializerUtils.convertToInteger(value));
        }
    };

    private static final ValueSerializer TIME64 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeTime64(out, value);
        }
    };

    private static final ValueSerializer UUID_SERIALIZER = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeUuid(out, value instanceof String ? UUID.fromString((String) value) : (UUID) value);
        }
    };

    private static final ValueSerializer IPV4 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInet4Address(out, (Inet4Address) value);
        }
    };

    private static final ValueSerializer IPV6 = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeInet6Address(out, (Inet6Address) value);
        }
    };

    private static final ValueSerializer JSON = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeJSON(out, value);
        }
    };

    private static final ValueSerializer NOTHING = new ValueSerializer() {
        @Override
        public void serialize(OutputStream out, Object value) {
            // no value is expected to be written. Used mainly for Dynamic when NULL
        }
    };

    private static final class DecimalSerializer extends ValueSerializer {
        private final int precision;
        private final int scale;

        DecimalSerializer(int precision, int scale) {
            this.precision = precision;
            this.scale = scale;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            BinaryStreamUtils.writeDecimal(out, NumberConverter.toBigDecimal(value), precision, scale);
        }
    }

    private static final class FixedStringSerializer extends ValueSerializer {
        private final int length;

        FixedStringSerializer(int length) {
            this.length = length;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            if (value instanceof byte[]) {
                SerializerUtils.writeFixedStringBytes(out, (byte[]) value, length);
            } else if (value instanceof StringValue) {
                SerializerUtils.writeFixedStringBytes(out, ((StringValue) value).toByteArray(), length);
            } else {
                BinaryStreamUtils.writeFixedString(out, SerializerUtils.convertToString(value), length);
            }
        }
    }

    private static final class DateTimeSerializer extends ValueSerializer {
        private final ZoneId zoneId;

        DateTimeSerializer(ZoneId zoneId) {
            this.zoneId = zoneId;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.writeDateTime(out, value, zoneId);
        }
    }

    private static final class DateTime64Serializer extends ValueSerializer {
        private final int scale;
        private final ZoneId zoneId;

        DateTime64Serializer(int scale, ZoneId zoneId) {
            this.scale = scale;
            this.zoneId = zoneId;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.writeDateTime64(out, value, scale, zoneId);
        }
    }

    private static final class EnumSerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        EnumSerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeEnumData(out, column, value);
        }
    }

    private static final class IntervalSerializer extends ValueSerializer {
        private final ClickHouseColumn column;

        IntervalSerializer(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        public void serialize(OutputStream out, Object value) throws IOException {
            SerializerUtils.serializeInterval(out, column, value);
        }
    }

    private static final class Unsupported extends ValueSerializer {
        private final ClickHouseDataType dataType;

        Unsupported(ClickHouseDataType dataType) {
            this.dataType = dataType;
        }

        @Override
        public void serialize(OutputStream out, Object value) {
            throw new UnsupportedOperationException("Unsupported data type: " + dataType);
        }
    }
}