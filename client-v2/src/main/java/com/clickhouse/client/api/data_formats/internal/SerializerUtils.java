package com.clickhouse.client.api.data_formats.internal;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.internal.DataTypeConverter;
import com.clickhouse.client.api.serde.POJOFieldDeserializer;
import com.clickhouse.data.ClickHouseAggregateFunction;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseEnum;
import com.clickhouse.data.format.BinaryStreamUtils;
import com.clickhouse.data.value.ClickHouseBitmap;
import com.clickhouse.data.value.ClickHouseGeoMultiPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoPointValue;
import com.clickhouse.data.value.ClickHouseGeoPolygonValue;
import com.clickhouse.data.value.ClickHouseGeoRingValue;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Stack;
import java.util.StringTokenizer;
import java.util.TimeZone;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.objectweb.asm.Opcodes.ACC_PUBLIC;
import static org.objectweb.asm.Opcodes.ALOAD;
import static org.objectweb.asm.Opcodes.CHECKCAST;
import static org.objectweb.asm.Opcodes.DUP;
import static org.objectweb.asm.Opcodes.INVOKESPECIAL;
import static org.objectweb.asm.Opcodes.INVOKESTATIC;
import static org.objectweb.asm.Opcodes.INVOKEVIRTUAL;
import static org.objectweb.asm.Opcodes.RETURN;

@SuppressWarnings("deprecation")
public class SerializerUtils {

    public static void serializeData(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        //Serialize the value to the stream based on the data type
        switch (column.getDataType()) {
            case QBit:
                serializeQBitData(stream, value, column);
                break;
            case Array:
                serializeArrayData(stream, value, column);
                break;
            case Tuple:
                serializeTupleData(stream, value, column);
                break;
            case Map:
                serializeMapData(stream, value, column);
                break;
            case Nested:
                serializeNestedTypeData(stream, value, column);
                break;
            case SimpleAggregateFunction:
                // A SimpleAggregateFunction(func, T) value serializes identically to its underlying
                // type T. This is a deliberate exception to serializeNestedData's "nested elements
                // only" contract: the SAF wrapper is itself non-nullable, so writeValuePreamble emits
                // no null-marker for a top-level SAF column, yet a Nullable underlying still needs one.
                // serializeNestedData writes that marker iff the underlying is nullable, mirroring
                // BinaryStreamReader's read path.
                serializeNestedData(stream, value, column.getNestedColumns().get(0));
                break;
            case AggregateFunction:
                serializeAggregateFunction(stream, value, column);
                break;
            case Variant:
                serializerVariant(stream, column, value);
                break;
            case Geometry:
                serializerGeometry(stream, column, value);
                break;
            case Point:
                value = value instanceof ClickHouseGeoPointValue ? ((ClickHouseGeoPointValue)value).getValue() : value;
                serializeTupleData(stream, value, GEO_POINT_TUPLE);
                break;
            case Ring:
            case LineString:
            case MultiPoint:
                value = value instanceof ClickHouseGeoRingValue ? ((ClickHouseGeoRingValue)value).getValue() : value;
                serializeArrayData(stream, value, GEO_RING_ARRAY);
                break;
            case Polygon:
            case MultiLineString:
                value = value instanceof ClickHouseGeoPolygonValue ? ((ClickHouseGeoPolygonValue)value).getValue() : value;
                serializeArrayData(stream, value, GEO_POLYGON_ARRAY);
                break;
            case MultiPolygon:
                value = value instanceof ClickHouseGeoMultiPolygonValue ? ((ClickHouseGeoMultiPolygonValue)value).getValue() : value;
                serializeArrayData(stream, value, GEO_MULTI_POLYGON_ARRAY);
                break;
            case Dynamic:
                ClickHouseColumn typeColumn = valueToColumnForDynamicType(value);
                writeDynamicTypeTag(stream, typeColumn);
                serializeData(stream, value, typeColumn);
                break;
            default:
                serializePrimitiveData(stream, value, column);
                break;

        }
    }

    /**
     * Serializes a value that is nested inside a container ({@code Tuple} or {@code Map}). A nested
     * {@code Nullable} element is prefixed with its null-marker byte ({@code 0x00} when present,
     * {@code 0x01} when null), as the server expects for {@code Nullable} sub-columns in
     * {@code RowBinary}. For a top-level column this marker is instead written by
     * {@link com.clickhouse.client.api.data_formats.RowBinaryFormatSerializer#writeValuePreamble},
     * so this helper is normally used only for nested elements. The one deliberate exception is a
     * top-level {@code SimpleAggregateFunction} column: its wrapper is itself non-nullable (so
     * {@code writeValuePreamble} writes no marker), but its underlying type may be {@code Nullable}
     * and still needs the marker, which this helper supplies.
     */
    private static void serializeNestedData(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        if (column.isNullable()) {
            if (value == null) {
                writeNull(stream);
                return;
            }
            writeNonNull(stream);
        }
        serializeData(stream, value, column);
    }

    /**
     * Serializes a {@code Nested} column. In {@code RowBinary} a {@code Nested(f1 T1, ..., fN TN)}
     * column has the same layout as {@code Array(Tuple(T1, ..., TN))}: a var-uint element count
     * followed by that many tuples, each carrying the N field values in declaration order. The
     * value is therefore a list (or array) of tuples, matching what
     * {@link BinaryStreamReader#readNested(ClickHouseColumn)} produces on read.
     */
    private static void serializeNestedTypeData(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        if (value == null) {
            writeVarInt(stream, 0);
            return;
        }
        List<?> tuples = convertArrayValueToList(value);
        writeVarInt(stream, tuples.size());
        for (Object tuple : tuples) {
            serializeTupleData(stream, tuple, column);
        }
    }

    private static final Map<Class<?>, ClickHouseColumn> PREDEFINED_TYPE_COLUMNS = getPredefinedTypeColumnsMap();

    private static Map<Class<?>, ClickHouseColumn> getPredefinedTypeColumnsMap() {
        HashMap<Class<?>, ClickHouseColumn> map = new HashMap<>();
        map.put(Void.class, ClickHouseColumn.of("v", "Nothing"));
        map.put(Boolean.class, ClickHouseColumn.of("v", "Bool"));
        map.put(Byte.class, ClickHouseColumn.of("v", "Int8"));
        map.put(Short.class, ClickHouseColumn.of("v", "Int16"));
        map.put(Integer.class, ClickHouseColumn.of("v", "Int32"));
        map.put(Long.class, ClickHouseColumn.of("v", "Int64"));
        map.put(BigInteger.class, ClickHouseColumn.of("v", "Int256"));
        map.put(Float.class, ClickHouseColumn.of("v", "Float32"));
        map.put(Double.class, ClickHouseColumn.of("v", "Float64"));
        map.put(UUID.class, ClickHouseColumn.of("v", "UUID"));
        map.put(Inet4Address.class, ClickHouseColumn.of("v", "IPv4"));
        map.put(Inet6Address.class, ClickHouseColumn.of("v", "IPv6"));
        map.put(String.class, ClickHouseColumn.of("v", "String"));
        map.put(LocalDate.class, ClickHouseColumn.of("v", "Date32"));
        map.put(Duration.class, ClickHouseColumn.of("v", "IntervalNanosecond"));
        map.put(Period.class, ClickHouseColumn.of("v", "IntervalDay"));

        map.put(ClickHouseGeoPointValue.class, ClickHouseColumn.of("v", "Point"));
        map.put(ClickHouseGeoRingValue.class, ClickHouseColumn.of("v", "Ring"));
        map.put(ClickHouseGeoPolygonValue.class, ClickHouseColumn.of("v", "Polygon"));
        map.put(ClickHouseGeoMultiPolygonValue.class, ClickHouseColumn.of("v", "MultiPolygon"));

        map.put(boolean[].class, ClickHouseColumn.of("v", "Array(Bool)"));
        map.put(boolean[][].class, ClickHouseColumn.of("v", "Array(Array(Bool))"));
        map.put(boolean[][][].class, ClickHouseColumn.of("v", "Array(Array(Array(Bool)))"));

        map.put(byte[].class, ClickHouseColumn.of("v", "Array(Int8)"));
        map.put(byte[][].class, ClickHouseColumn.of("v", "Array(Array(Int8))"));
        map.put(byte[][][].class, ClickHouseColumn.of("v", "Array(Array(Array(Int8)))"));

        map.put(short[].class, ClickHouseColumn.of("v", "Array(Int16)"));
        map.put(short[][].class, ClickHouseColumn.of("v", "Array(Array(Int16))"));
        map.put(short[][][].class, ClickHouseColumn.of("v", "Array(Array(Array(Int16)))"));

        map.put(int[].class, ClickHouseColumn.of("v", "Array(Int32)"));
        map.put(int[][].class, ClickHouseColumn.of("v", "Array(Array(Int32))"));
        map.put(int[][][].class, ClickHouseColumn.of("v", "Array(Array(Array(Int32)))"));

        map.put(long[].class, ClickHouseColumn.of("v", "Array(Int64)"));
        map.put(long[][].class, ClickHouseColumn.of("v", "Array(Array(Int64))"));
        map.put(long[][][].class, ClickHouseColumn.of("v", "Array(Array(Array(Int64)))"));

        map.put(float[].class, ClickHouseColumn.of("v", "Array(Float32)"));
        map.put(float[][].class, ClickHouseColumn.of("v", "Array(Array(Float32))"));
        map.put(float[][][].class, ClickHouseColumn.of("v", "Array(Array(Array(Float32)))"));

        map.put(double[].class, ClickHouseColumn.of("v", "Array(Float64)"));
        map.put(double[][].class, ClickHouseColumn.of("v", "Array(Array(Float64))"));
        map.put(double[][][].class, ClickHouseColumn.of("v", "Array(Array(Array(Float64)))"));

        return Collections.unmodifiableMap(map);
    }

    public static ClickHouseColumn valueToColumnForDynamicType(Object value) {
        ClickHouseColumn column;
        if (value instanceof ZonedDateTime) {
            ZonedDateTime dt = (ZonedDateTime) value;
            column = ClickHouseColumn.of("v", "DateTime64(9, " + dt.getZone().getId() + ")");
        } else if (value instanceof LocalDateTime) {
            column = ClickHouseColumn.of("v", "DateTime64(9, " + ZoneId.systemDefault().getId() + ")");
        } else if (value instanceof BigDecimal) {
            BigDecimal d = (BigDecimal) value;
            // A DecimalN(S) column is Decimal(P, S) with P fixed to the width's precision
            // (Decimal32=9, Decimal64=18, Decimal128=38, Decimal256=76) and 0 <= S <= P, so it can
            // hold at most P - S integer digits. Size the width to fit both the integer digits and
            // the value's own scale, then keep S as wide as the width allows without stealing room
            // from the integer part. Keying the width off precision() alone and forcing S to the
            // width maximum truncated values whose scale exceeded that maximum, and overflowed
            // values that carried an integer part.
            int valueScale = Math.max(d.scale(), 0);
            int integerDigits = Math.max(d.precision() - d.scale(), 0);
            int requiredPrecision = integerDigits + valueScale;
            if (requiredPrecision > ClickHouseDataType.Decimal256.getMaxPrecision()) {
                if (d.signum() != 0) {
                    throw new ClientException("Unable to serialize BigDecimal into a Dynamic column: it needs "
                            + requiredPrecision + " digits of precision, exceeding the maximum supported Decimal256 precision of "
                            + ClickHouseDataType.Decimal256.getMaxPrecision());
                }
                // A numerically-zero value rounds to zero at any scale with no data loss, so it fits
                // any Decimal width regardless of the scale/exponent implied by precision()/scale()
                // (e.g. 0E-77 implies scale 77, 0E+77 implies 78 integer digits). Store it in the
                // widest band rather than rejecting a value ClickHouse can represent exactly; cap the
                // integer digits so the emitted scale (maxScale - integerDigits) stays non-negative.
                integerDigits = Math.min(integerDigits, ClickHouseDataType.Decimal256.getMaxScale());
                requiredPrecision = ClickHouseDataType.Decimal256.getMaxPrecision();
            }
            ClickHouseDataType decType;
            if (requiredPrecision > ClickHouseDataType.Decimal128.getMaxPrecision()) {
                decType = ClickHouseDataType.Decimal256;
            } else if (requiredPrecision > ClickHouseDataType.Decimal64.getMaxPrecision()) {
                decType = ClickHouseDataType.Decimal128;
            } else if (requiredPrecision > ClickHouseDataType.Decimal32.getMaxPrecision()) {
                decType = ClickHouseDataType.Decimal64;
            } else {
                decType = ClickHouseDataType.Decimal32;
            }
            int scale = decType.getMaxScale() - integerDigits;

            column = ClickHouseColumn.of("v", decType.name() + "(" + scale + ")");
        } else if (value instanceof Map<?,?>) {
            Map<?, ?> map = (Map<?, ?>) value;
            // TODO: handle empty map?
            Map.Entry<?, ?> entry = map.entrySet().iterator().next();
            ClickHouseColumn keyInfo = valueToColumnForDynamicType(entry.getKey());
            ClickHouseColumn valueInfo = valueToColumnForDynamicType(entry.getValue());
            column = ClickHouseColumn.of("v", "Map(" + keyInfo.getOriginalTypeName() + ", " + valueInfo.getOriginalTypeName() + ")");
        } else if (value instanceof Enum<?>) {
            column = enumValue2Column((Enum)value);
        } else if (value instanceof List<?> || (value !=null && value.getClass().isArray())) {
            column = listValue2Column(value);
        } else if (value instanceof Instant) {
            column = ClickHouseColumn.of("v", "Time64(9)");
        } else if (value == null) {
            column = PREDEFINED_TYPE_COLUMNS.get(Void.class);
        } else {
            column = PREDEFINED_TYPE_COLUMNS.get(value.getClass());
        }

        if (column == null) {
            throw new ClientException("Unable to serialize value of " + value.getClass() + " because not supported yet");
        }

        return column;
    }

    // Returns null if cannot convert
    // The problem here is that >2-dimensional array would require traversing all value
    // to detect correct depth. Consider this example
    // int[][] {
    //      null
    //      {   }
    //      { 0, 1, 2 }
    // In this case we need to find max depth.

    private static ClickHouseColumn listValue2Column(Object value) {

        ClickHouseColumn column = PREDEFINED_TYPE_COLUMNS.get(value.getClass());
        if (column != null) {
            return column;
        }

        if (value instanceof List<?> || (value.getClass().isArray())) {
            Stack<Object[]> arrays = new Stack<>();
            arrays.push(new Object[]{value, 1});
            int maxDepth = 0;
            boolean hasNulls = false;
            ClickHouseColumn arrayBaseColumn = null;
            StringBuilder typeStr = new StringBuilder();
            int insertPos = 0;
            while (!arrays.isEmpty()) {
                Object[] arr = arrays.pop();
                int depth = (Integer) arr[1];
                if (depth > maxDepth) {
                    maxDepth = depth;
                    typeStr.insert(insertPos, "Array()");
                    insertPos += 6;
                }

                boolean isArray = arr[0].getClass().isArray();
                List<?> list = isArray ? null : ((List<?>) arr[0]);
                int len = isArray ? Array.getLength(arr[0]) : list.size();
                for (int i = 0; i < len; i++) {
                    Object item = isArray ? Array.get(arr[0], i) : list.get(i);
                    if (!hasNulls && item == null) {
                        hasNulls = true;
                    } else if (item != null && (item instanceof List<?> || item.getClass().isArray())) {
                        arrays.push(new Object[]{item, depth + 1});
                    } else if (arrayBaseColumn == null && item != null) {
                        arrayBaseColumn = PREDEFINED_TYPE_COLUMNS.get(item.getClass());
                        if (arrayBaseColumn == null) {
                            throw new ClientException("Cannot serialize " + item.getClass() + " as array element");
                        }
                    }
                }

                if (arrayBaseColumn != null) {
                    if (hasNulls) {
                        typeStr.insert(insertPos, "Nullable()");
                        insertPos += 9;
                    }
                    typeStr.insert(insertPos, arrayBaseColumn.getOriginalTypeName());
                    break;
                }
            }

            column = ClickHouseColumn.of("v", typeStr.toString());
        } else {
            column = null;
        }
        return column;
    }

    private static ClickHouseColumn enumValue2Column(Enum<?> enumValue) {
        ClickHouseEnum clickHouseEnum= ClickHouseEnum.of(enumValue.getClass());
        return new ClickHouseColumn(clickHouseEnum.size() > 127 ? ClickHouseDataType.Enum16 : ClickHouseDataType.Enum8, "v", "Enum16", false, false, Collections.emptyList(), Collections.emptyList(),
                clickHouseEnum);
    }

    public static void writeDynamicTypeTag(OutputStream stream, ClickHouseColumn typeColumn)
            throws IOException {

        ClickHouseDataType dt = typeColumn.getDataType();

        if (typeColumn.isNullable()) {
            stream.write(ClickHouseDataType.NULLABLE_BIN_TAG);
        }
        if (typeColumn.isLowCardinality()) {
            stream.write(ClickHouseDataType.LOW_CARDINALITY_BIN_TAG);
        }

        byte binTag = dt.getBinTag();
        if (binTag == -1) {
            switch (dt) {
                case Point:
                case LineString:
                case MultiLineString:
                case MultiPoint:
                case Polygon:
                case Ring:
                case MultiPolygon:
                case Geometry:
                    stream.write(ClickHouseDataType.CUSTOM_TYPE_BIN_TAG);
                    BinaryStreamUtils.writeString(stream, dt.name());
                    return;
                default:
                    throw new ClientException("Type " + dt.name() +" serialization is not supported for Dynamic column");
            }
        }
        switch (dt) {
            case FixedString:
                stream.write(binTag);
                BinaryStreamUtils.writeVarInt(stream, typeColumn.getEstimatedLength());
                break;
            case Enum8:
            case Enum16:
                stream.write(binTag);
                ClickHouseEnum enumVal = typeColumn.getEnumConstants();
                String[] names = enumVal.getNames();
                int[] values = enumVal.getValues();
                BinaryStreamUtils.writeVarInt(stream, names.length);
                for (int i = 0; i < enumVal.size(); i++ ) {
                    BinaryStreamUtils.writeString(stream, names[i]);
                    if (dt == ClickHouseDataType.Enum8) {
                        BinaryStreamUtils.writeInt8(stream, values[i]);
                    } else {
                        BinaryStreamUtils.writeInt16(stream, values[i]);
                    }
                }
                break;
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                stream.write(binTag);
                BinaryStreamUtils.writeUnsignedInt8(stream, dt.getMaxPrecision());
                BinaryStreamUtils.writeUnsignedInt8(stream, typeColumn.getScale());
                break;
            case IntervalNanosecond:
            case IntervalMillisecond:
            case IntervalSecond:
            case IntervalMinute:
            case IntervalHour:
            case IntervalDay:
            case IntervalWeek:
            case IntervalMonth:
            case IntervalQuarter:
            case IntervalYear:
                stream.write(binTag);
                Byte kindTag = ClickHouseDataType.intervalType2Kind.get(dt).getTag();
                if (kindTag == null) {
                    throw new ClientException("BUG! No Interval Mapping to a kind tag");
                }
                stream.write(kindTag);
                break;
            case DateTime32:
                stream.write(binTag);
                BinaryStreamUtils.writeString(stream, typeColumn.getTimeZoneOrDefault(TimeZone.getDefault()).getID());
                break;
            case DateTime64:
                stream.write(binTag);
                BinaryStreamUtils.writeUnsignedInt8(stream, typeColumn.getScale());
                BinaryStreamUtils.writeString(stream, typeColumn.getTimeZoneOrDefault(TimeZone.getDefault()).getID());
                break;
            case Array:
                stream.write(binTag);
                ClickHouseColumn arrayElemColumn = typeColumn.getNestedColumns().get(0);
                writeDynamicTypeTag(stream, arrayElemColumn);
                break;
            case Map:
                stream.write(binTag);
                // 0x27<key_type_encoding><value_type_encoding>
                writeDynamicTypeTag(stream, typeColumn.getKeyInfo());
                writeDynamicTypeTag(stream, typeColumn.getValueInfo());
                break;
            case Tuple:
                // Tuple(T1, ..., TN)
                //  0x1F<var_uint_number_of_elements><nested_type_encoding_1>...<nested_type_encoding_N>
                stream.write(0x1F);
                // or
                // Tuple(name1 T1, ..., nameN TN)
                //  0x20<var_uint_number_of_elements><var_uint_name_size_1><name_data_1><nested_type_encoding_1>...<var_uint_name_size_N><name_data_N><nested_type_encoding_N>
                stream.write(0x20);
                break;
            case Variant:
                stream.write(binTag);
                break;
            case Dynamic:
                stream.write(binTag);
                break;
            case JSON:
                stream.write(binTag);
                break;
            case SimpleAggregateFunction:
            case AggregateFunction:
                // A SimpleAggregateFunction inside a Dynamic column has to be encoded as
                // 0x2E <var_uint function_name_size> <function_name> <var_uint number_of_parameters>
                // <parameter_1>...<parameter_N> <var_uint number_of_arguments>
                // <argument_type_encoding_1>...<argument_type_encoding_N> (an AggregateFunction
                // additionally carries a var_uint version). The name and the argument types are what
                // identify the aggregate state, so a bare tag byte is not a valid encoding: the server
                // keeps reading the function name out of the bytes that follow, consuming the value and
                // desynchronizing the RowBinary stream (it fails with ATTEMPT_TO_READ_AFTER_EOF).
                // The client never infers either type from a Java value (valueToColumnForDynamicType
                // only yields Array/Map/scalar types) and BinaryStreamReader.readDynamicData cannot
                // read them back, so reject explicitly instead of emitting an unparseable tag.
                // AggregateFunction has no binary tag assigned yet and is already rejected above by
                // the binTag == -1 branch; it is grouped here so it stays rejected if one is added.
                throw new ClientException("Serializing a " + dt.name()
                        + " value inside a Dynamic column is not supported");
            case Time64:
                stream.write(binTag);
                BinaryStreamUtils.writeUnsignedInt8(stream, dt.getMaxPrecision());
                break;
            case QBit:
                // A QBit inside a Dynamic/Variant/JSON column would have to be encoded as
                // 0x36 <element_type_encoding> <var_uint dimension> to round-trip with
                // BinaryStreamReader.readDynamicData. The client never infers a QBit type from a
                // Java value (valueToColumnForDynamicType only yields Array/Map/scalar types), so
                // this path is unreachable through the public write API. Reject explicitly rather
                // than fall through to the default branch and emit a bare 0x36 tag that the reader
                // cannot parse and that would desynchronize the RowBinary stream. Reading a
                // server-sent QBit inside a Dynamic column IS supported (see
                // BinaryStreamReader.readDynamicData).
                throw new ClientException("Serializing a QBit value inside a Dynamic column is not supported");
            default:
                stream.write(binTag);
        }
    }

    /**
     DO NOT USE - part of internal API that will be changed
     */
    public static void serializeArrayData(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        if (value == null) {
            writeVarInt(stream, 0);
            return;
        }

        boolean isArray = value.getClass().isArray();
        if (value instanceof List<?> || isArray) {
            List<?> list = isArray ? null : (List<?>)value;
            int len = isArray ? Array.getLength(value) : list.size();

            writeVarInt(stream, len);
            for (int i = 0; i < len; i++) {
                Object val = isArray? Array.get(value, i) : list.get(i);
                if (column.getArrayNestedLevel() == 1 && column.getArrayBaseColumn().isNullable()) {
                    if (val == null) {
                        writeNull(stream);
                        continue;
                    }
                    writeNonNull(stream);
                }
                serializeData(stream, val, column.getNestedColumns().get(0));
            }
        } else {
            // Without this the method would return having written nothing at all for the column - not even the
            // var-int length - and the bytes of the next column would be read as this column's length prefix,
            // misframing the rest of the row.
            throw new ClientException("Cannot write value of class " + value.getClass()
                    + " into column with array type " + column.getOriginalTypeName());
        }
    }

    /**
     * Serializes a {@code QBit(element_type, dimension)} value. On the wire a {@code QBit} is
     * transmitted exactly like {@code Array(element_type)} — a var-int length followed by that many
     * element values — but the element count is fixed and must equal the declared dimension. The
     * count is validated up-front so a wrong-sized (including empty) vector fails fast on the client
     * with a clear message instead of a late server {@code SERIALIZATION_ERROR}, mirroring the
     * client-side length enforcement already applied to the other fixed-size type,
     * {@code FixedString(N)}. A non-null value that is neither a Java array nor a {@code List} cannot
     * carry a vector and is rejected as well — otherwise it would fall through to
     * {@link #serializeArrayData} and write no bytes for the column, desynchronizing the
     * {@code RowBinary} stream and corrupting the columns that follow.
     * <p>
     * A {@code null} value is rejected for the same reason: a fixed-dimension {@code QBit} cannot be
     * represented by {@code null}. A top-level {@code null} non-nullable {@code QBit} is already
     * rejected by
     * {@link com.clickhouse.client.api.data_formats.RowBinaryFormatSerializer#writeValuePreamble},
     * but a {@code QBit} nested inside a container ({@code Tuple}/{@code Map}/{@code Array}) is written
     * through {@link #serializeNestedData}, which does not route a non-nullable element through that
     * preamble; without this guard the {@code null} would delegate to {@link #serializeArrayData} and
     * be written as a zero-length vector (var-int {@code 0}), again desynchronizing the stream. (A
     * {@code Nullable(QBit)} {@code null} never reaches here: its null-marker is written earlier by the
     * preamble or by {@link #serializeNestedData}, which then return.)
     */
    private static void serializeQBitData(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        if (value == null) {
            throw new IllegalArgumentException("QBit column '" + column.getColumnName()
                    + "' cannot be null; expected exactly " + column.getPrecision() + " elements");
        }
        int length;
        if (value.getClass().isArray()) {
            length = Array.getLength(value);
        } else if (value instanceof List) {
            length = ((List<?>) value).size();
        } else {
            throw new IllegalArgumentException("QBit column '" + column.getColumnName()
                    + "' expects a Java array or List of its element type but got "
                    + value.getClass().getName());
        }
        int dimension = column.getPrecision();
        if (length != dimension) {
            throw new IllegalArgumentException("QBit column '" + column.getColumnName()
                    + "' expects exactly " + dimension + " elements but got " + length);
        }
        serializeArrayData(stream, value, column);
    }

    /**
     DO NOT USE - part of internal API that will be changed
     */
    public static void serializeTupleData(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        //Serialize the tuple to the stream
        //The tuple is a list of values
        if (value instanceof List) {
            List<?> values = (List<?>) value;
            for (int i = 0; i < values.size(); i++) {
                serializeNestedData(stream, values.get(i), column.getNestedColumns().get(i));
            }
        } else if (value.getClass().isArray()) {
            // TODO: this code uses reflection - we might need to measure it and find faster solution.
            for (int i = 0; i < Array.getLength(value); i++) {
                serializeNestedData(stream, Array.get(value, i), column.getNestedColumns().get(i));
            }
        } else {
            throw new IllegalArgumentException("Cannot serialize " + value + " as a tuple");
        }
    }

    /**
     DO NOT USE - part of internal API that will be changed
     */
    public static void serializeMapData(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        //Serialize the map to the stream
        //The map is a list of key-value pairs
        Map<?, ?> map = (Map<?, ?>) value;
        writeVarInt(stream, map.size());
        map.forEach((key, val) -> {
            try {
                serializePrimitiveData(stream, key, Objects.requireNonNull(column.getKeyInfo()));
                serializeNestedData(stream, val, Objects.requireNonNull(column.getValueInfo()));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    private static void serializePrimitiveData(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        //Handle null values
        if (value == null && column.isNullable()) {//Only nullable columns can have null values
            BinaryStreamUtils.writeNull(stream);
            return;
        }

        //Serialize the value to the stream based on the type
        switch (column.getDataType()) {
            // For integer types, the conversion checks the range of the column type,
            // so the value is written with a writer that does not check it again.
            case Int8:
                BinaryStreamUtils.writeInt8(stream, (byte) convertToLong(value, column));
                break;
            case Int16:
                BinaryStreamUtils.writeInt16(stream, (short) convertToLong(value, column));
                break;
            case Int32:
                BinaryStreamUtils.writeInt32(stream, (int) convertToLong(value, column));
                break;
            case Int64:
                BinaryStreamUtils.writeInt64(stream, convertToLong(value, column));
                break;
            case Int128:
                BinaryStreamUtils.writeInt128(stream, convertToBigInteger(value, column));
                break;
            case Int256:
                BinaryStreamUtils.writeInt256(stream, convertToBigInteger(value, column));
                break;
            case UInt8:
                BinaryStreamUtils.writeInt8(stream, (byte) convertToLong(value, column));
                break;
            case UInt16:
                BinaryStreamUtils.writeInt16(stream, (short) convertToLong(value, column));
                break;
            case UInt32:
                BinaryStreamUtils.writeInt32(stream, (int) convertToLong(value, column));
                break;
            case UInt64:
                BinaryStreamUtils.writeInt64(stream, convertToBigInteger(value, column).longValue());
                break;
            case UInt128:
                BinaryStreamUtils.writeInt128(stream, convertToBigInteger(value, column));
                break;
            case UInt256:
                BinaryStreamUtils.writeInt256(stream, convertToBigInteger(value, column));
                break;
            case BFloat16:
                BinaryStreamUtils.writeBFloat16(stream, (float) value);
                break;
            case Float32:
                BinaryStreamUtils.writeFloat32(stream, NumberConverter.toFloat(value));
                break;
            case Float64:
                BinaryStreamUtils.writeFloat64(stream, NumberConverter.toDouble(value));
                break;
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                BinaryStreamUtils.writeDecimal(stream, NumberConverter.toBigDecimal(value), column.getPrecision(), column.getScale());
                break;
            case Bool:
                BinaryStreamUtils.writeBoolean(stream, (Boolean) value);
                break;
            case String:
                if (value instanceof byte[]) {
                    BinaryStreamUtils.writeString(stream, (byte[]) value);
                } else if (value instanceof StringValue) {
                    BinaryStreamUtils.writeString(stream, ((StringValue) value).toByteArray());
                } else {
                    BinaryStreamUtils.writeString(stream, convertToString(value));
                }
                break;
            case FixedString:
                if (value instanceof byte[]) {
                    writeFixedStringBytes(stream, (byte[]) value, column.getPrecision());
                } else if (value instanceof StringValue) {
                    writeFixedStringBytes(stream, ((StringValue) value).toByteArray(), column.getPrecision());
                } else {
                    BinaryStreamUtils.writeFixedString(stream, convertToString(value), column.getPrecision());
                }
                break;
            case Date:
                writeDate(stream, value, DataTypeConverter.UTC_ZONE_ID); // TODO: check
                break;
            case Date32:
                writeDate32(stream, value, DataTypeConverter.UTC_ZONE_ID); // TODO: check
                break;
            case DateTime: {
                ZoneId zoneId = column.getTimeZone() == null ? DataTypeConverter.UTC_ZONE_ID : column.getTimeZone().toZoneId();
                writeDateTime(stream, value, zoneId);
                break;
            }
            case DateTime64: {
                ZoneId zoneId = column.getTimeZone() == null ? DataTypeConverter.UTC_ZONE_ID : column.getTimeZone().toZoneId();
                writeDateTime64(stream, value, column.getScale(), zoneId);
                break;
            }
            case Time:
                BinaryStreamUtils.writeInt32(stream, convertToInteger(value));
                break;
            case Time64:
                serializeTime64(stream, value);
                break;
            case UUID:
                BinaryStreamUtils.writeUuid(stream, value instanceof String ? UUID.fromString((String) value) : (UUID) value);
                break;
            case Enum8:
            case Enum16:
                serializeEnumData(stream, column, value);
                break;
            case IPv4:
                BinaryStreamUtils.writeInet4Address(stream, (Inet4Address) value);
                break;
            case IPv6:
                BinaryStreamUtils.writeInet6Address(stream, (Inet6Address) value);
                break;
            case JSON:
                serializeJSON(stream, value);
                break;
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
                serializeInterval(stream, column, value);
                break;
            case Nothing:
                // no value is expected to be written. Used mainly for Dynamic when NULL
                break;
            default:
                throw new UnsupportedOperationException("Unsupported data type: " + column.getDataType());
        }
    }

    public static void serializeInterval(OutputStream stream, ClickHouseColumn column, Object value) throws IOException {
        long v;

        if (value instanceof Duration) {
            Duration d = (Duration) value;
            switch (column.getDataType()) {
                case IntervalMillisecond:
                    v = d.toMillis();
                    break;
                case IntervalNanosecond:
                    v = d.toNanos();
                    break;
                case IntervalMicrosecond:
                    v = d.toNanos() / 1000;
                    break;
                case IntervalSecond:
                    v = d.getSeconds();
                    break;
                case IntervalMinute:
                    v = d.toMinutes();
                    break;
                case IntervalHour:
                    v = d.toHours();
                    break;
                case IntervalDay:
                    v = d.toDays();
                    break;
                default:
                    throw new UnsupportedOperationException("Cannot convert Duration to " + column.getDataType());
            }
        } else if (value instanceof Period) {
            Period p = (Period) value;
            switch (column.getDataType()) {
                case IntervalDay:
                    v = p.toTotalMonths() * 30 + p.getDays();
                    break;
                case IntervalWeek:
                    v = (p.toTotalMonths() * 30 + p.getDays()) / 7;
                    break;
                case IntervalMonth:
                    v = p.toTotalMonths() + p.getDays() / 30;
                    break;
                case IntervalQuarter:
                    v = (p.toTotalMonths() + (p.getDays() / 30)) / 3;
                    break;
                case IntervalYear:
                    v = (p.toTotalMonths() + (p.getDays() / 30)) / 12;
                    break;
                default:
                    throw new UnsupportedOperationException("Cannot convert Period to " + column.getDataType());
            }
        } else {
            throw new UnsupportedOperationException("Cannot convert " + value.getClass() + " to " + column.getDataType());
        }
        BinaryStreamUtils.writeUnsignedInt64(stream, v);
    }

    private static void serializeTime64(OutputStream stream, Object value) throws IOException {
        if (value instanceof BigInteger) {
            BinaryStreamUtils.writeUnsignedInt64(stream, (BigInteger) value);
        } else if (value instanceof Long) {
            BinaryStreamUtils.writeUnsignedInt64(stream, (Long) value);
        } else if (value instanceof Instant) {
            BinaryStreamUtils.writeUnsignedInt64(stream, BigInteger.valueOf(((Instant) value).getEpochSecond() * 1_000_000_000L)
                    .add(BigInteger.valueOf(((Instant) value).getNano())));
        } else {
            throw new UnsupportedOperationException("Cannot convert " + value.getClass() + " to Time64");
        }
    }

    public static void serializeEnumData(OutputStream stream, ClickHouseColumn column, Object value) throws IOException {
        if (value == null) {
            throw new IllegalArgumentException("Cannot write NULL into non-nullable Enum column " + column.getColumnName()
                    + " of type " + column.getOriginalTypeName());
        }
        int enumValue = -1;
        if (value instanceof String) {
            enumValue = column.getEnumConstants().value((String) value);
        } else if (value instanceof Number) {
            enumValue = ((Number) value).intValue();
        } else if (value instanceof Enum<?>) {
            enumValue = ((Enum<?>)value).ordinal();
        } else {
            throw new IllegalArgumentException("Cannot write value of class " + value.getClass() + " into column with Enum type " + column.getOriginalTypeName());
        }

        if (column.getDataType() == ClickHouseDataType.Enum8) {
            BinaryStreamUtils.writeInt8(stream, enumValue);
        } else if (column.getDataType() == ClickHouseDataType.Enum16) {
            BinaryStreamUtils.writeInt16(stream, enumValue);
        } else {
            throw new ClientException("Bug! serializeEnumData() was called for " + column.getDataType());
        }
    }

    public static void serializeJSON(OutputStream stream, Object value) throws IOException {
        if (value instanceof String) {
            BinaryStreamUtils.writeString(stream, (String)value);
        } else {
            throw new UnsupportedOperationException("Serialization of Java object to JSON is not supported yet.");
        }
    }

    public static void serializerVariant(OutputStream out, ClickHouseColumn column, Object value) throws IOException {
        int typeOrdNum = column.getVariantOrdNum(value);
        if (typeOrdNum != -1) {
            BinaryStreamUtils.writeUnsignedInt8(out, typeOrdNum);
            serializeData(out, value, column.getNestedColumns().get(typeOrdNum));
        } else {
            throw new IllegalArgumentException("Cannot write value of class " + (value == null ? "<null value>" : value.getClass())
                    + " into column with variant type " + column.getOriginalTypeName());
        }
    }

    public static void serializerGeometry(OutputStream out, ClickHouseColumn column, Object value) throws IOException {
        int typeOrdNum = column.getGeometryVariantOrdNum(value);
        if (typeOrdNum == -1) {
            int dimensions = getArrayDimensions(value);
            if (isValidGeometryShape(value, dimensions)) {
                typeOrdNum = column.getGeometryVariantOrdNum(dimensions);
            }
        }
        if (typeOrdNum != -1) {
            BinaryStreamUtils.writeUnsignedInt8(out, typeOrdNum);
            serializeData(out, value, column.getNestedColumns().get(typeOrdNum));
        } else {
            throw new IllegalArgumentException(
                    "Cannot write value of class " + (value == null ? "<null value>" : value.getClass())
                            + " into column with geometry type "
                            + column.getOriginalTypeName());
        }
    }

    static int getArrayDimensions(Object value) {
        if (value instanceof double[] || value instanceof Double[]) {
            return 1;
        } else if (value instanceof double[][] || value instanceof Double[][]) {
            return 2;
        } else if (value instanceof double[][][] || value instanceof Double[][][]) {
            return 3;
        } else if (value instanceof double[][][][] || value instanceof Double[][][][]) {
            return 4;
        } else if (value == null) {
            return -1;
        }

        if (value instanceof List<?>) {
            Object nestedValue = firstNonNullListElement((List<?>) value);
            if (nestedValue == null) {
                return 1;
            }

            int nestedDimensions = getArrayDimensions(nestedValue);
            return nestedDimensions > 0 ? nestedDimensions + 1 : 1;
        } else if (!value.getClass().isArray()) {
            return -1;
        }

        Class<?> componentType = value.getClass();
        int dimensions = 0;
        while (componentType.isArray()) {
            dimensions++;
            componentType = componentType.getComponentType();
        }

        if (componentType != Object.class) {
            return dimensions;
        }

        Object nestedValue = firstNonNullArrayElement(value);
        if (nestedValue == null) {
            return dimensions;
        }

        int nestedDimensions = getArrayDimensions(nestedValue);
        return nestedDimensions > 0 ? dimensions + nestedDimensions : dimensions;
    }

    private static Object firstNonNullListElement(List<?> value) {
        for (Object item : value) {
            if (item != null) {
                return item;
            }
        }

        return null;
    }

    private static boolean isValidGeometryShape(Object value, int dimensions) {
        if (value == null || dimensions < 1) {
            return false;
        }

        if (dimensions == 1) {
            return getGeometryLength(value) == 2
                    && getGeometryElement(value, 0) instanceof Number
                    && getGeometryElement(value, 1) instanceof Number;
        }

        int len = getGeometryLength(value);
        if (len < 0) {
            return false;
        }

        for (int i = 0; i < len; i++) {
            Object element = getGeometryElement(value, i);
            if (element == null || !isArrayOrList(element) || !isValidGeometryShape(element, dimensions - 1)) {
                return false;
            }
        }

        return true;
    }

    private static boolean isArrayOrList(Object value) {
        return value instanceof List<?> || value.getClass().isArray();
    }

    private static int getGeometryLength(Object value) {
        if (value instanceof List<?>) {
            return ((List<?>) value).size();
        } else if (value != null && value.getClass().isArray()) {
            return Array.getLength(value);
        }

        return -1;
    }

    private static Object getGeometryElement(Object value, int index) {
        if (value instanceof List<?>) {
            return ((List<?>) value).get(index);
        } else if (value != null && value.getClass().isArray()) {
            return Array.get(value, index);
        }

        return null;
    }

    private static Object firstNonNullArrayElement(Object value) {
        for (int i = 0, len = Array.getLength(value); i < len; i++) {
            Object item = Array.get(value, i);
            if (item != null) {
                return item;
            }
        }

        return null;
    }

    private static final ClickHouseColumn GEO_POINT_TUPLE = ClickHouseColumn.parse("geopoint Tuple(Float64, Float64)").get(0);
    private static final ClickHouseColumn GEO_RING_ARRAY = ClickHouseColumn.parse("georing Array(Tuple(Float64, Float64))").get(0);
    private static final ClickHouseColumn GEO_POLYGON_ARRAY = ClickHouseColumn.parse("geopolygin Array(Array(Tuple(Float64, Float64)))").get(0);
    private static final ClickHouseColumn GEO_MULTI_POLYGON_ARRAY = ClickHouseColumn.parse("geomultipolygin Array(Array(Array(Tuple(Float64, Float64))))").get(0);

    public static void serializeAggregateFunction(OutputStream stream, Object value, ClickHouseColumn column) throws IOException {
        if (column.getAggregateFunction() == ClickHouseAggregateFunction.groupBitmap) {
            if (value == null) {
                throw new IllegalArgumentException("Cannot serialize null value for aggregate function: " + column.getAggregateFunction());
            } else if (value instanceof ClickHouseBitmap) {
                stream.write(((ClickHouseBitmap)value).toBytes()); // TODO: review toBytes() implementation - it can be simplified
            } else {
                throw new IllegalArgumentException("Cannot serialize value of type " + value.getClass() + " for aggregate function: " + column.getAggregateFunction());
            }
        } else {
            throw new UnsupportedOperationException("Unsupported aggregate function: " + column.getAggregateFunction());
        }
    }

    public static Integer convertToInteger(Object value) {
        if (value instanceof Integer) {
            return (Integer) value;
        } else if (value instanceof Number) {
            return ((Number) value).intValue();
        } else if (value instanceof String) {
            return Integer.parseInt((String) value);
        } else if (value instanceof Boolean) {
            return ((Boolean) value) ? 1 : 0;
        } else {
            throw new IllegalArgumentException("Cannot convert " + value + " to Integer");
        }
    }

    public static Long convertToLong(Object value) {
        if (value instanceof Long) {
            return (Long) value;
        } else if (value instanceof Number) {
            return ((Number) value).longValue();
        } else if (value instanceof String) {
            return Long.parseLong((String) value);
        } else if (value instanceof Boolean) {
            return ((Boolean) value) ? 1L : 0L;
        } else {
            throw new IllegalArgumentException("Cannot convert " + value + " to Long");
        }
    }

    /**
     * Converts a value for an integer column of at most 64 bits ({@code Int8} to {@code Int64}, {@code UInt8} to
     * {@code UInt32}) to the column type.
     *
     * @throws IllegalArgumentException if the value cannot be converted or does not fit the column type
     */
    private static long convertToLong(Object value, ClickHouseColumn column) {
        long v;
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            v = ((Number) value).longValue();
        } else if ((value instanceof Double || value instanceof Float)
                && ((Number) value).doubleValue() >= -0x1p63 && ((Number) value).doubleValue() < 0x1p63) {
            v = (long) ((Number) value).doubleValue();
        } else if (value instanceof String) {
            v = Long.parseLong((String) value);
        } else {
            return convertToBigInteger(value, column).longValue();
        }
        int bitLength = Long.SIZE - Long.numberOfLeadingZeros(v < 0 ? ~v : v);
        if (!fitsIntegerType(Long.signum(v), bitLength, column.getDataType())) {
            throw integerOutOfRange(value, column.getDataType());
        }
        return v;
    }

    /**
     * Converts a value for an integer column to the column type.
     *
     * @throws IllegalArgumentException if the value cannot be converted or does not fit the column type
     */
    private static BigInteger convertToBigInteger(Object value, ClickHouseColumn column) {
        BigInteger v = convertToBigInteger(value);
        if (!fitsIntegerType(v.signum(), v.bitLength(), column.getDataType())) {
            throw integerOutOfRange(value, column.getDataType());
        }
        return v;
    }

    /**
     * Checks the range of an integer type with N bits: a signed type holds -2^(N-1) to 2^(N-1)-1, so the value
     * needs fewer than N bits; an unsigned type holds 0 to 2^N-1. The bit length does not include the sign bit,
     * as in {@link BigInteger#bitLength()}.
     */
    private static boolean fitsIntegerType(int signum, int bitLength, ClickHouseDataType type) {
        int bits = type.getByteLength() * Byte.SIZE;
        return type.isSigned() ? bitLength < bits : signum >= 0 && bitLength <= bits;
    }

    private static IllegalArgumentException integerOutOfRange(Object value, ClickHouseDataType type) {
        int bits = type.getByteLength() * Byte.SIZE;
        BigInteger min = type.isSigned() ? BigInteger.ONE.shiftLeft(bits - 1).negate() : BigInteger.ZERO;
        BigInteger max = BigInteger.ONE.shiftLeft(type.isSigned() ? bits - 1 : bits).subtract(BigInteger.ONE);
        return new IllegalArgumentException("Cannot convert " + value + " to " + type.name()
                + ": the value is out of range [" + min + ", " + max + "]");
    }

    /**
     * Converts a value for an integer column to {@link BigInteger}. A fractional part is dropped, but the
     * integer part is kept exactly, so a range check of the column type sees the real value.
     */
    private static BigInteger convertToBigInteger(Object value) {
        if (value instanceof BigInteger) {
            return (BigInteger) value;
        } else if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return BigInteger.valueOf(((Number) value).longValue());
        } else if (value instanceof Double || value instanceof Float) {
            double d = ((Number) value).doubleValue();
            if (d >= -0x1p63 && d < 0x1p63) {
                return BigInteger.valueOf((long) d);
            } else if (Double.isNaN(d) || Double.isInfinite(d)) {
                throw new IllegalArgumentException("Cannot convert " + value + " to BigInteger");
            }
            return new BigDecimal(d).toBigInteger();
        } else if (value instanceof BigDecimal) {
            return toIntegerPart((BigDecimal) value);
        } else if (value instanceof Number) {
            // In the long range, longValue() is exact for an integer and drops the fraction of another number.
            // Out of it, only the text keeps all digits, for example of UnsignedLong or a BigDecimal-based number.
            Number number = (Number) value;
            double d = number.doubleValue();
            if (d > -0x1p63 && d < 0x1p63) {
                return BigInteger.valueOf(number.longValue());
            }
            try {
                return toIntegerPart(new BigDecimal(number.toString()));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Cannot convert " + value + " to BigInteger", e);
            }
        } else {
            return NumberConverter.toBigInteger(value);
        }
    }

    /** 2^256 has 78 decimal digits, so a value with more integer digits fits no integer column. */
    private static final int MAX_INTEGER_DIGITS = 78;

    /**
     * Returns the integer part of the value. The number of integer digits is checked first, because
     * {@link BigDecimal#toBigInteger()} on a short value such as {@code 1E+500000000} or {@code 1E-500000000}
     * computes a power of ten with hundreds of millions of digits.
     */
    private static BigInteger toIntegerPart(BigDecimal value) {
        long integerDigits = (long) value.precision() - value.scale();
        if (value.signum() == 0 || integerDigits <= 0) {
            return BigInteger.ZERO;
        }
        if (integerDigits > MAX_INTEGER_DIGITS) {
            throw new IllegalArgumentException("Cannot convert " + value + " to BigInteger: " + integerDigits
                    + " integer digits do not fit any integer type");
        }
        return value.toBigInteger();
    }

    public static String convertToString(Object value) {
        return java.lang.String.valueOf(value);
    }

    /**
     * Used from the bytecode generated by {@link #compilePOJOSetter(Method, ClickHouseColumn)}.
     * Does all needed conversions so have to accept Object instead of specific value type.
     *
     * @param value value returned by {@code BinaryStreamReader.readValue}
     * @return the decoded string, or {@code null}
     */
    public static String stringValueToString(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof StringValue) {
            return ((StringValue) value).asString();
        }
        return (String) value;
    }

    /**
     * Used from the bytecode generated by {@link #compilePOJOSetter(Method, ClickHouseColumn)}.
     * Does all needed conversions so have to accept Object instead of specific value type.
     *
     * @param value value returned by {@code BinaryStreamReader.readValue}
     * @return the raw bytes, or {@code null}
     */
    public static byte[] stringValueToByteArray(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof StringValue) {
            return ((StringValue) value).toByteArray();
        }
        if (value instanceof String) {
            return ((String) value).getBytes(StandardCharsets.UTF_8);
        }
        return (byte[]) value;
    }

    /**
     * Writes raw bytes as a ClickHouse {@code FixedString(length)} value. The bytes are written as-is and
     * right-padded with zero bytes when shorter than {@code length}.
     *
     * @param stream output stream
     * @param value  raw bytes
     * @param length fixed string length
     * @throws IOException when failed to write to the stream
     */
    public static void writeFixedStringBytes(OutputStream stream, byte[] value, int length) throws IOException {
        if (value.length > length) {
            throw new IllegalArgumentException("Value of length " + value.length +
                    " is longer than FixedString(" + length + ")");
        }
        stream.write(value);
        for (int i = value.length; i < length; i++) {
            stream.write(0);
        }
    }

    public static <T extends Enum<T>> Set<T> parseEnumList(String value, Class<T> enumType) {
        Set<T> values = new HashSet<>();
        for (StringTokenizer causes = new StringTokenizer(value, Client.VALUES_LIST_DELIMITER); causes.hasMoreTokens(); ) {
            values.add(Enum.valueOf(enumType, causes.nextToken()));
        }
        return values;
    }

    public static boolean numberToBoolean(Number value) {
        return value.doubleValue() != 0;
    }

    public static boolean convertToBoolean(Object value) {
        if (value instanceof Boolean) {
            return (Boolean) value;
        } else if (value instanceof BigInteger) {
            return ((BigInteger) value).compareTo(BigInteger.ZERO) != 0;
        } else if (value instanceof BigDecimal) {
            return ((BigDecimal) value).compareTo(BigDecimal.ZERO) != 0;
        } else if (value instanceof Number) {
            return ((Number) value).longValue() != 0;
        } else if (value instanceof String) {
            return Boolean.parseBoolean((String) value);
        } else {
            throw new IllegalArgumentException("Cannot convert " + value + " to Boolean");
        }
    }

    public static List<?> convertArrayValueToList(Object value) {
        if (value instanceof BinaryStreamReader.ArrayValue) {
            return ((BinaryStreamReader.ArrayValue) value).asList();
        } else if (value.getClass().isArray()) {
            return  Arrays.stream(((Object[]) value)).collect(Collectors.toList());
        } else if (value instanceof List) {
            return (List<?>) value;
        } else {
            throw new IllegalArgumentException("Cannot convert " + value + " ('" + value.getClass() + "') to list");
        }
    }

    /**
     *
     * @param setterMethod
     * @param column
     * @return
     * @see ClickHouseDataType#toPrimitiveType(Class)
     * @see BinaryStreamReader#isReadToPrimitive(ClickHouseDataType)
     * @see SerializerUtils#stringValueToString(Object)
     * @see SerializerUtils#stringValueToByteArray(Object)
     * @see SerializerUtils#binaryReaderMethodForType(MethodVisitor, Class, ClickHouseDataType)
     * @see SerializerUtils#unsignedLongReaderMethodForType(MethodVisitor, Class)
     * @see SerializerUtils#convertToBoolean(Object)
     * @see BinaryStreamReader#readBigIntegerLE(int, boolean)
     * @see SerializerUtils#intToOpcode(Class)
     * @see SerializerUtils#longToOpcode(Class)
     * @see SerializerUtils#floatToOpcode(Class)
     * @see SerializerUtils#doubleToOpcode(Class)
     * @see BinaryStreamReader#readNullMarkerForPrimitive(ClickHouseColumn, String)
     * @see BinaryStreamReader#readValue(ClickHouseColumn, Class)
     * @see BinaryStreamReader#readByte()
     * @see BinaryStreamReader#readUnsignedByte()
     * @see BinaryStreamReader#readShortLE()
     * @see BinaryStreamReader#readUnsignedShortLE()
     * @see BinaryStreamReader#readIntLE()
     * @see BinaryStreamReader#readUnsignedIntLE()
     * @see BinaryStreamReader#readLongLE()
     * @see BinaryStreamReader#readFloatLE()
     * @see BinaryStreamReader#readDoubleLE()
     * @see java.util.Arrays#asList(Object[])
     */
    public static POJOFieldDeserializer compilePOJOSetter(Method setterMethod, ClickHouseColumn column) {
        Class<?> dtoClass = setterMethod.getDeclaringClass();

        // creating a new class to implement POJOSetter which will call the setter method to set column value
        final String pojoSetterClassName = (dtoClass.getName() + setterMethod.getName()).replace('.', '/');
        ClassWriter writer = new ClassWriter(ClassWriter.COMPUTE_MAXS);
        writer.visit(Opcodes.V1_8, ACC_PUBLIC, pojoSetterClassName
                , null, "java/lang/Object",
                new String[]{POJOFieldDeserializer.class.getName().replace('.', '/')});


        // constructor method
        {
            MethodVisitor mv = writer.visitMethod(ACC_PUBLIC, "<init>", "()V", null, null);
            mv.visitVarInsn(ALOAD, 0);
            mv.visitMethodInsn(INVOKESPECIAL,
                    "java/lang/Object",
                    "<init>",
                    "()V");
            mv.visitInsn(RETURN);
            mv.visitMaxs(0, 0);
            mv.visitEnd();
        }

        /*
         * Next code will generate instance of POJOSetter that will
         * call BinaryStreamReader.read* method to read value from stream
         *
         */
        // setter setValue(Object obj, Object value) impl
        {
            MethodVisitor mv = writer.visitMethod(ACC_PUBLIC, "setValue",
                    Type.getMethodDescriptor(Type.VOID_TYPE,
                            Type.getType(Object.class), Type.getType(BinaryStreamReader.class),
                            Type.getType(ClickHouseColumn.class)), null, new String[]{"java/io/IOException"});

            Class<?> targetType = setterMethod.getParameterTypes()[0];
            Class<?> targetPrimitiveType = ClickHouseDataType.toPrimitiveType(targetType); // will return object class if no primitive


            mv.visitCode();
            mv.visitVarInsn(ALOAD, 1); // load target object
            mv.visitTypeInsn(CHECKCAST, Type.getInternalName(dtoClass));
            mv.visitVarInsn(ALOAD, 2); // load reader

            if (targetType.isPrimitive() && BinaryStreamReader.isReadToPrimitive(column.getDataType())) {
                nullMarkerReaderForPrimitive(mv, targetType);
                binaryReaderMethodForType(mv,
                        targetPrimitiveType, column.getDataType());
            } else if (targetType.isPrimitive() && column.getDataType() == ClickHouseDataType.UInt64) {
                nullMarkerReaderForPrimitive(mv, targetType);
                unsignedLongReaderMethodForType(mv, targetPrimitiveType);
            } else {
                mv.visitVarInsn(ALOAD, 3); // column
                // load target class into stack
                mv.visitLdcInsn(Type.getType(targetType));
                // call readValue method
                mv.visitMethodInsn(INVOKEVIRTUAL,
                        Type.getInternalName(BinaryStreamReader.class),
                        "readValue",
                        Type.getMethodDescriptor(
                                Type.getType(Object.class),
                                Type.getType(ClickHouseColumn.class),
                                Type.getType(Class.class)),
                        false);

                if (targetType == String.class) {
                    // call converter function
                    mv.visitMethodInsn(INVOKESTATIC,
                            Type.getInternalName(SerializerUtils.class),
                            "stringValueToString",
                            Type.getMethodDescriptor(Type.getType(String.class), Type.getType(Object.class)),
                            false);
                } else if (targetType == byte[].class) {
                    // call converter function
                    mv.visitMethodInsn(INVOKESTATIC,
                            Type.getInternalName(SerializerUtils.class),
                            "stringValueToByteArray",
                            Type.getMethodDescriptor(Type.getType(byte[].class), Type.getType(Object.class)),
                            false);
                } else if (List.class.isAssignableFrom(targetType) && column.getDataType() == ClickHouseDataType.Tuple) {
                    mv.visitTypeInsn(CHECKCAST, Type.getInternalName(Object[].class));
                    mv.visitMethodInsn(INVOKESTATIC,
                            Type.getInternalName(Arrays.class),
                            "asList",
                            Type.getMethodDescriptor(Type.getType(List.class), Type.getType(Object[].class)),
                            false);
                } else {
                    mv.visitTypeInsn(CHECKCAST, Type.getInternalName(targetType));
                    // cast to target type
                }
            }

            // finally call setter with the result of target class
            mv.visitMethodInsn(INVOKEVIRTUAL,
                    Type.getInternalName(dtoClass),
                    setterMethod.getName(),
                    Type.getMethodDescriptor(setterMethod),
                    false);

            mv.visitInsn(RETURN);
            mv.visitMaxs(3, 3);
            mv.visitEnd();
        }

        try {
            SerializerUtils.DynamicClassLoader loader = new SerializerUtils.DynamicClassLoader(dtoClass.getClassLoader());
            Class<?> clazz = loader.defineClass(pojoSetterClassName.replace('/', '.'), writer.toByteArray());
            return (POJOFieldDeserializer) clazz.getDeclaredConstructor().newInstance();
        } catch (Exception e) {
            throw new ClientException("Failed to compile setter for " + setterMethod.getName(), e);
        }
    }

    /**
     * Emits a call to {@link BinaryStreamReader#readNullMarkerForPrimitive(ClickHouseColumn, String)}. Values of a
     * nullable column are prefixed with a NULL marker on the wire regardless of the value itself, so a reader that goes
     * directly to a primitive read method has to consume that marker - otherwise the stream stays shifted by one byte
     * for the rest of the row. Nullability is decided by the callee from the column being read, not at compile time,
     * because the column of the result being read may differ from the one the setter was compiled for.
     *
     * @param mv - visitor of the method being generated
     * @param targetType - primitive type the value is read into
     */
    private static void nullMarkerReaderForPrimitive(MethodVisitor mv, Class<?> targetType) {
        mv.visitInsn(DUP); // reader
        mv.visitVarInsn(ALOAD, 3); // column
        mv.visitLdcInsn(targetType.getName());
        mv.visitMethodInsn(INVOKEVIRTUAL,
                Type.getInternalName(BinaryStreamReader.class),
                "readNullMarkerForPrimitive",
                Type.getMethodDescriptor(Type.VOID_TYPE,
                        Type.getType(ClickHouseColumn.class), Type.getType(String.class)),
                false);
    }

    /**
     * Emits reading of a {@code UInt64} value into a primitive variable. {@code UInt64} has no primitive counterpart
     * in Java, so the value is read as a {@link BigInteger} first and then converted with the matching
     * {@link Number} accessor ({@link BigInteger#longValue()}, {@link BigInteger#intValue()}, ...), which narrows a
     * value that does not fit the target type the same way a Java narrowing conversion does. A {@code long} holds
     * every {@code UInt64} value bit-for-bit and can be read back with {@link Long#toUnsignedString(long)}. A
     * {@code boolean} target is set to {@code true} for any non-zero value.
     *
     * @param mv - visitor of the method being generated
     * @param targetType - primitive type the value is read into
     */
    private static void unsignedLongReaderMethodForType(MethodVisitor mv, Class<?> targetType) {
        mv.visitLdcInsn(BinaryStreamReader.INT64_SIZE);
        mv.visitInsn(Opcodes.ICONST_1); // unsigned
        mv.visitMethodInsn(INVOKEVIRTUAL,
                Type.getInternalName(BinaryStreamReader.class),
                "readBigIntegerLE",
                Type.getMethodDescriptor(Type.getType(BigInteger.class), Type.INT_TYPE, Type.BOOLEAN_TYPE),
                false);

        if (targetType == boolean.class) {
            mv.visitMethodInsn(INVOKESTATIC,
                    Type.getInternalName(SerializerUtils.class),
                    "convertToBoolean",
                    Type.getMethodDescriptor(Type.BOOLEAN_TYPE, Type.getType(Object.class)),
                    false);
            return;
        }

        mv.visitMethodInsn(INVOKEVIRTUAL,
                Type.getInternalName(BigInteger.class),
                targetType.getSimpleName() + "Value",
                "()" + Type.getDescriptor(targetType),
                false);
    }

    private static void binaryReaderMethodForType(MethodVisitor mv, Class<?> targetType, ClickHouseDataType dataType) {
        String readerMethod = null;
        String readerMethodReturnType = null;
        int convertOpcode = -1;

        switch (dataType) {
            case Int8:
                readerMethod = "readByte";
                readerMethodReturnType = Type.getDescriptor(byte.class);
                break;
            case UInt8:
                readerMethod = "readUnsignedByte";
                readerMethodReturnType = Type.getDescriptor(short.class);
                break;
            case Int16:
                readerMethod = "readShortLE";
                readerMethodReturnType = Type.getDescriptor(short.class);
                break;
            case UInt16:
                readerMethod = "readUnsignedShortLE";
                readerMethodReturnType = Type.getDescriptor(int.class);
                convertOpcode = intToOpcode(targetType);
                break;
            case Int32:
                readerMethod = "readIntLE";
                readerMethodReturnType = Type.getDescriptor(int.class);
                convertOpcode = intToOpcode(targetType);
                break;
            case UInt32:
                readerMethod = "readUnsignedIntLE";
                readerMethodReturnType = Type.getDescriptor(long.class);
                convertOpcode = longToOpcode(targetType);
                break;
            case Int64:
                readerMethod = "readLongLE";
                readerMethodReturnType = Type.getDescriptor(long.class);
                convertOpcode = longToOpcode(targetType);
                break;
            case BFloat16:
                readerMethod = "readBFloat16LE";
                readerMethodReturnType = Type.getDescriptor(float.class);
                convertOpcode = floatToOpcode(targetType);
                break;
            case Float32:
                readerMethod = "readFloatLE";
                readerMethodReturnType = Type.getDescriptor(float.class);
                convertOpcode = floatToOpcode(targetType);
                break;
            case Float64:
                readerMethod = "readDoubleLE";
                readerMethodReturnType = Type.getDescriptor(double.class);
                convertOpcode = doubleToOpcode(targetType);
                break;
            case Enum8:
                readerMethod = "readByte";
                readerMethodReturnType = Type.getDescriptor(byte.class);
                break;
            case Enum16:
                readerMethod = "readShortLE";
                readerMethodReturnType = Type.getDescriptor(short.class);
                break;
            case Bool:
                readerMethod = "readByte";
                readerMethodReturnType = Type.getDescriptor(byte.class);
                break;
            default:
                throw new ClientException("Column type '" + dataType + "' cannot be set to a primitive type '" + targetType + "'");
        }

        mv.visitMethodInsn(INVOKEVIRTUAL,
                Type.getInternalName(BinaryStreamReader.class),
                readerMethod,
                "()" +readerMethodReturnType,
                false);
        if (convertOpcode != -1) {
            mv.visitInsn(convertOpcode);
        }
    }

    private static int intToOpcode(Class<?> targetType) {
        if (targetType == short.class) {
            return Opcodes.I2S;
        } else if (targetType == long.class) {
            return Opcodes.I2L;
        } else if (targetType == byte.class) {
            return Opcodes.I2B;
        } else if (targetType == char.class) {
            return Opcodes.I2C;
        } else if (targetType == float.class) {
            return Opcodes.I2F;
        } else if (targetType == double.class) {
            return Opcodes.I2D;
        }
        return -1;
    }

    private static int longToOpcode(Class<?> targetType) {
        if (targetType == int.class) {
            return Opcodes.L2I;
        } else if (targetType == float.class) {
            return Opcodes.L2F;
        } else if (targetType == double.class) {
            return Opcodes.L2D;
        }
        return -1;
    }

    private static int floatToOpcode(Class<?> targetType) {
        if (targetType == int.class) {
            return Opcodes.F2I;
        } else if (targetType == long.class) {
            return Opcodes.F2L;
        } else if (targetType == double.class) {
            return Opcodes.F2D;
        }
        return -1;
    }

    private static int doubleToOpcode(Class<?> targetType) {
        if (targetType == int.class) {
            return Opcodes.D2I;
        } else if (targetType == long.class) {
            return Opcodes.D2L;
        } else if (targetType == float.class) {
            return Opcodes.D2F;
        }
        return -1;
    }

    public static class DynamicClassLoader extends ClassLoader {

        public DynamicClassLoader(ClassLoader classLoader) {
            super(classLoader);
        }
        public Class<?> defineClass(String name, byte[] code) throws ClassNotFoundException {
            return super.defineClass(name, code, 0, code.length);
        }
    }

    public static void writeVarInt(OutputStream output, long value) throws IOException {
        // reference code https://github.com/ClickHouse/ClickHouse/blob/abe314feecd1647d7c2b952a25da7abf5c19f352/src/IO/VarInt.h#L187
        for (int i = 0; i < 9; i++) {
            byte b = (byte) (value & 0x7F);

            if (value > 0x7F) {
                b |= 0x80;
            }

            output.write(b);
            value >>= 7;

            if (value == 0) {
                return;
            }
        }
    }

    public static void writeNull(OutputStream output) throws IOException {
        writeBoolean(output, true);
    }

    public static void writeNonNull(OutputStream output) throws IOException {
        writeBoolean(output, false);
    }

    public static void writeBoolean(OutputStream output, boolean value) throws IOException {
        output.write(value ? 1 : 0);
    }

    public static void writeDate(OutputStream output, Object value, ZoneId targetTz) throws IOException {
        int epochDays = 0;
        if (value instanceof LocalDate) {
            LocalDate d = (LocalDate) value;
            epochDays = (int) d.atStartOfDay(targetTz).toLocalDate().toEpochDay();
        } else if (value instanceof ZonedDateTime) {
            ZonedDateTime dt = (ZonedDateTime) value;
            epochDays = (int)dt.withZoneSameInstant(targetTz).toLocalDate().toEpochDay();
        } else if (value instanceof OffsetDateTime) {
            OffsetDateTime dt = (OffsetDateTime) value;
            epochDays = (int) dt.atZoneSameInstant(targetTz).toLocalDate().toEpochDay();
        } else {
            throw new IllegalArgumentException("Cannot convert " + value + " to Long");
        }
        BinaryStreamUtils.writeUnsignedInt16(output, epochDays);
    }

    public static void writeDate32(OutputStream output, Object value, ZoneId targetTz) throws IOException {
        int epochDays= 0;
        if (value instanceof LocalDate) {
            LocalDate d = (LocalDate) value;
            epochDays = (int) d.atStartOfDay(targetTz).toLocalDate().toEpochDay();
        } else if (value instanceof ZonedDateTime) {
            ZonedDateTime dt = (ZonedDateTime) value;
            epochDays =  (int)dt.withZoneSameInstant(targetTz).toLocalDate().toEpochDay();
        } else {
            throw new IllegalArgumentException("Cannot convert " + value + " to Long");
        }

        BinaryStreamUtils.writeInt32(output, epochDays);
    }

    public static void writeDateTime32(OutputStream output, Object value, ZoneId targetTz) throws IOException {
        writeDateTime(output, value, targetTz);
    }

    public static void writeDateTime(OutputStream output, Object value, ZoneId targetTz) throws IOException {
        long ts;
        if (value instanceof LocalDateTime) {
            LocalDateTime dt = (LocalDateTime) value;
            ts = dt.atZone(targetTz).toEpochSecond();
        } else if (value instanceof ZonedDateTime) {
            ZonedDateTime dt = (ZonedDateTime) value;
            ts = dt.toEpochSecond();
        } else if (value instanceof Timestamp) {
            Timestamp t = (Timestamp) value;
            ts = t.toLocalDateTime().atZone(targetTz).toEpochSecond();
        } else if(value instanceof OffsetDateTime) {
            OffsetDateTime dt = (OffsetDateTime) value;
            ts = dt.toEpochSecond();
        } else if (value instanceof Instant) {
            Instant dt = (Instant) value;
            ts = dt.getEpochSecond();
        } else {
            throw new IllegalArgumentException("Cannot convert " + value + " to DateTime");
        }

        BinaryStreamUtils.writeUnsignedInt32(output, ts);
    }

    public static void writeDateTime64(OutputStream output, Object value, int scale, ZoneId targetTz) throws IOException {
        if (scale < 0 || scale > 9) {
            throw new IllegalArgumentException("Invalid scale value '" + scale + "'");
        }

        long ts;
        long nano;
        if (value instanceof LocalDateTime) {
            LocalDateTime dt = (LocalDateTime) value;
            ZonedDateTime zdt = dt.atZone(targetTz);
            ts = zdt.toEpochSecond();
            nano = zdt.getNano();
        } else if (value instanceof ZonedDateTime) {
            ZonedDateTime dt = (ZonedDateTime) value;
            ts = dt.toEpochSecond();
            nano = dt.getNano();
        } else if (value instanceof Timestamp) {
            Timestamp dt = (Timestamp) value;
            ZonedDateTime zdt = dt.toLocalDateTime().atZone(targetTz);
            ts = zdt.toEpochSecond();
            nano = zdt.getNano();
        } else if (value instanceof OffsetDateTime) {
            OffsetDateTime dt = (OffsetDateTime) value;
            ts = dt.toEpochSecond();
            nano = dt.getNano();
        } else if (value instanceof Instant) {
            Instant dt = (Instant) value;
            ts = dt.getEpochSecond();
            nano = dt.getNano();
        } else {
            throw new IllegalArgumentException("Cannot convert " + value + " to DateTime");
        }

        ts *= BinaryStreamReader.BASES[scale];
        if (nano > 0L) {
            ts += nano / BinaryStreamReader.BASES[9 - scale];
        }

        BinaryStreamUtils.writeInt64(output, ts);
    }
}
