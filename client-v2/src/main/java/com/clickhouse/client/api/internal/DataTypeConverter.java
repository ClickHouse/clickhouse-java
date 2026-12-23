package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.ClickHouseException;
import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.data_formats.internal.StringValue;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.data.ClickHouseValues;

import java.io.IOException;
import java.lang.reflect.Array;
import java.net.InetAddress;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Date;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Class designed to convert different data types to Java objects.
 * First use-case is to convert ClickHouse data types to String representation.
 * Note: this class is thread-safe. It keeps no conversion state in fields: each array conversion uses
 * a new writer, so one instance (for example, {@link #INSTANCE}) can be used by many threads at the same time.
 * A subclass that is shared in the same way must not keep per-call state in fields.
 */
public class DataTypeConverter {

    private static final char QUOTE = '\'';

    private static final String NULL = "NULL";

    // NULL sentinel for a top-level scalar param_<name> value: the server accepts \N (but not the
    // literal "null") for a scalar Nullable(T) placeholder; a nested null uses the SQL NULL keyword.
    private static final String NULL_SCALAR_PARAM = "\\N";

    public static final DataTypeConverter INSTANCE = new DataTypeConverter();

    public String convertToString(Object value, ClickHouseColumn column) {
        if (value == null) {
            return null;
        }

        switch (column.getDataType()) {
            case String:
                return stringToString(value, column);
            case Date:
            case Date32:
                return dateToString(value, column);
            case Time:
            case Time64:
                return timeToString(value, column);
            case DateTime:
            case DateTime32:
            case DateTime64:
                return dateTimeToString(value, column);
            case Enum8:
            case Enum16:
            case Enum:
                return enumToString(value, column);
            case IPv4:
            case IPv6:
                return ipvToString(value, column);
            case QBit:
                return qbitToString(value, column);
            case Array:
                return  arrayToString(value, column);
            case Point:
            case Ring:
            case LineString:
            case MultiPoint:
            case Polygon:
            case MultiLineString:
            case MultiPolygon:
            case Geometry:
                return geoToString(value, column);
            case Variant:
            case Dynamic:
                return variantOrDynamicToString(value, column);
            default:
                return value.toString();
        }
    }

    /**
     * Renders a {@code QBit(element_type, dimension)} value as SQL text.
     * <p>
     * A QBit value is rendered as an array literal of its element type, mirroring the RowBinary
     * representation it shares with {@code Array(element_type)}. This is deliberately a dedicated
     * method (rather than folding QBit into the {@code Array} case) because QBit is a distinct type
     * whose array-like rendering is an implementation detail, not an equivalence.
     */
    public String qbitToString(Object value, ClickHouseColumn column) {
        return arrayToString(value, column);
    }

    /**
     * Converts the vector of a {@code QBit(element_type, dimension)} value to a {@code float[]} or a
     * {@code double[]}, for {@code getFloatArray} and {@code getDoubleArray}. An {@code Int8}, {@code BFloat16} or
     * {@code Float32} element is widened exactly, and a {@code Float64} element is rounded to the nearest
     * {@code float}.
     *
     * @param vector        value of a {@code QBit} column: an array value, a Java array or a list of numbers
     * @param componentType {@code float.class} or {@code double.class}
     * @return the vector as a Java array of the component type; the Java array of the value when it has that type
     * @throws ClientException when the value is not a vector of numbers, or when a finite element rounds to an
     *         infinite {@code float}
     */
    public Object qbitToPrimitiveArray(Object vector, Class<?> componentType) {
        Object array = vector instanceof BinaryStreamReader.ArrayValue
                ? ((BinaryStreamReader.ArrayValue) vector).getArray() : vector;
        if (array instanceof List<?>) {
            array = ((List<?>) array).toArray();
        }
        if (array == null || !array.getClass().isArray()) {
            throw new ClientException("Value is not a QBit vector: " + vector);
        }
        if (array.getClass().getComponentType() == componentType) {
            return array;
        }
        int length = Array.getLength(array);
        Object result = Array.newInstance(componentType, length);
        for (int i = 0; i < length; i++) {
            Object element = Array.get(array, i);
            if (!(element instanceof Number)) {
                throw new ClientException("Element " + i + " of the QBit vector is not a number: " + element);
            }
            Number number = (Number) element;
            if (componentType == double.class) {
                Array.setDouble(result, i, number.doubleValue());
            } else {
                float value = number.floatValue();
                if (Float.isInfinite(value) && !Double.isInfinite(number.doubleValue())) {
                    throw new ClientException("Element " + i + " of the QBit vector is too large for a float: "
                            + number);
                }
                Array.setFloat(result, i, value);
            }
        }
        return result;
    }

    public String stringToString(Object bytesOrString, ClickHouseColumn column) {
        boolean quoted = column.isArray();
        String str;
        if (bytesOrString instanceof String) {
            str = (String) bytesOrString;
        } else if (bytesOrString instanceof StringValue) {
            str = ((StringValue) bytesOrString).asString();
        } else if (bytesOrString instanceof CharSequence) {
            str = bytesOrString.toString();
        } else if (bytesOrString instanceof byte[]) {
            str = new String((byte[]) bytesOrString);
        } else {
            str = String.valueOf(bytesOrString);
        }
        if (quoted) {
            return new StringBuilder(str.length() + 2).append(QUOTE).append(str).append(QUOTE).toString();
        }
        return str;
    }

    public static ZoneId UTC_ZONE_ID = ZoneId.of("UTC");

    public static final ZonedDateTime EPOCH_START_OF_THE_DAY =
            ZonedDateTime.ofInstant(Instant.EPOCH, UTC_ZONE_ID);

    public static final LocalDate EPOCH_DATE = LocalDate.of(1970, 1, 1);

    public String dateToString(Object value, ClickHouseColumn column) {
        DateTimeFormatter formatter = DataTypeUtils.DATE_FORMATTER;

        if (value instanceof ZonedDateTime || value instanceof LocalDateTime) {
            TemporalAccessor dateTime = (TemporalAccessor) value;
            return formatter.format(dateTime);
        } else if (value instanceof LocalDate) {
            return formatter.format(((LocalDate)value));
        } else if (value instanceof java.sql.Date) {
            java.sql.Date date = (java.sql.Date) value;
            return formatter.format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(date.getTime()), UTC_ZONE_ID));
        } else if (value instanceof  java.sql.Time) {
            return formatter.format(EPOCH_START_OF_THE_DAY);
        } else if (value instanceof Date) {
            return formatter.format(((Date)value).toInstant().atZone(UTC_ZONE_ID));
        }
        return value.toString();
    }



    public String timeToString(Object value, ClickHouseColumn column) {
        DateTimeFormatter formatter;
        switch (column.getDataType()) {
            case Time64:
                formatter = DataTypeUtils.TIME_WITH_NANOS_FORMATTER;
                break;
            default:
                formatter = DataTypeUtils.TIME_FORMATTER;
        }

        if (value instanceof ZonedDateTime || value instanceof LocalDateTime) {
            TemporalAccessor dateTime = (TemporalAccessor) value;
            return formatter.format(dateTime);
        } else if (value instanceof LocalTime) {
            return formatter.format(((LocalTime)value));
        } else if (value instanceof java.sql.Date) {
            return formatter.format(EPOCH_START_OF_THE_DAY);
        } else if (value instanceof java.sql.Time) {
            java.sql.Time time = (java.sql.Time) value;
            LocalTime lt = time.toLocalTime();
            return formatter.format(lt);
        } else if (value instanceof Date) {
            return formatter.format(((Date)value).toInstant().atZone(UTC_ZONE_ID));
        }
        return value.toString();
    }

    public String dateTimeToString(Object value, ClickHouseColumn column) {
        DateTimeFormatter formatter;
        switch (column.getDataType()) {
            case DateTime64:
                formatter = DataTypeUtils.DATETIME_WITH_NANOS_FORMATTER;
                break;
            default:
                formatter = DataTypeUtils.DATETIME_FORMATTER;
        }

        if (value instanceof ZonedDateTime || value instanceof LocalDateTime) {
            TemporalAccessor dateTime = (TemporalAccessor) value;
            return formatter.format(dateTime);
        } else if (value instanceof LocalDate) {
            return formatter.format(((LocalDate)value).atStartOfDay());
        } else if (value instanceof LocalTime) {
            return formatter.format(((LocalTime) value).atDate(LocalDate.now()));
        } else if (value instanceof java.sql.Date) {
            return formatter.format(EPOCH_START_OF_THE_DAY);

        } else if (value instanceof java.sql.Time) {
            java.sql.Time time = (java.sql.Time) value;
            LocalTime lt = time.toLocalTime();
            return formatter.format(lt.atDate(EPOCH_DATE));
        } else if (value instanceof Date) {
            return formatter.format(((Date)value).toInstant().atZone(UTC_ZONE_ID));
        }
        return value.toString();
    }

    public String enumToString(Object value, ClickHouseColumn column) {
        if (value instanceof BinaryStreamReader.EnumValue) {
            return ((BinaryStreamReader.EnumValue)value).name;
        } else if (value instanceof Number ) {
            int num = ((Number) value).intValue();
            switch (column.getDataType()) {
                case Enum8:
                case Enum16:
                case Enum:
                    return column.getEnumConstants().name(num);
            }
        }
        return value.toString();
    }

    public String ipvToString(Object value, ClickHouseColumn column) {
        if (value instanceof InetAddress) {
            return ((InetAddress) value).getHostAddress();
        }
        return value.toString();
    }

    public String arrayToString(Object value, ClickHouseColumn column) {
        if (value instanceof BinaryStreamReader.ArrayValue) {
            return new ListAsStringWriter(column).convert(((BinaryStreamReader.ArrayValue) value).asList(), new StringBuilder());
        } else if (value.getClass().isArray()) {
            return new ArrayAsStringWriter(column).convert(value, new StringBuilder());
        } else if (value instanceof List<?>) {
            return new ListAsStringWriter(column).convert((List<?>) value, new StringBuilder());
        }
        return value.toString();
    }

    public String arrayToString(Object value, String columnDef) {
        ClickHouseColumn column = ClickHouseColumn.of("v", columnDef);
        return arrayToString(value, column);
    }

    /**
     * Converts a query-parameter value into the text form expected by ClickHouse's HTTP
     * {@code param_<name>} interface, allowing callers to pass raw Java values - including
     * {@link Collection}, array (object or primitive) and {@link Map} values - for
     * {@code Array}/{@code Map} placeholders without pre-formatting them.
     *
     * <p>A top-level scalar is returned in its bare, unquoted text form, which is what the server
     * expects for a scalar {@code {name:Type}} placeholder (e.g. a {@code Date} is sent as
     * {@code 2026-05-13}, not {@code '2026-05-13'}). A top-level {@code null} becomes the
     * {@code \N} NULL sentinel, which the server accepts for a scalar {@code Nullable(T)}
     * placeholder (the literal {@code "null"} would be rejected). A container is rendered as a ClickHouse
     * {@code Array} ({@code [..]}) or {@code Map} ({@code {..}}) text literal in which
     * {@code String}/temporal leaves are single-quoted (and escaped) while numeric/boolean leaves
     * are left unquoted, as required by the server's array/map text parser.</p>
     *
     * @param value parameter value, may be {@code null}
     * @return the formatted {@code param_<name>} value
     */
    public String convertParameterToString(Object value) {
        if (value == null) {
            // A top-level scalar null must be sent as \N; the server rejects the literal "null"
            // (String.valueOf(null)). Nested nulls inside containers use the SQL NULL keyword and
            // are handled by convertParameterContainer.
            return NULL_SCALAR_PARAM;
        }
        if (isParameterContainer(value)) {
            return convertParameterContainer(value);
        }
        if (value instanceof CharSequence) {
            // A scalar String parameter is read by the server with deserializeTextEscaped: a raw tab
            // (0x09) or newline (0x0a) is treated as a field delimiter (failing the query with
            // BAD_QUERY_PARAMETER) and a raw backslash starts an escape sequence (silently corrupting
            // the value). Escape those three characters so any String value round-trips.
            return escapeStringParameter((CharSequence) value);
        }
        if (value instanceof LocalDateTime) {
            return DataTypeUtils.DATETIME_WITH_NANOS_FORMATTER.format((LocalDateTime) value);
        }
        if (value instanceof LocalTime) {
            return DataTypeUtils.TIME_WITH_NANOS_FORMATTER.format((LocalTime) value);
        }
        // Other scalars have no escapable characters and are read verbatim by the server, so they
        // are passed through unquoted (e.g. Date, numbers).
        return String.valueOf(value);
    }

    /**
     * Same as {@link #convertParameterToString(Object)}, but a {@code String} bound to an
     * {@code {name:Identifier}} placeholder is returned unchanged: the server takes an identifier as is,
     * so an escape sequence would become part of the name.
     *
     * @param name     parameter name
     * @param value    parameter value, may be {@code null}
     * @param sqlQuery query that contains the placeholders
     * @return the formatted {@code param_<name>} value
     */
    public String convertParameterToString(String name, Object value, String sqlQuery) {
        String formatted = convertParameterToString(value);
        if (value instanceof CharSequence) {
            String raw = value.toString();
            if (!raw.equals(formatted) && isIdentifierParameter(name, sqlQuery)) {
                return raw;
            }
        }
        return formatted;
    }

    /**
     * Checks that {@code name} is used in {@code sqlQuery} and only with the type {@code Identifier}. The query is
     * not parsed, so a match can be inside a literal or a comment. A name that also has another type is therefore not
     * an identifier, and its value keeps the escaping.
     */
    private static boolean isIdentifierParameter(String name, String sqlQuery) {
        Matcher placeholder = Pattern.compile("\\{\\s*" + Pattern.quote(name) + "\\s*:([^}]*)}").matcher(sqlQuery);
        boolean found = false;
        while (placeholder.find()) {
            if (!"Identifier".equals(placeholder.group(1).trim())) {
                return false;
            }
            found = true;
        }
        return found;
    }

    /**
     * Escapes a scalar {@code String} parameter value so it survives the server's
     * {@code param_<name>} interface, which parses a {@code {name:String}} value with
     * {@code deserializeTextEscaped}. Only the three characters that reader treats as structural are
     * escaped: the backslash (it introduces an escape sequence, so a raw one silently corrupts the
     * value), and the tab and newline (TSV field/row delimiters, so a raw one aborts the parse with
     * {@code BAD_QUERY_PARAMETER}). Every other byte - carriage return, NUL, the single quote, UTF-8
     * multi-byte sequences, etc. - is read verbatim by the server, so it is emitted unchanged.
     * Escaping only this minimal set leaves a value that needs no escaping completely untouched, so
     * pre-formatted {@code Array}/{@code Map} literals passed as a {@code String} still round-trip.
     * An {@code Identifier} is not escaped, see {@link #convertParameterToString(String, Object, String)}.
     */
    private String escapeStringParameter(CharSequence value) {
        final int len = value.length();
        StringBuilder sb = null; // created lazily; a value with nothing to escape allocates nothing
        for (int i = 0; i < len; i++) {
            char c = value.charAt(i);
            String escaped;
            switch (c) {
                case '\\': escaped = "\\\\"; break;
                case '\t': escaped = "\\t"; break;
                case '\n': escaped = "\\n"; break;
                default:   escaped = null;
            }
            if (escaped == null) {
                if (sb != null) {
                    sb.append(c);
                }
            } else {
                if (sb == null) {
                    sb = new StringBuilder(len + 8);
                    sb.append(value, 0, i);
                }
                sb.append(escaped);
            }
        }
        return sb == null ? value.toString() : sb.toString();
    }

    private boolean isParameterContainer(Object value) {
        return value instanceof Collection || value instanceof Map
                || (value != null && value.getClass().isArray());
    }

    /**
     * Renders a {@code Collection}/array/{@code Map} parameter value into ClickHouse
     * {@code Array} ({@code [e1,e2,...]}) or {@code Map} ({@code {k:v,...}}) text using an explicit
     * work stack rather than recursion, so that arbitrarily deep nesting cannot overflow the call
     * stack. Work items are pushed in reverse so they pop in left-to-right output order: a container
     * expands into its punctuation and child values, while a leaf is formatted with
     * {@link ClickHouseValues#convertToSqlExpression(Object)} (String/temporal single-quoted,
     * numeric/boolean unquoted, {@code null} -> {@code NULL}) - exactly what the server's array/map
     * text parser expects for nested elements.
     */
    private String convertParameterContainer(Object value) {
        StringBuilder sb = new StringBuilder();
        Deque<Object> stack = new ArrayDeque<>();
        stack.push(value);
        while (!stack.isEmpty()) {
            Object item = stack.pop();
            if (item instanceof Literal) {
                sb.append(((Literal) item).text);
            } else if (isParameterContainer(item)) {
                pushContainer(stack, item);
            } else {
                sb.append(ClickHouseValues.convertToSqlExpression(item));
            }
        }
        return sb.toString();
    }

    /** Expands one container onto the work {@code stack}, pushed in reverse so it pops in output order. */
    private void pushContainer(Deque<Object> stack, Object container) {
        if (container instanceof Map) {
            stack.push(MAP_CLOSE);
            Object[] entries = ((Map<?, ?>) container).entrySet().toArray();
            for (int i = entries.length - 1; i >= 0; i--) {
                Map.Entry<?, ?> entry = (Map.Entry<?, ?>) entries[i];
                pushValue(stack, entry.getValue());
                stack.push(COLON);
                pushValue(stack, entry.getKey());
                if (i > 0) {
                    stack.push(COMMA);
                }
            }
            stack.push(MAP_OPEN);
        } else if (container instanceof Collection) {
            stack.push(ARRAY_CLOSE);
            Object[] elements = ((Collection<?>) container).toArray();
            for (int i = elements.length - 1; i >= 0; i--) {
                pushValue(stack, elements[i]);
                if (i > 0) {
                    stack.push(COMMA);
                }
            }
            stack.push(ARRAY_OPEN);
        } else {
            // Reflection handles both Object[] and primitive arrays (int[], long[], ...);
            // Array.get autoboxes primitive elements so they render as unquoted numbers/booleans.
            stack.push(ARRAY_CLOSE);
            for (int i = Array.getLength(container) - 1; i >= 0; i--) {
                pushValue(stack, Array.get(container, i));
                if (i > 0) {
                    stack.push(COMMA);
                }
            }
            stack.push(ARRAY_OPEN);
        }
    }

    /**
     * Pushes a child value onto the work {@code stack}, substituting {@link #NULL_LITERAL} for a
     * {@code null} element because {@link ArrayDeque} does not permit {@code null} entries.
     */
    private static void pushValue(Deque<Object> stack, Object value) {
        stack.push(value == null ? NULL_LITERAL : value);
    }

    /** A pre-rendered literal on the work stack: structural punctuation, or the {@code null} leaf. */
    private static final class Literal {
        final String text;

        Literal(String text) {
            this.text = text;
        }
    }

    private static final Literal ARRAY_OPEN = new Literal("[");
    private static final Literal ARRAY_CLOSE = new Literal("]");
    private static final Literal MAP_OPEN = new Literal("{");
    private static final Literal MAP_CLOSE = new Literal("}");
    private static final Literal COMMA = new Literal(",");
    private static final Literal COLON = new Literal(":");
    private static final Literal NULL_LITERAL = new Literal(ClickHouseValues.convertToSqlExpression(null));

    public String geoToString(Object value, ClickHouseColumn column) {
        String geoValue = tryGeoToString(value, column);
        return geoValue != null ? geoValue : value.toString();
    }

    /**
     *
     * @param value not null object value to convert
     * @param column column describing the DB value
     * @return String representing the value
     */
    public String variantOrDynamicToString(Object value, ClickHouseColumn column) {
        if (value instanceof BinaryStreamReader.ArrayValue) {
            return arrayToString(value, column);
        }
        String geoValue = tryGeoToString(value, column);
        if (geoValue != null) {
            return geoValue;
        }
        if (value.getClass().isArray()) {
            return arrayToString(value, column);
        }
        return value.toString();
    }

    private String tryGeoToString(Object value, ClickHouseColumn column) {
        if (value == null || !value.getClass().isArray()) {
            return null;
        }

        int dimensions = getArrayDimensions(value);
        if (dimensions < 1 || dimensions > 4 || !isGeoShape(value, dimensions)) {
            return null;
        }

        ClickHouseDataType dataType = column.getDataType();
        if (isGeoType(dataType)) {
            return geoArrayToString(value);
        }

        if (dataType == ClickHouseDataType.Variant && matchesGeoVariant(column, dimensions)) {
            return geoArrayToString(value);
        }

        if (dataType == ClickHouseDataType.Dynamic) {
            return geoArrayToString(value);
        }

        return null;
    }

    private boolean matchesGeoVariant(ClickHouseColumn column, int dimensions) {
        for (ClickHouseColumn nestedColumn : column.getNestedColumns()) {
            if (isGeoTypeForDimensions(nestedColumn.getDataType(), dimensions)) {
                return true;
            }
        }
        return false;
    }

    private boolean isGeoType(ClickHouseDataType dataType) {
        switch (dataType) {
            case Point:
            case Ring:
            case LineString:
            case MultiPoint:
            case Polygon:
            case MultiLineString:
            case MultiPolygon:
            case Geometry:
                return true;
            default:
                return false;
        }
    }

    private boolean isGeoTypeForDimensions(ClickHouseDataType dataType, int dimensions) {
        switch (dimensions) {
            case 1:
                return dataType == ClickHouseDataType.Point;
            case 2:
                return dataType == ClickHouseDataType.Ring || dataType == ClickHouseDataType.LineString
                        || dataType == ClickHouseDataType.MultiPoint;
            case 3:
                return dataType == ClickHouseDataType.Polygon || dataType == ClickHouseDataType.MultiLineString;
            case 4:
                return dataType == ClickHouseDataType.MultiPolygon;
            default:
                return false;
        }
    }

    private int getArrayDimensions(Object value) {
        int dimensions = 0;
        Class<?> arrayClass = value.getClass();
        while (arrayClass.isArray()) {
            dimensions++;
            arrayClass = arrayClass.getComponentType();
        }
        return dimensions;
    }

    private boolean isGeoShape(Object value, int dimensions) {
        if (dimensions == 1) {
            return Array.getLength(value) == 2
                    && Array.get(value, 0) instanceof Double
                    && Array.get(value, 1) instanceof Double;
        }

        for (int i = 0, len = Array.getLength(value); i < len; i++) {
            Object item = Array.get(value, i);
            if (item == null || !item.getClass().isArray() || !isGeoShape(item, dimensions - 1)) {
                return false;
            }
        }
        return true;
    }

    private String geoArrayToString(Object value) {
        int dimensions = getArrayDimensions(value);
        if (dimensions == 1) {
            return new StringBuilder()
                    .append('(')
                    .append(Array.get(value, 0))
                    .append(',')
                    .append(Array.get(value, 1))
                    .append(')')
                    .toString();
        }

        StringBuilder builder = new StringBuilder().append('[');
        for (int i = 0, len = Array.getLength(value); i < len; i++) {
            if (i > 0) {
                builder.append(',');
            }
            builder.append(geoArrayToString(Array.get(value, i)));
        }
        return builder.append(']').toString();
    }

    private static void appendEnquotedArrayElement(String value, ClickHouseColumn elementColumn, Appendable appendable) {
        try {
            if (elementColumn != null && elementColumn.getDataType() == ClickHouseDataType.String) {
                appendable.append(QUOTE).append(value).append(QUOTE);
            } else {
                appendable.append(value);
            }
        } catch (IOException e) {
            throw new ClickHouseException(e.getMessage(), e);
        }
    }

    /** Keeps the state of one conversion: create a new writer for each value. */
    private final class ArrayAsStringWriter extends BaseCollectionConverter.BaseArrayWriter {
        private final ClickHouseColumn column;

        ArrayAsStringWriter(ClickHouseColumn column) {
            super();
            this.column = column;
        }

        @Override
        protected void onItem(Object item, ListConversionState<Object> state) {
            if (item == null) {
                append(NULL);
                return;
            }
            ClickHouseColumn elementColumn = column.getArrayBaseColumn() == null ? column : column.getArrayBaseColumn();
            String str = DataTypeConverter.this.convertToString(item, elementColumn);
            appendEnquotedArrayElement(str, elementColumn, appendable);
        }
    }

    /** Keeps the state of one conversion: create a new writer for each value. */
    private final class ListAsStringWriter extends BaseCollectionConverter.BaseListWriter {
        private final ClickHouseColumn column;

        ListAsStringWriter(ClickHouseColumn column) {
            this.column = column;
        }

        @Override
        protected void onItem(Object item, ListConversionState<List<?>> state) {
            if (item == null) {
                append(NULL);
                return;
            }
            ClickHouseColumn elementColumn = column.getArrayBaseColumn() == null ? column : column.getArrayBaseColumn();
            String str = DataTypeConverter.this.convertToString(item, elementColumn);
            appendEnquotedArrayElement(str, elementColumn, appendable);

        }
    }
}
