package com.clickhouse.jdbc.internal.fastwriter;

import com.clickhouse.jdbc.internal.ParsedPreparedStatement;
import com.clickhouse.jdbc.internal.SqlParserFacade;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * Near-zero-allocation SQL row writer that compiles a parameterized SQL template into pre-encoded UTF-8
 * byte segments once at construction time and streams bound row values directly to an {@link OutputStream}.
 * <p>
 * Parameter placeholder positions are determined using {@link SqlParserFacade#parseParameters(String, ParsedPreparedStatement)},
 * matching {@link com.clickhouse.jdbc.PreparedStatementImpl} so quoted literals, comments, heredocs, and
 * ternary expressions are handled consistently.
 * <p>
 * The compiled template ({@code staticParts}) is immutable and can be shared across threads via
 * {@link #newWriter()}, while each writer instance holds a reusable per-instance numeric scratch buffer
 * and must be confined to a single thread.
 * <p>
 * Callers should wrap unbuffered target streams (such as {@code FileOutputStream} or socket streams) in a
 * {@link java.io.BufferedOutputStream} (32 KB to 64 KB recommended).
 */
public final class FastSqlBatchWriter {

    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] NULL_BYTES = {'N', 'U', 'L', 'L'};
    private static final byte[] TRUE_BYTES = {'T', 'R', 'U', 'E'};
    private static final byte[] FALSE_BYTES = {'F', 'A', 'L', 'S', 'E'};
    private static final byte[] LONG_MIN_VALUE_BYTES = {
            '-', '9', '2', '2', '3', '3', '7', '2', '0', '3', '6', '8', '5', '4', '7', '7', '5', '8', '0', '8'
    };
    private static final byte[] FROM_UNIX_TS_64_NANO_PREFIX = {
            'f', 'r', 'o', 'm', 'U', 'n', 'i', 'x', 'T', 'i', 'm', 'e', 's', 't', 'a', 'm', 'p', '6', '4', 'N', 'a', 'n', 'o', '('
    };

    /**
     * Immutable pre-encoded UTF-8 SQL template owned by {@link FastSqlBatchWriter}.
     * Can be safely shared across threads via {@link FastSqlBatchWriter#newWriter()}.
     */
    public static final class CompiledTemplate {
        private final boolean insertValuesBatchable;
        private final byte[] prefix;
        private final byte[][] staticParts;
        private final byte[] suffix;

        private CompiledTemplate(boolean insertValuesBatchable, byte[] prefix, byte[][] staticParts, byte[] suffix) {
            this.insertValuesBatchable = insertValuesBatchable;
            this.prefix = prefix;
            this.staticParts = staticParts;
            this.suffix = suffix;
        }

        public static CompiledTemplate compile(String sql, ParsedPreparedStatement parsed) {
            Objects.requireNonNull(sql, "sql must not be null");
            Objects.requireNonNull(parsed, "parsed must not be null");
            int count = parsed.getArgCount();
            int[] positions = parsed.getParamPositions();
            if (isSingleGroupInsertValues(parsed)) {
                int startPos = parsed.getAssignValuesListStartPosition();
                int stopPos = parsed.getAssignValuesListStopPosition();
                String prefix = sql.substring(0, startPos);
                String valueList = sql.substring(startPos, stopPos + 1);
                String suffix = stopPos + 1 < sql.length() ? sql.substring(stopPos + 1) : "";

                int[] relPositions = new int[count];
                for (int i = 0; i < count; i++) {
                    relPositions[i] = positions[i] - startPos;
                }
                return new CompiledTemplate(
                        true,
                        prefix.isEmpty() ? EMPTY_BYTES : prefix.getBytes(StandardCharsets.UTF_8),
                        compileParts(valueList, relPositions, count),
                        suffix.isEmpty() ? EMPTY_BYTES : suffix.getBytes(StandardCharsets.UTF_8));
            }
            return new CompiledTemplate(false, EMPTY_BYTES, compileParts(sql, positions, count), EMPTY_BYTES);
        }

        public static CompiledTemplate compileRow(String sqlTemplate, int[] paramPositions, int argCount) {
            Objects.requireNonNull(sqlTemplate, "sqlTemplate must not be null");
            Objects.requireNonNull(paramPositions, "paramPositions must not be null");
            if (argCount < 0 || argCount > paramPositions.length) {
                throw new IllegalArgumentException("Invalid argCount: " + argCount);
            }
            return new CompiledTemplate(false, EMPTY_BYTES, compileParts(sqlTemplate, paramPositions, argCount), EMPTY_BYTES);
        }

        public boolean isInsertValuesBatchable() {
            return insertValuesBatchable;
        }

        public int getParameterCount() {
            return staticParts.length - 1;
        }

        private static boolean isSingleGroupInsertValues(ParsedPreparedStatement parsedStatement) {
            if (!parsedStatement.isInsert() || parsedStatement.isInsertWithSelect()
                    || parsedStatement.isHasResultSet() || parsedStatement.getAssignValuesGroups() != 1) {
                return false;
            }
            int startPos = parsedStatement.getAssignValuesListStartPosition();
            int stopPos = parsedStatement.getAssignValuesListStopPosition();
            if (startPos < 0 || stopPos <= startPos) {
                return false;
            }
            int[] positions = parsedStatement.getParamPositions();
            for (int i = 0; i < parsedStatement.getArgCount(); i++) {
                if (positions[i] < startPos || positions[i] > stopPos) {
                    return false;
                }
            }
            return true;
        }

        private static byte[][] compileParts(String sqlTemplate, int[] paramPositions, int argCount) {
            byte[][] parts = new byte[argCount + 1][];
            int start = 0;
            for (int i = 0; i < argCount; i++) {
                int qIdx = paramPositions[i];
                if (qIdx < start || qIdx >= sqlTemplate.length()) {
                    throw new IllegalArgumentException(
                            "Invalid parameter position " + qIdx + " at index " + i
                                    + " for template of length " + sqlTemplate.length());
                }
                parts[i] = sqlTemplate.substring(start, qIdx).getBytes(StandardCharsets.UTF_8);
                start = qIdx + 1;
            }
            parts[argCount] = sqlTemplate.substring(start).getBytes(StandardCharsets.UTF_8);
            return parts;
        }
    }

    private final CompiledTemplate template;
    private final byte[][] staticParts;
    private final byte[] numScratch = new byte[32];

    public FastSqlBatchWriter(String sqlTemplate) {
        Objects.requireNonNull(sqlTemplate, "sqlTemplate must not be null");
        ParsedPreparedStatement parsed = new ParsedPreparedStatement();
        SqlParserFacade.parseParameters(sqlTemplate, parsed);
        this.template = CompiledTemplate.compileRow(sqlTemplate, parsed.getParamPositions(), parsed.getArgCount());
        this.staticParts = this.template.staticParts;
    }

    public FastSqlBatchWriter(String sqlTemplate, ParsedPreparedStatement parsedStatement) {
        this(CompiledTemplate.compile(sqlTemplate, parsedStatement));
    }

    public FastSqlBatchWriter(String sqlTemplate, int[] paramPositions, int argCount) {
        this(CompiledTemplate.compileRow(sqlTemplate, paramPositions, argCount));
    }

    private FastSqlBatchWriter(CompiledTemplate template) {
        this.template = Objects.requireNonNull(template, "template must not be null");
        this.staticParts = template.staticParts;
    }

    public static FastSqlBatchWriter of(CompiledTemplate template) {
        return new FastSqlBatchWriter(template);
    }

    /**
     * Creates a new writer instance sharing this instance's immutable compiled UTF-8 template with its own
     * thread-confined scratch buffer.
     *
     * @return new {@link FastSqlBatchWriter} sharing the compiled template
     */
    public FastSqlBatchWriter newWriter() {
        return new FastSqlBatchWriter(this.template);
    }

    public CompiledTemplate getTemplate() {
        return template;
    }

    public boolean isInsertValuesBatchable() {
        return template.insertValuesBatchable;
    }

    public void writePrefix(OutputStream out) throws IOException {
        if (template.prefix.length > 0) {
            out.write(template.prefix);
        }
    }

    public void writeSuffix(OutputStream out) throws IOException {
        if (template.suffix.length > 0) {
            out.write(template.suffix);
        }
    }

    public void writeStatement(OutputStream out, SqlParameterBinder binder) throws IOException {
        writePrefix(out);
        writeRow(out, binder);
        writeSuffix(out);
    }

    public int getParameterCount() {
        return staticParts.length - 1;
    }

    public SqlParameterBinder newBinder() {
        return new SqlParameterBinder(getParameterCount());
    }

    void validateParameterCount(int actual) {
        int expected = staticParts.length - 1;
        if (actual != expected) {
            throw new IllegalArgumentException(
                    "Parameter count mismatch: expected " + expected + ", got " + actual);
        }
    }

    public void writeRow(OutputStream out, Object... params) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        validateParameterCount(params == null ? 0 : params.length);
        int expected = staticParts.length - 1;
        for (int i = 0; i < expected; i++) {
            out.write(staticParts[i]);
            writeObjectParam(out, params[i]);
        }
        out.write(staticParts[expected]);
    }

    public void writeRow(OutputStream out, SqlParameterBinder binder) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        validateParameterCount(binder == null ? 0 : binder.size());
        int expected = staticParts.length - 1;
        for (int i = 0; i < expected; i++) {
            out.write(staticParts[i]);
            switch (binder.typeAt(i)) {
                case SqlParameterBinder.TYPE_NULL:
                    out.write(NULL_BYTES);
                    break;
                case SqlParameterBinder.TYPE_BOOLEAN:
                    out.write(binder.booleanAt(i) ? TRUE_BYTES : FALSE_BYTES);
                    break;
                case SqlParameterBinder.TYPE_LONG:
                    writeLongAscii(out, binder.longAt(i));
                    break;
                case SqlParameterBinder.TYPE_FLOAT:
                    writeAsciiUnquoted(out, Float.toString(binder.floatAt(i)));
                    break;
                case SqlParameterBinder.TYPE_DOUBLE:
                    writeAsciiUnquoted(out, Double.toString(binder.doubleAt(i)));
                    break;
                case SqlParameterBinder.TYPE_CHAR_SEQUENCE:
                    writeEscapedCharSequence(out, (CharSequence) binder.refAt(i));
                    break;
                case SqlParameterBinder.TYPE_LOCAL_DATE:
                    writeLocalDate(out, (LocalDate) binder.refAt(i));
                    break;
                case SqlParameterBinder.TYPE_LOCAL_DATE_TIME:
                    writeLocalDateTime(out, (LocalDateTime) binder.refAt(i));
                    break;
                case SqlParameterBinder.TYPE_RAW_SQL:
                    writeRawUtf8(out, (CharSequence) binder.refAt(i));
                    break;
                case SqlParameterBinder.TYPE_UNIX_TIMESTAMP_64_NANO:
                    out.write(FROM_UNIX_TS_64_NANO_PREFIX);
                    writeLongAscii(out, binder.longAt(i));
                    out.write(')');
                    break;
                case SqlParameterBinder.TYPE_OBJECT:
                    writeEscapedCharSequence(out, binder.refAt(i).toString());
                    break;
                default:
                    throw new IllegalStateException("Unknown parameter type: " + binder.typeAt(i));
            }
        }
        out.write(staticParts[expected]);
    }

    public void writeRow(OutputStream out, long p1, CharSequence p2, boolean p3) throws IOException {
        Objects.requireNonNull(out, "out must not be null");
        validateParameterCount(3);
        out.write(staticParts[0]);
        writeLongAscii(out, p1);
        out.write(staticParts[1]);
        if (p2 == null) {
            out.write(NULL_BYTES);
        } else {
            writeEscapedCharSequence(out, p2);
        }
        out.write(staticParts[2]);
        out.write(p3 ? TRUE_BYTES : FALSE_BYTES);
        out.write(staticParts[3]);
    }

    private void writeObjectParam(OutputStream out, Object value) throws IOException {
        if (value == null) {
            out.write(NULL_BYTES);
        } else if (value instanceof CharSequence) {
            writeEscapedCharSequence(out, (CharSequence) value);
        } else if (value instanceof Integer) {
            writeLongAscii(out, ((Integer) value).intValue());
        } else if (value instanceof Long) {
            writeLongAscii(out, ((Long) value).longValue());
        } else if (value instanceof Boolean) {
            out.write(((Boolean) value).booleanValue() ? TRUE_BYTES : FALSE_BYTES);
        } else if (value instanceof Double) {
            writeAsciiUnquoted(out, Double.toString(((Double) value).doubleValue()));
        } else if (value instanceof Float) {
            writeAsciiUnquoted(out, Float.toString(((Float) value).floatValue()));
        } else if (value instanceof Short) {
            writeLongAscii(out, ((Short) value).shortValue());
        } else if (value instanceof Byte) {
            writeLongAscii(out, ((Byte) value).byteValue());
        } else if (value instanceof LocalDateTime) {
            writeLocalDateTime(out, (LocalDateTime) value);
        } else if (value instanceof LocalDate) {
            writeLocalDate(out, (LocalDate) value);
        } else {
            writeEscapedCharSequence(out, value.toString());
        }
    }

    private static void writeAsciiUnquoted(OutputStream out, String ascii) throws IOException {
        for (int i = 0, len = ascii.length(); i < len; i++) {
            out.write(ascii.charAt(i));
        }
    }

    private void writeLocalDate(OutputStream out, LocalDate date) throws IOException {
        int year = date.getYear();
        if (year < 0 || year > 9999) {
            writeEscapedCharSequence(out, date.toString());
            return;
        }
        byte[] s = numScratch;
        s[0] = '\'';
        writeFourDigits(s, 1, year);
        s[5] = '-';
        writeTwoDigits(s, 6, date.getMonthValue());
        s[8] = '-';
        writeTwoDigits(s, 9, date.getDayOfMonth());
        s[11] = '\'';
        out.write(s, 0, 12);
    }

    private void writeLocalDateTime(OutputStream out, LocalDateTime dt) throws IOException {
        int year = dt.getYear();
        if (year < 0 || year > 9999) {
            writeEscapedCharSequence(out, dt.toString());
            return;
        }
        byte[] s = numScratch;
        s[0] = '\'';
        writeFourDigits(s, 1, year);
        s[5] = '-';
        writeTwoDigits(s, 6, dt.getMonthValue());
        s[8] = '-';
        writeTwoDigits(s, 9, dt.getDayOfMonth());
        s[11] = ' ';
        writeTwoDigits(s, 12, dt.getHour());
        s[14] = ':';
        writeTwoDigits(s, 15, dt.getMinute());
        s[17] = ':';
        writeTwoDigits(s, 18, dt.getSecond());
        int pos = 20;
        int nano = dt.getNano();
        if (nano != 0) {
            s[pos++] = '.';
            int end = pos + 9;
            int n = nano;
            for (int p = end - 1; p >= pos; p--) {
                s[p] = (byte) ('0' + (n % 10));
                n /= 10;
            }
            while (end > pos && s[end - 1] == '0') {
                end--;
            }
            pos = end;
        }
        s[pos++] = '\'';
        out.write(s, 0, pos);
    }

    private static void writeFourDigits(byte[] buf, int offset, int value) {
        buf[offset] = (byte) ('0' + (value / 1000));
        buf[offset + 1] = (byte) ('0' + ((value / 100) % 10));
        buf[offset + 2] = (byte) ('0' + ((value / 10) % 10));
        buf[offset + 3] = (byte) ('0' + (value % 10));
    }

    private static void writeTwoDigits(byte[] buf, int offset, int value) {
        buf[offset] = (byte) ('0' + (value / 10));
        buf[offset + 1] = (byte) ('0' + (value % 10));
    }

    void writeLongAscii(OutputStream out, long value) throws IOException {
        if (value == 0L) {
            out.write('0');
            return;
        }
        if (value == Long.MIN_VALUE) {
            out.write(LONG_MIN_VALUE_BYTES);
            return;
        }
        boolean negative = value < 0L;
        if (negative) {
            value = -value;
        }
        int pos = numScratch.length;
        while (value > 0L) {
            numScratch[--pos] = (byte) ('0' + (value % 10L));
            value /= 10L;
        }
        if (negative) {
            numScratch[--pos] = '-';
        }
        out.write(numScratch, pos, numScratch.length - pos);
    }

    static void writeEscapedCharSequence(OutputStream out, CharSequence seq) throws IOException {
        out.write('\'');
        writeUtf8(out, seq, true);
        out.write('\'');
    }

    static void writeRawUtf8(OutputStream out, CharSequence seq) throws IOException {
        writeUtf8(out, seq, false);
    }

    private static void writeUtf8(OutputStream out, CharSequence seq, boolean escapeSqlString) throws IOException {
        final int len = seq.length();
        for (int i = 0; i < len; i++) {
            char c = seq.charAt(i);
            if (escapeSqlString && (c == '\'' || c == '\\')) {
                out.write('\\');
                out.write(c);
            } else if (c < 0x80) {
                out.write(c);
            } else {
                int cp = Character.codePointAt(seq, i);
                if (cp < 0x800) {
                    out.write(0xC0 | (cp >> 6));
                    out.write(0x80 | (cp & 0x3F));
                } else if (cp < 0x10000) {
                    if (Character.isSurrogate(c)) {
                        out.write('?');
                    } else {
                        out.write(0xE0 | (cp >> 12));
                        out.write(0x80 | ((cp >> 6) & 0x3F));
                        out.write(0x80 | (cp & 0x3F));
                    }
                } else {
                    out.write(0xF0 | (cp >> 18));
                    out.write(0x80 | ((cp >> 12) & 0x3F));
                    out.write(0x80 | ((cp >> 6) & 0x3F));
                    out.write(0x80 | (cp & 0x3F));
                    if (Character.isHighSurrogate(c) && i + 1 < len) {
                        i++;
                    }
                }
            }
        }
    }
}
