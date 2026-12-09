package com.clickhouse.client.datatypes.readers;

import com.clickhouse.data.ClickHouseFormat;

import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * A known deviation of readers from {@link ReaderExpectations}. It matches deviations of one kind for the given
 * formats, column types and accessors; a known issue that matches nothing in a full run is reported, so it gets
 * removed once fixed.
 */
final class KnownIssue {

    enum Deviation {
        /** a value was expected, a different value was returned */
        WRONG_VALUE,
        /** a value was expected, an exception was thrown */
        UNEXPECTED_EXCEPTION,
        /** an exception was expected, a value was returned */
        MISSING_EXCEPTION,
        /** an exception was expected, an exception of another type was thrown */
        WRONG_EXCEPTION,
        /** the data set cannot be read at all */
        READ_FAILURE
    }

    private final Deviation deviation;
    private final String description;
    private final Set<ReaderAccessor> accessors;
    private final Pattern types;
    private final Set<ClickHouseFormat> formats;
    private final boolean onNullOnly;
    private final boolean readersOnly;
    private final boolean inVariantOnly;
    private final Class<? extends Throwable> thrown;

    private KnownIssue(Deviation deviation, String description, Set<ReaderAccessor> accessors, Pattern types,
            Set<ClickHouseFormat> formats, boolean onNullOnly, boolean readersOnly, boolean inVariantOnly,
            Class<? extends Throwable> thrown) {
        this.deviation = deviation;
        this.description = description;
        this.accessors = accessors;
        this.types = types;
        this.formats = formats;
        this.onNullOnly = onNullOnly;
        this.readersOnly = readersOnly;
        this.inVariantOnly = inVariantOnly;
        this.thrown = thrown;
    }

    /**
     * @return issue matching all accessors, types and formats; narrow it with {@link #accessors}, {@link #types}
     *         and {@link #formats}
     */
    static KnownIssue of(Deviation deviation, String description) {
        return new KnownIssue(deviation, description, Collections.emptySet(), null, Collections.emptySet(), false,
                false, false, null);
    }

    KnownIssue accessors(ReaderAccessor... accessors) {
        return new KnownIssue(deviation, description, EnumSet.copyOf(Arrays.asList(accessors)), types, formats,
                onNullOnly, readersOnly, inVariantOnly, thrown);
    }

    /**
     * @param regex pattern matching the whole column type, for example {@code Array\(.*\)}; for a value of a
     *              {@code Variant} column the pattern matches the alternative type
     */
    KnownIssue types(String regex) {
        return new KnownIssue(deviation, description, accessors, Pattern.compile(regex), formats, onNullOnly,
                readersOnly, inVariantOnly, thrown);
    }

    KnownIssue formats(ClickHouseFormat... formats) {
        return new KnownIssue(deviation, description, accessors, types, EnumSet.copyOf(Arrays.asList(formats)),
                onNullOnly, readersOnly, inVariantOnly, thrown);
    }

    /**
     * Restricts the issue to {@code NULL} values, so it does not hide deviations for other values.
     */
    KnownIssue onNullOnly() {
        return new KnownIssue(deviation, description, accessors, types, formats, true, readersOnly, inVariantOnly,
                thrown);
    }

    /**
     * Restricts the issue to format readers (and records delegating directly to them), excluding {@code MapBackedRecord}.
     */
    KnownIssue readersOnly() {
        return new KnownIssue(deviation, description, accessors, types, formats, onNullOnly, true, inVariantOnly,
                thrown);
    }

    /**
     * Makes the issue one of a {@code Variant} column. Other issues do not match {@code Variant} columns, so a fix of
     * a type is reported for the type and for its values in a {@code Variant} separately.
     */
    KnownIssue inVariantOnly() {
        return new KnownIssue(deviation, description, accessors, types, formats, onNullOnly, readersOnly, true,
                thrown);
    }

    /**
     * Restricts the issue to deviations where the reader throws the given exception.
     */
    KnownIssue throwing(Class<? extends Throwable> thrown) {
        return new KnownIssue(deviation, description, accessors, types, formats, onNullOnly, readersOnly,
                inVariantOnly, thrown);
    }

    boolean isReadersOnly() {
        return readersOnly;
    }

    boolean appliesTo(ClickHouseFormat format) {
        return formats.isEmpty() || formats.contains(format);
    }

    /**
     * @param type      column type, or the alternative type for a value of a {@code Variant} column
     * @param variant   whether the deviation happened in a {@code Variant} column
     * @param accessor  accessor, {@code null} for {@link Deviation#READ_FAILURE}
     * @param nullValue whether the deviation happened for a {@code NULL} value
     * @param actual    exception thrown by the reader, {@code null} when it returned a value
     */
    boolean matches(ClickHouseFormat format, String type, boolean variant, ReaderAccessor accessor,
            Deviation deviation, boolean nullValue, Class<? extends Throwable> actual) {
        return this.deviation == deviation && appliesTo(format) && inVariantOnly == variant
                && (types == null || types.matcher(type).matches())
                && (accessor == null || accessors.isEmpty() || accessors.contains(accessor))
                && (!onNullOnly || nullValue) && (thrown == null || thrown == actual);
    }

    /**
     * @param type column type
     * @return {@code true} when the issue can match deviations of a column of the type; {@code false} for an issue of
     *         a {@code Variant} column, whose types are the types of the alternatives
     */
    boolean appliesToColumnType(String type) {
        return !inVariantOnly && (types == null || types.matcher(type).matches());
    }

    @Override
    public String toString() {
        return deviation + " " + description + (accessors.isEmpty() ? "" : " " + accessors)
                + (types == null ? "" : " types=" + types) + (formats.isEmpty() ? "" : " formats=" + formats)
                + (onNullOnly ? " on NULL" : "") + (inVariantOnly ? " in Variant" : "")
                + (thrown == null ? "" : " throwing " + thrown.getSimpleName());
    }
}
