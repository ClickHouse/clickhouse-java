package com.clickhouse.client.api.internal;

import org.slf4j.Logger;

import java.io.Closeable;
import java.util.Map;
import java.util.Objects;

/**
 * Class containing utility methods used across the client.
 */
public final class ClientUtils {

    private static final int DEFAULT_CAUSE_SEARCH_DEPTH = 3;

    private static final int ROOT_CAUSE_SEARCH_DEPTH = 16;

    private static final String[] READ_STATEMENT_KEYWORDS = {
            "SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXISTS", "EXPLAIN"
    };

    private ClientUtils() {}

    public static boolean isNotBlank(String str) {
        return !isBlank(str);
    }

    public static boolean isBlank(String str) {
        return str == null || str.trim().isEmpty();
    }

    public static void quietClose(final Closeable closeable, Logger log) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (Exception e) {
                // The type, not toString(): a closeable can describe a request or a response.
                log.debug("Failed to close object of type " + closeable.getClass().getName(), e);
            }
        }
    }

    /**
     * Puts the entry into the map if the map does not have the key. Keys are compared ignoring case, so the map is not
     * changed if it has the key in a different case. A key that the map has is not replaced, also if its value is
     * {@code null}.
     *
     * @param map - map to update
     * @param key - key of the entry, not {@code null}
     * @param value - value of the entry
     * @param <V> - type of the values
     */
    public static <V> void putIfAbsentIgnoreCase(Map<String, V> map, String key, V value) {
        Objects.requireNonNull(key, "key");
        for (String mapKey : map.keySet()) {
            if (key.equalsIgnoreCase(mapKey)) {
                return;
            }
        }
        map.put(key, value);
    }

    /**
     * Finds the nearest exception of the given type in the cause chain. Checks {@code throwable} first and then
     * follows up to 3 causes.
     *
     * @param throwable - exception to start from, can be {@code null}
     * @param type - type of the exception to find, not {@code null}
     * @param <T> - type of the exception to find
     * @return {@code throwable} or its cause that is an instance of {@code type}, or {@code null} if not found
     */
    public static <T extends Throwable> T findCause(Throwable throwable, Class<T> type) {
        return findCause(throwable, type, DEFAULT_CAUSE_SEARCH_DEPTH);
    }

    /**
     * Finds the nearest exception of the given type in the cause chain. Checks {@code throwable} first and then
     * follows up to {@code maxDepth} causes.
     *
     * @param throwable - exception to start from, can be {@code null}
     * @param type - type of the exception to find, not {@code null}
     * @param maxDepth - maximum number of causes to follow; {@code 0} checks only {@code throwable}
     * @param <T> - type of the exception to find
     * @return {@code throwable} or its cause that is an instance of {@code type}, or {@code null} if not found
     * @throws IllegalArgumentException if {@code maxDepth} is negative
     */
    public static <T extends Throwable> T findCause(Throwable throwable, Class<T> type, int maxDepth) {
        Objects.requireNonNull(type, "type");
        if (maxDepth < 0) {
            throw new IllegalArgumentException("maxDepth must not be negative: " + maxDepth);
        }
        Throwable current = throwable;
        for (int depth = 0; current != null; depth++) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
            if (depth == maxDepth) {
                break;
            }
            current = current.getCause();
        }
        return null;
    }

    /**
     * Tells whether a SQL text is one statement that the client recognizes as a read. The client sends such a
     * statement again after a fault in which the server can have run it already.
     * <p>
     * A read starts with {@code SELECT}, {@code WITH}, {@code SHOW}, {@code DESCRIBE}, {@code DESC}, {@code EXISTS}
     * or {@code EXPLAIN}, after comments and opening parentheses. It has no {@code INSERT INTO}, which can follow a
     * {@code WITH} clause (except after {@code EXPLAIN AST} and {@code EXPLAIN SYNTAX}, which do not build the pipeline
     * of an insert; other kinds of {@code EXPLAIN} build it and can create its sinks), no {@code PARALLEL WITH}, which
     * runs the statements that it combines, and no second statement. Words in string literals, quoted identifiers
     * and comments are not checked. Text that this method
     * cannot read with certainty (an unclosed quote or comment, a heredoc, a {@code #} that does not start a
     * comment, or a non-ASCII character outside quotes and comments, which the server can read as a space or a
     * quote) is not a read.
     *
     * @param sql - SQL text, can be {@code null}
     * @return {@code true} if {@code sql} is one read statement, {@code false} otherwise or if {@code sql} is
     * {@code null}
     */
    public static boolean isReadStatement(String sql) {
        if (sql == null) {
            return false;
        }
        final int length = sql.length();
        boolean first = true;
        boolean afterExplain = false;
        boolean explainParseOnly = false;
        boolean afterInsert = false;
        boolean afterParallel = false;
        boolean statementEnded = false;
        int i = 0;
        while (i < length) {
            char c = sql.charAt(i);
            char next = i + 1 < length ? sql.charAt(i + 1) : 0;
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\u000B') {
                i++;
            } else if ((c == '-' && next == '-') || (c == '/' && next == '/')
                    || (c == '#' && (next == ' ' || next == '!'))) {
                i = skipLineComment(sql, i + 2);
            } else if (c == '/' && next == '*') {
                i = skipBlockComment(sql, i);
                if (i < 0) {
                    return false;
                }
            } else if (statementEnded) {
                return false;
            } else if (c == ';') {
                statementEnded = true;
                i++;
            } else if (c >= 0x80) {
                return false;
            } else if (isWordPart(c)) {
                int start = i;
                while (i < length && isWordPart(sql.charAt(i))) {
                    i++;
                }
                int wordLength = i - start;
                if (first) {
                    if (!isOneOf(sql, start, wordLength, READ_STATEMENT_KEYWORDS)) {
                        return false;
                    }
                    first = false;
                    afterExplain = isWord(sql, start, wordLength, "EXPLAIN");
                    continue;
                } else if ((afterInsert && !explainParseOnly && isWord(sql, start, wordLength, "INTO"))
                        || (afterParallel && isWord(sql, start, wordLength, "WITH"))) {
                    return false;
                }
                if (afterExplain) {
                    explainParseOnly = isWord(sql, start, wordLength, "AST")
                            || isWord(sql, start, wordLength, "SYNTAX");
                    afterExplain = false;
                }
                afterInsert = isWord(sql, start, wordLength, "INSERT");
                afterParallel = isWord(sql, start, wordLength, "PARALLEL");
            } else if (first && c != '(') {
                return false;
            } else if (c == '\'' || c == '"' || c == '`') {
                i = skipQuoted(sql, i, c);
                if (i < 0) {
                    return false;
                }
                afterExplain = false;
                afterInsert = false;
                afterParallel = false;
            } else if (c == '$' || c == '#') {
                return false;
            } else {
                afterExplain = false;
                afterInsert = false;
                afterParallel = false;
                i++;
            }
        }
        return !first;
    }

    private static boolean isWordPart(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
    }

    private static boolean isWord(String sql, int start, int length, String word) {
        return length == word.length() && sql.regionMatches(true, start, word, 0, length);
    }

    private static boolean isOneOf(String sql, int start, int length, String[] words) {
        for (String word : words) {
            if (isWord(sql, start, length, word)) {
                return true;
            }
        }
        return false;
    }

    private static int skipLineComment(String sql, int from) {
        int end = sql.indexOf('\n', from);
        return end < 0 ? sql.length() : end + 1;
    }

    /** Returns the index after the comment that starts at {@code start}, or -1 if it is not closed. Comments nest. */
    private static int skipBlockComment(String sql, int start) {
        int depth = 0;
        int i = start;
        while (i + 1 < sql.length()) {
            char c = sql.charAt(i);
            char next = sql.charAt(i + 1);
            if (c == '/' && next == '*') {
                depth++;
                i += 2;
            } else if (c == '*' && next == '/') {
                depth--;
                i += 2;
                if (depth == 0) {
                    return i;
                }
            } else {
                i++;
            }
        }
        return -1;
    }

    /**
     * Returns the index after the quoted text that starts at {@code start}, or -1 if it is not closed. A backslash
     * escapes the next character, and a doubled quote is a quote.
     */
    private static int skipQuoted(String sql, int start, char quote) {
        int i = start + 1;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '\\') {
                i += 2;
            } else if (c == quote) {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                    i += 2;
                } else {
                    return i + 1;
                }
            } else {
                i++;
            }
        }
        return -1;
    }

    /**
     * Returns the class name of the deepest cause of {@code throwable}, following up to 16 causes. Use it to log a
     * failure without its message: a message can carry SQL, values, endpoints or a server response.
     *
     * @param throwable - exception to start from, can be {@code null}
     * @return class name of the deepest cause, or {@code "none"} if {@code throwable} is {@code null}
     */
    public static String rootCauseClassName(Throwable throwable) {
        if (throwable == null) {
            return "none";
        }
        Throwable current = throwable;
        for (int depth = 0; depth < ROOT_CAUSE_SEARCH_DEPTH && current.getCause() != null
                && current.getCause() != current; depth++) {
            current = current.getCause();
        }
        return current.getClass().getName();
    }
}
