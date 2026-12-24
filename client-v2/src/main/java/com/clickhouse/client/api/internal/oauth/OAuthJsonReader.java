package com.clickhouse.client.api.internal.oauth;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Minimal zero-dependency RFC 8259 JSON object reader for OAuth responses and JWT payloads.
 *
 * <p>Returns top-level scalar members ({@link String}, {@link Number}, {@link Boolean}, {@code null})
 * and skips nested objects/arrays iteratively using an explicit stack. Error messages never echo
 * the raw input text so secrets cannot leak into exceptions or logs.</p>
 */
public final class OAuthJsonReader {

    private static final int MAX_NESTING_DEPTH = 64;

    private final String input;
    private final int length;
    private int pos;

    private OAuthJsonReader(String input) {
        this.input = input;
        this.length = input.length();
        this.pos = 0;
    }

    /**
     * Parses a JSON object and returns its top-level members.
     * Nested objects and arrays are validated syntactically and stored as {@code null} (skipped).
     *
     * @param json JSON object text
     * @return top-level key-value map
     * @throws IllegalArgumentException if the input is not a valid JSON object
     */
    public static Map<String, Object> parseTopLevelObject(String json) {
        if (json == null) {
            throw new IllegalArgumentException("Malformed JSON: input is null");
        }
        return new OAuthJsonReader(json).readTopLevelObject();
    }

    private Map<String, Object> readTopLevelObject() {
        skipWhitespace();
        if (pos >= length || input.charAt(pos) != '{') {
            throw new IllegalArgumentException("Malformed JSON: expected object");
        }
        pos++;
        Map<String, Object> result = new LinkedHashMap<>();
        skipWhitespace();
        if (pos < length && input.charAt(pos) == '}') {
            pos++;
            expectEnd();
            return result;
        }
        while (true) {
            skipWhitespace();
            String key = readString();
            skipWhitespace();
            expectChar(':');
            skipWhitespace();
            Object value = readTopLevelValue();
            result.put(key, value);
            skipWhitespace();
            if (pos >= length) {
                throw new IllegalArgumentException("Malformed JSON: unterminated object");
            }
            char next = input.charAt(pos);
            if (next == '}') {
                pos++;
                expectEnd();
                return result;
            }
            if (next == ',') {
                pos++;
            } else {
                throw new IllegalArgumentException("Malformed JSON: expected ',' or '}'");
            }
        }
    }

    private Object readTopLevelValue() {
        if (pos >= length) {
            throw new IllegalArgumentException("Malformed JSON: unexpected end of input");
        }
        char c = input.charAt(pos);
        switch (c) {
            case '"':
                return readString();
            case '{':
            case '[':
                skipNestedContainer();
                return null;
            case 't':
                expectLiteral("true");
                return Boolean.TRUE;
            case 'f':
                expectLiteral("false");
                return Boolean.FALSE;
            case 'n':
                expectLiteral("null");
                return null;
            default:
                if (c == '-' || (c >= '0' && c <= '9')) {
                    return readNumber();
                }
                throw new IllegalArgumentException("Malformed JSON: unexpected value token");
        }
    }

    /**
     * Skips a nested JSON object or array iteratively with an explicit stack so deep nesting
     * cannot overflow the call stack.
     */
    private void skipNestedContainer() {
        // Stack stores expected closing delimiter: '}' for object, ']' for array.
        Deque<Character> stack = new ArrayDeque<>();
        boolean expectValue = true;
        while (true) {
            skipWhitespace();
            if (pos >= length) {
                throw new IllegalArgumentException("Malformed JSON: unterminated container");
            }
            char c = input.charAt(pos);
            if (expectValue) {
                if (c == '{') {
                    pushContainer(stack, '}');
                    pos++;
                    skipWhitespace();
                    if (pos < length && input.charAt(pos) == '}') {
                        pos++;
                        stack.pop();
                        if (stack.isEmpty()) {
                            return;
                        }
                        expectValue = false;
                    } else {
                        readString();
                        skipWhitespace();
                        expectChar(':');
                        expectValue = true;
                    }
                } else if (c == '[') {
                    pushContainer(stack, ']');
                    pos++;
                    skipWhitespace();
                    if (pos < length && input.charAt(pos) == ']') {
                        pos++;
                        stack.pop();
                        if (stack.isEmpty()) {
                            return;
                        }
                        expectValue = false;
                    } else {
                        expectValue = true;
                    }
                } else {
                    skipScalar();
                    if (stack.isEmpty()) {
                        return;
                    }
                    expectValue = false;
                }
            } else {
                char expectedClose = stack.peek();
                if (c == expectedClose) {
                    pos++;
                    stack.pop();
                    if (stack.isEmpty()) {
                        return;
                    }
                } else if (c == ',') {
                    pos++;
                    skipWhitespace();
                    if (expectedClose == '}') {
                        readString();
                        skipWhitespace();
                        expectChar(':');
                    }
                    expectValue = true;
                } else {
                    throw new IllegalArgumentException("Malformed JSON: expected ',' or closing delimiter");
                }
            }
        }
    }

    private static void pushContainer(Deque<Character> stack, char closeChar) {
        if (stack.size() >= MAX_NESTING_DEPTH) {
            throw new IllegalArgumentException("Malformed JSON: maximum nesting depth exceeded");
        }
        stack.push(closeChar);
    }

    private void skipScalar() {
        if (pos >= length) {
            throw new IllegalArgumentException("Malformed JSON: unexpected end of input");
        }
        char c = input.charAt(pos);
        switch (c) {
            case '"':
                readString();
                return;
            case 't':
                expectLiteral("true");
                return;
            case 'f':
                expectLiteral("false");
                return;
            case 'n':
                expectLiteral("null");
                return;
            default:
                if (c == '-' || (c >= '0' && c <= '9')) {
                    readNumber();
                    return;
                }
                throw new IllegalArgumentException("Malformed JSON: unexpected value token");
        }
    }

    private String readString() {
        expectChar('"');
        StringBuilder sb = new StringBuilder();
        while (pos < length) {
            char c = input.charAt(pos++);
            if (c == '"') {
                return sb.toString();
            }
            if (c == '\\') {
                if (pos >= length) {
                    throw new IllegalArgumentException("Malformed JSON: incomplete escape sequence");
                }
                char esc = input.charAt(pos++);
                switch (esc) {
                    case '"':
                    case '\\':
                    case '/':
                        sb.append(esc);
                        break;
                    case 'b':
                        sb.append('\b');
                        break;
                    case 'f':
                        sb.append('\f');
                        break;
                    case 'n':
                        sb.append('\n');
                        break;
                    case 'r':
                        sb.append('\r');
                        break;
                    case 't':
                        sb.append('\t');
                        break;
                    case 'u':
                        sb.append(readUnicodeEscape());
                        break;
                    default:
                        throw new IllegalArgumentException("Malformed JSON: invalid escape character");
                }
            } else if (c < 0x20) {
                throw new IllegalArgumentException("Malformed JSON: unescaped control character in string");
            } else {
                sb.append(c);
            }
        }
        throw new IllegalArgumentException("Malformed JSON: unterminated string");
    }

    private char readUnicodeEscape() {
        if (pos + 4 > length) {
            throw new IllegalArgumentException("Malformed JSON: incomplete unicode escape");
        }
        int codePoint = 0;
        for (int i = 0; i < 4; i++) {
            char ch = input.charAt(pos++);
            int digit = Character.digit(ch, 16);
            if (digit < 0) {
                throw new IllegalArgumentException("Malformed JSON: invalid unicode escape");
            }
            codePoint = (codePoint << 4) | digit;
        }
        return (char) codePoint;
    }

    private Number readNumber() {
        int start = pos;
        if (pos < length && input.charAt(pos) == '-') {
            pos++;
        }
        if (pos >= length) {
            throw new IllegalArgumentException("Malformed JSON: invalid number");
        }
        char firstDigit = input.charAt(pos);
        if (firstDigit == '0') {
            pos++;
        } else if (firstDigit >= '1' && firstDigit <= '9') {
            pos++;
            while (pos < length && isDigit(input.charAt(pos))) {
                pos++;
            }
        } else {
            throw new IllegalArgumentException("Malformed JSON: invalid number");
        }

        boolean isFloat = false;
        if (pos < length && input.charAt(pos) == '.') {
            isFloat = true;
            pos++;
            if (pos >= length || !isDigit(input.charAt(pos))) {
                throw new IllegalArgumentException("Malformed JSON: invalid fractional number");
            }
            while (pos < length && isDigit(input.charAt(pos))) {
                pos++;
            }
        }

        if (pos < length && (input.charAt(pos) == 'e' || input.charAt(pos) == 'E')) {
            isFloat = true;
            pos++;
            if (pos < length && (input.charAt(pos) == '+' || input.charAt(pos) == '-')) {
                pos++;
            }
            if (pos >= length || !isDigit(input.charAt(pos))) {
                throw new IllegalArgumentException("Malformed JSON: invalid exponent in number");
            }
            while (pos < length && isDigit(input.charAt(pos))) {
                pos++;
            }
        }

        String numStr = input.substring(start, pos);
        try {
            if (!isFloat) {
                return Long.valueOf(numStr);
            }
        } catch (NumberFormatException ignored) {
            // Fall back to Double for very large integers
        }
        try {
            Double d = Double.valueOf(numStr);
            if (d.isInfinite() || d.isNaN()) {
                throw new IllegalArgumentException("Malformed JSON: number out of range");
            }
            return d;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Malformed JSON: invalid number");
        }
    }

    private void expectLiteral(String literal) {
        if (pos + literal.length() > length || !input.regionMatches(pos, literal, 0, literal.length())) {
            throw new IllegalArgumentException("Malformed JSON: invalid literal");
        }
        pos += literal.length();
    }

    private void expectChar(char expected) {
        if (pos >= length || input.charAt(pos) != expected) {
            throw new IllegalArgumentException("Malformed JSON: unexpected character");
        }
        pos++;
    }

    private void expectEnd() {
        skipWhitespace();
        if (pos != length) {
            throw new IllegalArgumentException("Malformed JSON: unexpected trailing content");
        }
    }

    private void skipWhitespace() {
        while (pos < length) {
            char c = input.charAt(pos);
            if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                pos++;
            } else {
                break;
            }
        }
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }
}
