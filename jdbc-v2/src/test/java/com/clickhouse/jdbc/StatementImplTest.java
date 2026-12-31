package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientException;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.io.IOException;
import java.io.StreamCorruptedException;
import java.net.SocketTimeoutException;

public class StatementImplTest {

    @Test
    public void detectsNestedSocketTimeout() {
        SocketTimeoutException timeout = new SocketTimeoutException("read timed out");
        IOException incompleteRead = new IOException("incomplete compressed block", timeout);
        ClientException readFailure = new ClientException("failed to read value", incompleteRead);

        Assert.assertTrue(StatementImpl.hasCause(readFailure, SocketTimeoutException.class));
    }

    @Test
    public void ignoresOtherNestedFailures() {
        ClientException readFailure = new ClientException(
                "failed to read value", new StreamCorruptedException("corrupted compressed block"));

        Assert.assertFalse(StatementImpl.hasCause(readFailure, SocketTimeoutException.class));
    }

    @Test
    public void escapeTranslationKeepsTokenBoundaries() {
        // The braces of a JDBC escape separate it from the neighbouring text; dropping them must not
        // join the translation with that text into one token (issue #3772).
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT{fn ABS(-1)}"), "SELECT ABS(-1)");
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT{d '2020-01-01'}"),
                "SELECT toDate('2020-01-01')");
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT{ts '2020-01-01 10:00:00'}"),
                "SELECT timestamp('2020-01-01 10:00:00')");
        // A '-' at the end of a function escape must not merge with a following line comment
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT {fn ABS(-2) -}-- x\nb"),
                "SELECT ABS(-2) - -- x\nb");
    }

    @Test
    public void escapeTranslationLeavesSeparatedSqlUnchanged() {
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT {fn ABS(-1)}"), "SELECT ABS(-1)");
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT {d '2020-01-01'}"),
                "SELECT toDate('2020-01-01')");
        Assert.assertEquals(StatementImpl.escapedSQLToNative("INSERT INTO t VALUES ({fn ABS(-7)}, ?)"),
                "INSERT INTO t VALUES (ABS(-7), ?)");
        // An unclosed function escape is left exactly as written, including whitespace
        // after the prefix that was not an inserted separator
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT{fn ABS(-1)"), "SELECT{fn ABS(-1)");
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT{fn  ABS(-1)"), "SELECT{fn  ABS(-1)");
        Assert.assertEquals(StatementImpl.escapedSQLToNative("{fn  ABS(-1)"), "{fn  ABS(-1)");
        // A closed inner escape must not leak its separator flag into the restore
        // of an unclosed outer escape
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT{fn CONCAT({fn UCASE('a')},'b')"),
                "SELECT{fn CONCAT(UCASE('a'),'b')");
        Assert.assertEquals(StatementImpl.escapedSQLToNative("SELECT {fn CONCAT(x{fn UCASE('a')})"),
                "SELECT {fn CONCAT(x UCASE('a'))");
    }
}
