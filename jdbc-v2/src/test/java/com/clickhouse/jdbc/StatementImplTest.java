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
    public void escapeProcessingSkipsSlashSlashLineComments() {
        // A quote or brace in a // comment must not start quoted text or close a {fn ...} escape
        Assert.assertEquals(
                StatementImpl.escapedSQLToNative("SELECT 1 // it's\n, '{fn UCASE(x)}'"),
                "SELECT 1 // it's\n, '{fn UCASE(x)}'");
        Assert.assertEquals(
                StatementImpl.escapedSQLToNative("SELECT 1 // it's\n, {fn UCASE('a')}"),
                "SELECT 1 // it's\n, UCASE('a')");
        Assert.assertEquals(
                StatementImpl.escapedSQLToNative("SELECT {fn CONCAT('a', // }\n 'b')}, 2"),
                "SELECT CONCAT('a', // }\n 'b'), 2");
    }

    @Test
    public void escapeProcessingSkipsNestedBlockComments() {
        Assert.assertEquals(
                StatementImpl.escapedSQLToNative("SELECT 2 /* a /* b */ it's */, '{fn UCASE(x)}'"),
                "SELECT 2 /* a /* b */ it's */, '{fn UCASE(x)}'");
        Assert.assertEquals(
                StatementImpl.escapedSQLToNative("SELECT {fn CONCAT('a', /* x /* y */ } */ 'b')}, 2"),
                "SELECT CONCAT('a', /* x /* y */ } */ 'b'), 2");
        // An unterminated nested comment runs to the end of the statement, like the server reads it
        Assert.assertEquals(
                StatementImpl.escapedSQLToNative("SELECT 1 /* a /* b */ '{fn UCASE(x)}'"),
                "SELECT 1 /* a /* b */ '{fn UCASE(x)}'");
    }
}
