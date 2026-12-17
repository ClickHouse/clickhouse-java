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
}
