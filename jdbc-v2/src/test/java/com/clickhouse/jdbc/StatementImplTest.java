package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientException;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.IOException;
import java.io.StreamCorruptedException;
import java.net.SocketTimeoutException;
import java.time.Instant;

public class StatementImplTest {

    @DataProvider
    public Object[][] timestampExpressions() {
        return new Object[][] {
                {"1500-06-01T00:00:00.123456789Z", "toDateTime64('1500-06-01 00:00:00.12345678', 8, 'UTC')"},
                {"1677-09-21T00:12:43.145224191Z", "toDateTime64('1677-09-21 00:12:43.14522419', 8, 'UTC')"},
                {"1677-09-21T00:12:43.145224192Z", "fromUnixTimestamp64Nano(-9223372036854775808)"},
                {"2262-04-11T23:47:16.854775807Z", "fromUnixTimestamp64Nano(9223372036854775807)"},
                {"2262-04-11T23:47:16.854775808Z", "toDateTime64('2262-04-11 23:47:16.85477580', 8, 'UTC')"},
                {"3000-01-01T00:00:00Z", "toDateTime64('3000-01-01 00:00:00.00000000', 8, 'UTC')"},
                {"4892-10-07T21:52:48.547758079Z", "toDateTime64('4892-10-07 21:52:48.54775807', 8, 'UTC')"},
                {"4892-10-07T21:52:48.547758080Z", "toDateTime64('4892-10-07 21:52:48.5477580', 7, 'UTC')"},
                {"9999-12-31T23:59:59.999999999Z", "toDateTime64('9999-12-31 23:59:59.9999999', 7, 'UTC')"}
        };
    }

    @Test(dataProvider = "timestampExpressions")
    public void testTimestampExpression(String timestamp, String expected) {
        Assert.assertEquals(PreparedStatementImpl.encodeTimestamp(Instant.parse(timestamp)), expected);
    }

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
