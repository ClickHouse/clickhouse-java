package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientException;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.IOException;
import java.io.StreamCorruptedException;
import java.net.SocketTimeoutException;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.Properties;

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

    @DataProvider
    public static Object[][] batchFailureDP() {
        return new Object[][] {
                // statement, streaming prepared statement, large batch, expected update counts
                {null, null, false, new long[] {1}},
                {null, null, true, new long[] {1}},
                {"INSERT INTO t (id, num) SELECT ?, toUInt8(?)", "true", false, new long[] {1}},
                {"INSERT INTO t (id, num) SELECT ?, toUInt8(?)", "false", true, new long[] {1}},
                // one multi-row INSERT for the whole batch: no entry is stored
                {"INSERT INTO t (id, num) VALUES (?, ?)", "true", false, new long[0]},
                {"INSERT INTO t (id, num) VALUES (?, ?)", "false", true, new long[0]},
        };
    }

    @Test(groups = {"unit"}, dataProvider = "batchFailureDP")
    public void testExecuteBatchThrowsBatchUpdateException(String preparedSql, String streaming, boolean large,
                                                           long[] expectedCounts) throws Exception {
        WireMockServer server = new WireMockServer(WireMockConfiguration.options().dynamicPort()
                .notifier(new ConsoleNotifier(false)));
        server.start();
        try {
            server.stubFor(WireMock.post(WireMock.anyUrl()).willReturn(WireMock.ok()
                    .withHeader("X-ClickHouse-Summary", "{\"written_rows\":\"1\"}")));
            server.stubFor(WireMock.post(WireMock.anyUrl()).withRequestBody(WireMock.containing("'invalid'"))
                    .willReturn(WireMock.serverError().withHeader("X-ClickHouse-Exception-Code", "6")
                            .withBody("Code: 6. DB::Exception: Cannot parse string 'invalid' as UInt8")));

            Properties properties = new Properties();
            properties.setProperty(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), "false");
            properties.setProperty(ClientConfigProperties.SERVER_TIMEZONE.getKey(), "UTC"); // no server info query
            if (streaming != null) {
                properties.setProperty(DriverProperties.STREAMING_PREPARED_STATEMENT.getKey(), streaming);
            }
            String[][] rows = {{"1", "1"}, {"2", "invalid"}, {"3", "3"}};
            try (Connection conn = new ConnectionImpl("jdbc:clickhouse://localhost:" + server.port() + "/default",
                    properties);
                 Statement stmt = preparedSql == null ? conn.createStatement() : conn.prepareStatement(preparedSql)) {
                for (String[] row : rows) {
                    if (preparedSql == null) {
                        stmt.addBatch("INSERT INTO t VALUES (" + row[0] + ", '" + row[1] + "')");
                    } else {
                        PreparedStatement ps = (PreparedStatement) stmt;
                        ps.setInt(1, Integer.parseInt(row[0]));
                        ps.setString(2, row[1]);
                        ps.addBatch();
                    }
                }
                BatchUpdateException e = Assert.expectThrows(BatchUpdateException.class,
                        large ? stmt::executeLargeBatch : stmt::executeBatch);
                Assert.assertTrue(e.getMessage().contains("Cannot parse string"), e.getMessage());
                Assert.assertEquals(e.getLargeUpdateCounts(), expectedCounts);
                Assert.assertEquals(e.getUpdateCounts().length, expectedCounts.length);
            }
            // the stored entries and the failed one were sent, the entry after the failed one was not
            server.verify(expectedCounts.length + 1, WireMock.postRequestedFor(WireMock.anyUrl())
                    .withRequestBody(WireMock.containing("INSERT INTO t")));
        } finally {
            server.stop();
        }
    }
}
