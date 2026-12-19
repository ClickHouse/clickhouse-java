package com.clickhouse.client;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.client.api.transport.internal.TransportResponse;
import com.clickhouse.data.ClickHouseFormat;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

public class UnknownResponseFormatTest {

    @Test(groups = { "unit" })
    public void binaryReaderRejectsUnknownResponseFormat() {
        Client client = new Client.Builder()
                .addEndpoint("http://localhost:8123")
                .setUsername("default")
                .setPassword("")
                .build();
        try (QueryResponse response = new QueryResponse(Mockito.mock(TransportResponse.class),
                ClickHouseFormat.Unknown, new QuerySettings(), null)) {
            IllegalArgumentException e = Assert.expectThrows(IllegalArgumentException.class,
                    () -> client.newBinaryFormatReader(response));
            Assert.assertTrue(e.getMessage().contains("does not recognize"), e.getMessage());
        } catch (Exception e) {
            throw new AssertionError(e);
        } finally {
            client.close();
        }
    }
}
