package com.clickhouse.client;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ClickHouseNodeTest {
    @Test(dataProvider = "nodes")
    public void testGetBaseUri(ClickHouseNode node, String expectedBaseUri) {
        Assert.assertEquals(node.getBaseUri(), expectedBaseUri);
    }

    @DataProvider(name = "nodes")
    public static Object[][] nodes() {
        return new Object[][] {
                {new ClickHouseNode("localhost", 8123, false), "http://localhost:8123/"},
                {new ClickHouseNode("localhost", 8443, true), "https://localhost:8443/"},
                {new ClickHouseNode("::1", 8123, false), "http://[::1]:8123/"},
                {new ClickHouseNode("[::1]", 8123, false), "http://[::1]:8123/"},
                // the certificate of the test server names localhost, not 127.0.0.1
                {ClickHouseNode.of("127.0.0.1", 8443, true), "https://localhost:8443/"},
                {ClickHouseNode.of("localhost", 8443, true), "https://localhost:8443/"},
        };
    }
}
