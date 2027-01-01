package com.clickhouse.client;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.net.InetAddress;
import java.net.UnknownHostException;

public class ClickHouseNodeTest {
    @Test(dataProvider = "nodes")
    public void testGetBaseUri(ClickHouseNode node, String expectedBaseUri) {
        Assert.assertEquals(node.getBaseUri(), expectedBaseUri);
    }

    @DataProvider(name = "nodes")
    public static Object[][] nodes() {
        return new Object[][] {
                {new ClickHouseNode(ClickHouseProtocol.HTTP, "localhost", 8123, false), "http://localhost:8123/"},
                {new ClickHouseNode(ClickHouseProtocol.HTTP, "localhost", 8443, true), "https://localhost:8443/"},
                {new ClickHouseNode(ClickHouseProtocol.HTTP, "::1", 8123, false), "http://[::1]:8123/"},
                {new ClickHouseNode(ClickHouseProtocol.HTTP, "[::1]", 8123, false), "http://[::1]:8123/"},
                // the scheme is the protocol name, as in the V1 class
                {new ClickHouseNode(ClickHouseProtocol.TCP, "localhost", 9000, false), "tcp://localhost:9000/"},
                {new ClickHouseNode(ClickHouseProtocol.TCP, "localhost", 9440, true), "tcps://localhost:9440/"},
                {new ClickHouseNode(ClickHouseProtocol.GRPC, "::1", 9100, false), "grpc://[::1]:9100/"},
                // the host name of the address, for example localhost: the certificate of the test server names
                // localhost, not 127.0.0.1
                {ClickHouseNode.of(ClickHouseProtocol.HTTP, "127.0.0.1", 8443, true),
                        "https://" + hostName("127.0.0.1") + ":8443/"},
                {ClickHouseNode.of(ClickHouseProtocol.HTTP, "localhost", 8443, true), "https://localhost:8443/"},
                {ClickHouseNode.of(ClickHouseProtocol.TCP, "localhost", 9000, false), "tcp://localhost:9000/"},
        };
    }

    private static String hostName(String address) {
        try {
            return InetAddress.getByName(address).getHostName();
        } catch (UnknownHostException e) {
            throw new IllegalStateException(e);
        }
    }
}
