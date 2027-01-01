package com.clickhouse.client;

import java.net.InetSocketAddress;

/**
 * Address of the ClickHouse server that the tests use.
 */
public class ClickHouseNode {
    private final String host;
    private final int port;
    private final boolean secure;

    public ClickHouseNode(String host, int port, boolean secure) {
        this.host = host;
        this.port = port;
        this.secure = secure;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    /**
     * @return {@code http://host:port/}, or {@code https://host:port/} for a secure endpoint
     */
    public String getBaseUri() {
        return (secure ? "https://" : "http://") + host + ":" + port + "/";
    }

    public InetSocketAddress getAddress() {
        return new InetSocketAddress(host, port);
    }
}
