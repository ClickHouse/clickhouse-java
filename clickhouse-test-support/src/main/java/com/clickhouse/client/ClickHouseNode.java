package com.clickhouse.client;

import java.net.InetSocketAddress;

/**
 * Address of the ClickHouse server that the tests use.
 * <p>
 * The class has the name of the deprecated V1 class {@code com.clickhouse.client.ClickHouseNode}, so the V2 tests
 * keep their code. The review-lint check of pull requests finds classes by name, so each use of this class in
 * {@code src/main} has the comment {@code review-lint: allow-deprecated} until the V1 modules are removed.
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

    /**
     * Makes a node with the host name of the address. An IP address becomes its host name when a reverse lookup
     * finds one, for example {@code 127.0.0.1} becomes {@code localhost}, the name in the certificate of the test
     * server.
     *
     * @param host host name or IP address
     * @param port port
     * @param secure {@code true} for HTTPS
     * @return the node
     */
    public static ClickHouseNode of(String host, int port, boolean secure) {
        return new ClickHouseNode(new InetSocketAddress(host, port).getHostName(), port, secure);
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    /**
     * @return {@code http://host:port/}, or {@code https://host:port/} for a secure endpoint; an IPv6 address is in
     *         brackets
     */
    public String getBaseUri() {
        String uriHost = host.indexOf(':') >= 0 && !host.startsWith("[") ? "[" + host + "]" : host;
        return (secure ? "https://" : "http://") + uriHost + ":" + port + "/";
    }

    public InetSocketAddress getAddress() {
        return new InetSocketAddress(host, port);
    }

    @Override
    public String toString() {
        return getBaseUri();
    }
}
