package com.clickhouse.client;

import java.net.InetSocketAddress;
import java.util.Locale;

/**
 * Address of the ClickHouse server that the tests use.
 * <p>
 * The class has the name of the deprecated V1 class {@code com.clickhouse.client.ClickHouseNode}, so the V2 tests keep
 * their imports and types. The check "Diff and lint" of pull requests finds deprecated classes by name. So until the V1
 * modules are removed, the uses of this class in the other files of {@code src/main} have the comment
 * {@code review-lint: allow-deprecated}.
 */
public class ClickHouseNode {
    private final ClickHouseProtocol protocol;
    private final String host;
    private final int port;
    private final boolean secure;

    public ClickHouseNode(ClickHouseProtocol protocol, String host, int port, boolean secure) {
        this.protocol = protocol;
        this.host = host;
        this.port = port;
        this.secure = secure;
    }

    /**
     * Makes a node with the host name of the address. An IP address becomes its host name when a reverse lookup
     * finds one, for example {@code 127.0.0.1} becomes {@code localhost}, the name in the certificate of the test
     * server.
     *
     * @param protocol protocol of the endpoint
     * @param host host name or IP address
     * @param port port
     * @param secure {@code true} for a TLS endpoint
     * @return the node
     */
    public static ClickHouseNode of(ClickHouseProtocol protocol, String host, int port, boolean secure) {
        return new ClickHouseNode(protocol, new InetSocketAddress(host, port).getHostName(), port, secure);
    }

    public ClickHouseProtocol getProtocol() {
        return protocol;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    /**
     * The scheme is the protocol name in lower case, with {@code s} at the end for a secure endpoint, as in the V1
     * class: {@code http://host:port/}, {@code https://host:port/}, {@code tcp://host:port/}. An IPv6 address is in
     * brackets.
     *
     * @return the base URI of the endpoint
     */
    public String getBaseUri() {
        String uriHost = host.indexOf(':') >= 0 && !host.startsWith("[") ? "[" + host + "]" : host;
        return protocol.name().toLowerCase(Locale.ROOT) + (secure ? "s" : "") + "://" + uriHost + ":" + port + "/";
    }

    public InetSocketAddress getAddress() {
        return new InetSocketAddress(host, port);
    }

    @Override
    public String toString() {
        return getBaseUri();
    }
}
