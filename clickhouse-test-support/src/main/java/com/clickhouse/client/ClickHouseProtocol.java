package com.clickhouse.client;

/**
 * Interfaces of the ClickHouse server that the test server opens, with their default ports.
 */
public enum ClickHouseProtocol {
    ANY(0, 0),
    HTTP(8123, 8443),
    TCP(9000, 9440),
    MYSQL(9004, 9004),
    POSTGRESQL(9005, 9005),
    GRPC(9100, 9100);

    private final int defaultPort;
    private final int defaultSecurePort;

    ClickHouseProtocol(int defaultPort, int defaultSecurePort) {
        this.defaultPort = defaultPort;
        this.defaultSecurePort = defaultSecurePort;
    }

    public int getDefaultPort() {
        return defaultPort;
    }

    public int getDefaultSecurePort() {
        return defaultSecurePort;
    }
}
