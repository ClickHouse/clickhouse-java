package com.clickhouse.jdbc;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;

@Deprecated
public class ClickHouseDriver implements java.sql.Driver {
    private static final Logger log = LoggerFactory.getLogger(ClickHouseDriver.class);
    private volatile java.sql.Driver v1Driver;
    private volatile java.sql.Driver v2Driver;

    static {
        load();
    }

    public ClickHouseDriver() {
        log.debug("ClickHouse JDBC driver version: {}", ClickHouseDriver.class.getPackage().getImplementationVersion());
    }

    public static void load() {
        try {
            log.debug("Loading the 'proxy' JDBC driver into DriverManager.");
            java.sql.DriverManager.registerDriver(new ClickHouseDriver());
        } catch (SQLException e) {
            throw new RuntimeException("Failed to register ClickHouse JDBC driver", e);
        }
    }

    public static void unload() {
        try {
            log.debug("Unloading the 'proxy' JDBC driver.");
            java.sql.DriverManager.deregisterDriver(new ClickHouseDriver());
        } catch (SQLException e) {
            throw new RuntimeException("Failed to deregister ClickHouse JDBC driver", e);
        }
    }


    public static boolean isV2() {
        return new ClickHouseDriver().isV2(null);
    }
    public boolean isV2(String url) {
        log.debug("Checking if V1 driver is requested. V2 is the default driver.");
        boolean v1Flag = Boolean.parseBoolean(System.getProperty("clickhouse.jdbc.v1", "false"));
        if (v1Flag) {
            log.debug("V1 driver is requested through system property.");
            return false;
        }

        if (url != null && url.contains("clickhouse.jdbc.v")) {
            if (url.contains("clickhouse.jdbc.v1=true")) {
                log.debug("V1 driver is requested through URL.");
                return false;
            } if (url.contains("clickhouse.jdbc.v2=false")) {
                log.debug("V1 driver is requested through URL.");
                return false;
            } else {
                log.debug("V2 driver is requested through URL.");
                return true;
            }
        }

        return true;
    }


    // Selects the driver for each URL: the instance registered in DriverManager is shared by all connections.
    java.sql.Driver getDriver(String url) {
        return isV2(url) ? getV2Driver() : getV1Driver();
    }

    private java.sql.Driver getV2Driver() {
        java.sql.Driver driver = v2Driver;
        if (driver == null) {
            synchronized (this) {
                driver = v2Driver;
                if (driver == null) {
                    log.debug("v2 driver");
                    driver = new com.clickhouse.jdbc.Driver();
                    v2Driver = driver;
                }
            }
        }
        return driver;
    }

    private java.sql.Driver getV1Driver() {
        java.sql.Driver driver = v1Driver;
        if (driver == null) {
            synchronized (this) {
                driver = v1Driver;
                if (driver == null) {
                    log.debug("v1 driver");
                    driver = new DriverV1();
                    v1Driver = driver;
                }
            }
        }
        return driver;
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        java.sql.Driver driver = getDriver(url);
        return driver.connect(url, info);
    }

    @Override
    public boolean acceptsURL(String url) throws SQLException {
        java.sql.Driver driver = getDriver(url);
        return driver.acceptsURL(url);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
        java.sql.Driver driver = getDriver(url);
        return driver.getPropertyInfo(url, info);
    }

    @Override
    public int getMajorVersion() {
        return getDriver(null).getMajorVersion();
    }

    @Override
    public int getMinorVersion() {
        return getDriver(null).getMinorVersion();
    }

    @Override
    public boolean jdbcCompliant() {
        return getDriver(null).jdbcCompliant();
    }

    @Override
    public java.util.logging.Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return getDriver(null).getParentLogger();
    }
}
