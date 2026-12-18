package com.clickhouse.jdbc;

import com.clickhouse.jdbc.internal.ExceptionUtils;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;

public class DataSourceImpl implements DataSource, JdbcV2Wrapper {
    private static final Logger log = Logger.getLogger(DataSourceImpl.class.getName());
    private String url;
    private Properties info;
    private final Driver driver;
    private PrintWriter logWriter;

    public void setUrl(String url) {
        this.url = url;
    }

    private Properties getProperties() {
        Properties copy = new Properties();
        copy.putAll(info);
        return copy;
    }

    public void setProperties(Properties info) {
        this.info = info;
    }

    
    public DataSourceImpl() {//No-arg constructor required by the standard
        this(null, new Properties());
    }

    public DataSourceImpl(String url, Properties info) {
        this.url = url;
        this.info = info;
        this.driver = new Driver(this);
    }

    @Override
    public Connection getConnection() throws SQLException {
        return connect(this.info);
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        Properties info = getProperties();
        info.setProperty("user", username);
        info.setProperty("password", password);

        return connect(info);
    }

    /**
     * Opens a connection with the driver. {@link Driver#connect(String, Properties)} returns {@code null} for a URL
     * that is not for this driver, but a data source must return a connection or throw.
     */
    private Connection connect(Properties info) throws SQLException {
        Connection connection = driver.connect(this.url, info);
        if (connection == null) {
            throw new SQLException("Data source URL must start with jdbc:clickhouse: or jdbc:ch:",
                    ExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        }
        return connection;
    }

    @Override
    public PrintWriter getLogWriter() throws SQLException {
        return logWriter;
    }

    @Override
    public void setLogWriter(PrintWriter out) throws SQLException {
        logWriter = out;
    }

    @Override
    public void setLoginTimeout(int seconds) throws SQLException {
        throw new SQLFeatureNotSupportedException("Method not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }

    @Override
    public int getLoginTimeout() throws SQLException {
        throw new SQLFeatureNotSupportedException("Method not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException("Method not supported", ExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }
}
