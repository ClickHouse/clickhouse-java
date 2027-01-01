package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ClientMisconfigurationException;
import com.clickhouse.client.api.ServerException;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.testng.Assert.assertEquals;
import static org.testng.AssertJUnit.assertTrue;


public class DriverTest extends JdbcIntegrationTest {
    @Test(groups = { "integration" })
    public void testDriver() {
        try {
            DriverManager.registerDriver(new Driver());
        } catch (SQLException e) {
            Assert.fail("Failed to register ClickHouse JDBC driver", e);
        }
    }

    @Test(groups = { "integration" })
    public void testConnect() {
        try {
            Driver driver = new Driver();
            Properties props = new Properties();
            props.put(ClientConfigProperties.USER.getKey(), ClientConfigProperties.USER.getDefaultValue());
            props.put(ClientConfigProperties.PASSWORD.getKey(), getPassword());
            Assert.assertNotNull(driver.connect(getEndpointString(), props));
        } catch (SQLException e) {
            Assert.fail("Failed to connect to ClickHouse", e);
        }
    }

    @Test(groups = { "integration" })
    public void testAcceptsURL() {
        try {
            Driver driver = new Driver();
            Assert.assertTrue(driver.acceptsURL(getEndpointString()));
            Assert.assertTrue(driver.acceptsURL("jdbc:ch://localhost:8123"));
            Assert.assertTrue(driver.acceptsURL("jdbc:clickhouse://localhost:8123"));
            Assert.assertTrue(driver.acceptsURL("jdbc:clickhouse://localhost:8123?user=default&password=clickhouse"));
            Assert.assertFalse(driver.acceptsURL("jdbc:something://localhost:8123"));
        } catch (SQLException e) {
            Assert.fail("Failed to accept URL", e);
        }
    }

    @Test(groups = {"integration"}, dataProvider = "testGetPropertyInfoDP")
    public void testGetPropertyInfo(String url, Properties props, Map<String, String> checkProperties) {
        final Map<String, String> checkPropertiesCopy = new HashMap<>(checkProperties);
        try {
            Driver driver = new Driver();
            DriverPropertyInfo[] properties = driver.getPropertyInfo(url, props);

            for (DriverPropertyInfo property : properties) {
                Object expectedValue = checkPropertiesCopy.remove(property.name);
                if (expectedValue != null) {
                    assertEquals(property.value, expectedValue);
                } else {
                    for (DriverProperties driverProp : DriverProperties.values()) {
                        if (driverProp.getKey().equalsIgnoreCase(property.name)) {
                            assertEquals(property.value, driverProp.getDefaultValue());
                        }
                    }
                    for (ClientConfigProperties clientProp : ClientConfigProperties.values()) {
                        if (clientProp.getKey().equalsIgnoreCase(property.name)) {
                            assertEquals(property.value, clientProp.getDefaultValue());
                        }
                    }
                }
            }

            Assert.assertTrue(checkPropertiesCopy.isEmpty(), "Not checked properties: " + checkProperties);
        } catch (SQLException e) {
            Assert.fail("Failed to get property info", e);
        }
    }

    @DataProvider(name = "testGetPropertyInfoDP")
    public Object[][] testGetPropertyInfoDP() {
        return new Object[][]{
                {"jdbc:ch://localhost:8123/?async=true", null, Map.of(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), "true")},
                {"jdbc:ch://localhost:8123/?connection_ttl=10000&max_threads_per_client=100", null, Map.of(ClientConfigProperties.CONNECTION_TTL.getKey(), "10000",
                        ClientConfigProperties.MAX_THREADS_PER_CLIENT.getKey(), "100")},
                {"jdbc:ch://localhost:8123/?client_retry_on_failures=NoHttpResponse,SocketTimeout", null, Map.of(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(), "NoHttpResponse,SocketTimeout")},
                {"jdbc:ch://localhost:8123/?connection_ttl=10000&client_retry_on_failures=NoHttpResponse,SocketTimeout&max_threads_per_client=100",
                        null, Map.of(ClientConfigProperties.CLIENT_RETRY_ON_FAILURE.getKey(), "NoHttpResponse,SocketTimeout",
                        ClientConfigProperties.CONNECTION_TTL.getKey(), "10000",
                        ClientConfigProperties.MAX_THREADS_PER_CLIENT.getKey(), "100")}
        };
    }

    @Test(groups = {"integration"})
    public void testGetDriverVersion() {
        Driver driver = new Driver();
        String version = Driver.getLibraryVersion();
        assertTrue(version, version.matches("\\d+\\.\\d+\\.\\d+.*"));
        int[] expected = Driver.parseVersion(version);
        assertEquals(driver.getMajorVersion(), expected[0]);
        assertEquals(driver.getMinorVersion(), expected[1]);
    }

    @Test(groups = {"integration"}, dataProvider = "testParsingDriverVersionDP")
    public void testParsingDriverVersion(String version, int expectedMajor, int expectedMinor) {
        int[] versions = Driver.parseVersion(version);
        assertEquals(versions, new int[] { expectedMajor, expectedMinor });
    }

    @DataProvider(name = "testParsingDriverVersionDP")
    public static Object[][] testParsingDriverVersionDP() {
        return new Object[][]{
                {"", 0, 0},
                {null, 0, 0},
                {"0.9.1", 0x09, 0x01},
                {"1.0.0", 0x010000, 0},
                {"1.0.1", 0x010000, 1},
                {"1.1.1", 0x010001, 1},
                {"1.2.1", 0x010002, 1},
                {"5000.20.1", 0x13880014, 1},
                {"2.1.1", 0x020001, 1},
                {"2.1.1.0", 0x020001, 1},
        };
    }

    // The class loader of the driver has these files (src/test/resources): version 4.5.6, version ${revision}, and
    // a malformed file. It has no MISSING_VERSION_FILE.
    private static final String DRIVER_VERSION_FILE = "test-driver-version.properties";
    private static final String UNUSABLE_VERSION_FILE = "test-unusable-driver-version.properties";
    private static final String MALFORMED_VERSION_FILE = "test-malformed-driver-version.properties";
    private static final String MISSING_VERSION_FILE = "test-missing-driver-version.properties";

    @Test(groups = {"integration"}, dataProvider = "testReadVersionDP")
    public void testReadVersion(String contextLoader, String resource, String content, String expectedVersion) {
        ClassLoader savedLoader = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(contextLoader(contextLoader, resource, content));
            assertEquals(Driver.readVersion(resource), expectedVersion);
        } finally {
            Thread.currentThread().setContextClassLoader(savedLoader);
        }
    }

    @DataProvider(name = "testReadVersionDP")
    public static Object[][] testReadVersionDP() {
        // context class loader, resource, content of the file of the context class loader (null: no file),
        // expected version
        return new Object[][]{
                {"file", DRIVER_VERSION_FILE, "version=1.2.3\n", "1.2.3"},
                // the file of the context class loader has no usable version: the driver's file is not read
                {"file", DRIVER_VERSION_FILE, "version=${revision}\n", Driver.UNKNOWN_VERSION},
                {"file", DRIVER_VERSION_FILE, "version=\n", Driver.UNKNOWN_VERSION},
                {"file", DRIVER_VERSION_FILE, "name=jdbc-v2\n", Driver.UNKNOWN_VERSION},
                // reading with the context class loader fails: the driver's file is read
                {"file", DRIVER_VERSION_FILE, null, "4.5.6"},
                {"file", DRIVER_VERSION_FILE, "version=\\u12zz\n", "4.5.6"},
                {"none", DRIVER_VERSION_FILE, null, "4.5.6"},
                {"failing", DRIVER_VERSION_FILE, null, "4.5.6"},
                {"failing-close", DRIVER_VERSION_FILE, "version=1.2.3\n", "4.5.6"},
                // the driver has no usable file: the version read before the failing close stays
                {"failing-close", MISSING_VERSION_FILE, "version=1.2.3\n", "1.2.3"},
                {"failing-close", UNUSABLE_VERSION_FILE, "version=1.2.3\n", "1.2.3"},
                {"failing-close", MALFORMED_VERSION_FILE, "version=1.2.3\n", "1.2.3"},
                {"file", MISSING_VERSION_FILE, null, Driver.UNKNOWN_VERSION},
                {"file", UNUSABLE_VERSION_FILE, null, Driver.UNKNOWN_VERSION},
                {"file", MALFORMED_VERSION_FILE, null, Driver.UNKNOWN_VERSION},
        };
    }

    @Test(groups = {"integration"})
    public void testDriverInitializesWhenClassLoaderFails() throws Exception {
        // The driver and its dependencies in a class loader that throws the same exception for each read of the
        // version file: the static initializer reads it with the context class loader and the driver's one.
        List<URL> urls = new ArrayList<>();
        String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        for (String path : classPath.split(File.pathSeparator)) {
            urls.add(new File(path).toURI().toURL());
        }
        IllegalStateException stopped = new IllegalStateException("class loader is stopped");
        ClassLoader savedLoader = Thread.currentThread().getContextClassLoader();
        try (URLClassLoader loader = new URLClassLoader(urls.toArray(new URL[0]),
                ClassLoader.getSystemClassLoader().getParent()) {
            @Override
            public InputStream getResourceAsStream(String name) {
                if (name.equals("jdbc-v2-version.properties")) {
                    throw stopped;
                }
                return super.getResourceAsStream(name);
            }
        }) {
            Thread.currentThread().setContextClassLoader(loader);
            Class<?> driverClass = Class.forName(Driver.class.getName(), true, loader);
            Assert.assertNotSame(driverClass, Driver.class);
            assertEquals(driverClass.getMethod("getLibraryVersion").invoke(null), Driver.UNKNOWN_VERSION);
        } finally {
            Thread.currentThread().setContextClassLoader(savedLoader);
        }
    }

    private static ClassLoader contextLoader(String kind, String resource, String content) {
        switch (kind) {
            case "none":
                return null;
            case "failing":
                return new ClassLoader(null) {
                    @Override
                    public InputStream getResourceAsStream(String name) {
                        throw new IllegalStateException("class loader is stopped");
                    }
                };
            default:
                return new ClassLoader(null) {
                    @Override
                    public InputStream getResourceAsStream(String name) {
                        if (content == null || !name.equals(resource)) {
                            return null;
                        }
                        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
                        return !kind.equals("failing-close") ? new ByteArrayInputStream(bytes)
                                : new ByteArrayInputStream(bytes) {
                                    @Override
                                    public void close() throws IOException {
                                        throw new IOException("close failed");
                                    }
                                };
                    }
                };
        }
    }

    @Test(groups = { "integration" })
    public void testJdbcCompliant() {
        Driver driver = new Driver();
        Assert.assertFalse(driver.jdbcCompliant());
    }

    @Test(groups = { "integration" })
    public void testGetParentLogger() {
        try {
            Driver driver = new Driver();
            driver.getParentLogger();
            Assert.fail("Should not reach here");
        } catch (SQLException e) {
            assertEquals(e.getMessage(), "Method not supported");
        }
    }

    @Test(groups = { "integration" })
    public void testUnknownSettings() throws Exception {
        Driver driver = new Driver();
        try {
            driver.connect(getEndpointString() + "?unknown_setting=1", new Properties());
            Assert.fail("Exception expected");
        } catch (SQLException e) {
            Assert.assertTrue(e.getCause() instanceof ClientMisconfigurationException);
            Assert.assertTrue(e.getCause().getMessage().contains("unknown_setting"));
        }

        try {
            Properties properties = new Properties();
            properties.put("unknown_setting1", "1");
            driver.connect(getEndpointString(), properties).close();
            Assert.fail("Exception expected");
        } catch (SQLException e) {
            Assert.assertTrue(e.getCause() instanceof ClientMisconfigurationException);
            Assert.assertTrue(e.getCause().getMessage().contains("unknown_setting1"));
        }

        {
            Properties properties = new Properties();
            properties.put(DriverProperties.serverSetting("unknown_setting2"), "1");
            try (Connection connection = getJdbcConnection(properties)) {
                try {
                    connection.createStatement().execute("SELECT 1");
                    Assert.fail("Exception expected");
                } catch (SQLException e) {
                    Assert.assertTrue(e.getCause() instanceof ServerException);
                    assertEquals(((ServerException) e.getCause()).getCode(), ServerException.UNKNOWN_SETTING);
                }
            }
        }

        {
            Properties properties = new Properties();
            properties.put(DriverProperties.SECURE_CONNECTION.getKey(), "true");
            properties.put(DriverProperties.SCHEMA_TERM.getKey(), "catalog");
            try (Connection connection = getJdbcConnection(properties);
                 Statement stmt = connection.createStatement()) {
                // Verifies that creating a connection and statement with SECURE_CONNECTION and SCHEMA_TERM properties does not throw any exceptions.
            }
        }

        // next should not throw exception
        driver.connect(getEndpointString() + "?unknown_setting=1&" + ClientConfigProperties.IGNORE_UNKNOWN_CONFIG_KEY + "=true", new Properties()).close();
    }
}
