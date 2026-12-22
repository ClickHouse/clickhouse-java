package com.clickhouse.jdbc;

import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.ClientConfigProperties;
import com.google.gson.Gson;
import org.slf4j.LoggerFactory;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

public class ClickHouseDriverTest extends JdbcIntegrationTest {
    @Test(groups = "integration")
    public void testAcceptUrl() throws SQLException {
        String address = getServerAddress(ClickHouseProtocol.HTTP, true);
        ClickHouseDriver driver = new ClickHouseDriver();
        Assert.assertTrue(driver.acceptsURL("jdbc:clickhouse://" + address));
        Assert.assertTrue(driver.acceptsURL("jdbc:clickhouse:http://" + address));
        Assert.assertTrue(driver.acceptsURL("jdbc:ch://" + address));
        Assert.assertTrue(driver.acceptsURL("jdbc:ch:http://" + address));
    }

    @Test(groups = "integration")
    public void testConnect() throws SQLException {
        if (isCloud())  {
            return; //
        }

        System.setProperty("clickhouse.jdbc.v1","true");
        String address = getServerAddress(ClickHouseProtocol.HTTP, true);
        ClickHouseDriver driver = new ClickHouseDriver();
        Connection conn = driver.connect("jdbc:clickhouse://default:" + ClickHouseServerForTest.getPassword() + "@" + address, null);
        conn.close();
        System.setProperty("clickhouse.jdbc.v1","false");
        ClickHouseDriver driver2 = new ClickHouseDriver();
        Connection conn2 = driver2.connect("jdbc:clickhouse://default:" + ClickHouseServerForTest.getPassword() + "@" + address, null);
        conn2.close();
    }

    @Test(groups = "integration")
    public void testV2Driver() {
        System.setProperty("clickhouse.jdbc.v1","false");
        ClickHouseDriver driver = new ClickHouseDriver();
        Boolean V1 = false;
        Boolean V2 = true;
        Assert.assertEquals(driver.isV2("jdbc:clickhouse://localhost:8123"), V2);
        Assert.assertEquals(driver.isV2("jdbc:clickhouse://localhost:8123?clickhouse.jdbc.v1=true"), V1);
        Assert.assertEquals(driver.isV2("jdbc:clickhouse://localhost:8123?clickhouse.jdbc.v1=false"), V2);
        Assert.assertEquals(driver.isV2("jdbc:clickhouse://localhost:8123?clickhouse.jdbc.v2=true"), V2);
        Assert.assertEquals(driver.isV2("jdbc:clickhouse://localhost:8123?clickhouse.jdbc.v2=false"), V1);
        System.setProperty("clickhouse.jdbc.v1","true");
    }

    private static final String PLAIN_URL = "jdbc:clickhouse://localhost:8123/default";
    private static final String V1_TRUE = PLAIN_URL + "?clickhouse.jdbc.v1=true";
    private static final String V1_FALSE = PLAIN_URL + "?clickhouse.jdbc.v1=false";
    private static final String V2_TRUE = PLAIN_URL + "?clickhouse.jdbc.v2=true";
    private static final String V2_FALSE = PLAIN_URL + "?clickhouse.jdbc.v2=false";

    @DataProvider
    public static Object[][] testDriverSelectionPerUrlDP() {
        return new Object[][] {
                {new String[] {V1_TRUE, PLAIN_URL, V2_TRUE}, new boolean[] {false, true, true}},
                {new String[] {V2_FALSE, V1_FALSE, PLAIN_URL}, new boolean[] {false, true, true}},
                {new String[] {V2_TRUE, V1_TRUE, PLAIN_URL, V2_FALSE}, new boolean[] {true, false, true, false}},
                {new String[] {V1_FALSE, V2_FALSE, V1_TRUE}, new boolean[] {true, false, false}},
        };
    }

    @Test(groups = "unit", dataProvider = "testDriverSelectionPerUrlDP")
    public void testDriverSelectionPerUrl(String[] urls, boolean[] v2) throws Exception {
        String previous = System.clearProperty("clickhouse.jdbc.v1");
        try {
            ClickHouseDriver driver = new ClickHouseDriver();
            for (int i = 0; i < urls.length; i++) {
                Assert.assertEquals(driver.isV2(urls[i]), v2[i], urls[i]);
                assertDelegate(driver, urls[i], v2[i]);
                Assert.assertTrue(driver.acceptsURL(urls[i]), urls[i]);
            }
            Assert.assertSame(driver.getDriver(PLAIN_URL), driver.getDriver(V2_TRUE), "v2 delegate must be reused");
            Assert.assertSame(driver.getDriver(V1_TRUE), driver.getDriver(V2_FALSE), "v1 delegate must be reused");
        } finally {
            restoreV1Property(previous);
        }
    }

    @Test(groups = "unit")
    public void testDriverSelectionFollowsSystemProperty() throws Exception {
        String previous = System.getProperty("clickhouse.jdbc.v1");
        try {
            ClickHouseDriver driver = new ClickHouseDriver();
            System.setProperty("clickhouse.jdbc.v1", "true");
            assertDelegate(driver, PLAIN_URL, false);
            assertDelegate(driver, V2_TRUE, false);
            Assert.assertEquals(driver.getMajorVersion(), new DriverV1().getMajorVersion());

            System.setProperty("clickhouse.jdbc.v1", "false");
            assertDelegate(driver, PLAIN_URL, true);
            assertDelegate(driver, V1_TRUE, false);
            Assert.assertEquals(driver.getMajorVersion(), new com.clickhouse.jdbc.Driver().getMajorVersion());
        } finally {
            restoreV1Property(previous);
        }
        Assert.assertEquals(System.getProperty("clickhouse.jdbc.v1"), previous);
    }

    @Test(groups = "unit")
    public void testDriverSelectionConcurrent() throws Exception {
        String previous = System.clearProperty("clickhouse.jdbc.v1");
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            ClickHouseDriver driver = new ClickHouseDriver();
            String[] urls = {V1_TRUE, PLAIN_URL, V2_FALSE, V2_TRUE};
            boolean[] v2 = {false, true, false, true};
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Integer>> results = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                final int offset = t;
                results.add(executor.submit(() -> {
                    start.await();
                    int wrong = 0;
                    for (int i = 0; i < 2000; i++) {
                        int u = (i + offset) % urls.length;
                        java.sql.Driver delegate = driver.getDriver(urls[u]);
                        if ((delegate instanceof com.clickhouse.jdbc.Driver) != v2[u]) {
                            wrong++;
                        }
                    }
                    return wrong;
                }));
            }
            start.countDown();
            int wrong = 0;
            for (Future<Integer> result : results) {
                wrong += result.get(30, TimeUnit.SECONDS);
            }
            Assert.assertEquals(wrong, 0, "calls that got the other driver");
        } finally {
            executor.shutdownNow();
            restoreV1Property(previous);
        }
    }

    @Test(groups = "integration")
    public void testConnectSelectsDriverPerUrl() throws Exception {
        if (isCloud()) {
            return; // v1 is not tested against cloud
        }

        String previous = System.clearProperty("clickhouse.jdbc.v1");
        try {
            String url = "jdbc:clickhouse://" + getServerAddress(ClickHouseProtocol.HTTP, true) + "/default";
            Properties properties = new Properties();
            properties.setProperty("user", ClickHouseServerForTest.getUsername());
            properties.setProperty("password", ClickHouseServerForTest.getPassword());
            ClickHouseDriver driver = new ClickHouseDriver();

            try (Connection conn = driver.connect(url + "?clickhouse.jdbc.v1=true", properties)) {
                Assert.assertEquals(conn.getClass().getName(), "com.clickhouse.jdbc.internal.ClickHouseConnectionImpl");
            }
            try (Connection conn = driver.connect(url, properties);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1")) {
                Assert.assertEquals(conn.getClass().getName(), "com.clickhouse.jdbc.ConnectionImpl");
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt(1), 1);
            }
            try (Connection conn = driver.connect(url + "?clickhouse.jdbc.v1=true", properties)) {
                Assert.assertEquals(conn.getClass().getName(), "com.clickhouse.jdbc.internal.ClickHouseConnectionImpl");
            }
        } finally {
            restoreV1Property(previous);
        }
    }

    private static void assertDelegate(ClickHouseDriver driver, String url, boolean v2) {
        java.sql.Driver delegate = driver.getDriver(url);
        Assert.assertEquals(delegate.getClass(), v2 ? com.clickhouse.jdbc.Driver.class : DriverV1.class, url);
    }

    private static void restoreV1Property(String previous) {
        if (previous == null) {
            System.clearProperty("clickhouse.jdbc.v1");
        } else {
            System.setProperty("clickhouse.jdbc.v1", previous);
        }
    }

    @Test(groups = "integration", dataProvider = "testGsonJsonParserFactoryWithShadedJarDP")
    public void testGsonJsonParserFactoryWithShadedJar(String jarProperty) throws Exception {
        String jarPath = System.getProperty(jarProperty);
        Assert.assertNotNull(jarPath, "System property " + jarProperty + " is not set: run the test with mvn verify");
        File jar = new File(jarPath);
        Assert.assertTrue(jar.isFile(), "No shaded jar " + jar.getAbsolutePath() + ": run the package phase first");
        try (JarFile jarFile = new JarFile(jar)) {
            List<String> entries = Collections.list(jarFile.entries()).stream()
                    .map(JarEntry::getName).collect(Collectors.toList());
            Assert.assertTrue(entries.stream().anyMatch(e -> e.startsWith("com/clickhouse/client/internal/com/google/common/")),
                    "Guava must stay relocated in " + jar);
            Assert.assertFalse(entries.stream().anyMatch(e -> e.startsWith("com/google/")),
                    "Unrelocated com.google classes in " + jar);
            Assert.assertFalse(entries.stream().anyMatch(e -> e.contains("google/gson/")),
                    "Gson classes in " + jar);
        }

        URL[] classpath = {jar.toURI().toURL(), codeSource(Gson.class), codeSource(LoggerFactory.class)};
        ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
        try (URLClassLoader loader = new URLClassLoader(classpath, ClassLoader.getSystemClassLoader().getParent())) {
            Thread.currentThread().setContextClassLoader(loader);
            String factoryName = "com.clickhouse.client.api.data_formats.GsonJsonParserFactory";

            Driver driver = (Driver) loader.loadClass("com.clickhouse.jdbc.Driver").getConstructor().newInstance();
            Properties properties = new Properties();
            properties.setProperty("user", ClickHouseServerForTest.getUsername());
            properties.setProperty("password", ClickHouseServerForTest.getPassword());
            properties.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "JSONEachRow");
            properties.setProperty(DriverProperties.JSON_PARSER_FACTORY.getKey(), factoryName);
            String url = "jdbc:ch:" + (isCloud() ? "" : "http://")
                    + ClickHouseServerForTest.getClickHouseAddress(ClickHouseProtocol.HTTP, false);
            try (Connection conn = driver.connect(url, properties);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1 AS num, 'test' AS str")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt("num"), 1);
                Assert.assertEquals(rs.getString("str"), "test");
                Assert.assertFalse(rs.next());
            }
            loader.loadClass(factoryName).getDeclaredMethod("customize", loader.loadClass("com.google.gson.GsonBuilder"));
        } finally {
            Thread.currentThread().setContextClassLoader(contextClassLoader);
        }
    }

    @DataProvider
    public static Object[][] testGsonJsonParserFactoryWithShadedJarDP() {
        return new Object[][] {
                {"clickhouse.jdbc.allJar"},
                {"clickhouse.jdbc.allDependenciesJar"},
        };
    }

    private static URL codeSource(Class<?> clazz) {
        return clazz.getProtectionDomain().getCodeSource().getLocation();
    }
}
