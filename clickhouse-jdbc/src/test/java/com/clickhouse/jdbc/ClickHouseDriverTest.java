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
import java.util.Collections;
import java.util.List;
import java.util.Properties;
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

    @Test(groups = "integration", dataProvider = "testGsonJsonParserFactoryWithShadedJarDP")
    public void testGsonJsonParserFactoryWithShadedJar(String directory, String suffix) throws Exception {
        if (isCloud()) {
            return;
        }

        File jar = findShadedJar(directory, suffix);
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
            try (Connection conn = driver.connect("jdbc:clickhouse://" + getServerAddress(ClickHouseProtocol.HTTP), properties);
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
                {"target", "-all.jar"},
                {"target/bundle", "-all-dependencies.jar"},
        };
    }

    private static File findShadedJar(String directory, String suffix) {
        File dir = new File(System.getProperty("basedir", "."), directory);
        File[] jars = dir.listFiles((d, name) -> name.startsWith("clickhouse-jdbc-") && name.endsWith(suffix));
        Assert.assertNotNull(jars, "No directory " + dir.getAbsolutePath() + ": run the package phase first");
        Assert.assertEquals(jars.length, 1, "Shaded jars *" + suffix + " in " + dir.getAbsolutePath());
        return jars[0];
    }

    private static URL codeSource(Class<?> clazz) {
        return clazz.getProtectionDomain().getCodeSource().getLocation();
    }
}
