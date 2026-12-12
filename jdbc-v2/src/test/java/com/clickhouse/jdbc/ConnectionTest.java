package com.clickhouse.jdbc;

import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseServerForTest;
import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.DataTypeUtils;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.internal.ServerSettings;
import com.clickhouse.client.api.internal.Versions;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.data.ClickHouseFormat;
import com.clickhouse.jdbc.internal.ExceptionUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.math.BigDecimal;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.sql.Struct;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.TemporalAccessor;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Properties;
import java.util.regex.Pattern;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

public class ConnectionTest extends JdbcIntegrationTest {

    @Test(groups = { "integration" })
    public void createAndCloseStatementTest() throws SQLException {
        Connection conn = getJdbcConnection();
        Statement stmt = conn.createStatement();
        PreparedStatement pStmt = conn.prepareStatement("SELECT ? as v");
        pStmt.setString(1, "test string");
        conn.close();
        conn.close(); // check second attempt doesn't throw anything
        assertThrows(SQLException.class, conn::createStatement);

        try {
            stmt.executeQuery("SELECT 1");
            fail("Exception expected");
        } catch (SQLException e) {
            Assert.assertTrue(e.getMessage().contains("closed"));
        }

        try {
            pStmt.executeQuery();
            fail("Exception expected");
        } catch (SQLException e) {
           Assert.assertTrue(e.getMessage().contains("closed"));

        }
    }

    @Test(groups = { "integration" })
    public void testCreateUnsupportedStatements() throws Throwable {

        boolean[] throwUnsupportedException = new boolean[] {false, true};

        for (boolean flag : throwUnsupportedException) {
            Properties props = new Properties();
            if (flag) {
                props.setProperty(DriverProperties.IGNORE_UNSUPPORTED_VALUES.getKey(), "true");
            }

            try (Connection conn = this.getJdbcConnection(props)) {
                Assert.ThrowingRunnable[] createStatements = new Assert.ThrowingRunnable[]{
                        () -> conn.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY),
                        () -> conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_UPDATABLE),
                        () -> conn.prepareStatement("SELECT 1", Statement.RETURN_GENERATED_KEYS),
                        () -> conn.prepareStatement("SELECT 1", new int[]{1}),
                        () -> conn.prepareStatement("SELECT 1", new String[]{"1"}),
                        () -> conn.prepareStatement("SELECT 1", ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_UPDATABLE),
                        () -> conn.prepareStatement("SELECT 1", ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY),
                        () -> conn.prepareCall("SELECT 1"),
                        () -> conn.prepareCall("SELECT 1", ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY),
                        () -> conn.prepareCall("SELECT 1", ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,  ResultSet.HOLD_CURSORS_OVER_COMMIT),
                        conn::setSavepoint,
                        () -> conn.setSavepoint("save point"),
                        conn::createSQLXML,
                        () -> conn.setAutoCommit(false)
                };

                for (Assert.ThrowingRunnable createStatement : createStatements) {
                    if (!flag) {
                        Assert.assertThrows(SQLFeatureNotSupportedException.class, createStatement );
                    } else {
                        createStatement.run();
                    }
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void nativeSQLTest() throws SQLException {
        try (Connection conn = this.getJdbcConnection()) {
            String escapedSQL = "SELECT \n{ts '2024-01-02 02:01:01'} as v1,\n {d '2024-01-02 02:01:01'} as v2,\n {d ?} as v3";
            String nativeSQL = "SELECT \ntimestamp('2024-01-02 02:01:01') as v1,\n toDate('2024-01-02 02:01:01') as v2,\n {d ?} as v3";
            Assert.assertEquals(conn.nativeSQL(escapedSQL), nativeSQL);

            Assert.expectThrows(IllegalArgumentException.class, () -> conn.nativeSQL(null));
            Assert.assertEquals(conn.nativeSQL("SELECT 1 as t"), "SELECT 1 as t");
        }
    }

    @Test(groups = { "integration" })
    public void setAutoCommitTest() throws SQLException {
        try (Connection localConnection = this.getJdbcConnection()) {
            assertThrows(SQLFeatureNotSupportedException.class, () -> localConnection.setAutoCommit(false));
            Assert.assertTrue(localConnection.getAutoCommit());
            localConnection.setAutoCommit(true);
        }

        Properties prop = new Properties();
        prop.setProperty(DriverProperties.IGNORE_UNSUPPORTED_VALUES.getKey(), "true");
        try (Connection localConnection = getJdbcConnection(prop)) {
            localConnection.setAutoCommit(false);
            Assert.assertTrue(localConnection.getAutoCommit());
            localConnection.setAutoCommit(true);
            Assert.assertTrue(localConnection.getAutoCommit());
            localConnection.setAutoCommit(false);
        }
    }

    @Test(groups = { "integration" })
    public void testCommitRollback() throws SQLException {
        try (Connection localConnection = this.getJdbcConnection()) {
            assertThrows(SQLFeatureNotSupportedException.class, localConnection::commit);
            assertThrows(SQLFeatureNotSupportedException.class, localConnection::rollback);
            assertThrows(SQLFeatureNotSupportedException.class, () -> localConnection.rollback(null));
        }

        Properties prop = new Properties();
        prop.setProperty(DriverProperties.IGNORE_UNSUPPORTED_VALUES.getKey(), "true");
        try (Connection localConnection = this.getJdbcConnection(prop)) {
            localConnection.commit();
            localConnection.rollback();
            localConnection.rollback(null);
        }
    }


    @Test(groups = { "integration" })
    public void testClosedConnectionThrows() throws SQLException {
        for (boolean ignoreUnsupported : new boolean[] { false, true }) {
            Properties prop = new Properties();
            prop.setProperty(DriverProperties.IGNORE_UNSUPPORTED_VALUES.getKey(), String.valueOf(ignoreUnsupported));
            Connection conn = this.getJdbcConnection(prop);
            conn.close();

            assertThrows(SQLException.class, conn::getNetworkTimeout);
            assertThrows(SQLException.class, conn::getCatalog);
            assertThrows(SQLException.class, conn::commit);
            assertThrows(SQLException.class, conn::rollback);
            assertThrows(SQLClientInfoException.class, () -> conn.setClientInfo("ApplicationName", "x"));
            assertThrows(SQLClientInfoException.class, () -> conn.setClientInfo(new Properties()));

            // these stay allowed on a closed connection
            conn.close();
            Assert.assertTrue(conn.isClosed());
            Assert.assertFalse(conn.isValid(1));
        }
    }

    @Test(groups = { "integration" })
    public void closeTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        Assert.assertFalse(localConnection.isClosed());
        localConnection.close();
        Assert.assertTrue(localConnection.isClosed());
        assertThrows(SQLException.class, localConnection::createStatement);
        assertThrows(SQLException.class, () -> localConnection.prepareStatement("SELECT 1"));
    }

    @Test(groups = { "integration" })
    public void getMetaDataTest() throws SQLException {
        try (Connection localConnection = this.getJdbcConnection()) {
            DatabaseMetaData metaData = localConnection.getMetaData();
            Assert.assertNotNull(metaData);
            Assert.assertEquals(metaData.getConnection(), localConnection);
        }
    }

    @Test(groups = { "integration" })
    public void setReadOnlyTest() throws SQLException {
        try (Connection conn = this.getJdbcConnection()) {
            assertFalse(conn.isReadOnly());
            conn.setReadOnly(true);
            Assert.assertTrue(conn.isReadOnly());
            conn.setReadOnly(false);
            Assert.assertFalse(conn.isReadOnly());
        }
    }

    @Test(groups = { "integration" })
    public void setCatalogTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        localConnection.setCatalog("catalog-name");
        Assert.assertNull(localConnection.getCatalog());
    }

    @Test(groups = { "integration" })
    public void setTransactionIsolationTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        localConnection.setTransactionIsolation(Connection.TRANSACTION_NONE);
        Assert.assertEquals(localConnection.getTransactionIsolation(), Connection.TRANSACTION_NONE);
        assertThrows(SQLFeatureNotSupportedException.class, () -> localConnection.setTransactionIsolation(Connection.TRANSACTION_READ_UNCOMMITTED));
        assertThrows(SQLFeatureNotSupportedException.class, () -> localConnection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED));
        assertThrows(SQLFeatureNotSupportedException.class, () -> localConnection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ));
        assertThrows(SQLFeatureNotSupportedException.class, () -> localConnection.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE));
    }

    @Test(groups = { "integration" })
    public void getTransactionIsolationTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        Assert.assertEquals(localConnection.getTransactionIsolation(), Connection.TRANSACTION_NONE);
    }

    @Test(groups = { "integration" })
    public void getWarningsTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        Assert.assertNull(localConnection.getWarnings());
    }

    @Test(groups = { "integration" })
    public void clearWarningsTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        localConnection.clearWarnings();
    }


    @Test(groups = { "integration" })
    public void typeMapTest() throws SQLException {
        try (Connection localConnection = this.getJdbcConnection()) {
            java.util.Map<String, Class<?>> typeMap = localConnection.getTypeMap();
            Assert.assertNotNull(typeMap);

            java.util.Map<String, Class<?>> newMap = new java.util.HashMap<>(typeMap);
            newMap.put("UInt64", String.class);
            localConnection.setTypeMap(newMap);

            Assert.assertEquals(localConnection.getTypeMap().get("UInt64"), String.class);
            
            assertThrows(SQLException.class, () -> localConnection.setTypeMap(null));
        }
    }

    @Test(groups = { "integration" })
    public void setHoldabilityTest() throws SQLException {
        try (Connection conn = this.getJdbcConnection()) {
            Assert.assertEquals(conn.getHoldability(), ResultSet.HOLD_CURSORS_OVER_COMMIT);
            conn.setHoldability(ResultSet.CLOSE_CURSORS_AT_COMMIT);
            Assert.assertEquals(conn.getHoldability(), ResultSet.HOLD_CURSORS_OVER_COMMIT);
            assertThrows(SQLException.class, () -> conn.setHoldability(-1));
        }
    }

    @Test(groups = { "integration" })
    public void setSavepointTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        assertThrows(SQLFeatureNotSupportedException.class, localConnection::setSavepoint);
        assertThrows(SQLFeatureNotSupportedException.class, () -> localConnection.setSavepoint("savepoint-name"));
    }

    @Test(groups = { "integration" })
    public void releaseSavepointTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        assertThrows(SQLFeatureNotSupportedException.class, () -> localConnection.releaseSavepoint(null));
    }

    @Test(groups = { "integration" })
    public void createClobTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        assertThrows(SQLFeatureNotSupportedException.class, localConnection::createClob);
    }

    @Test(groups = { "integration" })
    public void createBlobTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        assertThrows(SQLFeatureNotSupportedException.class, localConnection::createBlob);
    }

    @Test(groups = { "integration" })
    public void createNClobTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        assertThrows(SQLFeatureNotSupportedException.class, localConnection::createNClob);
    }

    @Test(groups = { "integration" })
    public void createSQLXMLTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        assertThrows(SQLFeatureNotSupportedException.class, localConnection::createSQLXML);
    }

    @Test(groups = { "integration" })
    public void isValidTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        assertThrows(SQLException.class, () -> localConnection.isValid(-1));
        Assert.assertTrue(localConnection.isValid(0));
    }

    @Test(groups = { "integration" }, dataProvider = "setAndGetClientInfoTestDataProvider")
    public void setAndGetClientInfoTest(String clientName) throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        final String unsupportedProperty = "custom-unsupported-property";

        // case when set via config
        Properties clientNameConfig = new Properties();
        if (clientName != null) {
            clientNameConfig.setProperty(ClientConfigProperties.CLIENT_NAME.getKey(), clientName);
        }
        try (Connection localConnection = this.getJdbcConnection(clientNameConfig);
             Statement stmt = localConnection.createStatement()) {

            executeQueryAndVerifyUserAgent(stmt, clientName);
        }

        // case when set in runtime
        try (Connection localConnection = this.getJdbcConnection();
                Statement stmt = localConnection.createStatement()) {

            executeQueryAndVerifyUserAgent(stmt, ""); // default value

            localConnection.setClientInfo(unsupportedProperty, "i-am-unsupported-property");
            Assert.assertNull(localConnection.getClientInfo("custom-property"));
            localConnection.setClientInfo(ClientInfoProperties.APPLICATION_NAME.getKey(), clientName);
            Assert.assertEquals(localConnection.getClientInfo(ClientInfoProperties.APPLICATION_NAME.getKey()), clientName);
            Assert.assertNull(localConnection.getClientInfo(unsupportedProperty));

            executeQueryAndVerifyUserAgent(stmt, clientName);
        }
    }

    private String executeQueryAndVerifyUserAgent(Statement stmt, String clientName) throws Exception {
        final String testQuery = "SELECT '" + UUID.randomUUID() + "'";
        stmt.execute(testQuery);
        String queryId = ((StatementImpl)stmt).getLastQueryId();
        stmt.getResultSet().close(); // close result set to finalize request.
        stmt.execute("SYSTEM FLUSH LOGS" + onCluster());

        final String logQuery ="SELECT http_user_agent FROM clusterAllReplicas('default', system.query_log) WHERE query_id = " +  stmt.enquoteLiteral(queryId);
        boolean found = false;
        String userAgent = null;
        for (int i = 0; i < 10; i++) {
            try (ResultSet rs = stmt.executeQuery(logQuery)) {
                if (rs.next()) {
                    found = true;
                    userAgent = rs.getString("http_user_agent");
                    break;
                }
            }
            Thread.sleep(500);
        }
        Assert.assertTrue(found, "Query log record not found for query_id=" + queryId);
        if (clientName != null && !clientName.isEmpty()) {
            Assert.assertTrue(userAgent.startsWith(clientName), "Expected to start with '" + clientName + "' but value was '" + userAgent + "'");
        }
        Assert.assertTrue(userAgent.contains(Client.CLIENT_USER_AGENT), "Expected to contain '" + Client.CLIENT_USER_AGENT + "' but value was '" + userAgent + "'");
        Assert.assertTrue(userAgent.contains(Driver.DRIVER_CLIENT_NAME), "Expected to contain '" + Driver.DRIVER_CLIENT_NAME + "' but value was '" + userAgent + "'");
        return userAgent;
    }

    @Test(groups = { "integration" }, dataProvider = "clientMetadataInUserAgentDP")
    public void testClientMetadataInUserAgent(boolean setInUrl) throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        final String metadata = "fv=flink/2.0.0,api=table";
        Properties info = new Properties();
        info.setProperty("user", "default");
        info.setProperty("password", ClickHouseServerForTest.getPassword());
        info.setProperty(ClientConfigProperties.DATABASE.getKey(), ClickHouseServerForTest.getDatabase());
        String url = getEndpointString();
        if (setInUrl) {
            url += "?" + ClientConfigProperties.CLIENT_ID_METADATA.getKey() + "=" + metadata;
        } else {
            info.setProperty(ClientConfigProperties.CLIENT_ID_METADATA.getKey(), metadata);
        }

        String expectedSuffix = "clickhouse-java-v2/" + Client.clientVersion + " (fv:flink/2.0.0; api:table; lv:java/"
                + System.getProperty("java.version") + "; os:" + System.getProperty("os.name") + "; arch:"
                + System.getProperty("os.arch") + "; hc:ahc_" + Versions.APACHE_HTTP_CLIENT + ")";
        try (Connection localConnection = new ConnectionImpl(url, info);
             Statement stmt = localConnection.createStatement()) {
            String userAgent = executeQueryAndVerifyUserAgent(stmt, null);
            Assert.assertTrue(userAgent.endsWith(expectedSuffix),
                    "Expected to end with '" + expectedSuffix + "' but value was '" + userAgent + "'");

            localConnection.setClientInfo(ClientInfoProperties.APPLICATION_NAME.getKey(), "my-app/1.0");
            userAgent = executeQueryAndVerifyUserAgent(stmt, "my-app/1.0");
            Assert.assertTrue(userAgent.endsWith(expectedSuffix),
                    "Expected to end with '" + expectedSuffix + "' but value was '" + userAgent + "'");
        }
    }

    @DataProvider(name = "frameworksInUserAgentDP")
    public static Object[][] frameworksInUserAgentDP() {
        return new Object[][] {
            {"apache.spark", "", false, null},
            {"apache.spark+apache.flink", "my-app/1.0", false, null},
            {"apache.spark", "my-app/1.0", false, "fv=flink/2.0.0,api=table"},
            {"apache.spark", "my-app/1.0", false, "fw=custom"},
            {"apache.spark", "my-app/1.0", true, null},
            {"", "my-app/1.0", false, null},
        };
    }

    @Test(groups = { "integration" }, dataProvider = "frameworksInUserAgentDP")
    public void testDetectedFrameworksInUserAgent(String frameworks, String appName, boolean disabled,
                                                  String metadata) throws Exception {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        String previous = Driver.FrameworksDetection.frameworksDetected;
        try {
            Driver.FrameworksDetection.frameworksDetected = frameworks;
            Properties info = new Properties();
            info.setProperty("user", "default");
            info.setProperty("password", ClickHouseServerForTest.getPassword());
            info.setProperty(ClientConfigProperties.DATABASE.getKey(), ClickHouseServerForTest.getDatabase());
            info.setProperty(DriverProperties.DISABLE_FRAMEWORKS_DETECTION.getKey(), Boolean.toString(disabled));
            if (metadata != null) {
                info.setProperty(ClientConfigProperties.CLIENT_ID_METADATA.getKey(), metadata);
            }

            String expectedFw = disabled || frameworks.isEmpty() ? null
                    : (metadata != null && metadata.startsWith("fw=") ? "custom" : frameworks);
            // <app_name>/<app_version> <client_name>/<client_version> (<key1>:<value1>; <key2>:<value2>)
            String app = appName.isEmpty() ? "" : Pattern.quote(appName) + " ";
            String format = app + "jdbc-v2/\\S+ clickhouse-java-v2/\\S+ \\([^()]*\\)";

            try (Connection localConnection = new ConnectionImpl(getEndpointString(), info);
                 Statement stmt = localConnection.createStatement()) {
                // the application name is set the same way as clients do it after connecting
                localConnection.setClientInfo(ClientInfoProperties.APPLICATION_NAME.getKey(), appName);
                String userAgent = executeQueryAndVerifyUserAgent(stmt, appName);
                Assert.assertTrue(userAgent.matches(format), "Unexpected User-Agent format: " + userAgent);
                Assert.assertEquals(userAgent.contains("fw:" + expectedFw), expectedFw != null, userAgent);
                if (expectedFw != null) {
                    Assert.assertTrue(userAgent.contains("fw:" + expectedFw + ";") || userAgent.contains("fw:" + expectedFw + ")"), userAgent);
                }
            }
        } finally {
            Driver.FrameworksDetection.frameworksDetected = previous;
        }
    }

    @DataProvider(name = "clientMetadataInUserAgentDP")
    public static Object[][] clientMetadataInUserAgentDP() {
        return new Object[][] {{false}, {true}};
    }

    @Test(groups = { "integration" })
    public void influenceUserAgentClientNameTest() throws SQLException {
        if (isCloud()) {
            throw new SkipException("Cloud does not support flushing query_log");
        }

        String clientName = UUID.randomUUID().toString().replace("-", "");
        influenceUserAgentTest(clientName, "?" + ClientConfigProperties.CLIENT_NAME.getKey() + "=" + clientName);
        influenceUserAgentTest(clientName, "?" + ClientConfigProperties.PRODUCT_NAME.getKey() + "=" + clientName);
    }

    private void influenceUserAgentTest(String clientName, String urlParam) throws SQLException {
        Properties info = new Properties();
        info.setProperty("user", "default");
        info.setProperty("password", ClickHouseServerForTest.getPassword());
        info.setProperty(ClientConfigProperties.DATABASE.getKey(), ClickHouseServerForTest.getDatabase());

        try (Connection localConnection = new ConnectionImpl(getEndpointString() + urlParam, info);
             Statement stmt = localConnection.createStatement()) {

            final String testQuery = "SELECT '" + UUID.randomUUID() + "'";
            stmt.execute(testQuery);
            stmt.getResultSet().close(); // finalize request
            stmt.execute("SYSTEM FLUSH LOGS" + onCluster());

            final String logQuery ="SELECT http_user_agent " +
                    " FROM clusterAllReplicas('default', system.query_log) WHERE query = '" + testQuery.replaceAll("'", "\\\\'") + "'";
            boolean found = false;
            String userAgent = null;
            for (int i = 0; i < 10; i++) {
                try (ResultSet rs = stmt.executeQuery(logQuery)) {
                    if (rs.next()) {
                        found = true;
                        userAgent = rs.getString("http_user_agent");
                        break;
                    }
                }
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
            Assert.assertTrue(found, "Query log record not found for query=" + testQuery);
            Assert.assertTrue(userAgent.startsWith(clientName), "Expected to start with '" + clientName + "' but value was '" + userAgent + "'");
        }
    }

    @DataProvider(name = "setAndGetClientInfoTestDataProvider")
    public static Object[][] setAndGetClientInfoTestDataProvider() {
        return new Object[][] {
                {"product (version 1.0)"},
                {null},
                {""}
        };
    }

    @Test(groups = { "integration" })
    public void testCreateArray() throws SQLException {
        try (Connection conn = getJdbcConnection()) {

            final String baseType = "Tuple(String, Int8)";
            final String tableName = "array_create_test";
            final String arrayType = "Array(" + baseType + ")";
            try (Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("CREATE TABLE " +tableName + " (v1 " + arrayType + ") ORDER BY ()");
                waitForTableOnAllReplicas(tableName);


                Struct tuple1 = conn.createStruct(baseType, new Object[]{"v1", (byte)10});
                Struct tuple2 = conn.createStruct(baseType, new Object[]{"v2", (byte)20});

                Struct[] srcArray = new Struct[] { tuple1, tuple2};

                Array arrayValue = conn.createArrayOf("Tuple(String, Int8)", srcArray );
                assertEquals(arrayValue.getBaseTypeName(), baseType);
                assertEquals(arrayValue.getBaseType(), JDBCType.OTHER.getVendorTypeNumber());
                assertThrows(SQLFeatureNotSupportedException.class, () -> arrayValue.getArray(null));
                assertThrows(SQLFeatureNotSupportedException.class, () -> arrayValue.getArray(0, 1, null));

                Assert.expectThrows(SQLException.class, () -> arrayValue.getArray(-1, 1));
                Assert.expectThrows(SQLException.class, () -> arrayValue.getArray(0, -1));
                Assert.expectThrows(SQLException.class, () -> arrayValue.getArray(0, 3));
                Assert.expectThrows(SQLException.class, () -> arrayValue.getArray(1, 2));

                Object[] subArray = (Object[]) arrayValue.getArray(1, 1);
                Assert.assertEquals(subArray.length, 1);

                try (PreparedStatement pStmt = conn.prepareStatement("INSERT INTO " + tableName + " (v1) VALUES (?)")) {
                    pStmt.setArray(1, arrayValue);
                    pStmt.executeUpdate();
                    pStmt.setObject(1,  arrayValue);
                    pStmt.executeUpdate();
                } finally {
                    arrayValue.free();
                    arrayValue.free(); // just to check that operation idempotent
                    assertThrows(SQLException.class, () -> arrayValue.getArray(1, 1));
                    assertThrows(SQLException.class, arrayValue::getArray);
                }

                try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + tableName)) {
                    Assert.assertTrue(rs.next());
                    Array array1 = rs.getArray(1);
                    Object[] elements = (Object[]) array1.getArray();
                    Object[] storedTuple1 = (Object[]) elements[0];
                    Object[] storedTuple2 = (Object[]) elements[1];
                    Assert.assertEquals(storedTuple1, tuple1.getAttributes());
                    Assert.assertEquals(storedTuple2, tuple2.getAttributes());

                    Array array2 = (Array) rs.getObject(1);
                    Assert.assertEquals(array2.getArray(), elements);
                }
            }
        }
    }

    @Test(groups = {"integration"})
    public void testCreateArrayDifferentTypes() throws Exception {
        try (Connection conn = getJdbcConnection()) {

            BiConsumer<String, Object[]> verification = (type, arr) -> {
                Array array;
                try {
                    array = conn.createArrayOf(type, arr);
                    Object[] wrappedArray = (Object[]) array.getArray();
                    assertEquals(wrappedArray.length, arr.length);
                    assertEquals(wrappedArray, arr);
                } catch (SQLException e) {
                    fail("Failed to create array of type " + type + " with " + Arrays.toString(arr), e);
                    throw new RuntimeException(e);
                }
            };

            verification.accept("Int8", new Byte[] {1, 2, 3});
            verification.accept("Int16", new Short[] {Short.MIN_VALUE, -1, 0, 1, Short.MAX_VALUE});
            verification.accept("Int32", new Integer[] {Integer.MIN_VALUE, -1, 0, 1, Integer.MAX_VALUE});
            verification.accept("Int64", new Long[] {Long.MIN_VALUE, -1L, 0L, 1L, Long.MAX_VALUE});
            verification.accept("UInt8", new Byte[] {0, 1, Byte.MAX_VALUE});
            verification.accept("UInt16", new Short[] {0, 1, Short.MAX_VALUE});
            verification.accept("UInt32", new Long[] {0L, 1L, (long)Integer.MAX_VALUE});
            verification.accept("UInt64", new Long[] {0L, 1L, Long.MAX_VALUE});
            verification.accept("Float32", new Float[] {-1.0F, 0.0F, 1.0F});
            verification.accept("Float64", new Double[] {-1.0D, 0.0D, 1.0D});
            verification.accept("Date", new Date[] {
                    Date.valueOf(LocalDate.now()),
                    Date.valueOf(LocalDate.of(2022, 1, 1)),
                    Date.valueOf(LocalDate.of(2021, 12, 31))
            });
            verification.accept("DateTime", new Timestamp[] {
                    Timestamp.valueOf(LocalDateTime.now()),
                    Timestamp.valueOf(LocalDateTime.of(2022, 1, 1, 0, 0, 0)),
                    Timestamp.valueOf(LocalDateTime.of(2021, 12, 31, 23, 59, 59))
            });
            verification.accept("Decimal(10, 2)", new BigDecimal[] {
                    new BigDecimal("123.45"),
                    new BigDecimal("-12345.67"),
                    new BigDecimal("0.00")
            });
            verification.accept("String", new String[] {
                    "",
                    "Hello",
                    "  hello  "
            });
            verification.accept("FixedString(5)", new String[] {
                    "12345",
                    "abcde",
                    "  123"
            });
            verification.accept("IPv4", new Inet4Address[] {
                    (Inet4Address) Inet4Address.getByName("127.0.0.1"),
                    (Inet4Address) Inet4Address.getByName("192.168.0.1"),
            });
            verification.accept("IPv6", new Inet6Address[] {
                    (Inet6Address) Inet6Address.getByName("::1"),
                    (Inet6Address) Inet6Address.getByName("2001:db8::1"),
            });
        }
    }

    @Test(groups = {"integration"})
    public void testCreateArrayVariants() throws Exception {
        try (Connection conn = getJdbcConnection()) {

            // it is valid
            {
                Array array = conn.createArrayOf("Nullable(String)", (Object[]) null);
                assertNull(array.getArray());
                assertThrows(SQLException.class, () -> array.getArray(10, 10));
                assertThrows(SQLFeatureNotSupportedException.class, () -> array.getArray(10, 10, Collections.emptyMap()));

                try (PreparedStatement stmt = conn.prepareStatement("SELECT ?::Array(Nullable(String)) as value")) {
                    stmt.setArray(1, array);
                    try (ResultSet rs = stmt.executeQuery()) {
                        rs.next();
                        assertEquals(rs.getMetaData().getColumnTypeName(1), "Array(Nullable(String))");
                        assertEquals(rs.getArray(1).getArray(), new String[] {});
//                        assertEquals(rs.getArray(1).getArray().getClass(), String[].class); // TODO: fix
                    }
                }
            }

            // array of nullables
            {
                String[] strings = new String[] {"one", null, "five"};
                Array array = conn.createArrayOf("Nullable(String)", strings);
                assertNotNull(array.getArray());

                try (PreparedStatement stmt = conn.prepareStatement("SELECT ?::Array(Nullable(String)) as value")) {
                    stmt.setArray(1, array);
                    try (ResultSet rs = stmt.executeQuery()) {
                        rs.next();
                        assertEquals(rs.getMetaData().getColumnTypeName(1), "Array(Nullable(String))");
                    }
                }
            }

            // multi-level array
            {
                Object[][] table = new Object[][] {
                        {1, 2 ,3, 4, 5},
                        {10, 20, 30, 40, 50, },
                };
                Array array = conn.createArrayOf("Array(Array(Int32))", table);

            }


            // array of tuples
            {
                Object[][] tuples = new Object[][] {
                        {"tuple1", 10},
                        {"tuple2", 20},
                };
                Array array = conn.createArrayOf("Tuple(String, Int32)", tuples);
                assertNotNull(array.getArray());

                try (PreparedStatement stmt = conn.prepareStatement("SELECT ?::Array(Tuple(String, Int32)) as value")) {
                    stmt.setArray(1, array);
                    try (ResultSet rs = stmt.executeQuery()) {
                        rs.next();
                        assertEquals(rs.getMetaData().getColumnTypeName(1), "Array(Tuple(String, Int32))");
                    }
                }
            }

            {
                Array tuple1 = conn.createArrayOf("String", new String[] {"one", "two"});
                Array tuple2 = conn.createArrayOf("String", new String[] {"three", "four"});
                Array array = conn.createArrayOf("Tuple(String, String)", new  Object[] {tuple1, tuple2});

                try (PreparedStatement stmt = conn.prepareStatement("SELECT ?::Array(Tuple(String, String)) as value")) {
                    stmt.setArray(1, array);
                    try (ResultSet rs = stmt.executeQuery()) {
                        rs.next();
                        assertEquals(rs.getMetaData().getColumnTypeName(1), "Array(Tuple(String, String))");
                    }
                }
            }
        }
    }

    @Test(groups = {"integration"}, dataProvider = "multiDimensionalArrayElementTypeFlags")
    public void testCreateArrayOfMultiDimensionalElementType(String flag, String baseTypeName, JDBCType baseType)
            throws Exception {
        Properties props = new Properties();
        if (flag != null) {
            props.setProperty(DriverProperties.MULTI_DIMENSIONAL_ARRAY_ELEMENT_TYPE.getKey(), flag);
        }
        try (Connection conn = getJdbcConnection(props)) {
            Array array = conn.createArrayOf("Array(Array(Int32))", new Object[][] {{1, 2, 3}, {10, 20}});
            assertEquals(array.getBaseTypeName(), baseTypeName);
            assertEquals(array.getBaseType(), baseType.getVendorTypeNumber());
        }
    }

    @DataProvider
    public static Object[][] multiDimensionalArrayElementTypeFlags() {
        return new Object[][] {
                {null, "Array(Int32)", JDBCType.ARRAY},
                {"true", "Array(Int32)", JDBCType.ARRAY},
                {"false", "Int32", JDBCType.INTEGER},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "createArrayOfElementTypes")
    public void testCreateArrayOfResultSetMatchesReadArray(String typeName, Object[] elements, String literal)
            throws Exception {
        try (Connection conn = getJdbcConnection(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT " + literal + "::Array(" + typeName + ")")) {
            assertTrue(rs.next());
            ResultSet expected = rs.getArray(1).getResultSet();
            Array array = conn.createArrayOf(typeName, elements);
            ResultSet actual = array.getResultSet();

            ResultSetMetaData expectedMetaData = expected.getMetaData();
            ResultSetMetaData actualMetaData = actual.getMetaData();
            assertEquals(actualMetaData.getColumnTypeName(2), typeName);
            assertEquals(actualMetaData.getColumnTypeName(2), expectedMetaData.getColumnTypeName(2));
            assertEquals(actualMetaData.getColumnType(2), expectedMetaData.getColumnType(2));
            assertEquals(actualMetaData.getColumnClassName(2), expectedMetaData.getColumnClassName(2));
            assertEquals(array.getResultSet(0, elements.length).getMetaData().getColumnTypeName(2), typeName);

            for (int i = 0; i < elements.length; i++) {
                assertTrue(expected.next());
                assertTrue(actual.next());
                assertEquals(actual.getInt(1), expected.getInt(1));
                assertEquals(actual.getObject(2), expected.getObject(2));
            }
            assertFalse(expected.next());
            assertFalse(actual.next());
            assertEquals(expectThrows(SQLException.class, () -> actual.getObject(2)).getMessage(), "No current row");
        }
    }

    @DataProvider
    public static Object[][] createArrayOfElementTypes() {
        return new Object[][] {
                {"Int32", new Integer[] {1, -2}, "[1, -2]"},
                {"Int32", new Integer[] {}, "[]"},
                {"Nullable(String)", new String[] {"a", null}, "['a', NULL]"},
                {"LowCardinality(String)", new String[] {"a", "b"}, "['a', 'b']"},
                {"Date", new Date[] {Date.valueOf("2024-01-02")}, "['2024-01-02']"},
                {"Tuple(String, Int8)", new Object[] {new Object[] {"a", (byte) 1}, new Object[] {"b", (byte) 2}},
                        "[('a', 1), ('b', 2)]"},
                {"Map(String, Int32)", new Object[] {Collections.singletonMap("k", 1)}, "[map('k', 1)]"},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "createArrayOfGeoElementTypes")
    public void testCreateArrayOfGeoElementType(String typeName, Object[] elements, String partTypeName)
            throws Exception {
        try (Connection conn = getJdbcConnection()) {
            Array array = conn.createArrayOf(typeName, elements);
            assertEquals(array.getBaseTypeName(), typeName);
            assertEquals(array.getResultSet(0, elements.length).getMetaData().getColumnTypeName(2), typeName);

            ResultSet rs = array.getResultSet();
            assertEquals(rs.getMetaData().getColumnTypeName(2), typeName);
            for (int i = 0; i < elements.length; i++) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), i + 1);
                Array element = rs.getArray(2);
                assertEquals(element.getBaseTypeName(), typeName);
                assertEquals(element.getResultSet().getMetaData().getColumnTypeName(2), partTypeName);
            }
            assertFalse(rs.next());
        }
    }

    @DataProvider
    public static Object[][] createArrayOfGeoElementTypes() {
        return new Object[][] {
                {"Point", new Object[] {new double[] {1.5, 2.5}, new double[] {3.5, 4.5}}, "Float64"},
                {"Ring", new Object[] {new double[][] {{1.5, 2.5}, {3.5, 4.5}}}, "Point"},
                {"LineString", new Object[] {new double[][] {{1.5, 2.5}, {3.5, 4.5}}}, "Point"},
                {"Polygon", new Object[] {new double[][][] {{{1.5, 2.5}, {3.5, 4.5}}}}, "Ring"},
                {"MultiLineString", new Object[] {new double[][][] {{{1.5, 2.5}, {3.5, 4.5}}}}, "LineString"},
                {"MultiPolygon", new Object[] {new double[][][][] {{{{1.5, 2.5}, {3.5, 4.5}}}}}, "Polygon"},
        };
    }

    @Test(groups = { "integration" })
    public void testCreateStruct() throws SQLException {
        try (Connection conn = this.getJdbcConnection()) {
            final String tableName = "test_struct_tuple";
            final String tupleType = "Tuple(Int8, String, DateTime64)";
            try (Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("CREATE TABLE " + tableName +" (v1 " + tupleType + ") ORDER BY ()");
                waitForTableOnAllReplicas(tableName);

                final java.sql.Timestamp timePart = Timestamp.valueOf(LocalDateTime.now(ZoneId.of("America/Los_Angeles")));
                timePart.setNanos(333000000);

                Struct tupleValue = conn.createStruct(tupleType, new Object[] {120, "test tuple value", timePart});
                assertEquals(tupleValue.getSQLTypeName(), tupleType);
                assertThrows(SQLFeatureNotSupportedException.class, () -> tupleValue.getAttributes(null));
                assertNotNull(((com.clickhouse.jdbc.types.Struct) tupleValue).getColumn());


                try (PreparedStatement pStmt = conn.prepareStatement("INSERT INTO " + tableName + " VALUES (?)")) {
                    pStmt.setObject(1, tupleValue);
                    pStmt.executeUpdate();
                }


                try (ResultSet rs = stmt.executeQuery("SELECT * FROM " + tableName)) {
                    Assert.assertTrue(rs.next());
                    Object[] tuple = (Object[]) rs.getObject(1);
                    Assert.assertEquals(tuple[0], (byte)120);
                    Assert.assertEquals(tuple[1], "test tuple value");
                    Assert.assertEquals(DataTypeUtils.DATETIME_WITH_NANOS_FORMATTER.format((TemporalAccessor) tuple[2]),
                            timePart.toString());
                }
            }
        }
    }

    @Test(groups = { "integration" })
    public void setSchemaTest() throws SQLException {
        Connection localConnection = this.getJdbcConnection();
        localConnection.setSchema("schema-name");
        Assert.assertEquals(localConnection.getSchema(), "schema-name");
    }

    @Test(groups = { "integration" })
    public void abortTest() throws SQLException {
        try (Connection conn = this.getJdbcConnection()) {
            conn.abort(Executors.newSingleThreadExecutor());
            assertTrue(conn.isClosed());
        }
    }

    @Test(groups = {"integration"})
    public void testNetworkTimeoutCausesConnectionClosure() throws Exception {
        try (Connection conn = this.getJdbcConnection()) {
            Assert.assertThrows(SQLException.class, () -> conn.setNetworkTimeout(null, 1000));
            Assert.assertThrows(SQLException.class, () -> conn.setNetworkTimeout(Executors.newSingleThreadExecutor(), -1));

            int timeout = (int) TimeUnit.SECONDS.toMillis(1);
            ExecutorService executorService = Executors.newSingleThreadExecutor();
            conn.setNetworkTimeout(executorService, timeout); // timeout in ms
            Assert.assertEquals(conn.getNetworkTimeout(), timeout);
            Statement stmt = conn.createStatement();
            try (ResultSet rs = stmt.executeQuery("SELECT sleepEachRow(1) FROM system.numbers LIMIT 2")) {
                fail("Exception expected");
            } catch (Exception e) {
                executorService.shutdown();
                executorService.awaitTermination(5, TimeUnit.SECONDS);
                Assert.assertTrue(conn.isClosed());
                Assert.assertFalse(conn.isValid(5)); // timeout in seconds
                conn.close();

            }

            try {
                stmt.executeQuery("SELECT 1");
            } catch (SQLException e) {
                Assert.assertTrue(e.getMessage().contains("closed"));
            }
        }
    }

    @DataProvider(name = "midStreamCompressionModes")
    public static Object[][] midStreamCompressionModes() {
        return new Object[][] {
                { "false" },
                { "true" },
        };
    }

    @Test(groups = {"integration"}, dataProvider = "midStreamCompressionModes")
    public void testMidStreamTimeoutClosesConnection(String compress) throws Exception {
        Properties props = new Properties();
        props.setProperty(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), compress);
        props.setProperty(ClientConfigProperties.RETRY_ON_FAILURE.getKey(), "0");
        props.setProperty(ClientConfigProperties.BINARY_STRING_SUPPORT.getKey(), "true");
        props.setProperty(ClientConfigProperties.serverSetting("max_block_size"), "1");
        props.setProperty(ClientConfigProperties.serverSetting("max_threads"), "1");
        props.setProperty(ClientConfigProperties.serverSetting("http_response_buffer_size"), "1");
        props.setProperty(ClientConfigProperties.serverSetting("wait_end_of_query"), "0");
        props.setProperty(ClientConfigProperties.serverSetting("short_circuit_function_evaluation"), "force_enable");
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try (Connection conn = getJdbcConnection(props)) {
            conn.setNetworkTimeout(executorService, 400);
            String sql = "SELECT number, randomString(2097152) AS pad, if(number = 0, 0, sleepEachRow(1)) AS s "
                    + "FROM system.numbers LIMIT 2";
            SQLException error = expectThrows(SQLException.class, () -> {
                try (Statement stmt = conn.createStatement();
                     ResultSet rs = stmt.executeQuery(sql)) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(rs.getLong(1), 0L);
                    while (rs.next()) {
                        // drain until second block stalls past network timeout
                    }
                }
            });
            assertTrue(ExceptionUtils.getRootCause(error) instanceof SocketTimeoutException,
                    "Expected SocketTimeoutException root cause, got: " + error);
            executorService.shutdown();
            Assert.assertTrue(executorService.awaitTermination(5, TimeUnit.SECONDS));
            Assert.assertTrue(conn.isClosed());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test(groups = {"integration"})
    public void testHandlingTimeoutWithoutTimeoutIsSet() throws Exception {
        int timeout = (int) TimeUnit.SECONDS.toMillis(1);
        Properties connConfig = new Properties();
        connConfig.setProperty(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey(), String.valueOf(timeout)); // in ms
        try (Connection conn = getJdbcConnection(connConfig)) {
            Statement stmt = conn.createStatement();
            try (ResultSet rs = stmt.executeQuery("SELECT sleepEachRow(1) FROM system.numbers LIMIT 2")) {
                fail("Exception expected");
            } catch (Exception e) {
                Assert.assertFalse(conn.isClosed());
                Assert.assertTrue(conn.isValid(5)); // in seconds
            }
        }

        try (Connection conn = getJdbcConnection(connConfig)) {
            ExecutorService executorService = Executors.newSingleThreadExecutor();
            conn.setNetworkTimeout(executorService, timeout); // ms
            try (Statement stmt1 = conn.createStatement(); Statement stmt2 = conn.createStatement()) {
                ScheduledExecutorService stmtExecutor = Executors.newScheduledThreadPool(2);
                long t1 = System.currentTimeMillis();
                stmtExecutor.schedule(() -> stmt1.executeQuery("SELECT sleepEachRow(1) FROM system.numbers LIMIT 2"), 100, TimeUnit.MILLISECONDS);
                long t2 = System.currentTimeMillis() - t1;
                stmtExecutor.schedule(() -> stmt2.executeQuery("SELECT sleepEachRow(1) FROM system.numbers LIMIT 1"), 100 - t2, TimeUnit.MILLISECONDS);

                stmtExecutor.shutdown();
                stmtExecutor.awaitTermination(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test(timeOut = 15000)
    public void testRestoringNetworkTimeoutPreservesConfiguredSocketTimeout() throws Exception {
        WireMockServer server = new WireMockServer(WireMockConfiguration.options()
                .bindAddress("127.0.0.1").dynamicPort());
        server.start();
        try {
            stubDelayedSelectOne(server, 800);

            try (ConnectionImpl connection = new ConnectionImpl(
                    "jdbc:clickhouse://127.0.0.1:" + server.port() + "/default",
                    connectionProperties("200"));
                 Statement statement = connection.createStatement()) {
                Executor executor = Runnable::run;
                int originalTimeout = connection.getNetworkTimeout();
                assertEquals(originalTimeout, 200);
                assertNull(connection.getDefaultQuerySettings()
                        .getOption(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey()));
                assertSocketTimeout(statement);

                connection.setNetworkTimeout(executor, 0);
                assertEquals(connection.getNetworkTimeout(), 0);
                assertSelectOne(statement);

                connection.setNetworkTimeout(executor, 5000);
                assertEquals(connection.getNetworkTimeout(), 5000);
                connection.setNetworkTimeout(executor, originalTimeout);
                assertEquals(connection.getNetworkTimeout(), originalTimeout);
                assertNull(connection.getDefaultQuerySettings()
                        .getOption(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey()));
                assertSocketTimeout(statement);
            }
        } finally {
            server.stop();
        }
    }

    @DataProvider
    public static Object[][] configuredSocketTimeouts() {
        return new Object[][] {
                {"100", 100, true},
                {"0", 0, false},
                {null, 0, false},
        };
    }

    @Test(dataProvider = "configuredSocketTimeouts", timeOut = 10000)
    public void testGetNetworkTimeoutReportsEffectiveSocketTimeout(String socketTimeout, int expected,
                                                                   boolean expectTimeout) throws Exception {
        WireMockServer server = new WireMockServer(WireMockConfiguration.options()
                .bindAddress("127.0.0.1").dynamicPort());
        server.start();
        try {
            stubDelayedSelectOne(server, 500);
            try (ConnectionImpl connection = new ConnectionImpl(
                    "jdbc:clickhouse://127.0.0.1:" + server.port() + "/default",
                    connectionProperties(socketTimeout));
                 Statement statement = connection.createStatement()) {
                assertEquals(connection.getNetworkTimeout(), expected);
                assertNull(connection.getDefaultQuerySettings()
                        .getOption(ClientConfigProperties.SOCKET_OPERATION_TIMEOUT.getKey()));

                if (expectTimeout) {
                    assertSocketTimeout(statement);
                } else {
                    assertSelectOne(statement);
                }
            }
        } finally {
            server.stop();
        }
    }

    @DataProvider
    public static Object[][] invalidTypeNames() {
        return new Object[][] {
                {"NoSuchType"},
                {"Nullable(Strng)"},
                {"Array(NoSuchType)"},
                {"Tuple(NoSuchType, UInt8)"},
                {"Array(Int32"},
                {"Tuple(Int8, String"},
                {"Decimal(abc, 2)"},
                {"Tuple(Decimal(abc, 2), UInt8)"},
                {""},
        };
    }

    @Test(dataProvider = "invalidTypeNames", timeOut = 10000)
    public void testCreateArrayOfAndStructRejectInvalidTypeName(String typeName) throws Exception {
        WireMockServer server = new WireMockServer(WireMockConfiguration.options()
                .bindAddress("127.0.0.1").dynamicPort());
        server.start();
        try (ConnectionImpl connection = new ConnectionImpl(
                "jdbc:clickhouse://127.0.0.1:" + server.port() + "/default", connectionProperties(null))) {
            assertInvalidTypeName(expectThrows(SQLException.class,
                    () -> connection.createArrayOf(typeName, new Object[] {1})), typeName);
            assertInvalidTypeName(expectThrows(SQLException.class,
                    () -> connection.createStruct(typeName, new Object[] {1})), typeName);
        } finally {
            server.stop();
        }
    }

    private static void assertInvalidTypeName(SQLException error, String typeName) {
        assertEquals(error.getClass(), SQLException.class);
        assertEquals(error.getSQLState(), ExceptionUtils.SQL_STATE_CLIENT_ERROR);
        assertTrue(error.getMessage().contains("'" + typeName + "'"), error.getMessage());
        assertTrue(error.getCause() instanceof IllegalArgumentException, String.valueOf(error.getCause()));
    }

    private static void stubDelayedSelectOne(WireMockServer server, int delayMillis) {
        // RowBinaryWithNamesAndTypes: one UInt8 column named "1", containing one row with value 1.
        server.stubFor(WireMock.post(WireMock.anyUrl())
                .withRequestBody(WireMock.equalTo("SELECT 1"))
                .willReturn(WireMock.aResponse().withFixedDelay(delayMillis)
                        .withHeader("X-ClickHouse-Format", "RowBinaryWithNamesAndTypes")
                        .withHeader("X-ClickHouse-Summary", "{\"read_rows\":\"1\",\"read_bytes\":\"1\"}")
                        .withBody(new byte[] {1, 1, '1', 5, 'U', 'I', 'n', 't', '8', 1})));
    }

    private static void assertSocketTimeout(Statement statement) {
        SQLException error = expectThrows(SQLException.class, () -> {
            try (ResultSet result = statement.executeQuery("SELECT 1")) {
                result.next();
            }
        });
        assertTrue(ExceptionUtils.getRootCause(error) instanceof SocketTimeoutException,
                "Expected a socket timeout, got: " + error);
    }

    private static void assertSelectOne(Statement statement) throws SQLException {
        try (ResultSet result = statement.executeQuery("SELECT 1")) {
            assertTrue(result.next());
            assertEquals(result.getInt(1), 1);
        }
    }

    private static Properties connectionProperties(String socketTimeout) {
        Properties properties = new Properties();
        if (socketTimeout != null) {
            properties.setProperty("socket_timeout", socketTimeout);
        }
        properties.setProperty("server_time_zone", "UTC");
        properties.setProperty("user", "default");
        properties.setProperty("password", "local-test");
        properties.setProperty("retry", "0");
        properties.setProperty("compress", "false");
        return properties;
    }

    @Test(groups = { "integration" })
    public void testMaxResultRowsProperty() throws Exception {
        Properties properties = new Properties();
        properties.setProperty(Driver.chSettingKey(ServerSettings.MAX_RESULT_ROWS), "5");
        try (Connection conn = getJdbcConnection(properties)) {
            try (Statement stmt = conn.createStatement()) {
                ResultSet rs = stmt.executeQuery("SELECT toInt32(number) FROM system.numbers LIMIT 20");
                fail("Exception expected");
            } catch (SQLException e) {
                Assert.assertTrue(e.getCause() instanceof ServerException);
                Assert.assertEquals(((ServerException)e.getCause()).getCode(), 396);
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSecureConnection() throws Exception {
        if (isCloud()) {
            return; // this test uses self-signed cert
        }
        ClickHouseNode secureServer = getSecureServer(ClickHouseProtocol.HTTP);

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.USER.getKey(), "default");
        properties.put(ClientConfigProperties.PASSWORD.getKey(), ClickHouseServerForTest.getPassword());
        properties.put(ClientConfigProperties.CA_CERTIFICATE.getKey(), "containers/clickhouse-server/certs/localhost.crt");

        try (Connection conn = new ConnectionImpl("jdbc:clickhouse:" + secureServer.getBaseUri(), properties);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT number FROM system.numbers LIMIT 10")) {

            int count = 0;
            while (rs.next()) { count ++ ; }
            Assert.assertEquals(count, 10);
        }

        properties.put(DriverProperties.SECURE_CONNECTION.getKey(), "true");
        String jdbcUrl = "jdbc:clickhouse://"+secureServer.getHost() + ":" + secureServer.getPort() + "/";

        try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT number FROM system.numbers LIMIT 10")) {

            int count = 0;
            while (rs.next()) { count ++ ; }
            Assert.assertEquals(count, 10);
        }
    }

    @Test(groups = { "integration" })
    public void testSSLModeTrust() throws Exception {
        if (isCloud()) {
            throw new SkipException("Test uses a self-signed certificate, not applicable to cloud");
        }
        ClickHouseNode secureServer = getSecureServer(ClickHouseProtocol.HTTP);
        String jdbcUrl = "jdbc:clickhouse:" + secureServer.getBaseUri();

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.USER.getKey(), "default");
        properties.put(ClientConfigProperties.PASSWORD.getKey(), ClickHouseServerForTest.getPassword());

        // Default mode (strict) without any trust material - the self-signed certificate must be rejected
        Assert.expectThrows(Exception.class, () -> {
            try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
                 Statement stmt = conn.createStatement()) {
                stmt.executeQuery("SELECT 1");
            }
        });

        // 'none' is a JDBC alias for the 'trust' mode
        for (String mode : new String[] { "none", "trust", "Trust" }) {
            Properties trustProperties = new Properties();
            trustProperties.putAll(properties);
            trustProperties.put(ClientConfigProperties.SSL_MODE.getKey(), mode);

            try (Connection conn = new ConnectionImpl(jdbcUrl, trustProperties);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT number FROM system.numbers LIMIT 10")) {

                int count = 0;
                while (rs.next()) { count++; }
                Assert.assertEquals(count, 10, "Failed for ssl_mode '" + mode + "'");
            }
        }
    }

    @Test(groups = { "integration" })
    public void testSSLModeVerifyCa() throws Exception {
        if (isCloud()) {
            throw new SkipException("Test uses a self-signed certificate, not applicable to cloud");
        }
        ClickHouseNode secureServer = getSecureServer(ClickHouseProtocol.HTTP);
        // server certificate has CN=localhost, so connecting via 127.0.0.1 fails hostname verification
        String jdbcUrl = "jdbc:clickhouse://127.0.0.1:" + secureServer.getPort() + "/";

        Properties properties = new Properties();
        properties.put(ClientConfigProperties.USER.getKey(), "default");
        properties.put(ClientConfigProperties.PASSWORD.getKey(), ClickHouseServerForTest.getPassword());
        properties.put(DriverProperties.SECURE_CONNECTION.getKey(), "true");
        properties.put(ClientConfigProperties.CA_CERTIFICATE.getKey(), "containers/clickhouse-server/certs/localhost.crt");

        // Default mode (strict): certificate chain is trusted, but the hostname does not match
        Assert.expectThrows(Exception.class, () -> {
            try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
                 Statement stmt = conn.createStatement()) {
                stmt.executeQuery("SELECT 1");
            }
        });

        // verify_ca: certificate chain is validated, hostname mismatch is ignored
        properties.put(ClientConfigProperties.SSL_MODE.getKey(), "verify_ca");
        try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT number FROM system.numbers LIMIT 10")) {

            int count = 0;
            while (rs.next()) { count++; }
            Assert.assertEquals(count, 10);
        }
    }

    @Test(groups = { "integration" })
    public void testSelectingDatabase() throws Exception {
        if (isCloud()) {
            return; // no need to test in cloud
        }
        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        Properties properties = new Properties();
        properties.put(ClientConfigProperties.USER.getKey(), "default");
        properties.put(ClientConfigProperties.PASSWORD.getKey(), ClickHouseServerForTest.getPassword());

        String jdbcUrl = "jdbc:clickhouse://" + server.getHost() + ":" + server.getPort();
        try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT database()")) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(rs.getString(1), "default");
        }

        properties.put(ClientConfigProperties.DATABASE.getKey(), "system");
        jdbcUrl = "jdbc:clickhouse://"+server.getHost() + ":" + server.getPort() + "/default";

        try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT database()")) {

            Assert.assertTrue(rs.next());
            Assert.assertEquals(rs.getString(1), "default");
        }

        properties.put(ClientConfigProperties.DATABASE.getKey(), "default1");
        jdbcUrl = "jdbc:clickhouse://"+server.getHost() + ":" + server.getPort() + "/system";

        try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT database()")) {

            Assert.assertTrue(rs.next());
            Assert.assertEquals(rs.getString(1), "system");
        }
    }

    @Test(groups = { "integration" })
    public void testConnectionWithSingleSegmentUrl() throws Exception {
        if (isCloud()) {
            return; // no need to test in cloud
        }
        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        
        // Create database db1
        Connection connCreate = this.getJdbcConnection();
        connCreate.createStatement().executeUpdate("CREATE DATABASE IF NOT EXISTS `db1`" + onCluster());
        
        try {
            Properties properties = new Properties();
            properties.put(ClientConfigProperties.USER.getKey(), "default");
            properties.put(ClientConfigProperties.PASSWORD.getKey(), ClickHouseServerForTest.getPassword());

            // Test URL with single segment "/db1" - should be parsed as database name
            String jdbcUrl = "jdbc:clickhouse://" + server.getHost() + ":" + server.getPort() + "/db1";
            try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT database()")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getString(1), "db1");
            }

            // Verify that queries work correctly
            try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt(1), 1);
            }
        } finally {
            // Clean up: drop database db1
            connCreate.createStatement().executeUpdate("DROP DATABASE IF EXISTS `db1`" + onCluster());
            connCreate.close();
        }
    }

    @Test(groups = { "integration" })
    public void testUnwrapping() throws Exception {
        Connection conn = getJdbcConnection();
        Assert.assertTrue(conn.isWrapperFor(Connection.class));
        Assert.assertTrue(conn.isWrapperFor(JdbcV2Wrapper.class));
        Assert.assertTrue(conn.isWrapperFor(ConnectionImpl.class));
        Assert.assertEquals(conn.unwrap(Connection.class), conn);
        Assert.assertEquals(conn.unwrap(JdbcV2Wrapper.class), conn);
        Assert.assertEquals(conn.unwrap(ConnectionImpl.class), conn);
        assertThrows(SQLException.class, () -> conn.unwrap(ResultSet.class));
    }

    @Test(groups = { "integration" })
    public void testRawJSONQueryThroughUnderlyingClient() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        Properties config = new Properties();
        config.setProperty(ClientConfigProperties.INPUT_OUTPUT_FORMAT.getKey(), "");
        try (Connection conn = getJdbcConnection(config);
             QueryResponse response = conn.unwrap(ConnectionImpl.class).getClient()
                     .query("SELECT 1 AS x FORMAT JSON")
                     .get()) {
            assertEquals(response.getFormat(), ClickHouseFormat.JSON);

            JsonNode output = mapper.readTree(response.getInputStream());
            JsonNode meta = output.required("meta");
            JsonNode data = output.required("data");
            assertEquals(meta.get(0).required("name").asText(), "x");
            assertEquals(data.get(0).required("x").asInt(), 1);
            assertEquals(output.required("rows").asInt(), 1);
        }
    }

    @Test(groups = { "integration" })
    public void testBearerTokenAuth() throws Exception {
        if (isCloud() || isCluster()) {
            throw new SkipException("Mock-server test is not applicable to cloud or cluster runs");
        }

        WireMockServer mockServer = new WireMockServer( WireMockConfiguration
                .options().port(9090).notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            String jwtToken1 = Arrays.stream(
                            new String[]{"header", "payload", "signature"})
                    .map(s -> Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)))
                    .reduce((s1, s2) -> s1 + "." + s2).get();

            // From wireshark dump as C Array
            char select_server_info[] = { /* Packet 11901 */
                    0x03, 0x04, 0x75, 0x73, 0x65, 0x72, 0x08, 0x74,
                    0x69, 0x6d, 0x65, 0x7a, 0x6f, 0x6e, 0x65, 0x07,
                    0x76, 0x65, 0x72, 0x73, 0x69, 0x6f, 0x6e, 0x06,
                    0x53, 0x74, 0x72, 0x69, 0x6e, 0x67, 0x06, 0x53,
                    0x74, 0x72, 0x69, 0x6e, 0x67, 0x06, 0x53, 0x74,
                    0x72, 0x69, 0x6e, 0x67, 0x07, 0x64, 0x65, 0x66,
                    0x61, 0x75, 0x6c, 0x74, 0x03, 0x55, 0x54, 0x43,
                    0x0b, 0x32, 0x34, 0x2e, 0x33, 0x2e, 0x31, 0x2e,
                    0x32, 0x36, 0x37, 0x32 };

            char select1_res[] = { /* Packet 11909 */
                    0x01, 0x01, 0x31, 0x05, 0x55, 0x49, 0x6e, 0x74,
                    0x38, 0x01 };

            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withHeader("Authorization", WireMock.equalTo("Bearer " + jwtToken1))
                    .withRequestBody(WireMock.matching(".*SELECT 1.*"))
                    .willReturn(
                            WireMock.ok(new String(select1_res))
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .withHeader("Authorization", WireMock.equalTo("Bearer " + jwtToken1))
                    .withRequestBody(WireMock.equalTo("SELECT currentUser() AS user, timezone() AS timezone, version() AS version LIMIT 1"))
                    .willReturn(
                            WireMock.ok(new String(select_server_info))
                                    .withHeader("X-ClickHouse-Summary",
                                            "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            Properties properties = new Properties();
            properties.put(ClientConfigProperties.BEARERTOKEN_AUTH.getKey(), jwtToken1);
            properties.put("compress", "false");
            String jdbcUrl = "jdbc:clickhouse://" + "localhost" + ":" + mockServer.port();
            try (Connection conn = new ConnectionImpl(jdbcUrl, properties);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1")) {
                 Assert.assertTrue(rs.next());
                 Assert.assertEquals(rs.getInt(1), 1);
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = { "integration" })
    public void testDisableExtraCallToServer() throws Exception {
        Properties properties = new Properties();
        properties.put(ClientConfigProperties.SERVER_TIMEZONE.getKey(), "GMT");
        properties.put(ClientConfigProperties.SERVER_VERSION.getKey(), "1.0.0");
        try (Connection conn = getJdbcConnection(properties);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT 1")) {
             Assert.assertTrue(rs.next());
             ConnectionImpl connImpl = (ConnectionImpl) conn;

             Assert.assertEquals(connImpl.getClient().getServerVersion(), "1.0.0");
             Assert.assertEquals(connImpl.getClient().getServerTimeZone(), "GMT");
        }

    }

    @Test(groups = { "integration" }, dataProvider = "validDatabaseNames")
    public void testConnectionWithValidDatabaseName(String dbName) throws Exception {
        if (isCloud()) {
            return;
        }
        Connection connCreate = this.getJdbcConnection();
        try {
            connCreate.createStatement().executeUpdate("DROP DATABASE IF EXISTS `" + dbName + "`" + onCluster());
            connCreate.createStatement().executeUpdate("CREATE DATABASE `" + dbName + "`" + onCluster());
            Properties properties = new Properties();
            properties.put(ClientConfigProperties.DATABASE.getKey(), dbName);
            try (Connection connCheck = this.getJdbcConnection(properties)) {
                ResultSet rs = connCheck.createStatement().executeQuery("SELECT 1");
                rs.next();
                Assert.assertEquals(rs.getInt(1), Integer.valueOf(1));
                Assert.assertEquals(dbName, rs.getMetaData().getSchemaName(1));
            }
        } finally {
            connCreate.createStatement().executeUpdate("DROP DATABASE IF EXISTS `" + dbName + "`" + onCluster());
            connCreate.close();
        }
    }

    @Test(groups = { "integration" })
    public void closedConnectionIsInvalid() throws Exception {
        if (isCloud()) {
            return;
        }
        Connection connection = this.getJdbcConnection();
        Assert.assertTrue(connection.isValid(3));
        connection.close();
        Assert.assertFalse(connection.isValid(3));
    }

    @Test(groups = { "integration" })
    public void connectionWithWrongCredentialsIsInvalid() throws Exception {
        if (isCloud()) {
            return;
        }
        Connection connection = this.getJdbcConnection();
        Assert.assertTrue(connection.isValid(3));
        Properties properties = new Properties();
        properties.put("password", "invalid");
        connection = this.getJdbcConnection(properties);
        Assert.assertFalse(connection.isValid(3));
    }

    @DataProvider(name = "validDatabaseNames")
    private static Object[][] createValidDatabaseNames() {
        return new Object[][] {
            { "foo" },
            { "with-dashes" },
            { "☺" },
            { "foo/bar" },
            { "foobar 20" },
            { " leading_and_trailing_spaces   " },
            { "multi\nline\r\ndos" },
        };
    }

    @Test(groups = {"integration"})
    public void testClientInfoProperties() throws Exception {
        try (Connection conn = this.getJdbcConnection()) {

            Properties properties = conn.getClientInfo();
            assertEquals(properties.get(ClientInfoProperties.APPLICATION_NAME.getKey()), "");

            properties.put(ClientInfoProperties.APPLICATION_NAME.getKey(), "test");
            conn.setClientInfo(properties);

            assertEquals(properties.get(ClientInfoProperties.APPLICATION_NAME.getKey()),  "test");

            conn.setClientInfo(new Properties());
            assertNull(conn.getClientInfo(ClientInfoProperties.APPLICATION_NAME.getKey()));

            conn.setClientInfo(ClientInfoProperties.APPLICATION_NAME.getKey(), "test 2");
            assertEquals(conn.getClientInfo(ClientInfoProperties.APPLICATION_NAME.getKey()),  "test 2");

            assertNull(conn.getClientInfo("unknown"));
        }
    }

    @Test(groups = {"integration"})
    public void testUseUserTimeZone() throws Exception {
        Properties props = new Properties();
        props.put(ClientConfigProperties.USE_TIMEZONE.getKey(), "America/New_York");
        try (Connection conn = getJdbcConnection(props)) {
            //
        }

    }

    @DataProvider(name = "invalidTimeZoneProperties")
    public static Object[][] invalidTimeZoneProperties() {
        return new Object[][]{
                {ClientConfigProperties.USE_TIMEZONE.getKey()},
                {ClientConfigProperties.SERVER_TIMEZONE.getKey()},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "invalidTimeZoneProperties")
    public void testInvalidTimeZoneIdRejected(String property) {
        Properties props = new Properties();
        props.put(ClientConfigProperties.USE_TIMEZONE.getKey(), "America/New_York");
        props.put(property, "America/New_Yrok");
        SQLException e = expectThrows(SQLException.class, () -> getJdbcConnection(props));
        assertTrue(e.getCause() instanceof IllegalArgumentException, String.valueOf(e.getCause()));
        assertTrue(e.getCause().getMessage().contains("America/New_Yrok"), e.getCause().getMessage());
    }

    @Test(groups = {"integration"})
    public void testEndpointUrlPathIsPreserved() throws Exception {
        if (isCloud()) {
            return; // mocked server
        }

        WireMockServer mockServer = new WireMockServer(WireMockConfiguration
                .options().port(9090).notifier(new ConsoleNotifier(false)));
        mockServer.start();

        try {
            // From wireshark dump as C Array - response for SELECT currentUser() AS user, timezone() AS timezone, version() AS version LIMIT 1
            char[] selectServerInfo = {
                    0x03, 0x04, 0x75, 0x73, 0x65, 0x72, 0x08, 0x74,
                    0x69, 0x6d, 0x65, 0x7a, 0x6f, 0x6e, 0x65, 0x07,
                    0x76, 0x65, 0x72, 0x73, 0x69, 0x6f, 0x6e, 0x06,
                    0x53, 0x74, 0x72, 0x69, 0x6e, 0x67, 0x06, 0x53,
                    0x74, 0x72, 0x69, 0x6e, 0x67, 0x06, 0x53, 0x74,
                    0x72, 0x69, 0x6e, 0x67, 0x07, 0x64, 0x65, 0x66,
                    0x61, 0x75, 0x6c, 0x74, 0x03, 0x55, 0x54, 0x43,
                    0x0b, 0x32, 0x34, 0x2e, 0x33, 0x2e, 0x31, 0x2e,
                    0x32, 0x36, 0x37, 0x32};

            char[] select1Res = {
                    0x01, 0x01, 0x31, 0x05, 0x55, 0x49, 0x6e, 0x74,
                    0x38, 0x01};

            // URL format: jdbc:clickhouse://host:port/http_path/database
            // For /sales/db: http_path=/sales, database=db
            // For /billing/db: http_path=/billing, database=db

            // Setup stubs for sales virtual instance (path: /sales)
            mockServer.addStubMapping(WireMock.post(WireMock.urlPathEqualTo("/sales"))
                    .withRequestBody(WireMock.matching(".*SELECT 1.*"))
                    .willReturn(WireMock.ok(new String(select1Res))
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"100\", \"read_rows\": \"10\"}")).build());

            mockServer.addStubMapping(WireMock.post(WireMock.urlPathEqualTo("/sales"))
                    .withRequestBody(WireMock.equalTo("SELECT currentUser() AS user, timezone() AS timezone, version() AS version LIMIT 1"))
                    .willReturn(WireMock.ok(new String(selectServerInfo))
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            // Setup stubs for billing virtual instance (path: /billing)
            mockServer.addStubMapping(WireMock.post(WireMock.urlPathEqualTo("/billing"))
                    .withRequestBody(WireMock.matching(".*SELECT 2.*"))
                    .willReturn(WireMock.ok(new String(select1Res))
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"200\", \"read_rows\": \"20\"}")).build());

            mockServer.addStubMapping(WireMock.post(WireMock.urlPathEqualTo("/billing"))
                    .withRequestBody(WireMock.equalTo("SELECT currentUser() AS user, timezone() AS timezone, version() AS version LIMIT 1"))
                    .willReturn(WireMock.ok(new String(selectServerInfo))
                            .withHeader("X-ClickHouse-Summary",
                                    "{ \"read_bytes\": \"10\", \"read_rows\": \"1\"}")).build());

            Properties properties = new Properties();
            properties.put("compress", "false");

            // Test sales virtual instance: /sales/db means http_path=/sales, database=db
            String salesJdbcUrl = "jdbc:clickhouse://localhost:" + mockServer.port() + "/sales/db";
            try (Connection conn = new ConnectionImpl(salesJdbcUrl, properties);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1")) {
                Assert.assertTrue(rs.next());
                Assert.assertEquals(rs.getInt(1), 1);
            }

            // Test billing virtual instance: /billing/db means http_path=/billing, database=db
            String billingJdbcUrl = "jdbc:clickhouse://localhost:" + mockServer.port() + "/billing/db";
            try (Connection conn = new ConnectionImpl(billingJdbcUrl, properties);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 2")) {
                Assert.assertTrue(rs.next());
            }

            // Verify requests were made to the correct HTTP paths (/sales and /billing, not /sales/db)
            mockServer.verify(WireMock.postRequestedFor(WireMock.urlPathEqualTo("/sales")));
            mockServer.verify(WireMock.postRequestedFor(WireMock.urlPathEqualTo("/billing")));

        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"})
    public void testCustomParameters() throws Exception {
        if (isCloud()) {
            return; // no custom settings on cloud instance
        }
        Properties properties = new Properties();
        properties.put(DriverProperties.serverSetting("custom_option"), "opt1");

        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement(); ResultSet rs = stmt.executeQuery("SELECT getSetting('custom_option')")){

                assertTrue(rs.next());
                assertEquals(rs.getString(1), "opt1");
            }
        }
    }

    @Test(groups = {"integration"})
    public void testOldCustomSettingsParameter() throws Exception {
        if (isCloud()) {
            return; // no custom settings on cloud instance
        }

        String sql = "SELECT " +
                "    getSetting('max_threads') AS max_threads, " +
                "    getSetting('session_timezone') AS tz ";
        Properties properties = new Properties();
        properties.put(DriverProperties.CUSTOM_SETTINGS.getKey(), "max_threads=10,session_timezone=Asia/Tokyo");
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement(); ResultSet rs = stmt.executeQuery(sql)){
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "10");
                assertEquals(rs.getString(2), "Asia/Tokyo");
            }
        }

        properties = new Properties();
        properties.put(DriverProperties.CUSTOM_HTTP_PARAMS.getKey(), "max_threads=10,session_timezone=Asia/Tokyo");
        try (Connection connection = getJdbcConnection(properties)) {
            try (Statement stmt = connection.createStatement(); ResultSet rs = stmt.executeQuery(sql)){
                assertTrue(rs.next());
                assertEquals(rs.getString(1), "10");
                assertEquals(rs.getString(2), "Asia/Tokyo");
            }
        }
    }

    @Test(groups = {"integration"})
    public void testSessionTimeout() throws Exception {
        if (isCloud() || ClickHouseServerForTest.isCluster()) {
            return; // HTTP sessions require server affinity
        }

        for (int timeout : new int[]{5, 10}) {
            String sessionId = "test_session_" + UUID.randomUUID().toString();
            Properties properties = new Properties();
            properties.put(ClientConfigProperties.serverSetting("session_id"), sessionId);
            properties.put(ClientConfigProperties.serverSetting("session_timeout"), String.valueOf(timeout));

            // Create session and temp table
            try (Connection conn = getJdbcConnection(properties)) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("CREATE TEMPORARY TABLE test_session_table_" + timeout + " (id Int32)");
                    stmt.execute("INSERT INTO test_session_table_" + timeout + " VALUES (1)");

                    try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_session_table_" + timeout)) {
                        Assert.assertTrue(rs.next());
                        Assert.assertEquals(rs.getInt(1), 1);
                    }
                }
            }

            // Wait for session timeout
            Thread.sleep((timeout + 2) * 1000L);

            // Reconnect with same session_id and verify table is gone
            try (Connection conn = getJdbcConnection(properties)) {
                try (Statement stmt = conn.createStatement()) {
                    try (ResultSet rs = stmt.executeQuery("SELECT * FROM test_session_table_" + timeout)) {
                        fail("Table should not be accessible as session has timed out");
                    } catch (SQLException e) {
                        Assert.assertTrue(e.getMessage().contains("Unknown table") || e.getMessage().contains("does not exist"));
                    }
                }
            }
        }
    }
}
