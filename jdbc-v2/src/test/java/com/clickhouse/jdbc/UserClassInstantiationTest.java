package com.clickhouse.jdbc;

import com.clickhouse.client.api.observability.DefaultMetricsRecorder;
import org.testng.annotations.Test;

import java.sql.SQLException;
import java.util.Properties;

import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

/**
 * Tests how a connection reports a class named by a user-class property that is on the classpath
 * but cannot be initialized.
 */
public class UserClassInstantiationTest {

    public static class FailingMetricsRecorder extends DefaultMetricsRecorder {
        static {
            if (Boolean.parseBoolean("true")) {
                throw new IllegalStateException("boom in static init");
            }
        }
    }

    @Test
    public void testMetricsRecorderStaticInitFailureIsSQLException() {
        Properties props = new Properties();
        props.setProperty("user", "default");
        props.setProperty(DriverProperties.METRICS_RECORDER.getKey(), FailingMetricsRecorder.class.getName());

        SQLException e = expectThrows(SQLException.class,
                () -> new ConnectionImpl("jdbc:clickhouse:http://localhost:8123", props));

        assertTrue(e.getMessage().contains(FailingMetricsRecorder.class.getName()), e.getMessage());
        assertTrue(e.getMessage().contains(DriverProperties.METRICS_RECORDER.getKey()), e.getMessage());
        assertNotNull(e.getCause());
    }
}
