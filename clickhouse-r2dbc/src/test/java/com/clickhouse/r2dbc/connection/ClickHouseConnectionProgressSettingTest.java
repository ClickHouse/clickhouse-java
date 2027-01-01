package com.clickhouse.r2dbc.connection;

import java.lang.reflect.Field;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseProtocol;
import com.clickhouse.client.ClickHouseRequest;
import com.clickhouse.client.config.ClickHouseClientOption;

/**
 * Unit tests for the {@code send_progress_in_http_headers} handling in
 * {@link ClickHouseConnection}. No server is required: only the settings of the
 * request built for a statement/batch are inspected.
 */
public class ClickHouseConnectionProgressSettingTest {

    private ClickHouseConnection newConnection(String customSettings) {
        ClickHouseNode.Builder builder = ClickHouseNode.builder()
                .host("localhost")
                .port(ClickHouseProtocol.HTTP, 8123);
        if (customSettings != null) {
            builder.addOption(ClickHouseClientOption.CUSTOM_SETTINGS.getKey(), customSettings);
        }
        ClickHouseNode node = builder.build();
        return new ClickHouseConnection(selector -> node);
    }

    private ClickHouseRequest<?> requestOf(Object statementOrBatch) throws Exception {
        Field field = statementOrBatch.getClass().getDeclaredField("request");
        field.setAccessible(true);
        return (ClickHouseRequest<?>) field.get(statementOrBatch);
    }

    @Test
    public void progressHeadersEnabledByDefault() throws Exception {
        ClickHouseConnection connection = newConnection(null);
        Assertions.assertEquals(1, requestOf(connection.createStatement("SELECT 1"))
                .getSettings().get(ClickHouseConnection.SEND_PROGRESS_IN_HTTP_HEADERS));
        Assertions.assertEquals(1, requestOf(connection.createBatch())
                .getSettings().get(ClickHouseConnection.SEND_PROGRESS_IN_HTTP_HEADERS));
    }

    @Test
    public void explicitlyDisabledProgressHeadersAreNotSent() throws Exception {
        // A readonly = 1 user cannot change any setting, so the driver must not
        // force send_progress_in_http_headers=1 (Code 164) nor send =0.
        ClickHouseConnection connection = newConnection("send_progress_in_http_headers=0");
        Assertions.assertFalse(requestOf(connection.createStatement("SELECT 1"))
                .hasSetting(ClickHouseConnection.SEND_PROGRESS_IN_HTTP_HEADERS));
        Assertions.assertFalse(requestOf(connection.createBatch())
                .hasSetting(ClickHouseConnection.SEND_PROGRESS_IN_HTTP_HEADERS));
    }

    @Test
    public void explicitlyEnabledProgressHeadersAreKept() throws Exception {
        ClickHouseConnection connection = newConnection("send_progress_in_http_headers=1");
        Assertions.assertEquals("1", String.valueOf(requestOf(connection.createStatement("SELECT 1"))
                .getSettings().get(ClickHouseConnection.SEND_PROGRESS_IN_HTTP_HEADERS)));
    }
}
