package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

public class TableSchemaParser {

    public static TableSchema readTSKV(InputStream content, String table, String sqlQuery, String database) {
        Properties p = new Properties();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(content))) {
            String line;
            List<ClickHouseColumn> columns = new ArrayList<>();
            while ((line = r.readLine()) != null) {
                p.clear();
                if (!line.trim().isEmpty()) {
                    p.load(new StringReader(line.replaceAll("\t", "\n")));
                    if ("1".equals(p.getProperty("is_subcolumn")) || "1".equals(p.getProperty("is_virtual"))) {
                        continue;
                    }
                    final String columnName = p.getProperty("name");
                    final String columnType = p.getProperty("type");
                    ClickHouseColumn column;
                    try {
                        column = ClickHouseColumn.of(columnName, columnType);
                    } catch (IllegalArgumentException e) {
                        throw new ClientException("Failed to parse column `"+ columnName + "` defined by type '" + columnType + "'", e);
                    }
                    String defaultType = p.getProperty("default_type");
                    String defaultExpression = p.getProperty("default_expression");
                    column.setHasDefault(defaultType != null && !defaultType.isEmpty());
                    if ( column.hasDefault() ) {
                        column.setDefaultValue(ClickHouseColumn.DefaultValue.valueOf(defaultType));
                        if ( defaultExpression != null && !defaultExpression.isEmpty() )
                            column.setDefaultExpression(defaultExpression);
                    }
                    columns.add(column);
                }
            }

            return new TableSchema(table, sqlQuery, database, columns);
        } catch (IOException e) {
            throw new RuntimeException("Failed to parse table schema", e);
        }
    }
}
