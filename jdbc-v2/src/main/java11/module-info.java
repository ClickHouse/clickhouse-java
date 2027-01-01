/**
 * Declares com.clickhouse module.
 */
module com.clickhouse.jdbc {
    exports com.clickhouse.jdbc;

    requires java.sql;

    requires transitive com.clickhouse.data;
    // requires transitive com.google.gson;
    // requires transitive org.lz4.java;

    uses com.clickhouse.data.ClickHouseDataStreamFactory;
    uses com.clickhouse.logging.LoggerFactory;
}
