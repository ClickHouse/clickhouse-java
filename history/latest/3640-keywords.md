- **[jdbc-v2]** Added the `GCS`, `HOP` and `TUMBLE` keywords from ClickHouse 26.12 to the driver's keyword list, so the
  keyword check passes against ClickHouse 26.12. No parser has a token for these words, so all three parsers already read
  them as names (for example `SELECT 1 AS hop` or `INSERT INTO gcs VALUES (?)`); parsing does not change. (https://github.com/ClickHouse/clickhouse-java/issues/3640)
