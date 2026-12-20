- **[client-v1]** Use the native LZ4 decoder when available for compressed responses, and verify that each block
  decompresses to the size declared in its header. (https://github.com/ClickHouse/clickhouse-java/issues/3733)
