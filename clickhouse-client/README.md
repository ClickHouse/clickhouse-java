# ClickHouse Java Client

Async Java client for ClickHouse. `clickhouse-client` is an abstract module, so it does not work by itself until being used together with an implementation like `clickhouse-http-client`, `clickhouse-grpc-client` or `clickhouse-cli-client`.

## Documentation
See the [ClickHouse website](https://clickhouse.com/docs/en/integrations/language-clients/java/client) for the full documentation entry.

## Configuration

You can pass any client option([common](https://github.com/ClickHouse/clickhouse-java/blob/main/clickhouse-client/src/main/java/com/clickhouse/client/config/ClickHouseClientOption.java), [http](https://github.com/ClickHouse/clickhouse-java/blob/main/clickhouse-http-client/src/main/java/com/clickhouse/client/http/config/ClickHouseHttpOption.java), [grpc](https://github.com/ClickHouse/clickhouse-java/blob/main/clickhouse-grpc-client/src/main/java/com/clickhouse/client/grpc/config/ClickHouseGrpcOption.java), and [cli](https://github.com/ClickHouse/clickhouse-java/blob/main/clickhouse-cli-client/src/main/java/com/clickhouse/client/cli/config/ClickHouseCommandLineOption.java)) to `ClickHouseRequest.option()` and [server setting](https://clickhouse.com/docs/en/operations/settings/) to `ClickHouseRequest.set()` before execution, for instance:

```java
client.connect("http://localhost/system")
    .query("select 1")
    // short version of option(ClickHouseClientOption.FORMAT, ClickHouseFormat.RowBinaryWithNamesAndTypes)
    .format(ClickHouseFormat.RowBinaryWithNamesAndTypes)
    .option(ClickHouseClientOption.SOCKET_TIMEOUT, 30000 * 2) // 60 seconds
    .set("max_rows_to_read", 100)
    .set("read_overflow_mode", "throw")
    .execute()
    .whenComplete((response, throwable) -> {
        if (throwable != null) {
            log.error("Unexpected error", throwable);
        } else {
            try {
                for (ClickHouseRecord rec : response.records()) {
                    // ...
                }
            } finally {
                response.close();
            }
        }
    });
```

[Default value](https://github.com/ClickHouse/clickhouse-java/blob/main/clickhouse-client/src/main/java/com/clickhouse/client/config/ClickHouseDefaults.java) can be either configured via system property or environment variable.

## Examples
For more example please check [here](https://github.com/ClickHouse/clickhouse-java/tree/main/examples/client).

## Test Data Generator

The test sources contain a generator of test data sets (`com.clickhouse.client.testdata`) covering boundary,
edge-case and random values of ClickHouse data types. `GenerateTestDataSet` writes such a data set to a file,
with column types selected on the command line.

Run it from the repository root with Maven:

```bash
mvn -q -pl clickhouse-client test-compile exec:java -Dexec.classpathScope=test \
    -Dexec.mainClass=com.clickhouse.client.testdata.GenerateTestDataSet \
    -Dexec.args='-o data.sql Int32 "s Nullable(String)" "dt DateTime64(3)"'
```

Relative output paths are resolved against the directory `mvn` runs in. Types with quoted
arguments, like `DateTime64(3, 'Asia/Kolkata')`, are easier to pass with plain Java.

After `mvn -pl clickhouse-client test-compile` it can also run directly with Java (the generator only needs the JDK):

```bash
java -cp clickhouse-client/target/test-classes com.clickhouse.client.testdata.GenerateTestDataSet \
    -o data.sql Int32 "s Nullable(String)" "dt DateTime64(3, 'Asia/Kolkata')" "m Map(String, Array(UInt8))"
```

Each column is a ClickHouse column definition `"name Type"`, or just `Type` (named `c1`, `c2`, ...). Every
data set also has an `id Int32` column with the row number. The number of rows is defined by the generated
values: the column with most values wins and other columns repeat their values cyclically.

| Option | Description |
| --- | --- |
| `-o`, `--output <file>` | output file, stdout by default |
| `-f`, `--format <format>` | `sql` (default) - `SET` statements for required settings, `CREATE TABLE` and `INSERT`; `values` - rows as SQL tuples only; `tsv` - rows in the `TabSeparated` format, exactly as ClickHouse writes them |
| `-t`, `--table <name>` | table name for the `sql` format, `test_data` by default |
| `-s`, `--seed <long>` | random seed; the same seed produces the same data |
| `-h`, `--help` | print usage and all supported types |

Supported types:

- `Int8`..`Int256`, `UInt8`..`UInt256`, `Float32`, `Float64`, `BFloat16`, `Bool`
- `Decimal(P[, S])`, `Decimal32(S)`, `Decimal64(S)`, `Decimal128(S)`, `Decimal256(S)`
- `String`, `FixedString(N)`, `BinaryString` (not a ClickHouse type: a `String` column with arbitrary bytes)
- `Date`, `Date32`, `Time`, `Time64(P)`, `DateTime[('tz')]`, `DateTime64(P[, 'tz'])` (timezone defaults to `UTC`)
- `IPv4`, `IPv6`, `UUID`, `Enum8`, `Enum16` (with built-in constants), `Enum8All`, `Enum8Single`, `Enum8Unsorted`, `Enum16Many`, `EnumNearMax8`, `EnumNearMax16`, or `Enum('a' = 1, ...)` / `Enum8('a' = 1, ...)` / `Enum16('a' = 1, ...)`
- `Point`, `Ring`, `LineString`, `Polygon`, `MultiLineString`, `MultiPolygon`
- `QBit(T, N[, S])` with an `Int8`, `BFloat16`, `Float32` or `Float64` element type (the data set sets
  `allow_experimental_qbit_type = 1`; ClickHouse 25.10+, and 26.7+ for an `Int8` element or a stride, see
  `GenerateTestDataSet.getQBitMinServerVersion`)
- `Array(T)`, `Tuple(T, ...)`, `Tuple(name T, ...)`, `Map(K, V)`, `Nested(name T, ...)`, `Nullable(T)`, `LowCardinality(T)`
- `Variant(T, ...)` and `AmbiguousVariant(T, ...)` (not a ClickHouse type: a `Variant` of similar types, for example
  different numeric or date types, that needs `allow_suspicious_variant_types = 1`). The generator supports a `Variant`
  only as a column type. Its values are written to the table with `INSERT ... SELECT`: the rows of each alternative are
  read with `format(Values, ...)` with the alternative type and cast to the `Variant` type, because `INSERT ... VALUES`
  can store a value in another, similar alternative. The data is in the query, so `max_query_size` is raised.
- `Interval<Unit>` and `Nothing` - cannot be stored in a table, so only with `-f values` or `-f tsv`

The `sql` output can be loaded with `clickhouse client --multiquery < data.sql`.

### Pre-generated data sets

`src/test/resources/datasets` contains a data set for every supported type, with the data in a single
`value` column. Files are named after the type with words separated by underscores, for example
`array_nullable_string.*` for `Array(Nullable(String))` and `interval_day.*` for `IntervalDay`. A name longer than
100 characters is cut and ends with the hash of the type, for example the names of `Variant` data sets.
The `Variant` and `AmbiguousVariant` data sets hold values of most types above: the first ones types that a
`Variant` accepts by default, the others similar types, where only the stored alternative tells how to read a value.
`index.tsv` lists every generated data set with tab-separated columns `name`, `type`,
`clickhouse_type`, and `kind` (`storable` or `values-only`), so tests in Java and other languages can
discover what data sets were generated and their ClickHouse SQL types. A checkout contains the
files below for each data set, with the same rows:

- `<type>.tsv` - the rows in the `TabSeparated` format, byte for byte what ClickHouse returns for
  `SELECT * FROM test_data ORDER BY id FORMAT TSV` after running `<type>.sql`. Use it to verify how a client
  reads or writes the values.
- `<type>.txt` - for Interval and `Nothing` types, which cannot be stored in a table, the rows as SQL
  tuples only.

The `.sql` files are not committed: the `*.sql` rule in `.gitignore` ignores them. Each `.sql` file
holds the `SET` statements for required settings, `CREATE TABLE test_data` and `INSERT ... VALUES` for
the `<type>.tsv` of a storable data set. To get the `.sql` files, run the generator described below.

The TSV text follows the server defaults, for example `output_format_decimal_trailing_zeros = 0`, and was
verified with ClickHouse 26.10. Older versions write some values differently, for example 25.8 and 26.3 write
`DateTime64` values after 2299 in a non-UTC timezone with a wrong offset. In Java the same text is available
from `TestDataSet.getTsv()`.

In the generated `.sql` files, floats are written as their bits, for example `reinterpretAsFloat64(toUInt64(4607182418800017408))`
for `1`, and maps with the `map()` function: older ClickHouse versions parse float literals inexactly, so this is
the only way to load the same values into every supported version.

`client-v2` reads every storable data set listed in `index.tsv` (via `GenerateTestDataSet.getStorableTypes()`)
with each binary format reader and verifies all reader accessors, see
`com.clickhouse.client.datatypes.readers.AbstractBinaryReaderDataSetTest`.

To regenerate the data sets and `index.tsv` after changing the generators or the type lists in
`GenerateTestDataSet`, run:

```bash
clickhouse-client/scripts/generate-datasets.sh              # builds test classes first
clickhouse-client/scripts/generate-datasets.sh --skip-build # uses already compiled test classes
```

The script replaces all `.sql`, `.txt` and `.tsv` files (including `index.tsv`) in the directory. With the
default seed the output is reproducible, so a diff of the regenerated files shows exactly what changed in the
generated values.
