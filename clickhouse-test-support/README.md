# ClickHouse Test Support

Test code that the `client-v2` and `jdbc-v2` tests share. The module is internal: it is not published.

- `com.clickhouse.client.ClickHouseServerForTest`, `BaseIntegrationTest` and the container starters start the
  ClickHouse server of the integration tests, or connect to an existing server. The environment variables
  `TEST_CLICKHOUSE_CONTAINER`, `TEST_CLICKHOUSE_HOST` and the others of
  [CONTRIBUTING.md](../CONTRIBUTING.md#4-run-unit-and-integration-tests) select it. The server configuration is in
  `src/main/resources/containers`.
- `com.clickhouse.client.testdata` generates test data sets, see below.
- `src/main/resources` also has the TLS test certificates and keys that the server and the tests use. They are copies
  of files in `clickhouse-client/src/test/resources`; `clickhouse-client/scripts/generate-test-certs.sh` writes both.

The V1 modules (`clickhouse-client`, `clickhouse-http-client`, `clickhouse-jdbc`, `clickhouse-r2dbc`) use the test jar
of `clickhouse-client` instead. Both have classes with the same names, so a module uses only one of them.

## Test data generator

This module contains a generator of test data sets (`com.clickhouse.client.testdata`) covering boundary,
edge-case and random values of ClickHouse data types. `GenerateTestDataSet` writes such a data set to a file,
with column types selected on the command line.

Run it from the repository root with Maven:

```bash
mvn -q -pl clickhouse-test-support compile exec:java \
    -Dexec.mainClass=com.clickhouse.client.testdata.GenerateTestDataSet \
    -Dexec.args='-o data.sql Int32 "s Nullable(String)" "dt DateTime64(3)"'
```

Relative output paths are resolved against the directory `mvn` runs in. Types with quoted
arguments, like `DateTime64(3, 'Asia/Kolkata')`, are easier to pass with plain Java.

After `mvn -pl clickhouse-test-support compile` it can also run directly with Java (the generator only needs the JDK):

```bash
java -cp clickhouse-test-support/target/classes com.clickhouse.client.testdata.GenerateTestDataSet \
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

`src/main/resources/datasets` contains a data set for every supported type, with the data in a single
`value` column. Files are named after the type with words separated by underscores, for example
`array_nullable_string.*` for `Array(Nullable(String))` and `interval_day.*` for `IntervalDay`. A name longer than
100 characters is cut and ends with the hash of the type, for example the names of `Variant` data sets.
The `Variant` and `AmbiguousVariant` data sets hold values of most types above: the first ones types that a
`Variant` accepts by default, the others similar types, where only the stored alternative tells how to read a value.
`index.tsv` lists every generated data set with tab-separated columns `name`, `type`,
`clickhouse_type`, and `kind` (`storable` or `values-only`), so tests in Java and other languages can
discover what data sets were generated and their ClickHouse SQL types. Every data set
has two files with the same rows:

- `<type>.sql` - `SET` statements for required settings, `CREATE TABLE test_data` and `INSERT ... VALUES`.
  Interval and `Nothing` types cannot be stored in a table, so for them it is `<type>.txt` with the rows as
  SQL tuples only.
- `<type>.tsv` - the rows in the `TabSeparated` format, byte for byte what ClickHouse returns for
  `SELECT * FROM test_data ORDER BY id FORMAT TSV` after running `<type>.sql`. Use it to verify how a client
  reads or writes the values.

The TSV text follows the server defaults, for example `output_format_decimal_trailing_zeros = 0`, and was
verified with ClickHouse 26.10. Older versions write some values differently, for example 25.8 and 26.3 write
`DateTime64` values after 2299 in a non-UTC timezone with a wrong offset. In Java the same text is available
from `TestDataSet.getTsv()`.

In `.sql` files floats are written as their bits, for example `reinterpretAsFloat64(toUInt64(4607182418800017408))`
for `1`, and maps with the `map()` function: older ClickHouse versions parse float literals inexactly, so this is
the only way to load the same values into every supported version.

`client-v2` reads every storable data set listed in `index.tsv` (via `GenerateTestDataSet.getStorableTypes()`)
with each binary format reader and verifies all reader accessors, see
`com.clickhouse.client.datatypes.readers.AbstractBinaryReaderDataSetTest`.

To regenerate the data sets and `index.tsv` after changing the generators or the type lists in
`GenerateTestDataSet`, run:

```bash
clickhouse-test-support/scripts/generate-datasets.sh              # builds the classes first
clickhouse-test-support/scripts/generate-datasets.sh --skip-build # uses already compiled classes
```

The script replaces all `.sql`, `.txt` and `.tsv` files (including `index.tsv`) in the directory. With the
default seed the output is reproducible, so a diff of the regenerated files shows exactly what changed in the
generated values.
