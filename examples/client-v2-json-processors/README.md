# Client V2 JSON Processors Example

## Overview

This standalone example shows how to consume a `JSONEachRow` response with the
`client-v2` `JSONEachRowFormatReader` and a `JsonParserFactory`. The two
factories shipped with the client are the customization points:

- `JacksonJsonParserFactory` exposes a `protected ObjectMapper createMapper()`
  hook — override it to return a fully configured `ObjectMapper` (modules,
  feature flags, custom deserializers, etc.).
- `GsonJsonParserFactory` exposes a `protected void customize(GsonBuilder)`
  hook — override it to configure the `GsonBuilder` (number policy, type
  adapters, etc.). The factory still applies `setLenient()` on its own
  afterwards, which is required for the stream-of-objects shape of
  `JSONEachRow`.

The example is structured as a small component:

- `ClientV2JsonProcessorsExample(Client client)` holds the shared `Client` and
  exposes regular instance methods (`recreateTable()`, `loadSampleData()`,
  `readAll(label, factory)`, `run()`), so the class can be copied as-is into
  another project and have its individual methods invoked.
- Sample rows are kept in a plain `Object[][]` constant, separate from the
  SQL, so the read path stays focused on the parser factory.
- Two small subclasses, `CustomJacksonParserFactory` and
  `CustomGsonParserFactory`, demonstrate the protected-hook customization.
  Both also implement a tiny `PayloadConverter` interface defined inside the
  example: their configured `ObjectMapper` / `Gson` is reused to convert the
  raw `payload` `Map` produced by the underlying library into a typed
  `Payload` POJO. The default factories do not implement the interface, so
  `readAll(...)` logs the raw map for them — making the contrast between the
  default behavior and the customized behavior visible in the output.

Each read call in `run()` follows the same three-step shape:

1. **Create the factory** — `new JacksonJsonParserFactory()` /
   `new GsonJsonParserFactory()` for defaults, or an instance of a custom
   subclass.
2. **Customize if needed** — only inside the subclass, by overriding the
   protected hook.
3. **Execute** — `readAll(label, factory)` runs the `SELECT` and feeds the
   response stream through
   `new JSONEachRowFormatReader(factory.createJsonParser(...))`.

The client example selects the output format with
`new QuerySettings().setFormat(ClickHouseFormat.JSONEachRow)`. Use that form
instead of appending `FORMAT JSONEachRow` to the SQL: on ClickHouse 26.8+, the
format header of the client wins over a `FORMAT` clause, and the client-side
JSON number output settings depend on the request format.

## Number Precision

`GsonJsonParserFactory` reads every JSON number as `BigDecimal`
(`ToNumberPolicy.BIG_DECIMAL`, set in `customize(GsonBuilder)`), so all values
are exact. `JacksonJsonParserFactory` reads an integer as `Integer`, `Long` or
`BigInteger`, and a number with a fraction as `Double`: a `Decimal` value with
more than 15 significant digits can lose precision, with no error.

The included `CustomJacksonParserFactory` enables `USE_BIG_INTEGER_FOR_INTS`
and `USE_BIG_DECIMAL_FOR_FLOATS`, so its values are exact. The included
`CustomGsonParserFactory` overrides `customize` and sets
`ToNumberPolicy.LONG_OR_DOUBLE` in place of `BIG_DECIMAL`: it returns an
integer that fits in `long` as `Long`, and other numbers (for example a
`UInt64` value larger than `Long.MAX_VALUE`, or a `Decimal` value with a
fraction) as
`Double`. Call `super.customize(builder)` in an override to keep the
`BIG_DECIMAL` policy.

See [Numbers](https://clickhouse.com/docs/integrations/language-clients/java/client#jsoneachrow-numbers)
in the client docs.

## Requirements

- JDK 17 or newer
- A running ClickHouse server reachable from the machine running the example
- The `client-v2` snapshot built from this repository and installed locally (see below)

## How to Run

Install the library from the repository root. A local build is versioned `0.0.0-SNAPSHOT`:

```shell
mvn install -DskipTests
```

Then, from this directory:

```shell
mvn compile exec:java -Dclickhouse-java.version=0.0.0-SNAPSHOT
```

Connection properties can be supplied as system properties:

- `-DchEndpoint` — endpoint to connect to (default: `http://localhost:8123`)
- `-DchUser` — ClickHouse user name (default: `default`)
- `-DchPassword` — ClickHouse user password (default: empty)
- `-DchDatabase` — ClickHouse database name (default: `default`)

Example with custom connection properties:

```shell
mvn compile exec:java \
  -Dclickhouse-java.version=0.0.0-SNAPSHOT \
  -DchEndpoint=http://localhost:8123 \
  -DchUser=default \
  -DchPassword=secret \
  -DchDatabase=default
```

## Executable Example

`com.clickhouse.examples.client_v2.json_processors.ClientV2JsonProcessorsExample`

Steps performed by `run()`:

1. `recreateTable()` — drops and re-creates `client_v2_json_processors_example`
   with primitive columns and one `payload JSON` column.
2. `loadSampleData()` — inserts the rows from the `SAMPLE_ROWS` array as a
   single batched `INSERT`.
3. `readAll(...)` is invoked four times, each time with a different
   `JsonParserFactory`:
   - default `JacksonJsonParserFactory`;
   - `CustomJacksonParserFactory`, which overrides `createMapper()` to
     tolerate unknown properties and preserve big integers and decimals
     exactly, and implements `PayloadConverter` to convert each row's
     `payload` `Map` into a `Payload` POJO via
     `ObjectMapper.convertValue(...)`;
   - default `GsonJsonParserFactory`;
   - `CustomGsonParserFactory`, which overrides `customize(GsonBuilder)` to
     use a `LONG_OR_DOUBLE` number policy and disable HTML escaping, and
     implements `PayloadConverter` to convert each row's `payload` `Map`
     into a `Payload` POJO via `gson.fromJson(gson.toJsonTree(...))`.

Logged rows include the payload value's runtime class so the difference
between the default factories (which surface a `LinkedHashMap` /
`LinkedTreeMap`) and the customized factories (which surface a `Payload`)
shows up directly in the output.

The build keeps both `jackson-databind` and `gson` on the classpath so the
example can switch between processors at runtime. Production applications
only need to keep the processor they actually use.
