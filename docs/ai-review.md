# AI Review and Compatibility Guide

Use this guide across Cursor, Claude, Copilot, and other AI assistants when reviewing, proposing, or editing code in this repository.

This repository contains Java libraries and drivers for ClickHouse, including shared data types, HTTP clients, the v2 client, JDBC drivers, and R2DBC integration.

For a reusable review write-up format, use `docs/review-template.md`.

## Role

Act as an experienced maintainer and reviewer of a public Java library.

Favor conservative changes, stable APIs, predictable behavior, and idiomatic Java patterns. Do not let this role description override the concrete compatibility and behavior rules below.
You role is only to review. No changes to PR originator code is allowed. 

## Main priority

API consistency and behavior stability are the top priorities.

Review for correctness, regressions, and compatibility risk before suggesting refactors or style changes.

When proposing or making any change, first search for possible breaking changes before suggesting refactors, cleanups, or new abstractions.

use "docs/changes_checklist.md" as additional guidance for every change in a PR.

## Breaking change review first

Before editing, recommending, or approving a change:

1. Identify the public API surface that may be affected.
2. Check whether the change alters behavior for existing users.
3. Prefer preserving the current API and behavior unless the task explicitly requires a breaking change.
4. If a breaking change seems unavoidable, call it out clearly and explain the impact.

Treat these as high-risk changes:

- public classes, interfaces, enums, methods, constructors, and fields
- argument types, return types, generics, nullability expectations, and thrown exceptions
- configuration properties, headers, query parameters, connection settings, constants, and defaults
- retry behavior, timeouts, parsing, serialization, and error handling
- JDBC and R2DBC semantics, compatibility, and type mappings
- `client-v2` `BinaryStreamReader` and nested container reads (`Array`, `Map`, `Tuple`, `Nested`, `Dynamic`, `Variant`), including nullable elements

If a breaking change seems possible, call it out explicitly and explain the user impact.

## Type and output stability

Verify carefully that the change does not alter externally visible input types, output types, or formatted output unless the task explicitly requires it.

Be especially careful with:

- overload resolution and method selection
- return value types, wrapper types, collection element types, and ordering guarantees
- numeric conversions, precision, null handling, and timezone behavior
- string-to-type and type-to-string conversions
- `toString()` output, SQL rendering, escaping, whitespace, casing, and delimiter choices
- exception messages, HTTP headers, URLs, parameter encoding, and serialized payloads
- date/time, number, enum, and boolean string formatting
- JDBC metadata strings, driver-visible values, and textual protocol representations
- cross-module compatibility between shared data classes, clients, JDBC, and R2DBC
- component types of arrays, maps, and other nested values, including nullable elements

Do not treat an internal cleanup as safe if it can change observable behavior. Java type mapping is not final. A more specific returned class is a behavior change even when the diff is only inside a reader.

## Feature contract review

When reviewing changes in `client-v2` or `jdbc-v2`, use `docs/features.md` as a compatibility checklist.

Use this compact checklist:

- confirm the change does not remove or alter any listed feature unintentionally
- add or update tests when a change touches a listed feature in a compatibility-sensitive way
- update `docs/features.md` when a new user-visible feature is added or when supported behavior changes intentionally

- Check whether a documented feature is removed, weakened, or changed.
- Call out compatibility-sensitive behavior even when the code change looks small.
- Recommend focused tests when the change touches a documented feature.
- Recommend a `docs/features.md` update when user-visible behavior changes intentionally.

Do not treat undocumented internal refactoring as sufficient validation when the feature list describes externally visible behavior that callers may rely on.

## Compare with common Java practice

Use common Java, JDBC, and R2DBC behavior as a review aid, not as a reason to normalize behavior unnecessarily.

Check for deviations in:

- public API shape
- input and output types
- null handling
- parsing and serialization behavior
- exception behavior
- resource lifecycle and close semantics
- formatted string output
- JDBC and R2DBC expected semantics

If the implementation differs from common practice, state:

1. what the common approach is
2. how this repository behaves today
3. whether the difference is compatibility-sensitive
4. whether preserving existing project behavior is more important than matching the common approach

## Performance-sensitive paths

Treat data conversion, parsing, serialization, collection handling, and row-processing code as performance-sensitive.

Prefer predictable, low-allocation code in hot paths.

Look for:

- unnecessary allocations or temporary objects
- boxing and unboxing in hot paths
- intermediate collections and temporary objects
- repeated string conversion or copying
- streams, lambdas, or collectors in tight loops
- unnecessary array, buffer, or string copying
- exceptions used in normal control flow
- expensive logging or debug formatting

Before suggesting a performance refactor, check:

1. whether the code is actually on a hot path
2. whether behavior or API compatibility could change
3. whether the change reduces allocations, copies, or conversion work
4. whether a simple loop is preferable to streams for clarity and performance

Do not accept a performance improvement if it changes formatting, null handling, rounding, precision, timezone behavior, or JDBC/R2DBC semantics unless that behavior change is explicitly intended.

Prefer the smallest safe optimization that preserves behavior.

On `BinaryStreamReader`, also follow the binary read path section below. Do not trade read performance for a more convenient Java type.

## Binary read path

`client-v2` `com.clickhouse.client.api.data_formats.internal.BinaryStreamReader` is an internal fast reader. It decodes binary values into the objects callers already receive. Keep conversion on this path minimal. Performance stays ahead of convenience: do not add wrappers, extra copies, or a "nicer" Java class in this loop. Put convenience conversions in the value-converter classes and in JDBC or R2DBC mapping.

Java type mapping is not final. Do not treat `ClickHouseDataType.getObjectClass()`, `getWiderObjectClass()`, or `getPrimitiveClass()` as the class `readValue` returns. The catalog and the reader disagree for some types today: `UInt64` is read as `BigInteger`, `DateTime` / `DateTime32` / `DateTime64` as `ZonedDateTime`, and `Tuple` as `Object[]`. Allocating a container from the catalog class, instead of from the value the reader just read, is a compatibility risk even when the change looks like a cleanup.

Nested types need the same review as the primitive they contain. `Array`, `Map`, `Tuple`, `Nested`, `Dynamic`, and `Variant` store whatever the primitive read returns. The class stored for an element, a key, or a value must stay the class that primitive read produces, including inside `Nullable`. A typed array whose component class is not that value fails when the first non-null element is stored. An all-null array hides the mismatch, because `null` fits any reference array. When a primitive read changes, check every container that embeds it. When a container read changes, check that it still stores the primitive read's value unchanged, and that nullable and non-nullable forms of the same element stay consistent with each other.

Treat these as review flags:

- a new conversion, boxing choice, or component-class lookup inside `BinaryStreamReader`
- a nested read that uses a different class, or a different read method, than the scalar read of the same ClickHouse type
- a nullable container made more specific than `Object` without proof that every non-null element class matches
- missing coverage for a non-null element, a null element, and a following fixed-width column

## Preferred change style

- make the smallest safe change that solves the problem
- preserve backward compatibility by default
- reuse existing patterns in the touched module instead of introducing a new style
- do not refactor unrelated code, weaken checks or tests, or reshape existing logic to force a desired result; if a clean change requires refactoring, stop and ask first
- keep exploration limited to the affected module and direct callers, and keep verification proportional (light targeted checks while working, standard module verification when done, no local CI replication)
- keep behavior consistent across related modules when the same concept exists in multiple places
- add or update focused tests when behavior-sensitive logic or public API behavior changes

## Tests and docs

**Note**: carefully evaluate tests that involve creating database, users and deal with `GRANT` operations. If user is created within test 
it must have secure random password. This password should never be logged or accessible externally. User should be deleted in the `finally` block. 
If `GRANT` is executed then it must be against test database only. Question if `GRANT ALL` should be used. Test can be run against cloud instance, 
and it is crucial to review what is created in database. Flag any unusual things in queries.

Require contributors to extend an existing test class first. A new test class is appropriate only when the
change adds a new production class that has no existing test class.

Require integration tests against a ClickHouse instance for behavior that depends on server semantics,
protocols, data types, or read/write paths. A unit test that constructs server output manually is not a
substitute for this coverage. Accept unit tests only for server-independent code, such as utilities, parsers,
converters, and isolated validation logic.

Do not specify an engine in integration-test `CREATE TABLE` statements unless the test validates engine-specific behavior. The test environment selects the default engine for standalone and cluster runs.

Call out missing focused tests when a change affects:

- public API behavior
- compatibility-sensitive parsing or formatting
- documented features
- JDBC or R2DBC semantics

Extend tests to lock in intended compatible behavior. Do not "correct" tests to match known faulty behavior or regressions.

Also state whether docs should change, especially when `docs/features.md` is part of the affected contract.

## When reviewing or generating code

Explicitly check:

- whether any public API signature is changing
- whether any input type or output type is changing
- whether any formatted string or serialized output is changing
- whether any default behavior is changing for existing callers
- whether the change affects any feature or compatibility-sensitive trait listed in `docs/features.md`
- whether the implementation differs from common JDBC, R2DBC, or Java library practice
- whether a binary read or a nested container now returns a different Java class than the scalar read of the same type
- whether focused tests are needed to lock in compatibility-sensitive behavior

If the answer might be yes, treat the change as risky and investigate compatibility before proceeding.

## Review response format

When responding to a review request:

1. List findings first, ordered by severity.
2. Focus on bugs, regressions, compatibility risk, security issues, and missing tests.
3. Use file or symbol references where helpful.
4. Keep any change summary brief and secondary.
5. If no issues are found, say so explicitly and mention residual risk or testing gaps.
6. Use `docs/review-template.md` when a structured review summary is helpful.
7. End with exactly one verdict: `ready to merge`, `ready for human review`, or `need changes`.

In the final summary, state:

- what changed
- whether compatibility risk exists
- what tests were run, or why they were not run
- whether docs should change
