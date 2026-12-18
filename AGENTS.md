# Communication style

- Follow ASD-STE100

# AGENTS.md

## Project overview

`clickhouse-java` is a multi-module Maven repository for ClickHouse Java clients and drivers.

Main modules:

- `clickhouse-data`: shared data types and low-level conversion utilities
- `clickhouse-client` and `clickhouse-http-client`: legacy v1 client stack
- `clickhouse-annotation-processor`: annotation processors that the build of `client-v2` and `jdbc-v2` uses (not published)
- `client-v2`: current HTTP client implementation
- `clickhouse-jdbc` and `jdbc-v2`: JDBC drivers and compatibility layers
- `clickhouse-r2dbc`: R2DBC integration
- `packages/clickhouse-jdbc-all`: packaging for the all-in-one JDBC artifact

## How to work in this repo

- Minimal supported Java version is 8.
- Follow `docs/ai-review.md` for compatibility, breaking-change, and review instructions.
- Follow `AI_POLICY.md`: take the same responsibility for generated code as hand-written code, don't
  submit code you don't understand, and respect licensing when reproducing any external code.

## When to pause and ask

- Before implementing a new feature, a large behavior change, or anything touching public API,
  configuration, protocol handling, serialization, or JDBC/R2DBC behavior: check whether an approved
  issue or proposal already covers it. If not, say so and ask before implementing instead of proceeding silently — see `CONTRIBUTING.md`.
- If the existing design blocks a clean solution and seems to require refactoring existing code or
  changing existing contracts, stop and ask before refactoring.
- Do not modify CI workflow files (`.github/workflows/**`). CI changes are restricted; raise it with the user first.

## Setup and test commands

Prefer targeted Maven commands over full-repo runs. Keep verification proportional to the stage of work.

### Light verification while working

During implementation, run only fast, targeted checks. Do not run full module suites, full-repo builds, or heavy integration setups after every edit.

- Compile the touched module: `mvn -pl <module> test-compile`
- Run one unit test class or method: `mvn -pl <module> -Dtest=<TestClass> test` (or `-Dtest=<TestClass>#<method>`)
- Run one integration test (only when editing server-dependent behavior and a local ClickHouse server or Docker is already available):
  `mvn -pl <module> -Dit.test=<TestClass> -DskipUTs=true -DfailIfNoTests=false verify`

### Standard verification when done

After implementation is complete, run standard verification for the affected scope:

- Run affected module unit tests: `mvn -pl <module> test`
- Run a module with dependencies (when a shared module such as `clickhouse-data` changed): `mvn -pl <module> -am test`
- Examples:
  - `mvn -pl client-v2 test`
  - `mvn -pl jdbc-v2 test`
  - `mvn -pl clickhouse-data test`
- Run targeted integration tests (`-Dit.test=<TestClass> -DskipUTs=true -DfailIfNoTests=false verify`) for touched server-dependent paths when the local environment supports them.
- Compile examples or packaging modules (e.g. `packages/clickhouse-jdbc-all`) only when a change affects examples, packaging, public APIs, or other user-facing behavior.
- Run benchmarks under `clickhouse-benchmark` only when performance is explicitly in question or the user asks (see `docs/ai-review.md`).

### Do not replicate the CI environment

- Use the local environment as it is. Do not install JDKs, Docker, or system packages, create or edit `~/.m2/toolchains.xml`, spin up multi-version or cluster test matrices, run full-repo `mvn clean install`/`verify`, run `-P coverage`, or build `native-image` unless the user explicitly asks.
- If Docker, a ClickHouse server, or a required JDK is unavailable locally, do not try to build a CI-like setup. State clearly what verification was skipped and why.

## Editing expectations

- Identify the affected module before editing. `docs/source-map.md` maps packages, classes, and stack traces to modules.
- Limit exploration to the affected module, touched files, and direct callers. Do not scan unrelated modules, audit the whole repository, or read tangential code once you have enough context to make the change safely.
- Read nearby code and follow existing local patterns before introducing new abstractions.
- Avoid broad dependency, formatting, or unrelated cleanup churn unless required by the task.
- Prefer focused tests near the affected module over repo-wide runs.
- Do not use deprecated classes or other deprecated APIs (including enum constants) in new
  production or test code. Do not suppress new deprecation warnings. If a test needs a
  deprecated API, report the gap instead of silently introducing the dependency.

## Scope discipline

- Stay strictly focused on the requested task. One logical change per commit/PR: a feature, a bug fix, a refactor, or a doc update. Don't mix.
- **Strong rule — no unrequested or result-forcing refactoring:** Do not refactor, rename, reorganize, or rewrite surrounding code unless the task explicitly asks for a refactor. Never refactor existing code, alter existing contracts, loosen checks or tests, or invent workarounds just to force a desired result. Implement the requirement cleanly within the existing design; if that is not possible, stop and ask the user first.
- Implement the smallest change that solves the problem. Defer polish, extra configuration, and
  optimization to follow-ups rather than expanding scope.
- Flag it if a change is growing large: ~400 LOC starts to hurt reviewability, 800+ LOC needs to be
  split into smaller changes.

## Testing expectations

- Extend an existing test class first. Create a new test class only when the change adds a new production
  class that has no existing test class.
- Test behavior that depends on ClickHouse server semantics, protocols, data types, or read/write paths with
  integration tests against a ClickHouse instance. Do not use a unit test with hand-built server output as a
  substitute for this integration coverage.
- Use unit tests only for server-independent code, such as utilities, parsers, converters, and isolated
  validation logic.
- Add negative tests when a change affects validation, error handling, parsing, serialization, or
  compatibility-sensitive behavior. The test should prove the failure path produces the correct
  result/exception, not just that the original bug no longer reproduces.
- Don't pad coverage: add a test only when it covers a distinct scenario, edge case, module, type,
  format, or failure mode. Avoid duplicating existing coverage.
- Favor scenario coverage (boundary values, invalid input, nullable/nested interactions) over raw
  coverage percentage.
- Keep tests compact, readable, and focused on the scenario being verified. Reduce duplication in test setup and assertions so a reviewer can quickly see what behavior is being tested.
- When several cases differ only in their inputs/expected values, use a TestNG `@DataProvider`
  (one parametrized test) rather than multiple near-identical test methods — it stays compact
  and is trivial to extend with another row.
- Don't put issue/PR-number references or narrative explanations inside test code. Let the
  test name and assertions speak; keep the "why" in the commit/PR and `CHANGELOG.md`.
- For serialization/round-trip tests, place the field under test **in the middle of the
  schema** with a fixed-width column after it (e.g. `Tuple(Int32, Nullable(X), Float64)`) and
  assert the **whole** row — a dropped/extra byte then shifts every following field and is
  actually detected, instead of passing silently on a single-column row.
- Prefer **integration** tests over unit-only tests for read/deserialization and other
  behavior that flows through the client's actual runtime path (`client-v2`
  `BinaryStreamReader`, the query/insert path); a unit test on a helper can pass while the
  live path stays broken. Run these tests against a ClickHouse instance.

## Architecture conventions

- **Put value/parameter conversion in the value-converter classes, not in transport code.**
  Formatting logic (e.g. rendering a parameter for the HTTP `param_<name>` interface) belongs
  on the existing converters as reusable **instance** methods — avoid static formatting
  helpers, and keep `HttpAPIClientHelper` / transport code free of ClickHouse-specific
  formatting. The transport layer should receive **already-formatted** values.
- **Prefer an explicit stack (`ArrayDeque`) over recursion** when walking arbitrarily nested
  containers (Array/Tuple/Map), so deep nesting is bounded by the heap, not the call stack.
- **Fix read-path bugs where the value is actually read.** `DateTime`/type/timezone handling
  for results lives in `client-v2` `BinaryStreamReader` (where the column and its timezone are
  resolved during a read) — not in `clickhouse-data` `ClickHouseColumn`, which is a dead path
  for that behavior.
- **Keep exception types aligned with the layer that throws them.** Low-level `InputStream` and
  `OutputStream` implementations (such as `CompressedBlockInputStream` and
  `CompressedBlockOutputStream`) must throw `java.io.IOException` (for example
  `StreamCorruptedException` for malformed framing, and plain `IOException` rather than
  `EOFException` for truncated compressed blocks), never `ClickHouseException` subclasses.
  `ConnectionInitiationException`, `DataTransferException`, `TransportException`, and
  `ServerException` belong at the transport request-execution boundary (`HttpAPIClientHelper`),
  while format readers and `Client` response helpers wrap stream `IOException`s in
  `ClientException`. See the Javadoc on `ClickHouseException` and its subclasses.

## Closeout checklist

- Run standard verification for the affected module (see "Setup and test commands") before treating a change as done. Do not hand off failing tests. If a check cannot run because the local environment lacks Docker, ClickHouse, or a required JDK, report what was skipped and why instead of replicating CI.
- Update `CHANGELOG.md` for user-facing changes: what the problem was, how it was fixed, and a link to the issue.
- Update `docs/features.md` when a `client-v2` or `jdbc-v2` feature is added, removed, or its behavior intentionally changes.
- In the final summary: state compatibility impact explicitly, describe any user-visible behavior
  change, and link the related issue (note that one should be created if it's missing).

## Review expectations

For review requests, follow `docs/ai-review.md` as the shared review standard across AI agents.

Before treating implementation work as done, self-review your own diff against `docs/ai-review.md` —
not only when a review is explicitly requested.

## Issue triage

To set, check, or explain the Priority of an issue, follow [`.claude/skills/issue-priority/SKILL.md`](.claude/skills/issue-priority/SKILL.md). It is the single source of truth for the priority rules.

To classify an issue (its impacts, its area, and its native classes), follow [`.claude/skills/issue-classification/SKILL.md`](.claude/skills/issue-classification/SKILL.md).

A vulnerability that is not public yet goes into a private security report (**Security** → **Report a vulnerability**), never into an issue or a pull request. The classification skill defines such a vulnerability, and the priority skill says how to handle the public issue.

## Optional nested AGENTS.md

If a module develops its own conventions, add a nested `AGENTS.md` inside that module.
The nearest `AGENTS.md` to the edited files should be treated as the most specific guidance.
