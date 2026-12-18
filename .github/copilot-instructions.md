# Copilot Instructions for `clickhouse-java`

Follow `AGENTS.md` for repository-wide implementation, scope, and verification guidance. Shared review instructions live in `docs/ai-review.md`.

Keep implementation and review guidance here short and conservative:

- stay focused on the requested task and limit exploration to the affected module and direct callers
- do not refactor unrelated code, alter existing contracts or tests, or invent workarounds to force a desired result; if a clean solution requires refactoring, stop and ask first
- use light targeted checks while working and standard module verification when done; do not replicate the CI environment locally
- check for breaking changes before suggesting refactors or cleanup
- treat public API consistency and user-visible behavior stability as top priorities
- call out changes to signatures, defaults, parsing, serialization, type mappings, and JDBC or R2DBC semantics as high risk
- treat `BinaryStreamReader` as a fast path with minimal conversion; Java type mapping is not final, and nested reads (`Array`, `Map`, `Tuple`, `Nested`, `Dynamic`, `Variant`) must stay consistent with the primitive read
- prefer the smallest safe change and focused tests for compatibility-sensitive behavior

Use `AGENTS.md` for build and verification rules, and `docs/ai-review.md` for the full review workflow, compatibility checklist, and response structure.
