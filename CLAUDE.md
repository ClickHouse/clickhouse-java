# Claude Instructions

Follow `AGENTS.md` for repository-wide guidance.

## Execution guardrails

- Stay focused on the requested task. Limit exploration to the affected module, touched files, and direct callers.
- **No unrequested or result-forcing refactoring:** do not refactor nearby code, alter existing contracts or tests, or invent workarounds to force a desired result. If a clean solution requires refactoring, stop and ask first.
- Use light verification while working (targeted compile or single test class) and standard module verification once implementation is done.
- Do not replicate the CI environment locally (no toolchain, JDK, or Docker setup, multi-version or cluster matrices, or full-repo builds). If a local check cannot run, report what was skipped and why.

When asked to review code, pull requests, commits, or diffs, follow `docs/ai-review.md`.

When review work touches `client-v2` or `jdbc-v2`, use `docs/features.md` as a compatibility contract.
