#!/usr/bin/env python3
"""Dispatch Tableau TDVT and mirror its result. Used by nightly.yml and release.yml."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

TDVT_REPO = "ClickHouse/clickhouse-tableau-tdvt"
WORKFLOW = "tableau-tdvt.yml"
POLL_ATTEMPTS = 24
POLL_INTERVAL_SEC = 15
WATCH_INTERVAL_SEC = 30
CREATED_FILTER_SKEW_SEC = 120
GH_ATTEMPTS = 5
GH_RETRY_DELAY_SEC = 10
# Below the job's timeout-minutes (150) in nightly.yml and release.yml.
WAIT_TIMEOUT_SEC = 140 * 60


def fail(message: str) -> None:
    print(f"::error::{message}", file=sys.stderr)
    sys.exit(1)


def gh_json(*args: str) -> dict | list:
    # Read-only calls, so a retry is safe: one GitHub API error (e.g. HTTP 502) must not end the step.
    for attempt in range(1, GH_ATTEMPTS + 1):
        result = subprocess.run(["gh", *args], capture_output=True, text=True)
        if result.returncode == 0:
            return json.loads(result.stdout)
        error = result.stderr.strip()
        if attempt < GH_ATTEMPTS:
            delay = GH_RETRY_DELAY_SEC * 2 ** (attempt - 1)
            print(
                f"gh {' '.join(args)} failed (attempt {attempt}/{GH_ATTEMPTS}), retry in {delay}s: {error}",
                file=sys.stderr,
            )
            time.sleep(delay)
    fail(f"gh {' '.join(args)} failed after {GH_ATTEMPTS} attempts: {error}")


def gh_api_call(path: str, *fields: str) -> None:
    args = ["gh", "api", path]
    for field in fields:
        flag = "-F" if field.startswith("client_payload[") else "-f"
        args.extend([flag, field])
    subprocess.run(args, check=True)


def latest_run_id(repo: str) -> int:
    data = gh_json(
        "api",
        f"repos/{repo}/actions/workflows/{WORKFLOW}/runs?event=repository_dispatch&per_page=1",
    )
    runs = data.get("workflow_runs", [])
    return runs[0]["id"] if runs else 0


def list_runs(repo: str, created_since: str) -> list[dict]:
    data = gh_json(
        "api",
        f"repos/{repo}/actions/workflows/{WORKFLOW}/runs"
        f"?event=repository_dispatch&created=>={created_since}&per_page=20",
    )
    return data.get("workflow_runs", [])


def title_has_correlation(display_title: str, correlation_id: str) -> bool:
    # TDVT run-name: "... [corr:{correlation_id}]" — match the bracketed token exactly.
    return f"[corr:{correlation_id}]" in display_title


def find_run_id(runs: list[dict], threshold: int, correlation_id: str) -> int | None:
    matches = [
        run
        for run in runs
        if run.get("id", 0) > threshold
        and title_has_correlation(run.get("display_title", ""), correlation_id)
    ]
    return matches[0]["id"] if len(matches) == 1 else None


def wait_for_run(repo: str, run_id: int, run_url: str, deadline: float) -> dict:
    # `gh run watch` also stops when one of its API calls fails, so only the status of the run
    # tells that the run is complete.
    while True:
        info = gh_json("run", "view", str(run_id), "--repo", repo, "--json", "status,conclusion,jobs")
        if info.get("status") == "completed":
            return info
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            fail(f"TDVT run did not complete within {WAIT_TIMEOUT_SEC // 60} minutes of the dispatch - {run_url}")
        try:
            watch = subprocess.run(
                ["gh", "run", "watch", str(run_id), "--repo", repo, "--interval", str(WATCH_INTERVAL_SEC)],
                check=False,
                timeout=remaining,
            )
        except subprocess.TimeoutExpired:
            continue
        if watch.returncode != 0:
            time.sleep(WATCH_INTERVAL_SEC)


def write_summary(version: str, run_url: str, info: dict) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    lines = [
        f"## Tableau TDVT - clickhouse-jdbc `{version}`",
        "",
        f"[Full TDVT run]({run_url})",
        "",
        f"**Conclusion: {info.get('conclusion', '')}**",
        "",
        "| Job | Result |",
        "|---|---|",
    ]
    for job in info.get("jobs", []):
        result = job.get("conclusion") or job.get("status") or ""
        lines.append(f"| {job.get('name', '')} | {result} |")
    with open(path, "a", encoding="utf-8") as summary:
        summary.write("\n".join(lines) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event-type", required=True, choices=("jdbc-snapshot", "jdbc-release"))
    parser.add_argument("--version", required=True)
    parser.add_argument("--correlation-id", required=True)
    parser.add_argument("--tdvt-repo", default=TDVT_REPO)
    args = parser.parse_args()

    if not os.environ.get("GH_TOKEN"):
        fail("GH_TOKEN is required")

    print(
        f"Dispatching TDVT for clickhouse-jdbc {args.version} "
        f"(correlation: {args.correlation_id})"
    )

    deadline = time.monotonic() + WAIT_TIMEOUT_SEC
    prev_id = latest_run_id(args.tdvt_repo)
    created_since = (
        datetime.now(timezone.utc) - timedelta(seconds=CREATED_FILTER_SKEW_SEC)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")
    gh_api_call(
        f"repos/{args.tdvt_repo}/dispatches",
        f"event_type={args.event_type}",
        f"client_payload[jdbc_version]={args.version}",
        f"client_payload[correlation_id]={args.correlation_id}",
    )

    run_id = None
    for _ in range(POLL_ATTEMPTS):
        run_id = find_run_id(list_runs(args.tdvt_repo, created_since), prev_id, args.correlation_id)
        if run_id is not None:
            break
        time.sleep(POLL_INTERVAL_SEC)

    if run_id is None:
        fail(f"TDVT run for correlation id '{args.correlation_id}' did not appear after dispatch")

    run_url = f"https://github.com/{args.tdvt_repo}/actions/runs/{run_id}"
    print(f"TDVT run: {run_url}")

    info = wait_for_run(args.tdvt_repo, run_id, run_url, deadline)
    conclusion = info.get("conclusion") or ""
    print(f"TDVT concluded: {conclusion}")
    write_summary(args.version, run_url, info)

    if conclusion != "success":
        fail(f"Tableau TDVT did not pass (conclusion: {conclusion}) - {run_url}")


if __name__ == "__main__":
    main()
