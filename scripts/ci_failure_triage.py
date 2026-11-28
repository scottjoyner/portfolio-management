#!/usr/bin/env python3
"""Render a categorized Markdown report from live GitHub Actions runs.

Every row comes from ``gh run list`` and (optionally) ``gh api``; the script
never fabricates failures. When the GitHub CLI, authentication, or network is
unavailable it prints a clear diagnostic to stderr and exits with code 2.

Usage::

    python3 scripts/ci_failure_triage.py --limit 20
    python3 scripts/ci_failure_triage.py --repo owner/repo --output report.md

Exit codes: 0 = report generated, 2 = CI evidence could not be obtained.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

EXIT_NO_EVIDENCE = 2
CATEGORIES = ("lint", "test", "build", "deploy-validation", "other")

# First match wins. Order is deliberate: "deploy-validation" contains
# "validation", so it must be checked before the build rule.
RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "lint",
        (
            "lint",
            "ruff",
            "mypy",
            "flake8",
            "black",
            "typecheck",
            "type check",
            "format",
            "fail-open",
            "todo",
        ),
    ),
    (
        "deploy-validation",
        (
            "deploy",
            "runtime-state-guard",
            "release-readiness",
            "independent-review",
            "postgres-integration",
            "health-check",
            "migration",
            "smoke",
        ),
    ),
    ("build", ("build", "performance-gate", "validation")),
    (
        "test",
        (
            "test",
            "pytest",
            "python",
            "node-",
            "suite",
            "coverage",
            "inventory",
            "shard",
            "replay",
            "collection",
        ),
    ),
)

RUN_FIELDS = "databaseId,name,headBranch,headSha,event,status,conclusion,createdAt,url"


class NoEvidenceError(RuntimeError):
    """Raised when live CI evidence cannot be retrieved."""


def categorize(name: str) -> str:
    """Map a job/check name onto a triage group (or 'other')."""
    lowered = name.lower()
    for category, keywords in RULES:
        if any(keyword in lowered for keyword in keywords):
            return category
    return "other"


def run_gh(args: list[str]) -> str:
    """Run a gh subcommand, raising NoEvidenceError with a clear diagnostic."""
    if shutil.which("gh") is None:
        raise NoEvidenceError(
            "GitHub CLI ('gh') is not on PATH. Install it and run `gh auth login`."
        )
    try:
        proc = subprocess.run(
            ["gh", *args],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise NoEvidenceError(f"could not execute gh {' '.join(args)}: {exc}") from exc
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip() or "no diagnostic from gh"
        hint = ""
        lowered = detail.lower()
        if any(word in lowered for word in ("log in", "auth", "credential", "401")):
            hint = " Run `gh auth login` and retry."
        raise NoEvidenceError(f"gh {' '.join(args)} failed: {detail}.{hint}")
    return proc.stdout


def detect_repo() -> str:
    """Prefer GH_REPO, otherwise derive from the git origin remote."""
    explicit = os.environ.get("GH_REPO")
    if explicit:
        return explicit
    try:
        proc = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    if proc.returncode != 0:
        return ""
    url = proc.stdout.strip()
    marker = "github.com"
    if marker not in url:
        return ""
    tail = url.split(marker, 1)[1].lstrip(":/")
    if tail.startswith("git@"):
        tail = tail[4:]
    return tail.removesuffix(".git")


def fetch_runs(limit: int) -> list[dict[str, Any]]:
    """Fetch the most recent runs as JSON from the GitHub CLI."""
    raw = run_gh(["run", "list", "--limit", str(limit), "--json", RUN_FIELDS])
    try:
        runs = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise NoEvidenceError(f"gh run list returned invalid JSON: {exc}") from exc
    if not isinstance(runs, list):
        raise NoEvidenceError("gh run list returned an unexpected JSON shape")
    return runs


def fetch_failed_jobs(repo: str, run_id: int) -> tuple[list[dict[str, Any]], str | None]:
    """Return failed jobs (name + failed steps) and an optional note."""
    raw = run_gh(["api", f"repos/{repo}/actions/runs/{run_id}/jobs"])
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        return [], f"invalid job JSON: {exc}"
    jobs = payload.get("jobs", []) if isinstance(payload, dict) else []
    failed: list[dict[str, Any]] = []
    for job in jobs:
        if job.get("conclusion") != "failure":
            continue
        steps = [
            str(step.get("name", "unnamed step"))
            for step in job.get("steps", [])
            if step.get("conclusion") == "failure"
        ]
        failed.append({"name": str(job.get("name", "unnamed job")), "steps": steps})
    if not jobs:
        return [], "no jobs were created (likely a workflow parse/validation failure)"
    return failed, None


def render(
    runs: list[dict[str, Any]],
    repo: str,
    limit: int,
    enrich: bool,
    max_enrich: int,
) -> str:
    """Render the Markdown report from fetched run data."""
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    failures = [run for run in runs if run.get("conclusion") == "failure"]

    # Job-level detail drives categorization when available; workflow names
    # alone (e.g. "Trading Strategies CI") do not identify a check group.
    details: dict[int, tuple[list[dict[str, Any]], str | None, str | None]] = {}
    if enrich and failures:
        enriched_with_jobs = 0
        attempts = 0
        attempt_limit = max(max_enrich * 3, 6)
        for run in failures:
            if enriched_with_jobs >= max_enrich or attempts >= attempt_limit:
                break
            attempts += 1
            run_id = int(run.get("databaseId"))
            try:
                jobs, note = fetch_failed_jobs(repo, run_id)
                details[run_id] = (jobs, note, None)
            except NoEvidenceError as exc:
                details[run_id] = ([], None, str(exc))
            if jobs:
                enriched_with_jobs += 1

    def categories_for(run: dict[str, Any]) -> list[str]:
        run_id = int(run.get("databaseId"))
        entry = details.get(run_id)
        if entry and entry[0]:
            return list(dict.fromkeys(categorize(job["name"]) for job in entry[0]))
        fallback = categorize(str(run.get("name", "")))
        if fallback == "other" and entry and entry[1] and "no jobs" in entry[1]:
            return ["other (workflow parse)"]
        return [fallback]

    counts: Counter[str] = Counter()
    for run in failures:
        for category in dict.fromkeys(categories_for(run)):
            counts[category.split(" (")[0]] += 1

    lines: list[str] = [
        "# CI failure triage (generated)",
        "",
        f"- Generated (UTC): `{generated}`",
        f"- Repository: `{repo or 'unknown'}`",
        f"- Evidence: `gh run list --limit {limit} --json {RUN_FIELDS}` "
        "(live GitHub data; nothing is synthesized)",
        f"- Runs inspected: {len(runs)}; failing: {len(failures)}",
        "",
        "## Failures by category",
        "",
        "| Category | Failing runs |",
        "|---|---:|",
    ]
    for category in CATEGORIES:
        lines.append(f"| {category} | {counts[category]} |")
    for category in sorted(set(counts) - set(CATEGORIES)):
        lines.append(f"| {category} | {counts[category]} |")

    lines += [
        "",
        "## Run detail (newest first)",
        "",
        "| Category | Check / workflow | Conclusion | Branch | Created (UTC) | Run |",
        "|---|---|---|---|---|---|",
    ]
    for run in runs:
        name = str(run.get("name", "unnamed"))
        category = ", ".join(categories_for(run))
        conclusion = str(run.get("conclusion") or run.get("status") or "unknown")
        branch = str(run.get("headBranch") or "-")
        created = str(run.get("createdAt") or "-")
        url = str(run.get("url") or "")
        run_cell = (
            f"[#{run.get('databaseId')}]({url})" if url else str(run.get("databaseId"))
        )
        lines.append(
            f"| {category} | `{name}` | {conclusion} | `{branch}` | {created} "
            f"| {run_cell} |"
        )

    if enrich and failures:
        lines += ["", "## Failed checks detail", ""]
        for run in failures:
            run_id = int(run.get("databaseId"))
            if run_id not in details:
                continue
            name = str(run.get("name", "unnamed"))
            lines.append(f"### `{name}` — run #{run_id} ({', '.join(categories_for(run))})")
            lines.append("")
            entry = details.get(run_id)
            if entry is None:
                lines.append("- Job detail skipped (enable enrichment).")
            elif entry[2]:
                lines.append(f"- Job detail unavailable: {entry[2]}")
            else:
                jobs, note, _ = entry
                if note:
                    lines.append(f"- {note}")
                for job in jobs:
                    detail = f"- `{job['name']}` — {categorize(job['name'])}"
                    if job["steps"]:
                        detail += "; failed step(s): " + ", ".join(
                            f"`{step}`" for step in job["steps"]
                        )
                    lines.append(detail)
                if not jobs and not note:
                    lines.append("- No failing jobs reported for this run.")
            lines.append("")

    refresh_cmd = (
        f"python3 scripts/ci_failure_triage.py --limit {limit}"
        + (" --no-enrich" if not enrich else "")
    )
    lines += [
        "## Refresh",
        "",
        "```bash",
        refresh_cmd,
        "```",
        "",
        "Use `gh run view <run-id>` and the job log URL from the run page for "
        "step-level root causes. This report intentionally leaves broken "
        "checks marked as failures.",
        "",
    ]
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--limit", type=int, default=20, help="number of recent runs (default: 20)"
    )
    parser.add_argument("--repo", default="", help="OWNER/REPO (default: git origin or GH_REPO)")
    parser.add_argument("--output", default="", help="write Markdown to this file instead of stdout")
    parser.add_argument("--no-enrich", action="store_true", help="skip per-run job/step detail")
    parser.add_argument(
        "--max-enrich",
        type=int,
        default=3,
        help="maximum number of failing runs enriched with job detail (default: 3)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.limit < 1:
        print("ci_failure_triage: --limit must be >= 1", file=sys.stderr)
        return EXIT_NO_EVIDENCE
    repo = args.repo or detect_repo()
    if not repo:
        print(
            "ci_failure_triage: cannot determine repository; pass --repo OWNER/REPO "
            "or set GH_REPO",
            file=sys.stderr,
        )
        return EXIT_NO_EVIDENCE
    try:
        runs = fetch_runs(args.limit)
        report = render(
            runs,
            repo,
            args.limit,
            enrich=not args.no_enrich,
            max_enrich=max(0, args.max_enrich),
        )
    except NoEvidenceError as exc:
        print(f"ci_failure_triage: cannot obtain CI evidence: {exc}", file=sys.stderr)
        return EXIT_NO_EVIDENCE

    if args.output:
        target = Path(args.output)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(report, encoding="utf-8")
        print(f"Wrote {target}", file=sys.stderr)
    else:
        sys.stdout.write(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
