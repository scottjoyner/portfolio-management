"""Committed CI workflows must not contain unresolved merge conflict markers.

CI failure triage (``docs/CI_FAILURE_TRIAGE.md``) found two remote branches
whose ``.github/workflows/ci.yml`` still had conflict markers, so GitHub
created zero jobs for their runs. This guard reads workflow files from ``HEAD``
rather than the working tree: CI executes the committed copy, so a locally
"fixed" file must not hide a broken commit.
"""
from __future__ import annotations

import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW_PREFIX = ".github/workflows/"
CONFLICT_MARKERS = ("<<<<<<<", "=======", ">>>>>>>")


def _git(repo: Path, *args: str) -> str:
    """Run a read-only (or fixture-local) git command without touching config."""
    result = subprocess.run(
        ("git", *args), cwd=repo, capture_output=True, text=True, check=False
    )
    if result.returncode:
        raise AssertionError(
            f"git {' '.join(args)} failed in {repo}: {result.stderr.strip()}"
        )
    return result.stdout


def workflow_paths_at_head(repo: Path) -> tuple[str, ...]:
    """Return every workflow path tracked in HEAD, not the working tree."""
    output = _git(
        repo, "ls-tree", "-r", "--name-only", "-z", "HEAD", "--", WORKFLOW_PREFIX
    )
    return tuple(p for p in output.split("\0") if p.startswith(WORKFLOW_PREFIX))


def conflict_markers_at_head(repo: Path) -> dict[str, list[int]]:
    """Map each committed workflow path to its conflict-marker line numbers."""
    found: dict[str, list[int]] = {}
    for path in workflow_paths_at_head(repo):
        content = _git(repo, "show", f"HEAD:{path}")
        lines = [
            number
            for number, line in enumerate(content.splitlines(), start=1)
            if any(line.lstrip().startswith(marker) for marker in CONFLICT_MARKERS)
        ]
        if lines:
            found[path] = lines
    return found


def test_committed_workflows_have_no_conflict_markers() -> None:
    paths = workflow_paths_at_head(REPO_ROOT)
    assert paths, "no workflows found at HEAD; the guard is misconfigured"
    offenders = conflict_markers_at_head(REPO_ROOT)
    assert offenders == {}, (
        "unresolved conflict markers in committed workflows: "
        + ", ".join(f"{path}:{lines}" for path, lines in offenders.items())
    )


def test_detector_catches_committed_conflict_markers(tmp_path: Path) -> None:
    """Synthetic HEAD proves the detector fails on markers, not on clean YAML."""
    repo = tmp_path / "repo"
    workflows = repo / ".github" / "workflows"
    workflows.mkdir(parents=True)
    _git(repo, "init", "--quiet")

    def commit(message: str) -> None:
        _git(repo, "add", "-A")
        _git(
            repo,
            "-c", "user.name=Workflow Guard",
            "-c", "user.email=guard@example.invalid",
            "commit", "--quiet", "-m", message,
        )

    ci = workflows / "ci.yml"
    ci.write_text("name: clean\njobs: {}\n", encoding="utf-8")
    commit("clean workflow")
    assert conflict_markers_at_head(repo) == {}

    ci.write_text(
        "<<<<<<< HEAD\njobs: {}\n=======\njobs: {test: {}}\n>>>>>>> other\n",
        encoding="utf-8",
    )
    (workflows / "nested.yml").write_text(
        "jobs:\n    >>>>>>> other\n", encoding="utf-8"
    )
    commit("broken workflow")

    assert conflict_markers_at_head(repo) == {
        ".github/workflows/ci.yml": [1, 3, 5],
        ".github/workflows/nested.yml": [2],
    }

    # Working-tree edits cannot mask broken content that CI will actually run.
    ci.write_text("name: locally fixed\njobs: {}\n", encoding="utf-8")
    assert ".github/workflows/ci.yml" in conflict_markers_at_head(repo)
