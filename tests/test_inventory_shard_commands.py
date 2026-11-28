"""Guard the Full Python Test Inventory command contract.

The workflow matrix, the shell commands it runs and the shard arithmetic in
``scripts/run-isolated-coverage-inventory.py`` have to agree. A drift in any of
them silently drops generated test files from CI, so keep this guard next to
the maintained suite rather than only in the workflow itself.
"""

from __future__ import annotations

import importlib.util
import shlex
import subprocess
import sys
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[1]
WORKFLOW = REPO / ".github" / "workflows" / "full-python-test-inventory.yml"
RUNNER = REPO / "scripts" / "run-isolated-coverage-inventory.py"


def _workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _shards(workflow: dict) -> list[int]:
    shards = workflow["jobs"]["coverage-python-inventory"]["strategy"]["matrix"]["shard"]
    assert shards == list(range(len(shards))), "shard matrix must be contiguous from 0"
    return shards


def _runner_module():
    spec = importlib.util.spec_from_file_location("isolated_coverage_inventory", RUNNER)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def _assert_valid_shell(command: str) -> None:
    completed = subprocess.run(
        ["bash", "-n"], input=command, text=True, capture_output=True, check=False
    )
    assert completed.returncode == 0, completed.stderr


def test_inventory_commands_are_syntactically_valid():
    workflow = _workflow()
    shards = _shards(workflow)
    coverage_job = workflow["jobs"]["coverage-python-inventory"]
    commands = [step["run"] for step in coverage_job["steps"] if "run" in step]
    shard_command = next(command for command in commands if "--shard-index" in command)
    assert "${{ matrix.shard }}" in shard_command
    assert "--shard-total" in shard_command

    substituted = shard_command.replace("${{ matrix.shard }}", str(shards[0]))
    _assert_valid_shell(substituted)
    argv = shlex.split(substituted)
    assert argv[argv.index("--shard-total") + 1] == str(len(shards))

    # A full collect-only pass is expensive; --help proves the CLI contract
    # without running pytest, and is enough to catch removed/renamed flags.
    help_check = subprocess.run(
        [sys.executable, str(RUNNER), "--help"],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert help_check.returncode == 0, help_check.stderr
    for flag in ("--shard-index", "--shard-total", "--collect-only"):
        assert flag in help_check.stdout

    maintained_job = workflow["jobs"]["maintained-python-inventory"]
    for command in [step["run"] for step in maintained_job["steps"] if "run" in step]:
        _assert_valid_shell(command)


def test_shards_partition_the_collected_suite():
    workflow = _workflow()
    shards = _shards(workflow)
    runner = _runner_module()
    groups = runner._discover_groups(REPO / "tests" / "coverage")
    assert groups, "no generated coverage tests discovered"
    targets = [str(path.relative_to(REPO)) for _, path in groups]
    assignments = [
        {
            str(path.relative_to(REPO))
            for index, (_, path) in enumerate(groups)
            if index % len(shards) == shard
        }
        for shard in shards
    ]

    # No gaps: every collected file belongs to a shard. No overlaps: a file is
    # never executed twice, and therefore never counted twice in the inventory.
    assert set().union(*assignments) == set(targets)
    assert sum(len(assignment) for assignment in assignments) == len(targets)
    for left, first in enumerate(assignments):
        for right, second in enumerate(assignments):
            if left != right:
                assert not first & second, f"shards {left} and {right} overlap"


def test_generated_apps_directory_does_not_shadow_canonical_package():
    # An empty __init__.py turns this generated test directory into a regular
    # top-level `apps` package under pytest --import-mode=importlib, shadowing
    # the repo's `apps.paper_exchange` compatibility re-export.
    assert not (REPO / "tests" / "coverage" / "apps" / "__init__.py").exists()
