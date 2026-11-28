"""The supervisor's children must start cleanly.

`run_production.py` is what systemd runs. It spawns each child with a fixed
argument list and restarts any child that exits. That combination makes an
argument the script rejects, or a startup precondition the supervised
environment cannot satisfy, into a crash-loop -- not a visible error.

Two real examples this prevents:

  * `dashboard_server.py` refused to start without DASHBOARD_OPERATOR_TOKEN.
    `run_production.py` does not inherit the operator's shell environment, so
    the dashboard died on every service restart even though starting it by hand
    worked.
  * `run_trader_v4.py --help` raised ValueError: unsupported format character
    '/', because argparse expands `help=` text with %-formatting and one string
    contained a bare `25%/50%/75%/90%`.

Neither is a functional bug in the trading logic. Both mean the documented way to
run the system does not work.
"""
from __future__ import annotations

import ast
import atexit
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from coinbase.src import trader_host_guard

REPO_ROOT = Path(__file__).resolve().parents[1]
SUPERVISOR = REPO_ROOT / "run_production.py"

# Entry points the docs tell operators to run. `--help` must work on all of them.
OPERATOR_ENTRY_POINTS = (
    "trading_system/apps/worker/unified_market_daemon.py",
    "trading_system/ui/dashboard_server.py",
    "coinbase/src/run_trader_v4.py",
    "coinbase/src/run_trader_v2.py",
    "scripts/hermes_agent_watch.py",
    "approval_server.py",
    "portfolio_optimizer.py",
)

MIN_HELP_TIMEOUT_S = 90


def supervised_children() -> dict[str, dict]:
    """Extract {name: {script, args}} from the PROCESSES table.

    Parsed rather than imported because importing run_production.py creates log
    directories and pidfile paths as a side effect.
    """
    tree = ast.parse(SUPERVISOR.read_text(encoding="utf-8"))
    table = None
    for node in ast.walk(tree):
        targets = []
        if isinstance(node, ast.Assign):
            targets = list(node.targets)
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
        if any(isinstance(t, ast.Name) and t.id == "PROCESSES" for t in targets):
            table = node.value
            break
    if table is None:
        raise AssertionError("run_production.py no longer defines PROCESSES")

    children: dict[str, dict] = {}
    for key, value in zip(table.keys, table.values):
        entry = {}
        for field_key, field_value in zip(value.keys, value.values):
            if not isinstance(field_key, ast.Constant):
                continue
            if field_key.value == "script":
                entry["script"] = ast.literal_eval(field_value)
            elif field_key.value == "args":
                entry["args"] = [ast.literal_eval(e) for e in field_value.elts]
        if "script" in entry:
            children[ast.literal_eval(key)] = entry
    return children


def _scratch_dir(prefix: str, *, directory: str | Path | None = None) -> Path:
    """A disposable directory, removed when the test process exits."""
    path = Path(tempfile.mkdtemp(prefix=prefix, dir=directory))
    atexit.register(shutil.rmtree, path, ignore_errors=True)
    return path


def _is_guard_compatible_directory(path: Path) -> bool:
    """Does the trader's own guard accept a lock file in this directory?

    ``trader_host_guard`` deliberately refuses mounts that are not local ext4.
    ``tempfile`` usually lands on tmpfs in containers and on developer machines
    with an encrypted or overlay home, so a scratch lock path is not enough to
    make the ``--help`` probe hermetic: the guard fails closed *before* argparse
    runs. Ask the production predicate itself instead of guessing from
    ``stat -f`` or from the OS name.
    """
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return False
    try:
        return trader_host_guard._is_local_ext4(fd)
    finally:
        os.close(fd)


def _writer_lock_scratch() -> Path | None:
    """A disposable directory whose filesystem passes the writer-lock guard.

    CI checkouts are ext4, so the first (``tempfile``) candidate is normally
    chosen and behaviour is unchanged. On hosts where ``/tmp`` is tmpfs the
    checkout is used instead; it is a scratch *subdirectory* of the checkout,
    removed at exit, and never a path the trader or an operator would use.
    Returns ``None`` only if no candidate qualifies, so the caller can skip
    just the filesystem-specific assertion with an explicit reason.
    """
    for directory in (None, REPO_ROOT):
        candidate = _scratch_dir("supervisor-contract-lock-", directory=directory)
        if _is_guard_compatible_directory(candidate):
            return candidate
    return None


def _clean_env() -> tuple[dict, Path | None]:
    """An environment resembling the systemd unit's, not the operator's shell.

    The unit sets only HOME and PATH, so nothing an operator exported in their
    shell -- including secrets -- is present. Anything a supervised child needs
    at startup must be provisionable without it.

    Two extra variables are added purely for test isolation. Both entry points
    below are spawned as subprocesses, which no in-process monkeypatching can
    reach, so without these they operate on the live deployment:

    * ``TRADING_DATA_DIR`` — otherwise the child resolves the repo's real
      ``data/`` and can read or overwrite operator state.
    * ``TRADER_LOCK_PATH`` — ``run_trader_v4.py`` takes a single-writer lock
      before argparse runs, so ``--help`` fails with
      ``HostGuardError: another trader process already holds writer lock`` any
      time a trader is actually running. That is correct production behaviour
      and a broken test, not a broken entry point. The lock file must also be
      on a local ext4 mount for the guard to engage, so it is placed in a
      scratch directory validated by the guard's own predicate (``None`` when
      the host offers no such filesystem).

    These are test-only overrides and are deliberately not described as unit
    variables; the docstring above still describes the real unit.
    """
    env = {"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": os.environ.get("HOME", "/tmp")}
    env["PYTHONPATH"] = f"{REPO_ROOT}{os.pathsep}{REPO_ROOT / 'trading_system'}"
    scratch = _scratch_dir("supervisor-contract-")
    env["TRADING_DATA_DIR"] = str(scratch / "data")
    lock_dir = _writer_lock_scratch()
    lock_path = (lock_dir / "trader-v4.lock") if lock_dir is not None else None
    env["TRADER_LOCK_PATH"] = str(lock_path) if lock_path is not None else ""
    return env, lock_path


class TestSupervisedChildrenAreReal(unittest.TestCase):
    def test_processes_table_is_not_empty(self):
        self.assertTrue(supervised_children(), "no supervised children were parsed")

    def test_every_supervised_script_exists(self):
        for name, entry in supervised_children().items():
            with self.subTest(child=name):
                script = REPO_ROOT / entry["script"]
                self.assertTrue(
                    script.is_file(),
                    f"{name} is configured to run {entry['script']}, which does not exist; "
                    "the supervisor would restart-loop on exit 2",
                )


class TestArgparseConfigurationIsSound(unittest.TestCase):
    """argparse expands `help=` with %-formatting, so a bare % crashes it."""

    def test_help_works_for_every_operator_entry_point(self):
        for script in OPERATOR_ENTRY_POINTS:
            with self.subTest(script=script):
                env, lock_path = _clean_env()
                if script == "coinbase/src/run_trader_v4.py" and lock_path is None:
                    self.skipTest(
                        "no local ext4 mount is available for the trader writer lock; "
                        "the guard correctly fails closed before argparse, so --help "
                        "cannot be probed on this filesystem"
                    )
                result = subprocess.run(
                    [sys.executable, str(REPO_ROOT / script), "--help"],
                    capture_output=True, text=True, timeout=MIN_HELP_TIMEOUT_S,
                    cwd=REPO_ROOT, env=env,
                )
                self.assertEqual(
                    result.returncode, 0,
                    f"{script} --help failed: {result.stderr.strip()[-500:]}",
                )
                self.assertTrue(result.stdout.strip(), f"{script} --help printed nothing")

                if script == "coinbase/src/run_trader_v4.py" and lock_path is not None:
                    # The trader takes its single-writer lock *before* argparse.
                    # A passing --help therefore also proves the guard ran and
                    # recorded its owner; a bypassed guard would leave no file.
                    self.assertTrue(
                        lock_path.is_file(),
                        f"{script} --help did not take the writer lock at {lock_path}",
                    )
                    record = json.loads(lock_path.read_text(encoding="utf-8"))
                    self.assertIsInstance(record.get("pid"), int)
                    self.assertGreater(record["pid"], 0)

    def test_no_help_string_contains_a_bare_percent(self):
        """Catches the bug statically, so it cannot reappear unnoticed."""
        offenders = []
        for script in OPERATOR_ENTRY_POINTS:
            tree = ast.parse((REPO_ROOT / script).read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                func = node.func
                if not (isinstance(func, ast.Attribute) and func.attr == "add_argument"):
                    continue
                for keyword in node.keywords:
                    if keyword.arg != "help" or not isinstance(keyword.value, ast.Constant):
                        continue
                    text = keyword.value.value
                    if not isinstance(text, str):
                        continue
                    index = 0
                    while index < len(text):
                        if text[index] == "%":
                            if text[index:index + 2] == "%%":
                                index += 2
                                continue
                            if text[index:index + 2] == "%(":
                                index += 2
                                continue
                            offenders.append(f"{script}: {text!r}")
                            break
                        index += 1
        self.assertEqual(offenders, [], "bare % in a help= string breaks argparse expansion")


class TestSupervisedStartupPreconditions(unittest.TestCase):
    def test_dashboard_starts_without_an_operator_shell_environment(self):
        """The crash-loop the auto-provisioned token exists to prevent.

        Asserted on the resolution helper rather than by binding a port, so it is
        deterministic and does not need a free port in CI.
        """
        code = (
            "import sys; sys.path[:0]=[%r,%r];"
            "import trading_system.ui.dashboard_server as ds;"
            "import os; os.environ.pop('DASHBOARD_OPERATOR_TOKEN', None);"
            "token=ds.operator_token();"
            "assert len(token)>=ds.MIN_OPERATOR_TOKEN_LEN, 'token too short: %%r' %% len(token);"
            "assert ds.operator_token()==token, 'token not stable across calls';"
            "print('ok')"
        ) % (str(REPO_ROOT), str(REPO_ROOT / "trading_system"))
        result = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True, text=True, timeout=MIN_HELP_TIMEOUT_S,
            cwd=REPO_ROOT, env=_clean_env()[0],
        )
        self.assertEqual(result.returncode, 0, result.stderr.strip()[-500:])
        self.assertIn("ok", result.stdout)


if __name__ == "__main__":
    unittest.main()

class TestTraderTestSuiteCannotDeleteOperatorData(unittest.TestCase):
    """tests/coverage/coinbase/test_run_trader_v4.py destroyed real state.

    Its setUp and tearDown globbed `data/<name>.json*` for anything ending in
    state.json. In a live checkout that matches every sibling sharing the prefix:
    .bak, .bak2, .bak3, .pre-repair.*, .reconcile-audit.*. Running the suite
    deleted a 98KB paper-trading ledger and all four of its backups, with no way
    to recover them. The files were gitignored and nothing else referenced them.

    Deleting a user's trading history is not an acceptable side effect of a unit
    test, so the deletion set is now an explicit list and this pins it.
    """
    SUITE = REPO_ROOT / "tests" / "coverage" / "coinbase" / "test_run_trader_v4.py"

    def _paths(self):
        import importlib.util
        import logging

        spec = importlib.util.spec_from_file_location("v4suite", self.SUITE)
        module = importlib.util.module_from_spec(spec)
        # The audited coverage suite calls logging.disable(logging.CRITICAL) at
        # import time and never restores it. Importing it here leaked that into
        # the rest of the pytest session, so every later
        # assertLogs("optimizer", level="WARNING") saw no WARNING records --
        # the five optimizer degradation/bracket-skip failures in python-critical.
        # Production logging was correct; the test import was the defect.
        disabled_before = logging.root.manager.disable
        try:
            spec.loader.exec_module(module)
        finally:
            logging.disable(disabled_before)
        return module, module._state_paths_to_clear(REPO_ROOT)

    def test_importing_the_audited_suite_does_not_disable_logging(self):
        """The audit must not silence logging for unrelated tests that follow.

        Regression for the optimizer WARNING assertions: importing the suite
        under audit used to call logging.disable(CRITICAL) and leave it set for
        the whole session, making correct WARNING logs invisible to assertLogs.
        """
        import logging

        before = logging.root.manager.disable
        try:
            self._paths()
            self.assertEqual(
                logging.root.manager.disable, before,
                "audit imports must restore global logging state",
            )
        finally:
            logging.disable(before)

    def test_deletion_set_never_contains_a_backup(self):
        module, paths = self._paths()
        forbidden = (".bak", "pre-repair", "reconcile-audit", ".tmp.")
        offenders = [p.name for p in paths if any(t in p.name for t in forbidden)]
        self.assertEqual(
            offenders, [],
            "the suite must not be able to delete backups or audit files",
        )

    def test_deletion_set_is_explicit_and_contained(self):
        module, paths = self._paths()
        for path in paths:
            with self.subTest(path=path.name):
                self.assertEqual(
                    path.parent.resolve(), (REPO_ROOT / "data").resolve(),
                    "the suite may only delete inside the repository's data dir",
                )
                self.assertFalse(
                    path.is_dir(), "it must never delete a directory"
                )

    def test_no_glob_in_the_suite_can_match_a_backup(self):
        """Checked against the AST, not the text.

        A text search also matches the prose that documents this defect, which
        makes the check report the explanation as the bug.
        """
        import ast

        tree = ast.parse(self.SUITE.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            if node.func.attr != "glob" or not node.args:
                continue
            argument = node.args[0]
            pattern = argument.value if isinstance(argument, ast.Constant) else None
            with self.subTest(line=node.lineno, pattern=pattern):
                self.assertIsNotNone(pattern, "glob argument must be a literal so it can be audited")
                if pattern and pattern.endswith("state.json*"):
                    self.fail(
                        f"line {node.lineno}: glob({pattern!r}) also matches .bak, .bak2, .bak3, "
                        ".pre-repair.* and .reconcile-audit.* -- this is what destroyed the ledger"
                    )


class TestNoCoverageSuiteDeletesByWildcard(unittest.TestCase):
    """The trader-ledger loss was not confined to one file.

    test_run_trader_v4_extra.py carried its own copy of the same
    `glob("paper_trader_v4_state.json*")` cleanup. Fixing only the file the
    incident was noticed in would have left the identical bug one file away, so
    scan the whole coverage tree instead of trusting that one file stays fixed.
    """
    COVERAGE = REPO_ROOT / "tests" / "coverage"

    def test_no_coverage_suite_globs_a_wildcard_over_state_files(self):
        import ast

        offenders = []
        for path in sorted(self.COVERAGE.rglob("*.py")):
            try:
                tree = ast.parse(path.read_text(encoding="utf-8"))
            except (OSError, SyntaxError):
                continue
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                    continue
                if node.func.attr != "glob" or not node.args:
                    continue
                argument = node.args[0]
                pattern = argument.value if isinstance(argument, ast.Constant) else None
                if pattern and pattern.endswith("state.json*"):
                    offenders.append(f"{path.relative_to(REPO_ROOT)}:{node.lineno} {pattern}")
        self.assertEqual(
            offenders, [],
            "a glob ending in state.json* also deletes .bak/.bak2/.bak3/"
            ".pre-repair-*/.reconcile-audit-*",
        )

    def test_no_coverage_suite_unlinks_anything_it_found_by_globbing(self):
        """Catch the dangerous shape directly: glob, then unlink the result.

        Checking unlink() arguments statically turns out to be the wrong tool.
        os.unlink(fd.name) on a NamedTemporaryFile(delete=False) is safe, and
        rejecting it would be a false positive that trains people to ignore the
        check. What actually destroyed the ledger was the *combination* -- a name
        bound from glob(), then unlink() called on it -- and that is checkable
        per function, so check that and nothing broader.
        """
        import ast

        offenders = []
        for path in sorted(self.COVERAGE.rglob("*.py")):
            try:
                tree = ast.parse(path.read_text(encoding="utf-8"))
            except (OSError, SyntaxError):
                continue
            for func in [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]:
                globbed = set()
                for node in ast.walk(func):
                    if (isinstance(node, ast.Assign)
                            and isinstance(node.value, ast.Call)
                            and isinstance(node.value.func, ast.Attribute)
                            and node.value.func.attr == "glob"):
                        for target in node.targets:
                            if isinstance(target, ast.Name):
                                globbed.add(target.id)
                    if (isinstance(node, ast.Call)
                            and isinstance(node.func, ast.Attribute)
                            and node.func.attr == "unlink"
                            and node.args
                            and isinstance(node.args[0], ast.Name)
                            and node.args[0].id in globbed):
                        offenders.append(
                            f"{path.relative_to(REPO_ROOT)}:{node.lineno} "
                            f"unlinks {node.args[0].id!r}, which came from glob()"
                        )
        self.assertEqual(offenders, [])


# ── status names the tree it is describing ──────────────────────────────────
#
# `status` derives everything from pidfiles and logs under ROOT, and ROOT
# defaults to the script's own directory. Run from a git worktree or a copy, it
# answers about *that* directory while looking exactly like an answer about the
# deployment -- and "every child STOPPED" reads identically to a dead stack.
# That misreading happened during development of the dashboard work and briefly
# looked like a production outage.


def test_status_prints_the_tree_it_describes(tmp_path, monkeypatch, capsys):
    import run_production as rp

    monkeypatch.setattr(rp, "ROOT", tmp_path)
    monkeypatch.setattr(rp, "_pidfile_path", lambda: tmp_path / "absent.pid")
    monkeypatch.setattr(rp, "PROCESSES", {})
    monkeypatch.setattr(rp, "_supervisors_elsewhere", lambda: [])

    rp.status()
    out = capsys.readouterr().out
    assert f"Tree: {tmp_path}" in out, (
        "status must say which tree it is describing, or the answer is "
        "ambiguous between this checkout and the deployment"
    )


def test_status_points_at_a_supervisor_running_elsewhere(tmp_path, monkeypatch, capsys):
    import run_production as rp

    monkeypatch.setattr(rp, "ROOT", tmp_path)
    monkeypatch.setattr(rp, "_pidfile_path", lambda: tmp_path / "absent.pid")
    monkeypatch.setattr(rp, "PROCESSES", {})
    monkeypatch.setattr(rp, "_supervisors_elsewhere",
                        lambda: [(4257, "/srv/portfolio-management")])

    rp.status()
    out = capsys.readouterr().out
    assert "no supervisor, but one is running elsewhere" in out, out
    assert "/srv/portfolio-management" in out, (
        "it must name the tree that *is* supervised, not just that one exists"
    )
    assert str(tmp_path) in out


def test_status_says_nothing_extra_when_this_tree_is_the_deployment(
    tmp_path, monkeypatch, capsys
):
    import run_production as rp

    monkeypatch.setattr(rp, "ROOT", tmp_path)
    pidfile = tmp_path / "supervisor.pid"
    pidfile.write_text(str(os.getpid()))
    monkeypatch.setattr(rp, "_pidfile_path", lambda: pidfile)
    monkeypatch.setattr(rp, "PROCESSES", {})

    rp.status()
    out = capsys.readouterr().out
    assert "Tree:" in out
    # The normal case must stay quiet: an operator reading a healthy deployment
    # should not have to scroll past a warning about a problem that is not there.
    assert "NOTE:" not in out, out


def test_supervisor_scan_matches_an_argument_not_a_substring():
    import run_production as rp

    def argv(*args):
        return b"\0".join(a.encode() for a in args) + b"\0"

    # A shell wrapper contains the name inside one long argument. Matching a
    # substring reported the invoking shell as a supervisor, and it then showed up
    # in the "running elsewhere" list as if the worktree were a deployment.
    assert not rp._is_supervisor_argv(
        argv("/bin/bash", "-c", "cd /tmp && python3 run_production.py status")
    ), "a bash -c wrapper must not be mistaken for a supervisor"

    assert rp._is_supervisor_argv(
        argv("/usr/bin/python3", "/srv/pm/run_production.py", "start")
    ), "the real supervisor must be matched"

    assert rp._is_supervisor_argv(argv("python3", "run_production.py"))
    assert not rp._is_supervisor_argv(argv("/usr/bin/python3", "other.py"))
    assert not rp._is_supervisor_argv(b"")


def test_supervisor_scan_ignores_unrelated_processes():
    import run_production as rp

    # Nothing is running in this test environment that we control, so the only
    # guarantee available is that it does not raise and returns a list.
    found = rp._supervisors_elsewhere()
    assert isinstance(found, list)
    for entry in found:
        assert len(entry) == 2
        pid, root = entry
        assert isinstance(pid, int) and pid > 0
        assert isinstance(root, str) and root
