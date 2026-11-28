"""The issue #32 runtime-state guard must stay green.

The guard used to fail in CI because ``data/sentiment_harness/sentiment/
fear-greed.jsonl`` was tracked even though the harness appends to it on every
poll. It is now untracked and ignored; this pins both halves of that fix so a
future "helpful" re-add cannot silently reintroduce the failing check.
"""
from __future__ import annotations

import subprocess
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
GENERATED_STATE = "data/sentiment_harness/sentiment/fear-greed.jsonl"


class TestGeneratedStateIsNotTracked(unittest.TestCase):
    def test_sentiment_feedback_log_is_untracked(self):
        tracked = subprocess.run(
            ["git", "ls-files", "--error-unmatch", GENERATED_STATE],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertNotEqual(
            tracked.returncode, 0,
            f"{GENERATED_STATE} is generated runtime state and must not be tracked",
        )

    def test_sentiment_feedback_log_is_ignored(self):
        ignored = subprocess.run(
            ["git", "check-ignore", "--no-index", "-q", GENERATED_STATE],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(
            ignored.returncode, 0,
            f"{GENERATED_STATE} must be ignored so it cannot be re-added by accident",
        )

    def test_runtime_state_guard_passes(self):
        result = subprocess.run(
            ["bash", "scripts/check_no_runtime_state.sh"],
            cwd=REPO_ROOT, capture_output=True, text=True,
        )
        self.assertEqual(
            result.returncode, 0,
            f"runtime-state guard must pass: {result.stdout}{result.stderr}",
        )
        self.assertIn("clean", result.stdout)


if __name__ == "__main__":
    unittest.main()
