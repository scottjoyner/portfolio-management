# CI Failure Triage (P0.1)

- **Report date:** 2026-11-28 (UTC)
- **Evidence source:** live GitHub CLI (`gh` 2.46.0, authenticated as `scottjoyner` on github.com), repository `scottjoyner/portfolio-management`. Evidence collected with `gh run list --limit 20`, `gh run view`, `gh api repos/<repo>/actions/runs/<id>/jobs`, and job-log download via `curl` with `gh auth token`. Every failure below is observed; none is invented.
- **Scope:** checks derived from [CI workflow](./../.github/workflows/ci.yml), [Full Python Test Inventory](./../.github/workflows/full-python-test-inventory.yml), [local-trader-agent](./../.github/workflows/local-trader-agent.yml), and [deploy pipeline](./../deploy/.github/workflows/deploy.yml). [BUGS.md](./../BUGS.md) documents historical runtime bugs (109 inventoried, 1 open product decision: `side="PAIR"`); those are distinct from the CI failures listed here.
- **Honesty rule:** failing checks are left marked as failures. No check is being marked green to make the repository look clean, and this task changes no production trading code.

## Checks inventory (workflow-derived)

| Group | Check / job | Workflow | What it enforces |
|---|---|---|---|
| lint | `Reject fail-open guards` (`scripts/detect_python_fail_open.py`) | ci.yml | static detection of fail-open guard patterns |
| lint | Ruff lint + advisory mypy (`ruff check .`, `mypy local_trader_agent`) | local-trader-agent.yml | Python lint/type hygiene for the sidecar |
| lint | `linting`: `ruff`, `mypy` (non-blocking), `black`, `flake8`, TODO scan | deploy.yml | deploy-side Python lint/type checks |
| test | `node-tests-0..3` | ci.yml | deterministic sharded Node test suite |
| test | `python-critical` | ci.yml | 30+ merge-critical Python and execution-risk tests |
| test | `coverage-gate` | ci.yml | >=60% branch coverage on accounting/competition scripts (needs `python-critical`) |
| test | `broad-python-suite` | ci.yml | `tests/` + `trading_system/tests/unit/` (excluding `tests/coverage`) |
| test | `maintained-python-inventory`, `coverage-python-inventory-0..7` | full-python-test-inventory.yml | full collected suite and 8 isolated coverage shards |
| test | `canonical-replay-rust` | full-python-test-inventory.yml | installed native replay exports + canonical replay/fee parity certification |
| test | `test` (`pytest -q`), plus lint/typecheck steps | local-trader-agent.yml | sidecar tests and static checks |
| test | `unit-tests`, `integration-tests` | deploy.yml | deploy-side Python unit/integration checks |
| build | `validation` | ci.yml | `npm ci --ignore-scripts` then `npm run build` (static production build contract) |
| build | `performance-gate` | ci.yml | deterministic release-critical path thresholds (needs `node-tests`) |
| build | `build-docker` | deploy.yml | Docker image build with checksum-free layer cache |
| deploy-validation | `independent-review` | ci.yml | independent review of the security-critical PR diff |
| deploy-validation | `runtime-state-guard` | ci.yml | rejects tracked generated state (issue #32) |
| deploy-validation | `postgres-integration` | ci.yml | migrations, restart hydration, append-only events, durable leases, smoke, backup/restore |
| deploy-validation | `release-readiness` | ci.yml | aggregate gate over all seven production-critical jobs |
| deploy-validation | `deploy-production`, `deploy-staging`, `health-check` | deploy.yml | SSH deploy and post-deploy container health |

## Current failures

At report time, **all 20 of the 20 most recent runs concluded `failure`** (`gh run list --limit 20`).

### 1. Newest runs: workflow cannot be parsed (CI config / deploy-validation)

| Run | Date (UTC) | Branch | Evidence |
|---|---|---|---|
| [#46040529211](https://github.com/scottjoyner/portfolio-management/actions/runs/46040529211) | 2026-11-27 | `agent/offline-contract-r29-20261126` | Run name is `.github/workflows/ci.yml` (not the workflow's `name:`), `jobs.total_count = 0`, `gh run view` reports "likely failed because of a workflow file issue" |
| [#45626642557](https://github.com/scottjoyner/portfolio-management/actions/runs/45626642557) | 2026-11-25 | `client-readiness-review` | Same signature: file-path run name, zero jobs |

Fetching `.github/workflows/ci.yml` at both head SHAs (`ddd43f90`, `f3b98d45`) shows **unresolved Git merge-conflict markers** (`<<<<<<< HEAD`, `=======`, `>>>>>>> b5e23b51 (Added falcon updates)`), so GitHub never created any jobs. The checked-out branch used for this report has no conflict markers in its own copy of `ci.yml`; the broken content lives on the two branches above.

### 2. Last run with real jobs: `main` run #37928846512 (2026-10-09, SHA `d799b423`)

Job conclusions from `gh api`: `validation`, all four `node-tests`, `postgres-integration`, `performance-gate` = success; `python-critical`, `broad-python-suite`, `runtime-state-guard`, `release-readiness` = failure; `coverage-gate` = skipped; `independent-review` = skipped (push event). Step logs were still downloadable at report time; check-run annotations only carried generic "Process completed with exit code 1" plus Node 20 / `ubuntu-latest` deprecation warnings.

| Group | Failed check | Failing step | Observed failure |
|---|---|---|---|
| test | `python-critical` | `Run merge-critical Python and execution-risk tests` | 6 failed, 287 passed, 1 skipped, 111 subtests passed. Five `tests/test_optimizer_trade_decision.py` cases (`TestMacroRiskOverlay::test_degradation_is_logged_at_warning_not_debug` and four `TestBracketPollStopDistance` cases) failed with `AssertionError: no logs of level WARNING or higher triggered on optimizer`; `tests/test_documented_controls.py::TestEveryNamedScriptExists::test_scripts_referenced_in_agents_md_resolve` failed on missing `/etc/systemd/system/portfolio-trader.service`. |
| test | `broad-python-suite` | `Run maintained broad Python suite` | 2 failed, 990 passed, 18 skipped, 3 errors. Failed: `test_data_guard.py::test_live_data_dir_points_at_the_repo_data_directory` (expected `data/paper_trader_v4_state.json` missing) and the same `test_documented_controls.py` case. Errors: three `test_preflight_dashboard_assets.py` cases, all from `git show 666cbc28:trading_system/ui/dashboard_server.py` returning exit status 128. |
| deploy-validation | `runtime-state-guard` | `Reject tracked generated state (issue #32)` | `ERROR: generated runtime state is tracked in git: data/sentiment_harness/sentiment/fear-greed.jsonl`. |
| deploy-validation | `release-readiness` | `Enforce all production-critical gates` | Gate output: `python-critical=failure`, `broad-python-suite=failure`, `runtime-state-guard=failure`, `coverage-gate=skipped`; the other four gates were `success`. |

`coverage-gate` did not fail on its own: it was skipped because its `needs: python-critical` dependency failed. Run [#37924654012](https://github.com/scottjoyner/portfolio-management/actions/runs/37924654012) and [#37923917426](https://github.com/scottjoyner/portfolio-management/actions/runs/37923917426) (same day, `main`) show the same four failing jobs.

### 3. Full Python Test Inventory: job-level conclusions only

Run [#37404391090](https://github.com/scottjoyner/portfolio-management/actions/runs/37404391090) (2026-10-06, PR branch `fix/status-names-its-tree`): `maintained-python-inventory` and `coverage-python-inventory` shards **0, 1, 2, 6** failed; shards 3, 4, 5, 7 and `canonical-replay-rust` succeeded.

**2026-11-28 evidence refresh:** job logs were still downloadable (`GET /actions/jobs/<id>/logs` returned HTTP 200 for the five failed jobs), so these causes are observed, not inferred:

| Shard | Observed failure | Root cause |
|---|---|---|
| maintained | `test_data_guard.py::test_live_data_dir_points_at_the_repo_data_directory`, `test_documented_controls.py::...agents_md_resolve`, three `test_preflight_dashboard_assets.py` errors, `test_production_health.py::test_health_stays_200_when_trader_blocked` (3 failed, 1078 passed, 24 skipped, 3 errors) | first three already fixed on `agent/portfolio-broad-suite-20261128`; the health assertion no longer reproduces at current HEAD |
| 0 | `test_market_data_micro.py::TestFeatures::test_ingest_buy_sell` (1 failed, 55 passed) | test asserted the old partitioned `_buys`/`_sells` lists; production now keeps index-aligned buffers |
| 1 | `test_incubation.py` collection error (no tests collected) | `tests/coverage/apps/__init__.py` made the generated test directory a regular top-level `apps` package under `--import-mode=importlib`, shadowing `apps.paper_exchange` |
| 2 | `test_optimizer_inbox.py::test_inbox_approved_executed_and_deleted` (1 failed, 1 passed) | approved-inbox fixture lacked a timestamp; the fail-closed expiry gate correctly rejected it |
| 6 | `test_routes.py` collection error; `test_approval_server.py::test_approve_flow` and `::test_deny_flow` (2 failed, 12 passed) | same `apps` shadowing; approve/deny fixtures lacked timestamps and hit the same expiry gate |

Artifacts (`retention-days: 14`) had expired by the refresh date; the job logs (90-day retention) were sufficient.

## Likely causes (tied to the evidence above)

1. **Merge-conflict markers committed into a CI workflow** — direct file fetch at both recent head SHAs shows the markers; this is sufficient to explain zero jobs and the file-path run name.
2. **Generated runtime state is tracked** — [check_no_runtime_state.sh](./../scripts/check_no_runtime_state.sh) correctly rejects `data/sentiment_harness/sentiment/fear-greed.jsonl`; the file is still tracked in this worktree's HEAD, so the guard would still fail here.
3. **Logging-contract drift in the optimizer** — five tests expect WARNING-or-higher logs on regime degradation / bracket-skip paths but no such log was captured (from `python-critical` log).
4. **Docs test expects a deploy-time absolute path** — AGENTS.md references `/etc/systemd/system/portfolio-trader.service` (lines 394–541), which a clean CI runner does not have; the docs-controls test requires every named path to resolve. This needs a product/policy decision, not a blind edit.
5. **Environment-dependent data-guard test** — the test asserts a live-state file exists in the clean checkout's data dir, so it fails when that file is absent.
6. **Shallow checkout in CI** — `git show 666cbc28:...` needs history that `actions/checkout@v4` does not fetch by default (fetch-depth 1); the commit does exist in full local history, which is why the failure is CI-only.
7. **Inventory shards** — not verified; likely overlap with the broad-suite causes above, but must be confirmed from artifacts before assigning a cause.

## Next actions

1. Fix the conflict markers in `.github/workflows/ci.yml` on `agent/offline-contract-r29-20261126` and `client-readiness-review`; validate the YAML (at minimum `grep -nE '^(<<<<<<<|=======|>>>>>>>)' .github/workflows/*.yml`) before pushing. Delete the markers, not the checks.
2. Untrack `data/sentiment_harness/sentiment/fear-greed.jsonl` (`git rm --cached`) and add it to `.gitignore`; keep the guard enabled.
3. Restore WARNING-level logs for optimizer degradation/skip paths (or amend the contract in the tests if the intended behavior changed), then run `python3 -m pytest tests/test_optimizer_trade_decision.py`.
4. Decide the systemd-path policy: exempt deploy-time absolute paths in the docs-controls test, or install a fixture unit at the expected path in CI. Update code and docs together.
5. Make `test_data_guard.py` hermetic by creating its fixture state in the test's data dir rather than assuming a runtime file.
6. Replace the hard-coded `666cbc28` in `test_preflight_dashboard_assets.py` with an in-repo fixture, or set `fetch-depth: 0` on the affected checkout.
7. Re-run the Full Python Test Inventory and inspect failed shard artifacts before closing those failures.
8. After the upstream gates are green, re-run `release-readiness`; keep any still-failing check visibly failing.

## How to refresh this report

Generate a fresh, categorized snapshot (no manual editing of the evidence table):

```bash
python3 scripts/ci_failure_triage.py --limit 20 \
  --output /tmp/opencode/ci_failure_triage.latest.md
```

[scripts/ci_failure_triage.py](./../scripts/ci_failure_triage.py) calls `gh run list --json ...`, optionally enriches failing runs via `gh api .../jobs`, and groups failed checks into lint / test / build / deploy-validation / other. It exits 2 with a clear message when `gh` is missing, unauthenticated, or unreachable, and never synthesizes failures. Use `--no-enrich` to skip job API calls.

To investigate a specific run or step:

```bash
gh run list --limit 20 --json databaseId,name,headBranch,conclusion,createdAt,url
gh run view <run-id>
gh api repos/scottjoyner/portfolio-management/actions/runs/<run-id>/jobs \
  --jq '.jobs[] | [.name, .conclusion] | @tsv'
curl -sSL -H "Authorization: token $(gh auth token)" \
  https://api.github.com/repos/scottjoyner/portfolio-management/actions/jobs/<job-id>/logs
```

Job logs and artifacts expire (GitHub retention is finite); some older runs only expose conclusions and generic annotations. After a refresh, update the "Current failures", "Likely causes", and "Next actions" sections by hand — the generated table is evidence, not a substitute for triage.
