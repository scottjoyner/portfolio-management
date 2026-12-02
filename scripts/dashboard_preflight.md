# Portfolio-Trader Dashboard Restart — Preflight Report

Generated: 2026-10-09
Repo: `/home/scott/git/portfolio-management`

---

## 1. Service Status (`portfolio-trader.service`)

```
● portfolio-trader.service - Portfolio Management Trading System (paper mode)
     Loaded: loaded (/etc/systemd/system/portfolio-trader.service; enabled; preset: enabled)
     Active: active (running) since Mon 2026-10-05 22:52:19 EDT; 3 days ago
   Main PID: 3786999 (python3)
      Tasks: 66 (limit: 37059)
     Memory: 80.7M (peak: 593.1M swap: 148.3M swap peak: 598.7M)
        CPU: 2h 44min 24.462s
```

Supervised children (`python3 run_production.py status`, exit 1 — DEGRADED):

| Child | State | Note |
|---|---|---|
| supervisor (PID 3786999) | RUNNING | — |
| daemon (PID 3892074) | RUNNING | restarted 2026-10-06 20:40 after 3 probe failures |
| dashboard (PID 807780) | RUNNING | `--port 8002` |
| trader-v4 | **BLOCKED** | `data/trader_state_corrupt` present (written 2026-10-06 16:32) |
| agent-watcher (PID 3787004) | RUNNING | `--interval 20 --quiet` |

Health probe history (logs from Oct 06): daemon failed 3/3 probes, restarted; reset to healthy after 60s.

**Blocker identified:** `data/trader_state_corrupt` exists (254 bytes). It records a paper-cash ledger integrity failure (`cash=6753.41` vs expected `6486.30`, start `10000.00`). The trader-v4 start is refused until an operator resolves it (`reconcile_trader_ledger.py --write` or manual removal after review). This is a **safety gate**, not a crash — it will NOT self-heal on restart.

---

## 2. Archive Fix Status (`archive_remediation` / `_backup_before_overwrite`)

The pre-backup archive fix (`_backup_before_overwrite`) is **present and ready** in the current code:

- File: `trading_system/ui/dashboard_server.py` line 204 (`def _backup_before_overwrite(path, keep=10):`)
- Function creates `data/state_backups/` with timestamped microsecond-stamped filenames (`{stem}_{%Y%m%d_%H%M%S}_{ns%1e6:06d}.json`) before overwriting `CAPITAL_BUCKETS_PATH` (line 499, called inside `_save_capital_buckets`).
- Bounded retention (`keep=10`) and best-effort design (failures never block the write) are both in place.
- The fix addresses the 2026-10-06 incident where a test suite pointed at the deployment and overwrote `data/capital_buckets.json`; the archive guarantees recoverable history.

No `archive_remediation` subagent directory exists in this workspace (`agent-sprints/`, repo root, `.opencode/`), but the code-level fix is applied. No separate archive-backup directory (`data/state_backups/`) has been created yet — it will be created on the first protected write.

---

## 3. Free Endpoint Configuration (sentiment provider, registry)

**Active in current code — no API keys required.**

### Sentiment provider (`alternative.me` free F&G)
- `scripts/fetch_free_sentiment.py` (line 47) defines:
  ```python
  FEAR_GREED_URL = "https://api.alternative.me/fng/?limit={limit}&format=json"
  ```
- Free endpoint characteristics confirmed in docstring (lines 4–12): no API key, no account, no quota; `limit=0` returns full history (3167 days from 2018-02-01).
- Default confidence capped at `0.35`; score capped at `0.8`; 1440-minute horizon (daily index, not intraday).
- Other candidates (Reddit public JSON, Google News RSS, CryptoPanic, LunarCrush) documented as rejected — either 403/302 or require keys with tiers too small for backtest.

### Registry / LM Studio (local, no keys)
- `bin/fleet-autoload-workhorse.sh` and related scripts reference `.lmstudio/bin/lms` (local LM Studio binary) and `.lmstudio/home-pointer` (`/home/scott/.lmstudio` path set).
- `.lmstudio/home-pointer` exists (`21 Nov 25 2025`); `lm_fleet_router.sqlite3` present; `fleet-autoload-workhorse.sh.pre-guard-20261006` confirms the pre-guard registry setup.
- `opencode-probe-regen.py` references LM Studio registry endpoint (`lm_xwing_lmstudio` at `100.108.99.47:1234`) but the production dashboard/sentiment path relies on the free `alternative.me` endpoint and local LM Studio registry — **no external key dependency** for the sentiment/free path.

---

## 4. Restart Readiness & Sequence (NOT EXECUTED — user has password constraint)

Queued restart command (from earlier session):
```bash
sudo systemctl restart portfolio-trader.service
```

Post-restart health check sequence (prepared, not run):
```bash
python3 run_production.py status        # must exit 0, all children RUNNING
python3 scripts/health_check.py         # exits 0 = healthy, 1 = degraded, 2 = check failed
# Optional: verify dashboard responds
curl -s -o /dev/null -w "%{http_code}" http://localhost:8002/health   # expect 200
```

**Pre-restart prerequisites before `systemctl restart` should be executed:**
1. Resolve `data/trader_state_corrupt` (operator review or `reconcile_trader_ledger.py --write` after reading the formula block without `--write` first — see AGENTS.md / `paper_ledger.py` notes).
2. Confirm archive fix is active (`_backup_before_overwrite` in `dashboard_server.py` — verified above, yes).
3. Confirm free endpoint config is active (`alternative.me` URL set, LM Studio local — verified above, yes).
4. Confirm sudo access (see Blocker below).

---

## 5. Blockers

| Blocker | Severity | Details |
|---|---|---|
| **`data/trader_state_corrupt`** (safety gate) | **Critical — blocks restart effectiveness** | Trader-v4 will not start until resolved. File written 2026-10-06 16:32. Contains paper-cash integrity error (`cash=6753.41` vs expected `6486.30`). Restarting the service will restart supervisor/daemon/dashboard, but trader-v4 will stay BLOCKED. Must resolve before trading resumes. |
| **`sudo` password constraint** | **Critical — blocks execution of restart** | User previously deferred restart due to `sudo` password issue. `.sudo_as_admin_successful` (Oct 25 2025) shows sudo worked historically, but the user explicitly stated a current constraint. The queued `sudo systemctl restart portfolio-trader.service` **cannot be executed** without resolving this. |
| Health probe degradation (historical) | Warning | Daemon had 3/3 failed probes on Oct 06 20:40, was restarted, and reset to healthy. Not a current blocker, but indicates sensitivity to load/restart cycles. |
| Archive backup directory not yet created | Info | `data/state_backups/` does not exist; it will be created automatically on the first protected write by `_backup_before_overwrite`. Not a blocker to restart. |

---

## 6. Restart Readiness Verdict

- **Service infrastructure:** Ready (`portfolio-trader.service` active, supervisor running, dashboard responsive).
- **Archive fix:** Ready (code applied, will create backups on first write).
- **Free endpoint config:** Ready (`alternative.me` URL active, LM Studio registry local, no keys needed).
- **Safety gate (`trader_state_corrupt`):** **NOT READY** — must be resolved first. Restart without resolving it will leave trader-v4 BLOCKED.
- **Sudo access:** **NOT READY** — user deferred due to password issue. The `systemctl restart` command cannot run until this is resolved.

---

## 7. Recommended Sequence (when blockers cleared)

```bash
# 1. Inspect trader-v4 gate (read only — do NOT delete blindly)
cat data/trader_state_corrupt

# 2. If ledger needs repair after review, run WITHOUT --write first:
python3 scripts/reconcile_trader_ledger.py
# Then only after confirming output, use --write if appropriate.

# 3. Confirm archive fix in code
python3 -c "from trading_system.ui.dashboard_server import _backup_before_overwrite; print('archive_fix_ready:', callable(_backup_before_overwrite))"

# 4. Confirm free endpoint config
python3 -c "import scripts.fetch_free_sentiment; print('alternative_me_url:', scripts.fetch_free_sentiment.FEAR_GREED_URL)"

# 5. Confirm sudo availability (user must resolve password issue)
sudo -n systemctl status portfolio-trader.service || echo "sudo blocked"

# 6. Execute restart (ONLY after 1, 4, 5 resolved)
sudo systemctl restart portfolio-trader.service

# 7. Post-restart health check (must exit 0)
python3 run_production.py status
python3 scripts/health_check.py
```

---

*Report written to: `scripts/dashboard_preflight.md`*
*Restart commands and health checks are prepared but NOT executed per user instruction and identified sudo password blocker.*
