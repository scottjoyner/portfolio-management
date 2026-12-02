# Archive Remediation Note — Backup Before Overwrite

Status: FIX VERIFIED (not restarted)

Code checked:
- `trading_system/ui/dashboard_server.py`
  - `_backup_before_overwrite()` defined at line 204 (timestamped, bounded at `keep=10`, best-effort, skips missing/empty files).
  - `_save_capital_buckets()` at line 461 calls `_backup_before_overwrite(CAPITAL_BUCKETS_PATH)` at line 499 before `_write_json()`.
- `tests/coverage/trading_system_api/test_dashboard_server.py` pins the wiring (line 293-309) and verifies archive survival, bounded rotation, burst-file uniqueness, and that missing/empty files do not create archives.
- `tests/test_dashboard_state_paths.py` verifies default path unchanged and `TRADING_DATA_DIR` override honoured.
- `portfolio-trader.service` is referenced in docs/deploy scripts but the actual systemd unit file is not present in the repo; no service was restarted.

Fix status: COMPLETE. The `capital_buckets.json` overwrite path is backed up. No service restart performed.
