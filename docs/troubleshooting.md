# Troubleshooting & Operations Runbook

## 1. Docker Desktop Fails to Start on Windows
- **Symptom**: `failed to connect to //./pipe/dockerDesktopLinuxEngine`.
- **Root Cause**: Hardware CPU virtualization (VT-x/AMD-V) or Windows Virtual Machine Platform is disabled, or Docker Desktop engine is stopped.
- **Resolution**: Either enable virtualization / start Docker Desktop, or run Lightweight Local Mode (`.\scripts\setup.ps1` + `.\scripts\demo.ps1`), which executes PySpark, Delta Lake, DuckDB, FastAPI, and React natively on Windows without Linux containers.

## 2. PowerShell Execution Policy Blocks `npm.ps1`
- **Symptom**: `File C:\Program Files\nodejs\npm.ps1 cannot be loaded because running scripts is disabled`.
- **Resolution**: Invoke `npm.cmd` instead of `npm` in PowerShell 5.1 (already handled in `scripts/start-lite.ps1` and `scripts/test.ps1`).

## 3. PySpark Java Gateway Exits on Offline / Restricted Host
- **Symptom**: `Ivy Default Cache ... Access is denied` or Maven timeout.
- **Resolution**: [spark_jobs/session.py](../spark_jobs/session.py) auto-detects cached Delta 3.2.1 JARs in `~/.ivy2/jars` and passes them directly via `spark.jars` with `spark.driver.host=127.0.0.1`.

## 4. Debezium Connector Lag or Task Failure
- Check status: `GET http://localhost:8083/connectors/banking-postgres-cdc-connector/status`
- Restart failed tasks: `python -c "from connectors.debezium.register_connector import restart_connector; restart_connector()"`
- Verify PostgreSQL replication slot: `SELECT slot_name, active, restart_lsn FROM pg_replication_slots;`

## 5. Safe Local Data Reset
Requires explicit confirmation (`-ConfirmReset` or typing `YES`):
```powershell
.\scripts\reset.ps1
```
