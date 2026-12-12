# Demonstration Guide

## 1. One-Command End-to-End Local Demo (Windows PowerShell)
```powershell
.\scripts\demo.ps1
```
This command:
1. Generates 10,000 deterministic synthetic banking transactions (`seed=42`) and seeds SQLite OLTP.
2. Emits real-time Debezium-format CDC events (`generators.stream`).
3. Executes Spark Structured Streaming Bronze -> Silver (`MERGE INTO`) -> Gold Delta tables.
4. Loads the DuckDB analytical warehouse + Star Schema (`SCD1` + `SCD2`).
5. Runs all 35 Data Quality rules and source-to-target reconciliation.
6. Launches FastAPI (`http://127.0.0.1:8000`) and React Dashboard (`http://127.0.0.1:5173`).

## 2. Custom CLI Commands
```powershell
# Generate 10,000 transactions
.\.venv\Scripts\python.exe -m generators.cli --transactions 10000 --seed 42

# Generate 1,000,000 transactions (medium benchmark profile)
.\.venv\Scripts\python.exe -m generators.cli --transactions 1000000 --seed 42

# Stream synthetic CDC events at 1,000 EPS
.\.venv\Scripts\python.exe -m generators.stream --rate 1000 --duration 300 --mode local
```

## 3. Verification URLs
- **React Dashboard**: http://127.0.0.1:5173
- **Swagger OpenAPI Docs**: http://127.0.0.1:8000/docs
- **Prometheus Metrics**: http://127.0.0.1:8000/metrics
- **Health Probe**: http://127.0.0.1:8000/health
