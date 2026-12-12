# Deployment Guide

## Mode 1: Lightweight Local Mode (Windows 11 / Linux / macOS)
Recommended when Docker virtualization is unavailable or for rapid local development:
```powershell
.\scripts\setup.ps1
.\scripts\demo.ps1
```
Linux/macOS equivalent:
```bash
./scripts/setup.sh
./scripts/demo.sh
```

## Mode 2: Full Docker Mode (Profiles)
Requires Docker Engine + Docker Compose v2+:
- Core DB & Cache: `docker compose --profile core up -d`
- Streaming (Postgres + Kafka KRaft + Schema Registry + Debezium + Spark + MinIO): `docker compose --profile streaming up -d`
- Analytical Warehouse (ClickHouse + MinIO + Redis): `docker compose --profile analytics up -d`
- Monitoring (Prometheus + Grafana): `docker compose --profile monitoring up -d`
- Full Stack: `.\scripts\start.ps1` or `docker compose --profile full up -d --build`

## Mode 3: GitHub Actions CI/CD
- `.github/workflows/ci-lightweight.yml`: Ruff lint/format, Python unit/recovery tests + coverage, React TypeScript build & Vitest, Docker Compose validation.
- `.github/workflows/ci-integration.yml`: Ubuntu Linux runner with live PostgreSQL 16 (`wal_level=logical`), Redis 7, ClickHouse 24.8, and Spark Delta E2E tests.

## Optional Cloud IaC (`infrastructure/terraform/`)
Contains AWS RDS PostgreSQL 16 (with `rds.logical_replication=1`), S3 versioned Delta Lakehouse bucket, and ElastiCache Redis templates (`me-central-1` GCC default). Do not apply without reviewing cloud billing.
