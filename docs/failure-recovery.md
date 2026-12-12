# Failure Recovery & Reliability Report

All controlled failure scenarios executed locally are backed by automated tests (`tests/recovery/test_failure_recovery.py`, `tests/integration/test_spark_delta_e2e.py`) and measured via `scripts/run_recovery_suite.py` (`benchmarks/results/recovery_results.json`).

## Verified Local Recovery Scenarios

| Scenario | Failure Introduced | Recovery Mechanism | Measured Duration | Data Loss | Duplicates | Status |
| --- | --- | --- | --- | --- | --- | --- |
| **Redis Unavailability** | TCP connection refused on port `59999` | Automatic cache-aside fallback to thread-safe in-memory TTL store | `1,521.49 ms` | `0` | `0` | **PASS** |
| **Debezium Connector Restart & Replay** | Connector stop/restart replaying overlapping LSNs (`40..50` + `51..100`) | Persistent LSN offset checkpointing (`CdcOffsetState`) | `15.75 ms` | `0` | `0` | **PASS** |
| **OLTP Transaction Failure** | Overdraft withdrawal (`999.0000 QAR` vs `100.0000 QAR` balance) | `atomic_session()` rollback (`LedgerInvariantError`) | `136.51 ms` | `0` | `0` | **PASS** |
| **Invalid Events & DLQ Reprocessing** | Unsupported currency (`XXX`) + negative amount (`-50.00`) | `DataQualityEngine` quarantine + `reprocess_quarantined_records()` | `16.86 ms` | `0` | `0` | **PASS** |
| **Spark Out-of-Order & Duplicate Delivery + Delete Tombstone** | Stale update (`lsn=150`), duplicate (`lsn=200`), invalid row (`lsn=300`), delete (`lsn=400`) | Delta Lake `MERGE INTO` guarded by `(updated_at, cdc_lsn)` + `checkpointLocation` + Time Travel | Covered in 48.89s E2E suite | `0` | `0` | **PASS** |

## Containerized Scenarios (Requires Full Docker Mode / Linux CI)
The following scenarios require running Linux Docker containers (blocked on this Windows host by `hasNoVirtualization: true`):
- **Live Kafka KRaft Broker Restart**: `NOT TESTED LOCALLY` (covered by architecture & Compose healthchecks; executes in Linux Docker environments).
- **Live ClickHouse Container Unavailability**: `NOT TESTED LOCALLY` (client ping gracefully returns `False` in `test_clickhouse_client_offline_ping_returns_false`).
- **Live PostgreSQL Container Connection Interruption**: `NOT TESTED LOCALLY` (SQLAlchemy `pool_pre_ping=True` configured for automatic pool recovery).
