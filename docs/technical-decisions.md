# Technical Decisions & Architecture Trade-Offs

| Decision Area | Chosen Approach | Alternative Considered | Trade-Off & Rationale |
| --- | --- | --- | --- |
| **CDC vs Polling** | Debezium PostgreSQL `pgoutput` WAL streaming | `SELECT ... WHERE updated_at > ?` | Captures hard deletes and intermediate updates without adding OLTP read load; requires replication slot monitoring so WAL doesn't fill disk. |
| **Money Representation** | `NUMERIC(18,4)` + Python `Decimal` | `DOUBLE` / `float` | Prevents binary rounding drift in ledger balancing; slightly slower CPU math than IEEE-754 float, essential for financial correctness. |
| **Kafka Metadata** | KRaft mode (Kafka 3.8) | ZooKeeper + Kafka | Eliminates ZooKeeper cluster management; single-broker dev profile scales to 3-controller KRaft quorum in production. |
| **Silver Deduplication** | Delta Lake `MERGE INTO` with `(updated_at, lsn)` guard | Append-only + `DISTINCT` at read time | Pay cost once at write time for fast BI reads and guarantees stale out-of-order updates cannot overwrite newer state. |
| **OLAP Warehouse** | ClickHouse (`ReplacingMergeTree`) + DuckDB local mirror | Pure PostgreSQL OLAP | Columnar compression and vectorized aggregations deliver 10x+ analytical speedups while keeping Windows local mode zero-Docker. |
| **Caching** | Redis non-authoritative cache-aside + memory fallback | Write-through cache as source of truth | Protects ledger consistency; cache failure only affects latency, never financial accuracy. |
| **Orchestration** | Airflow for batch/reconciliation only | Running Spark streaming inside Airflow | Keeps continuous low-latency streaming decoupled from scheduler heartbeats while Airflow handles reconciliation, compaction, and DLQ replay. |
