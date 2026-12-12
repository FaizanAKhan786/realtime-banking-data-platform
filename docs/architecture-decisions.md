# Architecture Decision Records (ADRs)

## ADR-001: NUMERIC(18,4) and Python Decimal for All Financial State
- **Decision**: Prohibit IEEE-754 floating-point values for monetary balances, fees, and ledger postings (`quantize_money` raises `LedgerInvariantError` on `float`; PostgreSQL & DuckDB columns use `NUMERIC(18,4)` / `DECIMAL(18,4)`).
- **Rationale**: Eliminates binary rounding drift in double-entry reconciliation (`SUM(DEBIT) == SUM(CREDIT)`).

## ADR-002: Kafka KRaft Mode Without ZooKeeper
- **Decision**: Deploy Apache Kafka `3.8.0` in KRaft mode.
- **Rationale**: Simplifies cluster topology, reduces container memory footprint on 8 GB dev machines, and aligns with modern Kafka 3.x/4.x production standards.

## ADR-003: Idempotent Delta Lake MERGE INTO with LSN Monotonicity Guard
- **Decision**: Key Silver table on `transaction_id` and guard updates with `source.updated_at > target.updated_at OR (source.updated_at = target.updated_at AND source.cdc_lsn >= target.cdc_lsn)`.
- **Rationale**: Guarantees effectively-once sink semantics under Kafka/Spark at-least-once replay and prevents late-arriving out-of-order events from reverting newer transaction state.

## ADR-004: Dual-Mode Analytical Store (ClickHouse in Docker, DuckDB Locally)
- **Decision**: Support ClickHouse `ReplacingMergeTree` + Materialized Views in Docker/CI while mirroring Star Schema & 32 analytical queries in DuckDB for Windows local mode without virtualization.
- **Rationale**: Enables real SQL execution, EXPLAIN ANALYZE benchmarks, and a fully functional FastAPI + React dashboard even when Docker Desktop virtualization is unavailable.

## ADR-005: Redis as Non-Authoritative Cache-Aside Only
- **Decision**: Use Redis exclusively for analytics read caching with short TTLs (`60s`) and graceful in-memory fallback.
- **Rationale**: Financial truth remains strictly in the transactional ledger and Delta/OLAP warehouse; Redis downtime degrades latency, never correctness.
