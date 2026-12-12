# Change Data Capture (CDC) Implementation with Debezium

## PostgreSQL Logical Replication Setup
Defined in [01_init_banking_oltp.sql](../database/schemas/01_init_banking_oltp.sql):
- PostgreSQL 16 boots with `wal_level=logical`, `max_replication_slots=8`, and `max_wal_senders=8`.
- A dedicated least-privilege replication role `debezium_rep` (`LOGIN REPLICATION`) reads from publication `banking_cdc_pub` (`WITH (publish_via_partition_root = true)` so partitioned `transactions` and `audit_events` emit cleanly under a single logical root topic).
- All 13 tables use `REPLICA IDENTITY FULL`.

## Debezium Connector Configuration
Defined in [postgres-banking-cdc.json](../connectors/debezium/postgres-banking-cdc.json):
- **Plugin**: `pgoutput` (native PostgreSQL 16 logical decoding, no extra C extensions needed).
- **Slot**: `banking_debezium_slot`.
- **Snapshot Mode**: `initial` (consistent initial snapshot followed by continuous WAL streaming).
- **Monetary Precision**: `decimal.handling.mode=string` prevents IEEE-754 precision loss.
- **Deletes & Tombstones**: `tombstones.on.delete=true` emits a `op="d"` delete envelope followed by a `value=None` tombstone frame keyed by the row's primary key so log-compacted Kafka topics reclaim deleted records.
- **Connector Registration & Restart**: Managed via [register_connector.py](../connectors/debezium/register_connector.py) (`PUT /connectors/.../config`, `GET /status`, `POST /restart`).
- **Lightweight Local Parity**: [cdc_simulator.py](../connectors/cdc_simulator.py) persists committed `last_lsn` checkpoints (`CdcOffsetState`) to verify zero-duplicate LSN resumption across connector restarts.
