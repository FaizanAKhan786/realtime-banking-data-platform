# Spark Structured Streaming & Delivery Semantics

## Medallion Streaming Layers ([pipeline.py](../spark_jobs/streaming/pipeline.py))
1. **Bronze (`data/delta/bronze/transactions_cdc`)**: Append-only raw Debezium CDC envelopes partitioned by `event_date`, preserving `cdc_op`, `cdc_lsn`, `cdc_ts_ms`, and `ingest_ts`.
2. **Silver (`data/delta/silver/transactions`)**: Validated, decimal-cast (`DECIMAL(18,4)`), deduplicated records written via Delta Lake `MERGE INTO`.
   - **Out-of-Order Protection**: Updates are only applied when `(source.updated_at > target.updated_at) OR (source.updated_at = target.updated_at AND coalesce(source.cdc_lsn, 0) >= coalesce(target.cdc_lsn, 0))`. Stale late-arriving events cannot overwrite newer state.
   - **Delete Tombstone Handling**: `cdc_op = 'd'` sets `is_deleted = true` without erasing audit lineage.
3. **Gold (`data/delta/gold/...`)**:
   - **Tumbling Window**: 1-hour currency/status volume aggregations with `15 minutes` event-time watermark.
   - **Sliding Window**: 5-minute windows sliding every 1 minute per payment channel.

## Actual Delivery Semantics (Honest Engineering Assessment)
- **Kafka / File Source -> Spark**: **At-least-once** via Spark Structured Streaming checkpointing (`checkpointLocation`).
- **Spark -> Delta Lake Bronze**: **At-least-once** append (idempotency achieved downstream in Silver).
- **Spark -> Delta Lake Silver**: **Effectively-once** (idempotent `MERGE INTO` keyed on `transaction_id` + LSN monotonicity guard).
- **Spark -> ClickHouse**: **At-least-once** insert deduplicated asynchronously by `ReplacingMergeTree(updated_at)` (and query-time `FINAL` or pre-aggregated MVs).
- **DLQ Routing**: Invalid records failing `validate_and_split_transactions()` are isolated to `quarantine/spark_dlq` with explicit `rejection_reason` codes rather than crashing the streaming query.
