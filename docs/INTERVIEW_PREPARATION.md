# Technical Interview Preparation — 90 Questions & Answers, Live Demo & Architecture Deep Dive

All answers below reference the exact design, code, and measured runs in `realtime-banking-data-platform` (`dbt_project/`, `aws/`, `spark_jobs/`, `quality/`, `infrastructure/terraform/`). Each major topic pairs a concise 30-second elevator answer with deep implementation mechanics.

## Section A: Kafka, Partitioning, Consumer Groups & Offsets (Q1–Q12)
**Q1. Why does this platform use Kafka in KRaft mode instead of ZooKeeper?**
KRaft (`apache/kafka:3.8.0`) embeds metadata consensus directly inside Kafka controllers using Raft, eliminating ZooKeeper deployment, reducing memory overhead in local/CI environments, and supporting faster partition metadata recovery.

**Q2. How do you guarantee ordering for a customer's banking transactions in Kafka?**
In `connectors/kafka/admin.py` (`compute_partition_key`), transaction events are keyed by `customer_id` (falling back to `source_account_id` or `transaction_id`). Kafka guarantees strict FIFO ordering within a single partition; hashing `customer_id` routes all events for a customer to the same partition.

**Q3. What happens to ordering if you increase topic partitions after deployment?**
`hash(key) % num_partitions` changes, so new events for the same `customer_id` may land on a different partition than older events, temporarily breaking cross-partition ordering during resize. You must drain or drain-per-key before repartitioning.

**Q4. Why do `banking.public.customers` and `accounts` use `cleanup.policy: compact,delete` while `transactions` uses `delete`?**
Entity tables (`customers`, `accounts`, `merchants`, `loans`) represent mutable current state where log compaction retains the latest record per primary key (and removes deleted keys via tombstones), whereas `transactions` is an immutable/append-heavy event log retained for a bounded time window (`7 days`).

**Q5. How do consumer groups scale Spark or microservice consumers?**
Each partition in `banking.public.transactions` (12 partitions) can be assigned to at most one consumer instance in a consumer group. Adding consumers up to 12 increases parallelism; beyond 12, extra consumers sit idle.

**Q6. What is the difference between `enable.auto.commit=true` and manual/checkpointed offset management?**
Auto-commit can commit offsets before downstream sinks persist data, causing data loss on crash. Spark Structured Streaming disables auto-commit and stores exact `(topic, partition, offset)` ranges atomically in its checkpoint WAL (`checkpointLocation`) alongside Delta transaction logs.

**Q7. Why did you choose LZ4 compression on Kafka topics?**
LZ4 provides fast compression/decompression CPU overhead with ~2–3x payload reduction on JSON/Avro envelopes, preserving low end-to-end streaming latency.

**Q8. How does your Dead-Letter Queue (`banking.transactions.dlq`) work?**
Both Debezium Connect (`errors.tolerance=all`) and Spark validation (`validate_and_split_transactions`) route malformed or rule-violating events to DLQ/quarantine with `error_code`, `error_message`, `failed_at`, and `raw_payload` (`build_dlq_record`), keeping the main pipeline unblocked.

**Q9. How do you perform historical event replay?**
Because Bronze (`delta/bronze/transactions_cdc`) and Kafka retention store immutable raw CDC envelopes, you can reset consumer offsets to `earliest` (or replay from Bronze) and re-run Silver `MERGE INTO`, which remains idempotent via `transaction_id` + `(updated_at, cdc_lsn)`.

**Q10. What happens if a consumer lags behind producer throughput?**
Consumer lag (`banking_kafka_consumer_lag_records`) grows and triggers the Prometheus `HighKafkaConsumerLag` alert (> 10,000 records for 2m). Recovery options include scaling Spark executor parallelism/partitions or tuning `maxOffsetsPerTrigger`.

**Q11. How do you monitor consumer lag?**
Via Prometheus gauge `banking_kafka_consumer_lag_records{topic, consumer_group}`, Kafka consumer group offset lag metrics (`latest_offset - committed_offset`), and the Streaming Analytics UI page.

**Q12. How would your single-broker dev Kafka config change in production?**
Set `replication.factor=3`, `min.insync.replicas=2`, producer `acks=all` + `enable.idempotence=true`, and deploy 3 dedicated KRaft controller nodes separated from 3+ broker nodes across availability zones.

## Section B: PostgreSQL WAL, Debezium CDC & Avro (Q13–Q24)
**Q13. Why use PostgreSQL WAL CDC instead of SQL timestamp polling?**
Polling misses hard `DELETE`s, misses intermediate `UPDATE`s between polls, and adds repetitive query load to the OLTP primary. WAL logical decoding reads sequential transaction logs once with minimal OLTP impact.

**Q14. What PostgreSQL settings are required for Debezium?**
`wal_level=logical`, `max_replication_slots >= 8`, `max_wal_senders >= 8`, a `REPLICATION` role (`debezium_rep`), and a `CREATE PUBLICATION banking_cdc_pub` (`01_init_banking_oltp.sql`).

**Q15. Why did you set `REPLICA IDENTITY FULL` on all 13 tables?**
By default PostgreSQL only logs primary key columns in `before` on `UPDATE`/`DELETE`. `REPLICA IDENTITY FULL` forces the WAL to include all column values in `before`, giving downstream auditors complete before/after diffs.

**Q16. Why use `WITH (publish_via_partition_root = true)` on the publication?**
`transactions` and `audit_events` are monthly range-partitioned. Without `publish_via_partition_root`, Debezium receives separate table names per child partition (`transactions_2026_12`). Setting it to `true` emits all partitions under `public.transactions`.

**Q17. How does Debezium represent monetary `NUMERIC(18,4)` values safely?**
`decimal.handling.mode=string` in `postgres-banking-cdc.json` serializes exact decimal strings (`"250.5000"`) rather than doubles, avoiding floating-point precision loss.

**Q18. How are `DELETE` operations and Kafka tombstones handled?**
With `tombstones.on.delete=true`, Debezium emits an `op="d"` event containing `before` and `after=null`, followed immediately by a Kafka tombstone record (`key=pk, value=null`). `cdc_simulator.py` reproduces this exact two-frame sequence, and Spark sets `is_deleted=true` in Silver rather than erasing audit history.

**Q19. What happens if Debezium Connect restarts mid-stream?**
Offsets (last committed WAL LSN) are stored in `_banking_connect_offsets` (and `CdcOffsetState` locally). Upon restart, Debezium resumes from the last committed LSN (`emit_cdc_stream_with_tombstones` skips `lsn <= state.last_lsn`) with zero data loss.

**Q20. What is the risk of an inactive replication slot in PostgreSQL?**
PostgreSQL retains WAL segments until the slot acknowledges consumption. If Debezium stays offline for days, retained WAL can exhaust disk space. We mitigate this via `heartbeat.interval.ms=10000` and monitoring `pg_replication_slots`.

**Q21. Why use Avro + Schema Registry instead of raw JSON?**
Avro provides compact binary encoding, explicit schema contracts, and 5-byte magic+schema_id wire framing (`serialize_confluent_avro`) so Schema Registry enforces compatibility before producers can break consumers.

**Q22. How does `transaction_cdc_v2.avsc` achieve BACKWARD compatibility over `v1`?**
New fields (`device_fingerprint` and `risk_flag_v2`) include explicit defaults (`null` and `"unassessed"`), allowing a `v2` reader to deserialize `v1` records seamlessly (`test_avro_serialization_and_backward_compatibility`).

**Q23. What change would break BACKWARD compatibility?**
Adding a required field without a `default` or changing a field's type incompatibly (`check_backward_compatibility` flags this).

**Q24. How do `initial` snapshots work in Debezium without locking OLTP writes?**
Debezium opens a repeatable-read snapshot transaction, records the current WAL LSN, streams consistent table rows (`op="r"`), and then seamlessly switches to WAL streaming from that LSN—deduplicating any overlap.

## Section C: Spark Structured Streaming, Watermarking & Delivery Guarantees (Q25–Q38)
**Q25. Explain the Bronze, Silver, and Gold layers in `spark_jobs/streaming/pipeline.py`.**
Bronze appends raw parsed CDC envelopes partitioned by `event_date`. Silver validates records (routing invalid ones to DLQ), deduplicates per micro-batch, and executes idempotent Delta `MERGE INTO`. Gold computes 1-hour tumbling and 5-minute sliding window aggregations.

**Q26. How do you prevent late-arriving stale events from overwriting newer records?**
In `deduplicate_latest_cdc` and `merge_silver_transactions`, updates are ordered/guarded by `(updated_at, cdc_lsn)`. Delta `MERGE INTO` only updates when `source.updated_at > target.updated_at OR (source.updated_at = target.updated_at AND source.cdc_lsn >= target.cdc_lsn)`.

**Q27. What is event-time vs processing-time, and why does it matter in banking?**
`event_time` is when the payment occurred at the terminal/channel; `ingest_ts` is when Spark read it. Network delays can delay `ingest_ts` by minutes/hours; business volume reports must aggregate on `event_time`.

**Q28. How does Spark watermarking (`withWatermark("event_time", "15 minutes")`) work?**
Spark tracks `max(event_time)` seen and drops/evicts stateful aggregation state older than `watermark = max_event_time - 15 minutes`, bounding RocksDB/JVM state memory.

**Q29. Distinguish tumbling vs sliding windows in your Gold layer.**
`compute_tumbling_and_sliding_metrics` uses non-overlapping `1 hour` tumbling windows for hourly currency summaries and overlapping `5 minutes` windows sliding every `1 minute` for real-time payment channel monitoring.

**Q30. How does Spark checkpointing enable fault recovery?**
`checkpointLocation` persists source offset logs and commit metadata per `batch_id`. On restart after crash, Spark replays uncommitted offsets cleanly.

**Q31. What are the actual delivery guarantees of your pipeline?**
Source-to-Bronze is **at-least-once**; Bronze-to-Silver Delta is **effectively-once** (at-least-once execution + idempotent `MERGE INTO` on `transaction_id` + LSN guard); ClickHouse sink is **at-least-once** deduplicated asynchronously by `ReplacingMergeTree`.

**Q32. Why shouldn't you blindly claim "end-to-end exactly-once"?**
True exactly-once across heterogeneous external systems (Postgres + Kafka + Spark + ClickHouse + Redis) requires distributed two-phase commit or idempotent sinks. Being honest about at-least-once + idempotent `MERGE`/`ReplacingMergeTree` reflects real production engineering.

**Q33. How do you handle data skew in Spark joins?**
For stream-static dimension joins (`enrich_with_dimensions`), small dimension tables (`branches`, `merchants`) are wrapped in `F.broadcast(...)` to eliminate shuffle skew on `transactions`.

**Q34. What causes backpressure in Spark Structured Streaming and how do you control it?**
Slow downstream sinks or small shuffle partitions cause micro-batch duration to exceed trigger interval. You control it with `maxOffsetsPerTrigger` / `maxFilesPerTrigger`, tuning `spark.sql.shuffle.partitions`, and Delta `OPTIMIZE`.

**Q35. What is a stream-static join and what is its limitation?**
Joining a streaming `DataFrame` with a static dimension `DataFrame`. Static broadcast tables refresh per micro-batch (or driver restart) and do not automatically trigger retroactive updates for historical stream rows when a dimension changes later.

**Q36. Why do you `cache()` and `unpersist()` `batch_df` inside `foreachBatch`?**
`foreachBatch` writes to Bronze, validates/splits DLQ, and merges into Silver. Caching `batch_df` prevents Spark from re-reading Kafka/JSON files 3 times per micro-batch, and `unpersist()` frees executor memory immediately.

**Q37. How does graceful shutdown work in Spark Structured Streaming?**
Stop active queries cleanly (`query.stop()`) or enable `spark.streaming.stopGracefullyOnShutdown=true` so the in-flight micro-batch finishes committing before JVM exit.

**Q38. How do you handle schema evolution in Spark + Delta Lake?**
Enabling `spark.databricks.delta.schema.autoMerge.enabled=true` on controlled Silver `MERGE` allows backward-compatible new columns (`device_fingerprint`, `risk_flag_v2` from Avro v2) to evolve without breaking existing columns, while rejecting unmapped breaking types.

## Section D: Database Design, Indexing, SQL Optimization & Warehousing (Q39–Q53)
**Q39. How does your database enforce double-entry accounting?**
`LedgerService.post_transaction()` creates at least two `transaction_entries` (`DEBIT` and `CREDIT`), verifies `SUM(DEBIT) == SUM(CREDIT)` via `validate_balanced_entries()`, and updates both accounts inside one atomic transaction.

**Q40. Why reject Python `float` in `quantize_money()`?**
`0.1 + 0.2 == 0.30000000000000004` in binary floating point. Over millions of banking rows, float drift breaks penny-exact ledger reconciliation (`DQ-025`).

**Q41. How do idempotency keys work?**
`transactions.idempotency_key` has a `UNIQUE` constraint. If a client retries due to timeout, `LedgerService` detects the existing row and returns it without debiting the customer twice.

**Q42. What indexes did you design in `02_performance_indexes.sql` and why?**
Composite B-tree indexes (`(event_time DESC, status)`, `(customer_id, event_time DESC)`), partial indexes (`WHERE status IN ('pending', 'authorized')` and `WHERE status = 'active'` to keep index size tiny), and a `BRIN` index on `transactions(event_time)` for append-mostly time-range scans.

**Q43. Why partition `transactions` by month on `event_time`?**
Enables PostgreSQL partition pruning on date-range queries, fast archival/drop of expired partitions without `VACUUM` bloat, and smaller active B-tree indexes fitting in RAM.

**Q44. Explain SCD Type 1 vs SCD Type 2 in `analytics/warehouse_scd.py`.**
`dim_branch`, `dim_merchant`, and `dim_account_scd1` use SCD1 (overwrite current values). `dim_customer_scd2` uses SCD2 (`row_hash`, `valid_from`, `valid_to`, `is_current`) so upgrading a customer from `retail` to `private_wealth` preserves historical segment attribution.

**Q45. How do recursive CTEs help in banking analytics (`Q19`, `Q20`)?**
`WITH RECURSIVE` builds continuous daily calendar spines and 24-hour UTC spines so days/hours with zero transactions appear as `0` instead of disappearing from time-series charts.

**Q46. How did you optimize analytical SQL queries and validate with `EXPLAIN ANALYZE`?**
`query_runner.py` compares full-table scans + joins against pre-aggregated summary tables (`agg_daily_currency_summary` / ClickHouse MVs) and captures `EXPLAIN ANALYZE` execution plans and wall-clock speedups.

**Q47. Explain `ROW_NUMBER()` vs `RANK()` vs `DENSE_RANK()` in your queries.**
In `Q06`/`Q08`, `ROW_NUMBER()` assigns unique sequential positions for pagination/top-N filtering (`rn <= 5`), `RANK()` leaves gaps on ties, and `DENSE_RANK()` assigns consecutive ranks for customer lifetime value tiers.

**Q48. How do you detect burst/velocity fraud anomalies in SQL (`Q13`)?**
Using `LAG(event_time) OVER (PARTITION BY customer_id ORDER BY event_time)` and filtering `EXTRACT(EPOCH FROM (ev_ts - prev_ts)) < 60`.

**Q49. How does Delta Lake time travel work?**
Delta stores immutable Parquet data files plus an ordered JSON transaction log (`_delta_log/00000...json`). `read_time_travel(spark, path, version=0)` reconstructs the exact file snapshot from commit 0 (`test_spark_structured_streaming_bronze_silver_gold_and_time_travel`).

**Q50. Why do you run `OPTIMIZE` and `VACUUM` on Delta Lake (`DAG 06`)?**
Streaming micro-batches create many small Parquet files ("small file problem"). `OPTIMIZE` compacts them into ~1GB/optimal files; `VACUUM(retention_hours=168)` safely deletes obsolete files older than 7 days without breaking active time-travel readers.

**Q51. How does ClickHouse `ReplacingMergeTree` handle duplicate CDC deliveries?**
It asynchronously merges parts with identical sorting key `(currency, event_time, transaction_id)`, keeping the row with the highest `updated_at`. Queries needing immediate deduplication before background merge use `FINAL` or query `SummingMergeTree` MVs.

**Q52. Why is Redis never used as the authoritative financial ledger?**
Redis is an in-memory cache with optional persistence and eviction/TTL policies. Using it as a cache-aside accelerator (`60s` TTL) with in-memory fallback guarantees Redis outages never corrupt financial balances.

**Q53. How do you avoid cache stampedes or stale data in Redis?**
Short configurable TTL (`REDIS_TTL_SECONDS=60`) plus prefix invalidation (`invalidate_prefix("analytics:")`) after batch/warehouse loads.

## Section E: Data Quality, Airflow, Monitoring, Recovery & System Ops (Q54–Q78)
**Q54. How is your Data Quality Score calculated?**
`0.70 * (rules_passed / total_rules * 100) + 0.30 * avg(rule_record_pass_rate)`, combining binary rule SLA compliance with record-level pass rate across all **52 rules** (`quality/framework.py`).

**Q55. Give examples of financial & governance rules in your 52-rule suite.**
`DQ-025` verifies `SUM(DEBIT) == SUM(CREDIT)` per transaction; `DQ-026` verifies >= 2 ledger entries per transaction; `DQ-033`/`DQ-034` enforce masked national IDs (`****`) and masked card PANs (`XXXX`); `DQ-037`/`DQ-038` verify payment/settlement timestamps occur after loan disbursement and account opening; `DQ-040`/`DQ-043` enforce balance bounds and loan payment arithmetic.

**Q56. How does quarantine reprocessing avoid infinite loops?**
Quarantined records in `quarantined_transactions.jsonl` undergo deterministic remediation (`reprocess_quarantined_records`) and are re-evaluated by the same 52-rule validator; unrecoverable rows stay in a separate post-reprocess quarantine rather than looping indefinitely.

**Q57. Why keep Spark Structured Streaming outside Apache Airflow?**
Airflow is a batch DAG orchestrator optimized for cron/interval workflows, not sub-second continuous streams. Running streaming externally and using Airflow for hourly/daily reconciliation, SCD sync, DQ sweeps, and Delta maintenance keeps both systems reliable.

**Q58. How do your Airflow DAGs guarantee idempotent backfills?**
`DAG 02` uses `INSERT OR REPLACE` / `MERGE` semantics and accepts parameterized `dag_run.conf["source_dir"]` with `max_active_runs=1` on reconciliation (`DAG 01`), so re-running an interval produces identical warehouse state.

**Q59. What Prometheus metrics and alert rules did you configure?**
Metrics include `banking_transactions_per_second`, `banking_kafka_consumer_lag_records`, `banking_spark_processing_rows_per_sec`, `banking_e2e_processing_latency_seconds`, `banking_dlq_events_total`, `banking_api_request_latency_seconds`, and `banking_redis_cache_hit_rate_pct`. Alerts trigger on lag > 10K, P95 latency > 3s, DLQ spikes, and Spark batch failures.

**Q60. How does FastAPI protect non-public endpoints and prevent abuse?**
`require_api_key` checks `X-API-Key` on mutation/trigger endpoints (`POST /api/v1/reconciliation/run`, `POST /api/v1/data-quality/run`), `slowapi` enforces per-IP rate limits (`120/minute`), and structured logs mask PII.

**Q61. How do you ensure the React dashboard never displays fabricated live metrics?**
Every chart fetches from FastAPI (`overview`, `daily-volume`, `data-quality`, `pipeline-status`, `reconciliation`), and Streaming Analytics explicitly tags `source_label` (`measured_benchmark` vs `not_benchmarked_yet`).

**Q62. How do you handle Docker virtualization failure on Windows dev laptops?**
Three-mode execution: Lightweight Local Mode (Windows native PySpark + Delta + DuckDB + FastAPI + React), Full Docker Mode (12-service Compose with profiles), and GitHub Actions Linux Integration Mode (Postgres 16 + Redis + ClickHouse + Spark).

**Q63. How would you handle a sudden 10x traffic spike in production?**
Increase Kafka partitions, scale Spark executor pods/cores (autoscaling on Kafka consumer lag), batch ClickHouse inserts (e.g., 10K-row chunks to minimize part fragmentation), and scale stateless FastAPI replicas behind a load balancer.

**Q64. How do you optimize cloud cost for this architecture?**
Use Delta Lake on S3/MinIO object storage (separating compute from storage), spot/preemptible instances for stateless Spark executors, ClickHouse TTL/cold storage tiering for old partitions, and S3 lifecycle rules after `VACUUM`.

**Q65. What happens if PostgreSQL connection drops mid-transaction?**
`atomic_session()` rolls back the uncommitted transaction (`session.rollback()`) so neither partial account balance updates nor unbalanced ledger entries are persisted (`test_money_rejects_floats_and_unbalanced_entries`).

**Q66. How do you test recovery from a Spark crash?**
Kill or stop the streaming query mid-stream, add or leave uncheckpointed batches, restart with the same `checkpointLocation`, and verify zero missing and zero duplicate business keys in Silver (`transaction_id` uniqueness + reconciliation).

**Q67. How do you prevent sensitive PII from leaking into logs or CSV exports?**
`mask_account_number` and `mask_email` (`config/logging.py`) mask identifiers before API responses/logs, and `DQ-033`/`DQ-034` audit stored tables for unmasked tokens.

**Q68. Why use `slowapi` rate limiting on FastAPI?**
Protects analytical DuckDB/ClickHouse and PostgreSQL connection pools from accidental dashboard polling storms or abusive API clients.

**Q69. How do you validate schema evolution in CI before deployment?**
`test_avro_serialization_and_backward_compatibility` runs `check_backward_compatibility(v1, v2)` on every PR, failing CI if a field lacks a default value.

**Q70. What is the difference between `spark.sql.shuffle.partitions` in dev vs prod?**
In dev/local mode we set `8` (or `2` in tests) to avoid creating 200 tiny tasks on 8 cores; in production multi-TB clusters we tune it to `2x–4x` total executor cores or enable Adaptive Query Execution (`spark.sql.adaptive.enabled=true`).

**Q71. How do you reconcile source OLTP vs analytical warehouse?**
`reconcile_oltp_vs_analytical()` compares exact transaction counts, `Decimal` USD total volumes, and checks `transaction_entries` for any transaction where `SUM(DEBIT) != SUM(CREDIT)`.

**Q72. What is the difference between `status='reversed'` and `status='refunded'` in banking?**
Reversals typically void an authorization/settlement prior to clearing cycle completion, whereas refunds issue a separate compensating credit posting back to the cardholder/source account after settlement.

**Q73. Why use `ReplacingMergeTree(updated_at)` instead of `MergeTree` in ClickHouse?**
At-least-once streaming writes or replay jobs can re-insert the same `transaction_id` or emit status updates (`authorized` -> `settled`). `ReplacingMergeTree(updated_at)` deduplicates by sorting key keeping the latest `updated_at`.

**Q74. How do you keep generated test/benchmark data out of GitHub?**
`.gitignore` excludes `data/generated/`, `data/delta/`, `data/checkpoints/`, `data/local_db/`, `*.parquet`, `*.duckdb`, and `*.sqlite`, while keeping small `data/samples/` or `data/fixtures/` cleanly bounded.

**Q75. Why separate `ci-lightweight.yml` and `ci-integration.yml`?**
Fast PR feedback (< 2 min) for Ruff, unit/recovery tests, and React Vite build without waiting for heavy database/ClickHouse/Spark container pulls, while full integration runs on main/dispatch.

**Q76. How does `LedgerService` prevent race conditions on concurrent account debits?**
In PostgreSQL, `_lock_account()` executes `SELECT ... FOR UPDATE`, serializing concurrent debits on the same account row so `available_balance` checks cannot double-spend.

**Q77. Why use `uuid5` deterministic IDs in the synthetic generator?**
`uuid5` produces stable, reproducible UUIDs for `seed=42`, allowing deterministic diffing across benchmark runs and idempotent re-seeding without duplicate primary key errors.

**Q78. Why did you replace `failOnDataLoss=false` with configurable `failOnDataLoss=true` on the Kafka financial stream?**
- *Short answer*: Banking ledgers cannot silently skip lost Kafka offsets when retention expires.
- *Detailed explanation*: `config/settings.py` defaults `kafka_fail_on_data_loss=True`, and `spark_jobs/streaming/pipeline.py` increments `banking_kafka_data_gap_detected_total` (`HighKafkaDataGapDetected` Prometheus alert) whenever an offset gap occurs, forcing controlled Bronze/snapshot replay instead of silent financial undercounting.

## Section F: AWS Lakehouse, Glue, Redshift, dbt & Real-World Failures (Q79–Q90)

**Q79. Why shouldn't Amazon Redshift `COPY` point directly to an S3 Delta Lake folder?**
- *Short answer*: Raw S3 folders hold uncommitted, superseded, or logically deleted Parquet files from `MERGE INTO` / `OPTIMIZE` prior to `VACUUM`.
- *Detailed explanation*: Reading raw files directly would double-count updated transactions. `storage/delta/manifest_exporter.py` parses `_delta_log/*.json` (`add` minus `remove` actions) at an exact `versionAsOf` snapshot, checks row count and exact `Decimal` USD total, and publishes an atomic Redshift `COPY MANIFEST` JSON (`warehouse/redshift/02_copy_and_merge.sql`).

**Q80. How do `dbt` models maintain local DuckDB parity with Amazon Redshift Serverless?**
`dbt_project/` defines database-agnostic SQL using macros in `macros/money_precision.sql` and `macros/as_of_join.sql` (`SHA2` on Redshift vs `SHA256` on DuckDB, `TO_CHAR` vs `STRFTIME`), enabling all 26 models (14 tables, 11 views, incremental `fct_transactions`), `snap_customers` SCD Type 2 snapshots, and 37 schema/ledger data tests to execute locally on DuckDB (`dbt run && dbt test`) and parse cleanly targeting `dbt-redshift`.

**Q81. How does your event-driven AWS Lambda + SQS + Step Functions pipeline avoid duplicating scheduled Airflow/MWAA work?**
- *Short answer*: Clear S3 prefix ownership plus persistent idempotency locking (`IdempotencyRegistry`).
- *Detailed explanation*: `aws/event_driven/lambda_handler.py` only claims EventBridge S3 ObjectCreated notifications under `raw/` and `bronze/`, returning `batchItemFailures` to SQS DLQ on downstream failure and ignoring `gold/` or `redshift_staging/` paths owned by scheduled Airflow/MWAA DAGs.

**Q82. Explain `DISTKEY`, `COMPOUND SORTKEY`, and when to choose `DISTSTYLE AUTO` in Redshift.**
`dw_banking.fact_transactions` uses `DISTKEY(customer_id)` (co-locating joins with `dim_customer`) and `COMPOUND SORTKEY(event_date, currency, status)` for zone-map pruning (`docs/redshift-optimization.md`). `DISTSTYLE AUTO` is preferable when workloads evolve rapidly without a fixed dominant join key.

**Q83. How does AWS Lake Formation governance protect PII in your synthetic lakehouse?**
`quality/governance.py` models row-level country predicates (`country = 'Qatar'` / `'UAE'`) paired with column-level masking (`email`, `phone`, `source_account_id` masked) and column denial (`role_bi_viewer` denied `national_id_masked`), verifiable offline before Terraform deployment (`tests/unit/test_governance_and_aws_artifacts.py`).

**Q84. How do you reuse PySpark transformation logic between streaming and AWS Glue without mocking cloud execution?**
Core logic lives in `spark_jobs/transformations/cdc_processor.py` (`validate_and_split_transactions`, `deduplicate_latest_cdc`, `compute_comprehensive_gold_metrics`). The 8 jobs in `aws/glue/jobs/` wrap that shared module via `aws/glue/common.py` (`awsglue.Job` when on AWS Glue 4.0, or `local_pyspark_validation` fallback when validating offline).

**Q85. How did your Iceberg compatibility demo avoid breaking Delta Lake?**
`storage/iceberg_demo.py` reads committed Parquet data into an isolated `iceberg/` path (`v1.metadata.json` + Zstd Parquet + manifest summary), demonstrating catalog metadata interchangeability without touching `_delta_log/`.

**Q86. Why keep all expensive Terraform AWS modules (`MSK`, `RDS`, `EMR`, `Redshift`, `MWAA`) disabled by default?**
Prevents accidental cloud billing in portfolio/CI checkouts (`infrastructure/terraform/variables.tf` sets `enabled = false` and dev budgets cap at `$50/month`), while still passing `terraform fmt` and offline `terraform validate` in GitHub Actions.

**Q87. What happens to `fct_transactions` during incremental runs in dbt if a late transaction update arrives?**
`fct_transactions.sql` uses `materialized='incremental'`, `unique_key='transaction_id'`, and `incremental_strategy='delete+insert'`, deleting old versions by key and inserting the newly reconciled row alongside `int_customer_as_of_attributes` (point-in-time SCD2 join).

**Q88. How do your drill-down UI views trace an aggregate metric back to ledger verification?**
Clicking any Currency card or Recent Transaction on `OverviewPage` navigates to `TransactionsPage` filtered or focused on `transaction_id`, calling `GET /api/v1/transactions/{id}` which returns masked accounts, balanced `DEBIT/CREDIT` legs, `status_history`, per-transaction `validation_checks`, and end-to-end `lineage_path`.

**Q89. How do you detect and prevent schema drift between Debezium producers and consumers?**
Confluent Schema Registry enforces `BACKWARD` compatibility (`transaction_cdc_v1.avsc` -> `v2.avsc`), `validate_json_cdc_contract()` explicitly validates JSON mode envelopes, and `quality/contracts/transactions_contract_v2.yaml` guards allowed currency enums and decimal constraints.

**Q90. Summarize the AWS Glue CloudWatch EMF and Prometheus SLA instrumentation.**
`monitoring/cloudwatch.py` emits AWS CloudWatch Embedded Metric Format (EMF) structured JSON (host CPU, RSS memory, freshness lag, records processed, SLA breach flags) while updating `banking_data_freshness_lag_seconds`, `banking_sla_breaches_total`, and `banking_process_memory_mb` scraped by Prometheus (`alert_rules.yml`).

---

## Live 5-Minute Recruiter & Technical Interview Demo Script
1. **Architecture Walkthrough (45s)**: Show `README.md` / `docs/architecture.md` diagram explaining PostgreSQL WAL -> Debezium -> Kafka -> Spark Bronze/Silver/Gold -> Delta/DuckDB/ClickHouse + AWS reference path (`RDS -> MSK -> EMR -> S3/Glue -> Redshift/dbt`).
2. **Data Integrity Proof (60s)**: Run deterministic generator & show `test_money_rejects_floats_and_unbalanced_entries` + `dbt test` (`assert_double_entry_ledger_balanced`).
3. **CDC Crash & Recovery Proof (60s)**: Explain `process_cdc_microbatch` crash-between-Bronze-and-Silver recovery (`tests/unit/test_kafka_decoder_and_sink_recovery.py`) showing 15 raw Bronze rows deduplicated cleanly to 5 Silver rows.
4. **Live UI & Drill-Down (90s)**: Open React Dashboard (`http://localhost:5173`), click a Currency card (`QAR`) or Recent Transaction, open the Drawer showing balanced `DEBIT/CREDIT` entries, DQ checks, and 4-hop lineage, then inspect Data Quality (52 rules) & Infrastructure recovery status.
5. **Performance & Cost Tradeoffs (45s)**: Contrast Spark cold start vs warm micro-batch throughput, raw scan vs pre-aggregated summary query speedup (`benchmarks/results/`), and serverless auto-stop cost guardrails.

## Architecture Tradeoffs, Real Failures Encountered & Scaling Decisions
- **Failures Actually Encountered & Fixed During Implementation**:
  1. **Windows PySpark `PythonRunner` socket crash**: `spark.createDataFrame(...)` inside Python tests crashed worker processes on Windows/Python 3.12 (`EOFException`), resolved by exporting `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` to `sys.executable` in `Settings.configure_spark_env()` and preferring JVM-native `spark.read.text` / `spark.read.parquet` readers.
  2. **`DQ-037` / `DQ-038` Temporal Integrity Catch**: Expanding the DQ suite to 52 rules immediately surfaced `9,461` transactions whose `event_time` preceded `accounts.opened_at` and `384` `loan_payments` before `loans.disbursed_at` because synthetic generator used `anchor_time` instead of `anchor_time - 365 days` for account opening and loan origination. Fixed root cause in `generators/engine.py`.
  3. **`dbt` Snapshot Ref Ordering & Redshift Offline Compilation**: `snap_customers` initially used `ref('stg_customers')` (causing a failure before the first `dbt run`), fixed by pointing `snap_customers` directly at `source('banking_raw', 'customers')`; and `dbt compile --target redshift` failed offline due to `is_incremental()` TCP introspection, resolved cleanly with `dbt parse --target redshift` in CI.
  4. **Prometheus Gauge Label Mismatch**: `monitoring/cloudwatch.py` initially called `.labels(layer=...)` on unlabelled `DATA_FRESHNESS_LAG_SECONDS` (`ValueError`), caught cleanly by `test_api_and_cache.py`.
  5. **Docker Virtualization Blocked Locally**: Windows host lacked nested virtualization (`hasNoVirtualization: true`), handled via 3-mode isolation (`lightweight` local Spark+DuckDB+dbt, Docker Compose `streaming` profile, and Ubuntu GitHub Actions live container CI).
- **Scaling Decisions**: Scale Kafka partitions proportionally by `customer_id` key, tune `spark.sql.shuffle.partitions` + `maxOffsetsPerTrigger`, compact Delta micro-batch files via `DAG 06`, and serve hot aggregates from Redis + Redshift materialized views (`mv_daily_currency_summary`).
