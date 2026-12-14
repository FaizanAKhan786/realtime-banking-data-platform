"""Prometheus operational metrics registry for the banking streaming platform."""

from __future__ import annotations

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

TRANSACTIONS_PROCESSED_TOTAL = Counter(
    "banking_transactions_processed_total",
    "Total banking transactions processed by status and currency",
    ["currency", "status", "channel"],
)
TRANSACTIONS_PER_SECOND = Gauge(
    "banking_transactions_per_second",
    "Observed transactions per second",
)
KAFKA_CONSUMER_LAG = Gauge(
    "banking_kafka_consumer_lag_records",
    "Kafka consumer lag per topic partition group",
    ["topic", "consumer_group"],
)
SPARK_INPUT_RATE = Gauge(
    "banking_spark_input_rows_per_sec",
    "Spark Structured Streaming input rows per second",
)
SPARK_PROCESSING_RATE = Gauge(
    "banking_spark_processing_rows_per_sec",
    "Spark Structured Streaming processing rows per second",
)
EVENT_TIME_DELAY_SECONDS = Histogram(
    "banking_event_time_delay_seconds",
    "Delay between transaction event_time and Spark ingestion time",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0),
)
E2E_PROCESSING_LATENCY_SECONDS = Histogram(
    "banking_e2e_processing_latency_seconds",
    "End-to-end CDC to analytical warehouse latency",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)
SPARK_FAILED_BATCHES_TOTAL = Counter(
    "banking_spark_failed_batches_total",
    "Total failed Spark micro-batches",
)
DUPLICATE_EVENTS_DETECTED_TOTAL = Counter(
    "banking_duplicate_events_detected_total",
    "Total duplicate CDC events filtered by deduplication",
)
DATA_QUALITY_FAILURES_TOTAL = Counter(
    "banking_data_quality_failures_total",
    "Total records failing data quality rules",
    ["rule_id"],
)
DLQ_EVENTS_TOTAL = Counter(
    "banking_dlq_events_total",
    "Total events routed to dead-letter queue",
    ["reason"],
)
API_REQUEST_LATENCY_SECONDS = Histogram(
    "banking_api_request_latency_seconds",
    "FastAPI HTTP request duration in seconds",
    ["method", "path", "status_code"],
)
REDIS_CACHE_HIT_RATE = Gauge(
    "banking_redis_cache_hit_rate_pct",
    "Redis/analytics cache hit rate percentage",
)
CLICKHOUSE_QUERY_DURATION_SECONDS = Histogram(
    "banking_olap_query_duration_seconds",
    "Analytical OLAP query duration",
    ["query_name"],
)
POSTGRES_ACTIVE_CONNECTIONS = Gauge(
    "banking_postgres_active_connections",
    "Active operational database connections",
)
PROCESS_MEMORY_MB = Gauge(
    "banking_process_memory_mb",
    "API/pipeline process RSS memory in MB",
)
DATA_GAP_DETECTED_TOTAL = Counter(
    "banking_kafka_data_gap_detected_total",
    "Count of detected missing Kafka offsets or data-loss exceptions",
    ["topic"],
)
RECONCILIATION_EXCEPTIONS_TOTAL = Counter(
    "banking_reconciliation_exceptions_total",
    "Total reconciliation mismatches or ledger imbalances detected",
)
GLUE_JOB_FAILURES_TOTAL = Counter(
    "banking_glue_job_failures_total",
    "Total AWS Glue job failures reported",
    ["job_name"],
)
REDSHIFT_QUERY_DURATION_SECONDS = Histogram(
    "banking_redshift_query_duration_seconds",
    "Redshift or warehouse analytical query runtime in seconds",
    ["query_name"],
)
DATA_FRESHNESS_LAG_SECONDS = Gauge(
    "banking_data_freshness_lag_seconds",
    "Age in seconds of the newest committed analytical transaction",
)
SLA_BREACHES_TOTAL = Counter(
    "banking_sla_breaches_total",
    "Count of pipeline freshness or latency SLA breaches",
    ["sla_name"],
)


def render_prometheus_metrics() -> tuple[bytes, str]:
    """Serialize all registered Prometheus metrics."""
    return generate_latest(), CONTENT_TYPE_LATEST
