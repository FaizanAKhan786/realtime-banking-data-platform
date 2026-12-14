"""AWS CloudWatch EMF instrumentation & Prometheus gauge synchronization helpers."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import psutil

from config.logging import get_logger
from monitoring.metrics import (
    DATA_FRESHNESS_LAG_SECONDS,
    PROCESS_MEMORY_MB,
    SLA_BREACHES_TOTAL,
)

logger = get_logger("monitoring.cloudwatch")


def emit_cloudwatch_pipeline_metrics(
    *,
    stage: str,
    freshness_lag_seconds: float,
    records_processed: int,
    failed_records: int,
    estimated_cost_usd_per_million: float = 0.0,
) -> dict[str, Any]:
    """Update Prometheus freshness/SLA metrics and emit CloudWatch EMF structured log."""
    DATA_FRESHNESS_LAG_SECONDS.set(max(0.0, freshness_lag_seconds))
    sla_breached = freshness_lag_seconds > 300.0
    if sla_breached:
        SLA_BREACHES_TOTAL.labels(sla_name=f"{stage}_freshness_5m").inc()

    proc = psutil.Process()
    cpu_pct = psutil.cpu_percent(interval=None)
    mem_mb = round(proc.memory_info().rss / (1024 * 1024), 2)
    PROCESS_MEMORY_MB.set(mem_mb)

    emf = {
        "_aws": {
            "Timestamp": int(datetime.now(UTC).timestamp() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": "BankingPlatform/Pipeline",
                    "Dimensions": [["Stage"]],
                    "Metrics": [
                        {"Name": "FreshnessLagSeconds", "Unit": "Seconds"},
                        {"Name": "RecordsProcessed", "Unit": "Count"},
                        {"Name": "FailedRecords", "Unit": "Count"},
                        {"Name": "HostCpuPercent", "Unit": "Percent"},
                        {"Name": "ProcessMemoryMB", "Unit": "Megabytes"},
                        {"Name": "EstimatedCostPerMillionUSD", "Unit": "None"},
                    ],
                }
            ],
        },
        "Stage": stage,
        "FreshnessLagSeconds": freshness_lag_seconds,
        "RecordsProcessed": records_processed,
        "FailedRecords": failed_records,
        "HostCpuPercent": cpu_pct,
        "ProcessMemoryMB": mem_mb,
        "EstimatedCostPerMillionUSD": estimated_cost_usd_per_million,
        "sla_breached": sla_breached,
    }
    logger.info("cloudwatch_emf_metric", emf_json=json.dumps(emf))
    return emf
