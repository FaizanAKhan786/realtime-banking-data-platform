"""Shared AWS Glue PySpark runtime wrapper supporting AWS Glue & local Spark parity."""

from __future__ import annotations

import json
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import SparkSession

from config.logging import get_logger
from monitoring.metrics import GLUE_JOB_FAILURES_TOTAL
from spark_jobs.session import build_spark_session

logger = get_logger("aws.glue")


def parse_glue_args(argv: list[str] | None = None) -> dict[str, str]:
    """Parse AWS Glue `--KEY value` CLI arguments with safe local defaults."""
    raw = argv if argv is not None else sys.argv[1:]
    parsed: dict[str, str] = {}
    i = 0
    while i < len(raw):
        token = raw[i]
        if token.startswith("--"):
            key = token.lstrip("-")
            if i + 1 < len(raw) and not raw[i + 1].startswith("--"):
                parsed[key] = raw[i + 1]
                i += 2
                continue
            parsed[key] = "true"
        i += 1
    return parsed


def run_glue_job(
    job_name: str,
    handler: Callable[[SparkSession, dict[str, str]], dict[str, Any]],
    args: dict[str, str] | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Execute a Glue transformation with CloudWatch EMF logging and failure tracking."""
    job_args = args if args is not None else parse_glue_args()
    owned_spark = spark is None
    session = spark or build_spark_session(app_name=f"Glue-{job_name}")
    started_at = datetime.now(UTC)

    try:
        try:
            from awsglue.context import GlueContext  # type: ignore[import-not-found]
            from awsglue.job import Job  # type: ignore[import-not-found]

            glue_ctx = GlueContext(session.sparkContext)
            glue_job = Job(glue_ctx)
            glue_job.init(job_name, job_args)
            metrics = handler(session, job_args)
            glue_job.commit()
            runtime_env = "aws_glue"
        except ImportError:
            metrics = handler(session, job_args)
            runtime_env = "local_pyspark_validation"

        result = {
            "job_name": job_name,
            "runtime_env": runtime_env,
            "status": "SUCCEEDED",
            "started_at": started_at.isoformat(),
            "finished_at": datetime.now(UTC).isoformat(),
            "metrics": metrics,
        }
        logger.info("glue_job_succeeded", **result)
        return result
    except Exception as exc:
        GLUE_JOB_FAILURES_TOTAL.labels(job_name=job_name).inc()
        logger.error("glue_job_failed", job_name=job_name, error=str(exc))
        raise
    finally:
        if owned_spark:
            session.stop()


def build_cloudwatch_emf_payload(
    namespace: str, metrics: dict[str, float], dimensions: dict[str, str]
) -> str:
    """Build an AWS CloudWatch Embedded Metric Format (EMF) JSON log line."""
    payload: dict[str, Any] = {
        "_aws": {
            "Timestamp": int(datetime.now(UTC).timestamp() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": namespace,
                    "Dimensions": [list(dimensions.keys())],
                    "Metrics": [{"Name": k, "Unit": "Count"} for k in metrics],
                }
            ],
        },
        **dimensions,
        **metrics,
    }
    return json.dumps(payload)
