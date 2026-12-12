"""Spark Structured Streaming Bronze -> Silver -> Gold Delta Lake pipeline."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from config.logging import configure_logging, get_logger
from config.settings import Settings, get_settings
from spark_jobs.session import build_spark_session
from spark_jobs.transformations.cdc_processor import (
    compute_tumbling_and_sliding_metrics,
    deduplicate_latest_cdc,
    parse_cdc_envelopes,
    validate_and_split_transactions,
)

logger = get_logger("spark_jobs.streaming")


def merge_silver_transactions(spark: SparkSession, batch_df: DataFrame, silver_path: Path) -> int:
    """Idempotently MERGE micro-batch CDC updates into Silver Delta table.

    Prevents out-of-order / late-arriving stale updates from overwriting newer state
    by requiring incoming (updated_at, cdc_lsn) >= target (updated_at, cdc_lsn).
    """
    dedup_df = deduplicate_latest_cdc(batch_df)
    count = dedup_df.count()
    if count == 0:
        return 0

    silver_str = str(silver_path.resolve())
    if not DeltaTable.isDeltaTable(spark, silver_str):
        (
            dedup_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("event_date")
            .save(silver_str)
        )
        return count

    delta_tbl = DeltaTable.forPath(spark, silver_str)
    (
        delta_tbl.alias("target")
        .merge(
            dedup_df.alias("source"),
            "target.transaction_id = source.transaction_id",
        )
        .whenMatchedUpdate(
            condition=(
                "(source.updated_at > target.updated_at) OR "
                "(source.updated_at = target.updated_at AND "
                "coalesce(source.cdc_lsn, 0) >= coalesce(target.cdc_lsn, 0))"
            ),
            set={
                "status": "source.status",
                "amount": "source.amount",
                "fee_amount": "source.fee_amount",
                "usd_equivalent_amount": "source.usd_equivalent_amount",
                "cdc_op": "source.cdc_op",
                "cdc_lsn": "source.cdc_lsn",
                "cdc_ts_ms": "source.cdc_ts_ms",
                "updated_at": "source.updated_at",
                "is_deleted": "source.is_deleted",
                "risk_flag_v2": "source.risk_flag_v2",
                "device_fingerprint": "source.device_fingerprint",
                "ingest_ts": "source.ingest_ts",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return count


def run_streaming_pipeline(
    source_mode: str = "file",
    input_dir: Path | None = None,
    once: bool = True,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Execute Spark Structured Streaming Bronze -> Silver -> Gold pipeline."""
    cfg = settings or get_settings()
    spark = build_spark_session(settings=cfg, enable_kafka=(source_mode == "kafka"))

    delta_base = cfg.delta_base_path.resolve()
    ckpt_base = cfg.checkpoint_base_path.resolve()
    bronze_path = delta_base / "bronze" / "transactions_cdc"
    silver_path = delta_base / "silver" / "transactions"
    dlq_path = cfg.quarantine_base_path.resolve() / "spark_dlq"
    gold_hourly_path = delta_base / "gold" / "hourly_currency_metrics"
    gold_channel_path = delta_base / "gold" / "sliding_channel_metrics"

    for p in (bronze_path.parent, silver_path.parent, dlq_path, gold_hourly_path.parent, ckpt_base):
        p.mkdir(parents=True, exist_ok=True)

    if source_mode == "kafka":
        raw_stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
            .option("subscribe", f"{cfg.kafka_topic_prefix}.transactions")
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
            .select(F.col("value").cast("string").alias("raw_json"))
        )
    else:
        src_dir = (input_dir or cfg.fixtures_path).resolve()
        src_dir.mkdir(parents=True, exist_ok=True)
        raw_schema = StructType([StructField("raw_json", StringType(), True)])
        raw_stream = (
            spark.readStream.format("text")
            .schema(raw_schema)
            .option("maxFilesPerTrigger", 10)
            .load(str(src_dir))
            .withColumnRenamed("value", "raw_json")
            .filter(F.length(F.trim(F.col("raw_json"))) > 0)
        )

    parsed_stream = parse_cdc_envelopes(raw_stream, json_col="raw_json")
    stats = {"bronze_batches": 0, "silver_records_merged": 0, "dlq_records": 0}

    def process_microbatch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        batch_df.cache()
        try:
            # 1. Bronze: Immutable raw CDC event archive
            (
                batch_df.write.format("delta")
                .mode("append")
                .partitionBy("event_date")
                .save(str(bronze_path))
            )

            # 2. Validate & split valid vs DLQ
            valid_df, invalid_df = validate_and_split_transactions(batch_df)
            invalid_count = invalid_df.count()
            if invalid_count > 0:
                invalid_df.write.format("delta").mode("append").save(str(dlq_path))
                stats["dlq_records"] += invalid_count

            # 3. Silver: Idempotent MERGE INTO with out-of-order protection
            merged = merge_silver_transactions(spark, valid_df, silver_path)
            stats["silver_records_merged"] += merged
            stats["bronze_batches"] += 1

            # 4. Gold: Recompute tumbling & sliding aggregations from Silver
            if DeltaTable.isDeltaTable(spark, str(silver_path)):
                silver_df = spark.read.format("delta").load(str(silver_path))
                hourly_df, channel_df = compute_tumbling_and_sliding_metrics(silver_df)
                hourly_df.write.format("delta").mode("overwrite").save(str(gold_hourly_path))
                channel_df.write.format("delta").mode("overwrite").save(str(gold_channel_path))
        finally:
            batch_df.unpersist()

    writer = parsed_stream.writeStream.foreachBatch(process_microbatch).option(
        "checkpointLocation", str(ckpt_base / "transactions_cdc_stream")
    )
    if once:
        query = writer.trigger(availableNow=True).start()
        query.awaitTermination()
    else:
        query = writer.trigger(processingTime="5 seconds").start()
        query.awaitTermination()

    logger.info("spark_streaming_completed", **stats)
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m spark_jobs.streaming.pipeline")
    parser.add_argument("--source", choices=["file", "kafka"], default="file")
    parser.add_argument("--input-dir", type=Path, default=None)
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args(argv)

    configure_logging(get_settings().log_level)
    result = run_streaming_pipeline(
        source_mode=args.source,
        input_dir=args.input_dir,
        once=not args.continuous,
    )
    print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
