"""Spark Structured Streaming Bronze -> Silver -> Gold Delta Lake pipeline."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryException
from pyspark.sql.types import StringType, StructField, StructType

from config.logging import configure_logging, get_logger
from config.settings import Settings, get_settings
from monitoring.metrics import DATA_GAP_DETECTED_TOTAL, DLQ_EVENTS_TOTAL, SPARK_FAILED_BATCHES_TOTAL
from spark_jobs.session import build_spark_session
from spark_jobs.transformations.cdc_processor import (
    compute_comprehensive_gold_metrics,
    compute_tumbling_and_sliding_metrics,
    decode_kafka_stream_values,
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


def process_cdc_microbatch(
    spark: SparkSession,
    batch_df: DataFrame,
    batch_id: int,
    bronze_path: Path,
    silver_path: Path,
    dlq_path: Path,
    gold_hourly_path: Path,
    gold_channel_path: Path,
    gold_base_path: Path | None = None,
    stats: dict[str, int] | None = None,
    simulate_crash_after_bronze: bool = False,
) -> dict[str, int]:
    """Process a single CDC micro-batch atomically across Bronze, DLQ, Silver, and Gold.

    Retains raw deliveries in Bronze (append-only) while Silver MERGE INTO guarantees
    zero duplicate business records on retry after crash between Bronze and Silver
    or before Spark checkpoint commit.
    """
    run_stats = (
        stats
        if stats is not None
        else {
            "bronze_batches": 0,
            "silver_records_merged": 0,
            "dlq_records": 0,
            "tombstones_skipped": 0,
        }
    )
    if batch_df.isEmpty():
        return run_stats

    batch_df.cache()
    try:
        # Filter pure Kafka tombstones (value=None) after counting them
        if "is_tombstone" in batch_df.columns:
            tomb_cnt = batch_df.filter(F.col("is_tombstone")).count()
            if tomb_cnt > 0:
                run_stats["tombstones_skipped"] = run_stats.get("tombstones_skipped", 0) + tomb_cnt
            non_tomb_df = batch_df.filter(~F.col("is_tombstone"))
        else:
            non_tomb_df = batch_df

        if non_tomb_df.isEmpty():
            return run_stats

        # 1. Bronze: Immutable raw CDC archive (retains duplicate raw deliveries with batch_id)
        (
            non_tomb_df.withColumn("bronze_batch_id", F.lit(batch_id))
            .write.format("delta")
            .option("mergeSchema", "true")
            .mode("append")
            .partitionBy("event_date")
            .save(str(bronze_path))
        )

        if simulate_crash_after_bronze:
            raise RuntimeError("Simulated failure between Bronze write and Silver merge.")

        # 2. Validate & split valid vs DLQ
        valid_df, invalid_df = validate_and_split_transactions(non_tomb_df)
        invalid_count = invalid_df.count()
        if invalid_count > 0:
            invalid_df.write.format("delta").mode("append").save(str(dlq_path))
            run_stats["dlq_records"] += invalid_count
            DLQ_EVENTS_TOTAL.labels(reason="spark_validation_failed").inc(invalid_count)

        # 3. Silver: Idempotent MERGE INTO with out-of-order LSN protection
        merged = merge_silver_transactions(spark, valid_df, silver_path)
        run_stats["silver_records_merged"] += merged
        run_stats["bronze_batches"] += 1

        # 4. Gold: Recompute tumbling, sliding & business datasets from deduplicated Silver
        if DeltaTable.isDeltaTable(spark, str(silver_path)):
            silver_df = spark.read.format("delta").load(str(silver_path))
            hourly_df, channel_df = compute_tumbling_and_sliding_metrics(silver_df)
            hourly_df.write.format("delta").mode("overwrite").save(str(gold_hourly_path))
            channel_df.write.format("delta").mode("overwrite").save(str(gold_channel_path))
            if gold_base_path is not None:
                gold_extra = compute_comprehensive_gold_metrics(silver_df)
                for name, gdf in gold_extra.items():
                    gdf.write.format("delta").mode("overwrite").save(str(gold_base_path / name))
    finally:
        batch_df.unpersist()

    return run_stats


def replay_bronze_to_silver(
    spark: SparkSession,
    bronze_path: Path,
    silver_path: Path,
    dlq_path: Path,
    from_event_date: str | None = None,
) -> dict[str, int]:
    """Controlled replay procedure recovering Silver Delta from immutable Bronze CDC archive."""
    bronze_df = spark.read.format("delta").load(str(bronze_path.resolve()))
    if from_event_date:
        bronze_df = bronze_df.filter(F.col("event_date") >= F.lit(from_event_date))
    valid_df, invalid_df = validate_and_split_transactions(bronze_df)
    invalid_cnt = invalid_df.count()
    if invalid_cnt > 0:
        invalid_df.write.format("delta").mode("append").save(str(dlq_path.resolve()))
    merged = merge_silver_transactions(spark, valid_df, silver_path)
    return {"replayed_valid": merged, "dlq_records": invalid_cnt}


def run_streaming_pipeline(
    source_mode: str = "file",
    input_dir: Path | None = None,
    once: bool = True,
    settings: Settings | None = None,
    fail_on_data_loss: bool | None = None,
    starting_offsets: str | None = None,
) -> dict[str, Any]:
    """Execute Spark Structured Streaming Bronze -> Silver -> Gold pipeline."""
    cfg = settings or get_settings()
    spark = build_spark_session(settings=cfg, enable_kafka=(source_mode == "kafka"))

    delta_base = cfg.delta_base_path.resolve()
    ckpt_base = cfg.checkpoint_base_path.resolve()
    bronze_path = delta_base / "bronze" / "transactions_cdc"
    silver_path = delta_base / "silver" / "transactions"
    dlq_path = cfg.quarantine_base_path.resolve() / "spark_dlq"
    gold_base = delta_base / "gold"
    gold_hourly_path = gold_base / "hourly_currency_metrics"
    gold_channel_path = gold_base / "sliding_channel_metrics"

    for p in (bronze_path.parent, silver_path.parent, dlq_path, gold_base, ckpt_base):
        p.mkdir(parents=True, exist_ok=True)

    topic_name = f"{cfg.kafka_topic_prefix}.transactions"
    effective_fail_on_loss = (
        cfg.kafka_fail_on_data_loss if fail_on_data_loss is None else fail_on_data_loss
    )

    if source_mode == "kafka":
        kafka_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
            .option("subscribe", topic_name)
            .option("startingOffsets", starting_offsets or cfg.kafka_starting_offsets)
            .option("failOnDataLoss", str(effective_fail_on_loss).lower())
            .load()
        )
        decoded_stream = decode_kafka_stream_values(
            kafka_df,
            serialization_format=cfg.kafka_serialization_format,
            registry_url=cfg.schema_registry_url,
        )
        parsed_stream = parse_cdc_envelopes(decoded_stream, json_col="raw_json").withColumn(
            "is_tombstone", F.col("raw_payload").isNull()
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

    stats: dict[str, int] = {
        "bronze_batches": 0,
        "silver_records_merged": 0,
        "dlq_records": 0,
        "tombstones_skipped": 0,
    }

    def _on_batch(batch_df: DataFrame, batch_id: int) -> None:
        process_cdc_microbatch(
            spark=spark,
            batch_df=batch_df,
            batch_id=batch_id,
            bronze_path=bronze_path,
            silver_path=silver_path,
            dlq_path=dlq_path,
            gold_hourly_path=gold_hourly_path,
            gold_channel_path=gold_channel_path,
            gold_base_path=gold_base,
            stats=stats,
        )

    writer = parsed_stream.writeStream.foreachBatch(_on_batch).option(
        "checkpointLocation", str(ckpt_base / "transactions_cdc_stream")
    )
    try:
        if once:
            query = writer.trigger(availableNow=True).start()
            query.awaitTermination()
        else:
            query = writer.trigger(processingTime="5 seconds").start()
            query.awaitTermination()
    except StreamingQueryException as exc:
        SPARK_FAILED_BATCHES_TOTAL.inc()
        msg = str(exc)
        if "data loss" in msg.lower() or "offset" in msg.lower():
            DATA_GAP_DETECTED_TOTAL.labels(topic=topic_name).inc()
            logger.error(
                "kafka_data_gap_detected",
                topic=topic_name,
                action="run replay_bronze_to_silver or reset checkpoint with explicit operator approval",
                error=msg,
            )
        raise

    logger.info(
        "spark_streaming_completed",
        execution_trigger="availableNow" if once else "continuous",
        **stats,
    )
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
