"""Glue Job 3: Transaction cleansing & DLQ quarantine reusing shared Spark CDC rules."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from aws.glue.common import run_glue_job
from spark_jobs.transformations.cdc_processor import (
    deduplicate_latest_cdc,
    validate_and_split_transactions,
)


def run_transaction_cleansing(spark: SparkSession, args: dict[str, str]) -> dict[str, int]:
    src = args.get("SOURCE_PATH", "data/samples/transactions.parquet")
    dst_silver = args.get("TARGET_PATH", "data/delta/silver/transactions_glue")
    dst_dlq = args.get("DLQ_PATH", "data/quarantine/glue_dlq")

    raw_df = (
        spark.read.parquet(src)
        if src.endswith(".parquet")
        else spark.read.format("delta").load(src)
    )
    normalized = (
        raw_df.withColumn(
            "cdc_op",
            F.coalesce(F.col("cdc_op"), F.lit("r")) if "cdc_op" in raw_df.columns else F.lit("r"),
        )
        .withColumn(
            "cdc_lsn",
            F.coalesce(F.col("cdc_lsn"), F.lit(0)) if "cdc_lsn" in raw_df.columns else F.lit(0),
        )
        .withColumn(
            "cdc_ts_ms",
            F.coalesce(F.col("cdc_ts_ms"), F.lit(0)) if "cdc_ts_ms" in raw_df.columns else F.lit(0),
        )
        .withColumn("amount", F.col("amount").cast("decimal(18,4)"))
        .withColumn("fee_amount", F.col("fee_amount").cast("decimal(18,4)"))
        .withColumn("usd_equivalent_amount", F.col("usd_equivalent_amount").cast("decimal(18,4)"))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("raw_payload", F.to_json(F.struct(*raw_df.columns)))
    )
    valid_df, invalid_df = validate_and_split_transactions(normalized)
    dedup_df = deduplicate_latest_cdc(valid_df)

    invalid_cnt = invalid_df.count()
    if invalid_cnt > 0:
        invalid_df.write.format("delta").mode("append").save(dst_dlq)

    dedup_df.write.format("delta").mode("overwrite").partitionBy("event_date").save(dst_silver)
    return {"valid_transactions": dedup_df.count(), "quarantined_transactions": invalid_cnt}


if __name__ == "__main__":
    run_glue_job("banking-transaction-cleansing", run_transaction_cleansing)
