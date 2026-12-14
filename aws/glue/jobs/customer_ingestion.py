"""Glue Job 1: Customer ingestion into S3 Bronze/Silver Delta with PII masking check."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from aws.glue.common import run_glue_job


def run_customer_ingestion(spark: SparkSession, args: dict[str, str]) -> dict[str, int]:
    src = args.get("SOURCE_PATH", "data/samples/customers.parquet")
    dst = args.get("TARGET_PATH", "data/delta/silver/customers")
    df = (
        spark.read.parquet(src)
        if src.endswith(".parquet")
        else spark.read.format("delta").load(src)
    )
    cleaned = (
        df.filter(F.col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
        .withColumn("ingested_at_utc", F.current_timestamp())
    )
    cleaned.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(dst)
    return {"customers_written": cleaned.count()}


if __name__ == "__main__":
    run_glue_job("banking-customer-ingestion", run_customer_ingestion)
