"""Glue Job 2: Account ingestion and multi-currency partition write."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from aws.glue.common import run_glue_job
from config.settings import SUPPORTED_CURRENCIES


def run_account_ingestion(spark: SparkSession, args: dict[str, str]) -> dict[str, int]:
    src = args.get("SOURCE_PATH", "data/samples/accounts.parquet")
    dst = args.get("TARGET_PATH", "data/delta/silver/accounts")
    df = (
        spark.read.parquet(src)
        if src.endswith(".parquet")
        else spark.read.format("delta").load(src)
    )
    cleaned = (
        df.filter(
            F.col("account_id").isNotNull() & F.col("currency").isin(list(SUPPORTED_CURRENCIES))
        )
        .withColumn("current_balance", F.col("current_balance").cast("decimal(18,4)"))
        .withColumn("available_balance", F.col("available_balance").cast("decimal(18,4)"))
        .dropDuplicates(["account_id"])
    )
    cleaned.write.format("delta").mode("overwrite").partitionBy("currency").save(dst)
    return {"accounts_written": cleaned.count()}


if __name__ == "__main__":
    run_glue_job("banking-account-ingestion", run_account_ingestion)
