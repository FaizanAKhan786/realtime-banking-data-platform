"""Glue Job 6: Historical double-entry ledger reconciliation & exception detection."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from aws.glue.common import run_glue_job
from monitoring.metrics import RECONCILIATION_EXCEPTIONS_TOTAL


def run_historical_reconciliation(spark: SparkSession, args: dict[str, str]) -> dict[str, int]:
    entries_src = args.get("ENTRIES_PATH", "data/samples/transaction_entries.parquet")
    dst = args.get("TARGET_PATH", "data/delta/gold/reconciliation_exceptions")

    entries_df = spark.read.parquet(entries_src)
    imbalances = (
        entries_df.withColumn(
            "signed_amt",
            F.when(
                F.col("entry_direction") == "DEBIT", F.col("amount").cast("decimal(18,4)")
            ).otherwise(-F.col("amount").cast("decimal(18,4)")),
        )
        .groupBy("transaction_id")
        .agg(F.sum("signed_amt").alias("net_imbalance"))
        .filter(F.col("net_imbalance") != 0)
    )
    exc_count = imbalances.count()
    if exc_count > 0:
        RECONCILIATION_EXCEPTIONS_TOTAL.inc(exc_count)
    imbalances.write.format("delta").mode("overwrite").save(dst)
    return {"reconciliation_exceptions": exc_count, "entries_checked": entries_df.count()}


if __name__ == "__main__":
    run_glue_job("banking-historical-reconciliation", run_historical_reconciliation)
