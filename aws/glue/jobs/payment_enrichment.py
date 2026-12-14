"""Glue Job 4: Payment enrichment joining transactions with branch and merchant dimensions."""

from __future__ import annotations

from pyspark.sql import SparkSession

from aws.glue.common import run_glue_job
from spark_jobs.transformations.cdc_processor import enrich_with_dimensions


def run_payment_enrichment(spark: SparkSession, args: dict[str, str]) -> dict[str, int]:
    tx_src = args.get("TX_PATH", "data/delta/silver/transactions_glue")
    br_src = args.get("BRANCH_PATH", "data/samples/branches.parquet")
    mr_src = args.get("MERCHANT_PATH", "data/samples/merchants.parquet")
    dst = args.get("TARGET_PATH", "data/delta/silver/transactions_enriched")

    tx_df = spark.read.format("delta").load(tx_src)
    br_df = spark.read.parquet(br_src)
    mr_df = spark.read.parquet(mr_src)
    enriched = enrich_with_dimensions(tx_df, branches_df=br_df, merchants_df=mr_df)
    enriched.write.format("delta").mode("overwrite").save(dst)
    return {"enriched_transactions": enriched.count()}


if __name__ == "__main__":
    run_glue_job("banking-payment-enrichment", run_payment_enrichment)
