"""Glue Job 7: Gold business aggregations (rates, merchants, remittances, balances, regions)."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from aws.glue.common import run_glue_job
from spark_jobs.transformations.cdc_processor import compute_comprehensive_gold_metrics


def run_gold_aggregations(spark: SparkSession, args: dict[str, str]) -> dict[str, int]:
    tx_src = args.get("TX_PATH", "data/delta/silver/transactions_enriched")
    gold_base = args.get("GOLD_BASE", "data/delta/gold/glue_marts")

    df = spark.read.format("delta").load(tx_src)
    marts = compute_comprehensive_gold_metrics(df)

    # Regional activity using enriched branch_country
    if "branch_country" in df.columns:
        marts["regional_activity"] = (
            df.filter(~F.col("is_deleted"))
            .groupBy(
                F.to_date("event_time").alias("summary_date"),
                F.col("branch_country"),
                F.col("currency"),
            )
            .agg(
                F.count("*").alias("tx_count"),
                F.sum("usd_equivalent_amount").alias("total_usd_amount"),
            )
        )

    written: dict[str, int] = {}
    for name, gdf in marts.items():
        gdf.write.format("delta").mode("overwrite").save(f"{gold_base}/{name}")
        written[name] = gdf.count()
    return written


if __name__ == "__main__":
    run_glue_job("banking-gold-aggregations", run_gold_aggregations)
