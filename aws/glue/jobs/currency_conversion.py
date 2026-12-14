"""Glue Job 5: Multi-currency FX conversion verification using Decimal exchange_rates."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from aws.glue.common import run_glue_job


def run_currency_conversion(spark: SparkSession, args: dict[str, str]) -> dict[str, int]:
    tx_src = args.get("TX_PATH", "data/delta/silver/transactions_glue")
    fx_src = args.get("FX_PATH", "data/samples/exchange_rates.parquet")
    dst = args.get("TARGET_PATH", "data/delta/silver/transactions_fx_reconciled")

    tx_df = spark.read.format("delta").load(tx_src)
    fx_df = (
        spark.read.parquet(fx_src)
        .filter(F.col("quote_currency") == "USD")
        .select(
            F.col("base_currency").alias("fx_base"),
            F.col("rate").cast("decimal(18,8)").alias("fx_rate"),
        )
    )
    joined = tx_df.join(F.broadcast(fx_df), tx_df.currency == fx_df.fx_base, "left").withColumn(
        "recomputed_usd_amount",
        (F.col("amount") * F.coalesce(F.col("fx_rate"), F.lit(1).cast("decimal(18,8)"))).cast(
            "decimal(18,4)"
        ),
    )
    joined.write.format("delta").mode("overwrite").save(dst)
    return {"fx_converted_rows": joined.count()}


if __name__ == "__main__":
    run_glue_job("banking-currency-conversion", run_currency_conversion)
