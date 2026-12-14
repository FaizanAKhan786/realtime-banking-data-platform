"""CDC envelope parsing (JSON & Confluent Avro), validation, deduplication, and Gold metrics."""

from __future__ import annotations

import json
import struct

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from config.settings import (
    PAYMENT_CHANNELS,
    SUPPORTED_CURRENCIES,
    TRANSACTION_STATUSES,
    TRANSACTION_TYPES,
)
from schemas.registry import deserialize_confluent_avro, load_avro_schema

TX_PAYLOAD_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("idempotency_key", StringType(), True),
        StructField("reference_number", StringType(), True),
        StructField("source_account_id", StringType(), True),
        StructField("destination_account_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("branch_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("amount", StringType(), True),
        StructField("fee_amount", StringType(), True),
        StructField("usd_equivalent_amount", StringType(), True),
        StructField("status", StringType(), True),
        StructField("failure_reason", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("settled_at", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("device_fingerprint", StringType(), True),
        StructField("risk_flag_v2", StringType(), True),
    ]
)

CDC_SOURCE_SCHEMA = StructType(
    [
        StructField("connector", StringType(), True),
        StructField("db", StringType(), True),
        StructField("schema", StringType(), True),
        StructField("table", StringType(), True),
        StructField("lsn", LongType(), True),
        StructField("txId", LongType(), True),
    ]
)

CDC_ENVELOPE_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), True),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True),
        StructField("source", CDC_SOURCE_SCHEMA, True),
        StructField("before", TX_PAYLOAD_SCHEMA, True),
        StructField("after", TX_PAYLOAD_SCHEMA, True),
    ]
)

_PARSED_AVRO_V1 = load_avro_schema("transaction_cdc_v1.avsc")
_PARSED_AVRO_V2 = load_avro_schema("transaction_cdc_v2.avsc")


def decode_confluent_avro_to_json(
    payload: bytes | bytearray | None,
    registry_url: str | None = None,
) -> str | None:
    """Decode Confluent-framed Avro v1/v2 Debezium bytes into JSON envelope string.

    Returns None for Kafka delete tombstones (payload is None or empty).
    """
    if payload is None or len(payload) == 0:
        return None
    raw_bytes = bytes(payload)
    if len(raw_bytes) < 5 or struct.unpack(">b", raw_bytes[:1])[0] != 0:
        # Fallback: treat as UTF-8 JSON if not Confluent magic-byte framed
        return raw_bytes.decode("utf-8", errors="replace")

    if registry_url:
        try:
            _schema_id, record = deserialize_confluent_avro(raw_bytes, registry_url=registry_url)
            return json.dumps(record, default=str)
        except Exception:
            pass

    for writer_schema in (_PARSED_AVRO_V2, _PARSED_AVRO_V1):
        try:
            _schema_id, record = deserialize_confluent_avro(
                raw_bytes, writer_schema=writer_schema, reader_schema=_PARSED_AVRO_V2
            )
            return json.dumps(record, default=str)
        except Exception:
            continue
    return json.dumps({"_corrupt_avro_hex": raw_bytes[:64].hex()})


def validate_json_cdc_contract(raw_json: str | None) -> tuple[bool, str | None]:
    """Explicitly validate a JSON Debezium CDC event envelope against our contract."""
    if not raw_json:
        return False, "EMPTY_OR_TOMBSTONE"
    try:
        obj = json.loads(raw_json)
    except Exception:
        return False, "MALFORMED_JSON"
    if not isinstance(obj, dict):
        return False, "NON_OBJECT_JSON"
    if obj.get("op") not in ("c", "u", "d", "r"):
        return False, "INVALID_CDC_OP"
    if not isinstance(obj.get("source"), dict) or obj["source"].get("lsn") is None:
        return False, "MISSING_CDC_SOURCE_LSN"
    if obj.get("op") == "d" and obj.get("before") is None:
        return False, "MISSING_DELETE_BEFORE_IMAGE"
    if obj.get("op") != "d" and obj.get("after") is None:
        return False, "MISSING_AFTER_IMAGE"
    return True, None


def decode_kafka_stream_values(
    kafka_df: DataFrame,
    serialization_format: str = "json",
    registry_url: str | None = None,
) -> DataFrame:
    """Decode Kafka source key/value columns into `raw_json` & `is_tombstone`.

    Handles Kafka delete tombstones (`value IS NULL`) safely without failing the stream.
    """
    base = kafka_df.withColumn("kafka_key", F.col("key").cast("string"))
    if serialization_format == "avro":
        avro_udf = F.udf(
            lambda b: decode_confluent_avro_to_json(b, registry_url=registry_url),
            StringType(),
        )
        return base.withColumn(
            "is_tombstone", F.col("value").isNull() | (F.length(F.col("value")) == 0)
        ).withColumn(
            "raw_json",
            F.when(F.col("is_tombstone"), F.lit(None).cast(StringType())).otherwise(
                avro_udf(F.col("value"))
            ),
        )
    return base.withColumn(
        "is_tombstone", F.col("value").isNull() | (F.length(F.col("value")) == 0)
    ).withColumn(
        "raw_json",
        F.when(F.col("is_tombstone"), F.lit(None).cast(StringType())).otherwise(
            F.col("value").cast("string")
        ),
    )


def parse_cdc_envelopes(raw_df: DataFrame, json_col: str = "raw_json") -> DataFrame:
    """Parse raw CDC JSON string column into flattened Bronze-ready columns."""
    parsed = raw_df.withColumn("env", F.from_json(F.col(json_col), CDC_ENVELOPE_SCHEMA))
    payload = F.coalesce(F.col("env.after"), F.col("env.before"))

    return parsed.select(
        F.col("env.schema_version").alias("schema_version"),
        F.col("env.op").alias("cdc_op"),
        F.col("env.ts_ms").alias("cdc_ts_ms"),
        F.col("env.source.table").alias("source_table"),
        F.col("env.source.lsn").alias("cdc_lsn"),
        payload.getField("transaction_id").alias("transaction_id"),
        payload.getField("idempotency_key").alias("idempotency_key"),
        payload.getField("reference_number").alias("reference_number"),
        payload.getField("source_account_id").alias("source_account_id"),
        payload.getField("destination_account_id").alias("destination_account_id"),
        payload.getField("customer_id").alias("customer_id"),
        payload.getField("branch_id").alias("branch_id"),
        payload.getField("merchant_id").alias("merchant_id"),
        payload.getField("transaction_type").alias("transaction_type"),
        payload.getField("channel").alias("channel"),
        payload.getField("currency").alias("currency"),
        payload.getField("amount").cast("decimal(18,4)").alias("amount"),
        F.coalesce(
            payload.getField("fee_amount").cast("decimal(18,4)"), F.lit(0).cast("decimal(18,4)")
        ).alias("fee_amount"),
        payload.getField("usd_equivalent_amount")
        .cast("decimal(18,4)")
        .alias("usd_equivalent_amount"),
        payload.getField("status").alias("status"),
        payload.getField("failure_reason").alias("failure_reason"),
        F.to_timestamp(payload.getField("event_time")).alias("event_time"),
        F.to_timestamp(payload.getField("updated_at")).alias("updated_at"),
        payload.getField("device_fingerprint").alias("device_fingerprint"),
        F.coalesce(payload.getField("risk_flag_v2"), F.lit("unassessed")).alias("risk_flag_v2"),
        F.current_timestamp().alias("ingest_ts"),
        F.to_date(
            F.coalesce(F.to_timestamp(payload.getField("event_time")), F.current_timestamp())
        ).alias("event_date"),
        F.col(json_col).alias("raw_payload"),
    )


def validate_and_split_transactions(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Validate CDC transaction records and split into (valid_df, invalid_dlq_df)."""
    valid_currencies = list(SUPPORTED_CURRENCIES)
    valid_types = list(TRANSACTION_TYPES)
    valid_channels = list(PAYMENT_CHANNELS)
    valid_statuses = list(TRANSACTION_STATUSES)

    rejection_reason = (
        F.when(
            F.col("cdc_op").isNull() | (~F.col("cdc_op").isin("c", "u", "d", "r")),
            F.lit("INVALID_CDC_ENVELOPE"),
        )
        .when(F.col("transaction_id").isNull(), F.lit("NULL_TRANSACTION_ID"))
        .when(F.col("customer_id").isNull(), F.lit("NULL_CUSTOMER_ID"))
        .when(F.col("source_account_id").isNull(), F.lit("NULL_SOURCE_ACCOUNT_ID"))
        .when(F.col("event_time").isNull(), F.lit("INVALID_EVENT_TIME"))
        .when(~F.col("currency").isin(valid_currencies), F.lit("UNSUPPORTED_CURRENCY"))
        .when(~F.col("transaction_type").isin(valid_types), F.lit("INVALID_TRANSACTION_TYPE"))
        .when(~F.col("channel").isin(valid_channels), F.lit("INVALID_CHANNEL"))
        .when(~F.col("status").isin(valid_statuses), F.lit("INVALID_STATUS"))
        .when(
            (F.col("cdc_op") != F.lit("d")) & (F.col("amount").isNull() | (F.col("amount") <= 0)),
            F.lit("NON_POSITIVE_AMOUNT"),
        )
        .otherwise(F.lit(None).cast(StringType()))
    )

    annotated = df.withColumn("rejection_reason", rejection_reason)
    valid_df = annotated.filter(F.col("rejection_reason").isNull()).drop(
        "rejection_reason", "raw_payload"
    )
    invalid_df = annotated.filter(F.col("rejection_reason").isNotNull()).select(
        F.col("transaction_id"),
        F.col("cdc_op"),
        F.col("cdc_lsn"),
        F.col("rejection_reason"),
        F.col("ingest_ts").alias("failed_at"),
        F.col("raw_payload"),
    )
    return valid_df, invalid_df


def deduplicate_latest_cdc(df: DataFrame) -> DataFrame:
    """Resolve duplicate/out-of-order CDC records deterministically by latest updated_at & LSN."""
    window_spec = Window.partitionBy("transaction_id").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("cdc_lsn").desc_nulls_last(),
        F.col("cdc_ts_ms").desc_nulls_last(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn(
            "is_deleted", F.when(F.col("cdc_op") == F.lit("d"), F.lit(True)).otherwise(F.lit(False))
        )
    )


def enrich_with_dimensions(
    tx_df: DataFrame,
    branches_df: DataFrame | None = None,
    merchants_df: DataFrame | None = None,
) -> DataFrame:
    """Perform stream-static enrichment joins with branch and merchant dimensions."""
    enriched = tx_df
    if branches_df is not None:
        b_sel = branches_df.select(
            F.col("branch_id").alias("_b_id"),
            F.col("branch_code"),
            F.col("country").alias("branch_country"),
            F.col("region").alias("branch_region"),
        )
        enriched = enriched.join(
            F.broadcast(b_sel), enriched.branch_id == b_sel._b_id, "left"
        ).drop("_b_id")
    if merchants_df is not None:
        m_sel = merchants_df.select(
            F.col("merchant_id").alias("_m_id"),
            F.col("merchant_name"),
            F.col("category").alias("merchant_category"),
        )
        enriched = enriched.join(
            F.broadcast(m_sel), enriched.merchant_id == m_sel._m_id, "left"
        ).drop("_m_id")
    return enriched


def compute_tumbling_and_sliding_metrics(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Compute 1-hour tumbling currency metrics and 5-minute sliding channel metrics."""
    active_df = df.filter(~F.col("is_deleted"))

    tumbling_hourly = (
        active_df.withWatermark("event_time", "15 minutes")
        .groupBy(
            F.window("event_time", "1 hour").alias("time_window"),
            F.col("currency"),
            F.col("status"),
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.sum("amount").alias("total_amount"),
            F.sum("usd_equivalent_amount").alias("total_usd_amount"),
            F.avg("amount").cast("decimal(18,4)").alias("avg_amount"),
        )
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            F.col("currency"),
            F.col("status"),
            F.col("tx_count"),
            F.col("total_amount"),
            F.col("total_usd_amount"),
            F.col("avg_amount"),
        )
    )

    sliding_channel = (
        active_df.withWatermark("event_time", "15 minutes")
        .groupBy(
            F.window("event_time", "5 minutes", "1 minute").alias("time_window"),
            F.col("channel"),
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.sum("usd_equivalent_amount").alias("total_usd_amount"),
            F.sum(F.when(F.col("status") == F.lit("settled"), 1).otherwise(0)).alias(
                "settled_count"
            ),
            F.sum(F.when(F.col("status") == F.lit("failed"), 1).otherwise(0)).alias("failed_count"),
        )
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            F.col("channel"),
            F.col("tx_count"),
            F.col("total_usd_amount"),
            F.col("settled_count"),
            F.col("failed_count"),
        )
    )
    return tumbling_hourly, sliding_channel


def compute_comprehensive_gold_metrics(silver_df: DataFrame) -> dict[str, DataFrame]:
    """Compute reusable Gold business datasets for AWS Glue & local Spark pipelines."""
    active_df = silver_df.filter(~F.col("is_deleted"))

    daily_ledger_balances = active_df.groupBy(
        F.to_date("event_time").alias("summary_date"),
        F.col("currency"),
        F.col("transaction_type"),
    ).agg(
        F.count("*").alias("tx_count"),
        F.sum("amount").alias("total_native_amount"),
        F.sum("fee_amount").alias("total_fees"),
        F.sum("usd_equivalent_amount").alias("total_usd_amount"),
        F.sum(F.when(F.col("status") == "settled", 1).otherwise(0)).alias("settled_count"),
        F.sum(F.when(F.col("status") == "failed", 1).otherwise(0)).alias("failed_count"),
    )

    remittances = (
        active_df.filter(F.col("transaction_type") == "international_transfer")
        .groupBy(
            F.to_date("event_time").alias("summary_date"),
            F.col("currency"),
        )
        .agg(
            F.count("*").alias("remittance_count"),
            F.sum("usd_equivalent_amount").alias("remittance_usd_volume"),
            F.sum("fee_amount").alias("remittance_fees"),
        )
    )

    merchant_perf = (
        active_df.filter(F.col("merchant_id").isNotNull())
        .groupBy(
            F.to_date("event_time").alias("summary_date"), F.col("merchant_id"), F.col("currency")
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.sum("usd_equivalent_amount").alias("total_usd_amount"),
        )
    )

    return {
        "daily_ledger_balances": daily_ledger_balances,
        "remittances": remittances,
        "merchant_performance": merchant_perf,
    }
