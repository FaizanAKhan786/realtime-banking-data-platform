"""Basic column-level data lineage registry across Bronze, Silver, Gold, and Warehouse."""

from __future__ import annotations

from typing import Any

LINEAGE_GRAPH: list[dict[str, Any]] = [
    {
        "source": "postgresql.public.transactions",
        "cdc_topic": "banking.public.transactions",
        "bronze_table": "delta.bronze.transactions_cdc",
        "silver_table": "delta.silver.transactions",
        "gold_tables": ["delta.gold.hourly_currency_metrics", "delta.gold.sliding_channel_metrics"],
        "olap_tables": ["clickhouse.fact_transactions", "duckdb.fact_transactions"],
        "transformations": [
            "debezium_pgoutput_envelope_parse",
            "decimal_18_4_cast",
            "latest_lsn_deduplication",
            "tombstone_soft_delete",
            "dq_35_rule_validation",
        ],
    },
    {
        "source": "postgresql.public.customers",
        "cdc_topic": "banking.public.customers",
        "bronze_table": "delta.bronze.customers_cdc",
        "silver_table": "delta.silver.customers",
        "gold_tables": [],
        "olap_tables": ["clickhouse.dim_customers", "duckdb.dim_customer_scd2"],
        "transformations": ["pii_masking_verification", "scd_type_2_versioning"],
    },
    {
        "source": "postgresql.public.transaction_entries",
        "cdc_topic": "banking.public.transaction_entries",
        "bronze_table": "delta.bronze.transaction_entries_cdc",
        "silver_table": "delta.silver.transaction_entries",
        "gold_tables": [],
        "olap_tables": ["duckdb.transaction_entries"],
        "transformations": ["double_entry_debit_credit_balance_check"],
    },
]


def get_lineage_manifest() -> list[dict[str, Any]]:
    return LINEAGE_GRAPH
