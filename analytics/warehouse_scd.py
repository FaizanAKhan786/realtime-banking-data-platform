"""Star schema dimensional warehouse builder with SCD Type 1 and SCD Type 2 support."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from config.settings import Settings, get_settings


def _row_hash(values: tuple[Any, ...]) -> str:
    joined = "|".join("" if v is None else str(v) for v in values)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()[:16]


class StarSchemaWarehouse:
    """Builds and incrementally updates Star Schema dimensions (SCD1 & SCD2) and facts in DuckDB."""

    def __init__(self, db_path: Path | None = None, settings: Settings | None = None) -> None:
        self.cfg = settings or get_settings()
        self.db_path = (db_path or self.cfg.local_duckdb_path).resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def ensure_warehouse_tables(self) -> None:
        """Create star schema dimension and fact tables if they do not exist."""
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dim_date (
                    date_sk INTEGER PRIMARY KEY,
                    calendar_date DATE,
                    year INTEGER,
                    quarter INTEGER,
                    month INTEGER,
                    day_of_month INTEGER,
                    day_of_week INTEGER,
                    is_gcc_weekend BOOLEAN
                );
                CREATE TABLE IF NOT EXISTS dim_branch (
                    branch_sk VARCHAR PRIMARY KEY,
                    branch_id VARCHAR,
                    branch_code VARCHAR,
                    branch_name VARCHAR,
                    country VARCHAR,
                    city VARCHAR,
                    region VARCHAR,
                    updated_at TIMESTAMPTZ
                );
                CREATE TABLE IF NOT EXISTS dim_merchant (
                    merchant_sk VARCHAR PRIMARY KEY,
                    merchant_id VARCHAR,
                    merchant_code VARCHAR,
                    merchant_name VARCHAR,
                    mcc VARCHAR,
                    category VARCHAR,
                    country VARCHAR,
                    city VARCHAR,
                    updated_at TIMESTAMPTZ
                );
                CREATE TABLE IF NOT EXISTS dim_account_scd1 (
                    account_sk VARCHAR PRIMARY KEY,
                    account_id VARCHAR,
                    account_number VARCHAR,
                    customer_id VARCHAR,
                    account_type VARCHAR,
                    currency VARCHAR,
                    status VARCHAR,
                    updated_at TIMESTAMPTZ
                );
                CREATE TABLE IF NOT EXISTS dim_customer_scd2 (
                    customer_sk VARCHAR PRIMARY KEY,
                    customer_id VARCHAR,
                    customer_ref VARCHAR,
                    country VARCHAR,
                    city VARCHAR,
                    segment VARCHAR,
                    kyc_status VARCHAR,
                    risk_tier VARCHAR,
                    row_hash VARCHAR,
                    valid_from TIMESTAMPTZ,
                    valid_to TIMESTAMPTZ,
                    is_current BOOLEAN
                );
                CREATE TABLE IF NOT EXISTS fact_transactions (
                    transaction_id VARCHAR PRIMARY KEY,
                    date_sk INTEGER,
                    customer_sk VARCHAR,
                    account_sk VARCHAR,
                    branch_sk VARCHAR,
                    merchant_sk VARCHAR,
                    transaction_type VARCHAR,
                    channel VARCHAR,
                    currency VARCHAR,
                    amount DECIMAL(18,4),
                    fee_amount DECIMAL(18,4),
                    usd_equivalent_amount DECIMAL(18,4),
                    status VARCHAR,
                    event_time TIMESTAMPTZ
                );
                """
            )

    def apply_scd1_branches_and_merchants(self) -> dict[str, int]:
        """Load SCD Type 1 dimensions (in-place overwrite on attribute changes)."""
        self.ensure_warehouse_tables()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO dim_branch
                SELECT
                    md5(branch_id) AS branch_sk,
                    branch_id,
                    branch_code,
                    branch_name,
                    country,
                    city,
                    region,
                    CAST(updated_at AS TIMESTAMPTZ)
                FROM branches;
                """
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO dim_merchant
                SELECT
                    md5(merchant_id) AS merchant_sk,
                    merchant_id,
                    merchant_code,
                    merchant_name,
                    mcc,
                    category,
                    country,
                    city,
                    CAST(updated_at AS TIMESTAMPTZ)
                FROM merchants;
                """
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO dim_account_scd1
                SELECT
                    md5(account_id) AS account_sk,
                    account_id,
                    account_number,
                    customer_id,
                    account_type,
                    currency,
                    status,
                    CAST(updated_at AS TIMESTAMPTZ)
                FROM accounts;
                """
            )
            b_cnt = conn.execute("SELECT COUNT(*) FROM dim_branch").fetchone()[0]
            m_cnt = conn.execute("SELECT COUNT(*) FROM dim_merchant").fetchone()[0]
            a_cnt = conn.execute("SELECT COUNT(*) FROM dim_account_scd1").fetchone()[0]
            return {
                "dim_branch": int(b_cnt),
                "dim_merchant": int(m_cnt),
                "dim_account_scd1": int(a_cnt),
            }

    def apply_scd2_customers(
        self,
        incoming_records: list[dict[str, Any]] | None = None,
        effective_ts: datetime | None = None,
    ) -> dict[str, int]:
        """Apply SCD Type 2 history tracking on customer attributes (segment, risk_tier, city, kyc_status)."""
        self.ensure_warehouse_tables()
        eff = effective_ts or datetime.now(UTC)
        inserted = 0
        expired = 0

        with self._connect() as conn:
            if incoming_records is None:
                rows = conn.execute(
                    "SELECT customer_id, customer_ref, country, city, segment, kyc_status, risk_tier FROM customers"
                ).fetchall()
                incoming_records = [
                    {
                        "customer_id": r[0],
                        "customer_ref": r[1],
                        "country": r[2],
                        "city": r[3],
                        "segment": r[4],
                        "kyc_status": r[5],
                        "risk_tier": r[6],
                    }
                    for r in rows
                ]

            existing_rows = conn.execute(
                "SELECT customer_id, row_hash FROM dim_customer_scd2 WHERE is_current = TRUE"
            ).fetchall()
            current_hashes = {r[0]: r[1] for r in existing_rows}

            to_expire: list[str] = []
            to_insert: list[tuple[Any, ...]] = []

            for rec in incoming_records:
                cid = rec["customer_id"]
                new_hash = _row_hash(
                    (
                        rec["country"],
                        rec["city"],
                        rec["segment"],
                        rec["kyc_status"],
                        rec["risk_tier"],
                    )
                )
                prev_hash = current_hashes.get(cid)
                if prev_hash == new_hash:
                    continue
                if prev_hash is not None:
                    to_expire.append(cid)
                    expired += 1
                sk = hashlib.md5(f"{cid}:{eff.isoformat()}:{new_hash}".encode()).hexdigest()
                to_insert.append(
                    (
                        sk,
                        cid,
                        rec["customer_ref"],
                        rec["country"],
                        rec["city"],
                        rec["segment"],
                        rec["kyc_status"],
                        rec["risk_tier"],
                        new_hash,
                        eff,
                        None,
                        True,
                    )
                )
                inserted += 1

            if to_expire:
                conn.executemany(
                    "UPDATE dim_customer_scd2 SET valid_to = ?, is_current = FALSE WHERE customer_id = ? AND is_current = TRUE",
                    [(eff, cid) for cid in to_expire],
                )
            if to_insert:
                conn.executemany(
                    "INSERT INTO dim_customer_scd2 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    to_insert,
                )

        return {"inserted_versions": inserted, "expired_versions": expired}

    def load_fact_transactions_incremental(self) -> int:
        """Incrementally load dim_date and fact_transactions from operational transactions table."""
        self.ensure_warehouse_tables()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO dim_date
                SELECT DISTINCT
                    CAST(strftime(CAST(event_time AS DATE), '%Y%m%d') AS INTEGER) AS date_sk,
                    CAST(event_time AS DATE) AS calendar_date,
                    EXTRACT(YEAR FROM CAST(event_time AS DATE)) AS year,
                    EXTRACT(QUARTER FROM CAST(event_time AS DATE)) AS quarter,
                    EXTRACT(MONTH FROM CAST(event_time AS DATE)) AS month,
                    EXTRACT(DAY FROM CAST(event_time AS DATE)) AS day_of_month,
                    EXTRACT(DOW FROM CAST(event_time AS DATE)) AS day_of_week,
                    EXTRACT(DOW FROM CAST(event_time AS DATE)) IN (5, 6) AS is_gcc_weekend
                FROM transactions;
                """
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO fact_transactions
                SELECT
                    t.transaction_id,
                    CAST(strftime(CAST(t.event_time AS DATE), '%Y%m%d') AS INTEGER) AS date_sk,
                    coalesce(c.customer_sk, md5(t.customer_id)) AS customer_sk,
                    md5(t.source_account_id) AS account_sk,
                    md5(t.branch_id) AS branch_sk,
                    CASE WHEN t.merchant_id IS NOT NULL THEN md5(t.merchant_id) ELSE NULL END AS merchant_sk,
                    t.transaction_type,
                    t.channel,
                    t.currency,
                    CAST(t.amount AS DECIMAL(18,4)),
                    CAST(t.fee_amount AS DECIMAL(18,4)),
                    CAST(t.usd_equivalent_amount AS DECIMAL(18,4)),
                    t.status,
                    CAST(t.event_time AS TIMESTAMPTZ)
                FROM transactions t
                LEFT JOIN dim_customer_scd2 c
                  ON t.customer_id = c.customer_id AND c.is_current = TRUE;
                """
            )
            cnt = conn.execute("SELECT COUNT(*) FROM fact_transactions").fetchone()[0]
            return int(cnt)
