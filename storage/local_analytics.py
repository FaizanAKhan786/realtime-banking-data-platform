"""DuckDB-backed analytical engine for Lightweight Local Mode and OLAP parity."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

from config.settings import Settings, get_settings


class LocalAnalyticalStore:
    """Executes analytical queries and Star Schema (SCD1/SCD2) loads over DuckDB + Parquet/Delta."""

    def __init__(self, db_path: Path | None = None, settings: Settings | None = None) -> None:
        self.cfg = settings or get_settings()
        self.db_path = (db_path or self.cfg.local_duckdb_path).resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def load_from_dataset_dir(self, data_dir: Path) -> dict[str, int]:
        """Load generated or Silver Parquet datasets into DuckDB warehouse tables."""
        src = Path(data_dir).resolve()
        counts: dict[str, int] = {}
        entity_files = [
            "branches",
            "customers",
            "accounts",
            "merchants",
            "beneficiaries",
            "cards",
            "loans",
            "loan_payments",
            "exchange_rates",
            "transactions",
            "transaction_entries",
            "transaction_status_history",
            "audit_events",
        ]
        with self._connect() as conn:
            for entity in entity_files:
                pq_path = src / f"{entity}.parquet"
                if pq_path.exists():
                    conn.execute(
                        f"CREATE OR REPLACE TABLE {entity} AS SELECT * FROM read_parquet(?)",
                        [str(pq_path)],
                    )
                    cnt = conn.execute(f"SELECT COUNT(*) FROM {entity}").fetchone()[0]
                    counts[entity] = int(cnt)
        return counts

    def query_dicts(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        """Execute SQL and return rows as list of dicts."""
        with self._connect() as conn:
            rel = conn.execute(sql, params or [])
            cols = [desc[0] for desc in rel.description]
            return [dict(zip(cols, row, strict=False)) for row in rel.fetchall()]

    def table_exists(self, table_name: str) -> bool:
        with self._connect() as conn:
            res = conn.execute(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
                [table_name],
            ).fetchone()
            return bool(res and res[0] > 0)
