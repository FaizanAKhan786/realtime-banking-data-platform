"""ClickHouse analytical client with health checks and ReplacingMergeTree FINAL queries."""

from __future__ import annotations

from typing import Any

import clickhouse_connect

from config.settings import Settings, get_settings


class ClickHouseClient:
    """Thin wrapper around clickhouse-connect supporting deduplicated FINAL reads."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.cfg = settings or get_settings()
        self._client = None

    def connect(self, database: str | None = None):
        target_db = database or "default"
        if self._client is None or database is not None:
            client = clickhouse_connect.get_client(
                host=self.cfg.clickhouse_host,
                port=self.cfg.clickhouse_port,
                username=self.cfg.clickhouse_user,
                password=self.cfg.clickhouse_password,
                database=target_db,
                connect_timeout=3,
                send_receive_timeout=10,
            )
            if database is None:
                self._client = client
            return client
        return self._client

    def ping(self) -> bool:
        try:
            client = self.connect()
            return bool(client.ping())
        except Exception:
            return False

    def query_dicts(
        self, sql: str, parameters: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        client = self.connect()
        res = client.query(sql, parameters=parameters or {})
        cols = res.column_names
        return [dict(zip(cols, row, strict=False)) for row in res.result_rows]

    def insert_transactions(self, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        client = self.connect()
        cols = [
            "transaction_id",
            "idempotency_key",
            "customer_id",
            "source_account_id",
            "destination_account_id",
            "branch_id",
            "merchant_id",
            "transaction_type",
            "channel",
            "currency",
            "amount",
            "fee_amount",
            "usd_equivalent_amount",
            "status",
            "is_deleted",
            "event_time",
            "updated_at",
        ]
        data = [[r.get(c) for c in cols] for r in rows]
        client.insert("banking_analytics.fact_transactions", data, column_names=cols)
        return len(rows)
