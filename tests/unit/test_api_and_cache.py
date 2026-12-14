"""Unit tests for FastAPI endpoints, authentication, caching, and Prometheus metrics."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api.dependencies.auth import get_cache
from api.main import create_app
from config.settings import get_settings
from generators.engine import BankingDataGenerator
from generators.profiles import resolve_profile
from quality.framework import DataQualityEngine
from storage.local_analytics import LocalAnalyticalStore


@pytest.mark.unit
def test_api_endpoints_auth_and_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data_dir = tmp_path / "data"
    duck_path = tmp_path / "api_test.duckdb"
    q_dir = tmp_path / "quarantine"

    profile = resolve_profile(transactions=200)
    BankingDataGenerator(profile=profile, seed=42).generate_to_files(
        data_dir, inject_anomalies=False
    )
    LocalAnalyticalStore(db_path=duck_path).load_from_dataset_dir(data_dir)
    DataQualityEngine(db_path=duck_path, quarantine_dir=q_dir).run_all_rules()

    get_settings.cache_clear()
    get_cache.cache_clear()
    monkeypatch.setenv("LOCAL_DUCKDB_PATH", str(duck_path))
    monkeypatch.setenv("QUARANTINE_BASE_PATH", str(q_dir))
    monkeypatch.setenv("SAMPLE_DATA_PATH", str(data_dir))
    monkeypatch.setenv("API_KEY", "test-secret-key")
    get_settings.cache_clear()

    client = TestClient(create_app())

    assert client.get("/health").status_code == 200
    assert client.get("/ready").json()["ready"] is True
    assert "banking_api_request_latency_seconds" in client.get("/metrics").text

    # Overview + cache hit verification
    ov1 = client.get("/api/v1/analytics/overview").json()
    ov2 = client.get("/api/v1/analytics/overview").json()
    assert ov1["total_transactions"] == 200
    assert ov1["cache_hit"] is False
    assert ov2["cache_hit"] is True

    # Other analytics endpoints
    for ep in (
        "/api/v1/analytics/daily-volume",
        "/api/v1/analytics/hourly-volume",
        "/api/v1/analytics/top-merchants",
        "/api/v1/analytics/branch-performance",
        "/api/v1/analytics/payment-channels",
        "/api/v1/analytics/currency-summary",
        "/api/v1/analytics/transaction-status",
        "/api/v1/analytics/customer-segments",
        "/api/v1/analytics/geography",
        "/api/v1/data-quality",
        "/api/v1/pipeline-status",
        "/api/v1/reconciliation",
        "/api/v1/lineage",
        "/api/v1/failure-recovery",
        "/api/v1/analytics/account-reconciliation",
    ):
        resp = client.get(ep)
        assert resp.status_code == 200, f"Failed on {ep}: {resp.text}"

    # Transactions list, detail, CSV export
    tx_list = client.get("/api/v1/transactions?page=1&page_size=5").json()
    assert tx_list["total"] == 200
    tx_id = tx_list["items"][0]["transaction_id"]
    assert tx_list["items"][0]["masked_source_account"].startswith("****")
    detail = client.get(f"/api/v1/transactions/{tx_id}").json()
    assert len(detail["ledger_entries"]) == 2
    assert len(detail["validation_checks"]) == 3
    assert len(detail["lineage_path"]) == 4

    from monitoring.cloudwatch import emit_cloudwatch_pipeline_metrics

    emf = emit_cloudwatch_pipeline_metrics(
        stage="silver",
        freshness_lag_seconds=12.5,
        records_processed=200,
        failed_records=0,
        estimated_cost_usd_per_million=0.45,
    )
    assert emf["sla_breached"] is False
    assert emf["Stage"] == "silver"
    assert client.get("/api/v1/transactions/nonexistent-id").status_code == 404
    csv_resp = client.get("/api/v1/transactions/export/csv?limit=10")
    assert csv_resp.status_code == 200
    assert "text/csv" in csv_resp.headers["content-type"]

    # Auth enforcement on protected endpoints
    assert client.post("/api/v1/reconciliation/run").status_code == 401
    assert (
        client.post(
            "/api/v1/reconciliation/run", headers={"X-API-Key": "test-secret-key"}
        ).status_code
        == 200
    )

    get_settings.cache_clear()
    get_cache.cache_clear()
