"""Unit tests for 35 DQ rules, quarantine, reconciliation, Star Schema SCD1/SCD2, and 32 SQL queries."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from analytics.query_runner import benchmark_query_optimization, load_named_queries, run_all_queries
from analytics.warehouse_scd import StarSchemaWarehouse
from generators.engine import BankingDataGenerator
from generators.profiles import resolve_profile
from quality.framework import DataQualityEngine
from quality.lineage import get_lineage_manifest
from quality.reconciliation import reconcile_oltp_vs_analytical, reprocess_quarantined_records
from storage.local_analytics import LocalAnalyticalStore


@pytest.mark.unit
def test_dq_35_rules_quarantine_scd_and_32_queries(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    duck_path = tmp_path / "warehouse.duckdb"
    q_dir = tmp_path / "quarantine"

    profile = resolve_profile(transactions=400)
    BankingDataGenerator(profile=profile, seed=42).generate_to_files(
        data_dir, inject_anomalies=False
    )

    store = LocalAnalyticalStore(db_path=duck_path)
    counts = store.load_from_dataset_dir(data_dir)
    assert counts["transactions"] == 400

    # 1. Execute all 35 core DQ rules and expanded 52 DQ rules on clean dataset
    dq_core = DataQualityEngine(db_path=duck_path, quarantine_dir=q_dir, include_extended=False)
    assert len(dq_core.rules) == 35
    dq = DataQualityEngine(db_path=duck_path, quarantine_dir=q_dir, include_extended=True)
    assert len(dq.rules) == 52
    report = dq.run_all_rules()
    assert report["rules_evaluated"] == 52
    assert report["overall_score_pct"] >= 99.0
    suite = dq.export_great_expectations_suite()
    assert suite["meta"]["total_rules"] == 52

    # 2. Inject intentional bad records into quarantine & reprocess
    bad_batch = [
        {
            "transaction_id": "bad-1",
            "currency": "XXX",
            "transaction_type": "card_payment",
            "channel": "mobile_app",
            "status": "settled",
            "amount": "-25.00",
        },
        {
            "transaction_id": "good-1",
            "currency": "QAR",
            "transaction_type": "card_payment",
            "channel": "mobile_app",
            "status": "settled",
            "amount": "120.00",
        },
    ]
    valid, quarantined = dq.quarantine_records(bad_batch)
    assert len(valid) == 1
    assert len(quarantined) == 1
    assert "DQ-016:UNSUPPORTED_CURRENCY" in quarantined[0]["rejection_reasons"]

    reproc = reprocess_quarantined_records(quarantine_file=q_dir / "quarantined_transactions.jsonl")
    assert reproc["recovered"] == 1

    # 3. Reconciliation
    recon = reconcile_oltp_vs_analytical(duckdb_path=duck_path)
    assert recon["status"] == "RECONCILED"
    assert recon["ledger_imbalance_transactions"] == 0

    # 4. Star Schema SCD1 + SCD2 Versioning
    wh = StarSchemaWarehouse(db_path=duck_path)
    scd1_res = wh.apply_scd1_branches_and_merchants()
    assert scd1_res["dim_branch"] > 0

    t1 = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    wh.apply_scd2_customers(effective_ts=t1)
    with duckdb.connect(str(duck_path)) as conn:
        first_cust = conn.execute(
            "SELECT customer_id, customer_ref, country, city, kyc_status, risk_tier FROM customers LIMIT 1"
        ).fetchone()
    # Mutate customer segment to private_wealth and verify SCD2 expires prior version
    wh.apply_scd2_customers(
        incoming_records=[
            {
                "customer_id": first_cust[0],
                "customer_ref": first_cust[1],
                "country": first_cust[2],
                "city": first_cust[3],
                "segment": "private_wealth",
                "kyc_status": first_cust[4],
                "risk_tier": "high",
            }
        ],
        effective_ts=t1 + timedelta(days=5),
    )
    with duckdb.connect(str(duck_path)) as conn:
        versions = conn.execute(
            "SELECT segment, is_current FROM dim_customer_scd2 WHERE customer_id = ? ORDER BY valid_from",
            [first_cust[0]],
        ).fetchall()
        assert len(versions) == 2
        assert versions[0][1] is False
        assert versions[1][0] == "private_wealth"
        assert versions[1][1] is True

    fact_cnt = wh.load_fact_transactions_incremental()
    assert fact_cnt == 400

    # 5. Execute all 32 SQL queries + EXPLAIN ANALYZE optimization comparison
    queries = load_named_queries()
    assert len(queries) >= 32
    q_results = run_all_queries(db_path=duck_path)
    assert len(q_results) >= 32
    opt_results = benchmark_query_optimization(db_path=duck_path)
    assert len(opt_results) == 1
    assert len(get_lineage_manifest()) == 3
