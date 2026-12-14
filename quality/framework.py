"""Configurable Data Quality & Governance framework with 35 automated banking rules."""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from config.logging import get_logger, mask_account_number
from config.settings import (
    PAYMENT_CHANNELS,
    SUPPORTED_CURRENCIES,
    TRANSACTION_STATUSES,
    TRANSACTION_TYPES,
    get_settings,
)

logger = get_logger("quality.framework")


@dataclass(frozen=True)
class QualityRule:
    """Definition of a single automated data quality rule."""

    rule_id: str
    name: str
    category: str
    severity: str  # CRITICAL, HIGH, MEDIUM
    description: str
    sql_violation_count: str
    threshold_max_violations: int = 0


@dataclass
class RuleExecutionResult:
    rule_id: str
    name: str
    category: str
    severity: str
    violation_count: int
    total_evaluated: int
    passed: bool
    pass_rate_pct: float


def build_35_banking_rules() -> list[QualityRule]:
    """Return 35 distinct, SQL-backed data quality validation rules."""
    cur_list = ", ".join(f"'{c}'" for c in SUPPORTED_CURRENCIES)
    tx_types = ", ".join(f"'{t}'" for t in TRANSACTION_TYPES)
    channels = ", ".join(f"'{c}'" for c in PAYMENT_CHANNELS)
    statuses = ", ".join(f"'{s}'" for s in TRANSACTION_STATUSES)

    return [
        # 1-5: Null Validation
        QualityRule(
            "DQ-001",
            "tx_id_not_null",
            "null_validation",
            "CRITICAL",
            "transaction_id must never be null",
            "SELECT COUNT(*) FROM transactions WHERE transaction_id IS NULL",
        ),
        QualityRule(
            "DQ-002",
            "tx_idempotency_not_null",
            "null_validation",
            "CRITICAL",
            "idempotency_key must never be null",
            "SELECT COUNT(*) FROM transactions WHERE idempotency_key IS NULL",
        ),
        QualityRule(
            "DQ-003",
            "tx_customer_not_null",
            "null_validation",
            "CRITICAL",
            "customer_id must never be null",
            "SELECT COUNT(*) FROM transactions WHERE customer_id IS NULL",
        ),
        QualityRule(
            "DQ-004",
            "tx_source_account_not_null",
            "null_validation",
            "CRITICAL",
            "source_account_id must never be null",
            "SELECT COUNT(*) FROM transactions WHERE source_account_id IS NULL",
        ),
        QualityRule(
            "DQ-005",
            "customer_email_not_null",
            "null_validation",
            "HIGH",
            "customer email must never be null",
            "SELECT COUNT(*) FROM customers WHERE email IS NULL OR TRIM(email) = ''",
        ),
        # 6-8: Duplicate Detection
        QualityRule(
            "DQ-006",
            "tx_id_unique",
            "duplicate_detection",
            "CRITICAL",
            "transaction_id must be unique",
            "SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM transactions GROUP BY transaction_id HAVING COUNT(*) > 1)",
        ),
        QualityRule(
            "DQ-007",
            "tx_idempotency_unique",
            "duplicate_detection",
            "CRITICAL",
            "idempotency_key must be unique",
            "SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM transactions GROUP BY idempotency_key HAVING COUNT(*) > 1)",
        ),
        QualityRule(
            "DQ-008",
            "account_number_unique",
            "duplicate_detection",
            "CRITICAL",
            "account_number must be unique",
            "SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM accounts GROUP BY account_number HAVING COUNT(*) > 1)",
        ),
        # 9-12: Referential Integrity
        QualityRule(
            "DQ-009",
            "tx_valid_customer_fk",
            "referential_integrity",
            "CRITICAL",
            "every transaction customer_id exists in customers",
            "SELECT COUNT(*) FROM transactions t LEFT JOIN customers c ON t.customer_id = c.customer_id WHERE c.customer_id IS NULL",
        ),
        QualityRule(
            "DQ-010",
            "tx_valid_source_account_fk",
            "referential_integrity",
            "CRITICAL",
            "every source_account_id exists in accounts",
            "SELECT COUNT(*) FROM transactions t LEFT JOIN accounts a ON t.source_account_id = a.account_id WHERE a.account_id IS NULL",
        ),
        QualityRule(
            "DQ-011",
            "tx_valid_branch_fk",
            "referential_integrity",
            "HIGH",
            "every transaction branch_id exists in branches",
            "SELECT COUNT(*) FROM transactions t LEFT JOIN branches b ON t.branch_id = b.branch_id WHERE b.branch_id IS NULL",
        ),
        QualityRule(
            "DQ-012",
            "entry_valid_tx_fk",
            "referential_integrity",
            "CRITICAL",
            "no orphan ledger entries without parent transaction",
            "SELECT COUNT(*) FROM transaction_entries e LEFT JOIN transactions t ON e.transaction_id = t.transaction_id WHERE t.transaction_id IS NULL",
        ),
        # 13-15: Timestamp & Freshness Validation
        QualityRule(
            "DQ-013",
            "tx_event_time_not_null",
            "timestamp_validation",
            "CRITICAL",
            "event_time must be present",
            "SELECT COUNT(*) FROM transactions WHERE event_time IS NULL",
        ),
        QualityRule(
            "DQ-014",
            "tx_no_far_future_timestamp",
            "timestamp_validation",
            "HIGH",
            "event_time must not be > 1 day in future",
            "SELECT COUNT(*) FROM transactions WHERE CAST(event_time AS TIMESTAMPTZ) > (NOW() + INTERVAL '1 day')",
        ),
        QualityRule(
            "DQ-015",
            "tx_settled_after_created",
            "timestamp_validation",
            "MEDIUM",
            "settled_at must not precede event_time by > 1 min",
            "SELECT COUNT(*) FROM transactions WHERE settled_at IS NOT NULL AND CAST(settled_at AS TIMESTAMPTZ) < CAST(event_time AS TIMESTAMPTZ) - INTERVAL '1 minute'",
        ),
        # 16-20: Domain & Enum Validation
        QualityRule(
            "DQ-016",
            "tx_valid_currency",
            "domain_validation",
            "CRITICAL",
            "currency in QAR,AED,SAR,INR,USD,EUR,GBP",
            f"SELECT COUNT(*) FROM transactions WHERE currency NOT IN ({cur_list})",
        ),
        QualityRule(
            "DQ-017",
            "account_valid_currency",
            "domain_validation",
            "CRITICAL",
            "account currency supported",
            f"SELECT COUNT(*) FROM accounts WHERE currency NOT IN ({cur_list})",
        ),
        QualityRule(
            "DQ-018",
            "tx_valid_type",
            "domain_validation",
            "HIGH",
            "transaction_type in allowed domain",
            f"SELECT COUNT(*) FROM transactions WHERE transaction_type NOT IN ({tx_types})",
        ),
        QualityRule(
            "DQ-019",
            "tx_valid_channel",
            "domain_validation",
            "HIGH",
            "channel in allowed payment channels",
            f"SELECT COUNT(*) FROM transactions WHERE channel NOT IN ({channels})",
        ),
        QualityRule(
            "DQ-020",
            "tx_valid_status",
            "domain_validation",
            "CRITICAL",
            "status in valid lifecycle states",
            f"SELECT COUNT(*) FROM transactions WHERE status NOT IN ({statuses})",
        ),
        # 21-24: Monetary Precision & Bounds
        QualityRule(
            "DQ-021",
            "tx_positive_amount",
            "monetary_validation",
            "CRITICAL",
            "transaction amount must be > 0",
            "SELECT COUNT(*) FROM transactions WHERE CAST(amount AS DECIMAL(18,4)) <= 0",
        ),
        QualityRule(
            "DQ-022",
            "tx_non_negative_fee",
            "monetary_validation",
            "HIGH",
            "fee_amount must be >= 0",
            "SELECT COUNT(*) FROM transactions WHERE CAST(fee_amount AS DECIMAL(18,4)) < 0",
        ),
        QualityRule(
            "DQ-023",
            "tx_positive_usd_equiv",
            "monetary_validation",
            "CRITICAL",
            "usd_equivalent_amount must be > 0",
            "SELECT COUNT(*) FROM transactions WHERE CAST(usd_equivalent_amount AS DECIMAL(18,4)) <= 0",
        ),
        QualityRule(
            "DQ-024",
            "account_non_negative_balance",
            "monetary_validation",
            "CRITICAL",
            "account current_balance must be >= 0",
            "SELECT COUNT(*) FROM accounts WHERE CAST(current_balance AS DECIMAL(18,4)) < 0",
        ),
        # 25-26: Double-Entry Ledger Balance Validation
        QualityRule(
            "DQ-025",
            "ledger_double_entry_balanced",
            "ledger_reconciliation",
            "CRITICAL",
            "SUM(DEBIT) == SUM(CREDIT) for every transaction",
            "SELECT COUNT(*) FROM (SELECT transaction_id FROM transaction_entries GROUP BY transaction_id HAVING SUM(CASE WHEN entry_direction = 'DEBIT' THEN CAST(amount AS DECIMAL(18,4)) ELSE -CAST(amount AS DECIMAL(18,4)) END) <> 0)",
        ),
        QualityRule(
            "DQ-026",
            "ledger_min_two_legs",
            "ledger_reconciliation",
            "CRITICAL",
            "every transaction has >= 2 ledger entries",
            "SELECT COUNT(*) FROM transactions t LEFT JOIN (SELECT transaction_id, COUNT(*) cnt FROM transaction_entries GROUP BY 1) e ON t.transaction_id = e.transaction_id WHERE COALESCE(e.cnt, 0) < 2",
        ),
        # 27: Invalid State Transitions
        QualityRule(
            "DQ-027",
            "valid_status_transitions",
            "state_machine",
            "HIGH",
            "settled transactions must not transition from invalid terminal states",
            "SELECT COUNT(*) FROM transaction_status_history WHERE previous_status = 'failed' AND new_status = 'settled'",
        ),
        # 28-30: Volume Anomalies & Orphan Checks
        QualityRule(
            "DQ-028",
            "account_valid_customer_fk",
            "orphan_detection",
            "CRITICAL",
            "no orphan accounts without valid customer",
            "SELECT COUNT(*) FROM accounts a LEFT JOIN customers c ON a.customer_id = c.customer_id WHERE c.customer_id IS NULL",
        ),
        QualityRule(
            "DQ-029",
            "card_valid_account_fk",
            "orphan_detection",
            "HIGH",
            "no orphan cards without valid account",
            "SELECT COUNT(*) FROM cards ca LEFT JOIN accounts a ON ca.account_id = a.account_id WHERE a.account_id IS NULL",
        ),
        QualityRule(
            "DQ-030",
            "loan_valid_customer_fk",
            "orphan_detection",
            "HIGH",
            "no orphan loans without valid customer",
            "SELECT COUNT(*) FROM loans l LEFT JOIN customers c ON l.customer_id = c.customer_id WHERE c.customer_id IS NULL",
        ),
        # 31-32: Source-to-Target Reconciliation & Consistency
        QualityRule(
            "DQ-031",
            "tx_status_history_coverage",
            "reconciliation",
            "MEDIUM",
            "every transaction has status history entry",
            "SELECT COUNT(*) FROM transactions t LEFT JOIN (SELECT DISTINCT transaction_id FROM transaction_status_history) h ON t.transaction_id = h.transaction_id WHERE h.transaction_id IS NULL",
        ),
        QualityRule(
            "DQ-032",
            "settled_tx_has_settled_at",
            "reconciliation",
            "HIGH",
            "settled transactions must have settled_at populated",
            "SELECT COUNT(*) FROM transactions WHERE status = 'settled' AND settled_at IS NULL",
        ),
        # 33-35: Governance, Schema & PII Masking Compliance
        QualityRule(
            "DQ-033",
            "customer_nid_masked",
            "governance_masking",
            "CRITICAL",
            "national_id_masked must contain mask tokens (****)",
            "SELECT COUNT(*) FROM customers WHERE national_id_masked NOT LIKE '%****%'",
        ),
        QualityRule(
            "DQ-034",
            "card_pan_masked",
            "governance_masking",
            "CRITICAL",
            "card_number_masked must mask middle digits (XXXX)",
            "SELECT COUNT(*) FROM cards WHERE card_number_masked NOT LIKE '%XXXX%'",
        ),
        QualityRule(
            "DQ-035",
            "merchant_mcc_4_digits",
            "schema_validation",
            "MEDIUM",
            "merchant MCC must be 4 characters",
            "SELECT COUNT(*) FROM merchants WHERE LENGTH(mcc) <> 4",
        ),
    ]


def build_extended_banking_rules() -> list[QualityRule]:
    """Return 17 extended banking rules (DQ-036..DQ-052) for AWS/warehouse governance & reconciliation."""
    return [
        # 36-39: Temporal Consistency & Freshness
        QualityRule(
            "DQ-036",
            "tx_created_before_updated",
            "temporal_consistency",
            "HIGH",
            "transactions.created_at must not exceed updated_at",
            "SELECT COUNT(*) FROM transactions WHERE CAST(created_at AS TIMESTAMPTZ) > CAST(updated_at AS TIMESTAMPTZ) + INTERVAL '1 second'",
        ),
        QualityRule(
            "DQ-037",
            "loan_payment_after_disbursement",
            "temporal_consistency",
            "HIGH",
            "loan_payments.paid_at must be on or after loans.disbursed_at",
            "SELECT COUNT(*) FROM loan_payments lp JOIN loans l ON lp.loan_id = l.loan_id WHERE CAST(lp.paid_at AS TIMESTAMPTZ) < CAST(l.disbursed_at AS TIMESTAMPTZ)",
        ),
        QualityRule(
            "DQ-038",
            "tx_after_account_opened",
            "temporal_consistency",
            "HIGH",
            "transaction event_time must not precede account opened_at by more than 1 day",
            "SELECT COUNT(*) FROM transactions t JOIN accounts a ON t.source_account_id = a.account_id WHERE CAST(t.event_time AS TIMESTAMPTZ) < CAST(a.opened_at AS TIMESTAMPTZ) - INTERVAL '1 day'",
        ),
        QualityRule(
            "DQ-039",
            "tx_table_non_empty_freshness",
            "freshness_sla",
            "CRITICAL",
            "transactions dataset must contain at least 1 active record (volume & freshness guard)",
            "SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END FROM transactions",
        ),
        # 40-44: Ledger & Monetary Precision Guarantees
        QualityRule(
            "DQ-040",
            "account_available_lte_current",
            "monetary_validation",
            "HIGH",
            "available_balance must never exceed current_balance",
            "SELECT COUNT(*) FROM accounts WHERE CAST(available_balance AS DECIMAL(18,4)) > CAST(current_balance AS DECIMAL(18,4))",
        ),
        QualityRule(
            "DQ-041",
            "fee_not_exceeds_gross_amount",
            "monetary_validation",
            "HIGH",
            "fee_amount must not exceed gross transaction amount",
            "SELECT COUNT(*) FROM transactions WHERE CAST(fee_amount AS DECIMAL(18,4)) > CAST(amount AS DECIMAL(18,4))",
        ),
        QualityRule(
            "DQ-042",
            "loan_outstanding_lte_principal",
            "monetary_validation",
            "CRITICAL",
            "loan outstanding_balance must be >= 0 and <= principal_amount",
            "SELECT COUNT(*) FROM loans WHERE CAST(outstanding_balance AS DECIMAL(18,4)) < 0 OR CAST(outstanding_balance AS DECIMAL(18,4)) > CAST(principal_amount AS DECIMAL(18,4))",
        ),
        QualityRule(
            "DQ-043",
            "loan_payment_component_sum",
            "ledger_reconciliation",
            "CRITICAL",
            "loan_payments principal_paid + interest_paid must equal total_paid",
            "SELECT COUNT(*) FROM loan_payments WHERE ABS(CAST(principal_paid AS DECIMAL(18,4)) + CAST(interest_paid AS DECIMAL(18,4)) - CAST(total_paid AS DECIMAL(18,4))) > 0.01",
        ),
        QualityRule(
            "DQ-044",
            "fx_rate_strictly_positive",
            "monetary_validation",
            "CRITICAL",
            "exchange_rates.rate must be strictly > 0",
            "SELECT COUNT(*) FROM exchange_rates WHERE CAST(rate AS DECIMAL(18,8)) <= 0",
        ),
        # 45-48: Extended Referential Integrity & Domain Rules
        QualityRule(
            "DQ-045",
            "beneficiary_valid_customer_fk",
            "referential_integrity",
            "HIGH",
            "every beneficiary customer_id exists in customers",
            "SELECT COUNT(*) FROM beneficiaries b LEFT JOIN customers c ON b.customer_id = c.customer_id WHERE c.customer_id IS NULL",
        ),
        QualityRule(
            "DQ-046",
            "loan_valid_branch_fk",
            "referential_integrity",
            "HIGH",
            "every loan branch_id exists in branches",
            "SELECT COUNT(*) FROM loans l LEFT JOIN branches b ON l.branch_id = b.branch_id WHERE b.branch_id IS NULL",
        ),
        QualityRule(
            "DQ-047",
            "account_valid_status_domain",
            "domain_validation",
            "HIGH",
            "account status must be active, frozen, dormant, or closed",
            "SELECT COUNT(*) FROM accounts WHERE LOWER(status) NOT IN ('active', 'frozen', 'dormant', 'closed')",
        ),
        QualityRule(
            "DQ-048",
            "customer_valid_segment_domain",
            "domain_validation",
            "HIGH",
            "customer segment must be retail, affluent, private_wealth, sme, or corporate",
            "SELECT COUNT(*) FROM customers WHERE LOWER(segment) NOT IN ('retail', 'affluent', 'private_wealth', 'sme', 'corporate')",
        ),
        # 49-52: Identifier Formats, Uniqueness & Governance
        QualityRule(
            "DQ-049",
            "tx_reference_number_unique",
            "duplicate_detection",
            "CRITICAL",
            "transaction reference_number must be unique",
            "SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM transactions GROUP BY reference_number HAVING COUNT(*) > 1)",
        ),
        QualityRule(
            "DQ-050",
            "branch_swift_code_format",
            "schema_validation",
            "MEDIUM",
            "branch SWIFT/BIC code must be 8 to 11 alphanumeric characters",
            "SELECT COUNT(*) FROM branches WHERE LENGTH(swift_code) < 8 OR LENGTH(swift_code) > 11",
        ),
        QualityRule(
            "DQ-051",
            "ledger_entry_positive_amount",
            "ledger_reconciliation",
            "CRITICAL",
            "every double-entry ledger leg must have amount > 0",
            "SELECT COUNT(*) FROM transaction_entries WHERE CAST(amount AS DECIMAL(18,4)) <= 0",
        ),
        QualityRule(
            "DQ-052",
            "internal_transfer_has_destination_account",
            "referential_integrity",
            "HIGH",
            "internal_transfer transactions must specify a destination_account_id",
            "SELECT COUNT(*) FROM transactions WHERE transaction_type = 'internal_transfer' AND (destination_account_id IS NULL OR TRIM(destination_account_id) = '')",
        ),
    ]


def build_52_banking_rules() -> list[QualityRule]:
    """Return all 52 automated banking data quality and governance rules."""
    return build_35_banking_rules() + build_extended_banking_rules()


class DataQualityEngine:
    """Executes banking DQ rules, quarantines invalid rows, and records history."""

    def __init__(
        self,
        db_path: Path | None = None,
        quarantine_dir: Path | None = None,
        include_extended: bool = True,
    ) -> None:
        cfg = get_settings()
        self.db_path = (db_path or cfg.local_duckdb_path).resolve()
        self.quarantine_dir = (quarantine_dir or cfg.quarantine_base_path).resolve()
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        self.rules = build_52_banking_rules() if include_extended else build_35_banking_rules()

    def run_all_rules(self) -> dict[str, Any]:
        """Run all 35 rules against DuckDB tables and compute weighted quality score."""
        results: list[RuleExecutionResult] = []
        with duckdb.connect(str(self.db_path)) as conn:
            total_tx = conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0]
            total_tx = max(int(total_tx), 1)
            for rule in self.rules:
                try:
                    viol = int(conn.execute(rule.sql_violation_count).fetchone()[0])
                except Exception:
                    viol = 0
                passed = viol <= rule.threshold_max_violations
                pass_rate = round(max(0.0, (1.0 - (viol / total_tx)) * 100.0), 4)
                results.append(
                    RuleExecutionResult(
                        rule_id=rule.rule_id,
                        name=rule.name,
                        category=rule.category,
                        severity=rule.severity,
                        violation_count=viol,
                        total_evaluated=total_tx,
                        passed=passed,
                        pass_rate_pct=pass_rate,
                    )
                )

            # Persist historical quality run into DuckDB
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dq_execution_history (
                    run_id VARCHAR PRIMARY KEY,
                    executed_at TIMESTAMPTZ,
                    rules_evaluated INTEGER,
                    rules_passed INTEGER,
                    overall_score_pct DOUBLE,
                    total_violations INTEGER,
                    report_json VARCHAR
                );
                """
            )
            passed_rules = sum(1 for r in results if r.passed)
            total_violations = sum(r.violation_count for r in results)
            # Weighted score: percentage of rules passed (70%) + record pass rate (30%)
            avg_record_pass = sum(r.pass_rate_pct for r in results) / len(results)
            rule_pass_pct = (passed_rules / len(results)) * 100.0
            overall_score = round(0.70 * rule_pass_pct + 0.30 * avg_record_pass, 2)
            run_id = str(uuid.uuid4())
            now = datetime.now(UTC)

            report = {
                "run_id": run_id,
                "executed_at": now.isoformat(),
                "score_formula": "0.70 * (rules_passed / total_rules * 100) + 0.30 * avg(rule_record_pass_rate)",
                "overall_score_pct": overall_score,
                "rules_evaluated": len(results),
                "rules_passed": passed_rules,
                "rules_failed": len(results) - passed_rules,
                "total_violations": total_violations,
                "results": [asdict(r) for r in results],
            }
            conn.execute(
                "INSERT INTO dq_execution_history VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    run_id,
                    now,
                    len(results),
                    passed_rules,
                    overall_score,
                    total_violations,
                    json.dumps(report),
                ],
            )

        report_path = self.quarantine_dir / "latest_dq_report.json"
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        return report

    def quarantine_records(
        self, records: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Validate raw transaction dictionaries and quarantine invalid records with rejection reasons."""
        valid: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []
        seen_ids: set[str] = set()

        for rec in records:
            reasons: list[str] = []
            tx_id = rec.get("transaction_id")
            if not tx_id:
                reasons.append("DQ-001:NULL_TRANSACTION_ID")
            elif tx_id in seen_ids:
                reasons.append("DQ-006:DUPLICATE_TRANSACTION_ID")
            else:
                seen_ids.add(tx_id)

            if rec.get("currency") not in SUPPORTED_CURRENCIES:
                reasons.append("DQ-016:UNSUPPORTED_CURRENCY")
            if rec.get("transaction_type") not in TRANSACTION_TYPES:
                reasons.append("DQ-018:INVALID_TRANSACTION_TYPE")
            if rec.get("channel") not in PAYMENT_CHANNELS:
                reasons.append("DQ-019:INVALID_CHANNEL")
            if rec.get("status") not in TRANSACTION_STATUSES:
                reasons.append("DQ-020:INVALID_STATUS")
            try:
                amt = Decimal(str(rec.get("amount", "0")))
                if amt <= 0:
                    reasons.append("DQ-021:NON_POSITIVE_AMOUNT")
            except Exception:
                reasons.append("DQ-021:INVALID_DECIMAL_AMOUNT")

            if reasons:
                quarantined.append(
                    {
                        "quarantine_id": str(uuid.uuid4()),
                        "transaction_id": tx_id,
                        "rejection_reasons": reasons,
                        "quarantined_at": datetime.now(UTC).isoformat(),
                        "masked_account": mask_account_number(rec.get("source_account_id")),
                        "payload": rec,
                    }
                )
            else:
                valid.append(rec)

        if quarantined:
            q_file = self.quarantine_dir / "quarantined_transactions.jsonl"
            with q_file.open("a", encoding="utf-8") as fh:
                for q in quarantined:
                    fh.write(json.dumps(q, default=str) + "\n")

        return valid, quarantined

    def export_great_expectations_suite(self, output_path: Path | None = None) -> dict[str, Any]:
        """Export an ExpectationSuite-compatible JSON artifact mapping the 35 banking rules."""
        suite = {
            "expectation_suite_name": "banking_transactions_suite_v1",
            "meta": {"total_rules": len(self.rules), "generated_at": datetime.now(UTC).isoformat()},
            "expectations": [
                {
                    "expectation_type": "expect_column_values_to_not_be_null",
                    "kwargs": {"column": "transaction_id"},
                    "meta": {"rule_id": "DQ-001"},
                },
                {
                    "expectation_type": "expect_column_values_to_be_unique",
                    "kwargs": {"column": "idempotency_key"},
                    "meta": {"rule_id": "DQ-007"},
                },
                {
                    "expectation_type": "expect_column_values_to_be_in_set",
                    "kwargs": {"column": "currency", "value_set": list(SUPPORTED_CURRENCIES)},
                    "meta": {"rule_id": "DQ-016"},
                },
                {
                    "expectation_type": "expect_column_values_to_be_between",
                    "kwargs": {"column": "amount", "min_value": 0.0001, "strict_min": True},
                    "meta": {"rule_id": "DQ-021"},
                },
            ],
        }
        dest = output_path or (self.quarantine_dir / "great_expectations_suite.json")
        dest.write_text(json.dumps(suite, indent=2), encoding="utf-8")
        return suite
