# Database Design & Double-Entry Ledger

## Entity Relationship Diagram
See [banking-erd.mmd](diagrams/banking-erd.mmd) for the complete Mermaid ERD.

## 13 Normalized Tables
1. `branches`: GCC & global branch hierarchy (`branch_code`, `swift_code`, region, partial active index).
2. `customers`: Customer master (`segment`, `kyc_status`, `risk_tier`, masked national ID).
3. `accounts`: Multi-currency accounts (`QAR, AED, SAR, INR, USD, EUR, GBP`) with `NUMERIC(18,4)` balances and non-negative check constraints.
4. `merchants`: Merchant directory (`mcc`, `category`, `settlement_account_id`, risk score).
5. `beneficiaries`: Verified international/domestic payees with `(customer_id, iban_or_account)` unique constraint.
6. `cards`: Masked PAN (`4111-XXXX-XXXX-1234`), SHA-256 PAN hash, network (`visa, mastercard, naps, mada`).
7. `exchange_rates`: Cross-currency rates at `NUMERIC(18,8)` precision.
8. `transactions`: Range-partitioned by `event_time` (monthly partitions), enforcing `idempotency_key` uniqueness, positive `amount`, and lifecycle status checks.
9. `transaction_entries`: Double-entry accounting legs (`DEBIT` / `CREDIT`, `entry_sequence`, `balance_after`).
10. `loans`: Personal, mortgage, auto, and SME working capital facilities.
11. `loan_payments`: Principal/interest breakdown linked 1:1 to `transactions`.
12. `transaction_status_history`: Full immutable audit trail of state transitions.
13. `audit_events`: Range-partitioned JSONB compliance audit log.

## Financial Precision & Double-Entry Invariants
- All money fields use `NUMERIC(18, 4)` in SQL and `decimal.Decimal` in Python (`database/ledger.py`). Passing a `float` to `quantize_money()` raises `LedgerInvariantError`.
- `LedgerService.post_transaction()` acquires row-level `FOR UPDATE` locks in PostgreSQL, checks `idempotency_key` to prevent duplicate postings, verifies sufficient `available_balance`, and inserts balanced `DEBIT` + `CREDIT` legs where `SUM(DEBIT) == SUM(CREDIT)`.
- Every table sets `REPLICA IDENTITY FULL` so Debezium emits complete `before` and `after` images on `UPDATE` and `DELETE`.
