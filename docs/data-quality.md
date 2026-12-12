# Data Quality & Governance Framework

## Overview ([framework.py](../quality/framework.py))
Implements **35 automated SQL data quality rules** (`DQ-001` through `DQ-035`) across 10 governance categories:
- **Null Validation** (`DQ-001`..`DQ-005`)
- **Duplicate Detection** (`DQ-006`..`DQ-008`)
- **Referential Integrity** (`DQ-009`..`DQ-012`)
- **Timestamp & Freshness** (`DQ-013`..`DQ-015`)
- **Domain & Enum Compliance** (`DQ-016`..`DQ-020`)
- **Monetary Precision & Bounds** (`DQ-021`..`DQ-024`)
- **Double-Entry Ledger Balance** (`DQ-025`..`DQ-026`)
- **State Machine Transitions** (`DQ-027`)
- **Orphan & Volume Detection** (`DQ-028`..`DQ-030`)
- **Reconciliation & PII Masking Compliance** (`DQ-031`..`DQ-035`)

## Documented Score Formula
$$\text{Score} = 0.70 \times \left(\frac{\text{Rules Passed}}{\text{Total Rules}} \times 100\right) + 0.30 \times \overline{\text{Rule Record Pass Rate}}$$

## Quarantine, Lineage & Reprocessing
- Invalid streaming/batch records are isolated into `data/quarantine/quarantined_transactions.jsonl` with explicit rule-ID rejection reasons (`DQ-016:UNSUPPORTED_CURRENCY`, `DQ-021:NON_POSITIVE_AMOUNT`) and masked account identifiers.
- `reprocess_quarantined_records()` in [reconciliation.py](../quality/reconciliation.py) applies controlled remediation rules and revalidates before promotion.
- [lineage.py](../quality/lineage.py) tracks source-to-target mappings across PostgreSQL, Kafka, Delta Medallion layers, and OLAP tables.
- `export_great_expectations_suite()` exports an ExpectationSuite JSON artifact for external governance tooling.
