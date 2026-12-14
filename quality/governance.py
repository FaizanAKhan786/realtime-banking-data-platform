"""Governance, Data Contract verification, and synthetic AWS Lake Formation RBAC policy enforcement."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from config.logging import mask_account_number


@dataclass(frozen=True)
class LakeFormationPolicy:
    """Represents a column-masking + row-filter data access policy for a synthetic IAM role."""

    role_name: str
    allowed_countries: tuple[str, ...] | None  # None = global access
    masked_columns: tuple[str, ...]
    denied_columns: tuple[str, ...] = ()


ROLE_POLICIES: dict[str, LakeFormationPolicy] = {
    "role_qatar_analyst": LakeFormationPolicy(
        role_name="role_qatar_analyst",
        allowed_countries=("Qatar",),
        masked_columns=("email", "phone", "national_id_masked", "source_account_id"),
    ),
    "role_uae_analyst": LakeFormationPolicy(
        role_name="role_uae_analyst",
        allowed_countries=("UAE",),
        masked_columns=("email", "phone", "national_id_masked", "source_account_id"),
    ),
    "role_risk_compliance": LakeFormationPolicy(
        role_name="role_risk_compliance",
        allowed_countries=None,
        masked_columns=(),
    ),
    "role_bi_viewer": LakeFormationPolicy(
        role_name="role_bi_viewer",
        allowed_countries=None,
        masked_columns=("email", "phone", "national_id_masked", "source_account_id"),
        denied_columns=("national_id_masked",),
    ),
}


def apply_lake_formation_access_control(
    records: list[dict[str, Any]],
    role_name: str,
) -> list[dict[str, Any]]:
    """Enforce synthetic row-level and column-level permissions on dataset rows."""
    if role_name not in ROLE_POLICIES:
        raise PermissionError(f"Unknown IAM / Lake Formation role: {role_name}")

    policy = ROLE_POLICIES[role_name]
    result: list[dict[str, Any]] = []
    for row in records:
        if (
            policy.allowed_countries is not None
            and row.get("country") not in policy.allowed_countries
        ):
            continue
        filtered = {k: v for k, v in row.items() if k not in policy.denied_columns}
        for col in policy.masked_columns:
            if col in filtered and filtered[col] is not None:
                if col in ("source_account_id", "account_number"):
                    filtered[col] = mask_account_number(str(filtered[col]))
                else:
                    filtered[col] = "***REDACTED***"
        result.append(filtered)
    return result


def validate_data_contract(
    records: list[dict[str, Any]],
    contract_path: Path | None = None,
) -> dict[str, Any]:
    """Validate synthetic records against a declarative YAML data contract."""
    path = contract_path or (
        Path(__file__).resolve().parent / "contracts" / "transactions_contract_v2.yaml"
    )
    contract = yaml.safe_load(path.read_text(encoding="utf-8"))
    schema_rules = {col["name"]: col for col in contract.get("schema", [])}

    violations: list[dict[str, Any]] = []
    for idx, rec in enumerate(records):
        for col_name, spec in schema_rules.items():
            val = rec.get(col_name)
            if not spec.get("nullable", True) and (val is None or str(val).strip() == ""):
                violations.append({"row_index": idx, "column": col_name, "error": "NULL_VIOLATION"})
                continue
            if "allowed_values" in spec and val is not None and val not in spec["allowed_values"]:
                violations.append(
                    {"row_index": idx, "column": col_name, "error": f"INVALID_ENUM:{val}"}
                )
            if "min_exclusive" in spec and val is not None:
                try:
                    if float(val) <= float(spec["min_exclusive"]):
                        violations.append(
                            {"row_index": idx, "column": col_name, "error": "MIN_BOUND_VIOLATION"}
                        )
                except (TypeError, ValueError):
                    violations.append(
                        {"row_index": idx, "column": col_name, "error": "INVALID_NUMERIC"}
                    )

    return {
        "contract_dataset": contract.get("dataset"),
        "contract_version": contract.get("contract_version"),
        "rows_checked": len(records),
        "violation_count": len(violations),
        "compliant": len(violations) == 0,
        "violations": violations,
    }
