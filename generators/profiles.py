"""Dataset scale profiles for deterministic synthetic banking generation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

ProfileName = Literal["development", "small", "medium", "large", "stress"]


@dataclass(frozen=True)
class ScaleProfile:
    """Entity counts for a benchmark or development scale profile."""

    name: str
    transactions: int
    customers: int
    accounts: int
    merchants: int
    branches: int
    cards: int
    loans: int
    beneficiaries: int


PROFILES: dict[ProfileName, ScaleProfile] = {
    "development": ScaleProfile(
        name="development",
        transactions=10_000,
        customers=1_000,
        accounts=2_500,
        merchants=250,
        branches=20,
        cards=1_200,
        loans=500,
        beneficiaries=1_500,
    ),
    "small": ScaleProfile(
        name="small",
        transactions=100_000,
        customers=10_000,
        accounts=25_000,
        merchants=2_000,
        branches=100,
        cards=10_000,
        loans=5_000,
        beneficiaries=15_000,
    ),
    "medium": ScaleProfile(
        name="medium",
        transactions=1_000_000,
        customers=50_000,
        accounts=125_000,
        merchants=10_000,
        branches=250,
        cards=50_000,
        loans=25_000,
        beneficiaries=60_000,
    ),
    "large": ScaleProfile(
        name="large",
        transactions=10_000_000,
        customers=100_000,
        accounts=250_000,
        merchants=20_000,
        branches=500,
        cards=100_000,
        loans=50_000,
        beneficiaries=120_000,
    ),
    "stress": ScaleProfile(
        name="stress",
        transactions=50_000_000,
        customers=100_000,
        accounts=250_000,
        merchants=20_000,
        branches=500,
        cards=100_000,
        loans=50_000,
        beneficiaries=120_000,
    ),
}


def resolve_profile(
    profile: ProfileName | None = None, transactions: int | None = None
) -> ScaleProfile:
    """Resolve either a named profile or scale supporting tables proportionally to transactions."""
    if profile is not None:
        base = PROFILES[profile]
        if transactions is None or transactions == base.transactions:
            return base
    tx_count = transactions or 10_000
    ratio = min(1.0, max(0.001, tx_count / 10_000_000))
    return ScaleProfile(
        name=profile or "custom",
        transactions=tx_count,
        customers=max(50, min(100_000, int(100_000 * (ratio**0.6)))),
        accounts=max(100, min(250_000, int(250_000 * (ratio**0.6)))),
        merchants=max(20, min(20_000, int(20_000 * (ratio**0.55)))),
        branches=max(10, min(500, int(500 * (ratio**0.4)))),
        cards=max(50, min(100_000, int(100_000 * (ratio**0.6)))),
        loans=max(25, min(50_000, int(50_000 * (ratio**0.6)))),
        beneficiaries=max(50, min(120_000, int(120_000 * (ratio**0.6)))),
    )
