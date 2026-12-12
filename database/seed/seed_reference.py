"""Reference data seeder for branches, exchange rates, and treasury clearing accounts."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session

from config.settings import SUPPORTED_CURRENCIES
from database.ledger import DEFAULT_USD_RATES
from database.models import Account, Branch, Customer, ExchangeRate

GCC_AND_GLOBAL_BRANCHES: list[tuple[str, str, str, str, str, str]] = [
    ("QA-DOH-001", "Doha Corniche Flagship", "Qatar", "Doha", "GCC", "QNBAQAQAXXX"),
    ("QA-WST-002", "West Bay Financial Center", "Qatar", "Doha", "GCC", "QNBAQAQAXXX"),
    (
        "AE-DXB-001",
        "Dubai DIFC Corporate Hub",
        "United Arab Emirates",
        "Dubai",
        "GCC",
        "EBILAEADXXX",
    ),
    (
        "AE-AUH-002",
        "Abu Dhabi Al Maryah Branch",
        "United Arab Emirates",
        "Abu Dhabi",
        "GCC",
        "NBADAEAAXXX",
    ),
    ("SA-RUH-001", "Riyadh KAFD Main Branch", "Saudi Arabia", "Riyadh", "GCC", "NCBKSAJEXXX"),
    ("SA-JED-002", "Jeddah Red Sea Center", "Saudi Arabia", "Jeddah", "GCC", "RJHIJEDAXXX"),
    ("IN-BOM-001", "Mumbai BKC Treasury Hub", "India", "Mumbai", "South Asia", "HDFCINBBXXX"),
    (
        "GB-LON-001",
        "London Canary Wharf Branch",
        "United Kingdom",
        "London",
        "Europe",
        "BARCGB22XXX",
    ),
    (
        "US-NYC-001",
        "New York Midtown Clearing",
        "United States",
        "New York",
        "North America",
        "CHASUS33XXX",
    ),
    ("DE-FRA-001", "Frankfurt Euro Clearing", "Germany", "Frankfurt", "Europe", "DEUTDEFFXXX"),
]


def seed_reference_data(session: Session, seed_ts: datetime | None = None) -> dict[str, str]:
    """Idempotently seed baseline branches, exchange rates, and clearing accounts.

    Returns a mapping of currency -> clearing_account_id.
    """
    now = seed_ts or datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)

    # 1. Branches
    first_branch_id: str | None = None
    for code, name, country, city, region, swift in GCC_AND_GLOBAL_BRANCHES:
        existing = session.execute(
            select(Branch).where(Branch.branch_code == code)
        ).scalar_one_or_none()
        if existing is None:
            bid = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"branch:{code}"))
            existing = Branch(
                branch_id=bid,
                branch_code=code,
                branch_name=name,
                country=country,
                city=city,
                region=region,
                swift_code=swift,
                is_active=True,
                created_at=now,
                updated_at=now,
            )
            session.add(existing)
        if first_branch_id is None:
            first_branch_id = existing.branch_id
    session.flush()

    assert first_branch_id is not None

    # 2. Internal Treasury Customer
    treasury_cust_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, "customer:TREASURY-CLEARING"))
    treasury_cust = session.get(Customer, treasury_cust_id)
    if treasury_cust is None:
        treasury_cust = Customer(
            customer_id=treasury_cust_id,
            customer_ref="CUST-TREASURY-000",
            full_name="Enterprise Treasury Clearing Pool",
            email="treasury.clearing@synthetic-bank.local",
            phone="+97440000000",
            national_id_masked="SYS-****-0000",
            country="Qatar",
            city="Doha",
            segment="corporate",
            kyc_status="verified",
            risk_tier="low",
            home_branch_id=first_branch_id,
            is_active=True,
            created_at=now,
            updated_at=now,
        )
        session.add(treasury_cust)
        session.flush()

    # 3. Currency Clearing Accounts
    clearing_accounts: dict[str, str] = {}
    for cur in SUPPORTED_CURRENCIES:
        acc_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"clearing:{cur}"))
        acct = session.get(Account, acc_id)
        if acct is None:
            acct = Account(
                account_id=acc_id,
                account_number=f"CLR-{cur}-00000001",
                customer_id=treasury_cust_id,
                branch_id=first_branch_id,
                account_type="treasury",
                currency=cur,
                current_balance=Decimal("1000000000.0000"),
                available_balance=Decimal("1000000000.0000"),
                daily_limit=Decimal("500000000.0000"),
                status="active",
                opened_at=now,
                created_at=now,
                updated_at=now,
            )
            session.add(acct)
        clearing_accounts[cur] = acc_id

    # 4. Exchange Rates (to USD and cross-pairs)
    for base_cur, usd_rate in DEFAULT_USD_RATES.items():
        for quote_cur, quote_usd_rate in DEFAULT_USD_RATES.items():
            cross_rate = (usd_rate / quote_usd_rate).quantize(Decimal("0.00000001"))
            rate_id = str(
                uuid.uuid5(uuid.NAMESPACE_DNS, f"fx:{base_cur}:{quote_cur}:{now.isoformat()}")
            )
            if session.get(ExchangeRate, rate_id) is None:
                session.add(
                    ExchangeRate(
                        rate_id=rate_id,
                        base_currency=base_cur,
                        quote_currency=quote_cur,
                        rate=cross_rate,
                        effective_at=now,
                        source="central_bank_synthetic_feed",
                        created_at=now,
                        updated_at=now,
                    )
                )

    session.flush()
    return clearing_accounts
