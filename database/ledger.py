"""Double-entry banking ledger service with idempotency and Decimal precision."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Literal

from sqlalchemy import select
from sqlalchemy.orm import Session

from config.logging import get_logger
from config.settings import SUPPORTED_CURRENCIES, TRANSACTION_TYPES
from database.models import (
    Account,
    AuditEvent,
    ExchangeRate,
    Transaction,
    TransactionEntry,
    TransactionStatusHistory,
)

logger = get_logger("database.ledger")

MONEY_QUANT = Decimal("0.0001")

# Deterministic baseline FX rates to USD (used as fallback when DB FX table has no quote)
DEFAULT_USD_RATES: dict[str, Decimal] = {
    "USD": Decimal("1.00000000"),
    "QAR": Decimal("0.27472527"),
    "AED": Decimal("0.27229408"),
    "SAR": Decimal("0.26666667"),
    "INR": Decimal("0.01190476"),
    "EUR": Decimal("1.08500000"),
    "GBP": Decimal("1.26800000"),
}


class LedgerInvariantError(ValueError):
    """Raised when a financial or double-entry accounting invariant is violated."""


@dataclass(frozen=True)
class LedgerPostingRequest:
    """Validated input contract for creating an atomic banking transaction."""

    idempotency_key: str
    source_account_id: str
    destination_account_id: str | None
    customer_id: str
    branch_id: str
    transaction_type: str
    channel: str
    currency: str
    amount: Decimal
    fee_amount: Decimal = Decimal("0.0000")
    merchant_id: str | None = None
    card_id: str | None = None
    beneficiary_id: str | None = None
    event_time: datetime | None = None
    target_status: Literal["pending", "authorized", "settled", "failed"] = "settled"
    failure_reason: str | None = None


def quantize_money(value: Decimal | str | int) -> Decimal:
    """Convert non-float value to exact 4-decimal-place Decimal."""
    if isinstance(value, float):
        raise LedgerInvariantError("Floating-point values are prohibited for monetary amounts.")
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return dec.quantize(MONEY_QUANT, rounding=ROUND_HALF_UP)


def validate_balanced_entries(entries: list[tuple[str, Decimal]]) -> None:
    """Verify double-entry accounting balance: total DEBIT equals total CREDIT."""
    if len(entries) < 2:
        raise LedgerInvariantError("Double-entry accounting requires at least two ledger legs.")
    debit_total = Decimal("0.0000")
    credit_total = Decimal("0.0000")
    for direction, amt in entries:
        if amt <= Decimal("0"):
            raise LedgerInvariantError("All ledger entry amounts must be strictly positive.")
        if direction == "DEBIT":
            debit_total += amt
        elif direction == "CREDIT":
            credit_total += amt
        else:
            raise LedgerInvariantError(f"Invalid entry direction: {direction}")
    if debit_total != credit_total:
        raise LedgerInvariantError(
            f"Unbalanced ledger entries: DEBIT={debit_total} != CREDIT={credit_total}"
        )


class LedgerService:
    """Transactional service enforcing idempotency, double-entry balance, and status lineage."""

    def __init__(self, session: Session, treasury_clearing_account_id: str | None = None) -> None:
        self.session = session
        self.treasury_clearing_account_id = treasury_clearing_account_id

    def _resolve_usd_rate(self, currency: str) -> Decimal:
        if currency == "USD":
            return Decimal("1.00000000")
        stmt = (
            select(ExchangeRate.rate)
            .where(
                ExchangeRate.base_currency == currency,
                ExchangeRate.quote_currency == "USD",
            )
            .order_by(ExchangeRate.effective_at.desc())
            .limit(1)
        )
        rate = self.session.execute(stmt).scalar_one_or_none()
        return Decimal(rate) if rate is not None else DEFAULT_USD_RATES[currency]

    def _lock_account(self, account_id: str) -> Account:
        stmt = select(Account).where(Account.account_id == account_id)
        if self.session.bind and self.session.bind.dialect.name == "postgresql":
            stmt = stmt.with_for_update()
        account = self.session.execute(stmt).scalar_one_or_none()
        if account is None:
            raise LedgerInvariantError(f"Account not found: {account_id}")
        return account

    def post_transaction(self, req: LedgerPostingRequest) -> Transaction:
        """Create a transaction idempotently with balanced double-entry legs."""
        if req.currency not in SUPPORTED_CURRENCIES:
            raise LedgerInvariantError(f"Unsupported currency: {req.currency}")
        if req.transaction_type not in TRANSACTION_TYPES:
            raise LedgerInvariantError(f"Unsupported transaction_type: {req.transaction_type}")

        amount = quantize_money(req.amount)
        fee_amount = quantize_money(req.fee_amount)
        if amount <= Decimal("0"):
            raise LedgerInvariantError("Transaction amount must be > 0.")
        if fee_amount < Decimal("0"):
            raise LedgerInvariantError("Fee amount cannot be negative.")

        existing = self.session.execute(
            select(Transaction).where(Transaction.idempotency_key == req.idempotency_key)
        ).scalar_one_or_none()
        if existing is not None:
            return existing

        now = datetime.now(UTC)
        event_time = req.event_time or now
        usd_rate = self._resolve_usd_rate(req.currency)
        usd_equiv = (amount * usd_rate).quantize(MONEY_QUANT, rounding=ROUND_HALF_UP)

        src_account = self._lock_account(req.source_account_id)
        dst_account_id = req.destination_account_id or self.treasury_clearing_account_id
        if not dst_account_id:
            raise LedgerInvariantError(
                "Destination or clearing account is required for balanced double-entry posting."
            )
        dst_account = (
            src_account
            if dst_account_id == src_account.account_id
            else self._lock_account(dst_account_id)
        )

        if src_account.status != "active" and req.target_status == "settled":
            raise LedgerInvariantError(
                f"Source account {src_account.account_id} is {src_account.status}."
            )

        tx_id = str(uuid.uuid4())
        ref_num = f"TXN-{now.strftime('%Y%m%d')}-{tx_id[:8].upper()}"

        if req.target_status == "settled":
            if req.transaction_type in ("deposit", "refund"):
                # Source receives funds; clearing/merchant account is debited
                if dst_account.current_balance < amount:
                    raise LedgerInvariantError(
                        "Insufficient clearing balance for credit operation."
                    )
                dst_account.current_balance = quantize_money(dst_account.current_balance - amount)
                dst_account.available_balance = quantize_money(
                    dst_account.available_balance - amount
                )
                src_account.current_balance = quantize_money(src_account.current_balance + amount)
                src_account.available_balance = quantize_money(
                    src_account.available_balance + amount
                )
                legs = [
                    (dst_account, "DEBIT", amount),
                    (src_account, "CREDIT", amount),
                ]
            else:
                total_debit = quantize_money(amount + fee_amount)
                if src_account.available_balance < total_debit:
                    raise LedgerInvariantError(
                        f"Insufficient funds on {src_account.account_id}: "
                        f"available={src_account.available_balance}, required={total_debit}"
                    )
                src_account.current_balance = quantize_money(
                    src_account.current_balance - total_debit
                )
                src_account.available_balance = quantize_money(
                    src_account.available_balance - total_debit
                )
                dst_account.current_balance = quantize_money(
                    dst_account.current_balance + total_debit
                )
                dst_account.available_balance = quantize_money(
                    dst_account.available_balance + total_debit
                )
                legs = [
                    (src_account, "DEBIT", total_debit),
                    (dst_account, "CREDIT", total_debit),
                ]
        else:
            # Non-settled (authorized/pending/failed) still records memo balanced legs for auditability
            legs = [
                (src_account, "DEBIT", amount),
                (dst_account, "CREDIT", amount),
            ]

        validate_balanced_entries([(direction, leg_amt) for _, direction, leg_amt in legs])

        tx = Transaction(
            transaction_id=tx_id,
            idempotency_key=req.idempotency_key,
            reference_number=ref_num,
            source_account_id=req.source_account_id,
            destination_account_id=dst_account.account_id,
            customer_id=req.customer_id,
            branch_id=req.branch_id,
            merchant_id=req.merchant_id,
            card_id=req.card_id,
            beneficiary_id=req.beneficiary_id,
            transaction_type=req.transaction_type,
            channel=req.channel,
            currency=req.currency,
            amount=amount,
            fee_amount=fee_amount,
            usd_equivalent_amount=usd_equiv,
            status=req.target_status,
            failure_reason=req.failure_reason,
            event_time=event_time,
            settled_at=now if req.target_status == "settled" else None,
            created_at=now,
            updated_at=now,
        )
        self.session.add(tx)
        self.session.flush()

        for seq, (acct, direction, leg_amt) in enumerate(legs, start=1):
            self.session.add(
                TransactionEntry(
                    entry_id=str(uuid.uuid4()),
                    transaction_id=tx_id,
                    account_id=acct.account_id,
                    entry_direction=direction,
                    amount=leg_amt,
                    currency=req.currency,
                    balance_after=acct.current_balance,
                    entry_sequence=seq,
                    created_at=now,
                    updated_at=now,
                )
            )

        self.session.add(
            TransactionStatusHistory(
                history_id=str(uuid.uuid4()),
                transaction_id=tx_id,
                previous_status=None,
                new_status=req.target_status,
                reason=req.failure_reason or "initial_posting",
                changed_by="ledger_service",
                changed_at=now,
                created_at=now,
                updated_at=now,
            )
        )

        self.session.add(
            AuditEvent(
                audit_id=str(uuid.uuid4()),
                entity_type="transaction",
                entity_id=tx_id,
                action=f"transaction_{req.target_status}",
                actor="ledger_service",
                payload_json=json.dumps(
                    {
                        "idempotency_key": req.idempotency_key,
                        "transaction_type": req.transaction_type,
                        "currency": req.currency,
                        "amount": str(amount),
                    }
                ),
                occurred_at=now,
                created_at=now,
                updated_at=now,
            )
        )
        self.session.flush()
        return tx
