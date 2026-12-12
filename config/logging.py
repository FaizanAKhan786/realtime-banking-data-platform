"""Structured JSON logging and synthetic PII masking helpers."""

from __future__ import annotations

import logging
import sys

import structlog


def mask_account_number(account_number: str | None) -> str:
    """Mask an account or card identifier into compact ****XXXX form."""
    if not account_number:
        return "****"
    cleaned = account_number.strip()
    if len(cleaned) <= 4:
        return "*" * len(cleaned)
    return f"****{cleaned[-4:]}"


def mask_email(email: str | None) -> str:
    """Mask email local part for logs and API analytics responses."""
    if not email or "@" not in email:
        return "***"
    local, domain = email.split("@", 1)
    prefix = local[:2] if len(local) >= 2 else local[:1]
    return f"{prefix}***@{domain}"


def configure_logging(log_level: str = "INFO") -> None:
    """Configure structlog and stdlib logging with UTC ISO-8601 JSON output."""
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=numeric_level,
        force=True,
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(numeric_level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str) -> structlog.BoundLogger:
    """Return a bound structlog logger."""
    return structlog.get_logger(component=name)
