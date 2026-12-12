"""Debezium Kafka Connect registration, health monitoring, and restart utility."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx

from config.logging import get_logger

logger = get_logger("connectors.debezium")

DEFAULT_CONNECTOR_FILE = Path(__file__).resolve().parent / "postgres-banking-cdc.json"


def register_debezium_connector(
    connect_url: str = "http://localhost:8083",
    config_path: Path = DEFAULT_CONNECTOR_FILE,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Create or idempotently update the Debezium PostgreSQL CDC connector."""
    payload = json.loads(config_path.read_text(encoding="utf-8"))
    name = payload["name"]
    config = payload["config"]
    url = f"{connect_url.rstrip('/')}/connectors/{name}/config"
    resp = httpx.put(url, json=config, timeout=timeout)
    resp.raise_for_status()
    logger.info("debezium_connector_registered", connector=name, status_code=resp.status_code)
    return resp.json()


def get_connector_status(
    connect_url: str = "http://localhost:8083",
    connector_name: str = "banking-postgres-cdc-connector",
    timeout: float = 5.0,
) -> dict[str, Any]:
    """Retrieve live Kafka Connect connector and task state."""
    url = f"{connect_url.rstrip('/')}/connectors/{connector_name}/status"
    resp = httpx.get(url, timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def restart_connector(
    connect_url: str = "http://localhost:8083",
    connector_name: str = "banking-postgres-cdc-connector",
    timeout: float = 10.0,
) -> None:
    """Restart connector and failed tasks for recovery verification."""
    url = (
        f"{connect_url.rstrip('/')}/connectors/{connector_name}/restart"
        "?includeTasks=true&onlyFailed=false"
    )
    resp = httpx.post(url, timeout=timeout)
    resp.raise_for_status()
    logger.info("debezium_connector_restarted", connector=connector_name)
