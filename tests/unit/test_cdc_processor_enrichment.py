"""Unit tests for Spark stream-static enrichment, Redis stats, and ClickHouse client."""

from __future__ import annotations

import pytest

from config.logging import mask_account_number, mask_email
from config.settings import Settings
from storage.clickhouse.client import ClickHouseClient
from storage.redis.cache import AnalyticsCache


@pytest.mark.unit
def test_masking_and_cache_invalidation() -> None:
    assert mask_account_number("QA12SYNB0000001234") == "****1234"
    assert mask_account_number("1234") == "****"
    assert mask_account_number(None) == "****"
    assert mask_email("amina@synthetic-bank.local") == "am***@synthetic-bank.local"
    assert mask_email("invalid") == "***"

    cache = AnalyticsCache(settings=Settings(execution_mode="lightweight", redis_ttl_seconds=60))
    cache.set_json("analytics:a", {"v": 1})
    cache.set_json("analytics:b", {"v": 2})
    assert cache.get_json("analytics:a") == {"v": 1}
    assert cache.get_json("analytics:missing") is None
    removed = cache.invalidate_prefix("analytics:")
    assert removed == 2
    stats = cache.stats()
    assert stats["hits"] >= 1
    assert stats["misses"] >= 1


@pytest.mark.unit
def test_clickhouse_client_offline_ping_returns_false() -> None:
    ch = ClickHouseClient(settings=Settings(clickhouse_host="127.0.0.1", clickhouse_port=59998))
    assert ch.ping() is False
