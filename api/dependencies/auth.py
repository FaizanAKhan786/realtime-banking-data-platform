"""Dependency injection and API key authentication helpers."""

from __future__ import annotations

from functools import lru_cache

from fastapi import Depends, Header, HTTPException, status

from config.settings import Settings, get_settings
from storage.local_analytics import LocalAnalyticalStore
from storage.redis.cache import AnalyticsCache


@lru_cache(maxsize=1)
def get_cache() -> AnalyticsCache:
    return AnalyticsCache(settings=get_settings())


@lru_cache(maxsize=1)
def get_analytical_store() -> LocalAnalyticalStore:
    return LocalAnalyticalStore(settings=get_settings())


def require_api_key(
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    settings: Settings = Depends(get_settings),
) -> str:
    """Enforce API key authentication on protected operational/admin endpoints."""
    if not x_api_key or x_api_key != settings.api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"error": "unauthorized", "message": "Valid X-API-Key header required."},
        )
    return x_api_key
