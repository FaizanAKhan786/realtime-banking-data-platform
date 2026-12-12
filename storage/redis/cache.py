"""Redis cache-aside service with TTL, invalidation, metrics, and local fallback."""

from __future__ import annotations

import json
import threading
import time
from typing import Any

import redis

from config.settings import Settings, get_settings


class AnalyticsCache:
    """Cache-aside adapter for non-authoritative analytics acceleration.

    Never stores the authoritative financial ledger; provides configurable TTL,
    prefix invalidation, and hit/miss instrumentation.
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self.cfg = settings or get_settings()
        self.default_ttl = self.cfg.redis_ttl_seconds
        self._hits = 0
        self._misses = 0
        self._lock = threading.Lock()
        self._memory_store: dict[str, tuple[float, str]] = {}
        self._redis: redis.Redis | None = None
        self._redis_available: bool | None = None

    def _get_redis(self) -> redis.Redis | None:
        if self.cfg.execution_mode == "lightweight" and self._redis_available is False:
            return None
        if self._redis is None:
            try:
                client = redis.Redis(
                    host=self.cfg.redis_host,
                    port=self.cfg.redis_port,
                    db=self.cfg.redis_db,
                    socket_connect_timeout=0.5,
                    socket_timeout=0.5,
                    decode_responses=True,
                )
                client.ping()
                self._redis = client
                self._redis_available = True
            except Exception:
                self._redis_available = False
                return None
        return self._redis

    @property
    def backend_name(self) -> str:
        return "redis" if self._get_redis() is not None else "in_memory_fallback"

    def get_json(self, key: str) -> Any | None:
        client = self._get_redis()
        if client is not None:
            try:
                raw = client.get(key)
                if raw is not None:
                    with self._lock:
                        self._hits += 1
                    return json.loads(raw)
                with self._lock:
                    self._misses += 1
                return None
            except Exception:
                pass

        with self._lock:
            entry = self._memory_store.get(key)
            if entry is not None:
                expires_at, raw = entry
                if time.monotonic() < expires_at:
                    self._hits += 1
                    return json.loads(raw)
                del self._memory_store[key]
            self._misses += 1
            return None

    def set_json(self, key: str, value: Any, ttl: int | None = None) -> None:
        effective_ttl = ttl if ttl is not None else self.default_ttl
        payload = json.dumps(value, default=str)
        client = self._get_redis()
        if client is not None:
            try:
                client.setex(key, effective_ttl, payload)
                return
            except Exception:
                pass
        with self._lock:
            self._memory_store[key] = (time.monotonic() + effective_ttl, payload)

    def invalidate_prefix(self, prefix: str) -> int:
        removed = 0
        client = self._get_redis()
        if client is not None:
            try:
                keys = list(client.scan_iter(match=f"{prefix}*"))
                if keys:
                    removed += int(client.delete(*keys))
            except Exception:
                pass
        with self._lock:
            mem_keys = [k for k in self._memory_store if k.startswith(prefix)]
            for k in mem_keys:
                del self._memory_store[k]
                removed += 1
        return removed

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self._hits + self._misses
            hit_rate = round((self._hits / total) * 100, 2) if total > 0 else 0.0
            return {
                "backend": self.backend_name,
                "hits": self._hits,
                "misses": self._misses,
                "hit_rate_pct": hit_rate,
                "ttl_seconds": self.default_ttl,
            }
