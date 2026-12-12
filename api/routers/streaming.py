"""WebSocket and Server-Sent Events (SSE) live banking stream endpoints."""

from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Depends, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse

from api.dependencies.auth import get_cache
from api.services.analytics_service import BankingAnalyticsService
from config.settings import Settings, get_settings
from storage.redis.cache import AnalyticsCache

router = APIRouter(tags=["streaming"])


@router.websocket("/ws/live-transactions")
async def live_transactions_ws(websocket: WebSocket) -> None:
    await websocket.accept()
    svc = BankingAnalyticsService(settings=get_settings(), cache=get_cache())
    try:
        while True:
            latest = svc.list_transactions(page=1, page_size=5)
            overview = svc.get_overview()
            await websocket.send_json(
                {
                    "type": "live_snapshot",
                    "total_transactions": overview["total_transactions"],
                    "transactions_per_second": overview["transactions_per_second"],
                    "recent_transactions": latest["items"],
                }
            )
            await asyncio.sleep(3)
    except WebSocketDisconnect:
        return


@router.get("/api/v1/stream/events")
async def sse_live_events(
    settings: Settings = Depends(get_settings),
    cache: AnalyticsCache = Depends(get_cache),
) -> StreamingResponse:
    svc = BankingAnalyticsService(settings=settings, cache=cache)

    async def event_generator():
        for _ in range(3):
            overview = svc.get_overview()
            payload = json.dumps(
                {
                    "total_transactions": overview["total_transactions"],
                    "transactions_per_second": overview["transactions_per_second"],
                    "success_rate_pct": overview["success_rate_pct"],
                }
            )
            yield f"data: {payload}\n\n"
            await asyncio.sleep(1)

    return StreamingResponse(event_generator(), media_type="text/event-stream")
