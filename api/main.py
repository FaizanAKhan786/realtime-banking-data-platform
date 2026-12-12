"""FastAPI application entrypoint with rate limiting, CORS, logging, and error handlers."""

from __future__ import annotations

import time
import uuid

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from api.routers import analytics, governance, streaming, system, transactions
from config.logging import configure_logging, get_logger
from config.settings import get_settings
from monitoring.metrics import API_REQUEST_LATENCY_SECONDS

settings = get_settings()
configure_logging(settings.log_level)
logger = get_logger("api.main")

limiter = Limiter(
    key_func=get_remote_address,
    default_limits=[f"{settings.rate_limit_per_minute}/minute"],
)


def create_app() -> FastAPI:
    app = FastAPI(
        title="Real-Time Banking Transaction Processing & CDC Platform API",
        version="1.0.0",
        description=(
            "Enterprise Banking Analytics REST & WebSocket API backed by "
            "PostgreSQL CDC, Spark Structured Streaming, Delta Lake, ClickHouse/DuckDB, and Redis."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
    )

    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origin_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.middleware("http")
    async def request_logging_and_metrics(request: Request, call_next):
        req_id = str(uuid.uuid4())[:8]
        start = time.perf_counter()
        response = await call_next(request)
        elapsed = time.perf_counter() - start
        API_REQUEST_LATENCY_SECONDS.labels(
            method=request.method,
            path=request.url.path,
            status_code=str(response.status_code),
        ).observe(elapsed)
        response.headers["X-Request-ID"] = req_id
        logger.info(
            "http_request",
            request_id=req_id,
            method=request.method,
            path=request.url.path,
            status_code=response.status_code,
            latency_ms=round(elapsed * 1000, 2),
        )
        return response

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(_request: Request, exc: Exception):
        logger.error("unhandled_api_error", error=str(exc))
        return JSONResponse(
            status_code=500,
            content={
                "error": "internal_server_error",
                "message": "An unexpected internal error occurred.",
            },
        )

    app.include_router(system.router)
    app.include_router(transactions.router)
    app.include_router(analytics.router)
    app.include_router(governance.router)
    app.include_router(streaming.router)

    return app


app = create_app()
