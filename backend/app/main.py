"""FastAPI application entrypoint and lifespan management."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import httpx
from fastapi import FastAPI, status
from fastapi.responses import JSONResponse
from redis.asyncio import ConnectionPool, Redis

from app.api.chat_routes import router as chat_router
from app.config import Settings, get_settings
from app.core.rate_limiter import SlidingWindowLogLimiter
from app.core.redis_client import (
    LuaScriptRegistry,
    create_redis_client,
    create_redis_pool,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Initialize shared Redis pool, Lua scripts, rate limiter, and upstream HTTP pool."""
    settings: Settings = getattr(app.state, "settings", None) or get_settings()
    app.state.settings = settings

    pool: ConnectionPool = create_redis_pool(
        settings.redis_url,
        max_connections=settings.redis_max_connections,
        socket_timeout=settings.redis_socket_timeout_s,
        socket_connect_timeout=settings.redis_socket_connect_timeout_s,
    )
    redis_client: Redis = create_redis_client(pool)
    lua_registry = LuaScriptRegistry(redis_client)
    with suppress(Exception):
        await lua_registry.load_all()

    custom_upstream: httpx.AsyncClient | None = getattr(
        app.state, "custom_upstream_client", None
    )
    if custom_upstream is not None:
        upstream_client = custom_upstream
        owns_upstream = False
    else:
        timeout = httpx.Timeout(
            timeout=settings.upstream_total_timeout_s,
            connect=settings.upstream_connect_timeout_s,
            read=settings.upstream_read_timeout_s,
        )
        limits = httpx.Limits(
            max_connections=settings.upstream_max_connections,
            max_keepalive_connections=settings.upstream_max_connections,
        )
        upstream_client = httpx.AsyncClient(timeout=timeout, limits=limits)
        owns_upstream = True

    app.state.redis_pool = pool
    app.state.redis = redis_client
    app.state.lua = lua_registry
    app.state.rate_limiter = SlidingWindowLogLimiter(lua_registry)
    app.state.upstream_client = upstream_client

    try:
        yield
    finally:
        if owns_upstream:
            await upstream_client.aclose()
        await redis_client.aclose()
        await pool.aclose()


def create_app(
    settings: Settings | None = None,
    *,
    upstream_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    """Construct the Taurus Shield FastAPI application."""
    app = FastAPI(
        title="Taurus Shield",
        version="0.1.0",
        description="LLM gateway with provable spend guarantees and policy backtesting.",
        lifespan=lifespan,
    )
    if settings is not None:
        app.state.settings = settings
    if upstream_client is not None:
        app.state.custom_upstream_client = upstream_client

    app.include_router(chat_router)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> JSONResponse:
        redis_client: Redis = app.state.redis
        lua_registry: LuaScriptRegistry = app.state.lua
        try:
            pong = await redis_client.ping()
            if not lua_registry.loaded_scripts:
                await lua_registry.load_all()
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={
                    "status": "ready",
                    "redis": bool(pong),
                    "lua_scripts": sorted(lua_registry.loaded_scripts.keys()),
                },
            )
        except Exception as exc:
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"status": "not_ready", "error": str(exc)},
            )

    return app


app = create_app()
