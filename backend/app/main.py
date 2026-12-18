"""FastAPI application entrypoint and lifespan management."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, status
from fastapi.responses import JSONResponse
from redis.asyncio import ConnectionPool, Redis

from app.config import Settings, get_settings
from app.core.redis_client import (
    LuaScriptRegistry,
    create_redis_client,
    create_redis_pool,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Initialize shared Redis pool and preload Lua scripts on boot."""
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
        # Allow boot in degraded mode so failure-policy paths can still run in later phases.
        await lua_registry.load_all()

    app.state.redis_pool = pool
    app.state.redis = redis_client
    app.state.lua = lua_registry

    try:
        yield
    finally:
        await redis_client.aclose()
        await pool.aclose()


def create_app(settings: Settings | None = None) -> FastAPI:
    """Construct the Taurus Shield FastAPI application."""
    app = FastAPI(
        title="Taurus Shield",
        version="0.1.0",
        description="LLM gateway with provable spend guarantees and policy backtesting.",
        lifespan=lifespan,
    )
    if settings is not None:
        app.state.settings = settings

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
