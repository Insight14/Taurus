"""FastAPI application entrypoint and lifespan management."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import httpx
from fastapi import FastAPI, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from redis.asyncio import ConnectionPool, Redis

from app.api.admin_routes import admin_router, dev_auth_router
from app.api.chat_routes import router as chat_router
from app.api.replay_routes import replay_router
from app.api.ws_routes import TelemetryBroadcaster, ws_router
from app.config import Settings, get_settings
from app.core.agent_guard import AgentRunGuard
from app.core.auth import AuthResolver
from app.core.budget import BudgetManager
from app.core.db import create_db_engine, create_session_factory, init_db
from app.core.fair_queue import FairQueueCoordinator
from app.core.provider_gate import ProviderGate
from app.core.rate_limiter import SlidingWindowLogLimiter
from app.core.redis_client import (
    LuaScriptRegistry,
    create_redis_client,
    create_redis_pool,
)
from app.core.semantic_cache import SemanticCacheManager
from app.core.telemetry import TelemetryPublisher, init_tracer
from app.core.tokens import PricingTable
from app.replay.trace import TraceRecorder


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Initialize Redis pool, Lua scripts, Postgres engine, telemetry, and HTTP pool."""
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

    engine = create_db_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    with suppress(Exception):
        await init_db(engine, session_factory)

    auth_resolver = AuthResolver(
        redis=redis_client,
        session_factory=session_factory,
        settings=settings,
    )
    with suppress(Exception):
        await auth_resolver.sync_cache_from_db()

    trace_recorder = TraceRecorder(
        settings.trace_output_path,
        enabled=(settings.trace_recording.lower() == "on"),
    )
    trace_recorder.start()

    telemetry = TelemetryPublisher(
        redis=redis_client,
        session_factory=session_factory,
        trace_recorder=trace_recorder,
    )
    telemetry.start()

    broadcaster = TelemetryBroadcaster(redis_url=settings.redis_url)
    broadcaster.start()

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

    budget_manager = BudgetManager(redis_client, lua_registry)
    provider_gate = ProviderGate(redis_client, lua_registry)
    fair_queue = FairQueueCoordinator(provider_gate)
    agent_guard = AgentRunGuard(redis_client, lua_registry)
    pricing_table = PricingTable.from_yaml(settings.pricing_path)
    semantic_cache = SemanticCacheManager(
        session_factory=session_factory,
        budget_manager=budget_manager,
        pricing_table=pricing_table,
        settings=settings,
    )

    app.state.redis_pool = pool
    app.state.redis = redis_client
    app.state.lua = lua_registry
    app.state.db_engine = engine
    app.state.session_factory = session_factory
    app.state.auth_resolver = auth_resolver
    app.state.rate_limiter = SlidingWindowLogLimiter(lua_registry)
    app.state.budget_manager = budget_manager
    app.state.provider_gate = provider_gate
    app.state.fair_queue = fair_queue
    app.state.agent_guard = agent_guard
    app.state.semantic_cache = semantic_cache
    app.state.pricing_table = pricing_table
    app.state.telemetry = telemetry
    app.state.trace_recorder = trace_recorder
    app.state.broadcaster = broadcaster
    app.state.tracer = init_tracer()
    app.state.upstream_client = upstream_client

    try:
        yield
    finally:
        await semantic_cache.stop()
        await fair_queue.stop()
        await broadcaster.stop()
        await telemetry.stop()
        await trace_recorder.stop()
        if owns_upstream:
            await upstream_client.aclose()
        await redis_client.aclose()
        await pool.aclose()
        await engine.dispose()


def create_app(
    settings: Settings | None = None,
    *,
    upstream_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    """Construct the Taurus Shield FastAPI application."""
    resolved_settings = settings or get_settings()
    app = FastAPI(
        title="Taurus Shield",
        version="0.1.0",
        description="LLM gateway with provable spend guarantees and policy backtesting.",
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings
    if upstream_client is not None:
        app.state.custom_upstream_client = upstream_client

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(chat_router)
    app.include_router(admin_router)
    app.include_router(replay_router)
    app.include_router(ws_router)
    if resolved_settings.env == "dev":
        app.include_router(dev_auth_router)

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
