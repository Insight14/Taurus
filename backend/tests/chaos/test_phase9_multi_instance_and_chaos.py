"""Phase 9 tests: multi-instance shared state and rate-limit algorithm variants."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import pytest
import uvicorn
from mock_llm.server import app as mock_llm_app
from redis.asyncio import Redis

from app.config import Settings
from app.core.rate_limiter import (
    SlidingWindowCounterLimiter,
    SlidingWindowLogLimiter,
    TokenBucketLimiter,
)
from app.core.redis_client import LuaScriptRegistry
from app.main import create_app

ADMIN_HEADERS = {"X-Admin-Key": "taurus-admin-dev-secret"}


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@asynccontextmanager
async def _run_uvicorn(app: object, port: int) -> AsyncIterator[str]:
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")  # type: ignore[arg-type]
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await task


@pytest.mark.asyncio
async def test_two_gateway_instances_share_rate_limit_and_budget_state(
    test_redis_url: str,
    test_database_url: str,
    redis_client: Redis,
) -> None:
    mock_port = _free_port()
    gw1_port = _free_port()
    gw2_port = _free_port()

    async with _run_uvicorn(mock_llm_app, mock_port) as mock_url:
        s1 = Settings(
            env="dev",
            redis_url=test_redis_url,
            database_url=test_database_url,
            openai_base_url=mock_url,
            anthropic_base_url=mock_url,
        )
        s2 = Settings(
            env="dev",
            redis_url=test_redis_url,
            database_url=test_database_url,
            openai_base_url=mock_url,
            anthropic_base_url=mock_url,
        )
        gw1 = create_app(settings=s1)
        gw2 = create_app(settings=s2)
        async with _run_uvicorn(gw1, gw1_port) as url1, _run_uvicorn(
            gw2, gw2_port
        ) as url2, httpx.AsyncClient() as client:
            await client.put(
                f"{url1}/admin/tiers/pro",
                headers=ADMIN_HEADERS,
                json={"rpm_limit": 10},
            )
            key_data = (
                await client.post(
                    f"{url1}/admin/keys",
                    headers=ADMIN_HEADERS,
                    json={
                        "name": "multi-gw",
                        "tier": "pro",
                        "budget_unit": "tokens",
                        "budget_limit": 200,
                    },
                )
            ).json()
            raw_key = key_data["raw_key"]
            key_id = key_data["id"]

            # Send 20 concurrent requests split evenly across gw1 and gw2
            async def hit(idx: int) -> int:
                target = url1 if idx % 2 == 0 else url2
                r = await client.post(
                    f"{target}/v1/chat/completions",
                    headers={
                        "Authorization": f"Bearer {raw_key}",
                        "X-Mock-Tokens": "10",
                    },
                    json={
                        "model": "gpt-4o-mini",
                        "max_tokens": 20,
                        "messages": [{"role": "user", "content": "ha"}],
                    },
                )
                return r.status_code

            statuses = await asyncio.gather(*[hit(i) for i in range(20)])
            # Global RPM=10 AND budget=200 (~28 tokens/req) must hold across BOTH instances
            ok_count = sum(1 for s in statuses if s == 200)
            assert ok_count <= 10
            assert ok_count >= 5

            snap = (
                await client.get(
                    f"{url2}/admin/budgets/{key_id}", headers=ADMIN_HEADERS
                )
            ).json()
            assert snap["reserved"] == 0
            assert snap["spent"] <= 200


@pytest.mark.asyncio
async def test_benchmark_rate_limiter_algorithms(redis_client: Redis) -> None:
    registry = LuaScriptRegistry(redis_client)
    await registry.load_all()

    for limiter_cls in (
        SlidingWindowLogLimiter,
        SlidingWindowCounterLimiter,
        TokenBucketLimiter,
    ):
        limiter = limiter_cls(registry)
        allowed = 0
        for i in range(15):
            res = await limiter.check(
                "bench",
                f"user_{limiter_cls.__name__}",
                limit=5,
                window_ms=5000,
                request_id=f"r{i}",
            )
            if res.allowed:
                allowed += 1
        assert allowed == 5
