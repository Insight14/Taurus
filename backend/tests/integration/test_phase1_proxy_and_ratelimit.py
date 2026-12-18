"""Phase 1 acceptance tests: streaming proxy, concurrency rate limit, clock skew, disconnect."""

from __future__ import annotations

import asyncio
import json
import socket
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import pytest
import uvicorn
from mock_llm.server import app as mock_llm_app
from redis.asyncio import Redis

from app.config import Settings
from app.core.rate_limiter import SlidingWindowLogLimiter
from app.core.redis_client import LuaScriptRegistry
from app.main import create_app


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
async def test_chat_completions_non_streaming_and_headers(
    gateway_client: httpx.AsyncClient,
) -> None:
    resp = await gateway_client.post(
        "/v1/chat/completions",
        headers={"X-Mock-Tokens": "5"},
        json={
            "model": "gpt-4o-mini",
            "stream": False,
            "messages": [{"role": "user", "content": "Hello"}],
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["choices"][0]["message"]["content"].startswith("token")
    assert resp.headers["X-RateLimit-Limit"] == "10"
    assert resp.headers["X-RateLimit-Remaining"] == "9"
    assert int(resp.headers["X-RateLimit-Reset"]) > 0
    assert resp.headers["X-Taurus-Budget-Remaining"] == "unlimited"
    assert resp.headers["X-Taurus-Request-Id"].startswith("req_")
    assert resp.headers["X-Taurus-Cache"] == "MISS"
    assert float(resp.headers["X-Gateway-Latency-Ms"]) >= 0.0


@pytest.mark.asyncio
async def test_chat_completions_streaming_sse_passthrough(
    gateway_client: httpx.AsyncClient,
) -> None:
    async with gateway_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"X-Mock-Tokens": "5", "X-Taurus-Cache": "bypass"},
        json={
            "model": "gpt-4o-mini",
            "stream": True,
            "messages": [{"role": "user", "content": "Stream test"}],
        },
    ) as resp:
        assert resp.status_code == 200
        assert resp.headers["X-Taurus-Cache"] == "BYPASS"
        lines = [line async for line in resp.aiter_lines() if line.startswith("data: ")]

    assert lines[-1] == "data: [DONE]"
    chunks = [json.loads(line[6:]) for line in lines[:-1]]
    content_chunks = [
        c
        for c in chunks
        if c.get("choices") and c["choices"][0]["delta"].get("content")
    ]
    assert len(content_chunks) == 5
    usage_chunks = [c for c in chunks if "usage" in c]
    assert len(usage_chunks) == 1
    assert usage_chunks[0]["usage"]["completion_tokens"] == 5


@pytest.mark.asyncio
async def test_rate_limiter_1000_concurrent_allows_exact_limit(
    redis_client: Redis,
) -> None:
    registry = LuaScriptRegistry(redis_client)
    await registry.load_all()
    limiter = SlidingWindowLogLimiter(registry)

    results = await asyncio.gather(
        *[
            limiter.check(
                tier="pro",
                identifier="concurrent_tenant",
                limit=100,
                window_ms=60_000,
            )
            for _ in range(1000)
        ]
    )
    allowed = [r for r in results if r.allowed]
    denied = [r for r in results if not r.allowed]
    assert len(allowed) == 100
    assert len(denied) == 900
    assert all(r.retry_after_s >= 1 for r in denied)


@pytest.mark.asyncio
async def test_rate_limit_window_boundary_and_retry_after(
    redis_client: Redis,
) -> None:
    registry = LuaScriptRegistry(redis_client)
    await registry.load_all()
    limiter = SlidingWindowLogLimiter(registry)

    window_ms = 300
    for _ in range(3):
        res = await limiter.check("free", "boundary_ip", limit=3, window_ms=window_ms)
        assert res.allowed

    blocked = await limiter.check("free", "boundary_ip", limit=3, window_ms=window_ms)
    assert not blocked.allowed
    assert blocked.remaining == 0
    assert blocked.retry_after_s >= 1

    await asyncio.sleep(0.35)
    after_window = await limiter.check(
        "free", "boundary_ip", limit=3, window_ms=window_ms
    )
    assert after_window.allowed
    assert after_window.remaining == 2


@pytest.mark.asyncio
async def test_rate_limiter_clock_skew_independence(
    redis_client: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = LuaScriptRegistry(redis_client)
    await registry.load_all()
    limiter = SlidingWindowLogLimiter(registry)

    real_time = time.time
    # Skew local Python clock forward +60s, then backward -60s; Redis TIME must control window.
    monkeypatch.setattr(time, "time", lambda: real_time() + 60.0)
    r1 = await limiter.check("anonymous", "skew_ip", limit=2, window_ms=10_000)
    assert r1.allowed

    monkeypatch.setattr(time, "time", lambda: real_time() - 60.0)
    r2 = await limiter.check("anonymous", "skew_ip", limit=2, window_ms=10_000)
    assert r2.allowed

    r3 = await limiter.check("anonymous", "skew_ip", limit=2, window_ms=10_000)
    assert not r3.allowed


@pytest.mark.asyncio
async def test_http_rate_limit_429_response(gateway_client: httpx.AsyncClient) -> None:
    # Default anonymous limit is 10/60s. Send 12 requests from same IP.
    statuses: list[int] = []
    last_429: httpx.Response | None = None
    for _ in range(12):
        r = await gateway_client.post(
            "/v1/chat/completions",
            json={
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
        statuses.append(r.status_code)
        if r.status_code == 429:
            last_429 = r

    assert statuses[:10] == [200] * 10
    assert statuses[10:] == [429, 429]
    assert last_429 is not None
    assert last_429.json()["error"]["code"] == "rate_limit_exceeded"
    assert int(last_429.headers["Retry-After"]) >= 1
    assert last_429.headers["X-RateLimit-Remaining"] == "0"


@pytest.mark.asyncio
async def test_client_disconnect_cancels_upstream_stream(
    test_redis_url: str,
    test_database_url: str,
    redis_client: Redis,
) -> None:
    mock_port = _free_port()
    gw_port = _free_port()

    async with _run_uvicorn(mock_llm_app, mock_port) as mock_url:
        settings = Settings(
            env="dev",
            redis_url=test_redis_url,
            database_url=test_database_url,
            openai_base_url=mock_url,
            anthropic_base_url=mock_url,
        )
        gw_app = create_app(settings=settings)
        async with _run_uvicorn(
            gw_app, gw_port
        ) as gw_url, httpx.AsyncClient() as client:
            await client.post(f"{mock_url}/admin/stats/reset")

            async with client.stream(
                "POST",
                f"{gw_url}/v1/chat/completions",
                headers={"X-Mock-Tokens": "60", "X-Mock-Delay-Ms": "30"},
                json={
                    "model": "gpt-4o-mini",
                    "stream": True,
                    "messages": [{"role": "user", "content": "disconnect me"}],
                },
            ) as resp:
                assert resp.status_code == 200
                received = 0
                async for line in resp.aiter_lines():
                    if line.startswith("data: "):
                        received += 1
                        if received >= 2:
                            break
            # Exiting the stream context closes the client TCP connection early.
            await asyncio.sleep(0.25)
            stats = (await client.get(f"{mock_url}/admin/stats")).json()
            assert stats["active_streams"] == 0
            assert stats["cancelled_streams"] >= 1
