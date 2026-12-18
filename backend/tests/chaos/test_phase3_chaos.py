"""Phase 3 chaos tests: kill mid-stream, TTL expiry, missing/wrong usage, Redis SCRIPT FLUSH."""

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
from app.core.budget import BudgetManager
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
async def test_chaos_missing_and_wrong_usage_conservative_settlement(
    gateway_client: httpx.AsyncClient,
) -> None:
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={
            "name": "chaos-usage",
            "tier": "pro",
            "budget_unit": "tokens",
            "budget_limit": 5000,
        },
    )
    created = key_resp.json()
    raw_key = created["raw_key"]
    key_id = created["id"]

    # 1. Missing usage on stream of 12 tokens -> settles conservatively (>= 12 output + input_est)
    async with gateway_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {raw_key}",
            "X-Mock-Tokens": "12",
            "X-Mock-Usage-Mode": "missing",
        },
        json={
            "model": "gpt-4o-mini",
            "max_tokens": 100,
            "stream": True,
            "messages": [{"role": "user", "content": "missing usage"}],
        },
    ) as resp:
        assert resp.status_code == 200
        async for _ in resp.aiter_lines():
            pass

    snap1 = (
        await gateway_client.get(f"/admin/budgets/{key_id}", headers=ADMIN_HEADERS)
    ).json()
    assert snap1["reserved"] == 0
    assert snap1["spent"] >= 12

    # 2. Wrong/underreported usage on stream of 16 tokens -> settles >= emitted (16)
    prev_spent = snap1["spent"]
    async with gateway_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {raw_key}",
            "X-Mock-Tokens": "16",
            "X-Mock-Usage-Mode": "wrong",
        },
        json={
            "model": "gpt-4o-mini",
            "max_tokens": 100,
            "stream": True,
            "messages": [{"role": "user", "content": "wrong usage"}],
        },
    ) as resp:
        assert resp.status_code == 200
        async for _ in resp.aiter_lines():
            pass

    snap2 = (
        await gateway_client.get(f"/admin/budgets/{key_id}", headers=ADMIN_HEADERS)
    ).json()
    assert snap2["reserved"] == 0
    assert snap2["spent"] - prev_spent >= 16


@pytest.mark.asyncio
async def test_chaos_upstream_disconnect_mid_stream_reconciles_cleanly(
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
            key_resp = await client.post(
                f"{gw_url}/admin/keys",
                headers=ADMIN_HEADERS,
                json={
                    "name": "chaos-disc",
                    "tier": "pro",
                    "budget_unit": "tokens",
                    "budget_limit": 5000,
                },
            )
            created = key_resp.json()
            raw_key = created["raw_key"]
            key_id = created["id"]

            # Mock disconnects after 4 tokens over real TCP
            try:
                async with client.stream(
                    "POST",
                    f"{gw_url}/v1/chat/completions",
                    headers={
                        "Authorization": f"Bearer {raw_key}",
                        "X-Mock-Tokens": "20",
                        "X-Mock-Disconnect-After": "4",
                    },
                    json={
                        "model": "gpt-4o-mini",
                        "max_tokens": 100,
                        "stream": True,
                        "messages": [{"role": "user", "content": "drop"}],
                    },
                ) as resp:
                    async for _ in resp.aiter_lines():
                        pass
            except Exception:
                pass

            snap = (
                await client.get(
                    f"{gw_url}/admin/budgets/{key_id}", headers=ADMIN_HEADERS
                )
            ).json()
            assert snap["reserved"] == 0
            assert snap["spent"] >= 4


@pytest.mark.asyncio
async def test_chaos_killed_gateway_reservation_expires_i2(
    redis_client: Redis,
) -> None:
    registry = LuaScriptRegistry(redis_client)
    await registry.load_all()
    bm = BudgetManager(redis_client, registry)

    await bm.set_limit("killed_gw_key", "2026-12-17", 1000)
    res = await bm.reserve(
        subject="killed_gw_key",
        period_id="2026-12-17",
        req_id="orphan_req_1",
        amount=600,
        ttl_ms=150,
    )
    assert res.allowed

    # Gateway "crashes" without reconciling; wait past TTL, then next reserve reaps it.
    await asyncio.sleep(0.20)
    res2 = await bm.reserve(
        subject="killed_gw_key",
        period_id="2026-12-17",
        req_id="healthy_req_2",
        amount=800,
        ttl_ms=1000,
    )
    assert res2.allowed
    await bm.reconcile(
        subject="killed_gw_key",
        period_id="2026-12-17",
        req_id="healthy_req_2",
        actual_amount=100,
    )
    snap = await bm.get_snapshot("killed_gw_key", "2026-12-17")
    assert snap.reserved == 0
    assert snap.spent == 100


@pytest.mark.asyncio
async def test_chaos_redis_script_flush_recovers_mid_flight(
    gateway_client: httpx.AsyncClient,
    redis_client: Redis,
) -> None:
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={
            "name": "chaos-flush",
            "tier": "pro",
            "budget_unit": "usd_micro",
            "budget_limit": 500_000,
        },
    )
    created = key_resp.json()
    raw_key = created["raw_key"]
    key_id = created["id"]

    # Flush all cached Lua SHAs in Redis to simulate Redis restart
    await redis_client.script_flush()

    resp = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "10"},
        json={
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "recover"}],
        },
    )
    assert resp.status_code == 200
    snap = (
        await gateway_client.get(f"/admin/budgets/{key_id}", headers=ADMIN_HEADERS)
    ).json()
    assert snap["reserved"] == 0
    assert snap["spent"] > 0
