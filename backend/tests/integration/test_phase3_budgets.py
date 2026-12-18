"""Phase 3 integration tests: hard spend guarantees, incremental mode, cutoff, and I3/I5."""

from __future__ import annotations

import asyncio
import json
import socket
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
import uvicorn
from mock_llm.server import app as mock_llm_app
from redis.asyncio import Redis
from redis.exceptions import RedisError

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
async def test_worst_case_reserve_stream_reconcile_refunds_difference(
    gateway_client: httpx.AsyncClient,
) -> None:
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={
            "name": "wc-key",
            "tier": "pro",
            "budget_unit": "tokens",
            "budget_limit": 2000,
        },
    )
    created = key_resp.json()
    raw_key = created["raw_key"]
    key_id = created["id"]

    # Request with max_tokens=500, but mock emits only 10 tokens
    resp = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "10"},
        json={
            "model": "gpt-4o-mini",
            "max_tokens": 500,
            "stream": False,
            "messages": [{"role": "user", "content": "Short answer please"}],
        },
    )
    assert resp.status_code == 200

    snap = (
        await gateway_client.get(f"/admin/budgets/{key_id}", headers=ADMIN_HEADERS)
    ).json()
    assert snap["reserved"] == 0
    assert snap["spent"] < 100  # much less than worst-case 500+ reserved
    assert snap["remaining"] == 2000 - snap["spent"]


@pytest.mark.asyncio
async def test_incremental_mode_extends_and_cuts_off_mid_stream(
    gateway_client: httpx.AsyncClient,
) -> None:
    # Configure free tier to incremental mode with high RPM
    await gateway_client.put(
        "/admin/tiers/free",
        headers=ADMIN_HEADERS,
        json={"reservation_mode": "incremental", "rpm_limit": 100},
    )
    # Tight token budget: enough for initial chunk + input, but not 1200 tokens
    # Note: default INCREMENTAL_CHUNK_TOKENS=256. Set budget to 100 tokens, max_tokens=600,
    # Wait: initial reserve is input_est + min(max_out, 256).
    # Let's lower settings.incremental_chunk_tokens on app.state to 8 for a crisp multi-chunk test!
    app = gateway_client._transport.app  # type: ignore[attr-defined]
    app.state.settings = app.state.settings.model_copy(
        update={"incremental_chunk_tokens": 8}
    )

    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={
            "name": "inc-key",
            "tier": "free",
            "budget_unit": "tokens",
            "budget_limit": 35,
        },
    )
    created = key_resp.json()
    raw_key = created["raw_key"]
    key_id = created["id"]

    # Input is ~15 tokens + 8 chunk = ~23 reserved initially (< 35).
    # Stream requests 40 tokens -> will extend at 8, 16, then hit budget limit!
    events: list[dict[str, Any]] = []
    saw_done = False
    async with gateway_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "40"},
        json={
            "model": "gpt-4o-mini",
            "max_tokens": 40,
            "stream": True,
            "messages": [{"role": "user", "content": "hi"}],
        },
    ) as resp:
        assert resp.status_code == 200
        async for line in resp.aiter_lines():
            if not line.startswith("data: "):
                continue
            payload = line[6:].strip()
            if payload == "[DONE]":
                saw_done = True
                break
            events.append(json.loads(payload))

    assert saw_done
    err_events = [e for e in events if "error" in e]
    assert len(err_events) == 1
    assert err_events[0]["error"]["code"] == "stream_terminated_budget"

    snap = (
        await gateway_client.get(f"/admin/budgets/{key_id}", headers=ADMIN_HEADERS)
    ).json()
    assert snap["reserved"] == 0
    assert snap["spent"] <= 35 + 16  # bounded overshoot


@pytest.mark.asyncio
async def test_admin_zero_budget_mid_stream_terminates_stream(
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
                    "name": "cutoff-admin",
                    "tier": "pro",
                    "budget_unit": "tokens",
                    "budget_limit": 5000,
                },
            )
            created = key_resp.json()
            raw_key = created["raw_key"]
            key_id = created["id"]

            events: list[dict[str, Any]] = []
            async with client.stream(
                "POST",
                f"{gw_url}/v1/chat/completions",
                headers={
                    "Authorization": f"Bearer {raw_key}",
                    "X-Mock-Tokens": "40",
                    "X-Mock-Delay-Ms": "20",
                },
                json={
                    "model": "gpt-4o-mini",
                    "max_tokens": 40,
                    "stream": True,
                    "messages": [{"role": "user", "content": "long stream"}],
                },
            ) as resp:
                assert resp.status_code == 200
                zeroed = False
                async for line in resp.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    raw_data = line[6:].strip()
                    if raw_data == "[DONE]":
                        break
                    events.append(json.loads(raw_data))
                    if not zeroed and len(events) >= 3:
                        zeroed = True
                        await client.put(
                            f"{gw_url}/admin/budgets/{key_id}",
                            headers=ADMIN_HEADERS,
                            json={
                                "budget_unit": "tokens",
                                "budget_limit": 0,
                                "budget_period": "daily",
                            },
                        )

            err_events = [e for e in events if "error" in e]
            assert len(err_events) == 1
            assert err_events[0]["error"]["code"] == "stream_terminated_budget"
            snap = (
                await client.get(
                    f"{gw_url}/admin/budgets/{key_id}", headers=ADMIN_HEADERS
                )
            ).json()
            assert snap["reserved"] == 0


@pytest.mark.asyncio
async def test_concurrent_streams_bounded_overshoot_i3(
    gateway_client: httpx.AsyncClient,
) -> None:
    # 20 concurrent streams against a budget of 1200 usd_micro (~2000 tokens worth)
    await gateway_client.put(
        "/admin/tiers/pro",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 500},
    )
    budget_limit = 300  # tokens
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={
            "name": "conc-i3",
            "tier": "pro",
            "budget_unit": "tokens",
            "budget_limit": budget_limit,
        },
    )
    created = key_resp.json()
    raw_key = created["raw_key"]
    key_id = created["id"]

    async def send_one() -> int:
        async with gateway_client.stream(
            "POST",
            "/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {raw_key}",
                "X-Mock-Tokens": "20",
                "X-Mock-Delay-Ms": "2",
            },
            json={
                "model": "gpt-4o-mini",
                "max_tokens": 25,
                "stream": True,
                "messages": [{"role": "user", "content": "hi"}],
            },
        ) as resp:
            if resp.status_code == 200:
                async for _ in resp.aiter_lines():
                    pass
            return resp.status_code

    statuses = await asyncio.gather(*[send_one() for _ in range(20)])
    assert 200 in statuses
    assert 402 in statuses

    snap = (
        await gateway_client.get(f"/admin/budgets/{key_id}", headers=ADMIN_HEADERS)
    ).json()
    assert snap["reserved"] == 0
    overshoot = max(0, snap["spent"] - budget_limit)
    # In worst_case mode, overshoot E should be 0 (or bounded <= small estimation delta)
    assert snap["spent"] <= budget_limit + 20, f"Empirical overshoot E={overshoot}"


@pytest.mark.asyncio
async def test_budget_clock_skew_independence_i5(
    redis_client: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = LuaScriptRegistry(redis_client)
    await registry.load_all()
    bm = BudgetManager(redis_client, registry)

    await bm.set_limit("skew_key", "2026-12-17", 1000)
    real_time = time.time

    monkeypatch.setattr(time, "time", lambda: real_time() + 60.0)
    r1 = await bm.reserve(
        subject="skew_key",
        period_id="2026-12-17",
        req_id="r_skew_1",
        amount=400,
        ttl_ms=5000,
    )
    assert r1.allowed and r1.remaining == 600

    monkeypatch.setattr(time, "time", lambda: real_time() - 60.0)
    r2 = await bm.reserve(
        subject="skew_key",
        period_id="2026-12-17",
        req_id="r_skew_2",
        amount=700,
        ttl_ms=5000,
    )
    assert not r2.allowed and r2.remaining == 600

    await bm.reconcile(
        subject="skew_key",
        period_id="2026-12-17",
        req_id="r_skew_1",
        actual_amount=250,
    )
    snap = await bm.get_snapshot("skew_key", "2026-12-17")
    assert snap.spent == 250
    assert snap.reserved == 0


@pytest.mark.asyncio
async def test_budget_redis_down_fails_closed_503(
    gateway_client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={
            "name": "failclosed-budget",
            "tier": "enterprise",
            "budget_unit": "usd_micro",
            "budget_limit": 100_000,
        },
    )
    raw_key = key_resp.json()["raw_key"]

    async def broken_reserve(*args: Any, **kwargs: Any) -> Any:
        raise RedisError("Redis budget store down")

    monkeypatch.setattr(BudgetManager, "reserve", broken_reserve)

    # Even enterprise MUST fail closed on budget store outage
    resp = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert resp.status_code == 503
    assert resp.json()["error"]["code"] == "upstream_unavailable"
