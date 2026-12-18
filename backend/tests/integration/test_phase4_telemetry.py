"""Phase 4 tests: telemetry Pub/Sub, WebSocket broadcaster, drop-oldest, and /metrics."""

from __future__ import annotations

import asyncio
import json
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import pytest
import uvicorn
import websockets
from mock_llm.server import app as mock_llm_app
from redis.asyncio import Redis

from app.api.ws_routes import TelemetryBroadcaster
from app.config import Settings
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
async def test_telemetry_websocket_receives_live_events(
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
        async with _run_uvicorn(gw_app, gw_port) as gw_url:
            ws_url = gw_url.replace("http://", "ws://") + "/ws/telemetry"
            async with websockets.connect(ws_url) as ws:
                await asyncio.sleep(0.05)
                async with httpx.AsyncClient() as client:
                    key_resp = await client.post(
                        f"{gw_url}/admin/keys",
                        headers=ADMIN_HEADERS,
                        json={
                            "name": "tel-key",
                            "tier": "pro",
                            "budget_unit": "usd_micro",
                            "budget_limit": 500_000,
                        },
                    )
                    raw_key = key_resp.json()["raw_key"]

                    ok = await client.post(
                        f"{gw_url}/v1/chat/completions",
                        headers={
                            "Authorization": f"Bearer {raw_key}",
                            "X-Mock-Tokens": "6",
                        },
                        json={
                            "model": "gpt-4o-mini",
                            "messages": [{"role": "user", "content": "telemetry"}],
                        },
                    )
                    assert ok.status_code == 200

                    # Trigger rate limit on anonymous
                    for _ in range(11):
                        await client.post(
                            f"{gw_url}/v1/chat/completions",
                            json={
                                "model": "gpt-4o-mini",
                                "messages": [{"role": "user", "content": "rl"}],
                            },
                        )

                    received: list[dict[str, object]] = []
                    for _ in range(12):
                        raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                        received.append(json.loads(raw))

                    decisions = {ev["decision"] for ev in received}
                    assert "ALLOWED" in decisions
                    assert "RATE_LIMITED" in decisions
                    allowed_ev = next(
                        ev for ev in received if ev["decision"] == "ALLOWED"
                    )
                    assert allowed_ev["output_tokens"] == 6
                    assert int(str(allowed_ev["cost_usd_micro"])) > 0

                    metrics = await client.get(f"{gw_url}/metrics")
                    assert metrics.status_code == 200
                    assert "taurus_requests_total" in metrics.text

                    budgets = await client.get(
                        f"{gw_url}/admin/budgets", headers=ADMIN_HEADERS
                    )
                    assert budgets.status_code == 200
                    assert len(budgets.json()) >= 1


@pytest.mark.asyncio
async def test_slow_ws_client_drops_oldest_and_never_blocks(
    test_redis_url: str,
) -> None:
    broadcaster = TelemetryBroadcaster(redis_url=test_redis_url, client_queue_size=4)
    q = broadcaster.register()
    for i in range(20):
        broadcaster.fanout(f"ev_{i}")

    assert broadcaster.dropped_messages == 16
    assert q.qsize() == 4
    items = [q.get_nowait() for _ in range(4)]
    assert items == ["ev_16", "ev_17", "ev_18", "ev_19"]
    broadcaster.unregister(q)
