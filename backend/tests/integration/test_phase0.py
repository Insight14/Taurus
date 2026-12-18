"""Phase 0 acceptance tests: health endpoints, Redis Lua loading, and Mock LLM streaming."""

from __future__ import annotations

import json

import httpx
import pytest
from redis.asyncio import Redis

from app.core.redis_client import LuaScriptRegistry


@pytest.mark.asyncio
async def test_gateway_healthz_and_readyz(gateway_client: httpx.AsyncClient) -> None:
    res = await gateway_client.get("/healthz")
    assert res.status_code == 200
    assert res.json() == {"status": "ok"}

    ready = await gateway_client.get("/readyz")
    assert ready.status_code == 200
    body = ready.json()
    assert body["status"] == "ready"
    assert body["redis"] is True
    assert "ping" in body["lua_scripts"]


@pytest.mark.asyncio
async def test_lua_script_registry_loads_and_executes_evalsha(
    redis_client: Redis,
) -> None:
    registry = LuaScriptRegistry(redis_client)
    shas = await registry.load_all()
    assert "ping" in shas

    # Execute via EVALSHA
    res = await registry.evalsha("ping")
    assert isinstance(res, list)
    assert res[0] == 1
    assert isinstance(res[1], int) and res[1] > 0

    # Simulate SCRIPT FLUSH to verify automatic NOSCRIPT reload
    await redis_client.script_flush()
    res_after_flush = await registry.evalsha("ping")
    assert res_after_flush[0] == 1


@pytest.mark.asyncio
async def test_mock_llm_openai_streaming_and_usage(
    mock_llm_client: httpx.AsyncClient,
) -> None:
    async with mock_llm_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"X-Mock-Tokens": "6", "X-Mock-Delay-Ms": "1"},
        json={
            "model": "gpt-4o-mini",
            "stream": True,
            "stream_options": {"include_usage": True},
            "messages": [{"role": "user", "content": "hello"}],
        },
    ) as resp:
        assert resp.status_code == 200
        lines = [line async for line in resp.aiter_lines() if line.startswith("data: ")]

    assert lines[-1] == "data: [DONE]"
    chunks = [json.loads(line[6:]) for line in lines[:-1]]
    token_chunks = [
        c
        for c in chunks
        if c.get("choices") and c["choices"][0]["delta"].get("content")
    ]
    assert len(token_chunks) == 6
    usage_chunks = [c for c in chunks if "usage" in c]
    assert len(usage_chunks) == 1
    assert usage_chunks[0]["usage"]["completion_tokens"] == 6


@pytest.mark.asyncio
async def test_mock_llm_anthropic_streaming_and_error_injection(
    mock_llm_client: httpx.AsyncClient,
) -> None:
    err = await mock_llm_client.post(
        "/v1/messages",
        headers={"X-Mock-Status": "429", "X-Mock-Retry-After": "3"},
        json={
            "model": "claude-3-5-sonnet-20241022",
            "messages": [{"role": "user", "content": "hi"}],
        },
    )
    assert err.status_code == 429
    assert err.headers["Retry-After"] == "3"

    async with mock_llm_client.stream(
        "POST",
        "/v1/messages",
        headers={"X-Mock-Tokens": "4"},
        json={
            "model": "claude-3-5-sonnet-20241022",
            "stream": True,
            "messages": [{"role": "user", "content": "hi"}],
        },
    ) as resp:
        assert resp.status_code == 200
        data_lines = [
            line async for line in resp.aiter_lines() if line.startswith("data: ")
        ]

    events = [json.loads(line[6:]) for line in data_lines]
    deltas = [e for e in events if e.get("type") == "content_block_delta"]
    assert len(deltas) == 4
    msg_delta = [e for e in events if e.get("type") == "message_delta"][0]
    assert msg_delta["usage"]["output_tokens"] == 4
