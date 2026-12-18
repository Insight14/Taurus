"""Phase 2 tests: virtual keys, JWT security, admin CRUD, IP bans, Anthropic, failure policy."""

from __future__ import annotations

import base64
import json
from typing import Any

import httpx
import jwt
import pytest
from mock_llm.server import app as mock_llm_app
from redis.exceptions import RedisError

from app.config import Settings
from app.core.rate_limiter import SlidingWindowLogLimiter
from app.main import create_app, lifespan

ADMIN_HEADERS = {"X-Admin-Key": "taurus-admin-dev-secret"}


def _b64url(data: dict[str, Any]) -> str:
    raw = json.dumps(data, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


@pytest.mark.asyncio
async def test_virtual_key_lifecycle_and_revocation(
    gateway_client: httpx.AsyncClient,
) -> None:
    # Create key
    create_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={"name": "svc-alpha", "tier": "pro", "allowed_models": ["gpt-4o-mini"]},
    )
    assert create_resp.status_code == 200
    created = create_resp.json()
    raw_key = created["raw_key"]
    key_id = created["id"]
    assert raw_key.startswith("sk-taurus-")

    # Allowed model succeeds with pro tier limit (120)
    ok_resp = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "3"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert ok_resp.status_code == 200
    assert ok_resp.headers["X-RateLimit-Limit"] == "120"

    # Disallowed model rejected
    forbidden_model = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}"},
        json={"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert forbidden_model.status_code == 403
    assert forbidden_model.json()["error"]["code"] == "model_not_allowed"

    # Revoke key -> immediate 401
    rev_resp = await gateway_client.delete(
        f"/admin/keys/{key_id}", headers=ADMIN_HEADERS
    )
    assert rev_resp.status_code == 200
    assert rev_resp.json()["revoked"] is True

    after_revoke = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert after_revoke.status_code == 401
    assert after_revoke.json()["error"]["code"] == "unauthorized"


@pytest.mark.asyncio
async def test_jwt_auth_and_alg_confusion_rejected(
    gateway_client: httpx.AsyncClient,
) -> None:
    tok_resp = await gateway_client.post(
        "/auth/token",
        json={"sub": "user_42", "tier": "enterprise", "expires_in_s": 300},
    )
    assert tok_resp.status_code == 200
    token = tok_resp.json()["access_token"]

    ok = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {token}", "X-Mock-Tokens": "2"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "jwt"}]},
    )
    assert ok.status_code == 200
    assert ok.headers["X-RateLimit-Limit"] == "600"

    # Tampered signature
    tampered = token[:-4] + "XXXX"
    res_tampered = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {tampered}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "jwt"}]},
    )
    assert res_tampered.status_code == 401

    # alg=none attack
    none_header = _b64url({"alg": "none", "typ": "JWT"})
    none_payload = _b64url({"sub": "attacker", "tier": "enterprise", "exp": 9999999999})
    alg_none_tok = f"{none_header}.{none_payload}."
    res_none = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {alg_none_tok}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "jwt"}]},
    )
    assert res_none.status_code == 401

    # Algorithm confusion (HS384 instead of pinned HS256)
    confused_tok = jwt.encode(
        {"sub": "attacker", "tier": "enterprise", "exp": 9999999999},
        "taurus-jwt-dev-secret-change-me",
        algorithm="HS384",
    )
    res_confused = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {confused_tok}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "jwt"}]},
    )
    assert res_confused.status_code == 401


@pytest.mark.asyncio
async def test_live_tier_rule_update_takes_effect_immediately(
    gateway_client: httpx.AsyncClient,
) -> None:
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={"name": "free-user", "tier": "free"},
    )
    raw_key = key_resp.json()["raw_key"]

    # Update 'free' tier rpm_limit to 2 live
    upd = await gateway_client.put(
        "/admin/tiers/free",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 2},
    )
    assert upd.status_code == 200
    assert upd.json()["rpm_limit"] == 2

    statuses = []
    for _ in range(3):
        r = await gateway_client.post(
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "2"},
            json={
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
        statuses.append(r.status_code)
    assert statuses == [200, 200, 429]


@pytest.mark.asyncio
async def test_ip_ban_and_xff_spoof_protection(
    gateway_client: httpx.AsyncClient,
) -> None:
    # ASGITransport peer defaults to 127.0.0.1 (a trusted proxy).
    # Test banning the forwarded IP 198.51.100.99
    ban_resp = await gateway_client.post(
        "/admin/bans",
        headers=ADMIN_HEADERS,
        json={"ip": "198.51.100.99", "reason": "abuse"},
    )
    assert ban_resp.status_code == 200

    blocked = await gateway_client.post(
        "/v1/chat/completions",
        headers={"X-Forwarded-For": "198.51.100.99"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert blocked.status_code == 403
    assert blocked.json()["error"]["code"] == "ip_blocked"

    # Unban -> allowed
    unban = await gateway_client.delete(
        "/admin/bans/198.51.100.99", headers=ADMIN_HEADERS
    )
    assert unban.status_code == 200
    ok = await gateway_client.post(
        "/v1/chat/completions",
        headers={"X-Forwarded-For": "198.51.100.99", "X-Mock-Tokens": "2"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert ok.status_code == 200


@pytest.mark.asyncio
async def test_anthropic_adapter_non_streaming_and_streaming(
    gateway_client: httpx.AsyncClient,
) -> None:
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={"name": "claude-caller", "tier": "pro"},
    )
    raw_key = key_resp.json()["raw_key"]

    # Non-streaming Anthropic via /v1/chat/completions
    non_stream = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "4"},
        json={
            "model": "claude-3-5-sonnet-20241022",
            "stream": False,
            "messages": [
                {"role": "system", "content": "Be concise."},
                {"role": "user", "content": "Hello Claude"},
            ],
        },
    )
    assert non_stream.status_code == 200
    data = non_stream.json()
    assert data["choices"][0]["message"]["content"].startswith("token")
    assert data["usage"]["completion_tokens"] == 4

    # Streaming Anthropic via /v1/chat/completions
    async with gateway_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "5"},
        json={
            "model": "claude-3-5-sonnet-20241022",
            "stream": True,
            "messages": [{"role": "user", "content": "Stream Claude"}],
        },
    ) as resp:
        assert resp.status_code == 200
        lines = [line async for line in resp.aiter_lines() if line.startswith("data: ")]

    assert lines[-1] == "data: [DONE]"
    chunks = [json.loads(line[6:]) for line in lines[:-1]]
    deltas = [
        c
        for c in chunks
        if c.get("choices") and c["choices"][0]["delta"].get("content")
    ]
    assert len(deltas) == 5
    usage_chunks = [c for c in chunks if "usage" in c]
    assert usage_chunks[0]["usage"]["completion_tokens"] == 5


@pytest.mark.asyncio
async def test_redis_down_behavior_per_tier(
    test_redis_url: str,
    test_database_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = Settings(
        env="dev",
        redis_url=test_redis_url,
        database_url=test_database_url,
        openai_base_url="http://mock-llm:8001",
        anthropic_base_url="http://mock-llm:8001",
    )
    upstream_transport = httpx.ASGITransport(app=mock_llm_app)
    async with httpx.AsyncClient(
        transport=upstream_transport,
        base_url="http://mock-llm:8001",
    ) as upstream:
        app = create_app(settings=settings, upstream_client=upstream)
        async with (
            lifespan(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://gateway:8000",
            ) as client,
        ):
            pro_key = (
                await client.post(
                    "/admin/keys",
                    headers=ADMIN_HEADERS,
                    json={"name": "pro-resilient", "tier": "pro"},
                )
            ).json()["raw_key"]

            async def broken_check(*args: Any, **kwargs: Any) -> Any:
                raise RedisError("Simulated Redis outage")

            monkeypatch.setattr(SlidingWindowLogLimiter, "check", broken_check)

            # Anonymous -> fail-closed (503)
            anon_res = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "gpt-4o-mini",
                    "messages": [{"role": "user", "content": "hi"}],
                },
            )
            assert anon_res.status_code == 503
            assert anon_res.json()["error"]["code"] == "upstream_unavailable"

            # Pro -> fail-open (200)
            pro_res = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {pro_key}", "X-Mock-Tokens": "2"},
                json={
                    "model": "gpt-4o-mini",
                    "messages": [{"role": "user", "content": "hi"}],
                },
            )
            assert pro_res.status_code == 200
            assert pro_res.headers["X-RateLimit-Remaining"] == "fail-open"


@pytest.mark.asyncio
async def test_postgres_down_serves_from_redis_cache(
    gateway_client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Create key while DB is up (populates Redis cache)
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={"name": "cached-key", "tier": "pro"},
    )
    raw_key = key_resp.json()["raw_key"]

    # Break Postgres session factory
    def broken_db(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("Simulated Postgres outage")

    # Access app via transport
    app = gateway_client._transport.app  # type: ignore[attr-defined]
    monkeypatch.setattr(app.state, "session_factory", broken_db)

    res = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "2"},
        json={
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "cache ok"}],
        },
    )
    assert res.status_code == 200
