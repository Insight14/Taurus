"""Phase 8 tests: pgvector semantic cache, tenant isolation, LRU, shadow cap, calibration."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from app.core.semantic_cache import calibrate_threshold_from_samples

ADMIN_HEADERS = {"X-Admin-Key": "taurus-admin-dev-secret"}


@pytest.mark.asyncio
async def test_semantic_cache_tenant_isolation_and_bypass_rules(
    gateway_client: httpx.AsyncClient,
) -> None:
    await gateway_client.put(
        "/admin/cache/config",
        headers=ADMIN_HEADERS,
        json={
            "enabled": True,
            "similarity_threshold": 0.90,
            "max_temperature": 0.3,
            "allow_streaming": False,
            "ttl_seconds": 3600,
            "max_entries_per_tenant": 50,
            "shadow_sample_rate": 0.0,
            "shadow_budget_cap_usd_micro": 100_000,
            "shadow_agreement_threshold": 0.80,
            "target_false_hit_rate": 0.02,
            "require_human_approval": True,
        },
    )

    key_a = (
        await gateway_client.post(
            "/admin/keys",
            headers=ADMIN_HEADERS,
            json={"name": "tenant-a", "tier": "pro"},
        )
    ).json()["raw_key"]
    key_b = (
        await gateway_client.post(
            "/admin/keys",
            headers=ADMIN_HEADERS,
            json={"name": "tenant-b", "tier": "pro"},
        )
    ).json()["raw_key"]

    prompt_body = {
        "model": "gpt-4o-mini",
        "temperature": 0.1,
        "messages": [{"role": "user", "content": "What is the capital of France?"}],
    }

    # Tenant A: first request is MISS and stores deterministic response
    r1 = await gateway_client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {key_a}",
            "X-Mock-Tokens": "4",
            "X-Mock-Deterministic": "true",
        },
        json=prompt_body,
    )
    assert r1.status_code == 200
    assert r1.headers["X-Taurus-Cache"] == "MISS"

    # Tenant A: same prompt -> HIT
    r2 = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {key_a}"},
        json=prompt_body,
    )
    assert r2.status_code == 200
    assert r2.headers["X-Taurus-Cache"] == "HIT"
    assert (
        r2.json()["choices"][0]["message"]["content"]
        == r1.json()["choices"][0]["message"]["content"]
    )

    # Tenant B: identical prompt MUST NOT hit Tenant A's cache (cross-tenant isolation)
    r_b = await gateway_client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {key_b}",
            "X-Mock-Tokens": "4",
            "X-Mock-Deterministic": "true",
        },
        json=prompt_body,
    )
    assert r_b.status_code == 200
    assert r_b.headers["X-Taurus-Cache"] == "MISS"

    # Ineligible requests -> BYPASS
    r_temp = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {key_a}", "X-Mock-Tokens": "2"},
        json={
            "model": "gpt-4o-mini",
            "temperature": 0.9,
            "messages": [{"role": "user", "content": "What is the capital of France?"}],
        },
    )
    assert r_temp.headers["X-Taurus-Cache"] == "BYPASS"

    r_tools = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {key_a}", "X-Mock-Tokens": "2"},
        json={
            "model": "gpt-4o-mini",
            "temperature": 0.1,
            "tools": [{"type": "function", "function": {"name": "get_weather"}}],
            "messages": [{"role": "user", "content": "What is the capital of France?"}],
        },
    )
    assert r_tools.headers["X-Taurus-Cache"] == "BYPASS"

    r_hdr = await gateway_client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {key_a}",
            "X-Taurus-Cache": "bypass",
            "X-Mock-Tokens": "2",
        },
        json=prompt_body,
    )
    assert r_hdr.headers["X-Taurus-Cache"] == "BYPASS"


@pytest.mark.asyncio
async def test_cache_lru_eviction_and_shadow_budget_cap(
    gateway_client: httpx.AsyncClient,
) -> None:
    await gateway_client.put(
        "/admin/cache/config",
        headers=ADMIN_HEADERS,
        json={
            "enabled": True,
            "similarity_threshold": 0.95,
            "max_temperature": 0.3,
            "allow_streaming": False,
            "ttl_seconds": 3600,
            "max_entries_per_tenant": 2,
            "shadow_sample_rate": 1.0,
            "shadow_budget_cap_usd_micro": 50_000,
            "shadow_agreement_threshold": 0.70,
            "target_false_hit_rate": 0.02,
            "require_human_approval": True,
        },
    )
    key_a = (
        await gateway_client.post(
            "/admin/keys",
            headers=ADMIN_HEADERS,
            json={"name": "lru-shadow", "tier": "pro"},
        )
    ).json()["raw_key"]

    for q in ("alpha question one", "beta question two", "gamma question three"):
        r = await gateway_client.post(
            "/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {key_a}",
                "X-Mock-Tokens": "4",
                "X-Mock-Deterministic": "true",
            },
            json={
                "model": "gpt-4o-mini",
                "temperature": 0.0,
                "messages": [{"role": "user", "content": q}],
            },
        )
        assert r.status_code == 200

    # Because max_entries_per_tenant=2, entry count must stay <= 2
    q_before = (
        await gateway_client.get("/admin/cache/quality", headers=ADMIN_HEADERS)
    ).json()
    assert q_before["entry_count"] == 2

    # Query "gamma question three" -> HIT + triggers shadow eval (100% sample rate)
    hit = await gateway_client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {key_a}",
            "X-Mock-Tokens": "4",
            "X-Mock-Deterministic": "true",
        },
        json={
            "model": "gpt-4o-mini",
            "temperature": 0.0,
            "messages": [{"role": "user", "content": "gamma question three"}],
        },
    )
    assert hit.headers["X-Taurus-Cache"] == "HIT"
    await asyncio.sleep(0.25)

    q_after = (
        await gateway_client.get("/admin/cache/quality", headers=ADMIN_HEADERS)
    ).json()
    assert q_after["calibration"]["sample_count"] >= 1
    assert q_after["shadow_budget"]["spent_usd_micro"] <= 50_000
    assert q_after["shadow_budget"]["reserved_usd_micro"] == 0

    # Now set shadow budget cap to 0 -> shadow eval must never spend beyond cap
    prev_spent = q_after["shadow_budget"]["spent_usd_micro"]
    await gateway_client.put(
        "/admin/cache/config",
        headers=ADMIN_HEADERS,
        json={
            "enabled": True,
            "similarity_threshold": 0.95,
            "max_temperature": 0.3,
            "allow_streaming": False,
            "ttl_seconds": 3600,
            "max_entries_per_tenant": 2,
            "shadow_sample_rate": 1.0,
            "shadow_budget_cap_usd_micro": 0,
            "shadow_agreement_threshold": 0.70,
            "target_false_hit_rate": 0.02,
            "require_human_approval": True,
        },
    )
    await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {key_a}"},
        json={
            "model": "gpt-4o-mini",
            "temperature": 0.0,
            "messages": [{"role": "user", "content": "gamma question three"}],
        },
    )
    await asyncio.sleep(0.15)
    q_capped = (
        await gateway_client.get("/admin/cache/quality", headers=ADMIN_HEADERS)
    ).json()
    assert q_capped["shadow_budget"]["spent_usd_micro"] == prev_spent


def test_calibration_picks_lowest_threshold_meeting_target() -> None:
    # Below 0.88 there are false hits (10% FHR); at >= 0.88 false hits drop to 0% (<= 2% target)
    samples = [
        (0.75, False),
        (0.80, False),
        (0.84, True),
        (0.86, False),
        *[(0.89, True) for _ in range(10)],
        *[(0.94, True) for _ in range(10)],
    ]
    report = calibrate_threshold_from_samples(
        samples,
        current_threshold=0.96,
        target_false_hit_rate=0.02,
    )
    assert report.recommended_threshold == 0.88
