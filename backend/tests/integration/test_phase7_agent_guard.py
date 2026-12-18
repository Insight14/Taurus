"""Phase 7 tests: agent run budgets, rolling fingerprint loop breaker, and HALF_OPEN probe."""

from __future__ import annotations

import asyncio

import httpx
import pytest

ADMIN_HEADERS = {"X-Admin-Key": "taurus-admin-dev-secret"}


@pytest.mark.asyncio
async def test_loop_breaker_trips_at_k_and_recovers_on_half_open_probe(
    gateway_client: httpx.AsyncClient,
) -> None:
    await gateway_client.put(
        "/admin/tiers/pro",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 500},
    )
    await gateway_client.put(
        "/admin/agent-guard",
        headers=ADMIN_HEADERS,
        json={
            "enabled": True,
            "window_size": 8,
            "repeat_threshold": 3,
            "cooldown_ms": 150,
            "max_run_calls": 0,
            "max_run_tokens": 0,
            "max_run_usd_micro": 0,
            "max_run_duration_ms": 0,
            "max_spend_velocity_usd_micro_per_min": 0,
        },
    )
    key_raw = (
        await gateway_client.post(
            "/admin/keys",
            headers=ADMIN_HEADERS,
            json={"name": "agent-loop-key", "tier": "pro"},
        )
    ).json()["raw_key"]

    # Send identical tool/user step 3 times -> 3rd trips loop breaker (409)
    statuses: list[int] = []
    trip_body: dict[str, object] = {}
    for _ in range(4):
        r = await gateway_client.post(
            "/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {key_raw}",
                "X-Taurus-Run-Id": "run_loop_1",
                "X-Mock-Tokens": "3",
            },
            json={
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": "search_docs(query='auth')"}],
            },
        )
        statuses.append(r.status_code)
        if r.status_code == 409:
            trip_body = r.json()

    assert statuses == [200, 200, 409, 409]
    err = trip_body["error"]
    assert isinstance(err, dict)
    assert err["code"] == "agent_loop_detected"
    assert err["run_id"] == "run_loop_1"
    assert err["breaker_state"] == "OPEN"
    assert "reset" in str(err["reset_instructions"]).lower()

    # Wait past cooldown (150ms) -> HALF_OPEN allows 1 distinct probe and closes breaker
    await asyncio.sleep(0.18)
    probe = await gateway_client.post(
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {key_raw}",
            "X-Taurus-Run-Id": "run_loop_1",
            "X-Mock-Tokens": "3",
        },
        json={
            "model": "gpt-4o-mini",
            "messages": [
                {"role": "user", "content": "Now summarize the final answer."}
            ],
        },
    )
    assert probe.status_code == 200

    runs = (await gateway_client.get("/admin/agent-runs", headers=ADMIN_HEADERS)).json()
    match = next(r for r in runs if r["run_id"] == "run_loop_1")
    assert match["breaker_state"] == "CLOSED"
    assert match["trips"] >= 1


@pytest.mark.asyncio
async def test_healthy_agent_trace_zero_false_positives(
    gateway_client: httpx.AsyncClient,
) -> None:
    await gateway_client.put(
        "/admin/tiers/pro",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 500},
    )
    await gateway_client.put(
        "/admin/agent-guard",
        headers=ADMIN_HEADERS,
        json={"enabled": True, "window_size": 10, "repeat_threshold": 3},
    )
    key_raw = (
        await gateway_client.post(
            "/admin/keys",
            headers=ADMIN_HEADERS,
            json={"name": "healthy-agent", "tier": "pro"},
        )
    ).json()["raw_key"]

    for step in range(15):
        r = await gateway_client.post(
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {key_raw}", "X-Mock-Tokens": "3"},
            json={
                "model": "gpt-4o-mini",
                "metadata": {"run_id": "run_healthy_1"},
                "messages": [
                    {"role": "user", "content": f"Execute distinct step #{step}"}
                ],
            },
        )
        assert r.status_code == 200


@pytest.mark.asyncio
async def test_per_run_limits_enforced_atomically_under_concurrency(
    gateway_client: httpx.AsyncClient,
) -> None:
    await gateway_client.put(
        "/admin/tiers/pro",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 500},
    )
    await gateway_client.put(
        "/admin/agent-guard",
        headers=ADMIN_HEADERS,
        json={
            "enabled": True,
            "window_size": 10,
            "repeat_threshold": 0,  # disable loop check; test call cap atomicity
            "max_run_calls": 4,
        },
    )
    key_raw = (
        await gateway_client.post(
            "/admin/keys",
            headers=ADMIN_HEADERS,
            json={"name": "conc-run-key", "tier": "pro"},
        )
    ).json()["raw_key"]

    async def call_once(i: int) -> httpx.Response:
        return await gateway_client.post(
            "/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {key_raw}",
                "X-Taurus-Run-Id": "run_conc_cap",
                "X-Mock-Tokens": "2",
            },
            json={
                "model": "gpt-4o-mini",
                "messages": [{"role": "user", "content": f"task {i}"}],
            },
        )

    resps = await asyncio.gather(*[call_once(i) for i in range(10)])
    ok_count = sum(1 for r in resps if r.status_code == 200)
    denied = [r for r in resps if r.status_code == 429]
    assert ok_count == 4
    assert len(denied) == 6
    assert denied[0].json()["error"]["code"] == "agent_run_budget_exceeded"
