"""Phase 6 tests: weighted fair queue, noisy-neighbor protection, shed budget release, AIMD."""

from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest
from scripts.gen_traffic import generate_synthetic_trace

from app.core.tokens import PricingTable
from app.policy.models import PolicyConfig
from app.replay.report import summarize_simulation
from app.replay.simulator import simulate_trace

ADMIN_HEADERS = {"X-Admin-Key": "taurus-admin-dev-secret"}
REPO_ROOT = Path(__file__).resolve().parents[3]


@pytest.mark.asyncio
async def test_noisy_neighbor_fair_queuing_and_shed_releases_budget(
    gateway_client: httpx.AsyncClient,
) -> None:
    # Configure tight provider capacity (concurrency=2) and tight free max_queue_wait_ms
    await gateway_client.put(
        "/admin/provider-gate/openai",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 0, "tpm_limit": 0, "max_concurrency": 2, "aimd_pct": 100},
    )
    await gateway_client.put(
        "/admin/tiers/free",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 500, "queue_weight": 1, "max_queue_wait_ms": 80},
    )
    await gateway_client.put(
        "/admin/tiers/enterprise",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 500, "queue_weight": 8, "max_queue_wait_ms": 3000},
    )

    free_key_resp = (
        await gateway_client.post(
            "/admin/keys",
            headers=ADMIN_HEADERS,
            json={
                "name": "noisy-free",
                "tier": "free",
                "budget_unit": "tokens",
                "budget_limit": 10_000,
            },
        )
    ).json()
    ent_key_resp = (
        await gateway_client.post(
            "/admin/keys",
            headers=ADMIN_HEADERS,
            json={
                "name": "vip-ent",
                "tier": "enterprise",
                "budget_unit": "tokens",
                "budget_limit": 50_000,
            },
        )
    ).json()

    async def send_req(raw_key: str) -> httpx.Response:
        return await gateway_client.post(
            "/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {raw_key}",
                "X-Mock-Tokens": "4",
                "X-Mock-TTFB-Ms": "35",
            },
            json={
                "model": "gpt-4o-mini",
                "max_tokens": 20,
                "messages": [{"role": "user", "content": "fq"}],
            },
        )

    # Noisy free tenant sends 18 concurrent requests while enterprise sends 6
    free_tasks = [send_req(free_key_resp["raw_key"]) for _ in range(18)]
    ent_tasks = [send_req(ent_key_resp["raw_key"]) for _ in range(6)]
    all_resps = await asyncio.gather(*(free_tasks + ent_tasks))
    free_resps = all_resps[:18]
    ent_resps = all_resps[18:]

    ent_ok = sum(1 for r in ent_resps if r.status_code == 200)
    free_shed = [r for r in free_resps if r.status_code == 503]

    assert ent_ok == 6, f"Enterprise must not be starved: {ent_ok}/6"
    assert (
        len(free_shed) >= 1
    ), "Noisy free tenant should experience shedding under saturation"
    assert free_shed[0].json()["error"]["code"] == "queue_timeout"
    assert int(free_shed[0].headers["Retry-After"]) >= 1

    # Verify shed requests released all budget reservations (I2)
    free_budget = (
        await gateway_client.get(
            f"/admin/budgets/{free_key_resp['id']}", headers=ADMIN_HEADERS
        )
    ).json()
    ent_budget = (
        await gateway_client.get(
            f"/admin/budgets/{ent_key_resp['id']}", headers=ADMIN_HEADERS
        )
    ).json()
    assert free_budget["reserved"] == 0
    assert ent_budget["reserved"] == 0

    qstats = (
        await gateway_client.get("/admin/queue-stats", headers=ADMIN_HEADERS)
    ).json()
    assert qstats["jains_fairness_index"] >= 0.70


@pytest.mark.asyncio
async def test_aimd_reduces_capacity_on_429_and_recovers_on_200(
    gateway_client: httpx.AsyncClient,
) -> None:
    await gateway_client.put(
        "/admin/provider-gate/openai",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 100, "tpm_limit": 0, "max_concurrency": 10, "aimd_pct": 100},
    )

    # Inject upstream 429
    r429 = await gateway_client.post(
        "/v1/chat/completions",
        headers={"X-Mock-Status": "429", "X-Mock-Retry-After": "1"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "429"}]},
    )
    assert r429.status_code == 429

    stats1 = (
        await gateway_client.get("/admin/queue-stats", headers=ADMIN_HEADERS)
    ).json()
    assert stats1["provider_gates"]["openai"]["aimd_pct"] == 70

    # Successful 200 additively increases AIMD factor
    r200 = await gateway_client.post(
        "/v1/chat/completions",
        headers={"X-Mock-Tokens": "3"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "ok"}]},
    )
    assert r200.status_code == 200

    stats2 = (
        await gateway_client.get("/admin/queue-stats", headers=ADMIN_HEADERS)
    ).json()
    assert stats2["provider_gates"]["openai"]["aimd_pct"] == 72


def test_simulator_reproduces_queue_shedding_and_fairness() -> None:
    recs = generate_synthetic_trace(num_requests=100, seed=11)
    policy = PolicyConfig.from_yaml_file(
        REPO_ROOT / "policies" / "candidate.example.yaml"
    )
    # Make provider_capacity tight enough to trigger simulated shedding on lower tiers
    tight_policy = PolicyConfig.from_dict(
        {
            "name": "tight_q",
            "tiers": {
                "free": {
                    "rpm_limit": 500,
                    "queue_weight": 1,
                    "max_queue_wait_ms": 15,
                },
                "pro": {
                    "rpm_limit": 500,
                    "queue_weight": 4,
                    "max_queue_wait_ms": 5000,
                },
                "enterprise": {
                    "rpm_limit": 500,
                    "queue_weight": 8,
                    "max_queue_wait_ms": 5000,
                },
            },
            "provider_capacity": {
                "rpm_limit": 30,
                "tpm_limit": 0,
                "max_concurrency": 2,
            },
        }
    )
    assert policy.name == "candidate"
    pricing = PricingTable.from_yaml(REPO_ROOT / "config" / "pricing.yaml")
    sim = simulate_trace(recs, tight_policy, pricing, seed=11)
    summary = summarize_simulation(sim)
    assert summary.shed_count > 0
    assert 0.0 < summary.jains_fairness_index <= 1.0
