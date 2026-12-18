"""Phase 5 tests: policy replay CLI, API, redaction, determinism, and live-vs-sim diff."""

from __future__ import annotations

import json
import time
from pathlib import Path

import httpx
import pytest
from scripts.gen_traffic import generate_synthetic_trace

from app.core.tokens import PricingTable
from app.policy.models import PolicyConfig
from app.replay.report import summarize_simulation
from app.replay.simulator import simulate_trace
from app.replay.trace import TraceRecord, redact_trace_record
from cli.taurus import main as taurus_cli_main

ADMIN_HEADERS = {"X-Admin-Key": "taurus-admin-dev-secret"}
REPO_ROOT = Path(__file__).resolve().parents[3]


def test_trace_redaction_strips_prompts_and_hashes_subject() -> None:
    rec = redact_trace_record(
        {
            "ts_ms": 1766000000000,
            "subject": "sk-taurus-super-secret-value",
            "tier": "pro",
            "model": "gpt-4o-mini",
            "input_tokens": 50,
            "output_tokens": 20,
            "prompt": "my secret prompt",
            "messages": [{"role": "user", "content": "secret"}],
            "authorization": "Bearer sk-taurus-super-secret-value",
        }
    )
    assert rec.key_id_hash.startswith("sha256:")
    assert "secret" not in rec.model_dump_json()


def test_cli_replay_deterministic_report(tmp_path: Path) -> None:
    recs = generate_synthetic_trace(num_requests=80, seed=7)
    trace_path = tmp_path / "trace.jsonl"
    trace_path.write_text(
        "\n".join(r.model_dump_json() for r in recs) + "\n", encoding="utf-8"
    )

    out1 = tmp_path / "report1.json"
    out2 = tmp_path / "report2.json"
    baseline = str(REPO_ROOT / "policies" / "current.yaml")
    candidate = str(REPO_ROOT / "policies" / "candidate.example.yaml")

    assert (
        taurus_cli_main(
            [
                "replay",
                "--trace",
                str(trace_path),
                "--baseline",
                baseline,
                "--candidate",
                candidate,
                "--seed",
                "42",
                "--out",
                str(out1),
            ]
        )
        == 0
    )
    assert (
        taurus_cli_main(
            [
                "replay",
                "--trace",
                str(trace_path),
                "--baseline",
                baseline,
                "--candidate",
                candidate,
                "--seed",
                "42",
                "--out",
                str(out2),
            ]
        )
        == 0
    )
    assert out1.read_text(encoding="utf-8") == out2.read_text(encoding="utf-8")
    parsed = json.loads(out1.read_text(encoding="utf-8"))
    assert parsed["baseline"]["total_requests"] == 80
    assert parsed["candidate"]["loop_tripped"] > 0
    assert parsed["candidate"]["cache_hits"] > 0


@pytest.mark.asyncio
async def test_replay_api_endpoints(gateway_client: httpx.AsyncClient) -> None:
    pol_resp = await gateway_client.get("/replay/policies")
    assert pol_resp.status_code == 200
    pols = pol_resp.json()
    assert "tiers:" in pols["current_yaml"]

    recs = generate_synthetic_trace(num_requests=40, seed=9)
    trace_jsonl = "\n".join(r.model_dump_json() for r in recs)
    sim_resp = await gateway_client.post(
        "/replay/simulate",
        json={
            "trace_jsonl": trace_jsonl,
            "baseline_yaml": pols["current_yaml"],
            "candidate_yaml": pols["candidate_yaml"],
            "seed": 9,
        },
    )
    assert sim_resp.status_code == 200
    report = sim_resp.json()
    assert report["baseline"]["total_requests"] == 40
    assert len(report["diff_table"]) >= 10


@pytest.mark.asyncio
async def test_live_vs_simulator_differential_equivalence(
    gateway_client: httpx.AsyncClient,
) -> None:
    # Configure a crisp policy: pro rpm_limit=6, budget_limit=300 tokens
    await gateway_client.put(
        "/admin/tiers/pro",
        headers=ADMIN_HEADERS,
        json={"rpm_limit": 6},
    )
    key_resp = await gateway_client.post(
        "/admin/keys",
        headers=ADMIN_HEADERS,
        json={
            "name": "diff-key",
            "tier": "pro",
            "budget_unit": "tokens",
            "budget_limit": 300,
        },
    )
    created = key_resp.json()
    raw_key = created["raw_key"]
    key_id = created["id"]

    # Send 10 sequential requests through the live gateway and build the trace
    live_allowed = 0
    live_rate_limited = 0
    live_budget_denied = 0
    trace_records: list[TraceRecord] = []
    base_ts = int(time.time() * 1000)

    for i in range(10):
        ts = base_ts + i * 20
        r = await gateway_client.post(
            "/v1/chat/completions",
            headers={"Authorization": f"Bearer {raw_key}", "X-Mock-Tokens": "10"},
            json={
                "model": "gpt-4o-mini",
                "max_tokens": 50,
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
        if r.status_code == 200:
            live_allowed += 1
        elif r.status_code == 429:
            live_rate_limited += 1
        elif r.status_code == 402:
            live_budget_denied += 1

        trace_records.append(
            TraceRecord(
                ts_ms=ts,
                key_id_hash=key_id,
                tier="pro",
                model="gpt-4o-mini",
                input_tokens=7,
                output_tokens=10,
                max_output_tokens=50,
                status=r.status_code,
            )
        )

    policy = PolicyConfig.from_dict(
        {
            "name": "diff",
            "tiers": {
                "pro": {
                    "rpm_limit": 6,
                    "window_ms": 60_000,
                    "budget_unit": "tokens",
                    "budget_limit": 300,
                    "reservation_mode": "worst_case",
                }
            },
        }
    )
    pricing = PricingTable.from_yaml(REPO_ROOT / "config" / "pricing.yaml")
    sim_res = simulate_trace(trace_records, policy, pricing, seed=1)
    sim_sum = summarize_simulation(sim_res)

    assert sim_sum.allowed_requests == live_allowed
    assert sim_sum.rate_limited == live_rate_limited
    assert sim_sum.budget_denied == live_budget_denied
