"""Replay & policy backtesting HTTP API routes."""

from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from app.core.tokens import PricingTable
from app.policy.models import PolicyConfig
from app.replay.report import ReplayReport, build_replay_report, summarize_simulation
from app.replay.simulator import simulate_trace
from app.replay.trace import parse_trace_jsonl

REPO_ROOT = Path(__file__).resolve().parents[3]
replay_router = APIRouter(prefix="/replay", tags=["replay"])


class ReplaySimulateRequest(BaseModel):
    trace_jsonl: str = Field(min_length=1)
    baseline_yaml: str = Field(min_length=1)
    candidate_yaml: str = Field(min_length=1)
    seed: int = 42


@replay_router.get("/policies")
async def get_default_policies() -> dict[str, str]:
    cur_path = REPO_ROOT / "policies" / "current.yaml"
    cand_path = REPO_ROOT / "policies" / "candidate.example.yaml"
    return {
        "current_yaml": (
            cur_path.read_text(encoding="utf-8") if cur_path.exists() else ""
        ),
        "candidate_yaml": (
            cand_path.read_text(encoding="utf-8") if cand_path.exists() else ""
        ),
    }


@replay_router.post("/simulate", response_model=ReplayReport)
async def run_replay_simulation(
    payload: ReplaySimulateRequest,
    request: Request,
) -> ReplayReport:
    try:
        records = parse_trace_jsonl(payload.trace_jsonl)
        baseline_policy = PolicyConfig.from_yaml_text(
            payload.baseline_yaml, name="baseline"
        )
        candidate_policy = PolicyConfig.from_yaml_text(
            payload.candidate_yaml, name="candidate"
        )
    except Exception as exc:
        raise HTTPException(
            status_code=400, detail=f"Invalid trace or policy YAML: {exc}"
        ) from exc

    pricing_table: PricingTable = request.app.state.pricing_table
    base_sim = simulate_trace(
        records, baseline_policy, pricing_table, seed=payload.seed
    )
    cand_sim = simulate_trace(
        records, candidate_policy, pricing_table, seed=payload.seed
    )

    base_weights = {t: cfg.queue_weight for t, cfg in baseline_policy.tiers.items()}
    cand_weights = {t: cfg.queue_weight for t, cfg in candidate_policy.tiers.items()}
    base_sum = summarize_simulation(base_sim, tier_weights=base_weights)
    cand_sum = summarize_simulation(cand_sim, tier_weights=cand_weights)
    return build_replay_report(base_sum, cand_sum)
