"""Replay metrics computation, Jain's fairness index, and baseline vs candidate diff report."""

from __future__ import annotations

import math

from pydantic import BaseModel

from app.replay.simulator import SimulatedEventResult, SimulationRunResult


class TierMetrics(BaseModel):
    tier: str
    total_requests: int
    allowed_requests: int
    blocked_requests: int
    rate_limited: int
    budget_denied: int
    loop_tripped: int
    run_budget_denied: int
    shed_count: int
    cache_hits: int
    block_rate_pct: float
    cache_hit_rate_pct: float
    estimated_spend_usd_micro: int
    estimated_spend_usd: float
    queue_wait_p50_ms: float
    queue_wait_p95_ms: float
    queue_wait_p99_ms: float


class SimulationSummary(BaseModel):
    policy_name: str
    seed: int
    total_requests: int
    allowed_requests: int
    blocked_requests: int
    rate_limited: int
    budget_denied: int
    loop_tripped: int
    run_budget_denied: int
    shed_count: int
    cache_hits: int
    block_rate_pct: float
    cache_hit_rate_pct: float
    estimated_spend_usd_micro: int
    estimated_spend_usd: float
    queue_wait_p50_ms: float
    queue_wait_p95_ms: float
    queue_wait_p99_ms: float
    jains_fairness_index: float
    per_tier: dict[str, TierMetrics]


class MetricDeltaRow(BaseModel):
    metric: str
    baseline: float | int
    candidate: float | int
    delta: float
    delta_pct: float | None = None


class ReplayReport(BaseModel):
    baseline: SimulationSummary
    candidate: SimulationSummary
    diff_table: list[MetricDeltaRow]


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 3)


def jains_fairness_index(weighted_throughputs: list[float]) -> float:
    """Compute Jain's fairness index J(x) = (sum x_i)^2 / (n * sum x_i^2)."""
    if not weighted_throughputs:
        return 1.0
    n = len(weighted_throughputs)
    total = sum(weighted_throughputs)
    sq_sum = sum(x * x for x in weighted_throughputs)
    if sq_sum <= 0:
        return 1.0
    return round((total * total) / (n * sq_sum), 4)


def _summarize_events(
    events: list[SimulatedEventResult],
    *,
    tier_label: str,
) -> TierMetrics:
    total = len(events)
    allowed = sum(1 for e in events if e.decision.outcome in ("ALLOWED", "CACHE_HIT"))
    blocked = total - allowed
    rate_limited = sum(1 for e in events if e.decision.outcome == "RATE_LIMITED")
    budget_denied = sum(1 for e in events if e.decision.outcome == "BUDGET_DENIED")
    loop_tripped = sum(1 for e in events if e.decision.outcome == "LOOP_TRIPPED")
    run_budget_denied = sum(
        1 for e in events if e.decision.outcome == "RUN_BUDGET_DENIED"
    )
    shed_count = sum(1 for e in events if e.decision.outcome == "QUEUE_SHED")
    cache_hits = sum(1 for e in events if e.decision.outcome == "CACHE_HIT")
    spend_micro = sum(e.actual_cost_usd_micro for e in events)
    waits = [e.queue_wait_ms for e in events if e.decision.outcome == "ALLOWED"]

    return TierMetrics(
        tier=tier_label,
        total_requests=total,
        allowed_requests=allowed,
        blocked_requests=blocked,
        rate_limited=rate_limited,
        budget_denied=budget_denied,
        loop_tripped=loop_tripped,
        run_budget_denied=run_budget_denied,
        shed_count=shed_count,
        cache_hits=cache_hits,
        block_rate_pct=round((blocked / total) * 100.0, 2) if total else 0.0,
        cache_hit_rate_pct=round((cache_hits / total) * 100.0, 2) if total else 0.0,
        estimated_spend_usd_micro=spend_micro,
        estimated_spend_usd=round(spend_micro / 1_000_000, 6),
        queue_wait_p50_ms=percentile(waits, 50),
        queue_wait_p95_ms=percentile(waits, 95),
        queue_wait_p99_ms=percentile(waits, 99),
    )


def summarize_simulation(
    sim: SimulationRunResult,
    tier_weights: dict[str, int] | None = None,
) -> SimulationSummary:
    by_tier: dict[str, list[SimulatedEventResult]] = {}
    for ev in sim.events:
        by_tier.setdefault(ev.tier, []).append(ev)

    per_tier = {
        tier: _summarize_events(evs, tier_label=tier)
        for tier, evs in sorted(by_tier.items())
    }
    overall = _summarize_events(sim.events, tier_label="overall")

    weights = tier_weights or {"enterprise": 8, "pro": 4, "free": 2, "anonymous": 1}
    norm_throughputs = [
        m.allowed_requests / max(1, weights.get(t, 1))
        for t, m in per_tier.items()
        if m.total_requests > 0
    ]

    return SimulationSummary(
        policy_name=sim.policy_name,
        seed=sim.seed,
        total_requests=overall.total_requests,
        allowed_requests=overall.allowed_requests,
        blocked_requests=overall.blocked_requests,
        rate_limited=overall.rate_limited,
        budget_denied=overall.budget_denied,
        loop_tripped=overall.loop_tripped,
        run_budget_denied=overall.run_budget_denied,
        shed_count=overall.shed_count,
        cache_hits=overall.cache_hits,
        block_rate_pct=overall.block_rate_pct,
        cache_hit_rate_pct=overall.cache_hit_rate_pct,
        estimated_spend_usd_micro=overall.estimated_spend_usd_micro,
        estimated_spend_usd=overall.estimated_spend_usd,
        queue_wait_p50_ms=overall.queue_wait_p50_ms,
        queue_wait_p95_ms=overall.queue_wait_p95_ms,
        queue_wait_p99_ms=overall.queue_wait_p99_ms,
        jains_fairness_index=jains_fairness_index(norm_throughputs),
        per_tier=per_tier,
    )


def build_replay_report(
    baseline: SimulationSummary,
    candidate: SimulationSummary,
) -> ReplayReport:
    fields: list[tuple[str, float | int, float | int]] = [
        ("total_requests", baseline.total_requests, candidate.total_requests),
        ("allowed_requests", baseline.allowed_requests, candidate.allowed_requests),
        ("blocked_requests", baseline.blocked_requests, candidate.blocked_requests),
        ("block_rate_pct", baseline.block_rate_pct, candidate.block_rate_pct),
        ("rate_limited", baseline.rate_limited, candidate.rate_limited),
        ("budget_denied", baseline.budget_denied, candidate.budget_denied),
        ("loop_tripped", baseline.loop_tripped, candidate.loop_tripped),
        ("shed_count", baseline.shed_count, candidate.shed_count),
        (
            "cache_hit_rate_pct",
            baseline.cache_hit_rate_pct,
            candidate.cache_hit_rate_pct,
        ),
        (
            "estimated_spend_usd",
            baseline.estimated_spend_usd,
            candidate.estimated_spend_usd,
        ),
        ("queue_wait_p95_ms", baseline.queue_wait_p95_ms, candidate.queue_wait_p95_ms),
        (
            "jains_fairness_index",
            baseline.jains_fairness_index,
            candidate.jains_fairness_index,
        ),
    ]
    diff_table: list[MetricDeltaRow] = []
    for name, b_val, c_val in fields:
        delta = round(float(c_val) - float(b_val), 6)
        delta_pct = (
            round((delta / float(b_val)) * 100.0, 2) if float(b_val) != 0 else None
        )
        diff_table.append(
            MetricDeltaRow(
                metric=name,
                baseline=b_val,
                candidate=c_val,
                delta=delta,
                delta_pct=delta_pct,
            )
        )
    return ReplayReport(baseline=baseline, candidate=candidate, diff_table=diff_table)
