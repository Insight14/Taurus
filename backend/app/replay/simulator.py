"""Deterministic discrete-event policy simulator with virtual clock."""

from __future__ import annotations

import random
from collections import deque
from dataclasses import dataclass, field

from app.core.tokens import PricingTable, compute_budget_amount, compute_cost_usd_micro
from app.policy.engine import (
    PolicyDecision,
    PolicyState,
    RequestContext,
    compute_reservation_tokens,
    decide,
    resolve_effective_tier,
)
from app.policy.models import PolicyConfig
from app.replay.trace import TraceRecord


@dataclass
class SimulatedEventResult:
    ts_ms: int
    tier: str
    subject: str
    model: str
    decision: PolicyDecision
    actual_cost_usd_micro: int
    queue_wait_ms: float
    total_latency_ms: float


@dataclass
class SimulationRunResult:
    policy_name: str
    seed: int
    events: list[SimulatedEventResult] = field(default_factory=list)
    shed_count: int = 0


def simulate_trace(
    records: list[TraceRecord],
    policy: PolicyConfig,
    pricing_table: PricingTable,
    *,
    seed: int = 42,
    ip_bans: set[str] | None = None,
    incremental_chunk_tokens: int = 256,
) -> SimulationRunResult:
    """Replay recorded traffic against a PolicyConfig on a virtual clock."""
    rng = random.Random(seed)
    state = PolicyState(ip_bans=set(ip_bans or ()))
    ordered = sorted(records, key=lambda r: r.ts_ms)
    result = SimulationRunResult(policy_name=policy.name, seed=seed)

    # Provider capacity / virtual fair-queuing state (virtual finish time)
    cap = policy.provider_capacity
    next_slot_ms = 0.0
    virtual_time = 0.0
    rpm_window: deque[int] = deque()
    tpm_window: deque[tuple[int, int]] = deque()
    active_end_times: list[int] = []

    for idx, rec in enumerate(ordered):
        tier_cfg = resolve_effective_tier(policy, rec.tier)
        input_est = max(1, int(rec.input_tokens * (1.0 + policy.input_safety_margin)))
        resv_out = compute_reservation_tokens(
            input_est_tokens=input_est,
            max_output_tokens=rec.max_output_tokens,
            reservation_mode=tier_cfg.reservation_mode,
            incremental_chunk_tokens=incremental_chunk_tokens,
        )
        reserve_amt = compute_budget_amount(
            unit=tier_cfg.budget_unit,
            pricing_table=pricing_table,
            model=rec.model,
            input_tokens=input_est,
            output_tokens=resv_out,
        )
        actual_amt = compute_budget_amount(
            unit=tier_cfg.budget_unit,
            pricing_table=pricing_table,
            model=rec.model,
            input_tokens=rec.input_tokens,
            output_tokens=rec.output_tokens,
        )
        actual_cost_micro = compute_cost_usd_micro(
            pricing_table,
            rec.model,
            input_tokens=rec.input_tokens,
            output_tokens=rec.output_tokens,
        )

        ctx = RequestContext(
            request_id=f"sim_{idx}",
            subject=rec.key_id_hash,
            tier=rec.tier,
            client_ip=rec.key_id_hash,
            model=rec.model,
            input_tokens=rec.input_tokens,
            max_output_tokens=rec.max_output_tokens,
            reserve_amount=reserve_amt,
            actual_amount=actual_amt,
            actual_cost_usd_micro=actual_cost_micro,
            run_id=rec.run_id,
            fingerprint=rec.fingerprint,
            cache_eligible=rec.cache_eligible,
            cache_similarity=rec.cache_similarity,
            bypass_cache=(rec.cache_decision == "BYPASS"),
            temperature=rec.temperature,
        )

        decision, state = decide(ctx, state, policy, now_ms=rec.ts_ms, auto_settle=True)

        if decision.outcome != "ALLOWED":
            cost_recorded = 0
            result.events.append(
                SimulatedEventResult(
                    ts_ms=rec.ts_ms,
                    tier=rec.tier,
                    subject=rec.key_id_hash,
                    model=rec.model,
                    decision=decision,
                    actual_cost_usd_micro=cost_recorded,
                    queue_wait_ms=0.0,
                    total_latency_ms=1.5 if decision.outcome == "CACHE_HIT" else 0.5,
                )
            )
            continue

        # Model provider capacity & WFQ wait if configured
        queue_wait_ms = 0.0
        now_ms = rec.ts_ms
        if cap.rpm_limit > 0 or cap.tpm_limit > 0 or cap.max_concurrency > 0:
            while rpm_window and rpm_window[0] <= now_ms - 60_000:
                rpm_window.popleft()
            while tpm_window and tpm_window[0][0] <= now_ms - 60_000:
                tpm_window.popleft()
            active_end_times = [t for t in active_end_times if t > now_ms]

            req_tokens = rec.input_tokens + rec.output_tokens
            tpm_used = sum(t for _, t in tpm_window)
            saturated = (
                (cap.rpm_limit > 0 and len(rpm_window) >= cap.rpm_limit)
                or (cap.tpm_limit > 0 and tpm_used + req_tokens > cap.tpm_limit)
                or (
                    cap.max_concurrency > 0
                    and len(active_end_times) >= cap.max_concurrency
                )
            )
            if saturated:
                # Virtual finish time prioritized by tier queue_weight (higher weight -> lower wait)
                service_ms = max(
                    10.0, (60_000.0 / max(1, cap.rpm_limit)) if cap.rpm_limit else 50.0
                )
                start_ms = max(float(now_ms), next_slot_ms)
                weighted_gap = service_ms / max(1, tier_cfg.queue_weight)
                # Deterministic micro-jitter tied to seed
                jitter = rng.uniform(0.0, 2.0)
                projected_wait = (start_ms - now_ms) + weighted_gap + jitter
                if projected_wait > tier_cfg.max_queue_wait_ms:
                    # Shed request & refund settled budget
                    if (
                        tier_cfg.budget_limit is not None
                        and rec.key_id_hash in state.budgets
                    ):
                        state.budgets[rec.key_id_hash].spent = max(
                            0, state.budgets[rec.key_id_hash].spent - actual_amt
                        )
                    result.shed_count += 1
                    shed_dec = PolicyDecision(
                        outcome="QUEUE_SHED",
                        status_code=503,
                        block_reason="queue_timeout",
                        rate_limit_remaining=decision.rate_limit_remaining,
                        rate_limit_limit=decision.rate_limit_limit,
                        retry_after_s=1,
                        budget_remaining=decision.budget_remaining,
                        queue_wait_ms=projected_wait,
                    )
                    result.events.append(
                        SimulatedEventResult(
                            ts_ms=rec.ts_ms,
                            tier=rec.tier,
                            subject=rec.key_id_hash,
                            model=rec.model,
                            decision=shed_dec,
                            actual_cost_usd_micro=0,
                            queue_wait_ms=projected_wait,
                            total_latency_ms=projected_wait,
                        )
                    )
                    continue
                queue_wait_ms = projected_wait
                next_slot_ms = start_ms + weighted_gap
                virtual_time = max(virtual_time, start_ms)
            else:
                next_slot_ms = max(next_slot_ms, float(now_ms))

            admit_ts = int(now_ms + queue_wait_ms)
            rpm_window.append(admit_ts)
            tpm_window.append((admit_ts, req_tokens))
            active_end_times.append(admit_ts + int(max(10.0, rec.total_ms)))

        result.events.append(
            SimulatedEventResult(
                ts_ms=rec.ts_ms,
                tier=rec.tier,
                subject=rec.key_id_hash,
                model=rec.model,
                decision=decision,
                actual_cost_usd_micro=actual_cost_micro,
                queue_wait_ms=round(queue_wait_ms, 3),
                total_latency_ms=round(rec.total_ms + queue_wait_ms, 3),
            )
        )

    return result
