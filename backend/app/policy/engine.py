"""Pure, clock-injectable policy decision engine shared by live gateway and simulator."""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Literal

from app.policy.models import PolicyConfig, TierPolicy

DecisionOutcome = Literal[
    "ALLOWED",
    "IP_BLOCKED",
    "MODEL_NOT_ALLOWED",
    "RATE_LIMITED",
    "LOOP_TRIPPED",
    "RUN_BUDGET_DENIED",
    "CACHE_HIT",
    "BUDGET_DENIED",
    "QUEUE_SHED",
]


@dataclass(frozen=True, slots=True)
class RequestContext:
    """Normalized policy inputs for a single request (no I/O or wall clock)."""

    request_id: str
    subject: str
    tier: str
    client_ip: str
    model: str
    input_tokens: int
    max_output_tokens: int
    reserve_amount: int
    actual_amount: int
    actual_cost_usd_micro: int
    allowed_models_override: tuple[str, ...] = ()
    budget_limit_override: int | None = None
    budget_unit_override: str | None = None
    run_id: str | None = None
    fingerprint: str | None = None
    cache_eligible: bool = False
    cache_similarity: float = 0.0
    bypass_cache: bool = False
    temperature: float = 0.0


@dataclass
class BudgetBucketState:
    limit: int
    spent: int = 0
    reserved: int = 0
    reservations: dict[str, tuple[int, int]] = field(
        default_factory=dict
    )  # req_id -> (amt, exp)
    settled: set[str] = field(default_factory=set)


@dataclass
class RunGuardState:
    started_ms: int
    calls: int = 0
    tokens: int = 0
    cost_usd_micro: int = 0
    fingerprints: deque[str] = field(default_factory=deque)
    breaker_state: Literal["CLOSED", "OPEN", "HALF_OPEN"] = "CLOSED"
    opened_at_ms: int = 0


@dataclass
class PolicyState:
    """In-memory simulation state mirroring Redis structures cleanly."""

    rate_logs: dict[str, deque[int]] = field(default_factory=dict)
    budgets: dict[str, BudgetBucketState] = field(default_factory=dict)
    ip_bans: set[str] = field(default_factory=set)
    runs: dict[str, RunGuardState] = field(default_factory=dict)
    provider_req_ts: deque[int] = field(default_factory=deque)
    provider_tok_ts: deque[tuple[int, int]] = field(default_factory=deque)
    active_until_ms: list[int] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class PolicyDecision:
    outcome: DecisionOutcome
    status_code: int
    block_reason: str | None = None
    rate_limit_remaining: int = 0
    rate_limit_limit: int = 0
    retry_after_s: int = 0
    budget_remaining: int | None = None
    cache_decision: Literal["HIT", "MISS", "BYPASS"] = "MISS"
    queue_wait_ms: float = 0.0


def evaluate_sliding_window_log(
    log: deque[int],
    *,
    now_ms: int,
    window_ms: int,
    limit: int,
) -> tuple[bool, int, int]:
    """Pure equivalent of `rate_limit_sliding_window.lua`."""
    cutoff = now_ms - window_ms
    while log and log[0] <= cutoff:
        log.popleft()
    count = len(log)
    if count < limit:
        log.append(now_ms)
        return True, limit - count - 1, 0
    retry_ms = max(0, log[0] + window_ms - now_ms) if log else window_ms
    return False, 0, max(1, math.ceil(retry_ms / 1000))


def evaluate_budget_reserve(
    bucket: BudgetBucketState,
    *,
    req_id: str,
    amount: int,
    now_ms: int,
    ttl_ms: int,
) -> tuple[bool, int]:
    """Pure equivalent of `budget_reserve.lua`."""
    expired = [rid for rid, (_, exp) in bucket.reservations.items() if exp <= now_ms]
    for rid in expired:
        amt, _ = bucket.reservations.pop(rid)
        bucket.reserved = max(0, bucket.reserved - amt)

    if req_id in bucket.reservations:
        return True, bucket.limit - bucket.spent - bucket.reserved

    if bucket.spent + bucket.reserved + amount > bucket.limit:
        return False, bucket.limit - bucket.spent - bucket.reserved

    bucket.reserved += amount
    bucket.reservations[req_id] = (amount, now_ms + ttl_ms)
    return True, bucket.limit - bucket.spent - bucket.reserved


def evaluate_budget_reconcile(
    bucket: BudgetBucketState,
    *,
    req_id: str,
    actual_amount: int,
) -> tuple[int, int]:
    """Pure equivalent of `budget_reconcile.lua`."""
    if req_id in bucket.settled:
        return 3, 0
    bucket.settled.add(req_id)
    if req_id in bucket.reservations:
        resv_amt, _ = bucket.reservations.pop(req_id)
        bucket.reserved = max(0, bucket.reserved - resv_amt)
        bucket.spent += actual_amount
        return 1, resv_amt - actual_amount
    bucket.spent += actual_amount
    return 2, 0


def resolve_effective_tier(policy: PolicyConfig, tier_name: str) -> TierPolicy:
    return (
        policy.tiers.get(tier_name)
        or policy.tiers.get("anonymous")
        or TierPolicy(name=tier_name)
    )


def check_model_allowed(
    model: str,
    tier_cfg: TierPolicy,
    caller_allowed_models: tuple[str, ...] = (),
) -> bool:
    """Shared model allowlist check used by both live gateway and simulator."""
    allowed = caller_allowed_models or tier_cfg.allowed_models
    return (not allowed) or (model in allowed)


def compute_reservation_tokens(
    *,
    input_est_tokens: int,
    max_output_tokens: int,
    reservation_mode: str,
    incremental_chunk_tokens: int,
) -> int:
    """Shared reservation sizing rule used by live gateway and simulator."""
    if reservation_mode == "incremental":
        return min(max_output_tokens, incremental_chunk_tokens)
    return max_output_tokens


def decide(
    ctx: RequestContext,
    state: PolicyState,
    policy: PolicyConfig,
    now_ms: int,
    *,
    reservation_ttl_ms: int = 90_000,
    auto_settle: bool = True,
) -> tuple[PolicyDecision, PolicyState]:
    """Pure policy decision function executed identically by live logic & replay simulator."""
    tier_cfg = resolve_effective_tier(policy, ctx.tier)

    # 1. IP blocklist
    if ctx.client_ip in state.ip_bans:
        return (
            PolicyDecision(
                outcome="IP_BLOCKED",
                status_code=403,
                block_reason="ip_blocked",
                rate_limit_limit=tier_cfg.rpm_limit,
            ),
            state,
        )

    # 2. Request rate limit
    rl_key = f"{tier_cfg.name}:{ctx.subject}"
    log = state.rate_logs.setdefault(rl_key, deque())
    rl_allowed, rl_rem, retry_s = evaluate_sliding_window_log(
        log,
        now_ms=now_ms,
        window_ms=tier_cfg.window_ms,
        limit=tier_cfg.rpm_limit,
    )
    if not rl_allowed:
        return (
            PolicyDecision(
                outcome="RATE_LIMITED",
                status_code=429,
                block_reason="rate_limit_exceeded",
                rate_limit_remaining=0,
                rate_limit_limit=tier_cfg.rpm_limit,
                retry_after_s=retry_s,
            ),
            state,
        )

    # 3. Model allowlist
    if not check_model_allowed(ctx.model, tier_cfg, ctx.allowed_models_override):
        return (
            PolicyDecision(
                outcome="MODEL_NOT_ALLOWED",
                status_code=403,
                block_reason="model_not_allowed",
                rate_limit_remaining=rl_rem,
                rate_limit_limit=tier_cfg.rpm_limit,
            ),
            state,
        )

    # 4. Agent run guard & loop breaker
    lb = policy.loop_breaker
    if lb.enabled and ctx.run_id:
        run_state = state.runs.setdefault(ctx.run_id, RunGuardState(started_ms=now_ms))
        if run_state.breaker_state == "OPEN":
            if now_ms - run_state.opened_at_ms >= lb.cooldown_ms:
                run_state.breaker_state = "HALF_OPEN"
            else:
                return (
                    PolicyDecision(
                        outcome="LOOP_TRIPPED",
                        status_code=409,
                        block_reason="agent_loop_detected",
                        rate_limit_remaining=rl_rem,
                        rate_limit_limit=tier_cfg.rpm_limit,
                    ),
                    state,
                )

        if lb.max_run_calls > 0 and run_state.calls >= lb.max_run_calls:
            return (
                PolicyDecision(
                    outcome="RUN_BUDGET_DENIED",
                    status_code=429,
                    block_reason="agent_run_calls_exceeded",
                    rate_limit_remaining=rl_rem,
                    rate_limit_limit=tier_cfg.rpm_limit,
                ),
                state,
            )
        if (
            lb.max_run_tokens > 0
            and run_state.tokens + ctx.input_tokens > lb.max_run_tokens
        ):
            return (
                PolicyDecision(
                    outcome="RUN_BUDGET_DENIED",
                    status_code=429,
                    block_reason="agent_run_tokens_exceeded",
                    rate_limit_remaining=rl_rem,
                    rate_limit_limit=tier_cfg.rpm_limit,
                ),
                state,
            )
        if (
            lb.max_run_usd_micro > 0
            and run_state.cost_usd_micro + ctx.actual_cost_usd_micro
            > lb.max_run_usd_micro
        ):
            return (
                PolicyDecision(
                    outcome="RUN_BUDGET_DENIED",
                    status_code=429,
                    block_reason="agent_run_usd_exceeded",
                    rate_limit_remaining=rl_rem,
                    rate_limit_limit=tier_cfg.rpm_limit,
                ),
                state,
            )
        if (
            lb.max_run_duration_ms > 0
            and (now_ms - run_state.started_ms) > lb.max_run_duration_ms
        ):
            return (
                PolicyDecision(
                    outcome="RUN_BUDGET_DENIED",
                    status_code=429,
                    block_reason="agent_run_duration_exceeded",
                    rate_limit_remaining=rl_rem,
                    rate_limit_limit=tier_cfg.rpm_limit,
                ),
                state,
            )
        if ctx.fingerprint:
            run_state.fingerprints.append(ctx.fingerprint)
            while len(run_state.fingerprints) > lb.window_size:
                run_state.fingerprints.popleft()
            repeats = sum(1 for fp in run_state.fingerprints if fp == ctx.fingerprint)
            if repeats >= lb.repeat_threshold:
                run_state.breaker_state = "OPEN"
                run_state.opened_at_ms = now_ms
                return (
                    PolicyDecision(
                        outcome="LOOP_TRIPPED",
                        status_code=409,
                        block_reason="agent_loop_detected",
                        rate_limit_remaining=rl_rem,
                        rate_limit_limit=tier_cfg.rpm_limit,
                    ),
                    state,
                )

    # 5. Semantic cache lookup
    cache_decision: Literal["HIT", "MISS", "BYPASS"] = (
        "BYPASS" if ctx.bypass_cache else "MISS"
    )
    if (
        policy.cache.enabled
        and not ctx.bypass_cache
        and ctx.cache_eligible
        and ctx.temperature <= policy.cache.max_temperature
        and ctx.cache_similarity >= policy.cache.similarity_threshold
    ):
        return (
            PolicyDecision(
                outcome="CACHE_HIT",
                status_code=200,
                rate_limit_remaining=rl_rem,
                rate_limit_limit=tier_cfg.rpm_limit,
                cache_decision="HIT",
            ),
            state,
        )

    # 6. Budget reserve + settle
    eff_limit = (
        ctx.budget_limit_override
        if ctx.budget_limit_override is not None
        else tier_cfg.budget_limit
    )
    budget_rem: int | None = None
    if eff_limit is not None:
        bucket = state.budgets.setdefault(
            ctx.subject, BudgetBucketState(limit=eff_limit)
        )
        bucket.limit = eff_limit
        ok, rem = evaluate_budget_reserve(
            bucket,
            req_id=ctx.request_id,
            amount=ctx.reserve_amount,
            now_ms=now_ms,
            ttl_ms=reservation_ttl_ms,
        )
        if not ok:
            return (
                PolicyDecision(
                    outcome="BUDGET_DENIED",
                    status_code=402,
                    block_reason="budget_exceeded",
                    rate_limit_remaining=rl_rem,
                    rate_limit_limit=tier_cfg.rpm_limit,
                    budget_remaining=rem,
                    cache_decision=cache_decision,
                ),
                state,
            )
        if auto_settle:
            evaluate_budget_reconcile(
                bucket,
                req_id=ctx.request_id,
                actual_amount=ctx.actual_amount,
            )
            budget_rem = bucket.limit - bucket.spent - bucket.reserved
        else:
            budget_rem = rem

    # Record run consumption if allowed
    if lb.enabled and ctx.run_id and ctx.run_id in state.runs:
        rs = state.runs[ctx.run_id]
        rs.calls += 1
        rs.tokens += ctx.input_tokens + ctx.max_output_tokens
        rs.cost_usd_micro += ctx.actual_cost_usd_micro
        if rs.breaker_state == "HALF_OPEN":
            rs.breaker_state = "CLOSED"

    return (
        PolicyDecision(
            outcome="ALLOWED",
            status_code=200,
            rate_limit_remaining=rl_rem,
            rate_limit_limit=tier_cfg.rpm_limit,
            budget_remaining=budget_rem,
            cache_decision=cache_decision,
        ),
        state,
    )
