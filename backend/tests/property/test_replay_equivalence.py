"""Property tests verifying pure policy engine matches Redis Lua scripts identically."""

from __future__ import annotations

from collections import deque

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis.asyncio import Redis

from app.core.budget import BudgetManager
from app.core.rate_limiter import SlidingWindowLogLimiter
from app.core.redis_client import LuaScriptRegistry
from app.policy.engine import (
    BudgetBucketState,
    evaluate_budget_reconcile,
    evaluate_budget_reserve,
    evaluate_sliding_window_log,
)


@pytest.mark.asyncio
@settings(
    max_examples=15,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    limit=st.integers(min_value=1, max_value=10),
    amounts=st.lists(st.integers(min_value=50, max_value=300), min_size=5, max_size=20),
)
async def test_property_simulator_matches_lua_budget_and_rate_limit(
    test_redis_url: str,
    limit: int,
    amounts: list[int],
) -> None:
    client = Redis.from_url(test_redis_url, decode_responses=True)
    try:
        await client.flushdb()
        registry = LuaScriptRegistry(client)
        await registry.load_all()
        limiter = SlidingWindowLogLimiter(registry)
        bm = BudgetManager(client, registry)

        budget_cap = 1500
        await bm.set_limit("sim_eq", "2026-12-17", budget_cap)
        bucket = BudgetBucketState(limit=budget_cap)
        rl_log: deque[int] = deque()

        for idx, amt in enumerate(amounts):
            req_id = f"eq_req_{idx}"
            lua_rl = await limiter.check(
                tier="pro",
                identifier="sim_eq",
                limit=limit,
                window_ms=60_000,
                request_id=req_id,
            )
            sim_rl_ok, sim_rl_rem, _ = evaluate_sliding_window_log(
                rl_log,
                now_ms=lua_rl.now_ms,
                window_ms=60_000,
                limit=limit,
            )
            assert sim_rl_ok == lua_rl.allowed
            assert sim_rl_rem == lua_rl.remaining

            if not lua_rl.allowed:
                continue

            lua_resv = await bm.reserve(
                subject="sim_eq",
                period_id="2026-12-17",
                req_id=req_id,
                amount=amt,
                ttl_ms=60_000,
            )
            sim_resv_ok, sim_resv_rem = evaluate_budget_reserve(
                bucket,
                req_id=req_id,
                amount=amt,
                now_ms=lua_rl.now_ms,
                ttl_ms=60_000,
            )
            assert sim_resv_ok == lua_resv.allowed
            assert sim_resv_rem == lua_resv.remaining

            if lua_resv.allowed:
                actual = amt // 2
                lua_rec = await bm.reconcile(
                    subject="sim_eq",
                    period_id="2026-12-17",
                    req_id=req_id,
                    actual_amount=actual,
                )
                sim_rec_status, sim_rec_delta = evaluate_budget_reconcile(
                    bucket,
                    req_id=req_id,
                    actual_amount=actual,
                )
                assert sim_rec_status == lua_rec.status
                assert sim_rec_delta == lua_rec.delta
    finally:
        await client.flushdb()
        await client.aclose()
