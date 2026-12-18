"""Hypothesis property tests verifying budget invariants I1, I2, and I4 on real Redis Lua."""

from __future__ import annotations

import asyncio
from typing import Literal

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis.asyncio import Redis

from app.core.budget import BudgetManager
from app.core.redis_client import LuaScriptRegistry

OpType = Literal["reserve", "extend", "reconcile", "dup_reconcile", "wait_expire"]


@st.composite
def budget_ops(draw: st.DrawFn) -> tuple[int, list[tuple[OpType, int, int]]]:
    limit = draw(st.integers(min_value=100, max_value=5000))
    n_ops = draw(st.integers(min_value=5, max_value=35))
    ops: list[tuple[OpType, int, int]] = []
    for _ in range(n_ops):
        kind = draw(
            st.sampled_from(
                ["reserve", "extend", "reconcile", "dup_reconcile", "wait_expire"]
            )
        )
        req_idx = draw(st.integers(min_value=0, max_value=7))
        amount = draw(st.integers(min_value=10, max_value=800))
        ops.append((kind, req_idx, amount))
    return limit, ops


@pytest.mark.asyncio
@settings(
    max_examples=25,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(data=budget_ops())
async def test_property_budget_invariants_i1_i2_i4(
    test_redis_url: str,
    data: tuple[int, list[tuple[OpType, int, int]]],
) -> None:
    client = Redis.from_url(test_redis_url, decode_responses=True)
    try:
        await client.flushdb()
        registry = LuaScriptRegistry(client)
        await registry.load_all()
        bm = BudgetManager(client, registry)

        limit, ops = data
        subject = "prop_key"
        period_id = "2026-12-17"
        await bm.set_limit(subject, period_id, limit)

        active_reserved: dict[str, int] = {}
        settled_reqs: dict[str, int] = {}
        ttl_ms = 60

        for kind, idx, amount in ops:
            req_id = f"req_{idx}"
            if kind == "reserve":
                res = await bm.reserve(
                    subject=subject,
                    period_id=period_id,
                    req_id=req_id,
                    amount=amount,
                    ttl_ms=ttl_ms,
                )
                if res.allowed and req_id not in active_reserved:
                    active_reserved[req_id] = amount
            elif kind == "extend":
                ext = await bm.extend(
                    subject=subject,
                    period_id=period_id,
                    req_id=req_id,
                    extra_amount=amount,
                    ttl_ms=ttl_ms,
                )
                if ext.expired:
                    active_reserved.pop(req_id, None)
                elif ext.allowed and req_id in active_reserved:
                    active_reserved[req_id] += amount
            elif kind == "reconcile":
                if req_id in active_reserved:
                    actual = min(amount, active_reserved[req_id])
                    rec = await bm.reconcile(
                        subject=subject,
                        period_id=period_id,
                        req_id=req_id,
                        actual_amount=actual,
                    )
                    assert rec.status in (1, 2)
                    active_reserved.pop(req_id, None)
                    settled_reqs[req_id] = actual
            elif kind == "dup_reconcile":
                if req_id in settled_reqs:
                    snap_before = await bm.get_snapshot(subject, period_id)
                    rec = await bm.reconcile(
                        subject=subject,
                        period_id=period_id,
                        req_id=req_id,
                        actual_amount=settled_reqs[req_id],
                    )
                    snap_after = await bm.get_snapshot(subject, period_id)
                    # I4: duplicate reconcile is a strict no-op
                    assert rec.status == 3
                    assert snap_after.spent == snap_before.spent
                    assert snap_after.reserved == snap_before.reserved
            elif kind == "wait_expire":
                await asyncio.sleep(0.015)

            # I1: at every single point in time, spent + reserved <= limit
            snap = await bm.get_snapshot(subject, period_id)
            assert snap.limit == limit
            assert snap.spent >= 0
            assert snap.reserved >= 0
            assert snap.spent + snap.reserved <= limit

        # I2: after all active requests settle (or TTLs elapse + reap), reserved == 0
        for req_id in list(active_reserved.keys()):
            await bm.reconcile(
                subject=subject,
                period_id=period_id,
                req_id=req_id,
                actual_amount=0,
            )
        await asyncio.sleep(0.07)
        await bm.reserve(
            subject=subject,
            period_id=period_id,
            req_id="reap_probe",
            amount=0,
            ttl_ms=100,
        )
        await bm.reconcile(
            subject=subject,
            period_id=period_id,
            req_id="reap_probe",
            actual_amount=0,
        )
        final_snap = await bm.get_snapshot(subject, period_id)
        assert final_snap.reserved == 0
    finally:
        await client.flushdb()
        await client.aclose()
