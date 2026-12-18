"""Atomic budget reservation, incremental extension, and reconciliation via Redis Lua."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime

from redis.asyncio import Redis

from app.core.redis_client import LuaScriptRegistry
from app.core.tokens import PricingTable, compute_budget_amount


@dataclass(frozen=True, slots=True)
class ReserveResult:
    allowed: bool
    remaining: int
    no_budget_configured: bool = False


@dataclass(frozen=True, slots=True)
class ExtendResult:
    allowed: bool
    remaining: int
    expired: bool = False


@dataclass(frozen=True, slots=True)
class ReconcileResult:
    status: int  # 1=settled, 2=late_settle, 3=duplicate_noop
    delta: int  # positive=refunded, negative=overage


@dataclass(frozen=True, slots=True)
class BudgetSnapshot:
    limit: int | None
    spent: int
    reserved: int

    @property
    def remaining(self) -> int | None:
        if self.limit is None:
            return None
        return self.limit - self.spent - self.reserved


@dataclass
class StreamBudgetContext:
    """Mutable per-request state tracked across stream metering and reconciliation."""

    manager: BudgetManager
    subject: str
    period_id: str
    request_id: str
    unit: str
    model: str
    pricing_table: PricingTable
    reservation_mode: str  # worst_case | incremental
    input_est_tokens: int
    raw_input_tokens: int
    max_output_tokens: int
    reserved_output_tokens: int
    reserved_amount: int
    chunk_tokens: int
    ttl_ms: int
    remaining_after_reserve: int
    reconciled: bool = False
    terminated_mid_stream: bool = False
    emitted_output_tokens: int = 0
    actual_cost_amount: int = 0
    final_usage_in: int = 0
    final_usage_out: int = 0
    final_usage_cached: int = 0
    reconcile_result: ReconcileResult | None = field(default=None)


class BudgetManager:
    """Manages Redis-backed atomic budget keys and Lua transitions."""

    def __init__(self, redis: Redis, lua: LuaScriptRegistry) -> None:
        self._redis = redis
        self._lua = lua

    @staticmethod
    def budget_keys(subject: str, period_id: str) -> tuple[str, str, str, str]:
        """Return cluster-safe hash-tagged keys sharing `{subject}`."""
        return (
            f"budget:{{{subject}}}:{period_id}",
            f"resv:{{{subject}}}",
            f"resv_exp:{{{subject}}}",
            f"settled:{{{subject}}}",
        )

    async def current_period_id(self, period: str = "daily") -> str:
        """Compute period ID from Redis server TIME (never gateway wall clock)."""
        sec, _usec = await self._redis.time()
        dt = datetime.fromtimestamp(int(sec), tz=UTC)
        if period == "monthly":
            return dt.strftime("%Y-%m")
        return dt.strftime("%Y-%m-%d")

    async def ensure_limit(self, subject: str, period_id: str, limit: int) -> None:
        """Initialize budget limit in Redis if not yet present."""
        b_key, _, _, _ = self.budget_keys(subject, period_id)
        await self._redis.hsetnx(b_key, "limit", str(limit))  # type: ignore[misc]

    async def set_limit(self, subject: str, period_id: str, limit: int) -> None:
        """Overwrite budget limit live in Redis (supports admin mid-stream updates)."""
        b_key, _, _, _ = self.budget_keys(subject, period_id)
        await self._redis.hset(b_key, "limit", str(limit))  # type: ignore[misc]

    async def get_snapshot(self, subject: str, period_id: str) -> BudgetSnapshot:
        """Read current {limit, spent, reserved} from Redis."""
        b_key, _, _, _ = self.budget_keys(subject, period_id)
        raw: dict[str, str] = await self._redis.hgetall(b_key)  # type: ignore[misc]
        limit_str = raw.get("limit")
        return BudgetSnapshot(
            limit=int(limit_str) if limit_str is not None else None,
            spent=int(raw.get("spent", "0")),
            reserved=int(raw.get("reserved", "0")),
        )

    async def is_limit_zero(self, subject: str, period_id: str) -> bool:
        """Return True if an admin has lowered the budget limit to <= 0."""
        b_key, _, _, _ = self.budget_keys(subject, period_id)
        val = await self._redis.hget(b_key, "limit")  # type: ignore[misc]
        return val is not None and int(val) <= 0

    async def reserve(
        self,
        *,
        subject: str,
        period_id: str,
        req_id: str,
        amount: int,
        ttl_ms: int,
    ) -> ReserveResult:
        b_key, r_key, e_key, _ = self.budget_keys(subject, period_id)
        raw = await self._lua.evalsha(
            "budget_reserve",
            keys=[b_key, r_key, e_key],
            args=[req_id, amount, ttl_ms],
        )
        code = int(raw[0])
        rem = int(raw[1])
        if code == -1:
            return ReserveResult(allowed=True, remaining=0, no_budget_configured=True)
        return ReserveResult(allowed=(code == 1), remaining=rem)

    async def extend(
        self,
        *,
        subject: str,
        period_id: str,
        req_id: str,
        extra_amount: int,
        ttl_ms: int,
    ) -> ExtendResult:
        b_key, r_key, e_key, _ = self.budget_keys(subject, period_id)
        raw = await self._lua.evalsha(
            "budget_extend",
            keys=[b_key, r_key, e_key],
            args=[req_id, extra_amount, ttl_ms],
        )
        code = int(raw[0])
        rem = int(raw[1])
        if code == -2:
            return ExtendResult(allowed=False, remaining=0, expired=True)
        return ExtendResult(allowed=(code == 1), remaining=rem)

    async def reconcile(
        self,
        *,
        subject: str,
        period_id: str,
        req_id: str,
        actual_amount: int,
        settled_ttl_s: int = 86_400,
    ) -> ReconcileResult:
        b_key, r_key, e_key, s_key = self.budget_keys(subject, period_id)
        raw = await self._lua.evalsha(
            "budget_reconcile",
            keys=[b_key, r_key, e_key, s_key],
            args=[req_id, actual_amount, settled_ttl_s],
        )
        return ReconcileResult(status=int(raw[0]), delta=int(raw[1]))


def compute_incremental_delta_amount(
    *,
    ctx: StreamBudgetContext,
    new_reserved_output_tokens: int,
) -> int:
    """Compute extra budget amount needed to cover new_reserved_output_tokens."""
    new_total = compute_budget_amount(
        unit=ctx.unit,
        pricing_table=ctx.pricing_table,
        model=ctx.model,
        input_tokens=ctx.input_est_tokens,
        output_tokens=new_reserved_output_tokens,
    )
    return max(0, new_total - ctx.reserved_amount)
