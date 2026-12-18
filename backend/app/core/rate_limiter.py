"""Rate limiter abstractions and Redis Lua implementations."""

from __future__ import annotations

import math
import uuid
from dataclasses import dataclass
from typing import Protocol

from app.core.redis_client import LuaScriptRegistry


@dataclass(frozen=True, slots=True)
class RateLimitResult:
    """Outcome of a single rate-limit evaluation."""

    allowed: bool
    limit: int
    remaining: int
    reset_at_s: int
    retry_after_s: int
    now_ms: int


class RateLimiter(Protocol):
    """Common rate limiter interface (shared across algorithms)."""

    async def check(
        self,
        tier: str,
        identifier: str,
        limit: int,
        window_ms: int,
        request_id: str | None = None,
    ) -> RateLimitResult: ...


def _parse_rl_result(raw: list[int], limit: int, window_ms: int) -> RateLimitResult:
    allowed = int(raw[0]) == 1
    remaining = max(0, int(raw[1]))
    retry_ms = max(0, int(raw[2]))
    now_ms = int(raw[3])
    retry_after_s = max(1, math.ceil(retry_ms / 1000)) if not allowed else 0
    reset_ms = now_ms + (retry_ms if not allowed else window_ms)
    reset_at_s = math.ceil(reset_ms / 1000)
    return RateLimitResult(
        allowed=allowed,
        limit=limit,
        remaining=remaining,
        reset_at_s=reset_at_s,
        retry_after_s=retry_after_s,
        now_ms=now_ms,
    )


class SlidingWindowLogLimiter:
    """Production sliding-window log rate limiter backed by atomic Redis Lua + TIME."""

    def __init__(self, lua_registry: LuaScriptRegistry) -> None:
        self._lua = lua_registry

    async def check(
        self,
        tier: str,
        identifier: str,
        limit: int,
        window_ms: int,
        request_id: str | None = None,
    ) -> RateLimitResult:
        req_token = request_id or uuid.uuid4().hex
        key = f"rl:{{{tier}:{identifier}}}"
        raw = await self._lua.evalsha(
            "rate_limit_sliding_window",
            keys=[key],
            args=[window_ms, limit, req_token],
        )
        return _parse_rl_result(raw, limit, window_ms)


class SlidingWindowCounterLimiter:
    """Approximate sliding-window counter limiter (for Phase 9 algorithm benchmark)."""

    def __init__(self, lua_registry: LuaScriptRegistry) -> None:
        self._lua = lua_registry

    async def check(
        self,
        tier: str,
        identifier: str,
        limit: int,
        window_ms: int,
        request_id: str | None = None,
    ) -> RateLimitResult:
        key = f"rlc:{{{tier}:{identifier}}}"
        raw = await self._lua.evalsha(
            "rate_limit_sliding_counter",
            keys=[key],
            args=[window_ms, limit],
        )
        return _parse_rl_result(raw, limit, window_ms)


class TokenBucketLimiter:
    """Token bucket limiter (for Phase 9 algorithm benchmark)."""

    def __init__(self, lua_registry: LuaScriptRegistry) -> None:
        self._lua = lua_registry

    async def check(
        self,
        tier: str,
        identifier: str,
        limit: int,
        window_ms: int,
        request_id: str | None = None,
    ) -> RateLimitResult:
        key = f"rltb:{{{tier}:{identifier}}}"
        raw = await self._lua.evalsha(
            "rate_limit_token_bucket",
            keys=[key],
            args=[window_ms, limit],
        )
        return _parse_rl_result(raw, limit, window_ms)
