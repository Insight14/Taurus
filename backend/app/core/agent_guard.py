"""Per-run agent budgets, fingerprinting, and Redis-backed circuit breaker."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, Field
from redis.asyncio import Redis

from app.core.redis_client import LuaScriptRegistry

BreakerState = Literal["CLOSED", "OPEN", "HALF_OPEN"]
_STATE_NUM_MAP: dict[int, BreakerState] = {0: "CLOSED", 1: "OPEN", 2: "HALF_OPEN"}

_CODE_INFO: dict[int, tuple[int, str, str]] = {
    1: (409, "agent_loop_detected", "Breaker is OPEN due to repeated loop fingerprint"),
    2: (
        409,
        "agent_loop_detected",
        "Repeated request fingerprint tripped loop breaker",
    ),
    3: (429, "agent_run_budget_exceeded", "max_run_calls exceeded for run"),
    4: (429, "agent_run_budget_exceeded", "max_run_tokens exceeded for run"),
    5: (429, "agent_run_budget_exceeded", "max_run_usd_micro exceeded for run"),
    6: (429, "agent_run_budget_exceeded", "max_run_duration_ms exceeded for run"),
    7: (
        429,
        "agent_run_budget_exceeded",
        "max_spend_velocity_usd_micro_per_min exceeded for run",
    ),
    8: (
        409,
        "agent_loop_detected",
        "Breaker is HALF_OPEN with probe already in flight",
    ),
}


class AgentGuardConfig(BaseModel):
    enabled: bool = True
    window_size: int = Field(default=10, ge=1)
    repeat_threshold: int = Field(default=3, ge=0)
    cooldown_ms: int = Field(default=30_000, ge=100)
    max_run_calls: int = Field(default=0, ge=0)
    max_run_tokens: int = Field(default=0, ge=0)
    max_run_usd_micro: int = Field(default=0, ge=0)
    max_run_duration_ms: int = Field(default=0, ge=0)
    max_spend_velocity_usd_micro_per_min: int = Field(default=0, ge=0)
    ttl_s: int = Field(default=3600, ge=60)


@dataclass(frozen=True, slots=True)
class AgentCheckResult:
    allowed: bool
    breaker_state: BreakerState
    status_code: int = 200
    error_code: str = ""
    limit_tripped: str = ""


def extract_run_id(headers: dict[str, str], body: dict[str, Any]) -> str | None:
    """Extract run ID from X-Taurus-Run-Id header or metadata.run_id."""
    for k, v in headers.items():
        if k.lower() == "x-taurus-run-id" and v.strip():
            return v.strip()
    meta = body.get("metadata")
    if isinstance(meta, dict):
        rid = meta.get("run_id")
        if isinstance(rid, str) and rid.strip():
            return rid.strip()
    return None


def compute_request_fingerprint(body: dict[str, Any]) -> str:
    """Compute normalized SHA-256 fingerprint of last user/tool message + tool calls."""
    messages = body.get("messages") or []
    relevant: dict[str, Any] = {"role": "", "content": "", "tool_calls": None}
    for msg in reversed(messages):
        if isinstance(msg, dict) and msg.get("role") in ("user", "tool"):
            content = msg.get("content", "")
            if isinstance(content, str):
                content = " ".join(content.strip().lower().split())
            relevant = {
                "role": msg.get("role"),
                "content": content,
                "name": msg.get("name"),
                "tool_calls": msg.get("tool_calls"),
            }
            break
    # Also include assistant tool_calls from last assistant turn if present
    assistant_tools: list[Any] = []
    for msg in reversed(messages):
        if (
            isinstance(msg, dict)
            and msg.get("role") == "assistant"
            and msg.get("tool_calls")
        ):
            assistant_tools = list(msg.get("tool_calls") or [])
            break
    payload = json.dumps(
        {
            "last": relevant,
            "assistant_tool_calls": assistant_tools,
            "model": body.get("model", ""),
        },
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


class AgentRunGuard:
    """Atomic Redis-backed per-run budget & loop breaker."""

    def __init__(
        self,
        redis: Redis,
        lua: LuaScriptRegistry,
        config: AgentGuardConfig | None = None,
    ) -> None:
        self._redis = redis
        self._lua = lua
        self.config = config or AgentGuardConfig()

    @staticmethod
    def _keys(run_id: str) -> list[str]:
        return [
            f"run:{{{run_id}}}",
            f"run_fps:{{{run_id}}}",
            f"run_vel:{{{run_id}}}",
        ]

    async def check_and_enter(
        self,
        *,
        run_id: str,
        req_id: str,
        fingerprint: str,
        est_tokens: int,
        est_cost_micro: int,
    ) -> AgentCheckResult:
        if not self.config.enabled:
            return AgentCheckResult(allowed=True, breaker_state="CLOSED")

        cfg = self.config
        raw = await self._lua.evalsha(
            "agent_guard",
            keys=self._keys(run_id),
            args=[
                "check",
                req_id,
                fingerprint,
                est_tokens,
                est_cost_micro,
                cfg.window_size,
                cfg.repeat_threshold,
                cfg.cooldown_ms,
                cfg.max_run_calls,
                cfg.max_run_tokens,
                cfg.max_run_usd_micro,
                cfg.max_run_duration_ms,
                cfg.max_spend_velocity_usd_micro_per_min,
                cfg.ttl_s,
            ],
        )
        ok = int(raw[0]) == 1
        if ok:
            state = _STATE_NUM_MAP.get(int(raw[1]), "CLOSED")
            return AgentCheckResult(allowed=True, breaker_state=state)

        code_num = int(raw[1])
        state = _STATE_NUM_MAP.get(int(raw[2]), "OPEN")
        status_code, err_code, reason = _CODE_INFO.get(
            code_num,
            (409, "agent_loop_detected", "Agent guard tripped"),
        )
        return AgentCheckResult(
            allowed=False,
            breaker_state=state,
            status_code=status_code,
            error_code=err_code,
            limit_tripped=reason,
        )

    async def settle_run(
        self,
        *,
        run_id: str,
        req_id: str,
        actual_tokens: int,
        actual_cost_micro: int,
    ) -> None:
        if not self.config.enabled:
            return
        await self._lua.evalsha(
            "agent_guard",
            keys=self._keys(run_id),
            args=[
                "settle",
                actual_tokens,
                actual_cost_micro,
                req_id,
                self.config.ttl_s,
            ],
        )

    async def reset_run(self, run_id: str) -> None:
        await self._lua.evalsha(
            "agent_guard",
            keys=self._keys(run_id),
            args=["reset"],
        )

    async def list_runs(self) -> list[dict[str, object]]:
        keys: list[str] = []
        async for key in self._redis.scan_iter(match="run:{*}", count=200):
            keys.append(str(key))
        runs: list[dict[str, object]] = []
        for key in sorted(keys):
            raw: dict[str, str] = await self._redis.hgetall(key)  # type: ignore[misc]
            if not raw:
                continue
            run_id = key[5:-1] if key.startswith("run:{") and key.endswith("}") else key
            runs.append(
                {
                    "run_id": run_id,
                    "calls": int(raw.get("calls", "0")),
                    "tokens": int(raw.get("tokens", "0")),
                    "cost_usd_micro": int(raw.get("cost_usd_micro", "0")),
                    "breaker_state": raw.get("breaker_state", "CLOSED"),
                    "trips": int(raw.get("trips", "0")),
                    "trip_reason": raw.get("trip_reason", ""),
                    "started_ms": int(raw.get("started_ms", "0")),
                }
            )
        return runs
