"""Redis-coordinated provider capacity gate with AIMD reaction to 429s."""

from __future__ import annotations

from dataclasses import dataclass

from redis.asyncio import Redis

from app.core.redis_client import LuaScriptRegistry


@dataclass(frozen=True, slots=True)
class GateAcquireResult:
    admitted: bool
    retry_wait_ms: int
    active_concurrency: int
    effective_limit: int


class ProviderGate:
    """Coordinated RPM, TPM, and concurrency capacity gate per provider."""

    def __init__(self, redis: Redis, lua: LuaScriptRegistry) -> None:
        self._redis = redis
        self._lua = lua

    @staticmethod
    def _keys(provider: str) -> list[str]:
        return [
            f"pgate:rpm:{{{provider}}}",
            f"pgate:tpm:{{{provider}}}",
            f"pgate:conc:{{{provider}}}",
            f"pgate:cfg:{{{provider}}}",
        ]

    async def configure(
        self,
        provider: str,
        *,
        rpm_limit: int = 0,
        tpm_limit: int = 0,
        max_concurrency: int = 0,
        aimd_pct: int = 100,
    ) -> None:
        keys = self._keys(provider)
        await self._redis.hset(  # type: ignore[misc]
            keys[3],
            mapping={
                "rpm_limit": str(rpm_limit),
                "tpm_limit": str(tpm_limit),
                "max_concurrency": str(max_concurrency),
                "aimd_pct": str(aimd_pct),
            },
        )

    async def get_status(self, provider: str) -> dict[str, int]:
        keys = self._keys(provider)
        cfg: dict[str, str] = await self._redis.hgetall(keys[3])  # type: ignore[misc]
        conc = int(await self._redis.hlen(keys[2]))  # type: ignore[misc]
        return {
            "rpm_limit": int(cfg.get("rpm_limit", "0")),
            "tpm_limit": int(cfg.get("tpm_limit", "0")),
            "max_concurrency": int(cfg.get("max_concurrency", "0")),
            "aimd_pct": int(cfg.get("aimd_pct", "100")),
            "active_concurrency": conc,
        }

    async def try_acquire(
        self,
        provider: str,
        *,
        req_id: str,
        tokens_est: int,
        conc_ttl_ms: int = 60_000,
    ) -> GateAcquireResult:
        raw = await self._lua.evalsha(
            "provider_gate",
            keys=self._keys(provider),
            args=["acquire", req_id, tokens_est, conc_ttl_ms],
        )
        admitted = int(raw[0]) == 1
        return GateAcquireResult(
            admitted=admitted,
            retry_wait_ms=0 if admitted else int(raw[1]),
            active_concurrency=int(raw[3]) if admitted else int(raw[2]),
            effective_limit=int(raw[3]),
        )

    async def release(self, provider: str, *, req_id: str) -> None:
        await self._lua.evalsha(
            "provider_gate",
            keys=self._keys(provider),
            args=["release", req_id, 0, 0],
        )

    async def on_provider_429(self, provider: str) -> int:
        raw = await self._lua.evalsha(
            "provider_gate",
            keys=self._keys(provider),
            args=["aimd_429", "", 0, 0],
        )
        return int(raw[1])

    async def on_provider_success(self, provider: str) -> int:
        raw = await self._lua.evalsha(
            "provider_gate",
            keys=self._keys(provider),
            args=["aimd_ok", "", 0, 0],
        )
        return int(raw[1])
