"""Virtual key hashing, JWT verification, Redis-cached identity/tier resolution, and IP bans."""

from __future__ import annotations

import hashlib
import json
import secrets
import time
from contextlib import suppress
from typing import Any

import jwt
from fastapi import Request
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.core.db import DEFAULT_TIERS
from app.core.security import extract_client_ip
from app.models.db_models import IpBanDB, TierConfigDB, VirtualKeyDB
from app.models.schemas import BudgetPeriod, BudgetUnit, CallerIdentity, TierSchema

VKEY_CACHE_PREFIX = "vkey:"
TIER_CACHE_PREFIX = "tier:"
IP_BANS_KEY = "taurus:ip_bans"

_DEFAULT_TIER_MAP: dict[str, TierSchema] = {t.name: t for t in DEFAULT_TIERS}


def hash_virtual_key(raw_key: str) -> str:
    """Return SHA-256 hex digest of a raw virtual key."""
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def generate_virtual_key() -> tuple[str, str, str]:
    """Generate (raw_key, key_hash, key_prefix) for a new sk-taurus-* key."""
    token = secrets.token_urlsafe(24)
    raw_key = f"sk-taurus-{token}"
    key_hash = hash_virtual_key(raw_key)
    key_prefix = raw_key[:16]
    return raw_key, key_hash, key_prefix


def issue_jwt(
    *,
    sub: str,
    tier: str,
    secret: str,
    algorithm: str = "HS256",
    expires_in_s: int = 3600,
) -> str:
    """Issue a signed JWT (dev /auth/token endpoint)."""
    now = int(time.time())
    payload = {
        "sub": sub,
        "tier": tier,
        "iat": now,
        "exp": now + expires_in_s,
    }
    return str(jwt.encode(payload, secret, algorithm=algorithm))


def verify_jwt(token: str, *, secret: str, pinned_algorithm: str) -> dict[str, Any]:
    """Verify JWT with strict algorithm pinning (rejects alg=none and alg confusion)."""
    header = jwt.get_unverified_header(token)
    alg = header.get("alg")
    if not alg or str(alg).lower() == "none" or alg != pinned_algorithm:
        raise jwt.InvalidAlgorithmError(
            f"Rejected JWT algorithm '{alg}'; expected '{pinned_algorithm}'"
        )
    decoded = jwt.decode(
        token,
        secret,
        algorithms=[pinned_algorithm],
        options={"require": ["sub", "exp"]},
    )
    return dict(decoded)


class AuthError(Exception):
    """Raised when caller authentication fails."""

    def __init__(self, message: str, code: str = "unauthorized") -> None:
        super().__init__(message)
        self.message = message
        self.code = code


class AuthResolver:
    """Resolves caller identity, tier config, and IP bans via Redis cache + Postgres fallback."""

    def __init__(
        self,
        *,
        redis: Redis,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
    ) -> None:
        self._redis = redis
        self._session_factory = session_factory
        self._settings = settings

    async def sync_cache_from_db(self) -> None:
        """Warm Redis caches for tiers, active keys, and IP bans from Postgres."""
        async with self._session_factory() as session:
            tiers = (await session.scalars(select(TierConfigDB))).all()
            keys = (
                await session.scalars(
                    select(VirtualKeyDB).where(VirtualKeyDB.is_active.is_(True))
                )
            ).all()
            bans = (await session.scalars(select(IpBanDB.ip))).all()

        with suppress(RedisError):
            pipe = self._redis.pipeline()
            for t in tiers:
                schema = TierSchema(
                    name=t.name,
                    rpm_limit=t.rpm_limit,
                    window_ms=t.window_ms,
                    default_budget_unit=t.default_budget_unit,
                    default_budget_limit=t.default_budget_limit,
                    allowed_models=list(t.allowed_models or []),
                    queue_weight=t.queue_weight,
                    max_queue_wait_ms=t.max_queue_wait_ms,
                    reservation_mode=t.reservation_mode,
                    fail_open_rate_limit=t.fail_open_rate_limit,
                )
                pipe.set(f"{TIER_CACHE_PREFIX}{t.name}", schema.model_dump_json())

            for k in keys:
                payload = self._serialize_vkey(k)
                pipe.set(f"{VKEY_CACHE_PREFIX}{k.key_hash}", json.dumps(payload))

            pipe.delete(IP_BANS_KEY)
            if bans:
                pipe.sadd(IP_BANS_KEY, *bans)
            await pipe.execute()

    @staticmethod
    def _serialize_vkey(k: VirtualKeyDB) -> dict[str, Any]:
        return {
            "key_id": k.id,
            "tier": k.tier,
            "allowed_models": list(k.allowed_models or []),
            "budget_unit": k.budget_unit,
            "budget_limit": k.budget_limit,
            "budget_period": k.budget_period,
            "is_active": k.is_active,
        }

    async def is_ip_banned(self, ip: str) -> bool:
        try:
            return bool(await self._redis.sismember(IP_BANS_KEY, ip))  # type: ignore[misc]
        except RedisError:
            async with self._session_factory() as session:
                row = await session.get(IpBanDB, ip)
                return row is not None

    async def resolve_tier(self, tier_name: str) -> TierSchema:
        cache_key = f"{TIER_CACHE_PREFIX}{tier_name}"
        with suppress(RedisError):
            cached = await self._redis.get(cache_key)
            if cached:
                return TierSchema.model_validate_json(cached)

        async with self._session_factory() as session:
            row = await session.get(TierConfigDB, tier_name)
            if row is not None:
                schema = TierSchema(
                    name=row.name,
                    rpm_limit=row.rpm_limit,
                    window_ms=row.window_ms,
                    default_budget_unit=row.default_budget_unit,
                    default_budget_limit=row.default_budget_limit,
                    allowed_models=list(row.allowed_models or []),
                    queue_weight=row.queue_weight,
                    max_queue_wait_ms=row.max_queue_wait_ms,
                    reservation_mode=row.reservation_mode,
                    fail_open_rate_limit=row.fail_open_rate_limit,
                )
                with suppress(RedisError):
                    await self._redis.set(cache_key, schema.model_dump_json())
                return schema

        return _DEFAULT_TIER_MAP.get(tier_name, _DEFAULT_TIER_MAP["anonymous"])

    async def _lookup_virtual_key(self, raw_key: str) -> dict[str, Any] | None:
        key_hash = hash_virtual_key(raw_key)
        cache_key = f"{VKEY_CACHE_PREFIX}{key_hash}"
        with suppress(RedisError):
            cached = await self._redis.get(cache_key)
            if cached:
                data: dict[str, Any] = json.loads(cached)
                if data.get("is_active", False):
                    return data
                return None

        async with self._session_factory() as session:
            row = await session.scalar(
                select(VirtualKeyDB).where(VirtualKeyDB.key_hash == key_hash)
            )
            if row is None or not row.is_active:
                return None
            payload = self._serialize_vkey(row)
            with suppress(RedisError):
                await self._redis.set(cache_key, json.dumps(payload))
            return payload

    async def resolve_caller(self, request: Request) -> CallerIdentity:
        """Identify caller from Authorization Bearer (sk-taurus-* or JWT) or client IP."""
        client_ip = extract_client_ip(request, self._settings.trusted_proxies)
        auth_header = request.headers.get("authorization")
        if not auth_header:
            return CallerIdentity(
                subject=client_ip,
                tier="anonymous",
                auth_type="anonymous",
                client_ip=client_ip,
            )

        parts = auth_header.split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            raise AuthError("Invalid Authorization header format")
        token = parts[1].strip()
        if not token:
            raise AuthError("Empty bearer token")

        if token.startswith("sk-taurus-"):
            key_data = await self._lookup_virtual_key(token)
            if key_data is None:
                raise AuthError("Invalid or revoked virtual API key")
            b_unit: BudgetUnit | None = key_data.get("budget_unit")
            b_period: BudgetPeriod = key_data.get("budget_period") or "daily"
            return CallerIdentity(
                subject=str(key_data["key_id"]),
                tier=str(key_data["tier"]),
                auth_type="virtual_key",
                client_ip=client_ip,
                key_id=str(key_data["key_id"]),
                allowed_models=list(key_data.get("allowed_models") or []),
                budget_unit=b_unit,
                budget_limit=key_data.get("budget_limit"),
                budget_period=b_period,
            )

        # Otherwise treat as JWT
        try:
            claims = verify_jwt(
                token,
                secret=self._settings.jwt_secret,
                pinned_algorithm=self._settings.jwt_algorithm,
            )
        except jwt.PyJWTError as exc:
            raise AuthError(f"Invalid JWT: {exc}") from exc

        sub = str(claims.get("sub", ""))
        tier = str(claims.get("tier", "free"))
        if not sub:
            raise AuthError("JWT missing 'sub' claim")
        return CallerIdentity(
            subject=f"jwt:{sub}",
            tier=tier,
            auth_type="jwt",
            client_ip=client_ip,
        )
