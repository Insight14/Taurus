"""Admin CRUD routes for virtual keys, tiers, budgets, IP bans, and dev token issuer."""

from __future__ import annotations

import json
import uuid
from contextlib import suppress
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, Request, status
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.core.agent_guard import AgentGuardConfig, AgentRunGuard
from app.core.auth import (
    IP_BANS_KEY,
    TIER_CACHE_PREFIX,
    VKEY_CACHE_PREFIX,
    AuthResolver,
    generate_virtual_key,
    issue_jwt,
)
from app.core.budget import BudgetManager
from app.core.fair_queue import FairQueueCoordinator
from app.core.provider_gate import ProviderGate
from app.core.semantic_cache import (
    CalibrationReport,
    SemanticCacheConfig,
    SemanticCacheManager,
)
from app.models.db_models import IpBanDB, TierConfigDB, VirtualKeyDB
from app.models.schemas import (
    AuthTokenRequest,
    BudgetUpdateRequest,
    IpBanCreateRequest,
    IpBanInfo,
    TierSchema,
    TierUpdateRequest,
    VirtualKeyCreateRequest,
    VirtualKeyCreateResponse,
    VirtualKeyInfo,
)

admin_router = APIRouter(prefix="/admin", tags=["admin"])
dev_auth_router = APIRouter(prefix="/auth", tags=["auth"])


async def require_admin(request: Request) -> None:
    """Verify admin API key from X-Admin-Key or Bearer token."""
    settings: Settings = request.app.state.settings
    admin_key = request.headers.get("x-admin-key")
    if not admin_key:
        auth = request.headers.get("authorization", "")
        if auth.lower().startswith("bearer "):
            admin_key = auth.split(None, 1)[1].strip()
    if not admin_key or admin_key != settings.admin_api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid admin credentials",
        )


def _to_tier_schema(row: TierConfigDB) -> TierSchema:
    return TierSchema(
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


def _to_key_info(row: VirtualKeyDB) -> VirtualKeyInfo:
    return VirtualKeyInfo(
        id=row.id,
        key_prefix=row.key_prefix,
        name=row.name,
        tier=row.tier,
        allowed_models=list(row.allowed_models or []),
        budget_unit=row.budget_unit,
        budget_limit=row.budget_limit,
        budget_period=row.budget_period,
        is_active=row.is_active,
        created_at=row.created_at,
    )


@admin_router.post(
    "/keys",
    response_model=VirtualKeyCreateResponse,
    dependencies=[Depends(require_admin)],
)
async def create_virtual_key(
    payload: VirtualKeyCreateRequest,
    request: Request,
) -> VirtualKeyCreateResponse:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    redis: Redis = request.app.state.redis
    raw_key, key_hash, key_prefix = generate_virtual_key()
    key_id = f"key_{uuid.uuid4().hex[:12]}"

    async with session_factory() as session:
        tier_row = await session.get(TierConfigDB, payload.tier)
        if tier_row is None:
            raise HTTPException(
                status_code=404, detail=f"Unknown tier '{payload.tier}'"
            )

        row = VirtualKeyDB(
            id=key_id,
            key_hash=key_hash,
            key_prefix=key_prefix,
            name=payload.name,
            tier=payload.tier,
            allowed_models=payload.allowed_models,
            budget_unit=payload.budget_unit,
            budget_limit=payload.budget_limit,
            budget_period=payload.budget_period,
            is_active=True,
        )
        session.add(row)
        await session.commit()
        await session.refresh(row)

    cache_payload = AuthResolver._serialize_vkey(row)
    with suppress(RedisError):
        await redis.set(f"{VKEY_CACHE_PREFIX}{key_hash}", json.dumps(cache_payload))
        if payload.budget_limit is not None:
            bm: BudgetManager = request.app.state.budget_manager
            period_id = await bm.current_period_id(payload.budget_period)
            await bm.set_limit(key_id, period_id, payload.budget_limit)

    info = _to_key_info(row)
    return VirtualKeyCreateResponse(**info.model_dump(), raw_key=raw_key)


@admin_router.get(
    "/keys",
    response_model=list[VirtualKeyInfo],
    dependencies=[Depends(require_admin)],
)
async def list_virtual_keys(request: Request) -> list[VirtualKeyInfo]:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    async with session_factory() as session:
        rows = (
            await session.scalars(
                select(VirtualKeyDB).order_by(VirtualKeyDB.created_at.desc())
            )
        ).all()
    return [_to_key_info(r) for r in rows]


@admin_router.delete("/keys/{key_id}", dependencies=[Depends(require_admin)])
async def revoke_virtual_key(key_id: str, request: Request) -> dict[str, object]:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    redis: Redis = request.app.state.redis

    async with session_factory() as session:
        row = await session.get(VirtualKeyDB, key_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Key not found")
        row.is_active = False
        row.revoked_at = datetime.now(UTC)
        key_hash = row.key_hash
        await session.commit()

    with suppress(RedisError):
        await redis.delete(f"{VKEY_CACHE_PREFIX}{key_hash}")
    return {"revoked": True, "key_id": key_id}


@admin_router.put(
    "/budgets/{key_id}",
    response_model=VirtualKeyInfo,
    dependencies=[Depends(require_admin)],
)
async def update_key_budget(
    key_id: str,
    payload: BudgetUpdateRequest,
    request: Request,
) -> VirtualKeyInfo:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    redis: Redis = request.app.state.redis

    async with session_factory() as session:
        row = await session.get(VirtualKeyDB, key_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Key not found")
        row.budget_unit = payload.budget_unit
        row.budget_limit = payload.budget_limit
        row.budget_period = payload.budget_period
        await session.commit()
        await session.refresh(row)

    cache_payload = AuthResolver._serialize_vkey(row)
    with suppress(RedisError):
        await redis.set(f"{VKEY_CACHE_PREFIX}{row.key_hash}", json.dumps(cache_payload))
        bm: BudgetManager = request.app.state.budget_manager
        period_id = await bm.current_period_id(payload.budget_period)
        await bm.set_limit(key_id, period_id, payload.budget_limit)
    return _to_key_info(row)


@admin_router.get(
    "/budgets/{key_id}",
    dependencies=[Depends(require_admin)],
)
async def get_key_budget(key_id: str, request: Request) -> dict[str, object]:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    bm: BudgetManager = request.app.state.budget_manager
    async with session_factory() as session:
        row = await session.get(VirtualKeyDB, key_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Key not found")
        tier_row = await session.get(TierConfigDB, row.tier)
    unit = row.budget_unit or (
        tier_row.default_budget_unit if tier_row else "usd_micro"
    )
    period = row.budget_period or "daily"
    period_id = await bm.current_period_id(period)
    snap = await bm.get_snapshot(key_id, period_id)
    limit = snap.limit if snap.limit is not None else row.budget_limit
    remaining = (limit - snap.spent - snap.reserved) if limit is not None else None
    return {
        "key_id": key_id,
        "name": row.name,
        "tier": row.tier,
        "unit": unit,
        "period": period,
        "period_id": period_id,
        "limit": limit,
        "spent": snap.spent,
        "reserved": snap.reserved,
        "remaining": remaining,
    }


@admin_router.get(
    "/budgets",
    dependencies=[Depends(require_admin)],
)
async def list_budgets(request: Request) -> list[dict[str, object]]:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    bm: BudgetManager = request.app.state.budget_manager
    async with session_factory() as session:
        rows = (
            await session.scalars(
                select(VirtualKeyDB).where(VirtualKeyDB.is_active.is_(True))
            )
        ).all()
        tiers = {t.name: t for t in (await session.scalars(select(TierConfigDB))).all()}
    out: list[dict[str, object]] = []
    for row in rows:
        t = tiers.get(row.tier)
        unit = row.budget_unit or (t.default_budget_unit if t else "usd_micro")
        period = row.budget_period or "daily"
        period_id = await bm.current_period_id(period)
        snap = await bm.get_snapshot(row.id, period_id)
        limit = snap.limit
        if limit is None:
            limit = (
                row.budget_limit
                if row.budget_limit is not None
                else (t.default_budget_limit if t else None)
            )
        remaining = (limit - snap.spent - snap.reserved) if limit is not None else None
        out.append(
            {
                "key_id": row.id,
                "name": row.name,
                "tier": row.tier,
                "unit": unit,
                "period": period,
                "period_id": period_id,
                "limit": limit,
                "spent": snap.spent,
                "reserved": snap.reserved,
                "remaining": remaining,
            }
        )
    return out


@admin_router.get(
    "/tiers",
    response_model=list[TierSchema],
    dependencies=[Depends(require_admin)],
)
async def list_tiers(request: Request) -> list[TierSchema]:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    async with session_factory() as session:
        rows = (
            await session.scalars(select(TierConfigDB).order_by(TierConfigDB.name))
        ).all()
    return [_to_tier_schema(r) for r in rows]


@admin_router.put(
    "/tiers/{tier_name}",
    response_model=TierSchema,
    dependencies=[Depends(require_admin)],
)
async def update_tier(
    tier_name: str,
    payload: TierUpdateRequest,
    request: Request,
) -> TierSchema:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    redis: Redis = request.app.state.redis

    async with session_factory() as session:
        row = await session.get(TierConfigDB, tier_name)
        if row is None:
            raise HTTPException(status_code=404, detail=f"Tier '{tier_name}' not found")
        updates = payload.model_dump(exclude_none=True)
        for field, value in updates.items():
            setattr(row, field, value)
        await session.commit()
        await session.refresh(row)

    schema = _to_tier_schema(row)
    with suppress(RedisError):
        await redis.set(f"{TIER_CACHE_PREFIX}{tier_name}", schema.model_dump_json())
    return schema


@admin_router.get(
    "/bans",
    response_model=list[IpBanInfo],
    dependencies=[Depends(require_admin)],
)
async def list_bans(request: Request) -> list[IpBanInfo]:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    async with session_factory() as session:
        rows = (
            await session.scalars(select(IpBanDB).order_by(IpBanDB.created_at.desc()))
        ).all()
    return [IpBanInfo(ip=r.ip, reason=r.reason, created_at=r.created_at) for r in rows]


@admin_router.post(
    "/bans",
    response_model=IpBanInfo,
    dependencies=[Depends(require_admin)],
)
async def add_ban(payload: IpBanCreateRequest, request: Request) -> IpBanInfo:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    redis: Redis = request.app.state.redis

    async with session_factory() as session:
        row = await session.get(IpBanDB, payload.ip)
        if row is None:
            row = IpBanDB(ip=payload.ip, reason=payload.reason)
            session.add(row)
        else:
            row.reason = payload.reason
        await session.commit()
        await session.refresh(row)

    with suppress(RedisError):
        await redis.sadd(IP_BANS_KEY, payload.ip)  # type: ignore[misc]
    return IpBanInfo(ip=row.ip, reason=row.reason, created_at=row.created_at)


@admin_router.delete("/bans/{ip}", dependencies=[Depends(require_admin)])
async def remove_ban(ip: str, request: Request) -> dict[str, object]:
    session_factory: async_sessionmaker[AsyncSession] = (
        request.app.state.session_factory
    )
    redis: Redis = request.app.state.redis

    async with session_factory() as session:
        row = await session.get(IpBanDB, ip)
        if row is None:
            raise HTTPException(status_code=404, detail="IP ban not found")
        await session.delete(row)
        await session.commit()

    with suppress(RedisError):
        await redis.srem(IP_BANS_KEY, ip)  # type: ignore[misc]
    return {"removed": True, "ip": ip}


class ProviderGateUpdateRequest(BaseModel):
    rpm_limit: int = Field(default=0, ge=0)
    tpm_limit: int = Field(default=0, ge=0)
    max_concurrency: int = Field(default=0, ge=0)
    aimd_pct: int = Field(default=100, ge=10, le=100)


@admin_router.put("/provider-gate/{provider}", dependencies=[Depends(require_admin)])
async def configure_provider_gate(
    provider: str,
    payload: ProviderGateUpdateRequest,
    request: Request,
) -> dict[str, int | str]:
    gate: ProviderGate = request.app.state.provider_gate
    await gate.configure(
        provider,
        rpm_limit=payload.rpm_limit,
        tpm_limit=payload.tpm_limit,
        max_concurrency=payload.max_concurrency,
        aimd_pct=payload.aimd_pct,
    )
    status_dict = await gate.get_status(provider)
    return {"provider": provider, **status_dict}


@admin_router.get("/queue-stats", dependencies=[Depends(require_admin)])
async def get_queue_stats(request: Request) -> dict[str, object]:
    fq: FairQueueCoordinator = request.app.state.fair_queue
    return await fq.get_stats()


@admin_router.get(
    "/agent-guard",
    response_model=AgentGuardConfig,
    dependencies=[Depends(require_admin)],
)
async def get_agent_guard_config(request: Request) -> AgentGuardConfig:
    guard: AgentRunGuard = request.app.state.agent_guard
    return guard.config


@admin_router.put(
    "/agent-guard",
    response_model=AgentGuardConfig,
    dependencies=[Depends(require_admin)],
)
async def update_agent_guard_config(
    payload: AgentGuardConfig,
    request: Request,
) -> AgentGuardConfig:
    guard: AgentRunGuard = request.app.state.agent_guard
    guard.config = payload
    return guard.config


@admin_router.get("/agent-runs", dependencies=[Depends(require_admin)])
async def list_agent_runs(request: Request) -> list[dict[str, object]]:
    guard: AgentRunGuard = request.app.state.agent_guard
    return await guard.list_runs()


@admin_router.post("/agent-runs/{run_id}/reset", dependencies=[Depends(require_admin)])
async def reset_agent_run(run_id: str, request: Request) -> dict[str, object]:
    guard: AgentRunGuard = request.app.state.agent_guard
    await guard.reset_run(run_id)
    return {"reset": True, "run_id": run_id}


@admin_router.get("/cache/quality", dependencies=[Depends(require_admin)])
async def get_cache_quality(request: Request) -> dict[str, object]:
    cache: SemanticCacheManager = request.app.state.semantic_cache
    return await cache.get_quality_stats()


@admin_router.put(
    "/cache/config",
    response_model=SemanticCacheConfig,
    dependencies=[Depends(require_admin)],
)
async def update_cache_config(
    payload: SemanticCacheConfig,
    request: Request,
) -> SemanticCacheConfig:
    cache: SemanticCacheManager = request.app.state.semantic_cache
    cache.config = payload
    return cache.config


@admin_router.post(
    "/cache/calibrate",
    response_model=CalibrationReport,
    dependencies=[Depends(require_admin)],
)
async def calibrate_cache(
    request: Request,
    auto_apply: bool = False,
) -> CalibrationReport:
    cache: SemanticCacheManager = request.app.state.semantic_cache
    return await cache.run_calibration(auto_apply=auto_apply)


@admin_router.post("/cache/approve", dependencies=[Depends(require_admin)])
async def approve_cache_threshold(request: Request) -> dict[str, object]:
    cache: SemanticCacheManager = request.app.state.semantic_cache
    applied = cache.approve_recommended_threshold()
    return {
        "applied": applied is not None,
        "similarity_threshold": cache.config.similarity_threshold,
    }


@dev_auth_router.post("/token")
async def dev_issue_token(
    payload: AuthTokenRequest, request: Request
) -> dict[str, str]:
    """Dev-only JWT issuer endpoint (only mounted when ENV=dev)."""
    settings: Settings = request.app.state.settings
    if settings.env != "dev":
        raise HTTPException(status_code=404, detail="Not found")
    token = issue_jwt(
        sub=payload.sub,
        tier=payload.tier,
        secret=settings.jwt_secret,
        algorithm=settings.jwt_algorithm,
        expires_in_s=payload.expires_in_s,
    )
    return {"access_token": token, "token_type": "bearer"}
