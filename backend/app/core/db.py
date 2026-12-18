"""Async PostgreSQL engine, session factory, and default tier seeding."""

from __future__ import annotations

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.models.db_models import Base, TierConfigDB
from app.models.schemas import TierSchema

DEFAULT_TIERS: tuple[TierSchema, ...] = (
    TierSchema(
        name="anonymous",
        rpm_limit=10,
        window_ms=60_000,
        default_budget_unit="usd_micro",
        default_budget_limit=None,
        allowed_models=[],
        queue_weight=1,
        max_queue_wait_ms=2000,
        reservation_mode="worst_case",
        fail_open_rate_limit=False,
    ),
    TierSchema(
        name="free",
        rpm_limit=30,
        window_ms=60_000,
        default_budget_unit="usd_micro",
        default_budget_limit=1_000_000,
        allowed_models=[],
        queue_weight=2,
        max_queue_wait_ms=3000,
        reservation_mode="worst_case",
        fail_open_rate_limit=False,
    ),
    TierSchema(
        name="pro",
        rpm_limit=120,
        window_ms=60_000,
        default_budget_unit="usd_micro",
        default_budget_limit=50_000_000,
        allowed_models=[],
        queue_weight=4,
        max_queue_wait_ms=5000,
        reservation_mode="worst_case",
        fail_open_rate_limit=True,
    ),
    TierSchema(
        name="enterprise",
        rpm_limit=600,
        window_ms=60_000,
        default_budget_unit="usd_micro",
        default_budget_limit=500_000_000,
        allowed_models=[],
        queue_weight=8,
        max_queue_wait_ms=10_000,
        reservation_mode="worst_case",
        fail_open_rate_limit=True,
    ),
)


def create_db_engine(database_url: str) -> AsyncEngine:
    """Create SQLAlchemy async engine."""
    return create_async_engine(database_url, pool_pre_ping=True)


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create async session factory."""
    return async_sessionmaker(engine, expire_on_commit=False)


async def init_db(
    engine: AsyncEngine, session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Create database tables if absent and seed default tiers."""
    async with engine.begin() as conn:
        await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        await conn.run_sync(Base.metadata.create_all)

    async with session_factory() as session:
        existing = set((await session.scalars(select(TierConfigDB.name))).all())
        for tier in DEFAULT_TIERS:
            if tier.name not in existing:
                session.add(
                    TierConfigDB(
                        name=tier.name,
                        rpm_limit=tier.rpm_limit,
                        window_ms=tier.window_ms,
                        default_budget_unit=tier.default_budget_unit,
                        default_budget_limit=tier.default_budget_limit,
                        allowed_models=tier.allowed_models,
                        queue_weight=tier.queue_weight,
                        max_queue_wait_ms=tier.max_queue_wait_ms,
                        reservation_mode=tier.reservation_mode,
                        fail_open_rate_limit=tier.fail_open_rate_limit,
                    )
                )
        await session.commit()
