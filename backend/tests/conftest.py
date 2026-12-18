"""Shared pytest fixtures for Taurus Shield tests."""

from __future__ import annotations

import os
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from redis.asyncio import Redis

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "backend") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "backend"))

from mock_llm.server import app as mock_llm_app  # noqa: E402
from sqlalchemy import text  # noqa: E402

from app.config import Settings  # noqa: E402
from app.core.db import create_db_engine, create_session_factory, init_db  # noqa: E402
from app.main import create_app, lifespan  # noqa: E402


@pytest.fixture(scope="session")
def test_redis_url() -> str:
    return os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")


@pytest.fixture(scope="session")
def test_database_url() -> str:
    return os.environ.get(
        "TEST_DATABASE_URL",
        "postgresql+asyncpg://taurus:taurus@localhost:5432/taurus_shield",
    )


@pytest_asyncio.fixture
async def redis_client(test_redis_url: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(test_redis_url, decode_responses=True)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest_asyncio.fixture
async def mock_llm_client() -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=mock_llm_app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://mock-llm:8001"
    ) as client:
        yield client


@pytest_asyncio.fixture
async def gateway_client(
    test_redis_url: str,
    test_database_url: str,
    redis_client: Redis,
) -> AsyncIterator[httpx.AsyncClient]:
    engine = create_db_engine(test_database_url)
    sf = create_session_factory(engine)
    await init_db(engine, sf)
    async with sf() as session:
        await session.execute(
            text(
                "TRUNCATE TABLE virtual_keys, ip_bans, audit_logs, "
                "semantic_cache_entries, cache_shadow_samples RESTART IDENTITY"
            )
        )
        await session.execute(text("DELETE FROM tiers"))
        await session.commit()
    await init_db(engine, sf)
    await engine.dispose()

    settings = Settings(
        env="dev",
        redis_url=test_redis_url,
        database_url=test_database_url,
        openai_base_url="http://mock-llm:8001",
        anthropic_base_url="http://mock-llm:8001",
    )
    upstream_transport = httpx.ASGITransport(app=mock_llm_app)
    async with httpx.AsyncClient(
        transport=upstream_transport,
        base_url="http://mock-llm:8001",
    ) as upstream:
        app = create_app(settings=settings, upstream_client=upstream)
        async with lifespan(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://gateway:8000",
            ) as client:
                yield client
