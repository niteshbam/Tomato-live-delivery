"""Shared pytest fixtures for isolated PostgreSQL, Redis and API tests."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import urlparse

import pytest
import pytest_asyncio
from app.core.config import Settings, get_settings
from app.infrastructure.database import get_db_session
from app.infrastructure.redis import get_redis
from app.main import create_app
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    create_async_engine,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TEST_DATABASE_URL = (
    "postgresql+asyncpg://postgres:postgres@localhost:5432/tomato_test"
)
DEFAULT_TEST_REDIS_URL = "redis://localhost:6379/15"


def _validate_test_database_url(value: str) -> None:
    """Reject database URLs that could point at a development or production DB."""

    parsed = make_url(value)
    database_name = (parsed.database or "").lower()
    if parsed.drivername != "postgresql+asyncpg":
        raise RuntimeError("TEST_DATABASE_URL must use postgresql+asyncpg")
    if not database_name.endswith("test"):
        raise RuntimeError("TEST_DATABASE_URL must target a database ending in 'test'")


def _validate_test_redis_url(value: str) -> None:
    """Require a non-default Redis database for test isolation."""

    parsed = urlparse(value)
    database_number = parsed.path.strip("/") or "0"
    if not database_number.isdigit() or int(database_number) == 0:
        raise RuntimeError("TEST_REDIS_URL must target a non-zero Redis database")


TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL", DEFAULT_TEST_DATABASE_URL)
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", DEFAULT_TEST_REDIS_URL)
_validate_test_database_url(TEST_DATABASE_URL)
_validate_test_redis_url(TEST_REDIS_URL)

os.environ["DATABASE_URL"] = TEST_DATABASE_URL
os.environ["TEST_DATABASE_URL"] = TEST_DATABASE_URL
os.environ["REDIS_URL"] = TEST_REDIS_URL
os.environ.setdefault("ENVIRONMENT", "test")
os.environ.setdefault("JWT_SECRET", "pytest-jwt-secret-change-this-value-32")
os.environ.setdefault("PAYMENT_WEBHOOK_SECRET", "pytest-webhook-secret-change-this-value-32")
get_settings.cache_clear()


def _upgrade_test_database() -> None:
    """Run Alembic in a separate process so its asyncio runner is isolated."""

    environment = os.environ.copy()
    environment["DATABASE_URL"] = TEST_DATABASE_URL
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=PROJECT_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError("Alembic could not migrate the test database")


@pytest.fixture(scope="session")
def settings() -> Settings:
    """Return the validated settings used by the test process."""

    return get_settings()


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def database_engine() -> AsyncIterator[AsyncEngine]:
    """Migrate and return the isolated PostgreSQL test engine."""

    await asyncio.to_thread(_upgrade_test_database)
    engine = create_async_engine(TEST_DATABASE_URL, pool_pre_ping=True)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest_asyncio.fixture(loop_scope="session")
async def db_session(database_engine: AsyncEngine) -> AsyncIterator[AsyncSession]:
    """Provide a transaction-isolated session that rolls back after each test."""

    connection = await database_engine.connect()
    transaction = await connection.begin()
    session = AsyncSession(
        bind=connection,
        expire_on_commit=False,
        autoflush=False,
        join_transaction_mode="create_savepoint",
    )
    try:
        yield session
    finally:
        await session.close()
        await transaction.rollback()
        await connection.close()


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def redis_client() -> AsyncIterator[Redis]:
    """Provide and clean a dedicated non-zero Redis database for tests."""

    client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)
    await client.ping()
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest_asyncio.fixture(loop_scope="session")
async def app(db_session: AsyncSession, redis_client: Redis):
    """Create an application with database and Redis dependency overrides."""

    application = create_app()

    async def override_db_session() -> AsyncIterator[AsyncSession]:
        yield db_session

    async def override_redis() -> AsyncIterator[Redis]:
        yield redis_client

    application.dependency_overrides[get_db_session] = override_db_session
    application.dependency_overrides[get_redis] = override_redis
    try:
        yield application
    finally:
        application.dependency_overrides.clear()


@pytest_asyncio.fixture(loop_scope="session")
async def client(app) -> AsyncIterator[AsyncClient]:
    """Provide an async HTTP client backed by the in-process ASGI app."""

    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client
