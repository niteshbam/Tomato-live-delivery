"""Asynchronous SQLAlchemy engine and session infrastructure."""

from collections.abc import AsyncIterator

from sqlalchemy import MetaData, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.core.config import Settings, get_settings

NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    """Base class shared by all ORM models."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


def create_engine(settings: Settings | None = None) -> AsyncEngine:
    """Create an async PostgreSQL engine from validated settings."""

    resolved_settings = settings or get_settings()
    return create_async_engine(
        resolved_settings.database_url,
        pool_pre_ping=True,
        pool_size=resolved_settings.database_pool_size,
        max_overflow=resolved_settings.database_max_overflow,
        pool_timeout=resolved_settings.database_pool_timeout_seconds,
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create the shared session factory for an engine."""

    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )


class Database:
    """Lazily initialized database resources with an explicit shutdown hook."""

    def __init__(self) -> None:
        self._engine: AsyncEngine | None = None
        self._session_factory: async_sessionmaker[AsyncSession] | None = None

    @property
    def engine(self) -> AsyncEngine:
        """Return the process-wide engine, creating it on first use."""

        if self._engine is None:
            self._engine = create_engine()
            self._session_factory = create_session_factory(self._engine)
        return self._engine

    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        """Return the process-wide async session factory."""

        self.engine
        assert self._session_factory is not None
        return self._session_factory

    async def dispose(self) -> None:
        """Close all pooled database connections."""

        if self._engine is not None:
            await self._engine.dispose()
            self._engine = None
            self._session_factory = None


database = Database()


def get_engine() -> AsyncEngine:
    """FastAPI-compatible accessor for the shared engine."""

    return database.engine


async def get_db_session() -> AsyncIterator[AsyncSession]:
    """Yield a session and roll it back if request handling fails."""

    async with database.session_factory() as session:
        try:
            yield session
        except BaseException:
            await session.rollback()
            raise


async def ping_database(engine: AsyncEngine | None = None) -> None:
    """Execute a lightweight query to verify PostgreSQL connectivity."""

    resolved_engine = engine or database.engine
    async with resolved_engine.connect() as connection:
        await connection.execute(text("SELECT 1"))
