"""Asynchronous Redis connection-pool infrastructure."""

from __future__ import annotations

from collections.abc import AsyncIterator

from redis.asyncio import ConnectionPool, Redis

from app.core.config import Settings, get_settings


class RedisManager:
    """Lazily initialized Redis client backed by one shared connection pool."""

    def __init__(self) -> None:
        self._pool: ConnectionPool | None = None
        self._client: Redis | None = None

    async def initialize(self, settings: Settings | None = None) -> Redis:
        """Create the shared pool and client if they do not exist yet."""

        if self._client is not None:
            return self._client

        resolved_settings = settings or get_settings()
        self._pool = ConnectionPool.from_url(
            resolved_settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=resolved_settings.redis_connect_timeout_seconds,
            socket_timeout=resolved_settings.redis_socket_timeout_seconds,
            health_check_interval=30,
        )
        self._client = Redis(connection_pool=self._pool)
        return self._client

    async def ping(self) -> bool:
        """Return whether Redis responds to a ping."""

        client = await self.initialize()
        return bool(await client.ping())

    async def close(self) -> None:
        """Close the client and disconnect every pooled connection."""

        client, pool = self._client, self._pool
        self._client = None
        self._pool = None

        if client is not None:
            await client.aclose()
        if pool is not None:
            await pool.disconnect()


redis_manager = RedisManager()


async def initialize_redis(settings: Settings | None = None) -> Redis:
    """Initialize and return the process-wide Redis client."""

    return await redis_manager.initialize(settings)


async def close_redis() -> None:
    """Close the process-wide Redis client and pool."""

    await redis_manager.close()


async def get_redis() -> AsyncIterator[Redis]:
    """FastAPI dependency that yields the shared Redis client."""

    yield await initialize_redis()


async def ping_redis(client: Redis | None = None) -> None:
    """Raise a Redis connection error unless the service responds to PING."""

    resolved_client = client or await initialize_redis()
    await resolved_client.ping()
