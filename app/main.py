"""Minimal application bootstrap used by the container foundation."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.infrastructure.redis import close_redis, initialize_redis


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    """Initialize shared infrastructure and close it on application shutdown."""

    await initialize_redis()
    try:
        yield
    finally:
        await close_redis()


def create_app() -> FastAPI:
    """Create the application instance.

    Database initialization, middleware and routers are added in Task 13.
    """

    return FastAPI(title="Tomato Live", version="0.1.0", lifespan=lifespan)


app = create_app()
