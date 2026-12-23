"""Readiness and liveness endpoints for the application."""

import asyncio
import logging
from typing import Literal

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.core.config import get_settings
from app.infrastructure.database import ping_database
from app.infrastructure.redis import ping_redis

logger = logging.getLogger(__name__)
router = APIRouter(tags=["health"])


class DependencyHealth(BaseModel):
    """Health status for a single external dependency."""

    status: Literal["ok", "error"]


class HealthResponse(BaseModel):
    """Readiness response containing each dependency's status."""

    status: Literal["ok", "degraded"]
    database: DependencyHealth
    redis: DependencyHealth


class LivenessResponse(BaseModel):
    """Response returned when the application process is alive."""

    status: Literal["ok"]


async def _check_dependency(name: str, check: object, timeout: float) -> DependencyHealth:
    """Run one dependency check with a bounded timeout."""

    try:
        await asyncio.wait_for(check(), timeout=timeout)  # type: ignore[operator]
    except Exception as exc:
        logger.warning(
            "health dependency check failed",
            extra={"dependency": name, "error": type(exc).__name__},
        )
        return DependencyHealth(status="error")
    return DependencyHealth(status="ok")


@router.get("/health", response_model=HealthResponse, responses={503: {"model": HealthResponse}})
async def health_check() -> JSONResponse:
    """Report readiness of PostgreSQL and Redis."""

    timeout = get_settings().health_check_timeout_seconds
    database_health, redis_health = await asyncio.gather(
        _check_dependency("database", ping_database, timeout),
        _check_dependency("redis", ping_redis, timeout),
    )
    response = HealthResponse(
        status=(
            "ok"
            if database_health.status == "ok" and redis_health.status == "ok"
            else "degraded"
        ),
        database=database_health,
        redis=redis_health,
    )
    status_code = 200 if response.status == "ok" else 503
    return JSONResponse(status_code=status_code, content=response.model_dump())


@router.get("/health/live", response_model=LivenessResponse)
async def liveness_check() -> LivenessResponse:
    """Confirm that the application process is responding."""

    return LivenessResponse(status="ok")
