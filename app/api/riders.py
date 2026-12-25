"""Rider management endpoints."""

from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import require_roles
from app.core.config import Settings, get_settings
from app.core.security import CurrentActor
from app.infrastructure.database import get_db_session
from app.infrastructure.redis import get_redis
from app.schemas.rider_location import RiderLocationRequest, RiderLocationResponse
from app.services.auth_service import assert_rider_self
from app.services.location_service import (
    mark_rider_seen,
    publish_rider_location_events,
    store_rider_location,
)

router = APIRouter(prefix="/api/riders", tags=["riders"])


@router.post("/{rider_id}/location", response_model=RiderLocationResponse)
async def update_rider_location(
    rider_id: UUID,
    payload: RiderLocationRequest,
    actor: CurrentActor = Depends(require_roles("RIDER")),
    settings: Settings = Depends(get_settings),
    redis: Redis = Depends(get_redis),
    session: AsyncSession = Depends(get_db_session),
) -> RiderLocationResponse:
    """Accept a GPS ping from the rider identified by the path parameter."""

    assert_rider_self(actor, rider_id)
    received_at = datetime.now(UTC)
    response = await store_rider_location(
        redis, rider_id, payload, settings, received_at=received_at
    )
    if response.accepted:
        await mark_rider_seen(
            session,
            rider_id,
            seen_at=received_at,
            stale_after_seconds=settings.rider_stale_after_seconds,
        )
        await publish_rider_location_events(
            session,
            redis,
            rider_id,
            payload,
            updated_at=received_at,
        )
    return response
