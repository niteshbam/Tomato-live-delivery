"""Rider management endpoints."""

from uuid import UUID

from fastapi import APIRouter, Depends
from redis.asyncio import Redis

from app.api.dependencies import require_roles
from app.core.config import Settings, get_settings
from app.core.security import CurrentActor
from app.infrastructure.redis import get_redis
from app.schemas.rider_location import RiderLocationRequest, RiderLocationResponse
from app.services.auth_service import assert_rider_self
from app.services.location_service import store_rider_location

router = APIRouter(prefix="/api/riders", tags=["riders"])


@router.post("/{rider_id}/location", response_model=RiderLocationResponse)
async def update_rider_location(
    rider_id: UUID,
    payload: RiderLocationRequest,
    actor: CurrentActor = Depends(require_roles("RIDER")),
    settings: Settings = Depends(get_settings),
    redis: Redis = Depends(get_redis),
) -> RiderLocationResponse:
    """Accept a GPS ping from the rider identified by the path parameter."""

    assert_rider_self(actor, rider_id)
    return await store_rider_location(redis, rider_id, payload, settings)
