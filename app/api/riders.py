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
from app.schemas.orders import (
    AcceptOfferResponse,
    RiderOfferResponse,
    RiderOffersResponse,
)
from app.schemas.rider_location import RiderLocationRequest, RiderLocationResponse
from app.services.auth_service import assert_rider_self
from app.services.dispatch_service import accept_offer, list_pending_offers
from app.services.location_service import (
    mark_rider_seen,
    publish_rider_location_events,
    store_rider_location,
)

router = APIRouter(prefix="/api/riders", tags=["riders"])


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: UUID,
    actor: CurrentActor = Depends(require_roles("RIDER")),
    session: AsyncSession = Depends(get_db_session),
) -> RiderOffersResponse:
    """Return this rider's unexpired pending offers."""

    assert_rider_self(actor, rider_id)
    offers = await list_pending_offers(session, rider_id)
    return RiderOffersResponse(
        offers=[RiderOfferResponse(offer_id=offer.id, order_id=offer.order_id) for offer in offers]
    )


@router.post(
    "/{rider_id}/offers/{offer_id}/accept",
    response_model=AcceptOfferResponse,
)
async def accept_rider_offer(
    rider_id: UUID,
    offer_id: UUID,
    actor: CurrentActor = Depends(require_roles("RIDER")),
    session: AsyncSession = Depends(get_db_session),
) -> AcceptOfferResponse:
    """Accept a pending offer and create the active assignment atomically."""

    assert_rider_self(actor, rider_id)
    assignment = await accept_offer(session, rider_id, offer_id)
    return AcceptOfferResponse(
        assignment_id=assignment.id,
        order_id=assignment.order_id,
        status=assignment.status,
    )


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
