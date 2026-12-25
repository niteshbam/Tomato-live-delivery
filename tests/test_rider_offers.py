"""Integration tests for rider offer listing and acceptance."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from app.core.config import Settings
from app.core.security import create_access_token
from app.models.dispatch import Assignment, RiderOffer
from app.models.events import OutboxEvent
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


def _rider_token(settings: Settings, user, rider_id) -> str:
    """Mint a token for a seeded rider."""

    return create_access_token(
        user_id=user.id,
        role="RIDER",
        profile_id=rider_id,
        settings=settings,
    )


async def _seed_pending_offer(
    db_session: AsyncSession,
    *,
    expires_at: datetime | None = None,
    status: str = "PENDING",
):
    """Seed one order in OFFERED state with a rider offer."""

    _, _, _, _, rider_user, rider, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="OFFERED",
    )
    rider.active_reservations = 1
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        status=status,
        expires_at=expires_at or datetime.now(UTC) + timedelta(seconds=30),
    )
    db_session.add(offer)
    await db_session.flush()
    return rider_user, rider, order, offer


@pytest.mark.asyncio
async def test_rider_can_list_only_pending_unexpired_offers(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """The listing contract excludes expired pending offers."""

    rider_user, rider, order, pending = await _seed_pending_offer(db_session)
    _, _, _, expired = await _seed_pending_offer(
        db_session,
        expires_at=datetime.now(UTC) - timedelta(seconds=1),
    )
    expired.rider_id = rider.id
    await db_session.flush()

    response = await client.get(
        f"/api/riders/{rider.id}/offers",
        headers={"Authorization": f"Bearer {_rider_token(settings, rider_user, rider.id)}"},
    )

    assert response.status_code == 200
    assert response.json() == {
        "offers": [{"offer_id": str(pending.id), "order_id": str(order.id)}]
    }


@pytest.mark.asyncio
async def test_rider_accept_creates_active_assignment_without_extra_reservation(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Acceptance consumes the offer and preserves the reservation already made."""

    rider_user, rider, order, offer = await _seed_pending_offer(db_session)
    token = _rider_token(settings, rider_user, rider.id)

    response = await client.post(
        f"/api/riders/{rider.id}/offers/{offer.id}/accept",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["order_id"] == str(order.id)
    assert body["status"] == "ACTIVE"
    assignment = await db_session.scalar(
        select(Assignment).where(Assignment.id == body["assignment_id"])
    )
    assert assignment is not None
    assert assignment.status == "ACTIVE"
    assert rider.active_reservations == 1
    assert order.dispatch_status == "ASSIGNED"
    assert (
        await db_session.scalar(
            select(OutboxEvent.event_type).where(
                OutboxEvent.order_id == order.id,
                OutboxEvent.event_type == "OrderStatusChanged",
            )
        )
        == "OrderStatusChanged"
    )


@pytest.mark.asyncio
async def test_another_rider_is_forbidden_from_offer_endpoints(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Path ownership is enforced before offer lookup."""

    _, rider, _, offer = await _seed_pending_offer(db_session)
    other_user, other_rider, _, _ = await _seed_pending_offer(db_session)
    token = _rider_token(settings, other_user, other_rider.id)

    response = await client.post(
        f"/api/riders/{rider.id}/offers/{offer.id}/accept",
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 403


@pytest.mark.asyncio
async def test_missing_offer_returns_offer_not_found(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """An offer not owned by the rider uses the stable not-found code."""

    rider_user, rider, _, _ = await _seed_pending_offer(db_session)
    response = await client.post(
        f"/api/riders/{rider.id}/offers/{uuid4()}/accept",
        headers={"Authorization": f"Bearer {_rider_token(settings, rider_user, rider.id)}"},
    )

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "OFFER_NOT_FOUND"


@pytest.mark.asyncio
async def test_late_accept_returns_offer_expired(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """The API rejects a late accept even when expiry processing is stopped."""

    rider_user, rider, _, offer = await _seed_pending_offer(
        db_session,
        expires_at=datetime.now(UTC) - timedelta(seconds=1),
    )
    response = await client.post(
        f"/api/riders/{rider.id}/offers/{offer.id}/accept",
        headers={"Authorization": f"Bearer {_rider_token(settings, rider_user, rider.id)}"},
    )

    assert response.status_code == 409
    assert response.json()["error"]["code"] == "OFFER_EXPIRED"


@pytest.mark.asyncio
async def test_non_pending_offer_returns_conflict(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """An already accepted offer cannot be accepted again."""

    rider_user, rider, _, offer = await _seed_pending_offer(db_session, status="ACCEPTED")
    response = await client.post(
        f"/api/riders/{rider.id}/offers/{offer.id}/accept",
        headers={"Authorization": f"Bearer {_rider_token(settings, rider_user, rider.id)}"},
    )

    assert response.status_code == 409
    assert response.json()["error"]["code"] == "OFFER_NOT_PENDING"
