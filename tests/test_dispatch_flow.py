"""End-to-end dispatch lifecycle integration test."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from app.core.security import CurrentActor
from app.models.user import Rider, User
from app.services.dispatch_service import (
    accept_offer,
    create_offer,
    expire_pending_offers,
)
from app.services.order_service import transition_order
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


class BoundSessionFactory:
    """Expose the real test session through the worker session-factory protocol."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    def __call__(self):
        return self

    async def __aenter__(self) -> AsyncSession:
        return self.session

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        return None


@pytest.mark.asyncio
async def test_ready_offer_timeout_next_rider_delivery_flow(
    db_session: AsyncSession,
) -> None:
    """A timed-out offer advances to another rider and completes delivery."""

    *_, first_rider, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )
    second_user = User(
        id=uuid4(),
        email=f"flow-rider-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RIDER",
    )
    second_rider = Rider(
        id=uuid4(),
        user_id=second_user.id,
        capacity=1,
        active_reservations=0,
        is_online=True,
    )
    db_session.add_all([second_user, second_rider])
    await db_session.flush()

    first_offer = await create_offer(db_session, order.id, [first_rider.id])
    assert first_offer is not None
    first_offer.expires_at = datetime.now(UTC) - timedelta(seconds=1)
    await db_session.flush()
    expired = await expire_pending_offers(BoundSessionFactory(db_session))
    assert expired == 1
    assert order.dispatch_status == "SEARCHING"

    second_offer = await create_offer(db_session, order.id, [second_rider.id])
    assert second_offer is not None
    assignment = await accept_offer(db_session, second_rider.id, second_offer.id)
    assert assignment.status == "ACTIVE"
    assert order.dispatch_status == "ASSIGNED"

    actor = CurrentActor(
        user_id=second_user.id,
        role="RIDER",
        profile_id=second_rider.id,
    )
    picked_up = await transition_order(
        db_session,
        order.id,
        "PICKED_UP",
        actor=actor,
    )
    delivered = await transition_order(
        db_session,
        order.id,
        "DELIVERED",
        actor=actor,
    )

    assert picked_up.status == "PICKED_UP"
    assert delivered.status == "DELIVERED"
    assert second_rider.active_reservations == 0
