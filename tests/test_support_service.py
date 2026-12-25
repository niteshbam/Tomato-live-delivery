"""Tests for deterministic Phase 6 support tools."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from app.core.exceptions import ForbiddenError
from app.core.security import CurrentActor
from app.models.dispatch import Assignment, RiderOffer
from app.models.events import OrderEvent
from app.services.location_service import rider_meta_key
from app.services.support_service import (
    get_delay_information,
    get_order_eta,
    get_order_status,
    get_order_timeline,
    get_rider_location,
)
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


def _customer_actor(user_id, customer_id) -> CurrentActor:
    return CurrentActor(user_id=user_id, role="CUSTOMER", profile_id=customer_id)


@pytest.mark.asyncio
async def test_support_tools_return_owned_order_facts(
    db_session: AsyncSession,
    redis_client: Redis,
) -> None:
    """Status, location, ETA, timeline and delay tools work without an AI provider."""

    customer_user, customer, _, _, _, rider, order, _ = await _seed_order(
        db_session,
        status="READY",
        dispatch_status="SEARCHING",
    )
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        status="ACCEPTED",
        expires_at=datetime(2026, 1, 1, tzinfo=UTC),
        responded_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    db_session.add(
        Assignment(
            id=uuid4(),
            order_id=order.id,
            rider_id=rider.id,
            offer_id=offer.id,
            status="ACTIVE",
        )
    )
    db_session.add(
        OrderEvent(
            order_id=order.id,
            event_type="ORDER_STATUS_CHANGED",
            payload={"to_status": "READY"},
        )
    )
    db_session.add(offer)
    await db_session.flush()

    now = datetime(2026, 1, 1, tzinfo=UTC)
    await redis_client.hset(
        rider_meta_key(rider.id),
        mapping={"lat": "28.63", "lng": "79.80", "last_seen": str(now.timestamp())},
    )
    actor = _customer_actor(customer_user.id, customer.id)

    status = await get_order_status(db_session, actor, order.id)
    location = await get_rider_location(
        db_session,
        redis_client,
        actor,
        order.id,
        now=now,
    )
    eta = await get_order_eta(db_session, redis_client, actor, order.id, now=now)
    timeline = await get_order_timeline(db_session, actor, order.id)
    delay = await get_delay_information(db_session, redis_client, actor, order.id, now=now)

    assert status == {
        "order_status": "READY",
        "payment_status": "SUCCEEDED",
        "dispatch_status": "SEARCHING",
    }
    assert location["status"] == "available"
    assert location["lat"] == 28.63
    assert eta["eta_minutes"] is not None
    assert eta["eta_is_approximate"] is True
    assert len(timeline) == 1
    assert delay == {"delay_reason": "UNKNOWN", "evidence": {"history_points": 0}}


@pytest.mark.asyncio
async def test_support_tools_explain_missing_or_stale_location(
    db_session: AsyncSession,
    redis_client: Redis,
) -> None:
    """Missing and stale locations produce explicit deterministic explanations."""

    customer_user, customer, _, _, _, _, order, _ = await _seed_order(db_session)
    actor = _customer_actor(customer_user.id, customer.id)
    now = datetime(2026, 1, 1, tzinfo=UTC)

    location = await get_rider_location(
        db_session,
        redis_client,
        actor,
        order.id,
        now=now,
    )
    eta = await get_order_eta(db_session, redis_client, actor, order.id, now=now)

    assert location["status"] == "unavailable"
    assert eta["eta_minutes"] is None
    assert "no rider" in eta["explanation"].lower()


@pytest.mark.asyncio
async def test_support_tools_enforce_customer_ownership(
    db_session: AsyncSession,
) -> None:
    """A different customer cannot use any support tool."""

    _, _, _, _, _, _, order, _ = await _seed_order(db_session)
    other_user, other_customer, *_ = await _seed_order(db_session)
    actor = _customer_actor(other_user.id, other_customer.id)

    with pytest.raises(ForbiddenError):
        await get_order_status(db_session, actor, order.id)
