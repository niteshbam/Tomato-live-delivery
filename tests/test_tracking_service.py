"""Tests for read-only tracking snapshots and event replay."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from app.models.dispatch import Assignment, RiderOffer
from app.models.events import OrderEvent
from app.services.location_service import rider_meta_key
from app.services.tracking_service import events_after, snapshot
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


@pytest.mark.asyncio
async def test_events_after_filters_order_and_replays_in_id_order(
    db_session: AsyncSession,
) -> None:
    """Replay returns only newer rows belonging to the requested order."""

    *_, first_order, _ = await _seed_order(db_session)
    *_, second_order, _ = await _seed_order(db_session)
    first_event = OrderEvent(
        order_id=first_order.id,
        event_type="ORDER_STATUS_CHANGED",
        payload={"to_status": "READY"},
    )
    ignored_event = OrderEvent(
        order_id=second_order.id,
        event_type="ORDER_STATUS_CHANGED",
        payload={"to_status": "READY"},
    )
    later_event = OrderEvent(
        order_id=first_order.id,
        event_type="ORDER_STATUS_CHANGED",
        payload={"to_status": "PICKED_UP"},
    )
    db_session.add_all([first_event, ignored_event, later_event])
    await db_session.flush()

    replay = await events_after(db_session, first_order.id, first_event.id)

    assert [event.id for event in replay] == [later_event.id]
    assert ignored_event.id not in [event.id for event in replay]


@pytest.mark.asyncio
async def test_snapshot_eta_changes_after_pickup(
    db_session: AsyncSession,
    redis_client: Redis,
) -> None:
    """The snapshot switches from two-leg to rider-to-customer ETA after pickup."""

    *_, rider, order, _ = await _seed_order(db_session, status="READY")
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        status="ACCEPTED",
        expires_at=datetime(2026, 1, 1, tzinfo=UTC),
        responded_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    assignment = Assignment(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        offer_id=offer.id,
        status="ACTIVE",
    )
    db_session.add_all([offer, assignment])
    await db_session.flush()

    seen = datetime(2026, 1, 1, tzinfo=UTC)
    await redis_client.hset(
        rider_meta_key(rider.id),
        mapping={"lat": "28.63", "lng": "79.80", "last_seen": str(seen.timestamp())},
    )
    before_pickup = await snapshot(db_session, redis_client, order.id, now=seen)

    order.status = "PICKED_UP"
    order.updated_at = seen
    await db_session.flush()
    after_pickup = await snapshot(db_session, redis_client, order.id, now=seen)

    assert before_pickup["eta_is_approximate"] is True
    assert before_pickup["eta_minutes"] > after_pickup["eta_minutes"]
    assert after_pickup["rider_id"] == str(rider.id)

    await redis_client.hset(
        rider_meta_key(rider.id),
        mapping={"last_seen": str(seen.timestamp() - 61)},
    )
    stale = await snapshot(db_session, redis_client, order.id, now=seen)

    assert stale["eta_minutes"] is None
