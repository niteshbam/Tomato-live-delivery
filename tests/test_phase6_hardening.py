"""Regression tests for the Phase 6 (tasks 1-3) review findings."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from app.models.events import OrderEvent
from app.services.location_service import TRACK_HISTORY_LIMIT, rider_meta_key, rider_track_key
from app.services.support_service import get_delay_information, get_order_timeline
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_support_delay import _assign_rider, _owned_actor_and_order, _status_event

# Far from the seeded restaurant, so the rider is not "waiting".
LAT, LNG = 28.70, 79.90


async def _stationary(redis: Redis, rider_id, *, start: datetime, every: int, count: int):
    times = [start + timedelta(seconds=every * i) for i in range(count)]
    await redis.delete(rider_track_key(rider_id))
    await redis.rpush(
        rider_track_key(rider_id),
        *(json.dumps({"lat": LAT, "lng": LNG, "received_at": t.isoformat()}) for t in times),
    )
    await redis.ltrim(rider_track_key(rider_id), -TRACK_HISTORY_LIMIT, -1)
    await redis.hset(
        rider_meta_key(rider_id),
        mapping={"lat": str(LAT), "lng": str(LNG), "last_seen": str(times[-1].timestamp())},
    )
    return times[-1]


@pytest.mark.asyncio
async def test_idle_time_before_assignment_is_not_a_delay(
    db_session: AsyncSession, redis_client: Redis, settings
) -> None:
    actor, order, rider = await _owned_actor_and_order(db_session, status="PICKED_UP")
    await _assign_rider(db_session, order, rider)
    now = datetime.now(UTC) + timedelta(seconds=10)
    await _stationary(
        redis_client, rider.id, start=now - timedelta(seconds=145), every=5, count=30
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=now
    )

    assert result["delay_reason"] == "UNKNOWN"


@pytest.mark.asyncio
async def test_waiting_before_pickup_is_not_a_delay(
    db_session: AsyncSession, redis_client: Redis, settings
) -> None:
    actor, order, rider = await _owned_actor_and_order(db_session, status="PICKED_UP")
    await _assign_rider(db_session, order, rider)
    pickup = datetime.now(UTC) + timedelta(minutes=5)
    await _status_event(db_session, order.id, "PICKED_UP", pickup)
    now = pickup + timedelta(seconds=10)
    await _stationary(
        redis_client, rider.id, start=now - timedelta(seconds=145), every=5, count=30
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=now
    )

    assert result["delay_reason"] == "UNKNOWN"


@pytest.mark.asyncio
@pytest.mark.parametrize("every", [1, 4, 5])
async def test_stationary_rider_is_detected_at_any_ping_rate(
    db_session: AsyncSession, redis_client: Redis, settings, every: int
) -> None:
    actor, order, rider = await _owned_actor_and_order(db_session, status="PICKED_UP")
    await _assign_rider(db_session, order, rider)
    start = datetime.now(UTC) + timedelta(minutes=5)
    now = await _stationary(
        redis_client, rider.id, start=start, every=every, count=200 // every
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=now
    )

    assert result["delay_reason"] == "RIDER_MOVEMENT_DELAY"


@pytest.mark.asyncio
async def test_timeline_has_no_internal_ids(db_session: AsyncSession) -> None:
    actor, order, rider = await _owned_actor_and_order(db_session, status="READY")
    db_session.add(
        OrderEvent(
            order_id=order.id,
            event_type="ORDER_STATUS_CHANGED",
            payload={"to_dispatch_status": "ASSIGNED", "rider_id": str(rider.id)},
        )
    )
    await db_session.flush()

    events = await get_order_timeline(db_session, actor, order.id)

    assert not [key for event in events for key in event["payload"] if key.endswith("_id")]
