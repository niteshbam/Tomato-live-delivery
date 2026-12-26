"""Tests for deterministic support delay classification."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from app.models.dispatch import Assignment, RiderOffer
from app.models.events import OrderEvent
from app.models.user import Rider, User
from app.services.location_service import rider_meta_key, rider_track_key
from app.services.support_service import get_delay_information
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


async def _owned_actor_and_order(
    session: AsyncSession,
    *,
    status: str,
    dispatch_status: str = "NOT_STARTED",
    payment_status: str = "SUCCEEDED",
    dispatch_attempts: int = 0,
):
    """Seed an order and return its customer actor plus the order graph."""

    customer_user, customer, _, _, _, rider, order, _ = await _seed_order(
        session,
        status=status,
        payment_status=payment_status,
        dispatch_status=dispatch_status,
    )
    order.dispatch_attempts = dispatch_attempts
    await session.flush()
    from app.core.security import CurrentActor

    return (
        CurrentActor(user_id=customer_user.id, role="CUSTOMER", profile_id=customer.id),
        order,
        rider,
    )


async def _status_event(
    session: AsyncSession,
    order_id,
    status: str,
    created_at: datetime,
) -> None:
    session.add(
        OrderEvent(
            order_id=order_id,
            event_type="ORDER_STATUS_CHANGED",
            payload={"to_status": status},
            created_at=created_at,
        )
    )
    await session.flush()


async def _assign_rider(
    session: AsyncSession,
    order,
    rider,
) -> None:
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        status="ACCEPTED",
        expires_at=datetime(2026, 1, 1, tzinfo=UTC),
        responded_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    session.add(offer)
    await session.flush()
    session.add(
        Assignment(
            id=uuid4(),
            order_id=order.id,
            rider_id=rider.id,
            offer_id=offer.id,
            status="ACTIVE",
        )
    )
    await session.flush()


async def _set_location_history(
    redis: Redis,
    rider_id,
    *,
    now: datetime,
    first_lat: float,
    first_lng: float,
    last_lat: float,
    last_lng: float,
) -> None:
    await redis.hset(
        rider_meta_key(rider_id),
        mapping={"lat": str(last_lat), "lng": str(last_lng), "last_seen": str(now.timestamp())},
    )
    key = rider_track_key(rider_id)
    await redis.delete(key)
    entries = [
        {
            "lat": first_lat,
            "lng": first_lng,
            "received_at": (now - timedelta(seconds=120)).isoformat(),
        },
        {"lat": last_lat, "lng": last_lng, "received_at": now.isoformat()},
    ]
    await redis.rpush(key, *(json.dumps(entry) for entry in entries))


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["DELIVERED", "CANCELLED"])
async def test_finished_orders_are_unknown(
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
    status: str,
) -> None:
    actor, order, _ = await _owned_actor_and_order(
        db_session,
        status=status,
        payment_status="SUCCEEDED",
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=datetime.now(UTC)
    )

    assert result["delay_reason"] == "UNKNOWN"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "threshold_minutes"),
    [("PLACED", 10), ("ACCEPTED", 20)],
)
async def test_restaurant_preparation_thresholds(
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
    status: str,
    threshold_minutes: int,
) -> None:
    actor, order, _ = await _owned_actor_and_order(
        db_session,
        status=status,
        payment_status="SUCCEEDED",
    )
    now = datetime(2026, 1, 1, tzinfo=UTC)
    await _status_event(
        db_session,
        order.id,
        status,
        now - timedelta(minutes=threshold_minutes, seconds=1),
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=now
    )

    assert result["delay_reason"] == "RESTAURANT_PREPARATION_DELAY"


@pytest.mark.asyncio
async def test_ready_exhausted_without_rider_is_no_rider_available(
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
) -> None:
    actor, order, _ = await _owned_actor_and_order(
        db_session,
        status="READY",
        dispatch_status="EXHAUSTED",
    )

    result = await get_delay_information(
        db_session,
        redis_client,
        actor,
        order.id,
        settings=settings,
        now=datetime(2026, 1, 1, tzinfo=UTC),
    )

    assert result["delay_reason"] == "NO_RIDER_AVAILABLE"


@pytest.mark.asyncio
async def test_ready_with_two_bad_offers_is_assignment_delay(
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
) -> None:
    actor, order, rider = await _owned_actor_and_order(
        db_session,
        status="READY",
        dispatch_status="SEARCHING",
    )
    second_user = User(
        id=uuid4(),
        email=f"delay-rider-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RIDER",
    )
    second_rider = Rider(id=uuid4(), user_id=second_user.id, capacity=1)
    db_session.add_all([second_user, second_rider])
    await db_session.flush()
    for status, offer_rider in (("REJECTED", rider), ("EXPIRED", second_rider)):
        db_session.add(
            RiderOffer(
                order_id=order.id,
                rider_id=offer_rider.id,
                status=status,
                expires_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
        )
    await db_session.flush()

    result = await get_delay_information(
        db_session,
        redis_client,
        actor,
        order.id,
        settings=settings,
        now=datetime(2026, 1, 1, tzinfo=UTC),
    )

    assert result["delay_reason"] == "RIDER_ASSIGNMENT_DELAY"


@pytest.mark.asyncio
async def test_assigned_without_fresh_location_is_location_data_unavailable(
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
) -> None:
    actor, order, rider = await _owned_actor_and_order(db_session, status="PICKED_UP")
    await _assign_rider(db_session, order, rider)
    now = datetime(2026, 1, 1, tzinfo=UTC)
    await redis_client.hset(
        rider_meta_key(rider.id),
        mapping={
            "lat": "28.70",
            "lng": "79.90",
            "last_seen": str((now - timedelta(seconds=61)).timestamp()),
        },
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=now
    )

    assert result["delay_reason"] == "LOCATION_DATA_UNAVAILABLE"


@pytest.mark.asyncio
async def test_stationary_assigned_rider_is_movement_delay_when_not_waiting(
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
) -> None:
    actor, order, rider = await _owned_actor_and_order(db_session, status="PICKED_UP")
    await _assign_rider(db_session, order, rider)
    now = datetime.now(UTC) + timedelta(minutes=10)
    await _set_location_history(
        redis_client,
        rider.id,
        now=now,
        first_lat=28.70,
        first_lng=79.90,
        last_lat=28.70,
        last_lng=79.90,
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=now
    )

    assert result["delay_reason"] == "RIDER_MOVEMENT_DELAY"


@pytest.mark.asyncio
async def test_slow_assigned_rider_is_traffic_delay(
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
) -> None:
    actor, order, rider = await _owned_actor_and_order(db_session, status="PICKED_UP")
    await _assign_rider(db_session, order, rider)
    now = datetime.now(UTC) + timedelta(minutes=10)
    await _set_location_history(
        redis_client,
        rider.id,
        now=now,
        first_lat=28.70,
        first_lng=79.90,
        last_lat=28.70,
        last_lng=79.902,
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=now
    )

    assert result["delay_reason"] == "TRAFFIC_OR_ROUTING_DELAY"


@pytest.mark.asyncio
async def test_waiting_at_restaurant_does_not_claim_movement_delay(
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
) -> None:
    actor, order, rider = await _owned_actor_and_order(db_session, status="READY")
    await _assign_rider(db_session, order, rider)
    now = datetime.now(UTC) + timedelta(minutes=10)
    await _set_location_history(
        redis_client,
        rider.id,
        now=now,
        first_lat=28.63,
        first_lng=79.80,
        last_lat=28.63,
        last_lng=79.80,
    )

    result = await get_delay_information(
        db_session, redis_client, actor, order.id, settings=settings, now=now
    )

    assert result["delay_reason"] == "UNKNOWN"
