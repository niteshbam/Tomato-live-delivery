"""Tests for transient rider-location tracking publication."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from app.core.config import Settings
from app.core.security import create_access_token
from app.models.dispatch import Assignment, RiderOffer
from app.schemas.rider_location import RiderLocationRequest
from app.services.location_service import publish_rider_location_events
from httpx import AsyncClient
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


def _rider_token(settings: Settings, user, rider_id) -> str:
    """Create a token for a seeded rider."""

    return create_access_token(
        user_id=user.id,
        role="RIDER",
        profile_id=rider_id,
        settings=settings,
    )


async def _assigned_rider(db_session: AsyncSession, settings: Settings):
    """Seed an active assignment and return the rider endpoint context."""

    _, _, _, _, rider_user, rider, order, _ = await _seed_order(
        db_session,
        status="PICKED_UP",
        payment_status="SUCCEEDED",
    )
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        status="ACCEPTED",
        expires_at=datetime.now(UTC),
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
    db_session.add(offer)
    await db_session.flush()
    return rider_user, rider, order


@pytest.mark.asyncio
async def test_active_assignment_receives_location_event(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    settings: Settings,
) -> None:
    rider_user, rider, order = await _assigned_rider(db_session, settings)
    token = _rider_token(settings, rider_user, rider.id)
    channel = f"tracking:order:{order.id}"
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(channel)
    await pubsub.get_message(timeout=1)
    try:
        response = await client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 28.64, "lng": 79.81, "seq": 1, "speed": 5.1},
            headers={"Authorization": f"Bearer {token}"},
        )
        message = await asyncio.wait_for(pubsub.get_message(ignore_subscribe_messages=True), 2)
    finally:
        await pubsub.unsubscribe(channel)
        await pubsub.aclose()

    assert response.status_code == 200
    assert message is not None
    body = json.loads(message["data"])
    assert body["event"] == "rider_location"
    assert body["lat"] == 28.64
    assert body["lng"] == 79.81
    assert body["status"] == "PICKED_UP"


@pytest.mark.asyncio
async def test_unassigned_rider_publishes_no_location_event(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    settings: Settings,
) -> None:
    _, _, _, _, rider_user, rider, order, _ = await _seed_order(db_session)
    token = _rider_token(settings, rider_user, rider.id)
    channel = f"tracking:order:{order.id}"
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(channel)
    await pubsub.get_message(timeout=1)
    try:
        response = await client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 28.64, "lng": 79.81, "seq": 1},
            headers={"Authorization": f"Bearer {token}"},
        )
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
    finally:
        await pubsub.unsubscribe(channel)
        await pubsub.aclose()

    assert response.status_code == 200
    assert message is None


@pytest.mark.asyncio
async def test_publish_failure_does_not_undo_accepted_location(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    settings: Settings,
    monkeypatch,
) -> None:
    rider_user, rider, _ = await _assigned_rider(db_session, settings)
    token = _rider_token(settings, rider_user, rider.id)

    async def fail_publish(*args, **kwargs):
        raise RedisConnectionError("Pub/Sub unavailable")

    monkeypatch.setattr(redis_client, "publish", fail_publish)
    response = await client.post(
        f"/api/riders/{rider.id}/location",
        json={"lat": 28.64, "lng": 79.81, "seq": 1},
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 200
    assert response.json() == {"accepted": True}
    assert await redis_client.hget(f"rider:meta:{rider.id}", "seq") == "1"


@pytest.mark.asyncio
async def test_publish_service_has_no_effect_for_unassigned_rider(
    db_session: AsyncSession,
    redis_client: Redis,
) -> None:
    payload = RiderLocationRequest(lat=28.64, lng=79.81, seq=1)
    await publish_rider_location_events(
        db_session,
        redis_client,
        uuid4(),
        payload,
        updated_at=datetime.now(UTC),
    )
