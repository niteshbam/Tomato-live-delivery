"""Regression tests for the Phase 3 review findings."""

from __future__ import annotations

import time
from uuid import UUID, uuid4

import pytest
from app.core.config import get_settings
from app.models.user import Rider
from app.schemas.rider_location import RiderLocationRequest
from app.services.location_service import (
    find_nearby_riders,
    set_rider_offline,
    store_rider_location,
)
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_rider_location_nearby import _rider, evaluation_enabled  # noqa: F401


async def _ping(client: AsyncClient, rider_id: UUID, token: str, content: str):
    return await client.post(
        f"/api/riders/{rider_id}/location",
        content=content,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )


@pytest.mark.asyncio
async def test_recent_rider_row_is_not_rewritten_by_pings(
    client: AsyncClient, db_session: AsyncSession, evaluation_enabled  # noqa: F811
) -> None:
    rider_id, token = await _rider(client)
    query = text("select ctid::text from riders where id = :id")
    before = await db_session.scalar(query, {"id": rider_id})

    await _ping(client, rider_id, token, '{"lat":28.6,"lng":79.8,"seq":1}')

    assert await db_session.scalar(query, {"id": rider_id}) == before


@pytest.mark.asyncio
async def test_offline_rider_stays_offline_after_a_ping(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    evaluation_enabled,  # noqa: F811
) -> None:
    rider_id, token = await _rider(client)
    await set_rider_offline(db_session, redis_client, rider_id)

    response = await _ping(client, rider_id, token, '{"lat":28.6,"lng":79.8,"seq":1}')

    assert response.json() == {"accepted": False}
    assert await redis_client.zscore("riders:geo", str(rider_id)) is None
    rider = await db_session.get(Rider, rider_id)
    await db_session.refresh(rider)
    assert rider.is_online is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content",
    [
        '{"lat":NaN,"lng":1}',
        '{"lat":1,"lng":1,"speed":"Infinity"}',
        '{"lat":1,"lng":1,"recorded_at":"0001-01-01T00:00:00+05:00"}',
        '{"lat":1,"lng":1,"seq":1' + "0" * 40 + "}",
    ],
    ids=["nan", "infinite-speed", "ancient-date", "huge-seq"],
)
async def test_bad_ping_is_422(
    client: AsyncClient, evaluation_enabled, content: str  # noqa: F811
) -> None:
    rider_id, token = await _rider(client)

    response = await _ping(client, rider_id, token, content)

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_expired_riders_do_not_hide_a_fresh_one(redis_client: Redis) -> None:
    await redis_client.flushdb()
    for _ in range(250):
        await redis_client.geoadd("riders:geo", [79.8, 28.6, str(uuid4())])
    fresh = uuid4()
    await redis_client.geoadd("riders:geo", [79.81, 28.6, str(fresh)])
    await redis_client.hset(
        f"rider:meta:{fresh}",
        mapping={"lat": "28.6", "lng": "79.81", "last_seen": str(time.time())},
    )

    found = await find_nearby_riders(redis_client, 28.6, 79.8)

    assert [rider.rider_id for rider in found] == [fresh]


@pytest.mark.asyncio
async def test_ping_without_seq_keeps_the_last_seq(redis_client: Redis) -> None:
    rider_id, settings = uuid4(), get_settings()
    for payload in (
        RiderLocationRequest(lat=1, lng=1, seq=10),
        RiderLocationRequest(lat=2, lng=2),
    ):
        await store_rider_location(redis_client, rider_id, payload, settings)

    old = await store_rider_location(
        redis_client, rider_id, RiderLocationRequest(lat=3, lng=3, seq=5), settings
    )

    assert old.accepted is False
