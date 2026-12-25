"""Tests for rider online state and nearby search."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from app.core.config import get_settings
from app.models.user import Rider
from app.schemas.rider_location import RiderLocationRequest
from app.services.location_service import (
    find_nearby_riders,
    set_rider_offline,
    set_rider_online,
    store_rider_location,
)
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.fixture
def evaluation_enabled(monkeypatch):
    """Enable evaluation actor provisioning for nearby search tests."""

    monkeypatch.setenv("ENABLE_EVAL_ENDPOINTS", "true")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


async def _rider(client: AsyncClient) -> tuple[UUID, str]:
    response = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 0,
            "customers": 0,
            "near": {"lat": 28.63, "lng": 79.80},
            "rider_capacity": 1,
        },
    )
    assert response.status_code == 201
    rider = response.json()["riders"][0]
    return UUID(rider["id"]), rider["token"]


@pytest.mark.asyncio
async def test_nearby_search_is_distance_ordered_and_drops_stale_metadata(
    client: AsyncClient, redis_client: Redis, evaluation_enabled
) -> None:
    riders = [await _rider(client) for _ in range(3)]
    locations = [(28.630, 79.800), (28.631, 79.801), (28.632, 79.802)]
    for (rider_id, token), (lat, lng) in zip(riders, locations, strict=True):
        response = await client.post(
            f"/api/riders/{rider_id}/location",
            json={"lat": lat, "lng": lng, "seq": 1},
            headers={"Authorization": f"Bearer {token}"},
        )
        assert response.status_code == 200

    nearby = await find_nearby_riders(redis_client, 28.630, 79.800)
    target_nearby = [rider for rider in nearby if rider.rider_id in {item[0] for item in riders}]
    assert [rider.rider_id for rider in target_nearby] == [
        riders[0][0],
        riders[1][0],
        riders[2][0],
    ]
    assert (
        target_nearby[0].distance_km
        <= target_nearby[1].distance_km
        <= target_nearby[2].distance_km
    )

    stale_timestamp = datetime.now(UTC) - timedelta(seconds=61)
    await redis_client.hset(
        f"rider:meta:{riders[1][0]}", "last_seen", str(stale_timestamp.timestamp())
    )
    nearby = await find_nearby_riders(redis_client, 28.630, 79.800)
    assert riders[1][0] not in {rider.rider_id for rider in nearby}


@pytest.mark.asyncio
async def test_nearby_search_retries_with_count_200_when_first_batch_is_unusable(
    client: AsyncClient, redis_client: Redis, evaluation_enabled, monkeypatch
) -> None:
    rider_id, token = await _rider(client)
    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.630, "lng": 79.800, "seq": 1},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 200
    stale_value = str((datetime.now(UTC) - timedelta(seconds=61)).timestamp())
    nearby_members = await redis_client.geosearch(
        "riders:geo",
        longitude=79.80,
        latitude=28.63,
        radius=5,
        unit="km",
        count=200,
    )
    for member in nearby_members:
        await redis_client.hset(f"rider:meta:{member}", "last_seen", stale_value)

    original_geosearch = redis_client.geosearch
    counts: list[int] = []

    async def recording_geosearch(*args, **kwargs):
        counts.append(kwargs["count"])
        return await original_geosearch(*args, **kwargs)

    monkeypatch.setattr(redis_client, "geosearch", recording_geosearch)
    assert await find_nearby_riders(redis_client, 28.630, 79.800) == []
    assert counts == [50, 200]


@pytest.mark.asyncio
async def test_offline_removes_geo_and_metadata(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    evaluation_enabled,
) -> None:
    rider_id, _ = await _rider(client)
    settings = get_settings()
    assert await redis_client.exists(f"rider:meta:{rider_id}")

    await set_rider_offline(db_session, redis_client, rider_id)
    rider = await db_session.get(Rider, rider_id)
    assert rider is not None and rider.is_online is False
    assert await redis_client.zscore("riders:geo", str(rider_id)) is None
    assert not await redis_client.exists(f"rider:meta:{rider_id}")
    assert settings.rider_meta_ttl_seconds > 0


@pytest.mark.asyncio
async def test_online_and_ping_lazily_refresh_postgres_last_seen(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    settings,
    evaluation_enabled,
) -> None:
    rider_id, token = await _rider(client)
    rider = await db_session.get(Rider, rider_id)
    assert rider is not None
    rider.is_online = False
    rider.last_seen_at = datetime.now(UTC) - timedelta(seconds=61)
    await db_session.flush()
    old_seen = rider.last_seen_at

    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.630, "lng": 79.800, "seq": 1},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code == 200
    await db_session.refresh(rider)
    assert rider.is_online is False
    assert rider.last_seen_at is not None and rider.last_seen_at > old_seen

    fresh_seen = rider.last_seen_at
    await store_rider_location(
        redis_client,
        rider_id,
        RiderLocationRequest(lat=28.631, lng=79.801, seq=2),
        settings,
    )
    await db_session.refresh(rider)
    assert rider.last_seen_at == fresh_seen

    await set_rider_online(db_session, redis_client, rider_id)
    await db_session.refresh(rider)
    assert rider.is_online is True
