"""Tests for atomic rider location ordering and Redis failure handling."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from app.core.config import get_settings
from app.core.exceptions import ServiceUnavailableError
from app.schemas.rider_location import RiderLocationRequest
from app.services.location_service import store_rider_location
from httpx import AsyncClient
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError


@pytest.fixture
def evaluation_enabled(monkeypatch):
    """Enable evaluation actor provisioning for atomic location tests."""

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


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.asyncio
async def test_duplicate_and_older_sequences_are_ignored(
    client: AsyncClient, redis_client: Redis, evaluation_enabled
) -> None:
    rider_id, token = await _rider(client)
    first = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.631, "lng": 79.801, "seq": 1},
        headers=_headers(token),
    )
    duplicate = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.632, "lng": 79.802, "seq": 1},
        headers=_headers(token),
    )
    older = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.633, "lng": 79.803, "seq": 0},
        headers=_headers(token),
    )

    assert first.json() == {"accepted": True}
    assert duplicate.json() == {"accepted": False}
    assert older.json() == {"accepted": False}
    assert await redis_client.hget(f"rider:meta:{rider_id}", "lat") == "28.631"


@pytest.mark.asyncio
async def test_newer_sequence_updates_position(
    client: AsyncClient, redis_client: Redis, evaluation_enabled
) -> None:
    rider_id, token = await _rider(client)
    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.634, "lng": 79.804, "seq": 1},
        headers=_headers(token),
    )
    newer = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.635, "lng": 79.805, "seq": 2},
        headers=_headers(token),
    )

    assert response.status_code == newer.status_code == 200
    assert newer.json() == {"accepted": True}
    assert await redis_client.hget(f"rider:meta:{rider_id}", "seq") == "2"
    assert await redis_client.hget(f"rider:meta:{rider_id}", "lat") == "28.635"


@pytest.mark.asyncio
async def test_lower_sequence_can_be_accepted_after_device_restart(
    client: AsyncClient, redis_client: Redis, evaluation_enabled
) -> None:
    rider_id, token = await _rider(client)
    old_recorded_at = (datetime.now(UTC) - timedelta(minutes=2)).isoformat()
    first = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.636, "lng": 79.806, "seq": 41, "recorded_at": old_recorded_at},
        headers=_headers(token),
    )
    restarted = await client.post(
        f"/api/riders/{rider_id}/location",
        json={
            "lat": 28.637,
            "lng": 79.807,
            "seq": 1,
            "recorded_at": datetime.now(UTC).isoformat(),
        },
        headers=_headers(token),
    )

    assert first.json() == {"accepted": True}
    assert restarted.json() == {"accepted": True}
    assert await redis_client.hget(f"rider:meta:{rider_id}", "seq") == "1"


@pytest.mark.asyncio
async def test_seeded_sequence_zero_requires_first_client_sequence_one(
    client: AsyncClient, redis_client: Redis, evaluation_enabled
) -> None:
    rider_id, token = await _rider(client)
    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.638, "lng": 79.808, "seq": 0},
        headers=_headers(token),
    )

    assert response.json() == {"accepted": False}
    assert await redis_client.hget(f"rider:meta:{rider_id}", "seq") == "0"


@pytest.mark.asyncio
async def test_redis_failure_raises_service_unavailable(settings) -> None:
    class BrokenRedis:
        async def eval(self, *args):
            raise RedisConnectionError("Redis is unavailable")

    payload = RiderLocationRequest(lat=28.63, lng=79.80, seq=1)
    with pytest.raises(ServiceUnavailableError):
        await store_rider_location(BrokenRedis(), UUID(int=1), payload, settings)
