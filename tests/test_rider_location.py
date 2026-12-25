"""Tests for the Phase 3 rider location endpoint."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from app.core.config import get_settings
from httpx import AsyncClient
from redis.asyncio import Redis


@pytest.fixture
def evaluation_enabled(monkeypatch):
    """Enable evaluation actor provisioning for location endpoint tests."""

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
async def test_rider_location_accepts_valid_ping(
    client: AsyncClient, redis_client: Redis, evaluation_enabled
) -> None:
    rider_id, token = await _rider(client)
    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json={
            "lat": 28.631,
            "lng": 79.801,
            "seq": 1,
            "recorded_at": datetime.now(UTC).isoformat(),
            "speed": 5.1,
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 200
    assert response.json() == {"accepted": True}
    assert await redis_client.zscore("riders:geo", str(rider_id)) is not None
    assert await redis_client.hget(f"rider:meta:{rider_id}", "seq") == "1"


@pytest.mark.asyncio
async def test_location_requires_authentication(client: AsyncClient, evaluation_enabled) -> None:
    rider_id, _ = await _rider(client)
    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.63, "lng": 79.80},
    )

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "UNAUTHORIZED"


@pytest.mark.asyncio
async def test_location_rejects_another_rider(
    client: AsyncClient, evaluation_enabled
) -> None:
    rider_id, _ = await _rider(client)
    other_id, other_token = await _rider(client)
    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.63, "lng": 79.80},
        headers={"Authorization": f"Bearer {other_token}"},
    )

    assert other_id != rider_id
    assert response.status_code == 403


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        {"lat": 85.05112879, "lng": 0},
        {"lat": 0, "lng": 180.1},
        {"lat": 0, "lng": 0, "speed": -1},
        {"lat": "NaN", "lng": 0},
        {"lat": 0, "lng": 0, "recorded_at": "2026-01-01T00:00:00"},
    ],
    ids=["latitude", "longitude", "speed", "non-finite", "timezone"],
)
async def test_location_rejects_invalid_values(
    client: AsyncClient, evaluation_enabled, payload: dict
) -> None:
    rider_id, token = await _rider(client)
    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json=payload,
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "VALIDATION_ERROR"


@pytest.mark.asyncio
async def test_location_rejects_timestamp_more_than_30_seconds_ahead(
    client: AsyncClient, evaluation_enabled
) -> None:
    rider_id, token = await _rider(client)
    response = await client.post(
        f"/api/riders/{rider_id}/location",
        json={
            "lat": 28.63,
            "lng": 79.80,
            "recorded_at": (datetime.now(UTC) + timedelta(seconds=31)).isoformat(),
        },
        headers={"Authorization": f"Bearer {token}"},
    )

    assert response.status_code == 422
