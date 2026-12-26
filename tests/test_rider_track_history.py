"""Tests for accepted rider movement history."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from app.core.config import get_settings
from app.schemas.rider_location import RiderLocationRequest
from app.services.location_service import TRACK_HISTORY_LIMIT, rider_track_key, store_rider_location
from httpx import AsyncClient
from redis.asyncio import Redis


@pytest.fixture
def evaluation_enabled(monkeypatch):
    """Enable evaluation actor provisioning for location history tests."""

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
async def test_only_accepted_pings_enter_bounded_history(
    client: AsyncClient,
    redis_client: Redis,
    evaluation_enabled,
) -> None:
    """Duplicate and stale pings do not append movement history."""

    rider_id, token = await _rider(client)
    headers = {"Authorization": f"Bearer {token}"}
    first = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.631, "lng": 79.801, "seq": 1},
        headers=headers,
    )
    duplicate = await client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 28.632, "lng": 79.802, "seq": 1},
        headers=headers,
    )

    entries = await redis_client.lrange(rider_track_key(rider_id), 0, -1)

    assert first.json() == {"accepted": True}
    assert duplicate.json() == {"accepted": False}
    assert len(entries) == 1
    assert json.loads(entries[0])["lat"] == 28.631


@pytest.mark.asyncio
async def test_history_is_bounded_and_refreshes_ttl(
    redis_client: Redis,
    settings,
) -> None:
    """Accepted pings are capped at the history limit and get a five-minute TTL."""

    rider_id = UUID(int=987654)
    for sequence in range(1, TRACK_HISTORY_LIMIT + 6):
        result = await store_rider_location(
            redis_client,
            rider_id,
            RiderLocationRequest(
                lat=28.63 + sequence / 100000,
                lng=79.80,
                seq=sequence,
                recorded_at=datetime(2026, 1, 1, tzinfo=UTC),
            ),
            settings,
            received_at=datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=sequence),
        )
        assert result.accepted is True

    key = rider_track_key(rider_id)
    entries = await redis_client.lrange(key, 0, -1)

    assert len(entries) == TRACK_HISTORY_LIMIT
    assert json.loads(entries[0])["seq"] == 6
    assert json.loads(entries[-1])["seq"] == TRACK_HISTORY_LIMIT + 5
    assert 0 < await redis_client.ttl(key) <= 300
