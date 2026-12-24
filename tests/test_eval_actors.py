"""Evaluation actor provisioning contract tests."""

from __future__ import annotations

from uuid import UUID

import pytest
from app.core.config import Settings, get_settings
from app.core.security import decode_access_token
from app.models.user import Customer, Restaurant, Rider, User
from httpx import AsyncClient
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.fixture
def evaluation_enabled(monkeypatch):
    """Enable evaluation endpoints for one test and clear cached settings."""

    monkeypatch.setenv("ENABLE_EVAL_ENDPOINTS", "true")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.mark.asyncio
async def test_eval_actor_creation_returns_exact_contract(
    client: AsyncClient,
    settings: Settings,
    evaluation_enabled,
) -> None:
    """Verify actor creation returns the documented grouped response."""

    response = await client.post(
        "/api/eval/actors",
        json={
            "riders": 2,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 28.63, "lng": 79.80},
            "rider_capacity": 2,
        },
    )

    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"riders", "restaurants", "customers"}
    assert all(set(actor) == {"id", "token", "capacity"} for actor in body["riders"])
    assert all(set(actor) == {"id", "token"} for actor in body["restaurants"])
    assert all(set(actor) == {"id", "token"} for actor in body["customers"])
    assert all(actor["capacity"] == 2 for actor in body["riders"])

    roles = (("RIDER", "riders"), ("RESTAURANT", "restaurants"), ("CUSTOMER", "customers"))
    for role, key in roles:
        for actor in body[key]:
            claims = decode_access_token(actor["token"], settings=settings)
            assert claims.role == role
            assert str(claims.profile_id) == actor["id"]


@pytest.mark.asyncio
async def test_eval_actor_creation_persists_requested_counts_and_rider_state(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
    evaluation_enabled,
) -> None:
    """Verify actor records, capacity and rider online state are persisted."""

    response = await client.post(
        "/api/eval/actors",
        json={
            "riders": 3,
            "restaurants": 2,
            "customers": 4,
            "near": {"lat": 28.63, "lng": 79.80},
            "rider_capacity": 4,
        },
    )
    body = response.json()

    assert response.status_code == 201
    actor_tokens = [
        *(actor["token"] for actor in body["riders"]),
        *(actor["token"] for actor in body["restaurants"]),
        *(actor["token"] for actor in body["customers"]),
    ]
    actor_user_ids = [
        decode_access_token(token, settings=settings).user_id for token in actor_tokens
    ]
    rider_ids = [UUID(actor["id"]) for actor in body["riders"]]
    restaurant_ids = [UUID(actor["id"]) for actor in body["restaurants"]]
    customer_ids = [UUID(actor["id"]) for actor in body["customers"]]

    assert (
        await db_session.scalar(
            select(func.count()).select_from(User).where(User.id.in_(actor_user_ids))
        )
        == 9
    )
    assert (
        await db_session.scalar(
            select(func.count()).select_from(Rider).where(Rider.id.in_(rider_ids))
        )
        == 3
    )
    assert (
        await db_session.scalar(
            select(func.count()).select_from(Restaurant).where(Restaurant.id.in_(restaurant_ids))
        )
        == 2
    )
    assert (
        await db_session.scalar(
            select(func.count()).select_from(Customer).where(Customer.id.in_(customer_ids))
        )
        == 4
    )
    riders = (await db_session.scalars(select(Rider).where(Rider.id.in_(rider_ids)))).all()
    assert all(rider.capacity == 4 for rider in riders)
    assert all(rider.is_online and rider.active_reservations == 0 for rider in riders)
    assert len(body["riders"]) == 3


@pytest.mark.asyncio
async def test_eval_actor_creation_rejects_invalid_coordinates_and_counts(
    client: AsyncClient,
    evaluation_enabled,
) -> None:
    """Verify invalid coordinates and negative counts return validation errors."""

    invalid_coordinates = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 0,
            "customers": 0,
            "near": {"lat": 91, "lng": 79.80},
            "rider_capacity": 1,
        },
    )
    negative_count = await client.post(
        "/api/eval/actors",
        json={
            "riders": -1,
            "restaurants": 0,
            "customers": 0,
            "near": {"lat": 28.63, "lng": 79.80},
            "rider_capacity": 1,
        },
    )

    assert invalid_coordinates.status_code == 422
    assert negative_count.status_code == 422
    assert invalid_coordinates.json()["error"]["code"] == "VALIDATION_ERROR"
    assert negative_count.json()["error"]["code"] == "VALIDATION_ERROR"


@pytest.mark.asyncio
async def test_eval_endpoint_returns_404_when_disabled(client: AsyncClient) -> None:
    """Verify evaluation provisioning is unavailable by default."""

    get_settings.cache_clear()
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

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "NOT_FOUND"


def test_settings_accept_official_webhook_secret(monkeypatch) -> None:
    """Verify the official evaluation webhook secret passes configuration validation."""

    monkeypatch.setenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    assert Settings().payment_webhook_secret.get_secret_value() == "whsec_aiopen_r2_test"


@pytest.mark.asyncio
async def test_eval_rejects_latitude_redis_cannot_store(
    client: AsyncClient,
    evaluation_enabled,
) -> None:
    """Verify coordinates outside Redis GEO latitude bounds are rejected."""

    response = await client.post(
        "/api/eval/actors",
        json={"riders": 1, "near": {"lat": 86, "lng": 0}},
    )

    assert response.status_code == 422
