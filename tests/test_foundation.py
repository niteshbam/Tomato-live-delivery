"""Foundation tests for the database schema and public API shell."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from app.api import health
from app.models.dispatch import Assignment, RiderOffer
from app.models.order import Order
from app.models.payment import Payment, PaymentEvent
from app.models.user import Customer, Restaurant, Rider, User
from app.schemas.evaluation import EvaluationActorsRequest
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import inspect
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


async def _create_actor_set(session: AsyncSession, *, rider_count: int = 1):
    """Create the profiles needed by order, dispatch and payment tests."""

    customer_user = User(
        id=uuid4(),
        email=f"customer-{uuid4()}@test.local",
        password_hash="test-hash",
        role="CUSTOMER",
    )
    customer = Customer(id=uuid4(), user_id=customer_user.id, name="Test Customer")
    restaurant_user = User(
        id=uuid4(),
        email=f"restaurant-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RESTAURANT",
    )
    restaurant = Restaurant(
        id=uuid4(),
        user_id=restaurant_user.id,
        name="Test Restaurant",
        lat=28.63,
        lng=79.80,
    )
    riders = []
    rider_users = []
    for _ in range(rider_count):
        rider_user = User(
            id=uuid4(),
            email=f"rider-{uuid4()}@test.local",
            password_hash="test-hash",
            role="RIDER",
        )
        rider_users.append(rider_user)
        riders.append(
            Rider(
                id=uuid4(),
                user_id=rider_user.id,
                capacity=2,
                active_reservations=0,
                is_online=True,
            )
        )
    session.add_all(
        [customer_user, customer, restaurant_user, restaurant, *rider_users, *riders]
    )
    await session.flush()
    return customer, restaurant, riders


async def _create_order(
    session: AsyncSession,
    customer: Customer,
    restaurant: Restaurant,
) -> Order:
    """Create a valid pending order for constraint tests."""

    order = Order(
        id=uuid4(),
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        total=Decimal("10.00"),
        delivery_lat=28.64,
        delivery_lng=79.81,
    )
    session.add(order)
    await session.flush()
    return order


@pytest.mark.asyncio
async def test_all_expected_tables_exist(database_engine: AsyncEngine) -> None:
    """Verify that Alembic created the complete Phase 1 schema."""

    expected_tables = {
        "users",
        "customers",
        "restaurants",
        "riders",
        "orders",
        "order_items",
        "idempotency_keys",
        "payments",
        "payment_events",
        "rider_offers",
        "assignments",
        "outbox_events",
        "order_events",
    }

    async with database_engine.connect() as connection:
        table_names = await connection.run_sync(
            lambda sync_connection: set(inspect(sync_connection).get_table_names())
        )

    table_names.discard("alembic_version")
    assert table_names == expected_tables


@pytest.mark.asyncio
async def test_negative_active_reservations_are_rejected(db_session: AsyncSession) -> None:
    """Verify that rider reservations cannot be negative."""

    user = User(
        id=uuid4(),
        email=f"negative-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RIDER",
    )
    rider = Rider(
        id=uuid4(),
        user_id=user.id,
        capacity=1,
        active_reservations=-1,
    )
    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            db_session.add_all([user, rider])
            await db_session.flush()


@pytest.mark.asyncio
async def test_active_reservations_cannot_exceed_capacity(db_session: AsyncSession) -> None:
    """Verify that rider reservations cannot exceed rider capacity."""

    user = User(
        id=uuid4(),
        email=f"capacity-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RIDER",
    )
    rider = Rider(
        id=uuid4(),
        user_id=user.id,
        capacity=1,
        active_reservations=2,
    )
    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            db_session.add_all([user, rider])
            await db_session.flush()


@pytest.mark.asyncio
async def test_duplicate_active_assignments_are_rejected(db_session: AsyncSession) -> None:
    """Verify that an order can have only one active assignment."""

    customer, restaurant, riders = await _create_actor_set(db_session, rider_count=2)
    order = await _create_order(db_session, customer, restaurant)
    expires_at = datetime.now(UTC) + timedelta(minutes=5)
    offers = [
        RiderOffer(
            id=uuid4(),
            order_id=order.id,
            rider_id=rider.id,
            status="ACCEPTED",
            expires_at=expires_at,
        )
        for rider in riders
    ]
    db_session.add_all(offers)
    await db_session.flush()

    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            db_session.add_all(
                [
                    Assignment(
                        id=uuid4(),
                        order_id=order.id,
                        rider_id=riders[0].id,
                        offer_id=offers[0].id,
                        status="ACTIVE",
                    ),
                    Assignment(
                        id=uuid4(),
                        order_id=order.id,
                        rider_id=riders[1].id,
                        offer_id=offers[1].id,
                        status="ACTIVE",
                    ),
                ]
            )
            await db_session.flush()


@pytest.mark.asyncio
async def test_duplicate_pending_offers_are_rejected(db_session: AsyncSession) -> None:
    """Verify that an order can have only one pending rider offer."""

    customer, restaurant, riders = await _create_actor_set(db_session, rider_count=2)
    order = await _create_order(db_session, customer, restaurant)
    expires_at = datetime.now(UTC) + timedelta(minutes=5)
    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            db_session.add_all(
                [
                    RiderOffer(
                        id=uuid4(),
                        order_id=order.id,
                        rider_id=riders[0].id,
                        status="PENDING",
                        expires_at=expires_at,
                    ),
                    RiderOffer(
                        id=uuid4(),
                        order_id=order.id,
                        rider_id=riders[1].id,
                        status="PENDING",
                        expires_at=expires_at,
                    ),
                ]
            )
            await db_session.flush()


@pytest.mark.asyncio
async def test_duplicate_payment_event_ids_are_rejected(db_session: AsyncSession) -> None:
    """Verify that payment provider events are idempotent by event ID."""

    customer, restaurant, _ = await _create_actor_set(db_session)
    order = await _create_order(db_session, customer, restaurant)
    payment = Payment(
        id=uuid4(),
        order_id=order.id,
        amount=Decimal("10.00"),
        status="PENDING",
    )
    db_session.add(payment)
    await db_session.flush()

    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            db_session.add_all(
                [
                    PaymentEvent(
                        provider_event_id="duplicate-event",
                        payment_id=payment.id,
                        payload={},
                    ),
                    PaymentEvent(
                        provider_event_id="duplicate-event",
                        payment_id=payment.id,
                        payload={},
                    ),
                ]
            )
            await db_session.flush()


@pytest.mark.asyncio
async def test_health_endpoint_reports_healthy_dependencies(
    client: AsyncClient,
    monkeypatch,
) -> None:
    """Verify readiness returns 200 only when both dependency checks succeed."""

    database_ping = AsyncMock()
    redis_ping = AsyncMock()
    monkeypatch.setattr(health, "ping_database", database_ping)
    monkeypatch.setattr(health, "ping_redis", redis_ping)

    response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "database": {"status": "ok"},
        "redis": {"status": "ok"},
    }


@pytest.mark.asyncio
async def test_health_endpoint_reports_degraded_dependency(
    client: AsyncClient,
    monkeypatch,
) -> None:
    """Verify readiness returns 503 with an individual dependency failure."""

    database_ping = AsyncMock(side_effect=RuntimeError("database unavailable"))
    redis_ping = AsyncMock()
    monkeypatch.setattr(health, "ping_database", database_ping)
    monkeypatch.setattr(health, "ping_redis", redis_ping)

    response = await client.get("/health")

    assert response.status_code == 503
    assert response.json()["status"] == "degraded"
    assert response.json()["database"] == {"status": "error"}
    assert response.json()["redis"] == {"status": "ok"}


@pytest.mark.asyncio
async def test_swagger_and_openapi_are_available(client: AsyncClient) -> None:
    """Verify the public documentation endpoints."""

    docs_response = await client.get("/docs")
    openapi_response = await client.get("/openapi.json")

    assert docs_response.status_code == 200
    assert openapi_response.status_code == 200
    assert "/health" in openapi_response.json()["paths"]
    assert "/api/eval/actors" in openapi_response.json()["paths"]


@pytest.mark.asyncio
async def test_not_found_uses_error_envelope(client: AsyncClient) -> None:
    """Verify unknown routes use the standardized not-found response."""

    response = await client.get("/does-not-exist")

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "NOT_FOUND"
    assert set(response.json()["error"]) == {"code", "message", "details"}


@pytest.mark.asyncio
async def test_validation_failure_uses_error_envelope(
    app,
    client: AsyncClient,
) -> None:
    """Verify malformed requests use the standardized validation response."""

    async def validation_target(payload: EvaluationActorsRequest) -> dict:
        return payload.model_dump()

    app.add_api_route("/test/validation", validation_target, methods=["POST"])
    response = await client.post("/test/validation", json={})

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "VALIDATION_ERROR"
    assert "errors" in response.json()["error"]["details"]


@pytest.mark.asyncio
async def test_unhandled_failure_hides_traceback(
    app: FastAPI,
    client: AsyncClient,
) -> None:
    """Verify unexpected exceptions return a safe 500 envelope."""

    async def fail() -> None:
        raise RuntimeError("secret implementation detail")

    app.add_api_route("/test/failure", fail, methods=["GET"])
    response = await client.get("/test/failure")

    assert response.status_code == 500
    assert response.json() == {
        "error": {
            "code": "INTERNAL_ERROR",
            "message": "Internal server error",
            "details": {},
        }
    }
    assert "secret implementation detail" not in response.text


@pytest.mark.asyncio
async def test_supplied_request_id_is_propagated(client: AsyncClient) -> None:
    """Verify that a caller-provided request ID is returned unchanged."""

    request_id = "foundation-request-123"
    response = await client.get("/docs", headers={"X-Request-ID": request_id})

    assert response.status_code == 200
    assert response.headers["X-Request-ID"] == request_id


@pytest.mark.asyncio
async def test_missing_request_id_is_generated(client: AsyncClient) -> None:
    """Verify that requests without an ID receive a UUID response header."""

    response = await client.get("/docs")

    assert response.status_code == 200
    generated_request_id = response.headers["X-Request-ID"]
    UUID(generated_request_id)
