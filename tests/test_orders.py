"""Order creation, idempotency and ownership tests."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from app.core.config import Settings
from app.core.security import create_access_token
from app.infrastructure.database import create_session_factory, get_db_session
from app.main import create_app
from app.models.events import OrderEvent, OutboxEvent
from app.models.order import IdempotencyKey, Order, OrderItem
from app.models.payment import Payment
from app.models.user import Customer, Restaurant, User
from app.schemas.orders import CreateOrderRequest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


async def _seed_customer_and_restaurant(
    session: AsyncSession,
    *,
    suffix: str,
    second_customer: bool = False,
) -> tuple[User, Customer, Restaurant, Customer | None, User | None]:
    """Create committed-test-compatible actors for an order scenario."""

    customer_user = User(
        id=uuid4(),
        email=f"customer-{suffix}-{uuid4()}@test.local",
        password_hash="test-hash",
        role="CUSTOMER",
    )
    customer = Customer(id=uuid4(), user_id=customer_user.id, name="Customer")
    restaurant_user = User(
        id=uuid4(),
        email=f"restaurant-{suffix}-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RESTAURANT",
    )
    restaurant = Restaurant(
        id=uuid4(),
        user_id=restaurant_user.id,
        name="Restaurant",
        lat=28.63,
        lng=79.80,
    )
    other_user = None
    other_customer = None
    objects = [customer_user, customer, restaurant_user, restaurant]
    if second_customer:
        other_user = User(
            id=uuid4(),
            email=f"other-customer-{suffix}-{uuid4()}@test.local",
            password_hash="test-hash",
            role="CUSTOMER",
        )
        other_customer = Customer(id=uuid4(), user_id=other_user.id, name="Other")
        objects.extend([other_user, other_customer])
    session.add_all(objects)
    await session.flush()
    return customer_user, customer, restaurant, other_customer, other_user


async def _cleanup_concurrent_scenario(session_factory) -> None:
    """Remove only the uniquely labeled committed concurrency-test records."""

    async with session_factory() as session:
        user_ids = list(
            (
                await session.scalars(
                    select(User.id).where(User.email.like("%customer-concurrent-%"))
                )
            ).all()
        )
        customer_ids = list(
            (
                await session.scalars(
                    select(Customer.id).where(Customer.user_id.in_(user_ids))
                )
            ).all()
        )
        restaurant_user_ids = list(
            (
                await session.scalars(
                    select(User.id).where(User.email.like("%restaurant-concurrent-%"))
                )
            ).all()
        )
        restaurant_ids = list(
            (
                await session.scalars(
                    select(Restaurant.id).where(Restaurant.user_id.in_(restaurant_user_ids))
                )
            ).all()
        )
        order_ids = list(
            (
                await session.scalars(
                    select(Order.id).where(Order.customer_id.in_(customer_ids))
                )
            ).all()
        )
        if order_ids:
            await session.execute(
                delete(IdempotencyKey).where(IdempotencyKey.order_id.in_(order_ids))
            )
            await session.execute(delete(Payment).where(Payment.order_id.in_(order_ids)))
            await session.execute(delete(OrderEvent).where(OrderEvent.order_id.in_(order_ids)))
            await session.execute(delete(OutboxEvent).where(OutboxEvent.order_id.in_(order_ids)))
            await session.execute(delete(OrderItem).where(OrderItem.order_id.in_(order_ids)))
            await session.execute(delete(Order).where(Order.id.in_(order_ids)))
        if customer_ids:
            await session.execute(
                delete(IdempotencyKey).where(IdempotencyKey.customer_id.in_(customer_ids))
            )
            await session.execute(delete(Customer).where(Customer.id.in_(customer_ids)))
        if restaurant_ids:
            await session.execute(delete(Restaurant).where(Restaurant.id.in_(restaurant_ids)))
        if user_ids or restaurant_user_ids:
            await session.execute(delete(User).where(User.id.in_(user_ids + restaurant_user_ids)))
        await session.commit()


def _token(settings: Settings, user: User, customer: Customer) -> str:
    """Mint a customer token for a seeded customer profile."""

    return create_access_token(
        user_id=user.id,
        role="CUSTOMER",
        profile_id=customer.id,
        settings=settings,
    )


def _order_body(restaurant_id: UUID) -> dict:
    """Return a valid order payload."""

    return {
        "restaurant_id": str(restaurant_id),
        "items": [{"name": "Paneer roll", "quantity": 2, "unit_price": 120}],
        "delivery_location": {"lat": 28.63, "lng": 79.80},
        "delivery_address": "1 Test Street",
    }


@pytest.mark.asyncio
async def test_create_and_read_order(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Create an order with its payment, event and outbox row and read it back."""

    user, customer, restaurant, _, _ = await _seed_customer_and_restaurant(
        db_session, suffix="create-read"
    )
    headers = {
        "Authorization": f"Bearer {_token(settings, user, customer)}",
        "Idempotency-Key": "create-read-key",
    }

    created = await client.post("/api/orders", json=_order_body(restaurant.id), headers=headers)

    assert created.status_code == 201
    assert created.json()["status"] == "PENDING_PAYMENT"
    assert created.json()["total"] == 240

    read = await client.get(
        f"/api/orders/{created.json()['id']}",
        headers={"Authorization": headers["Authorization"]},
    )

    assert read.status_code == 200
    assert read.json()["total"] == 240
    assert read.json()["items"] == [
        {"name": "Paneer roll", "quantity": 2, "unit_price": 120}
    ]
    assert read.json()["assignment"] is None


@pytest.mark.asyncio
async def test_idempotency_replays_and_rejects_changed_body(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify a key replays the stored response and rejects a different body."""

    user, customer, restaurant, _, _ = await _seed_customer_and_restaurant(
        db_session, suffix="idempotency"
    )
    token = _token(settings, user, customer)
    headers = {"Authorization": f"Bearer {token}", "Idempotency-Key": "same-key"}
    body = _order_body(restaurant.id)

    first = await client.post("/api/orders", json=body, headers=headers)
    replay = await client.post("/api/orders", json=body, headers=headers)
    changed = await client.post(
        "/api/orders",
        json={**body, "delivery_address": "Changed address"},
        headers=headers,
    )

    assert first.status_code == replay.status_code == 201
    assert first.json() == replay.json()
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"


@pytest.mark.asyncio
async def test_idempotency_key_is_scoped_to_customer(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify two customers may independently reuse the same idempotency key."""

    user, customer, restaurant, other_customer, other_user = await _seed_customer_and_restaurant(
        db_session, suffix="customer-scope", second_customer=True
    )
    assert other_customer is not None and other_user is not None
    body = _order_body(restaurant.id)

    first = await client.post(
        "/api/orders",
        json=body,
        headers={
            "Authorization": f"Bearer {_token(settings, user, customer)}",
            "Idempotency-Key": "shared-key",
        },
    )
    second = await client.post(
        "/api/orders",
        json=body,
        headers={
            "Authorization": f"Bearer {_token(settings, other_user, other_customer)}",
            "Idempotency-Key": "shared-key",
        },
    )

    assert first.status_code == second.status_code == 201
    assert first.json()["id"] != second.json()["id"]


@pytest.mark.asyncio
async def test_order_read_ownership_and_missing_key(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify missing keys, unrelated customers and unknown orders use the contract."""

    user, customer, restaurant, other_customer, other_user = await _seed_customer_and_restaurant(
        db_session, suffix="ownership", second_customer=True
    )
    assert other_customer is not None and other_user is not None
    token = _token(settings, user, customer)
    body = _order_body(restaurant.id)

    missing_key = await client.post(
        "/api/orders", json=body, headers={"Authorization": f"Bearer {token}"}
    )
    created = await client.post(
        "/api/orders",
        json=body,
        headers={"Authorization": f"Bearer {token}", "Idempotency-Key": "owner-key"},
    )
    order_id = created.json()["id"]
    forbidden = await client.get(
        f"/api/orders/{order_id}",
        headers={
            "Authorization": f"Bearer {_token(settings, other_user, other_customer)}"
        },
    )
    unknown = await client.get(
        f"/api/orders/{uuid4()}", headers={"Authorization": f"Bearer {token}"}
    )

    assert missing_key.status_code == 400
    assert missing_key.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"
    assert forbidden.status_code == 403
    assert unknown.status_code == 404
    assert unknown.json()["error"]["code"] == "ORDER_NOT_FOUND"


@pytest.mark.asyncio
async def test_concurrent_identical_requests_create_one_order(
    database_engine: AsyncEngine,
    settings: Settings,
) -> None:
    """Verify concurrent identical requests share one committed response."""

    session_factory = create_session_factory(database_engine)
    await _cleanup_concurrent_scenario(session_factory)
    async with session_factory() as seed_session:
        user, customer, restaurant, _, _ = await _seed_customer_and_restaurant(
            seed_session, suffix="concurrent"
        )
        await seed_session.commit()

    token = _token(settings, user, customer)
    body = _order_body(restaurant.id)

    async def request_once() -> tuple[int, dict]:
        application = create_app()

        async def override_db_session():
            async with session_factory() as request_session:
                yield request_session

        application.dependency_overrides[get_db_session] = override_db_session
        async with AsyncClient(
            transport=ASGITransport(app=application, raise_app_exceptions=False),
            base_url="http://testserver",
        ) as request_client:
            response = await request_client.post(
                "/api/orders",
                json=body,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Idempotency-Key": "concurrent-key",
                },
            )
        return response.status_code, response.json()

    try:
        responses = await asyncio.gather(*(request_once() for _ in range(5)))

        assert [status for status, _ in responses] == [201] * 5
        response_bodies = [body for _, body in responses]
        assert len({body["id"] for body in response_bodies}) == 1
        assert len({body["total"] for body in response_bodies}) == 1

        async with session_factory() as verify_session:
            count = await verify_session.scalar(
                select(func.count())
                .select_from(IdempotencyKey)
                .where(
                    IdempotencyKey.customer_id == customer.id,
                    IdempotencyKey.key == "concurrent-key",
                )
            )
        assert count == 1
    finally:
        await _cleanup_concurrent_scenario(session_factory)


def test_canonical_order_payload_normalizes_price_spelling() -> None:
    """Verify 120 and 120.00 produce the same validated request representation."""

    first = CreateOrderRequest.model_validate(
        {
            "restaurant_id": str(uuid4()),
            "items": [{"name": "Roll", "quantity": 1, "unit_price": 120}],
            "delivery_location": {"lat": 28.63, "lng": 79.80},
        }
    )
    second = CreateOrderRequest.model_validate(
        {
            "restaurant_id": str(first.restaurant_id),
            "items": [{"name": "Roll", "quantity": 1, "unit_price": "120.00"}],
            "delivery_location": {"lat": 28.63, "lng": 79.80},
        }
    )

    assert first.items[0].unit_price == second.items[0].unit_price == Decimal("120.00")
