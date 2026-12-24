"""Order state-machine, cancellation and reservation-release tests."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from app.core.config import Settings
from app.core.exceptions import AppError
from app.core.security import CurrentActor, create_access_token
from app.infrastructure.database import create_session_factory
from app.models.dispatch import Assignment, RiderOffer
from app.models.events import OrderEvent, OutboxEvent
from app.models.order import Order
from app.models.payment import Payment
from app.models.user import Customer, Restaurant, Rider, User
from app.services.order_service import transition_order
from httpx import AsyncClient
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


async def _seed_order(
    session: AsyncSession,
    *,
    status: str = "PLACED",
    payment_status: str = "SUCCEEDED",
    dispatch_status: str = "NOT_STARTED",
) -> tuple[User, Customer, User, Restaurant, User, Rider, Order, Payment]:
    """Create a customer, restaurant, rider and order graph for a transition test."""

    customer_user = User(
        id=uuid4(),
        email=f"status-customer-{uuid4()}@test.local",
        password_hash="test-hash",
        role="CUSTOMER",
    )
    customer = Customer(id=uuid4(), user_id=customer_user.id, name="Status Customer")
    restaurant_user = User(
        id=uuid4(),
        email=f"status-restaurant-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RESTAURANT",
    )
    restaurant = Restaurant(
        id=uuid4(),
        user_id=restaurant_user.id,
        name="Status Restaurant",
        lat=28.63,
        lng=79.80,
    )
    rider_user = User(
        id=uuid4(),
        email=f"status-rider-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RIDER",
    )
    rider = Rider(
        id=uuid4(),
        user_id=rider_user.id,
        capacity=2,
        active_reservations=0,
        is_online=True,
    )
    order = Order(
        id=uuid4(),
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        status=status,
        payment_status=payment_status,
        dispatch_status=dispatch_status,
        total="10.00",
        delivery_lat=28.64,
        delivery_lng=79.81,
    )
    payment = Payment(
        id=uuid4(),
        order_id=order.id,
        amount="10.00",
        status=payment_status,
    )
    session.add_all(
        [
            customer_user,
            customer,
            restaurant_user,
            restaurant,
            rider_user,
            rider,
            order,
            payment,
        ]
    )
    await session.flush()
    return customer_user, customer, restaurant_user, restaurant, rider_user, rider, order, payment


def _token(settings: Settings, user: User, role: str, profile_id: UUID) -> str:
    """Mint a token for a seeded role profile."""

    return create_access_token(
        user_id=user.id,
        role=role,
        profile_id=profile_id,
        settings=settings,
    )


@pytest.mark.asyncio
async def test_restaurant_can_accept_and_ready_order_atomically(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify the restaurant path and READY dispatch outbox side effect."""

    _, _, restaurant_user, restaurant, _, _, order, _ = await _seed_order(db_session)
    headers = {
        "Authorization": f"Bearer {_token(settings, restaurant_user, 'RESTAURANT', restaurant.id)}"
    }

    accepted = await client.post(
        f"/api/orders/{order.id}/status",
        json={"status": "ACCEPTED"},
        headers=headers,
    )
    ready = await client.post(
        f"/api/orders/{order.id}/status",
        json={"status": "READY"},
        headers=headers,
    )

    assert accepted.status_code == 200
    assert ready.status_code == 200
    assert ready.json() == {"id": str(order.id), "status": "READY"}
    assert order.status == "READY"
    assert order.dispatch_status == "SEARCHING"
    outbox_types = (
        await db_session.scalars(
            select(OutboxEvent.event_type).where(OutboxEvent.order_id == order.id)
        )
    ).all()
    assert outbox_types.count("OrderStatusChanged") == 2
    assert outbox_types.count("OrderReady") == 1
    assert (
        await db_session.scalar(
            select(OrderEvent.event_type).where(OrderEvent.order_id == order.id)
        )
        == "ORDER_STATUS_CHANGED"
    )


@pytest.mark.asyncio
async def test_unpaid_and_invalid_transitions_return_conflicts(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify unpaid lifecycle transitions and unsupported transitions are rejected."""

    _, _, restaurant_user, restaurant, _, _, unpaid, _ = await _seed_order(
        db_session, payment_status="PENDING"
    )
    headers = {
        "Authorization": f"Bearer {_token(settings, restaurant_user, 'RESTAURANT', restaurant.id)}"
    }

    unpaid_response = await client.post(
        f"/api/orders/{unpaid.id}/status",
        json={"status": "ACCEPTED"},
        headers=headers,
    )
    invalid_response = await client.post(
        f"/api/orders/{unpaid.id}/status",
        json={"status": "DELIVERED"},
        headers=headers,
    )

    assert unpaid_response.status_code == 409
    assert unpaid_response.json()["error"]["code"] == "ORDER_NOT_PAID"
    assert invalid_response.status_code == 409
    assert invalid_response.json()["error"]["code"] == "INVALID_ORDER_TRANSITION"


@pytest.mark.asyncio
async def test_restaurant_cancel_requires_reason_and_releases_pending_offer(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify cancellation validation and exactly-once pending-offer release."""

    _, _, restaurant_user, restaurant, _, rider, order, _ = await _seed_order(
        db_session, status="READY", dispatch_status="OFFERED"
    )
    rider.active_reservations = 1
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        status="PENDING",
        expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )
    db_session.add(offer)
    await db_session.flush()
    headers = {
        "Authorization": f"Bearer {_token(settings, restaurant_user, 'RESTAURANT', restaurant.id)}"
    }

    missing_reason = await client.post(
        f"/api/orders/{order.id}/status",
        json={"status": "CANCELLED"},
        headers=headers,
    )
    cancelled = await client.post(
        f"/api/orders/{order.id}/status",
        json={"status": "CANCELLED", "cancel_reason": "Restaurant closed"},
        headers=headers,
    )

    assert missing_reason.status_code == 422
    assert missing_reason.json()["error"]["code"] == "CANCEL_REASON_REQUIRED"
    assert cancelled.status_code == 200
    assert order.status == "CANCELLED"
    assert order.dispatch_status == "NOT_STARTED"
    assert offer.status == "CANCELLED"
    assert rider.active_reservations == 0


@pytest.mark.asyncio
async def test_delivery_completes_assignment_and_releases_capacity_once(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify pickup/delivery require the active rider and release once on delivery."""

    _, _, _, _, rider_user, rider, order, _ = await _seed_order(
        db_session, status="READY", dispatch_status="ASSIGNED"
    )
    rider.active_reservations = 1
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        status="ACCEPTED",
        expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )
    assignment = Assignment(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        offer_id=offer.id,
        status="ACTIVE",
    )
    db_session.add_all([offer, assignment])
    await db_session.flush()
    headers = {
        "Authorization": f"Bearer {_token(settings, rider_user, 'RIDER', rider.id)}"
    }

    picked_up = await client.post(
        f"/api/orders/{order.id}/status",
        json={"status": "PICKED_UP"},
        headers=headers,
    )
    delivered = await client.post(
        f"/api/orders/{order.id}/status",
        json={"status": "DELIVERED"},
        headers=headers,
    )

    assert picked_up.status_code == 200
    assert delivered.status_code == 200
    assert order.status == "DELIVERED"
    assert assignment.status == "COMPLETED"
    assert assignment.completed_at is not None
    assert rider.active_reservations == 0


@pytest.mark.asyncio
async def test_cancel_failure_rolls_back_status_and_outbox(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
    monkeypatch,
) -> None:
    """Verify a dispatch failure rolls back both the status and all outbox rows."""

    _, _, restaurant_user, restaurant, _, _, order, _ = await _seed_order(
        db_session, status="ACCEPTED"
    )
    order_id = order.id
    import app.services.order_service as order_service_module

    async def fail_release(*args, **kwargs) -> None:
        raise RuntimeError("forced dispatch failure")

    monkeypatch.setattr(order_service_module, "release_order_reservations", fail_release)
    response = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED", "cancel_reason": "Test failure"},
        headers={
            "Authorization": (
                f"Bearer {_token(settings, restaurant_user, 'RESTAURANT', restaurant.id)}"
            )
        },
    )

    assert response.status_code == 500
    rolled_back_status = await db_session.scalar(
        select(Order.status).where(Order.id == order_id)
    )
    assert rolled_back_status == "ACCEPTED"
    assert (
        await db_session.scalar(
            select(OutboxEvent.id).where(OutboxEvent.order_id == order_id)
        )
        is None
    )


@pytest.mark.asyncio
async def test_concurrent_cancellation_releases_capacity_once(
    database_engine: AsyncEngine,
) -> None:
    """Verify two committed sessions cannot release one reservation twice."""

    session_factory = create_session_factory(database_engine)
    async with session_factory() as seed_session:
        (
            customer_user,
            customer,
            restaurant_user,
            restaurant,
            rider_user,
            rider,
            order,
            _,
        ) = await _seed_order(
            seed_session, status="READY", dispatch_status="ASSIGNED"
        )
        admin_user = User(
            id=uuid4(),
            email=f"status-admin-{uuid4()}@test.local",
            password_hash="test-hash",
            role="ADMIN",
        )
        seed_session.add(admin_user)
        rider.active_reservations = 1
        offer = RiderOffer(
            id=uuid4(),
            order_id=order.id,
            rider_id=rider.id,
            status="ACCEPTED",
            expires_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        assignment = Assignment(
            id=uuid4(),
            order_id=order.id,
            rider_id=rider.id,
            offer_id=offer.id,
            status="ACTIVE",
        )
        seed_session.add_all([offer, assignment])
        await seed_session.commit()
        order_id = order.id
        rider_id = rider.id
        admin_user_id = admin_user.id
        cleanup_ids = {
            "customer": customer.id,
            "restaurant": restaurant.id,
            "rider": rider.id,
            "customer_user": customer_user.id,
            "restaurant_user": restaurant_user.id,
            "rider_user": rider_user.id,
            "admin_user": admin_user.id,
        }

    admin = CurrentActor(admin_user_id, "ADMIN", uuid4())

    async def cancel_once() -> str:
        async with session_factory() as session:
            try:
                await transition_order(
                    session,
                    order_id,
                    "CANCELLED",
                    actor=admin,
                    cancel_reason="Concurrent test",
                )
            except AppError as exc:
                return exc.code
        return "OK"

    results = await asyncio.gather(cancel_once(), cancel_once())

    assert sorted(results) == ["INVALID_ORDER_TRANSITION", "OK"]
    async with session_factory() as verify_session:
        verified_rider = await verify_session.get(Rider, rider_id)
        verified_order = await verify_session.get(Order, order_id)
        verified_assignment = await verify_session.scalar(
            select(Assignment).where(Assignment.order_id == order_id)
        )
    assert verified_order is not None and verified_order.status == "CANCELLED"
    assert verified_rider is not None and verified_rider.active_reservations == 0
    assert verified_assignment is not None and verified_assignment.status == "CANCELLED"

    async with session_factory() as cleanup_session:
        await cleanup_session.execute(delete(OrderEvent).where(OrderEvent.order_id == order_id))
        await cleanup_session.execute(delete(OutboxEvent).where(OutboxEvent.order_id == order_id))
        await cleanup_session.execute(delete(Assignment).where(Assignment.order_id == order_id))
        await cleanup_session.execute(delete(RiderOffer).where(RiderOffer.order_id == order_id))
        await cleanup_session.execute(delete(Payment).where(Payment.order_id == order_id))
        await cleanup_session.execute(delete(Order).where(Order.id == order_id))
        await cleanup_session.execute(
            delete(Customer).where(Customer.id == cleanup_ids["customer"])
        )
        await cleanup_session.execute(
            delete(Restaurant).where(Restaurant.id == cleanup_ids["restaurant"])
        )
        await cleanup_session.execute(delete(Rider).where(Rider.id == cleanup_ids["rider"]))
        await cleanup_session.execute(
            delete(User).where(
                User.id.in_(
                    [
                        cleanup_ids["customer_user"],
                        cleanup_ids["restaurant_user"],
                        cleanup_ids["rider_user"],
                        cleanup_ids["admin_user"],
                    ]
                )
            )
        )
        await cleanup_session.commit()
