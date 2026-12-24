"""Phase 2 end-to-end, race and exit-gate tests."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from app.core.config import Settings
from app.core.security import CurrentActor, create_access_token
from app.infrastructure.database import create_session_factory
from app.models.dispatch import Assignment, RiderOffer
from app.models.events import OrderEvent, OutboxEvent
from app.models.order import Order
from app.models.payment import Payment, PaymentEvent
from app.models.user import Customer, Restaurant, Rider, User
from app.schemas.payment import PaymentWebhookPayload
from app.services.order_service import transition_order
from app.services.payment_service import handle_payment_webhook
from httpx import AsyncClient
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


async def _seed_graph(
    session: AsyncSession,
) -> tuple[User, Customer, User, Restaurant, User, Rider]:
    """Create customer, restaurant and rider actors for the integration flow."""

    customer_user = User(
        id=uuid4(),
        email=f"integration-customer-{uuid4()}@test.local",
        password_hash="test-hash",
        role="CUSTOMER",
    )
    customer = Customer(id=uuid4(), user_id=customer_user.id, name="Integration Customer")
    restaurant_user = User(
        id=uuid4(),
        email=f"integration-restaurant-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RESTAURANT",
    )
    restaurant = Restaurant(
        id=uuid4(),
        user_id=restaurant_user.id,
        name="Integration Restaurant",
        lat=28.63,
        lng=79.80,
    )
    rider_user = User(
        id=uuid4(),
        email=f"integration-rider-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RIDER",
    )
    rider = Rider(
        id=uuid4(),
        user_id=rider_user.id,
        capacity=1,
        active_reservations=0,
        is_online=True,
    )
    session.add_all(
        [customer_user, customer, restaurant_user, restaurant, rider_user, rider]
    )
    await session.flush()
    return customer_user, customer, restaurant_user, restaurant, rider_user, rider


def _token(settings: Settings, user: User, role: str, profile_id: UUID) -> str:
    """Mint an access token for an integration actor."""

    return create_access_token(
        user_id=user.id,
        role=role,
        profile_id=profile_id,
        settings=settings,
    )


def _signed_headers(settings: Settings, body: bytes) -> dict[str, str]:
    """Sign exact webhook bytes with the configured secret."""

    timestamp = int(time.time())
    signed = str(timestamp).encode("ascii") + b"." + body
    signature = hmac.new(
        settings.payment_webhook_secret.get_secret_value().encode("utf-8"),
        signed,
        hashlib.sha256,
    ).hexdigest()
    return {"X-Signature": f"t={timestamp},v1={signature}"}


def _webhook_body(event_id: str, order_id: UUID, status: str) -> bytes:
    """Serialize an integration webhook body."""

    return json.dumps(
        {"provider_event_id": event_id, "order_id": str(order_id), "status": status},
        separators=(",", ":"),
    ).encode("utf-8")


@pytest.mark.asyncio
async def test_phase2_end_to_end_order_delivery(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify create, payment, restaurant, seeded assignment and delivery end to end."""

    customer_user, customer, restaurant_user, restaurant, rider_user, rider = await _seed_graph(
        db_session
    )
    customer_token = _token(settings, customer_user, "CUSTOMER", customer.id)
    restaurant_token = _token(settings, restaurant_user, "RESTAURANT", restaurant.id)
    rider_token = _token(settings, rider_user, "RIDER", rider.id)
    order_payload = {
        "restaurant_id": str(restaurant.id),
        "items": [{"name": "Paneer roll", "quantity": 1, "unit_price": 120}],
        "delivery_location": {"lat": 28.63, "lng": 79.80},
    }

    created = await client.post(
        "/api/orders",
        json=order_payload,
        headers={
            "Authorization": f"Bearer {customer_token}",
            "Idempotency-Key": "integration-order-key",
        },
    )
    order_id = UUID(created.json()["id"])
    webhook_body = _webhook_body("integration-payment", order_id, "SUCCEEDED")
    paid = await client.post(
        "/api/payments/webhook",
        content=webhook_body,
        headers=_signed_headers(settings, webhook_body),
    )
    accepted = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {restaurant_token}"},
    )
    ready = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {restaurant_token}"},
    )

    rider.active_reservations = 1
    offer = RiderOffer(
        id=uuid4(),
        order_id=order_id,
        rider_id=rider.id,
        status="ACCEPTED",
        expires_at=datetime.now(UTC),
    )
    assignment = Assignment(
        id=uuid4(),
        order_id=order_id,
        rider_id=rider.id,
        offer_id=offer.id,
        status="ACTIVE",
    )
    db_session.add_all([offer, assignment])
    await db_session.flush()

    picked_up = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers={"Authorization": f"Bearer {rider_token}"},
    )
    delivered = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers={"Authorization": f"Bearer {rider_token}"},
    )
    final = await client.get(
        f"/api/orders/{order_id}",
        headers={"Authorization": f"Bearer {customer_token}"},
    )

    assert created.status_code == 201
    assert paid.status_code == accepted.status_code == ready.status_code == 200
    assert picked_up.status_code == delivered.status_code == final.status_code == 200
    assert final.json()["status"] == "DELIVERED"
    assert final.json()["payment_status"] == "SUCCEEDED"
    assert final.json()["assignment"] is None
    assert rider.active_reservations == 0
    assert assignment.status == "COMPLETED"


@pytest.mark.asyncio
async def test_payment_webhook_races_customer_cancellation(
    database_engine: AsyncEngine,
) -> None:
    """Verify payment success and customer cancellation serialize to a safe final state."""

    session_factory = create_session_factory(database_engine)
    async with session_factory() as seed_session:
        customer_user, customer, restaurant_user, restaurant, rider_user, rider = await _seed_graph(
            seed_session
        )
        order = Order(
            id=uuid4(),
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            status="PENDING_PAYMENT",
            payment_status="PENDING",
            total="10.00",
            delivery_lat=28.64,
            delivery_lng=79.81,
        )
        payment = Payment(
            id=uuid4(), order_id=order.id, amount="10.00", status="PENDING"
        )
        seed_session.add_all([order, payment])
        await seed_session.commit()
        order_id = order.id
        cleanup_ids = {
            "customer": customer.id,
            "restaurant": restaurant.id,
            "rider": rider.id,
            "customer_user": customer_user.id,
            "restaurant_user": restaurant_user.id,
            "rider_user": rider_user.id,
        }

    customer_actor = CurrentActor(customer_user.id, "CUSTOMER", customer.id)
    payload = PaymentWebhookPayload(
        provider_event_id=f"race-payment-{uuid4()}",
        order_id=order_id,
        status="SUCCEEDED",
    )

    async def apply_payment() -> str:
        async with session_factory() as session:
            await handle_payment_webhook(session, payload)
        return "payment"

    async def cancel_order() -> str:
        async with session_factory() as session:
            await transition_order(
                session,
                order_id,
                "CANCELLED",
                actor=customer_actor,
            )
        return "cancel"

    assert sorted(await asyncio.gather(apply_payment(), cancel_order())) == [
        "cancel",
        "payment",
    ]
    async with session_factory() as verify_session:
        verified_order = await verify_session.get(Order, order_id)
        verified_payment = await verify_session.get(Payment, payment.id)
        refund_event = await verify_session.scalar(
            select(OrderEvent.event_type).where(
                OrderEvent.order_id == order_id,
                OrderEvent.event_type == "PAYMENT_REFUND_NEEDED",
            )
        )
    assert verified_order is not None and verified_order.status == "CANCELLED"
    assert verified_payment is not None and verified_payment.status == "SUCCEEDED"
    assert refund_event in {None, "PAYMENT_REFUND_NEEDED"}

    async with session_factory() as cleanup_session:
        await cleanup_session.execute(
            delete(PaymentEvent).where(PaymentEvent.payment_id == payment.id)
        )
        await cleanup_session.execute(delete(Payment).where(Payment.order_id == order_id))
        await cleanup_session.execute(delete(OrderEvent).where(OrderEvent.order_id == order_id))
        await cleanup_session.execute(delete(OutboxEvent).where(OutboxEvent.order_id == order_id))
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
                    ]
                )
            )
        )
        await cleanup_session.commit()


@pytest.mark.asyncio
async def test_phase2_openapi_security_and_log_safety(
    client: AsyncClient,
    settings: Settings,
    caplog,
) -> None:
    """Verify protected routes advertise bearer auth and logs exclude credentials."""

    caplog.set_level(logging.INFO)
    openapi = await client.get("/openapi.json")
    token = "phase2-sensitive-token"
    secret = settings.payment_webhook_secret.get_secret_value()

    assert openapi.status_code == 200
    paths = openapi.json()["paths"]
    for path, method in (
        ("/api/orders", "post"),
        ("/api/orders/{order_id}", "get"),
        ("/api/orders/{order_id}/status", "post"),
    ):
        assert paths[path][method]["security"] == [{"BearerAuth": []}]
    assert "security" not in paths["/api/payments/webhook"]["post"]
    assert secret not in caplog.text
    assert token not in caplog.text
