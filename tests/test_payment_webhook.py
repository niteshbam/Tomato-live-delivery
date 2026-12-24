"""Payment webhook authentication, state and idempotency tests."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import time
from uuid import uuid4

import pytest
from app.core.config import Settings
from app.infrastructure.database import create_session_factory
from app.models.events import OrderEvent
from app.models.order import Order
from app.models.payment import Payment, PaymentEvent
from app.models.user import Customer, Restaurant, User
from app.schemas.payment import PaymentWebhookPayload
from app.services.payment_service import handle_payment_webhook
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


async def _seed_payment_order(
    session: AsyncSession,
    *,
    order_status: str = "PENDING_PAYMENT",
    payment_status: str = "PENDING",
    dispatch_status: str = "NOT_STARTED",
) -> tuple[Order, Payment]:
    """Create a committed-test-compatible order and payment pair."""

    customer_user = User(
        id=uuid4(),
        email=f"webhook-customer-{uuid4()}@test.local",
        password_hash="test-hash",
        role="CUSTOMER",
    )
    customer = Customer(id=uuid4(), user_id=customer_user.id, name="Webhook Customer")
    restaurant_user = User(
        id=uuid4(),
        email=f"webhook-restaurant-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RESTAURANT",
    )
    restaurant = Restaurant(
        id=uuid4(),
        user_id=restaurant_user.id,
        name="Webhook Restaurant",
        lat=28.63,
        lng=79.80,
    )
    order = Order(
        id=uuid4(),
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        status=order_status,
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
        [customer_user, customer, restaurant_user, restaurant, order, payment]
    )
    await session.flush()
    return order, payment


def _signed_headers(
    settings: Settings,
    body: bytes,
    timestamp: int | None = None,
) -> dict[str, str]:
    """Create the provider's t/v1 signature header for exact raw bytes."""

    timestamp = timestamp or int(time.time())
    signed = str(timestamp).encode("ascii") + b"." + body
    signature = hmac.new(
        settings.payment_webhook_secret.get_secret_value().encode("utf-8"),
        signed,
        hashlib.sha256,
    ).hexdigest()
    return {"X-Signature": f"t={timestamp},v1={signature}"}


def _body(provider_event_id: str, order_id, status: str) -> bytes:
    """Serialize a webhook body without changing its signed representation."""

    return json.dumps(
        {"provider_event_id": provider_event_id, "order_id": str(order_id), "status": status},
        separators=(",", ":"),
    ).encode("utf-8")


@pytest.mark.asyncio
async def test_webhook_succeeds_without_jwt_and_places_order(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify a valid payment success changes payment and pending order state."""

    order, payment = await _seed_payment_order(db_session)
    body = _body("evt-success", order.id, "SUCCEEDED")

    response = await client.post(
        "/api/payments/webhook",
        content=body,
        headers=_signed_headers(settings, body),
    )

    assert response.status_code == 200
    assert response.json() == {"received": True}
    assert order.status == "PLACED"
    assert order.payment_status == "SUCCEEDED"
    assert payment.status == "SUCCEEDED"
    assert (
        await db_session.scalar(
            select(PaymentEvent.provider_event_id).where(
                PaymentEvent.provider_event_id == "evt-success"
            )
        )
        == "evt-success"
    )


@pytest.mark.asyncio
async def test_webhook_rejects_missing_tampered_and_expired_signatures(
    client: AsyncClient,
    settings: Settings,
) -> None:
    """Verify authentication failures are 401 and use the standard error code."""

    body = b'{"provider_event_id":"evt-invalid"}'
    missing = await client.post("/api/payments/webhook", content=body)
    tampered = await client.post(
        "/api/payments/webhook",
        content=body,
        headers={"X-Signature": "t=1,v1=bad"},
    )
    expired = await client.post(
        "/api/payments/webhook",
        content=body,
        headers=_signed_headers(settings, body, int(time.time()) - 301),
    )

    assert [response.status_code for response in (missing, tampered, expired)] == [401] * 3
    assert all(
        response.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"
        for response in (missing, tampered, expired)
    )


@pytest.mark.asyncio
async def test_webhook_invalid_json_and_out_of_order_refund_rollback(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify body validation and pending-refund rollback behavior."""

    invalid_body = b"not-json"
    invalid = await client.post(
        "/api/payments/webhook",
        content=invalid_body,
        headers=_signed_headers(settings, invalid_body),
    )
    order, payment = await _seed_payment_order(db_session)
    body = _body("evt-pending-refund", order.id, "REFUNDED")
    out_of_order = await client.post(
        "/api/payments/webhook",
        content=body,
        headers=_signed_headers(settings, body),
    )

    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "VALIDATION_ERROR"
    assert out_of_order.status_code == 409
    assert out_of_order.json()["error"]["code"] == "PAYMENT_OUT_OF_ORDER"
    assert payment.status == "PENDING"
    assert (
        await db_session.scalar(
            select(PaymentEvent.provider_event_id).where(
                PaymentEvent.provider_event_id == "evt-pending-refund"
            )
        )
        is None
    )


@pytest.mark.asyncio
async def test_failed_and_refunded_payments_cancel_before_pickup(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify payment failure and an early refund cancel the order."""

    failed_order, failed_payment = await _seed_payment_order(db_session)
    failed_body = _body("evt-failed", failed_order.id, "FAILED")
    failed = await client.post(
        "/api/payments/webhook",
        content=failed_body,
        headers=_signed_headers(settings, failed_body),
    )

    refunded_order, refunded_payment = await _seed_payment_order(
        db_session,
        order_status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )
    refunded_body = _body("evt-refunded", refunded_order.id, "REFUNDED")
    refunded = await client.post(
        "/api/payments/webhook",
        content=refunded_body,
        headers=_signed_headers(settings, refunded_body),
    )

    assert failed.status_code == refunded.status_code == 200
    assert failed_order.status == "CANCELLED"
    assert failed_payment.status == "FAILED"
    assert refunded_order.status == "CANCELLED"
    assert refunded_payment.status == "REFUNDED"


@pytest.mark.asyncio
async def test_refund_after_pickup_records_without_cancelling(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify a late refund does not block a picked-up order."""

    order, payment = await _seed_payment_order(
        db_session,
        order_status="PICKED_UP",
        payment_status="SUCCEEDED",
        dispatch_status="ASSIGNED",
    )
    body = _body("evt-late-refund", order.id, "REFUNDED")

    response = await client.post(
        "/api/payments/webhook",
        content=body,
        headers=_signed_headers(settings, body),
    )

    assert response.status_code == 200
    assert order.status == "PICKED_UP"
    assert payment.status == "REFUNDED"


@pytest.mark.asyncio
async def test_succeeded_payment_on_cancelled_order_logs_refund_needed(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify a late success is recorded while the cancelled order remains cancelled."""

    order, payment = await _seed_payment_order(
        db_session,
        order_status="CANCELLED",
        payment_status="PENDING",
    )
    body = _body("evt-cancelled-success", order.id, "SUCCEEDED")

    response = await client.post(
        "/api/payments/webhook",
        content=body,
        headers=_signed_headers(settings, body),
    )

    assert response.status_code == 200
    assert order.status == "CANCELLED"
    assert payment.status == "SUCCEEDED"
    assert (
        await db_session.scalar(
            select(OrderEvent.event_type).where(OrderEvent.order_id == order.id)
        )
        == "PAYMENT_REFUND_NEEDED"
    )


@pytest.mark.asyncio
async def test_webhook_duplicate_is_a_noop(
    client: AsyncClient,
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """Verify sequential duplicate provider events apply only once."""

    order, payment = await _seed_payment_order(db_session)
    first_body = _body("evt-duplicate", order.id, "SUCCEEDED")
    first = await client.post(
        "/api/payments/webhook",
        content=first_body,
        headers=_signed_headers(settings, first_body),
    )
    second_body = _body("evt-duplicate", order.id, "FAILED")
    second = await client.post(
        "/api/payments/webhook",
        content=second_body,
        headers=_signed_headers(settings, second_body),
    )

    assert first.status_code == second.status_code == 200
    assert order.status == "PLACED"
    assert payment.status == "SUCCEEDED"
    assert (
        await db_session.scalar(
            select(PaymentEvent.provider_event_id).where(
                PaymentEvent.provider_event_id == "evt-duplicate"
            )
        )
        == "evt-duplicate"
    )


@pytest.mark.asyncio
async def test_concurrent_duplicate_webhooks_apply_once(
    database_engine: AsyncEngine,
) -> None:
    """Verify concurrent sessions store and apply one provider event."""

    session_factory = create_session_factory(database_engine)
    async with session_factory() as seed_session:
        order, payment = await _seed_payment_order(seed_session)
        await seed_session.commit()
        order_id = order.id
        payment_id = payment.id

    payload = PaymentWebhookPayload(
        provider_event_id=f"evt-concurrent-{uuid4()}",
        order_id=order_id,
        status="SUCCEEDED",
    )

    async def apply_once() -> None:
        async with session_factory() as session:
            await handle_payment_webhook(session, payload)

    await asyncio.gather(apply_once(), apply_once())

    async with session_factory() as verify_session:
        verified_order = await verify_session.get(Order, order_id)
        verified_payment = await verify_session.get(Payment, payment_id)
        events = (
            await verify_session.scalars(
                select(PaymentEvent).where(PaymentEvent.payment_id == payment_id)
            )
        ).all()
    assert verified_order is not None and verified_order.status == "PLACED"
    assert verified_payment is not None and verified_payment.status == "SUCCEEDED"
    assert len(events) == 1
