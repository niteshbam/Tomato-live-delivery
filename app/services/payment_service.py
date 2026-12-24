"""Payment webhook verification and transactional event handling."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from uuid import UUID

from fastapi import Request
from pydantic import ValidationError as PydanticValidationError
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import (
    InvalidWebhookSignatureError,
    NotFoundError,
    PaymentOutOfOrderError,
    ValidationError,
)
from app.models.events import OrderEvent
from app.models.order import Order
from app.models.payment import Payment, PaymentEvent
from app.schemas.payment import PaymentWebhookPayload
from app.services.order_service import transition_order


def _signature_parts(header: str | None) -> tuple[int, str]:
    """Parse the timestamp and HMAC value from the provider signature header."""

    if not header:
        raise InvalidWebhookSignatureError("Payment webhook signature is required")
    parts: dict[str, str] = {}
    for part in header.split(","):
        key, separator, value = part.strip().partition("=")
        if separator and key and value:
            parts[key] = value
    if "t" not in parts or "v1" not in parts:
        raise InvalidWebhookSignatureError("Payment webhook signature is malformed")
    try:
        timestamp = int(parts["t"])
    except ValueError as exc:
        raise InvalidWebhookSignatureError("Payment webhook timestamp is invalid") from exc
    return timestamp, parts["v1"]


async def read_and_verify_webhook(
    request: Request,
    settings: Settings,
) -> PaymentWebhookPayload:
    """Read raw bytes, authenticate the signature and parse the provider body."""

    raw_body = await request.body()
    timestamp, supplied_signature = _signature_parts(request.headers.get("X-Signature"))
    signed_payload = str(timestamp).encode("ascii") + b"." + raw_body
    expected_signature = hmac.new(
        settings.payment_webhook_secret.get_secret_value().encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(expected_signature, supplied_signature):
        raise InvalidWebhookSignatureError("Payment webhook signature is invalid")
    if abs(time.time() - timestamp) > settings.webhook_tolerance_seconds:
        raise InvalidWebhookSignatureError("Payment webhook signature has expired")

    try:
        body = json.loads(raw_body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValidationError("Payment webhook body is not valid JSON") from exc
    try:
        return PaymentWebhookPayload.model_validate(body)
    except PydanticValidationError as exc:
        raise ValidationError(
            "Payment webhook body is invalid",
            details={"errors": [error for error in exc.errors()]},
        ) from exc


async def _lock_webhook_rows(
    session: AsyncSession,
    order_id: UUID,
) -> tuple[Order, Payment]:
    """Lock order then payment in the required global order."""

    order = await session.scalar(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    if order is None:
        raise NotFoundError("Order not found")
    payment = await session.scalar(
        select(Payment).where(Payment.order_id == order_id).with_for_update()
    )
    if payment is None:
        raise NotFoundError("Payment not found")
    return order, payment


async def _record_refund_needed(
    session: AsyncSession,
    order: Order,
    payload: PaymentWebhookPayload,
) -> None:
    """Record that a successful payment on a cancelled order needs a refund."""

    session.add(
        OrderEvent(
            order_id=order.id,
            event_type="PAYMENT_REFUND_NEEDED",
            actor_id=None,
            payload={
                "provider_event_id": payload.provider_event_id,
                "reason": "payment_succeeded_after_order_cancellation",
            },
        )
    )


async def handle_payment_webhook(
    session: AsyncSession,
    payload: PaymentWebhookPayload,
) -> None:
    """Apply one authenticated provider event transactionally and idempotently."""

    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    async with transaction:
        order, payment = await _lock_webhook_rows(session, payload.order_id)
        event_result = await session.execute(
            insert(PaymentEvent)
            .values(
                provider_event_id=payload.provider_event_id,
                payment_id=payment.id,
                payload=payload.model_dump(mode="json"),
            )
            .on_conflict_do_nothing(index_elements=[PaymentEvent.provider_event_id])
        )
        if event_result.rowcount == 0:
            return

        previous_payment_status = payment.status
        if previous_payment_status == "PENDING" and payload.status == "REFUNDED":
            raise PaymentOutOfOrderError("A pending payment cannot be refunded")

        if previous_payment_status == "PENDING" and payload.status == "SUCCEEDED":
            payment.status = "SUCCEEDED"
            order.payment_status = "SUCCEEDED"
            if order.status == "PENDING_PAYMENT":
                await transition_order(
                    session,
                    order.id,
                    "PLACED",
                    source="webhook",
                )
            elif order.status == "CANCELLED":
                await _record_refund_needed(session, order, payload)
            return

        if previous_payment_status == "PENDING" and payload.status == "FAILED":
            payment.status = "FAILED"
            order.payment_status = "FAILED"
            if order.status not in {"CANCELLED", "DELIVERED"}:
                await transition_order(
                    session,
                    order.id,
                    "CANCELLED",
                    source="webhook",
                    cancel_reason="Payment failed",
                )
            return

        if previous_payment_status == "SUCCEEDED" and payload.status == "REFUNDED":
            payment.status = "REFUNDED"
            if order.status not in {"PICKED_UP", "DELIVERED", "CANCELLED"}:
                await transition_order(
                    session,
                    order.id,
                    "CANCELLED",
                    source="webhook",
                    cancel_reason="Payment refunded",
                )
            order.payment_status = "REFUNDED"
            return

        # The event is intentionally stored above, but stale state changes are ignored.
