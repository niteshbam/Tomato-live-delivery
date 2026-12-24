"""Transactional order creation and read services."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.config import Settings
from app.core.exceptions import (
    ForbiddenError,
    IdempotencyKeyConflictError,
    IdempotencyKeyRequiredError,
    NotFoundError,
    ValidationError,
)
from app.core.security import CurrentActor
from app.models.events import OrderEvent, OutboxEvent
from app.models.order import IdempotencyKey, Order, OrderItem
from app.models.payment import Payment
from app.models.user import Customer, Restaurant
from app.schemas.orders import (
    ActiveAssignmentResponse,
    CreateOrderRequest,
    OrderCreateResponse,
    OrderItemResponse,
    OrderReadResponse,
)
from app.services.auth_service import assert_order_read_access

MAX_ORDER_TOTAL = Decimal("99999999.99")


def _canonical_request_hash(payload: CreateOrderRequest) -> str:
    """Hash normalized JSON so equivalent monetary spellings replay safely."""

    data = payload.model_dump(mode="python")

    def normalize(value: object) -> object:
        if isinstance(value, Decimal):
            return format(value.quantize(Decimal("0.01")), "f")
        if isinstance(value, UUID):
            return str(value)
        if isinstance(value, dict):
            return {str(key): normalize(item) for key, item in value.items()}
        if isinstance(value, list):
            return [normalize(item) for item in value]
        return value

    canonical = json.dumps(
        normalize(data),
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _calculate_total(payload: CreateOrderRequest) -> Decimal:
    """Calculate the order total exactly with decimal arithmetic."""

    total = sum(
        (item.unit_price * item.quantity for item in payload.items),
        Decimal("0.00"),
    ).quantize(Decimal("0.01"))
    if total > MAX_ORDER_TOTAL:
        raise ValidationError("Order total exceeds NUMERIC(10,2)")
    return total


async def create_order(
    session: AsyncSession,
    actor: CurrentActor,
    payload: CreateOrderRequest,
    idempotency_key: str | None,
    settings: Settings,
) -> OrderCreateResponse:
    """Create an order atomically or replay its stored idempotent response."""

    if not idempotency_key or not idempotency_key.strip():
        raise IdempotencyKeyRequiredError("Idempotency-Key header is required")

    request_hash = _canonical_request_hash(payload)
    total = _calculate_total(payload)

    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    async with transaction:
        insert_result = await session.execute(
            insert(IdempotencyKey)
            .values(
                customer_id=actor.profile_id,
                key=idempotency_key,
                request_hash=request_hash,
            )
            .on_conflict_do_nothing(
                index_elements=[IdempotencyKey.customer_id, IdempotencyKey.key]
            )
        )
        if insert_result.rowcount == 0:
            stored_key = await session.scalar(
                select(IdempotencyKey)
                .where(
                    IdempotencyKey.customer_id == actor.profile_id,
                    IdempotencyKey.key == idempotency_key,
                )
                .with_for_update()
            )
            if stored_key is None:
                raise IdempotencyKeyConflictError("Idempotency key could not be resolved")
            if stored_key.request_hash != request_hash:
                raise IdempotencyKeyConflictError(
                    "Idempotency-Key was already used for a different request"
                )
            if not stored_key.response_body:
                raise IdempotencyKeyConflictError("Idempotency response is not available")
            return OrderCreateResponse.model_validate(stored_key.response_body)

        customer = await session.get(Customer, actor.profile_id)
        if customer is None:
            raise ForbiddenError("Customer profile was not found")
        restaurant = await session.get(Restaurant, payload.restaurant_id)
        if restaurant is None:
            raise NotFoundError("Restaurant not found")

        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            status=settings.order_create_status,
            payment_status="PENDING",
            total=total,
            delivery_lat=payload.delivery_location.lat,
            delivery_lng=payload.delivery_location.lng,
            delivery_address=payload.delivery_address,
        )
        session.add(order)
        await session.flush()

        session.add_all(
            [
                OrderItem(
                    order_id=order.id,
                    name=item.name,
                    quantity=item.quantity,
                    unit_price=item.unit_price,
                )
                for item in payload.items
            ]
        )
        session.add(Payment(order_id=order.id, amount=total, status="PENDING"))
        event_payload = {
            "order_id": str(order.id),
            "status": order.status,
            "payment_status": order.payment_status,
        }
        session.add(
            OrderEvent(
                order_id=order.id,
                event_type="ORDER_CREATED",
                actor_id=actor.user_id,
                payload=event_payload,
            )
        )
        session.add(
            OutboxEvent(
                event_type="OrderStatusChanged",
                order_id=order.id,
                payload={"event_type": "ORDER_CREATED", **event_payload},
            )
        )

        response = OrderCreateResponse(id=order.id, status=order.status, total=total)
        idempotency_row = await session.scalar(
            select(IdempotencyKey).where(
                IdempotencyKey.customer_id == actor.profile_id,
                IdempotencyKey.key == idempotency_key,
            )
        )
        assert idempotency_row is not None
        idempotency_row.order_id = order.id
        idempotency_row.response_status = 201
        idempotency_row.response_body = response.model_dump(mode="json")

    return response


async def get_order(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
) -> OrderReadResponse:
    """Return an order and its active assignment after ownership checks."""

    await assert_order_read_access(session, actor, order_id)
    order = await session.scalar(
        select(Order)
        .options(selectinload(Order.items), selectinload(Order.assignments))
        .where(Order.id == order_id)
    )
    if order is None:
        raise NotFoundError("Order not found")

    active_assignment = next(
        (assignment for assignment in order.assignments if assignment.status == "ACTIVE"),
        None,
    )
    return OrderReadResponse(
        id=order.id,
        status=order.status,
        payment_status=order.payment_status,
        dispatch_status=order.dispatch_status,
        total=order.total,
        restaurant_id=order.restaurant_id,
        items=[
            OrderItemResponse(
                name=item.name,
                quantity=item.quantity,
                unit_price=item.unit_price,
            )
            for item in order.items
        ],
        delivery_location={"lat": order.delivery_lat, "lng": order.delivery_lng},
        assignment=(
            ActiveAssignmentResponse(
                rider_id=active_assignment.rider_id,
                status=active_assignment.status,
            )
            if active_assignment is not None
            else None
        ),
        created_at=order.created_at,
        updated_at=order.updated_at,
    )
