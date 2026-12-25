"""Transactional order creation and read services."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.config import Settings
from app.core.exceptions import (
    CancelReasonRequiredError,
    ForbiddenError,
    IdempotencyKeyConflictError,
    IdempotencyKeyRequiredError,
    InvalidOrderTransitionError,
    NotFoundError,
    OrderNotPaidError,
    ValidationError,
)
from app.core.security import CurrentActor
from app.models.dispatch import Assignment
from app.models.events import OrderEvent, OutboxEvent
from app.models.order import IdempotencyKey, Order, OrderItem
from app.models.payment import Payment
from app.models.user import Customer, Restaurant
from app.schemas.order_status import OrderStatus, OrderStatusResponse
from app.schemas.orders import (
    ActiveAssignmentResponse,
    CreateOrderRequest,
    OrderCreateResponse,
    OrderItemResponse,
    OrderReadResponse,
)
from app.services.auth_service import assert_order_read_access
from app.services.dispatch_service import (
    complete_active_assignment,
    release_order_reservations,
)

MAX_ORDER_TOTAL = Decimal("99999999.99")

ORDER_TRANSITIONS: dict[tuple[str, str], str] = {
    ("PLACED", "ACCEPTED"): "RESTAURANT",
    ("ACCEPTED", "READY"): "RESTAURANT",
    ("READY", "PICKED_UP"): "RIDER",
    ("PICKED_UP", "DELIVERED"): "RIDER",
}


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


def _invalid_transition(order: Order, target_status: str) -> InvalidOrderTransitionError:
    """Build the stable invalid-transition error for an order state pair."""

    return InvalidOrderTransitionError(
        f"Cannot transition order from {order.status} to {target_status}"
    )


async def _lock_payment(session: AsyncSession, order_id: UUID) -> Payment | None:
    """Lock the payment after its order, preserving the global lock order."""

    return await session.scalar(
        select(Payment).where(Payment.order_id == order_id).with_for_update()
    )


async def _authorize_transition(
    session: AsyncSession,
    order: Order,
    actor: CurrentActor | None,
    target_status: str,
    *,
    source: str,
    cancel_reason: str | None,
) -> Assignment | None:
    """Authorize an API or internal transition and return an active assignment when needed."""

    if source == "webhook":
        if target_status == "PLACED" and order.status == "PENDING_PAYMENT":
            return None
        if target_status == "CANCELLED" and order.status not in {"CANCELLED", "DELIVERED"}:
            return None
        if (order.status, target_status) != ("PENDING_PAYMENT", "PLACED"):
            raise _invalid_transition(order, target_status)
        return None

    if actor is None:
        raise ForbiddenError("An actor is required for this transition")

    if actor.role == "CUSTOMER" and order.customer_id != actor.profile_id:
        raise ForbiddenError("Customer does not own this order")
    if actor.role == "RESTAURANT" and order.restaurant_id != actor.profile_id:
        raise ForbiddenError("Restaurant does not own this order")
    if actor.role == "RIDER" and not await session.scalar(
        select(Assignment.id)
        .where(Assignment.order_id == order.id, Assignment.rider_id == actor.profile_id)
        .limit(1)
    ):
        raise ForbiddenError("Rider has no assignment for this order")

    if target_status == "CANCELLED":
        if actor.role == "CUSTOMER":
            if order.customer_id != actor.profile_id:
                raise ForbiddenError("Customer does not own this order")
            if order.status not in {"PENDING_PAYMENT", "PLACED"}:
                raise _invalid_transition(order, target_status)
        elif actor.role == "RESTAURANT":
            if order.restaurant_id != actor.profile_id:
                raise ForbiddenError("Restaurant does not own this order")
            if order.status not in {"PENDING_PAYMENT", "PLACED", "ACCEPTED", "READY"}:
                raise _invalid_transition(order, target_status)
            if not cancel_reason or not cancel_reason.strip():
                raise CancelReasonRequiredError("Cancellation reason is required")
        elif actor.role == "ADMIN":
            if order.status not in {
                "PENDING_PAYMENT",
                "PLACED",
                "ACCEPTED",
                "READY",
                "PICKED_UP",
            }:
                raise _invalid_transition(order, target_status)
            if not cancel_reason or not cancel_reason.strip():
                raise CancelReasonRequiredError("Cancellation reason is required")
        else:
            raise ForbiddenError("Actor cannot cancel this order")
        return None

    expected_role = ORDER_TRANSITIONS.get((order.status, target_status))
    if expected_role is None:
        raise _invalid_transition(order, target_status)
    if actor.role != expected_role:
        raise ForbiddenError("Actor role cannot perform this transition")
    if expected_role == "RESTAURANT" and order.restaurant_id != actor.profile_id:
        raise ForbiddenError("Restaurant does not own this order")
    if expected_role == "RIDER":
        assignment = await session.scalar(
            select(Assignment)
            .where(
                Assignment.order_id == order.id,
                Assignment.rider_id == actor.profile_id,
                Assignment.status == "ACTIVE",
            )
            .with_for_update()
        )
        if assignment is None:
            raise ForbiddenError("Rider has no active assignment for this order")
        return assignment
    return None


async def transition_order(
    session: AsyncSession,
    order_id: UUID,
    target_status: OrderStatus,
    *,
    actor: CurrentActor | None = None,
    cancel_reason: str | None = None,
    source: str = "api",
) -> OrderStatusResponse:
    """Apply one order transition with all events and dispatch effects atomically."""

    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    async with transaction:
        order = await session.scalar(
            select(Order).where(Order.id == order_id).with_for_update()
        )
        if order is None:
            raise NotFoundError("Order not found")

        payment = await _lock_payment(session, order.id)
        assignment = await _authorize_transition(
            session,
            order,
            actor,
            target_status,
            source=source,
            cancel_reason=cancel_reason,
        )

        if target_status != "CANCELLED" and target_status != "PLACED":
            if payment is None or payment.status not in {"SUCCEEDED", "REFUNDED"}:
                raise OrderNotPaidError("Order payment has not succeeded")
            if target_status != "DELIVERED" and payment.status != "SUCCEEDED":
                raise OrderNotPaidError("Order payment has not succeeded")

        previous_status = order.status
        order.status = target_status
        order.updated_at = datetime.now(UTC)
        if target_status == "READY":
            order.dispatch_status = "SEARCHING"
        elif target_status == "CANCELLED":
            order.dispatch_status = "NOT_STARTED"
            order.cancel_reason = cancel_reason.strip() if cancel_reason else None

        event_payload = {
            "from_status": previous_status,
            "to_status": target_status,
        }
        session.add(
            OrderEvent(
                order_id=order.id,
                event_type="ORDER_STATUS_CHANGED",
                actor_id=actor.user_id if actor is not None else None,
                payload=event_payload,
            )
        )
        session.add(
            OutboxEvent(
                event_type="OrderStatusChanged",
                order_id=order.id,
                payload={"event_type": "ORDER_STATUS_CHANGED", **event_payload},
            )
        )
        if target_status == "READY":
            session.add(
                OutboxEvent(
                    event_type="OrderReady",
                    order_id=order.id,
                    payload={"order_id": str(order.id)},
                )
            )
        elif target_status == "CANCELLED":
            await release_order_reservations(session, order.id)
        elif target_status == "DELIVERED":
            assert assignment is not None
            await complete_active_assignment(session, assignment)

    return OrderStatusResponse(id=order_id, status=target_status)
