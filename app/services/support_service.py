"""Deterministic, read-only facts used by customer support."""

from __future__ import annotations

from datetime import UTC, datetime
from math import isfinite
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.security import CurrentActor
from app.models.dispatch import Assignment
from app.models.events import OrderEvent
from app.models.payment import Payment
from app.services.auth_service import assert_customer_owns_order
from app.services.location_service import rider_meta_key
from app.services.tracking_service import snapshot


def _parse_timestamp(value: object) -> datetime | None:
    """Parse the epoch or ISO timestamp stored in a rider metadata hash."""

    if value is None:
        return None
    text = value.decode() if isinstance(value, bytes) else str(value)
    try:
        return datetime.fromtimestamp(float(text), tz=UTC)
    except (TypeError, ValueError, OverflowError):
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        return parsed.astimezone(UTC)


def _parse_coordinate(value: object) -> float | None:
    """Parse a finite coordinate from Redis metadata."""

    if value is None:
        return None
    try:
        coordinate = float(value.decode() if isinstance(value, bytes) else value)
    except (TypeError, ValueError):
        return None
    return coordinate if isfinite(coordinate) else None


async def _owned_order(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
):
    """Load an order only after enforcing customer ownership."""

    return await assert_customer_owns_order(session, actor, order_id)


async def get_order_status(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
) -> dict:
    """Return the order, payment and dispatch statuses for an owned order."""

    order = await _owned_order(session, actor, order_id)
    payment = await session.scalar(select(Payment).where(Payment.order_id == order.id))
    return {
        "order_status": order.status,
        "payment_status": payment.status if payment is not None else order.payment_status,
        "dispatch_status": order.dispatch_status,
    }


async def get_rider_location(
    session: AsyncSession,
    redis: Redis,
    actor: CurrentActor,
    order_id: UUID,
    *,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> dict:
    """Return the active rider's latest Redis position and its age."""

    order = await _owned_order(session, actor, order_id)
    rider_id = await session.scalar(
        select(Assignment.rider_id).where(
            Assignment.order_id == order.id,
            Assignment.status == "ACTIVE",
        )
    )
    if rider_id is None:
        return {
            "status": "unavailable",
            "available": False,
            "lat": None,
            "lng": None,
            "age_seconds": None,
            "reason": "No rider is assigned.",
        }

    metadata = await redis.hgetall(rider_meta_key(rider_id))
    latitude = _parse_coordinate(metadata.get("lat"))
    longitude = _parse_coordinate(metadata.get("lng"))
    last_seen = _parse_timestamp(metadata.get("last_seen"))
    if latitude is None or longitude is None or last_seen is None:
        return {
            "status": "unavailable",
            "available": False,
            "lat": latitude,
            "lng": longitude,
            "age_seconds": None,
            "reason": "The rider's location is unavailable.",
        }

    current_time = now or datetime.now(UTC)
    if current_time.tzinfo is None or current_time.utcoffset() is None:
        current_time = current_time.replace(tzinfo=UTC)
    else:
        current_time = current_time.astimezone(UTC)
    age_seconds = max(0.0, (current_time - last_seen).total_seconds())
    resolved_settings = settings or get_settings()
    fresh = age_seconds <= resolved_settings.rider_stale_after_seconds
    return {
        "status": "available" if fresh else "stale",
        "available": fresh,
        "lat": latitude,
        "lng": longitude,
        "age_seconds": round(age_seconds, 3),
        "reason": None if fresh else "The rider's latest location is stale.",
    }


async def get_order_eta(
    session: AsyncSession,
    redis: Redis,
    actor: CurrentActor,
    order_id: UUID,
    *,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> dict:
    """Return the approximate ETA and an explanation when it is unavailable."""

    order = await _owned_order(session, actor, order_id)
    current = await snapshot(
        session,
        redis,
        order.id,
        settings=settings,
        now=now,
    )
    eta_minutes = current["eta_minutes"]
    if eta_minutes is not None:
        explanation = "Approximate straight-line ETA based on the latest rider location."
    elif order.status in {"DELIVERED", "CANCELLED"}:
        explanation = "No ETA is available because the order is finished."
    elif current["rider_id"] is None:
        explanation = "No ETA is available because no rider is assigned."
    elif current["lat"] is None or current["lng"] is None:
        explanation = "No ETA is available because the rider's location is unavailable."
    else:
        explanation = "No ETA is available because the rider's location is stale."
    return {
        "eta_minutes": eta_minutes,
        "eta_is_approximate": True,
        "explanation": explanation,
    }


async def get_order_timeline(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
) -> list[dict]:
    """Return the owned order's durable events in ascending timeline order."""

    order = await _owned_order(session, actor, order_id)
    events = (
        await session.scalars(
            select(OrderEvent)
            .where(OrderEvent.order_id == order.id)
            .order_by(OrderEvent.id)
        )
    ).all()
    return [
        {
            "id": event.id,
            "event_type": event.event_type,
            "payload": dict(event.payload or {}),
            "created_at": event.created_at.isoformat(),
        }
        for event in events
    ]


async def get_delay_information(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
) -> dict:
    """Return the neutral delay result until Task 3 adds classification rules."""

    await _owned_order(session, actor, order_id)
    return {"delay_reason": "UNKNOWN", "evidence": {}}
