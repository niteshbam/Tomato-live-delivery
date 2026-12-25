"""Read-only order tracking snapshots and event replay."""

from __future__ import annotations

from datetime import UTC, datetime
from math import isfinite
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.exceptions import OrderNotFoundError
from app.models.dispatch import Assignment
from app.models.events import OrderEvent
from app.models.order import Order
from app.models.user import Restaurant
from app.services.location_service import rider_meta_key
from app.utils.eta import estimate_eta_minutes


def _as_text(value: object) -> str:
    """Convert Redis string or byte values to text."""

    if isinstance(value, bytes):
        return value.decode()
    return str(value)


def _parse_timestamp(value: object) -> datetime | None:
    """Parse the epoch or ISO timestamp representations stored in Redis."""

    if value is None:
        return None
    text = _as_text(value)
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


def _parse_float(value: object) -> float | None:
    """Parse a finite Redis coordinate value."""

    if value is None:
        return None
    try:
        parsed = float(_as_text(value))
    except (TypeError, ValueError):
        return None
    return parsed if isfinite(parsed) else None


async def events_after(
    session: AsyncSession,
    order_id: UUID,
    last_id: int,
) -> list[OrderEvent]:
    """Return only this order's timeline rows newer than ``last_id``."""

    return list(
        (
            await session.scalars(
                select(OrderEvent)
                .where(OrderEvent.order_id == order_id, OrderEvent.id > max(last_id, 0))
                .order_by(OrderEvent.id)
            )
        ).all()
    )


def order_event_frame(event: OrderEvent) -> dict:
    """Convert a stored order event into a normalized SSE-ready frame."""

    payload = dict(event.payload or {})
    dispatch_status = payload.get("dispatch_status") or payload.get("to_dispatch_status")
    status = payload.get("status") or payload.get("to_status")
    if status is None and dispatch_status is not None:
        # Dispatch-only events happen only while the order is READY.
        status = "READY"
    payload["status"] = status
    if dispatch_status is not None:
        payload["dispatch_status"] = dispatch_status
    return {
        "id": event.id,
        "event": "order_status",
        "data": payload,
        "created_at": event.created_at.isoformat(),
    }


async def snapshot(
    session: AsyncSession,
    redis: Redis,
    order_id: UUID,
    *,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> dict:
    """Build the current tracking state without changing database or Redis data."""

    latest_event_id = await session.scalar(
        select(OrderEvent.id)
        .where(OrderEvent.order_id == order_id)
        .order_by(desc(OrderEvent.id))
        .limit(1)
    )
    row = await session.execute(
        select(Order, Restaurant)
        .join(Restaurant, Restaurant.id == Order.restaurant_id)
        .where(Order.id == order_id)
    )
    order_and_restaurant = row.one_or_none()
    if order_and_restaurant is None:
        raise OrderNotFoundError("Order not found")
    order, restaurant = order_and_restaurant

    assignment = await session.scalar(
        select(Assignment).where(
            Assignment.order_id == order_id,
            Assignment.status == "ACTIVE",
        )
    )
    rider_id = assignment.rider_id if assignment is not None else None
    metadata = await redis.hgetall(rider_meta_key(rider_id)) if rider_id else {}

    rider_lat = _parse_float(metadata.get("lat"))
    rider_lng = _parse_float(metadata.get("lng"))
    rider_last_seen = _parse_timestamp(metadata.get("last_seen"))
    resolved_settings = settings or get_settings()
    eta_minutes = estimate_eta_minutes(
        rider_lat,
        rider_lng,
        rider_last_seen,
        restaurant.lat,
        restaurant.lng,
        order.delivery_lat,
        order.delivery_lng,
        order.status,
        speed_kmh=resolved_settings.rider_speed_kmh,
        pre_pickup_buffer_minutes=resolved_settings.pre_pickup_buffer_minutes,
        post_pickup_buffer_minutes=resolved_settings.post_pickup_buffer_minutes,
        now=now,
        stale_after_seconds=resolved_settings.rider_stale_after_seconds,
    )
    return {
        "order_id": str(order.id),
        "status": order.status,
        "dispatch_status": order.dispatch_status,
        "rider_id": str(rider_id) if rider_id is not None else None,
        "lat": rider_lat,
        "lng": rider_lng,
        "eta_minutes": eta_minutes,
        "eta_is_approximate": True,
        "last_event_id": latest_event_id,
        "updated_at": order.updated_at.isoformat(),
    }


get_tracking_snapshot = snapshot
