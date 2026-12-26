"""Deterministic, read-only facts used by customer support."""

from __future__ import annotations

from datetime import UTC, datetime
from math import isfinite
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy import desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.security import CurrentActor
from app.models.dispatch import Assignment, RiderOffer
from app.models.events import OrderEvent
from app.models.payment import Payment
from app.models.user import Restaurant
from app.services.auth_service import assert_customer_owns_order
from app.services.location_service import rider_meta_key, rider_track_key
from app.services.tracking_service import snapshot
from app.utils.geo import haversine_km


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


def _utc(value: datetime) -> datetime:
    """Normalize a timestamp for deterministic age comparisons."""

    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _history_entry(value: object) -> tuple[datetime, float, float] | None:
    """Decode one accepted movement-history entry."""

    try:
        import json

        payload = json.loads(value)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    timestamp = _parse_timestamp(payload.get("received_at") or payload.get("recorded_at"))
    latitude = _parse_coordinate(payload.get("lat"))
    longitude = _parse_coordinate(payload.get("lng"))
    if timestamp is None or latitude is None or longitude is None:
        return None
    return _utc(timestamp), latitude, longitude


async def _status_started_at(
    session: AsyncSession,
    order_id: UUID,
    status: str,
    fallback: datetime,
) -> datetime:
    """Find the latest durable event that entered the current order status."""

    events = (
        await session.scalars(
            select(OrderEvent)
            .where(OrderEvent.order_id == order_id)
            .order_by(desc(OrderEvent.id))
        )
    ).all()
    for event in events:
        payload = event.payload or {}
        if payload.get("to_status") == status or (
            event.event_type == "ORDER_CREATED" and payload.get("status") == status
        ):
            return _utc(event.created_at)
    return _utc(fallback)


def _delay_result(reason: str, **evidence: object) -> dict:
    """Build the stable deterministic delay-tool result."""

    return {"delay_reason": reason, "evidence": evidence}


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
            "payload": {
                key: value
                for key, value in (event.payload or {}).items()
                if not key.endswith("_id")
            },
            "created_at": event.created_at.isoformat(),
        }
        for event in events
    ]


async def get_delay_information(
    session: AsyncSession,
    redis: Redis,
    actor: CurrentActor,
    order_id: UUID,
    *,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> dict:
    """Classify the first matching deterministic delay condition."""

    order = await _owned_order(session, actor, order_id)
    resolved_settings = settings or get_settings()
    database_now = now or await session.scalar(select(func.clock_timestamp()))
    if database_now is None:
        return _delay_result("UNKNOWN")
    current_time = _utc(database_now)

    payment_status = order.payment_status
    if payment_status not in {"SUCCEEDED", "REFUNDED"}:
        return _delay_result("UNKNOWN", payment_status=payment_status)
    if order.status in {"DELIVERED", "CANCELLED"}:
        return _delay_result("UNKNOWN", order_status=order.status)

    status_started = await _status_started_at(
        session,
        order.id,
        order.status,
        order.created_at,
    )
    status_age_minutes = max(0.0, (current_time - status_started).total_seconds() / 60)
    if (
        order.status == "PLACED"
        and status_age_minutes > resolved_settings.support_placed_delay_minutes
    ):
        return _delay_result(
            "RESTAURANT_PREPARATION_DELAY",
            order_status=order.status,
            status_age_minutes=round(status_age_minutes, 3),
            threshold_minutes=resolved_settings.support_placed_delay_minutes,
        )
    if (
        order.status == "ACCEPTED"
        and status_age_minutes > resolved_settings.support_accepted_delay_minutes
    ):
        return _delay_result(
            "RESTAURANT_PREPARATION_DELAY",
            order_status=order.status,
            status_age_minutes=round(status_age_minutes, 3),
            threshold_minutes=resolved_settings.support_accepted_delay_minutes,
        )

    active_rider = await session.scalar(
        select(Assignment.rider_id).where(
            Assignment.order_id == order.id,
            Assignment.status == "ACTIVE",
        )
    )
    if order.status == "READY" and active_rider is None:
        offer_count = await session.scalar(
            select(func.count()).select_from(RiderOffer).where(RiderOffer.order_id == order.id)
        )
        rejected_or_expired = await session.scalar(
            select(func.count())
            .select_from(RiderOffer)
            .where(
                RiderOffer.order_id == order.id,
                RiderOffer.status.in_(["REJECTED", "EXPIRED"]),
            )
        )
        if order.dispatch_status == "EXHAUSTED" or (
            order.dispatch_attempts >= 3 and offer_count == 0
        ):
            return _delay_result(
                "NO_RIDER_AVAILABLE",
                dispatch_status=order.dispatch_status,
                dispatch_attempts=order.dispatch_attempts,
                offer_count=offer_count,
            )
        if (
            rejected_or_expired >= 2
            or status_age_minutes > resolved_settings.support_ready_delay_minutes
        ):
            return _delay_result(
                "RIDER_ASSIGNMENT_DELAY",
                rejected_or_expired=rejected_or_expired,
                status_age_minutes=round(status_age_minutes, 3),
                threshold_minutes=resolved_settings.support_ready_delay_minutes,
            )

    if active_rider is None:
        return _delay_result("UNKNOWN", order_status=order.status)

    location = await get_rider_location(
        session,
        redis,
        actor,
        order.id,
        settings=resolved_settings,
        now=current_time,
    )
    if not location["available"]:
        return _delay_result(
            "LOCATION_DATA_UNAVAILABLE",
            location_status=location["status"],
            age_seconds=location["age_seconds"],
        )

    restaurant = await session.get(Restaurant, order.restaurant_id)
    if restaurant is None:
        return _delay_result("UNKNOWN")
    distance_to_restaurant_meters = haversine_km(
        location["lat"],
        location["lng"],
        restaurant.lat,
        restaurant.lng,
    ) * 1000
    waiting_at_restaurant = (
        order.status != "PICKED_UP"
        and distance_to_restaurant_meters <= resolved_settings.support_restaurant_wait_radius_meters
    )

    since = _utc(
        await session.scalar(
            select(Assignment.created_at).where(
                Assignment.order_id == order.id,
                Assignment.status == "ACTIVE",
            )
        )
    )
    if order.status == "PICKED_UP":
        since = max(since, status_started)

    raw_history = await redis.lrange(rider_track_key(active_rider), 0, -1)
    history = sorted(
        (
            entry
            for raw_entry in raw_history
            if (entry := _history_entry(raw_entry)) is not None and entry[0] >= since
        ),
        key=lambda entry: entry[0],
    )
    if len(history) < 2:
        return _delay_result("UNKNOWN", history_points=len(history))
    latest_entry = history[-1]
    window = resolved_settings.support_movement_window_seconds
    older = [
        entry
        for entry in history
        if (latest_entry[0] - entry[0]).total_seconds() >= window
    ]
    first_entry = older[-1] if older else history[0]
    duration_seconds = (latest_entry[0] - first_entry[0]).total_seconds()
    if duration_seconds < resolved_settings.support_movement_window_seconds:
        return _delay_result(
            "UNKNOWN",
            history_seconds=round(max(0.0, duration_seconds), 3),
            required_seconds=resolved_settings.support_movement_window_seconds,
        )

    moved_meters = haversine_km(
        first_entry[1],
        first_entry[2],
        latest_entry[1],
        latest_entry[2],
    ) * 1000
    if (
        not waiting_at_restaurant
        and moved_meters < resolved_settings.support_movement_threshold_meters
    ):
        return _delay_result(
            "RIDER_MOVEMENT_DELAY",
            moved_meters=round(moved_meters, 3),
            threshold_meters=resolved_settings.support_movement_threshold_meters,
        )

    average_speed_kmh = moved_meters / 1000 / (duration_seconds / 3600)
    if (
        not waiting_at_restaurant
        and average_speed_kmh
        < resolved_settings.rider_speed_kmh * resolved_settings.support_slow_speed_ratio
    ):
        return _delay_result(
            "TRAFFIC_OR_ROUTING_DELAY",
            average_speed_kmh=round(average_speed_kmh, 3),
            threshold_speed_kmh=round(
                resolved_settings.rider_speed_kmh * resolved_settings.support_slow_speed_ratio,
                3,
            ),
        )
    return _delay_result("UNKNOWN")
