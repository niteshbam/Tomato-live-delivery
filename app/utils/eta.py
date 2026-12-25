"""Pure straight-line ETA calculations for live tracking."""

from __future__ import annotations

from datetime import UTC, datetime
from math import ceil, isfinite

from app.utils.geo import haversine_km

FINISHED_ORDER_STATUSES = frozenset({"DELIVERED", "CANCELLED"})
PICKED_UP_STATUS = "PICKED_UP"
DEFAULT_STALE_AFTER_SECONDS = 60


def _utc(value: datetime) -> datetime:
    """Normalize a timestamp for age comparison without performing I/O."""

    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def estimate_eta_minutes(
    rider_lat: float | None,
    rider_lng: float | None,
    rider_last_seen: datetime | None,
    restaurant_lat: float,
    restaurant_lng: float,
    customer_lat: float,
    customer_lng: float,
    order_status: str,
    speed_kmh: float = 22.0,
    pre_pickup_buffer_minutes: int = 5,
    post_pickup_buffer_minutes: int = 3,
    now: datetime | None = None,
    stale_after_seconds: int = DEFAULT_STALE_AFTER_SECONDS,
) -> int | None:
    """Estimate whole minutes to delivery from straight-line distances.

    Returns ``None`` when the rider is unavailable, stale, the speed is invalid,
    or the order has already reached a terminal state.
    """

    if order_status in FINISHED_ORDER_STATUSES:
        return None
    if rider_lat is None or rider_lng is None or rider_last_seen is None:
        return None
    if not isfinite(speed_kmh) or speed_kmh <= 0:
        return None

    current_time = _utc(now or datetime.now(UTC))
    last_seen = _utc(rider_last_seen)
    if (current_time - last_seen).total_seconds() > stale_after_seconds:
        return None

    rider_to_customer = haversine_km(
        rider_lat,
        rider_lng,
        customer_lat,
        customer_lng,
    )
    if order_status == PICKED_UP_STATUS:
        distance_km = rider_to_customer
        buffer_minutes = post_pickup_buffer_minutes
    else:
        rider_to_restaurant = haversine_km(
            rider_lat,
            rider_lng,
            restaurant_lat,
            restaurant_lng,
        )
        restaurant_to_customer = haversine_km(
            restaurant_lat,
            restaurant_lng,
            customer_lat,
            customer_lng,
        )
        distance_km = rider_to_restaurant + restaurant_to_customer
        buffer_minutes = pre_pickup_buffer_minutes

    travel_minutes = distance_km / speed_kmh * 60
    return ceil(travel_minutes + buffer_minutes)


calculate_eta_minutes = estimate_eta_minutes
