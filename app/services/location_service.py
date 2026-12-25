"""Rider location storage and Redis key ownership."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import Settings
from app.core.exceptions import ServiceUnavailableError
from app.schemas.rider_location import RiderLocationRequest, RiderLocationResponse

GEO_KEY = "riders:geo"


def rider_meta_key(rider_id: UUID) -> str:
    """Return the Redis hash key for a rider's latest location metadata."""

    return f"rider:meta:{rider_id}"


def _location_mapping(
    payload: RiderLocationRequest,
    *,
    received_at: datetime,
) -> dict[str, str]:
    """Serialize a location ping using server receipt time for freshness."""

    recorded_at = payload.recorded_at or received_at
    return {
        "lat": str(payload.lat),
        "lng": str(payload.lng),
        "last_seen": received_at.isoformat(),
        "seq": "" if payload.seq is None else str(payload.seq),
        "recorded_at": recorded_at.isoformat(),
        "speed": "" if payload.speed is None else str(payload.speed),
    }


async def store_rider_location(
    redis: Redis,
    rider_id: UUID,
    payload: RiderLocationRequest,
    settings: Settings,
    *,
    received_at: datetime | None = None,
) -> RiderLocationResponse:
    """Store a validated location ping in Redis."""

    receipt = received_at or datetime.now(UTC)
    try:
        pipeline = redis.pipeline(transaction=True)
        pipeline.hset(
            rider_meta_key(rider_id),
            mapping=_location_mapping(payload, received_at=receipt),
        )
        pipeline.expire(rider_meta_key(rider_id), settings.rider_meta_ttl_seconds)
        pipeline.geoadd(GEO_KEY, [payload.lng, payload.lat, str(rider_id)])
        await pipeline.execute()
    except RedisError as exc:
        raise ServiceUnavailableError("Location storage is unavailable") from exc

    return RiderLocationResponse(accepted=True)


async def seed_rider_locations(
    redis: Redis,
    rider_ids: list[UUID],
    *,
    lat: float,
    lng: float,
    recorded_at: datetime,
    ttl_seconds: int,
) -> None:
    """Seed evaluation riders using the same Redis key format as live pings."""

    if not rider_ids:
        return

    pipeline = redis.pipeline(transaction=True)
    for rider_id in rider_ids:
        mapping = {
            "lat": str(lat),
            "lng": str(lng),
            "last_seen": recorded_at.isoformat(),
            "seq": "0",
            "recorded_at": recorded_at.isoformat(),
            "speed": "0",
        }
        pipeline.hset(rider_meta_key(rider_id), mapping=mapping)
        pipeline.expire(rider_meta_key(rider_id), ttl_seconds)
    pipeline.geoadd(
        GEO_KEY,
        [coordinate for rider_id in rider_ids for coordinate in (lng, lat, str(rider_id))],
    )
    try:
        await pipeline.execute()
    except RedisError as exc:
        raise ServiceUnavailableError("Location storage is unavailable") from exc
