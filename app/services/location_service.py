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

LOCATION_UPDATE_SCRIPT = """
local meta_key = KEYS[1]
local geo_key = KEYS[2]
local receipt_epoch = tonumber(ARGV[1])
local receipt_iso = ARGV[2]
local incoming_seq = ARGV[3]
local incoming_recorded_epoch = ARGV[4]
local incoming_recorded_iso = ARGV[5]
local incoming_speed = ARGV[6]
local ttl_seconds = tonumber(ARGV[7])
local restart_after = tonumber(ARGV[8])

local existing_seq = redis.call("HGET", meta_key, "seq")
local existing_recorded_epoch = tonumber(redis.call("HGET", meta_key, "recorded_at_epoch"))
local existing_last_seen = tonumber(redis.call("HGET", meta_key, "last_seen"))
local has_incoming_seq = incoming_seq ~= ""
local has_incoming_recorded = incoming_recorded_epoch ~= ""

if existing_seq ~= false or existing_recorded_epoch ~= nil or existing_last_seen ~= nil then
    if existing_seq ~= false and existing_seq ~= "" and has_incoming_seq then
        local old_seq = tonumber(existing_seq)
        local new_seq = tonumber(incoming_seq)
        if new_seq < old_seq then
            if not has_incoming_recorded or existing_recorded_epoch == nil or
               tonumber(incoming_recorded_epoch) <= existing_recorded_epoch + restart_after then
                return 0
            end
        elseif new_seq <= old_seq then
            return 0
        end
    elseif has_incoming_recorded and existing_recorded_epoch ~= nil then
        if tonumber(incoming_recorded_epoch) <= existing_recorded_epoch then
            return 0
        end
    elseif existing_last_seen ~= nil and receipt_epoch <= existing_last_seen then
        return 0
    end
end

redis.call(
    "HSET", meta_key,
    "lat", ARGV[9],
    "lng", ARGV[10],
    "last_seen", receipt_epoch,
    "seq", incoming_seq,
    "recorded_at", incoming_recorded_iso,
    "recorded_at_epoch", incoming_recorded_epoch,
    "speed", incoming_speed
)
redis.call("EXPIRE", meta_key, ttl_seconds)
redis.call("GEOADD", geo_key, ARGV[10], ARGV[9], ARGV[11])
return 1
"""


def rider_meta_key(rider_id: UUID) -> str:
    """Return the Redis hash key for a rider's latest location metadata."""

    return f"rider:meta:{rider_id}"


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
    recorded_at = payload.recorded_at
    try:
        accepted = await redis.eval(
            LOCATION_UPDATE_SCRIPT,
            2,
            rider_meta_key(rider_id),
            GEO_KEY,
            str(receipt.timestamp()),
            receipt.isoformat(),
            "" if payload.seq is None else str(payload.seq),
            "" if recorded_at is None else str(recorded_at.timestamp()),
            (recorded_at or receipt).isoformat(),
            "" if payload.speed is None else str(payload.speed),
            str(settings.rider_meta_ttl_seconds),
            str(settings.rider_stale_after_seconds),
            str(payload.lat),
            str(payload.lng),
            str(rider_id),
        )
    except RedisError as exc:
        raise ServiceUnavailableError("Location storage is unavailable") from exc

    return RiderLocationResponse(accepted=bool(accepted))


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
            "last_seen": str(recorded_at.timestamp()),
            "seq": "0",
            "recorded_at": recorded_at.isoformat(),
            "recorded_at_epoch": str(recorded_at.timestamp()),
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
