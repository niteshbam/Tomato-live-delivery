"""Rider location storage and Redis key ownership."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import ServiceUnavailableError
from app.models.dispatch import Assignment
from app.models.order import Order
from app.models.user import Rider
from app.schemas.rider_location import RiderLocationRequest, RiderLocationResponse

GEO_KEY = "riders:geo"
TRACK_HISTORY_LIMIT = 150
TRACK_HISTORY_TTL_SECONDS = 5 * 60
logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class NearbyRider:
    """A fresh rider location returned by Redis nearby search."""

    rider_id: UUID
    distance_km: float
    lat: float
    lng: float
    last_seen: datetime
    seq: int | None
    recorded_at: datetime | None
    speed: float | None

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
local track_entry = ARGV[12]
local track_limit = tonumber(ARGV[13])
local track_ttl_seconds = tonumber(ARGV[14])

if redis.call("EXISTS", KEYS[3]) == 1 then
    return 0
end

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

local stored_seq = incoming_seq
if not has_incoming_seq and existing_seq ~= false then
    stored_seq = existing_seq
end

redis.call(
    "HSET", meta_key,
    "lat", ARGV[9],
    "lng", ARGV[10],
    "last_seen", receipt_epoch,
    "seq", stored_seq,
    "recorded_at", incoming_recorded_iso,
    "recorded_at_epoch", incoming_recorded_epoch,
    "speed", incoming_speed
)
redis.call("EXPIRE", meta_key, ttl_seconds)
redis.call("GEOADD", geo_key, ARGV[10], ARGV[9], ARGV[11])
redis.call("RPUSH", KEYS[4], track_entry)
redis.call("LTRIM", KEYS[4], -track_limit, -1)
redis.call("EXPIRE", KEYS[4], track_ttl_seconds)
return 1
"""


def rider_meta_key(rider_id: UUID) -> str:
    """Return the Redis hash key for a rider's latest location metadata."""

    return f"rider:meta:{rider_id}"


def rider_offline_key(rider_id: UUID) -> str:
    """Return the Redis key that blocks pings after a rider goes offline."""

    return f"rider:offline:{rider_id}"


def rider_track_key(rider_id: UUID) -> str:
    """Return the short-lived accepted location history key for a rider."""

    return f"rider:track:{rider_id}"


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
            4,
            rider_meta_key(rider_id),
            GEO_KEY,
            rider_offline_key(rider_id),
            rider_track_key(rider_id),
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
            json.dumps(
                {
                    "lat": payload.lat,
                    "lng": payload.lng,
                    "recorded_at": (recorded_at or receipt).isoformat(),
                    "received_at": receipt.isoformat(),
                    "seq": payload.seq,
                    "speed": payload.speed,
                },
                separators=(",", ":"),
            ),
            str(TRACK_HISTORY_LIMIT),
            str(TRACK_HISTORY_TTL_SECONDS),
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


async def mark_rider_seen(
    session: AsyncSession,
    rider_id: UUID,
    *,
    seen_at: datetime | None = None,
    stale_after_seconds: int = 60,
) -> None:
    """Mark a rider online and lazily refresh PostgreSQL last_seen_at."""

    now = seen_at or datetime.now(UTC)
    threshold = now - timedelta(seconds=stale_after_seconds)
    statement = (
        update(Rider)
        .where(
            Rider.id == rider_id,
            or_(Rider.last_seen_at.is_(None), Rider.last_seen_at < threshold),
        )
        .values(last_seen_at=now)
    )
    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    async with transaction:
        await session.execute(statement)


async def publish_rider_location_events(
    session: AsyncSession,
    redis: Redis,
    rider_id: UUID,
    payload: RiderLocationRequest,
    *,
    updated_at: datetime,
) -> None:
    """Publish a transient rider-location frame for every active assignment."""

    assignments = (
        await session.execute(
            select(Assignment.order_id, Order.status)
            .join(Order, Order.id == Assignment.order_id)
            .where(Assignment.rider_id == rider_id, Assignment.status == "ACTIVE")
        )
    ).all()
    for order_id, status in assignments:
        event = json.dumps(
            {
                "event": "rider_location",
                "lat": payload.lat,
                "lng": payload.lng,
                "speed": payload.speed,
                "seq": payload.seq,
                "eta_minutes": None,
                "eta_is_approximate": True,
                "status": status,
                "updated_at": updated_at.isoformat(),
            },
            separators=(",", ":"),
        )
        try:
            await redis.publish(f"tracking:order:{order_id}", event)
        except RedisError:
            logger.warning(
                "Could not publish rider location",
                extra={"rider_id": str(rider_id), "order_id": str(order_id)},
                exc_info=True,
            )


async def set_rider_online(session: AsyncSession, redis: Redis, rider_id: UUID) -> None:
    """Set a rider online without changing the freshness timestamp."""

    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    async with transaction:
        await session.execute(
            update(Rider).where(Rider.id == rider_id).values(is_online=True)
        )
        await redis.delete(rider_offline_key(rider_id))


async def set_rider_offline(session: AsyncSession, redis: Redis, rider_id: UUID) -> None:
    """Set a rider offline and remove its transient Redis location state."""

    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    try:
        async with transaction:
            await session.execute(
                update(Rider).where(Rider.id == rider_id).values(is_online=False)
            )
            pipeline = redis.pipeline(transaction=True)
            pipeline.zrem(GEO_KEY, str(rider_id))
            pipeline.delete(rider_meta_key(rider_id))
            pipeline.delete(rider_track_key(rider_id))
            pipeline.set(rider_offline_key(rider_id), "1")
            await pipeline.execute()
    except RedisError as exc:
        raise ServiceUnavailableError("Location storage is unavailable") from exc


def _parse_location_timestamp(value: str | None) -> datetime | None:
    """Parse either the current epoch representation or an older ISO value."""

    if not value:
        return None
    try:
        return datetime.fromtimestamp(float(value), tz=UTC)
    except ValueError:
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        return parsed.astimezone(UTC)


async def _nearby_candidates(
    redis: Redis,
    *,
    lat: float,
    lng: float,
    radius_km: float,
    count: int,
    stale_after_seconds: int,
) -> tuple[list[NearbyRider], int]:
    """Search Redis and retain only candidates with usable fresh metadata."""

    results = await redis.geosearch(
        GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=count,
        withcoord=True,
        withdist=True,
    )
    if not results:
        return [], 0

    pipeline = redis.pipeline(transaction=False)
    for result in results:
        pipeline.hgetall(f"rider:meta:{result[0]}")
    metadata = await pipeline.execute()
    # Expired metadata means no ping for a whole TTL: drop those GEO members.
    expired = [result[0] for result, meta in zip(results, metadata, strict=True) if not meta]
    if expired:
        await redis.zrem(GEO_KEY, *expired)
    now = datetime.now(UTC)
    riders: list[NearbyRider] = []
    for result, meta in zip(results, metadata, strict=True):
        if not meta:
            continue
        last_seen = _parse_location_timestamp(meta.get("last_seen"))
        if last_seen is None or (now - last_seen).total_seconds() > stale_after_seconds:
            continue
        try:
            rider_id = UUID(str(result[0]))
            rider_lat = float(meta["lat"])
            rider_lng = float(meta["lng"])
            distance_km = float(result[1])
        except (KeyError, TypeError, ValueError):
            continue
        recorded_at = _parse_location_timestamp(meta.get("recorded_at"))
        try:
            seq = int(meta["seq"]) if meta.get("seq") else None
        except ValueError:
            seq = None
        try:
            speed = float(meta["speed"]) if meta.get("speed") else None
        except ValueError:
            speed = None
        riders.append(
            NearbyRider(
                rider_id=rider_id,
                distance_km=distance_km,
                lat=rider_lat,
                lng=rider_lng,
                last_seen=last_seen,
                seq=seq,
                recorded_at=recorded_at,
                speed=speed,
            )
        )
    return riders, len(expired)


async def find_nearby_riders(
    redis: Redis,
    lat: float,
    lng: float,
    radius_km: float = 5,
    limit: int = 50,
    stale_after_seconds: int = 60,
) -> list[NearbyRider]:
    """Find fresh riders ordered by Redis GEO distance."""

    if limit <= 0:
        return []
    count = limit
    try:
        while True:
            riders, removed = await _nearby_candidates(
                redis,
                lat=lat,
                lng=lng,
                radius_km=radius_km,
                count=count,
                stale_after_seconds=stale_after_seconds,
            )
            if riders:
                return riders[:limit]
            if removed:
                continue
            if count >= 200:
                return []
            count = 200
    except RedisError as exc:
        raise ServiceUnavailableError("Location search is unavailable") from exc
