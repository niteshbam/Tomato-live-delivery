"""Authenticated Server-Sent Events order tracking endpoint."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterable, AsyncIterator
from contextlib import aclosing
from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, Depends, Header
from fastapi.sse import EventSourceResponse, ServerSentEvent
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.api.dependencies import get_current_actor
from app.core.exceptions import ServiceUnavailableError
from app.core.security import CurrentActor
from app.infrastructure.database import database
from app.infrastructure.redis import initialize_redis
from app.models.events import OrderEvent
from app.services.auth_service import assert_order_read_access
from app.services.tracking_service import (
    events_after,
    order_event_frame,
    snapshot,
)

router = APIRouter(prefix="/api/orders", tags=["tracking"])
TRACKING_CHANNEL_PREFIX = "tracking:order:"
HEARTBEAT_SECONDS = 15.0
FINISHED_STATUSES = frozenset({"DELIVERED", "CANCELLED"})


async def authorize_tracking_order(
    order_id: UUID,
    actor: CurrentActor = Depends(get_current_actor),
) -> CurrentActor:
    """Authorize before the SSE response starts, using a short-lived session."""

    async with database.session_factory() as session:
        await assert_order_read_access(session, actor, order_id)
    return actor


async def get_tracking_redis() -> Redis:
    """Verify Redis before opening the response so connect failures remain 503s."""

    try:
        client = await initialize_redis()
        await client.ping()
    except RedisError as exc:
        raise ServiceUnavailableError("Tracking stream is unavailable") from exc
    return client


async def _read_snapshot(order_id: UUID, redis: Redis) -> dict:
    """Read a fresh snapshot with a session that ends before the next stream wait."""

    async with database.session_factory() as session:
        return await snapshot(session, redis, order_id)


async def _read_events(order_id: UUID, last_id: int) -> list[OrderEvent]:
    """Read replay rows without retaining a database session between frames."""

    async with database.session_factory() as session:
        return await events_after(session, order_id, last_id)


def _valid_last_event_id(value: str | None) -> int | None:
    """Return a non-negative Last-Event-ID or ignore malformed input."""

    if value is None:
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if 0 <= parsed < 2**63 else None


def _event_from_order_event(event) -> ServerSentEvent:
    """Build an SSE status frame from a stored timeline row."""

    frame = order_event_frame(event)
    data = dict(frame["data"])
    data.setdefault("updated_at", event.created_at.isoformat())
    return ServerSentEvent(data=data, event="order_status", id=str(event.id))


def _location_event(payload: dict, current_snapshot: dict) -> ServerSentEvent:
    """Build a transient location frame and attach the current approximate ETA."""

    data = {
        "lat": payload.get("lat"),
        "lng": payload.get("lng"),
        "speed": payload.get("speed"),
        "seq": payload.get("seq"),
        "eta_minutes": current_snapshot.get("eta_minutes"),
        "eta_is_approximate": True,
        "status": payload.get("status", current_snapshot.get("status")),
        "updated_at": payload.get("updated_at", datetime.now(UTC).isoformat()),
    }
    return ServerSentEvent(data=data, event="rider_location")


def _terminal_event(status: str) -> ServerSentEvent:
    """Build the final frame sent before a finished stream closes."""

    return ServerSentEvent(
        data={"status": status},
        event="terminal",
    )


async def stream_order_tracking(
    order_id: UUID,
    redis: Redis,
    last_event_id: str | None = None,
) -> AsyncIterator[ServerSentEvent]:
    """Replay and stream order changes through Redis Pub/Sub."""

    pubsub = redis.pubsub()
    channel = f"{TRACKING_CHANNEL_PREFIX}{order_id}"
    last_id = _valid_last_event_id(last_event_id)
    last_sent_id = last_id if last_id is not None else 0
    subscribed = False
    heartbeat_started = time.monotonic()

    try:
        await pubsub.subscribe(channel)
        subscribed = True

        if last_id is not None:
            replay = await _read_events(order_id, last_id)
            for event in replay:
                last_sent_id = event.id
                yield _event_from_order_event(event)

        current = await _read_snapshot(order_id, redis)
        latest_id = current.get("last_event_id") or 0
        if last_id is None or last_id > latest_id:
            # No usable Last-Event-ID: the snapshot covers everything up to here.
            last_sent_id = latest_id
        elif latest_id > last_sent_id:
            # Events committed between the replay and the snapshot.
            for event in await _read_events(order_id, last_sent_id):
                last_sent_id = event.id
                yield _event_from_order_event(event)
        yield ServerSentEvent(
            data=current,
            event="snapshot",
            id=str(last_sent_id) if last_sent_id else None,
        )
        if current["status"] in FINISHED_STATUSES:
            yield _terminal_event(current["status"])
            return

        while True:
            message = await pubsub.get_message(
                ignore_subscribe_messages=True,
                timeout=1.0,
            )
            if message is not None and message.get("type") == "message":
                try:
                    payload = json.loads(message["data"])
                except (TypeError, ValueError):
                    payload = {}
                if payload.get("event") == "rider_location":
                    current = await _read_snapshot(order_id, redis)
                    yield _location_event(payload, current)
                else:
                    replay = await _read_events(order_id, last_sent_id)
                    for event in replay:
                        last_sent_id = event.id
                        yield _event_from_order_event(event)
                        status = order_event_frame(event)["data"].get("status")
                        if status in FINISHED_STATUSES:
                            yield _terminal_event(status)
                            return

            if time.monotonic() - heartbeat_started >= HEARTBEAT_SECONDS:
                current = await _read_snapshot(order_id, redis)
                replay = await _read_events(order_id, last_sent_id)
                for event in replay:
                    last_sent_id = event.id
                    yield _event_from_order_event(event)
                    status = order_event_frame(event)["data"].get("status")
                    if status in FINISHED_STATUSES:
                        yield _terminal_event(status)
                        return
                yield ServerSentEvent(
                    data={
                        "at": datetime.now(UTC).isoformat(),
                        "status": current["status"],
                        "rider_id": current["rider_id"],
                        "lat": current["lat"],
                        "lng": current["lng"],
                        "eta_minutes": current["eta_minutes"],
                        "eta_is_approximate": True,
                    },
                    event="heartbeat",
                )
                if current["status"] in FINISHED_STATUSES:
                    yield _terminal_event(current["status"])
                    return
                heartbeat_started = time.monotonic()
    except asyncio.CancelledError:
        raise
    except RedisError:
        # The response has already started. Closing lets the client reconnect and
        # use Last-Event-ID instead of attempting to write a second HTTP response.
        return
    finally:
        if subscribed:
            try:
                await pubsub.unsubscribe(channel)
            finally:
                await pubsub.aclose()
        else:
            await pubsub.aclose()


@router.get("/{order_id}/track", response_class=EventSourceResponse)
async def track_order_endpoint(
    order_id: UUID,
    _: CurrentActor = Depends(authorize_tracking_order),
    redis: Redis = Depends(get_tracking_redis),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
) -> AsyncIterable[ServerSentEvent]:
    """Stream an authorized order's replay and live tracking events."""

    async with aclosing(stream_order_tracking(order_id, redis, last_event_id)) as frames:
        async for frame in frames:
            yield frame
