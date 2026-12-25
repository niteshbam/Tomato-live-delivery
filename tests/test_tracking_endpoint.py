"""Tests for the live tracking SSE stream."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from app.api.tracking import (
    authorize_tracking_order,
    get_tracking_redis,
    stream_order_tracking,
)
from app.core.exceptions import ForbiddenError, OrderNotFoundError, ServiceUnavailableError
from app.models.events import OrderEvent
from httpx import AsyncClient
from redis.exceptions import ConnectionError as RedisConnectionError


class FakePubSub:
    """Small Pub/Sub double that records lifecycle calls and emits queued data."""

    def __init__(self, messages: list[dict]) -> None:
        self.messages = messages
        self.subscribed: list[str] = []
        self.unsubscribed: list[str] = []
        self.closed = False

    async def subscribe(self, channel: str) -> None:
        self.subscribed.append(channel)

    async def unsubscribe(self, channel: str) -> None:
        self.unsubscribed.append(channel)

    async def get_message(self, *, ignore_subscribe_messages: bool, timeout: float) -> dict:
        assert ignore_subscribe_messages is True
        assert timeout == 1.0
        return self.messages.pop(0)

    async def aclose(self) -> None:
        self.closed = True


class FakeRedis:
    """Redis client double exposing one Pub/Sub connection."""

    def __init__(self, pubsub: FakePubSub) -> None:
        self._pubsub = pubsub

    def pubsub(self) -> FakePubSub:
        return self._pubsub


class LostPubSub(FakePubSub):
    """Pub/Sub double that loses Redis after the initial snapshot."""

    async def get_message(self, *, ignore_subscribe_messages: bool, timeout: float) -> dict:
        raise RedisConnectionError("Redis connection lost")


def _event(event_id: int, status: str) -> OrderEvent:
    """Create a detached timeline row for stream normalization tests."""

    return OrderEvent(
        id=event_id,
        order_id=uuid4(),
        event_type="ORDER_STATUS_CHANGED",
        payload={"to_status": status},
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


@pytest.mark.asyncio
async def test_stream_forwards_status_and_location_frames(monkeypatch) -> None:
    """A connected stream forwards durable status and transient GPS events."""

    order_id = uuid4()
    pubsub = FakePubSub(
        [
            {
                "type": "message",
                "data": json.dumps({"event": "order_status"}),
            },
            {
                "type": "message",
                "data": json.dumps(
                    {
                        "event": "rider_location",
                        "lat": 28.63,
                        "lng": 79.80,
                        "updated_at": "2026-01-01T00:00:01+00:00",
                    }
                ),
            },
        ]
    )
    redis = FakeRedis(pubsub)
    snapshots = iter(
        [
            {
                "order_id": str(order_id),
                "status": "READY",
                "dispatch_status": "SEARCHING",
                "rider_id": str(uuid4()),
                "lat": 28.63,
                "lng": 79.80,
                "eta_minutes": 12,
                "eta_is_approximate": True,
                "last_event_id": None,
                "updated_at": "2026-01-01T00:00:00+00:00",
            },
            {
                "order_id": str(order_id),
                "status": "READY",
                "dispatch_status": "SEARCHING",
                "rider_id": str(uuid4()),
                "lat": 28.631,
                "lng": 79.801,
                "eta_minutes": 11,
                "eta_is_approximate": True,
                "last_event_id": 1,
                "updated_at": "2026-01-01T00:00:01+00:00",
            },
        ]
    )
    async def read_snapshot(_order_id, _redis):
        return next(snapshots)

    async def read_events(_order_id, _last_id):
        return [_event(1, "READY")]

    monkeypatch.setattr("app.api.tracking._read_snapshot", read_snapshot)
    monkeypatch.setattr("app.api.tracking._read_events", read_events)

    stream = stream_order_tracking(order_id, redis)
    snapshot_frame = await stream.__anext__()
    status_frame = await stream.__anext__()
    location_frame = await stream.__anext__()
    await stream.aclose()

    assert snapshot_frame.event == "snapshot"
    assert status_frame.event == "order_status"
    assert status_frame.id == "1"
    assert status_frame.data["status"] == "READY"
    assert location_frame.event == "rider_location"
    assert location_frame.id is None
    assert location_frame.data["eta_minutes"] == 11
    assert pubsub.subscribed == [f"tracking:order:{order_id}"]
    assert pubsub.unsubscribed == [f"tracking:order:{order_id}"]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_tracking_requires_authentication_before_streaming(
    client: AsyncClient,
) -> None:
    """Missing credentials fail before an SSE response can begin."""

    response = await client.get(f"/api/orders/{uuid4()}/track")

    assert response.status_code == 401


@pytest.mark.asyncio
async def test_invalid_last_event_id_is_ignored(monkeypatch) -> None:
    """Malformed reconnect IDs do not trigger an invalid replay query."""

    order_id = uuid4()
    pubsub = FakePubSub([])
    redis = FakeRedis(pubsub)
    replay_calls = 0

    async def read_snapshot(_order_id, _redis):
        return {
            "order_id": str(order_id),
            "status": "READY",
            "rider_id": None,
            "lat": None,
            "lng": None,
            "eta_minutes": None,
            "eta_is_approximate": True,
            "last_event_id": None,
            "updated_at": "2026-01-01T00:00:00+00:00",
        }

    async def read_events(_order_id, _last_id):
        nonlocal replay_calls
        replay_calls += 1
        return []

    monkeypatch.setattr("app.api.tracking._read_snapshot", read_snapshot)
    monkeypatch.setattr("app.api.tracking._read_events", read_events)

    stream = stream_order_tracking(order_id, redis, "not-an-integer")
    frame = await stream.__anext__()
    await stream.aclose()

    assert frame.event == "snapshot"
    assert replay_calls == 0


@pytest.mark.asyncio
async def test_redis_loss_closes_stream_and_unsubscribes(monkeypatch) -> None:
    """A mid-stream Redis failure ends the response so the client can reconnect."""

    order_id = uuid4()
    pubsub = LostPubSub([])
    redis = FakeRedis(pubsub)

    async def read_snapshot(_order_id, _redis):
        return {
            "order_id": str(order_id),
            "status": "READY",
            "rider_id": None,
            "lat": None,
            "lng": None,
            "eta_minutes": None,
            "eta_is_approximate": True,
            "last_event_id": None,
            "updated_at": "2026-01-01T00:00:00+00:00",
        }

    monkeypatch.setattr("app.api.tracking._read_snapshot", read_snapshot)

    stream = stream_order_tracking(order_id, redis)
    await stream.__anext__()
    with pytest.raises(StopAsyncIteration):
        await stream.__anext__()

    assert pubsub.unsubscribed == [f"tracking:order:{order_id}"]
    assert pubsub.closed is True


@pytest.mark.asyncio
async def test_redis_connect_failure_is_service_unavailable(monkeypatch) -> None:
    """Redis failure before response creation maps to the public 503 error."""

    async def fail_initialize():
        raise RedisConnectionError("Redis is unavailable")

    monkeypatch.setattr("app.api.tracking.initialize_redis", fail_initialize)

    with pytest.raises(ServiceUnavailableError):
        await get_tracking_redis()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "status_code", "error_code"),
    [
        (ForbiddenError("Not permitted"), 403, "FORBIDDEN"),
        (OrderNotFoundError("Order not found"), 404, "ORDER_NOT_FOUND"),
    ],
)
async def test_authorization_failures_happen_before_sse(
    app,
    client: AsyncClient,
    error,
    status_code: int,
    error_code: str,
) -> None:
    """Forbidden and missing orders return JSON before any stream bytes."""

    async def reject_order():
        raise error

    async def unused_redis():
        return None

    app.dependency_overrides[authorize_tracking_order] = reject_order
    app.dependency_overrides[get_tracking_redis] = unused_redis
    try:
        response = await client.get(f"/api/orders/{uuid4()}/track")
    finally:
        app.dependency_overrides.pop(authorize_tracking_order, None)
        app.dependency_overrides.pop(get_tracking_redis, None)

    assert response.status_code == status_code
    assert response.json()["error"]["code"] == error_code


@pytest.mark.asyncio
async def test_reconnect_replays_each_new_event_once(monkeypatch) -> None:
    """A reconnect replays newer IDs and the snapshot does not duplicate them."""

    order_id = uuid4()
    pubsub = FakePubSub([])
    redis = FakeRedis(pubsub)

    async def read_snapshot(_order_id, _redis):
        return {
            "order_id": str(order_id),
            "status": "READY",
            "rider_id": None,
            "lat": None,
            "lng": None,
            "eta_minutes": None,
            "eta_is_approximate": True,
            "last_event_id": 4,
            "updated_at": "2026-01-01T00:00:00+00:00",
        }

    async def read_events(_order_id, last_id):
        assert last_id == 3
        return [_event(4, "READY")]

    monkeypatch.setattr("app.api.tracking._read_snapshot", read_snapshot)
    monkeypatch.setattr("app.api.tracking._read_events", read_events)

    stream = stream_order_tracking(order_id, redis, "3")
    replay_frame = await stream.__anext__()
    snapshot_frame = await stream.__anext__()
    await stream.aclose()

    assert replay_frame.event == "order_status"
    assert replay_frame.id == "4"
    assert snapshot_frame.event == "snapshot"
    assert snapshot_frame.id == "4"


@pytest.mark.asyncio
async def test_heartbeat_refreshes_state_and_closes_after_terminal_status(monkeypatch) -> None:
    """Heartbeat refreshes assignment state and closes after delivery/cancellation."""

    order_id = uuid4()
    pubsub = FakePubSub([None])
    redis = FakeRedis(pubsub)
    snapshots = iter(
        [
            {
                "order_id": str(order_id),
                "status": "READY",
                "rider_id": str(uuid4()),
                "lat": 28.63,
                "lng": 79.80,
                "eta_minutes": 10,
                "eta_is_approximate": True,
                "last_event_id": None,
                "updated_at": "2026-01-01T00:00:00+00:00",
            },
            {
                "order_id": str(order_id),
                "status": "CANCELLED",
                "rider_id": None,
                "lat": None,
                "lng": None,
                "eta_minutes": None,
                "eta_is_approximate": True,
                "last_event_id": None,
                "updated_at": "2026-01-01T00:00:15+00:00",
            },
        ]
    )
    monkeypatch.setattr("app.api.tracking.HEARTBEAT_SECONDS", 0.0)

    async def read_snapshot(_order_id, _redis):
        return next(snapshots)

    async def read_events(_order_id, _last_id):
        return []

    monkeypatch.setattr("app.api.tracking._read_snapshot", read_snapshot)
    monkeypatch.setattr("app.api.tracking._read_events", read_events)

    stream = stream_order_tracking(order_id, redis)
    initial = await stream.__anext__()
    heartbeat = await stream.__anext__()
    terminal = await stream.__anext__()
    with pytest.raises(StopAsyncIteration):
        await stream.__anext__()

    assert initial.event == "snapshot"
    assert heartbeat.event == "heartbeat"
    assert heartbeat.data["rider_id"] is None
    assert heartbeat.data["eta_minutes"] is None
    assert terminal.event == "terminal"
    assert terminal.data == {"status": "CANCELLED"}
    assert pubsub.closed is True
