"""Tests for the live tracking SSE stream."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from app.api.tracking import stream_order_tracking
from app.models.events import OrderEvent
from httpx import AsyncClient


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
