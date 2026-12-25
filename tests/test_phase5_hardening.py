"""Regression tests for the Phase 5 review findings."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from app.api.tracking import (
    authorize_tracking_order,
    get_tracking_redis,
    stream_order_tracking,
)
from app.models.events import OrderEvent
from app.services.tracking_service import order_event_frame
from httpx import AsyncClient

from tests.test_tracking_endpoint import FakePubSub, FakeRedis


def _row(event_id: int, payload: dict) -> OrderEvent:
    return OrderEvent(
        id=event_id,
        order_id=uuid4(),
        event_type="ORDER_STATUS_CHANGED",
        payload=payload,
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


def _snapshot(status: str, latest_id: int) -> dict:
    return {
        "status": status,
        "rider_id": None,
        "lat": None,
        "lng": None,
        "eta_minutes": None,
        "eta_is_approximate": True,
        "last_event_id": latest_id,
    }


def _patch(monkeypatch, current: dict, rows: list[list[OrderEvent]]) -> None:
    """Each replay call returns the next batch of rows newer than the id asked for."""

    batches = iter(rows)

    async def read_snapshot(_order_id, _redis):
        return current

    async def read_events(_order_id, last_id):
        return [row for row in next(batches, []) if row.id > last_id]

    monkeypatch.setattr("app.api.tracking._read_snapshot", read_snapshot)
    monkeypatch.setattr("app.api.tracking._read_events", read_events)


@pytest.mark.asyncio
async def test_endpoint_returns_an_event_stream(app, client: AsyncClient, monkeypatch) -> None:
    """A finished order closes at once, so the whole HTTP response can be read."""

    _patch(monkeypatch, _snapshot("DELIVERED", 1), [])

    async def allow():
        return None

    async def fake_redis():
        return FakeRedis(FakePubSub([]))

    app.dependency_overrides[authorize_tracking_order] = allow
    app.dependency_overrides[get_tracking_redis] = fake_redis
    try:
        response = await client.get(f"/api/orders/{uuid4()}/track")
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert "event: snapshot" in response.text
    assert "event: terminal" in response.text


@pytest.mark.asyncio
@pytest.mark.parametrize("last_event_id", ["900000", "999999999999999999999"])
async def test_impossible_last_event_id_does_not_hide_live_events(
    monkeypatch, last_event_id: str
) -> None:
    ready = _row(5, {"to_status": "READY"})
    # The first batch answers the replay, the second the live message.
    batches = [[], [ready]] if last_event_id == "900000" else [[ready]]
    _patch(monkeypatch, _snapshot("ACCEPTED", 4), batches)
    pubsub = FakePubSub([{"type": "message", "data": "{}"}])
    stream = stream_order_tracking(uuid4(), FakeRedis(pubsub), last_event_id)

    first = await anext(stream)
    second = await anext(stream)
    await stream.aclose()

    assert (first.event, first.id) == ("snapshot", "4")
    assert (second.event, second.id) == ("order_status", "5")


@pytest.mark.asyncio
async def test_event_between_replay_and_snapshot_is_sent(monkeypatch) -> None:
    missed = _row(5, {"to_status": "READY"})
    _patch(
        monkeypatch,
        _snapshot("READY", 5),
        [[_row(4, {"to_status": "ACCEPTED"})], [missed]],
    )
    stream = stream_order_tracking(uuid4(), FakeRedis(FakePubSub([])), "3")

    frames = [await anext(stream) for _ in range(3)]
    await stream.aclose()

    assert [(frame.event, frame.id) for frame in frames] == [
        ("order_status", "4"),
        ("order_status", "5"),
        ("snapshot", "5"),
    ]


def test_dispatch_event_keeps_the_order_status() -> None:
    frame = order_event_frame(_row(1, {"to_dispatch_status": "OFFERED"}))

    assert frame["data"]["status"] == "READY"
    assert frame["data"]["dispatch_status"] == "OFFERED"
