"""Tests for dispatch stream consumption and recovery behavior."""

from __future__ import annotations

from uuid import uuid4

import pytest
from app.models.dispatch import RiderOffer
from app.schemas.rider_location import RiderLocationRequest
from app.services.location_service import store_rider_location
from app.workers import dispatch_worker
from redis.exceptions import ResponseError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


class BoundSessionFactory:
    """Expose the real test session through the worker session-factory protocol."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    def __call__(self):
        return self

    async def __aenter__(self) -> AsyncSession:
        return self.session

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        return None


class GroupRedis:
    """Minimal Redis double for consumer-group creation."""

    async def xgroup_create(self, *args, **kwargs) -> None:
        raise ResponseError("BUSYGROUP Consumer Group name already exists")


class ReadRedis:
    """Minimal Redis double for stream read options."""

    def __init__(self) -> None:
        self.kwargs: dict = {}

    async def xreadgroup(self, *args, **kwargs):
        self.kwargs = kwargs
        return []


class RecoveryRedis:
    """Minimal Redis double that records DLQ publication and acknowledgement order."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    async def xadd(self, stream, fields, **kwargs):
        self.calls.append(("xadd", {"stream": stream, **fields}))
        return "2-0"

    async def xack(self, stream, group, message_id):
        self.calls.append(("xack", {"stream": stream, "group": group, "id": message_id}))
        return 1


@pytest.mark.asyncio
async def test_busy_consumer_group_is_safe_to_ignore() -> None:
    """Multiple worker processes can initialize the same group concurrently."""

    await dispatch_worker.ensure_consumer_group(GroupRedis())  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_real_redis_consumer_group_is_idempotent(redis_client) -> None:
    """The real Redis group can be initialized repeatedly by worker processes."""

    await redis_client.delete(dispatch_worker.DISPATCH_STREAM)
    try:
        await dispatch_worker.ensure_consumer_group(redis_client)
        await dispatch_worker.ensure_consumer_group(redis_client)
        groups = await redis_client.xinfo_groups(dispatch_worker.DISPATCH_STREAM)
        assert [group["name"] for group in groups] == [dispatch_worker.DISPATCH_GROUP]
    finally:
        await redis_client.delete(dispatch_worker.DISPATCH_STREAM)


@pytest.mark.asyncio
async def test_dispatch_event_uses_real_postgres_and_redis(
    db_session: AsyncSession,
    redis_client,
    settings,
) -> None:
    """A real nearby rider is offered through the worker's database and Redis path."""

    *_, rider, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )
    await store_rider_location(
        redis_client,
        rider.id,
        RiderLocationRequest(lat=28.63, lng=79.80, seq=1),
        settings,
    )

    await dispatch_worker.process_dispatch_event(
        redis_client,
        BoundSessionFactory(db_session),
        order.id,
        settings,
    )

    offer = await db_session.scalar(
        select(RiderOffer).where(RiderOffer.order_id == order.id)
    )
    assert offer is not None
    assert offer.rider_id == rider.id


@pytest.mark.asyncio
async def test_stream_read_stays_below_redis_socket_timeout() -> None:
    """The blocking read remains below the configured five-second socket timeout."""

    redis = ReadRedis()
    assert await dispatch_worker._read_new_messages(redis, "consumer-1") == []  # type: ignore[arg-type]
    assert redis.kwargs["block"] == 2_000
    assert redis.kwargs["count"] == 50


@pytest.mark.asyncio
async def test_fifth_delivery_moves_event_to_dlq_before_ack(settings) -> None:
    """A repeatedly failing message is copied to the DLQ before acknowledgement."""

    redis = RecoveryRedis()
    message_id = "1-0"
    fields = {"event_id": "event-1", "event_type": "OrderReady", "order_id": str(uuid4())}

    await dispatch_worker.process_stream_message(
        redis,  # type: ignore[arg-type]
        None,  # type: ignore[arg-type]
        message_id,
        fields,
        settings,
        delivery_count=5,
    )

    assert [call[0] for call in redis.calls] == ["xadd", "xack"]
    assert redis.calls[0][1]["stream"] == dispatch_worker.DISPATCH_DLQ
    assert redis.calls[0][1]["source_message_id"] == message_id
    assert redis.calls[0][1]["delivery_count"] == "5"


@pytest.mark.asyncio
async def test_successful_dispatch_acknowledges_after_database_processing(
    settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stream acknowledgement occurs only after dispatch processing returns."""

    redis = RecoveryRedis()
    order_id = str(uuid4())
    sequence: list[str] = []

    async def process(*args, **kwargs) -> None:
        sequence.append("database_commit")

    monkeypatch.setattr(dispatch_worker, "process_dispatch_event", process)
    await dispatch_worker.process_stream_message(
        redis,  # type: ignore[arg-type]
        None,  # type: ignore[arg-type]
        "1-0",
        {"event_id": "event-1", "event_type": "OrderReady", "order_id": order_id},
        settings,
    )
    sequence.append(redis.calls[-1][0])

    assert sequence == ["database_commit", "xack"]
