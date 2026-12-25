"""Integration tests for transactional outbox publication."""

from __future__ import annotations

import json

import pytest
from app.models.events import OutboxEvent
from app.workers.outbox_worker import DISPATCH_STREAM, publish_outbox_batch
from redis.asyncio import Redis
from redis.asyncio.client import PubSub
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


@pytest.fixture(autouse=True)
async def empty_outbox(db_session: AsyncSession) -> None:
    """Ignore rows committed by other tests; rolled back with this test."""

    await db_session.execute(
        update(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .values(published_at=func.now())
    )


@pytest.mark.asyncio
async def test_order_ready_is_added_to_dispatch_stream(
    db_session: AsyncSession,
    redis_client: Redis,
) -> None:
    """OrderReady is published with the stable fields required by dispatch."""

    *_, order, _ = await _seed_order(db_session)
    event = OutboxEvent(
        event_type="OrderReady",
        order_id=order.id,
        payload={"order_id": str(order.id)},
    )
    db_session.add(event)
    await db_session.flush()

    try:
        assert await publish_outbox_batch(db_session, redis_client) == 1
        messages = await redis_client.xrange(DISPATCH_STREAM, count=10)
        fields = next(fields for _, fields in messages if fields["event_id"] == str(event.id))
        assert fields == {
            "event_id": str(event.id),
            "event_type": "OrderReady",
            "order_id": str(order.id),
        }
        stored = await db_session.scalar(
            select(OutboxEvent).where(OutboxEvent.id == event.id)
        )
        assert stored is not None and stored.published_at is not None
    finally:
        await redis_client.delete(DISPATCH_STREAM)


@pytest.mark.asyncio
async def test_order_status_changed_is_published_to_tracking_channel(
    db_session: AsyncSession,
    redis_client: Redis,
) -> None:
    """OrderStatusChanged is published as the stored JSON payload."""

    *_, order, _ = await _seed_order(db_session)
    event = OutboxEvent(
        event_type="OrderStatusChanged",
        order_id=order.id,
        payload={"event_type": "ORDER_STATUS_CHANGED", "to_status": "READY"},
    )
    db_session.add(event)
    await db_session.flush()

    channel = f"tracking:order:{order.id}"
    pubsub: PubSub = redis_client.pubsub()
    await pubsub.subscribe(channel)
    await pubsub.get_message(timeout=1)
    try:
        assert await publish_outbox_batch(db_session, redis_client) == 1
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1)
        assert message is not None
        assert json.loads(message["data"]) == event.payload
    finally:
        await pubsub.unsubscribe(channel)
        await pubsub.aclose()


@pytest.mark.asyncio
async def test_redis_failure_leaves_outbox_event_unpublished(
    db_session: AsyncSession,
    redis_client: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed Redis call rolls back the publication acknowledgement."""

    *_, order, _ = await _seed_order(db_session)
    event = OutboxEvent(
        event_type="OrderReady",
        order_id=order.id,
        payload={"order_id": str(order.id)},
    )
    db_session.add(event)
    await db_session.flush()

    async def fail_xadd(*args, **kwargs):
        raise RedisConnectionError("Redis is unavailable")

    monkeypatch.setattr(redis_client, "xadd", fail_xadd)
    with pytest.raises(RedisConnectionError):
        await publish_outbox_batch(db_session, redis_client)

    stored = await db_session.scalar(select(OutboxEvent).where(OutboxEvent.id == event.id))
    assert stored is not None and stored.published_at is None
