"""Reliable at-least-once publication of transactional outbox events."""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import configure_logging
from app.infrastructure.database import database
from app.infrastructure.redis import close_redis, initialize_redis
from app.models.events import OutboxEvent

logger = logging.getLogger(__name__)

DISPATCH_STREAM = "dispatch:events"
TRACKING_CHANNEL_PREFIX = "tracking:order:"
STREAM_MAXLEN = 100_000
BATCH_SIZE = 50
POLL_INTERVAL_SECONDS = 0.5
FAILURE_BACKOFF_SECONDS = 1.0


async def _publish_event(redis: Redis, event: OutboxEvent) -> None:
    """Route one outbox event to its Redis destination."""

    if event.event_type in {"OrderReady", "OrderDispatchRetry"}:
        await redis.xadd(
            DISPATCH_STREAM,
            {
                "event_id": str(event.id),
                "event_type": event.event_type,
                "order_id": str(event.order_id),
            },
            maxlen=STREAM_MAXLEN,
            approximate=True,
        )
        return

    if event.event_type == "OrderStatusChanged":
        await redis.publish(
            f"{TRACKING_CHANNEL_PREFIX}{event.order_id}",
            json.dumps(event.payload, separators=(",", ":"), default=str),
        )
        return

    if event.event_type == "PAYMENT_REFUND_NEEDED":
        logger.warning(
            "Payment refund required event_id=%s order_id=%s",
            event.id,
            event.order_id,
            extra={"event_id": event.id, "order_id": str(event.order_id)},
        )
        return

    logger.warning(
        "Unknown outbox event type event_id=%s event_type=%s order_id=%s",
        event.id,
        event.event_type,
        event.order_id,
        extra={
            "event_id": event.id,
            "event_type": event.event_type,
            "order_id": str(event.order_id),
        },
    )


async def publish_outbox_batch(
    session: AsyncSession,
    redis: Redis,
    *,
    limit: int = BATCH_SIZE,
) -> int:
    """Publish one claimed batch and acknowledge it in the same database transaction.

    The row locks remain held until the transaction commits. A Redis failure raises,
    rolling back the transaction and leaving every selected row unpublished.
    """

    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    async with transaction:
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(
                    OutboxEvent.published_at.is_(None),
                    OutboxEvent.available_at <= func.now(),
                )
                .order_by(OutboxEvent.id)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        ).all()

        for event in events:
            await _publish_event(redis, event)
            event.published_at = datetime.now(UTC)

    return len(events)


async def _wait_or_stop(stop_event: asyncio.Event | None, delay: float) -> None:
    """Sleep for a polling interval, waking promptly during shutdown."""

    if stop_event is None:
        await asyncio.sleep(delay)
        return

    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay)
    except TimeoutError:
        pass


async def run_outbox_worker(
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    redis: Redis | None = None,
    stop_event: asyncio.Event | None = None,
    sleep: Callable[[float], Awaitable[None]] | None = None,
) -> None:
    """Poll and publish outbox rows until a stop event is signaled."""

    resolved_factory = session_factory or database.session_factory
    resolved_redis = redis or await initialize_redis()
    wait = sleep or (lambda delay: _wait_or_stop(stop_event, delay))

    while stop_event is None or not stop_event.is_set():
        try:
            async with resolved_factory() as session:
                published = await publish_outbox_batch(session, resolved_redis)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Outbox publication failed; retrying after backoff")
            await wait(FAILURE_BACKOFF_SECONDS)
            continue
        if published < BATCH_SIZE:
            await wait(POLL_INTERVAL_SECONDS)


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    """Stop the worker cleanly when the container sends SIGTERM or SIGINT."""

    loop = asyncio.get_running_loop()
    for received_signal in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(received_signal, stop_event.set)
        except (NotImplementedError, RuntimeError):
            signal.signal(received_signal, lambda _signum, _frame: stop_event.set())


async def _run() -> None:
    """Initialize resources, run the worker, and close them on shutdown."""

    stop_event = asyncio.Event()
    _install_signal_handlers(stop_event)
    try:
        await run_outbox_worker(stop_event=stop_event)
    finally:
        await database.dispose()
        await close_redis()


def main() -> None:
    """Run the outbox worker as a container process."""

    configure_logging()
    asyncio.run(_run())


if __name__ == "__main__":
    main()
