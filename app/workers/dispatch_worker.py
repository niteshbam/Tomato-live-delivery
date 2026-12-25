"""Redis consumer-group worker for dispatching ready orders to riders."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID, uuid4

from redis.asyncio import Redis
from redis.exceptions import ResponseError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database import database
from app.infrastructure.redis import close_redis, initialize_redis
from app.models.order import Order
from app.models.user import Restaurant
from app.services.dispatch_service import create_offer
from app.services.location_service import find_nearby_riders

logger = logging.getLogger(__name__)

DISPATCH_STREAM = "dispatch:events"
DISPATCH_GROUP = "dispatchers"
DISPATCH_DLQ = "dispatch:dlq"
STREAM_BATCH_SIZE = 50
STREAM_BLOCK_MS = 2_000
STREAM_MAXLEN = 100_000
CLAIM_IDLE_MS = 30_000
MAX_DELIVERIES = 5
FAILURE_BACKOFF_SECONDS = 1.0

StreamMessage = tuple[str, dict[str, str]]


def _consumer_name() -> str:
    """Build a consumer name unique to this worker process."""

    return f"{socket.gethostname()}-{os.getpid()}-{uuid4().hex}"


async def ensure_consumer_group(redis: Redis) -> None:
    """Create the dispatch consumer group and stream if they do not exist."""

    try:
        await redis.xgroup_create(
            DISPATCH_STREAM,
            DISPATCH_GROUP,
            id="0",
            mkstream=True,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _normalize_messages(raw_messages: Any) -> list[StreamMessage]:
    """Normalize redis-py stream responses to string message fields."""

    return [
        (
            str(message_id),
            {str(key): str(value) for key, value in fields.items()},
        )
        for message_id, fields in raw_messages
    ]


async def _read_new_messages(redis: Redis, consumer_name: str) -> list[StreamMessage]:
    """Read new messages while staying below the Redis socket timeout."""

    response = await redis.xreadgroup(
        DISPATCH_GROUP,
        consumer_name,
        {DISPATCH_STREAM: ">"},
        count=STREAM_BATCH_SIZE,
        block=STREAM_BLOCK_MS,
    )
    if not response:
        return []
    return [message for _, messages in response for message in _normalize_messages(messages)]


async def _claim_idle_messages(
    redis: Redis,
    consumer_name: str,
    start_id: str,
) -> tuple[str, list[StreamMessage]]:
    """Claim abandoned messages and return Redis's next scan cursor."""

    response = await redis.xautoclaim(
        DISPATCH_STREAM,
        DISPATCH_GROUP,
        consumer_name,
        min_idle_time=CLAIM_IDLE_MS,
        start_id=start_id,
        count=STREAM_BATCH_SIZE,
    )
    next_id, raw_messages = response[0], response[1]
    return str(next_id), _normalize_messages(raw_messages)


async def _delivery_count(redis: Redis, message_id: str) -> int:
    """Read the server-maintained delivery count for a pending message."""

    pending = await redis.xpending_range(
        DISPATCH_STREAM,
        DISPATCH_GROUP,
        message_id,
        message_id,
        1,
    )
    if not pending:
        return 1
    return int(pending[0].get("times_delivered", 1))


async def _move_to_dead_letter(
    redis: Redis,
    message_id: str,
    fields: dict[str, str],
    delivery_count: int,
) -> None:
    """Copy a repeatedly failing event to the DLQ before acknowledging it."""

    dead_letter_fields = {
        **fields,
        "source_message_id": message_id,
        "delivery_count": str(delivery_count),
    }
    await redis.xadd(
        DISPATCH_DLQ,
        dead_letter_fields,
        maxlen=STREAM_MAXLEN,
        approximate=True,
    )
    await redis.xack(DISPATCH_STREAM, DISPATCH_GROUP, message_id)
    logger.error(
        "Dispatch event moved to dead letter queue event_id=%s message_id=%s delivery_count=%s",
        fields.get("event_id"),
        message_id,
        delivery_count,
    )


async def process_dispatch_event(
    redis: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    order_id: UUID,
    settings: Settings,
) -> None:
    """Find fresh candidates and let dispatch_service apply PostgreSQL rules."""

    async with session_factory() as session:
        coordinates = await session.execute(
            select(Restaurant.lat, Restaurant.lng)
            .join(Order, Order.restaurant_id == Restaurant.id)
            .where(Order.id == order_id)
        )
        restaurant = coordinates.one_or_none()

    if restaurant is None:
        logger.info("Dispatch order no longer exists order_id=%s", order_id)
        return

    candidates = await find_nearby_riders(
        redis,
        restaurant.lat,
        restaurant.lng,
        limit=200,
        stale_after_seconds=settings.rider_stale_after_seconds,
    )
    async with session_factory() as session:
        await create_offer(session, order_id, candidates, settings)


async def process_stream_message(
    redis: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    message_id: str,
    fields: dict[str, str],
    settings: Settings,
    *,
    delivery_count: int = 1,
) -> None:
    """Process one event, dead-lettering it after the fifth delivery."""

    if delivery_count >= MAX_DELIVERIES:
        await _move_to_dead_letter(redis, message_id, fields, delivery_count)
        return

    order_id = UUID(fields["order_id"])
    await process_dispatch_event(redis, session_factory, order_id, settings)
    await redis.xack(DISPATCH_STREAM, DISPATCH_GROUP, message_id)


async def _wait_or_stop(stop_event: asyncio.Event | None, delay: float) -> None:
    """Wait for a backoff interval or wake promptly during shutdown."""

    if stop_event is None:
        await asyncio.sleep(delay)
        return

    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay)
    except TimeoutError:
        pass


async def run_dispatch_worker(
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    redis: Redis | None = None,
    settings: Settings | None = None,
    stop_event: asyncio.Event | None = None,
    consumer_name: str | None = None,
    sleep: Callable[[float], Awaitable[None]] | None = None,
) -> None:
    """Consume dispatch events until the worker receives a stop signal."""

    resolved_factory = session_factory or database.session_factory
    resolved_redis = redis or await initialize_redis()
    resolved_settings = settings or get_settings()
    resolved_consumer_name = consumer_name or _consumer_name()
    wait = sleep or (lambda delay: _wait_or_stop(stop_event, delay))

    group_ready = False
    claim_cursor = "0-0"

    while stop_event is None or not stop_event.is_set():
        try:
            if not group_ready:
                await ensure_consumer_group(resolved_redis)
                group_ready = True
                claim_cursor = "0-0"

            claim_cursor, reclaimed = await _claim_idle_messages(
                resolved_redis,
                resolved_consumer_name,
                claim_cursor,
            )
            for message_id, fields in reclaimed:
                delivery_count = await _delivery_count(resolved_redis, message_id)
                try:
                    await process_stream_message(
                        resolved_redis,
                        resolved_factory,
                        message_id,
                        fields,
                        resolved_settings,
                        delivery_count=delivery_count,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception(
                        "Dispatch event failed event_id=%s order_id=%s message_id=%s",
                        fields.get("event_id"),
                        fields.get("order_id"),
                        message_id,
                    )

            new_messages = await _read_new_messages(resolved_redis, resolved_consumer_name)
            for message_id, fields in new_messages:
                try:
                    await process_stream_message(
                        resolved_redis,
                        resolved_factory,
                        message_id,
                        fields,
                        resolved_settings,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception(
                        "Dispatch event failed event_id=%s order_id=%s message_id=%s",
                        fields.get("event_id"),
                        fields.get("order_id"),
                        message_id,
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            group_ready = False
            logger.exception("Dispatch worker loop failed; retrying after backoff")
            await wait(FAILURE_BACKOFF_SECONDS)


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
        await run_dispatch_worker(stop_event=stop_event)
    finally:
        await database.dispose()
        await close_redis()


def main() -> None:
    """Run the dispatch worker as a container process."""

    configure_logging()
    asyncio.run(_run())


if __name__ == "__main__":
    main()
