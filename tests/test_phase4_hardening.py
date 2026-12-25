"""Regression tests for the Phase 4 review findings."""

from __future__ import annotations

import asyncio

import pytest
from app.core.config import get_settings
from app.workers.dispatch_worker import (
    DISPATCH_GROUP,
    DISPATCH_STREAM,
    ensure_consumer_group,
    run_dispatch_worker,
)
from redis.asyncio import Redis


@pytest.mark.asyncio
async def test_group_reads_events_published_before_it_existed(redis_client: Redis) -> None:
    await redis_client.delete(DISPATCH_STREAM)
    await redis_client.xadd(DISPATCH_STREAM, {"order_id": "early"})

    await ensure_consumer_group(redis_client)

    response = await redis_client.xreadgroup(
        DISPATCH_GROUP, "test", {DISPATCH_STREAM: ">"}, count=10
    )
    assert response and response[0][1][0][1] == {"order_id": "early"}
    await redis_client.delete(DISPATCH_STREAM)


@pytest.mark.asyncio
async def test_worker_recreates_a_lost_group(redis_client: Redis) -> None:
    stop = asyncio.Event()

    async def no_wait(_: float) -> None:
        await asyncio.sleep(0.05)

    worker = asyncio.create_task(
        run_dispatch_worker(
            redis=redis_client, settings=get_settings(), stop_event=stop, sleep=no_wait
        )
    )
    await asyncio.sleep(0.5)
    await redis_client.delete(DISPATCH_STREAM)
    await asyncio.sleep(3)
    exists = await redis_client.exists(DISPATCH_STREAM)
    stop.set()
    await asyncio.wait_for(worker, timeout=10)

    assert exists and await redis_client.xinfo_groups(DISPATCH_STREAM)
    await redis_client.delete(DISPATCH_STREAM)
