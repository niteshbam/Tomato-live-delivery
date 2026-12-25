"""Integration tests for PostgreSQL-backed offer creation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from app.core.config import Settings
from app.models.dispatch import RiderOffer
from app.models.events import OutboxEvent
from app.services.dispatch_service import create_offer
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_order_status import _seed_order


@pytest.mark.asyncio
async def test_create_offer_reserves_capacity_and_records_dispatch_event(
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """A usable candidate receives one pending offer and one reservation."""

    *_, rider, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )

    offer = await create_offer(db_session, order.id, [rider.id], settings)

    assert offer is not None
    assert offer.order_id == order.id
    assert offer.rider_id == rider.id
    assert offer.status == "PENDING"
    assert offer.expires_at > datetime.now(UTC) + timedelta(seconds=29)
    assert order.dispatch_status == "OFFERED"
    assert rider.active_reservations == 1
    assert (
        await db_session.scalar(
            select(OutboxEvent.event_type).where(
                OutboxEvent.order_id == order.id,
                OutboxEvent.event_type == "OrderStatusChanged",
            )
        )
        == "OrderStatusChanged"
    )


@pytest.mark.asyncio
async def test_duplicate_dispatch_does_not_create_a_second_offer(
    db_session: AsyncSession,
    settings: Settings,
) -> None:
    """A duplicate dispatch event is harmless after the order is offered."""

    *_, rider, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )

    first = await create_offer(db_session, order.id, [rider.id], settings)
    second = await create_offer(db_session, order.id, [rider.id], settings)

    assert first is not None
    assert second is None
    assert rider.active_reservations == 1
    assert (
        await db_session.scalar(
            select(RiderOffer.id).where(RiderOffer.order_id == order.id)
        )
        == first.id
    )


@pytest.mark.asyncio
async def test_no_capacity_schedules_retry_then_exhausts(
    db_session: AsyncSession,
) -> None:
    """Unavailable candidates schedule nine retries and exhaust on the tenth attempt."""

    *_, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )
    missing_rider = uuid4()

    await create_offer(db_session, order.id, [missing_rider])
    assert order.dispatch_attempts == 1
    retry = await db_session.scalar(
        select(OutboxEvent).where(
            OutboxEvent.order_id == order.id,
            OutboxEvent.event_type == "OrderDispatchRetry",
        )
    )
    assert retry is not None
    assert retry.available_at > datetime.now(UTC) + timedelta(seconds=14)

    async def deliver_retry() -> None:
        """Mark the waiting retry as published, as the outbox worker would."""

        await db_session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.order_id == order.id, OutboxEvent.published_at.is_(None))
            .values(published_at=func.now())
        )

    # A duplicate delivery while the retry waits does not use an attempt.
    await create_offer(db_session, order.id, [missing_rider])
    assert order.dispatch_attempts == 1

    for _ in range(8):
        await deliver_retry()
        await create_offer(db_session, order.id, [missing_rider])
    assert order.dispatch_attempts == 9
    assert order.dispatch_status == "SEARCHING"

    await deliver_retry()
    await create_offer(db_session, order.id, [missing_rider])
    assert order.dispatch_attempts == 10
    assert order.dispatch_status == "EXHAUSTED"


@pytest.mark.asyncio
async def test_full_rider_cannot_receive_reservation(
    db_session: AsyncSession,
) -> None:
    """The conditional reservation update respects rider capacity."""

    *_, rider, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )
    rider.active_reservations = rider.capacity
    await db_session.flush()

    offer = await create_offer(db_session, order.id, [rider.id])

    assert offer is None
    assert rider.active_reservations == rider.capacity
    assert order.dispatch_attempts == 1
