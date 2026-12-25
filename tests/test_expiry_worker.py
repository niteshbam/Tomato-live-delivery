"""Integration tests for offer expiry and dispatch reconciliation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from app.models.dispatch import RiderOffer
from app.models.events import OutboxEvent
from app.services.dispatch_service import expire_pending_offers, reconcile_stuck_orders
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


@pytest.mark.asyncio
async def test_expiry_releases_capacity_and_requeues_order(
    db_session: AsyncSession,
) -> None:
    """An expired offer releases one reservation and schedules the next dispatch."""

    *_, rider, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="OFFERED",
    )
    rider.active_reservations = 1
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=rider.id,
        status="PENDING",
        expires_at=datetime.now(UTC) - timedelta(seconds=1),
    )
    db_session.add(offer)
    await db_session.flush()

    expired = await expire_pending_offers(BoundSessionFactory(db_session))

    assert expired == 1
    assert offer.status == "EXPIRED"
    assert rider.active_reservations == 0
    assert order.dispatch_status == "SEARCHING"
    assert (
        await db_session.scalar(
            select(OutboxEvent.event_type).where(
                OutboxEvent.order_id == order.id,
                OutboxEvent.event_type == "OrderDispatchRetry",
            )
        )
        == "OrderDispatchRetry"
    )


@pytest.mark.asyncio
async def test_reconciler_ignores_unpublished_tracking_event(
    db_session: AsyncSession,
) -> None:
    """An unpublished status event does not suppress a missing dispatch retry."""

    *_, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )
    order.updated_at = datetime.now(UTC) - timedelta(seconds=61)
    db_session.add(
        OutboxEvent(
            event_type="OrderStatusChanged",
            order_id=order.id,
            payload={"event_type": "ORDER_STATUS_CHANGED"},
        )
    )
    await db_session.flush()

    reconciled = await reconcile_stuck_orders(BoundSessionFactory(db_session))

    assert reconciled == 1
    assert (
        await db_session.scalar(
            select(OutboxEvent.event_type).where(
                OutboxEvent.order_id == order.id,
                OutboxEvent.event_type == "OrderDispatchRetry",
            )
        )
        == "OrderDispatchRetry"
    )


@pytest.mark.asyncio
async def test_reconciler_does_not_duplicate_unpublished_dispatch_retry(
    db_session: AsyncSession,
) -> None:
    """An existing unpublished dispatch row prevents a duplicate retry."""

    *_, order, _ = await _seed_order(
        db_session,
        status="READY",
        payment_status="SUCCEEDED",
        dispatch_status="SEARCHING",
    )
    order.updated_at = datetime.now(UTC) - timedelta(seconds=61)
    db_session.add(
        OutboxEvent(
            event_type="OrderDispatchRetry",
            order_id=order.id,
            payload={"order_id": str(order.id)},
        )
    )
    await db_session.flush()

    reconciled = await reconcile_stuck_orders(BoundSessionFactory(db_session))

    assert reconciled == 0
    retries = (
        await db_session.scalars(
            select(OutboxEvent).where(
                OutboxEvent.order_id == order.id,
                OutboxEvent.event_type == "OrderDispatchRetry",
            )
        )
    ).all()
    assert len(retries) == 1
