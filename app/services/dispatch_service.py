"""Dispatch-side reservation and assignment mutations."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.exceptions import (
    ConflictError,
    OfferExpiredError,
    OfferNotFoundError,
    OfferNotPendingError,
)
from app.models.dispatch import Assignment, RiderOffer
from app.models.events import OrderEvent, OutboxEvent
from app.models.order import Order
from app.models.user import Rider


class RiderCandidate(Protocol):
    """Candidate shape accepted from Redis nearby search."""

    rider_id: UUID


async def list_pending_offers(
    session: AsyncSession,
    rider_id: UUID,
) -> list[RiderOffer]:
    """Return only unexpired pending offers for one rider."""

    return list(
        (
            await session.scalars(
                select(RiderOffer)
                .where(
                    RiderOffer.rider_id == rider_id,
                    RiderOffer.status == "PENDING",
                    RiderOffer.expires_at > func.clock_timestamp(),
                )
                .order_by(RiderOffer.created_at, RiderOffer.id)
            )
        ).all()
    )


async def accept_offer(
    session: AsyncSession,
    rider_id: UUID,
    offer_id: UUID,
) -> Assignment:
    """Accept one offer while locking the order before the offer."""

    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    async with transaction:
        order_id = await session.scalar(
            select(RiderOffer.order_id).where(
                RiderOffer.id == offer_id,
                RiderOffer.rider_id == rider_id,
            )
        )
        if order_id is None:
            raise OfferNotFoundError("Offer not found")

        order = await session.scalar(
            select(Order).where(Order.id == order_id).with_for_update()
        )
        if order is None:
            raise OfferNotFoundError("Offer not found")

        offer = await session.scalar(
            select(RiderOffer)
            .where(RiderOffer.id == offer_id, RiderOffer.rider_id == rider_id)
            .with_for_update()
        )
        if offer is None:
            raise OfferNotFoundError("Offer not found")

        database_now = await session.scalar(select(func.clock_timestamp()))
        assert database_now is not None
        if offer.status == "PENDING" and offer.expires_at <= database_now:
            raise OfferExpiredError("Offer has expired")
        if offer.status != "PENDING":
            raise OfferNotPendingError("Offer is not pending")
        if order.status != "READY" or order.dispatch_status != "OFFERED":
            raise ConflictError("Order is not available for offer acceptance")

        offer.status = "ACCEPTED"
        offer.responded_at = database_now
        assignment = Assignment(
            order_id=order.id,
            rider_id=rider_id,
            offer_id=offer.id,
            status="ACTIVE",
        )
        session.add(assignment)
        await session.flush()

        previous_dispatch_status = order.dispatch_status
        order.dispatch_status = "ASSIGNED"
        order.updated_at = datetime.now(UTC)
        event_payload = {
            "from_dispatch_status": previous_dispatch_status,
            "to_dispatch_status": order.dispatch_status,
            "rider_id": str(rider_id),
            "offer_id": str(offer.id),
            "assignment_id": str(assignment.id),
        }
        session.add(
            OrderEvent(
                order_id=order.id,
                event_type="ORDER_STATUS_CHANGED",
                actor_id=None,
                payload=event_payload,
            )
        )
        session.add(
            OutboxEvent(
                event_type="OrderStatusChanged",
                order_id=order.id,
                payload={"event_type": "ORDER_STATUS_CHANGED", **event_payload},
            )
        )

    return assignment


def _unique_rider_ids(candidates: Iterable[UUID | RiderCandidate]) -> list[UUID]:
    """Preserve candidate order while removing duplicate rider ids."""

    rider_ids = [
        candidate if isinstance(candidate, UUID) else candidate.rider_id
        for candidate in candidates
    ]
    return list(dict.fromkeys(rider_ids))


async def create_offer(
    session: AsyncSession,
    order_id: UUID,
    candidates: Iterable[UUID | RiderCandidate],
    settings: Settings | None = None,
) -> RiderOffer | None:
    """Reserve capacity and create one pending rider offer atomically."""

    transaction = session.begin_nested() if session.in_transaction() else session.begin()
    async with transaction:
        order = await session.scalar(
            select(Order).where(Order.id == order_id).with_for_update()
        )
        if (
            order is None
            or order.status != "READY"
            or order.payment_status != "SUCCEEDED"
            or order.dispatch_status != "SEARCHING"
        ):
            return None

        candidate_ids = _unique_rider_ids(candidates)
        if candidate_ids:
            existing_ids = set(
                (
                    await session.scalars(
                        select(RiderOffer.rider_id).where(
                            RiderOffer.order_id == order_id,
                            RiderOffer.rider_id.in_(candidate_ids),
                        )
                    )
                ).all()
            )
        else:
            existing_ids = set()

        for rider_id in candidate_ids:
            if rider_id in existing_ids:
                continue

            reserved_rider_id = await session.scalar(
                update(Rider)
                .where(
                    Rider.id == rider_id,
                    Rider.is_online.is_(True),
                    Rider.active_reservations < Rider.capacity,
                )
                .values(active_reservations=Rider.active_reservations + 1)
                .returning(Rider.id)
            )
            if reserved_rider_id is None:
                continue

            resolved_settings = settings or get_settings()
            database_now = await session.scalar(select(func.clock_timestamp()))
            assert database_now is not None
            offer = RiderOffer(
                order_id=order_id,
                rider_id=reserved_rider_id,
                status="PENDING",
                expires_at=database_now
                + timedelta(seconds=resolved_settings.offer_expiry_seconds),
            )
            session.add(offer)
            await session.flush()

            previous_dispatch_status = order.dispatch_status
            order.dispatch_status = "OFFERED"
            order.updated_at = datetime.now(UTC)
            event_payload = {
                "from_dispatch_status": previous_dispatch_status,
                "to_dispatch_status": order.dispatch_status,
                "rider_id": str(reserved_rider_id),
                "offer_id": str(offer.id),
            }
            session.add(
                OrderEvent(
                    order_id=order_id,
                    event_type="ORDER_STATUS_CHANGED",
                    actor_id=None,
                    payload=event_payload,
                )
            )
            session.add(
                OutboxEvent(
                    event_type="OrderStatusChanged",
                    order_id=order_id,
                    payload={"event_type": "ORDER_STATUS_CHANGED", **event_payload},
                )
            )
            return offer

        # A duplicate delivery must not use up another attempt while a retry waits.
        scheduled_retry = await session.scalar(
            select(OutboxEvent.id)
            .where(
                OutboxEvent.order_id == order_id,
                OutboxEvent.event_type == "OrderDispatchRetry",
                OutboxEvent.published_at.is_(None),
                OutboxEvent.available_at > func.clock_timestamp(),
            )
            .limit(1)
        )
        if scheduled_retry is not None:
            return None

        order.dispatch_attempts += 1
        order.updated_at = datetime.now(UTC)
        if order.dispatch_attempts < 10:
            database_now = await session.scalar(select(func.clock_timestamp()))
            assert database_now is not None
            session.add(
                OutboxEvent(
                    event_type="OrderDispatchRetry",
                    order_id=order_id,
                    payload={
                        "order_id": str(order_id),
                        "dispatch_attempts": order.dispatch_attempts,
                    },
                    available_at=database_now + timedelta(seconds=15),
                )
            )
        else:
            previous_dispatch_status = order.dispatch_status
            order.dispatch_status = "EXHAUSTED"
            event_payload = {
                "from_dispatch_status": previous_dispatch_status,
                "to_dispatch_status": order.dispatch_status,
                "dispatch_attempts": order.dispatch_attempts,
            }
            session.add(
                OrderEvent(
                    order_id=order_id,
                    event_type="ORDER_STATUS_CHANGED",
                    actor_id=None,
                    payload=event_payload,
                )
            )
            session.add(
                OutboxEvent(
                    event_type="OrderStatusChanged",
                    order_id=order_id,
                    payload={"event_type": "ORDER_STATUS_CHANGED", **event_payload},
                )
            )

    return None


async def release_order_reservations(session: AsyncSession, order_id: UUID) -> None:
    """Cancel pending offers and active assignments, releasing changed reservations once."""

    pending_offers = (
        await session.scalars(
            select(RiderOffer)
            .where(RiderOffer.order_id == order_id, RiderOffer.status == "PENDING")
            .with_for_update()
        )
    ).all()
    active_assignments = (
        await session.scalars(
            select(Assignment)
            .where(Assignment.order_id == order_id, Assignment.status == "ACTIVE")
            .with_for_update()
        )
    ).all()

    releases: Counter[UUID] = Counter()
    now = datetime.now(UTC)
    for offer in pending_offers:
        offer.status = "CANCELLED"
        offer.responded_at = now
        releases[offer.rider_id] += 1
    for assignment in active_assignments:
        assignment.status = "CANCELLED"
        releases[assignment.rider_id] += 1

    if not releases:
        return

    riders = (
        await session.scalars(
            select(Rider).where(Rider.id.in_(list(releases))).with_for_update()
        )
    ).all()
    riders_by_id = {rider.id: rider for rider in riders}
    for rider_id, count in releases.items():
        rider = riders_by_id.get(rider_id)
        if rider is None:
            continue
        rider.active_reservations -= count


async def complete_active_assignment(
    session: AsyncSession,
    assignment: Assignment,
) -> None:
    """Complete an active assignment and release its rider reservation exactly once."""

    if assignment.status != "ACTIVE":
        return

    assignment.status = "COMPLETED"
    assignment.completed_at = datetime.now(UTC)
    rider = await session.scalar(
        select(Rider).where(Rider.id == assignment.rider_id).with_for_update()
    )
    if rider is not None:
        rider.active_reservations -= 1
