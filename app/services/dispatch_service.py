"""Dispatch-side reservation and assignment mutations."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.dispatch import Assignment, RiderOffer
from app.models.user import Rider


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
