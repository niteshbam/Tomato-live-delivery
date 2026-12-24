"""Resource-level ownership and assignment authorization."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ForbiddenError, OrderNotFoundError
from app.core.security import CurrentActor
from app.models.dispatch import Assignment
from app.models.order import Order


async def _get_order(session: AsyncSession, order_id: UUID) -> Order:
    """Load an order or raise the domain not-found error."""

    order = await session.get(Order, order_id)
    if order is None:
        raise OrderNotFoundError("Order not found")
    return order


def assert_rider_self(actor: CurrentActor, rider_id: UUID) -> None:
    """Require that the actor is the rider identified by the path resource."""

    if actor.role != "RIDER" or actor.profile_id != rider_id:
        raise ForbiddenError("Rider access is restricted to the rider's own resources")


def assert_restaurant_self(actor: CurrentActor, restaurant_id: UUID) -> None:
    """Require that the actor is the restaurant identified by the path resource."""

    if actor.role != "RESTAURANT" or actor.profile_id != restaurant_id:
        raise ForbiddenError(
            "Restaurant access is restricted to the restaurant's own resources"
        )


async def assert_customer_owns_order(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
) -> Order:
    """Require a customer actor to own the requested order."""

    order = await _get_order(session, order_id)
    if actor.role != "CUSTOMER" or order.customer_id != actor.profile_id:
        raise ForbiddenError("Customer does not own this order")
    return order


async def assert_restaurant_owns_order(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
) -> Order:
    """Require a restaurant actor to own the requested order."""

    order = await _get_order(session, order_id)
    if actor.role != "RESTAURANT" or order.restaurant_id != actor.profile_id:
        raise ForbiddenError("Restaurant does not own this order")
    return order


async def assert_rider_assigned_to_order(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
) -> Assignment:
    """Require a rider actor to have an active assignment for an order."""

    if actor.role != "RIDER":
        raise ForbiddenError("Only the assigned rider may access this order")

    assignment = await session.scalar(
        select(Assignment).where(
            Assignment.order_id == order_id,
            Assignment.rider_id == actor.profile_id,
            Assignment.status == "ACTIVE",
        )
    )
    if assignment is None:
        raise ForbiddenError("Rider has no active assignment for this order")
    return assignment


async def assert_order_read_access(
    session: AsyncSession,
    actor: CurrentActor,
    order_id: UUID,
) -> Order:
    """Authorize order reads for the owner, restaurant, active rider, or admin."""

    order = await _get_order(session, order_id)

    if actor.role == "ADMIN":
        return order
    if actor.role == "CUSTOMER":
        if order.customer_id != actor.profile_id:
            raise ForbiddenError("Customer does not own this order")
        return order
    if actor.role == "RESTAURANT":
        if order.restaurant_id != actor.profile_id:
            raise ForbiddenError("Restaurant does not own this order")
        return order
    if actor.role == "RIDER":
        await assert_rider_assigned_to_order(session, actor, order_id)
        return order

    raise ForbiddenError("Actor role cannot access orders")
