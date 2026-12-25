"""Order creation and read endpoints."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_current_actor, require_roles
from app.core.config import Settings, get_settings
from app.core.security import CurrentActor
from app.infrastructure.database import get_db_session
from app.schemas.order_status import OrderStatusRequest, OrderStatusResponse
from app.schemas.orders import CreateOrderRequest, OrderCreateResponse, OrderReadResponse
from app.services.order_service import create_order, get_order, transition_order

router = APIRouter(prefix="/api/orders", tags=["orders"])


@router.post("", response_model=OrderCreateResponse, status_code=201)
async def create_order_endpoint(
    payload: CreateOrderRequest,
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", max_length=255)
    ] = None,
    actor: CurrentActor = Depends(require_roles("CUSTOMER")),
    settings: Settings = Depends(get_settings),
    session: AsyncSession = Depends(get_db_session),
) -> OrderCreateResponse:
    """Create an order for the authenticated customer."""

    return await create_order(session, actor, payload, idempotency_key, settings)


@router.get("/{order_id}", response_model=OrderReadResponse)
async def read_order_endpoint(
    order_id: UUID,
    actor: CurrentActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db_session),
) -> OrderReadResponse:
    """Read an order for its customer, restaurant, rider or an administrator."""

    return await get_order(session, actor, order_id)


@router.post("/{order_id}/status", response_model=OrderStatusResponse)
async def transition_order_endpoint(
    order_id: UUID,
    payload: OrderStatusRequest,
    actor: CurrentActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db_session),
) -> OrderStatusResponse:
    """Apply an authorized order status transition."""

    return await transition_order(
        session,
        order_id,
        payload.status,
        actor=actor,
        cancel_reason=payload.cancel_reason,
    )
