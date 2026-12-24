"""Order status transition schemas."""

from typing import Literal
from uuid import UUID

from pydantic import BaseModel

OrderStatus = Literal[
    "PENDING_PAYMENT",
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
]


class OrderStatusRequest(BaseModel):
    """Requested order status and optional cancellation reason."""

    status: OrderStatus
    cancel_reason: str | None = None


class OrderStatusResponse(BaseModel):
    """Result of a successful order status transition."""

    id: UUID
    status: OrderStatus
