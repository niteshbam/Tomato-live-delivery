"""Order request and response schemas."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, Field, field_serializer


class DeliveryLocation(BaseModel):
    """Latitude and longitude for an order delivery."""

    lat: float = Field(..., ge=-90, le=90)
    lng: float = Field(..., ge=-180, le=180)


class CreateOrderItem(BaseModel):
    """A customer-supplied order line item."""

    name: str = Field(..., min_length=1, max_length=200, pattern=r"^[^\x00]+$")
    quantity: int = Field(..., gt=0, le=1000)
    unit_price: Decimal = Field(..., ge=0, max_digits=10, decimal_places=2)


class CreateOrderRequest(BaseModel):
    """Validated input for creating an order."""

    restaurant_id: UUID
    items: list[CreateOrderItem] = Field(..., min_length=1, max_length=100)
    delivery_location: DeliveryLocation
    delivery_address: str | None = Field(None, max_length=500, pattern=r"^[^\x00]*$")


class OrderCreateResponse(BaseModel):
    """Response returned after creating or replaying an order."""

    id: UUID
    status: str
    total: Decimal

    @field_serializer("total")
    def serialize_total(self, value: Decimal) -> float:
        """Emit monetary totals as JSON numbers rather than strings."""

        return float(value)


class OrderItemResponse(BaseModel):
    """An order item returned by the read endpoint."""

    name: str
    quantity: int
    unit_price: Decimal

    @field_serializer("unit_price")
    def serialize_unit_price(self, value: Decimal) -> float:
        """Emit item prices as JSON numbers."""

        return float(value)


class ActiveAssignmentResponse(BaseModel):
    """The active rider assignment, when one exists."""

    rider_id: UUID
    status: str


class RiderOfferResponse(BaseModel):
    """A pending rider offer summary."""

    offer_id: UUID
    order_id: UUID


class RiderOffersResponse(BaseModel):
    """Pending offers visible to one rider."""

    offers: list[RiderOfferResponse]


class AcceptOfferResponse(BaseModel):
    """Assignment returned after a rider accepts an offer."""

    assignment_id: UUID
    order_id: UUID
    status: str


class OrderReadResponse(BaseModel):
    """Complete order view available to authorized actors."""

    id: UUID
    status: str
    payment_status: str
    dispatch_status: str
    total: Decimal
    restaurant_id: UUID
    items: list[OrderItemResponse]
    delivery_location: DeliveryLocation
    assignment: ActiveAssignmentResponse | None
    created_at: datetime
    updated_at: datetime

    @field_serializer("total")
    def serialize_total(self, value: Decimal) -> float:
        """Emit the order total as a JSON number."""

        return float(value)
