"""Order, line-item and idempotency ORM models."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.infrastructure.database import Base

if TYPE_CHECKING:
    from app.models.dispatch import Assignment, RiderOffer
    from app.models.events import OrderEvent, OutboxEvent
    from app.models.payment import Payment
    from app.models.user import Customer, Restaurant


class Order(Base):
    __tablename__ = "orders"
    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING_PAYMENT','PLACED','ACCEPTED','READY','PICKED_UP',"
            "'DELIVERED','CANCELLED')",
            name="ck_orders_status",
        ),
        CheckConstraint(
            "payment_status IN ('PENDING','SUCCEEDED','FAILED','REFUNDED')",
            name="ck_orders_payment_status",
        ),
        CheckConstraint(
            "dispatch_status IN ('NOT_STARTED','SEARCHING','OFFERED','ASSIGNED','EXHAUSTED')",
            name="ck_orders_dispatch_status",
        ),
        CheckConstraint("dispatch_attempts >= 0", name="ck_orders_dispatch_attempts"),
        CheckConstraint("total >= 0", name="ck_orders_total"),
        CheckConstraint("delivery_lat BETWEEN -90 AND 90", name="ck_orders_delivery_lat"),
        CheckConstraint("delivery_lng BETWEEN -180 AND 180", name="ck_orders_delivery_lng"),
        CheckConstraint(
            "status NOT IN ('ACCEPTED','READY','PICKED_UP') OR payment_status = 'SUCCEEDED' "
            "OR (status = 'PICKED_UP' AND payment_status = 'REFUNDED')",
            name="ck_orders_paid_lifecycle",
        ),
        Index("ix_orders_customer", "customer_id", text("created_at DESC")),
        Index("ix_orders_restaurant", "restaurant_id", "status"),
        Index(
            "ix_orders_searching",
            "updated_at",
            postgresql_where=text("dispatch_status = 'SEARCHING'"),
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    customer_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("customers.id"), nullable=False
    )
    restaurant_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("restaurants.id"), nullable=False
    )
    status: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("'PENDING_PAYMENT'")
    )
    payment_status: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("'PENDING'")
    )
    dispatch_status: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("'NOT_STARTED'")
    )
    dispatch_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0")
    )
    total: Mapped[Decimal] = mapped_column(Numeric(10, 2), nullable=False)
    delivery_lat: Mapped[float] = mapped_column(nullable=False)
    delivery_lng: Mapped[float] = mapped_column(nullable=False)
    delivery_address: Mapped[str | None] = mapped_column(Text)
    cancel_reason: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )

    customer: Mapped[Customer] = relationship(back_populates="orders")
    restaurant: Mapped[Restaurant] = relationship(back_populates="orders")
    items: Mapped[list[OrderItem]] = relationship(
        back_populates="order", cascade="all, delete-orphan"
    )
    payments: Mapped[list[Payment]] = relationship(back_populates="order")
    idempotency_keys: Mapped[list[IdempotencyKey]] = relationship(back_populates="order")
    rider_offers: Mapped[list[RiderOffer]] = relationship(back_populates="order")
    assignments: Mapped[list[Assignment]] = relationship(back_populates="order")
    outbox_events: Mapped[list[OutboxEvent]] = relationship(back_populates="order")
    order_events: Mapped[list[OrderEvent]] = relationship(back_populates="order")


class OrderItem(Base):
    __tablename__ = "order_items"
    __table_args__ = (
        CheckConstraint("quantity > 0", name="ck_order_items_quantity"),
        CheckConstraint("unit_price >= 0", name="ck_order_items_unit_price"),
        Index("ix_order_items_order", "order_id"),
    )

    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    order_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("orders.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(Text, nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_price: Mapped[Decimal] = mapped_column(Numeric(10, 2), nullable=False)

    order: Mapped[Order] = relationship(back_populates="items")


class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"

    customer_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("customers.id"), primary_key=True
    )
    key: Mapped[str] = mapped_column(String(255), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    order_id: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True), ForeignKey("orders.id"))
    response_status: Mapped[int | None] = mapped_column(Integer)
    response_body: Mapped[dict | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )

    customer: Mapped[Customer] = relationship(back_populates="idempotency_keys")
    order: Mapped[Order | None] = relationship(back_populates="idempotency_keys")
