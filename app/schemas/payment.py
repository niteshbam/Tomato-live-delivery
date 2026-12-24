"""Payment webhook schemas."""

from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field


class PaymentWebhookPayload(BaseModel):
    """Provider event body defined by the Phase 2 API contract."""

    provider_event_id: str = Field(..., min_length=1, max_length=255)
    order_id: UUID
    status: Literal["SUCCEEDED", "FAILED", "REFUNDED"]


class PaymentWebhookResponse(BaseModel):
    """Acknowledgement returned after a valid webhook is processed."""

    received: bool = True
