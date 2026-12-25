"""Customer support request and response contracts."""

from uuid import UUID

from pydantic import BaseModel, Field


class SupportAskRequest(BaseModel):
    """A customer's question about one owned order."""

    order_id: UUID
    question: str = Field(..., min_length=1, max_length=500)


class SupportAskResponse(BaseModel):
    """The deterministic support classification and generated wording."""

    answer: str
    delay_reason: str
    evidence: dict
