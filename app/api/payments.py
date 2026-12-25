"""Payment provider webhook endpoint."""

from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.infrastructure.database import get_db_session
from app.schemas.payment import PaymentWebhookResponse
from app.services.payment_service import handle_payment_webhook, read_and_verify_webhook

router = APIRouter(prefix="/api/payments", tags=["payments"])


@router.post("/webhook", response_model=PaymentWebhookResponse)
async def payment_webhook(
    request: Request,
    settings: Settings = Depends(get_settings),
    session: AsyncSession = Depends(get_db_session),
) -> PaymentWebhookResponse:
    """Verify and process a provider webhook without requiring a JWT."""

    payload = await read_and_verify_webhook(
        await request.body(), request.headers.get("X-Signature"), settings
    )
    await handle_payment_webhook(session, payload)
    return PaymentWebhookResponse()
