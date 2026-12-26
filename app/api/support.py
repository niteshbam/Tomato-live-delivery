"""Customer support endpoint backed by deterministic order facts."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import require_roles
from app.core.config import Settings, get_settings
from app.core.exceptions import ServiceUnavailableError
from app.core.security import CurrentActor
from app.infrastructure.ai_provider import answer_question
from app.infrastructure.database import get_db_session
from app.infrastructure.redis import get_redis
from app.schemas.support import SupportAskRequest, SupportAskResponse
from app.services.support_service import (
    get_delay_information,
    get_order_eta,
    get_order_status,
    get_order_timeline,
    get_rider_location,
)

router = APIRouter(prefix="/api/support", tags=["support"])
customer_actor = require_roles("CUSTOMER")
_PRIVATE_FACT_KEYS = frozenset(
    {
        "order_id",
        "customer_id",
        "restaurant_id",
        "rider_id",
        "user_id",
        "offer_id",
        "assignment_id",
        "token",
        "email",
        "password",
    }
)


def _public_facts(value: Any) -> Any:
    """Remove identifiers and credentials before facts leave the application."""

    if isinstance(value, dict):
        return {
            key: _public_facts(item)
            for key, item in value.items()
            if key not in _PRIVATE_FACT_KEYS
        }
    if isinstance(value, list):
        return [_public_facts(item) for item in value]
    return value


@router.post("/ask", response_model=SupportAskResponse)
async def ask_support(
    payload: SupportAskRequest,
    actor: CurrentActor = Depends(customer_actor),
    settings: Settings = Depends(get_settings),
    redis: Redis = Depends(get_redis),
    session: AsyncSession = Depends(get_db_session),
) -> SupportAskResponse:
    """Answer an owned customer's order question from current application facts."""

    try:
        status = await get_order_status(session, actor, payload.order_id)
        rider_location = await get_rider_location(session, redis, actor, payload.order_id)
        eta = await get_order_eta(session, redis, actor, payload.order_id, settings=settings)
        timeline = await get_order_timeline(session, actor, payload.order_id)
        delay = await get_delay_information(
            session,
            redis,
            actor,
            payload.order_id,
            settings=settings,
        )
    except RedisError as exc:
        raise ServiceUnavailableError("Live order data is unavailable") from exc
    if not rider_location.get("available"):
        # An old position must not reach the model as if it were current.
        rider_location = {
            key: value
            for key, value in rider_location.items()
            if key not in {"lat", "lng"}
        }
    facts = _public_facts(
        {
            "status": status,
            "rider_location": rider_location,
            "eta": eta,
            "timeline": timeline,
            "delay_reason": delay["delay_reason"],
        }
    )
    await session.close()
    answer = await answer_question(payload.question, facts, settings)
    return SupportAskResponse(
        answer=answer,
        delay_reason=delay["delay_reason"],
        evidence=delay["evidence"],
    )
