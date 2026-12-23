"""Evaluation-only actor provisioning endpoint."""

from fastapi import APIRouter

from app.core.config import get_settings
from app.core.exceptions import NotFoundError
from app.infrastructure.database import database
from app.infrastructure.redis import initialize_redis
from app.schemas.evaluation import (
    EvaluationActor,
    EvaluationActorsRequest,
    EvaluationActorsResponse,
    EvaluationRider,
)
from app.services.evaluation_service import provision_evaluation_actors

router = APIRouter(prefix="/api/eval", tags=["evaluation"])


@router.post("/actors", response_model=EvaluationActorsResponse, status_code=201)
async def create_evaluation_actors(
    payload: EvaluationActorsRequest,
) -> EvaluationActorsResponse:
    """Create synthetic customers, restaurants and riders for evaluation runs."""

    settings = get_settings()
    if not settings.enable_eval_endpoints:
        raise NotFoundError("Evaluation endpoints are disabled")

    redis = await initialize_redis() if payload.riders else None
    async with database.session_factory() as session:
        riders, restaurants, customers = await provision_evaluation_actors(
            session,
            settings=settings,
            riders=payload.riders,
            restaurants=payload.restaurants,
            customers=payload.customers,
            near_lat=payload.near.lat,
            near_lng=payload.near.lng,
            rider_capacity=payload.rider_capacity,
            redis=redis,
        )

    return EvaluationActorsResponse(
        riders=[
            EvaluationRider(
                id=actor.profile_id,
                token=actor.token,
                capacity=actor.capacity or payload.rider_capacity,
            )
            for actor in riders
        ],
        restaurants=[
            EvaluationActor(id=actor.profile_id, token=actor.token)
            for actor in restaurants
        ],
        customers=[
            EvaluationActor(id=actor.profile_id, token=actor.token)
            for actor in customers
        ],
    )
