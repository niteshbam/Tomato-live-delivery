"""Schemas for synthetic evaluation actor provisioning."""

from uuid import UUID

from pydantic import BaseModel, Field


class EvaluationCoordinates(BaseModel):
    """Latitude and longitude used as the evaluation seed location."""

    lat: float = Field(..., ge=-85.05112878, le=85.05112878)
    lng: float = Field(..., ge=-180, le=180)


class EvaluationActorsRequest(BaseModel):
    """Counts and location used to create synthetic actors."""

    riders: int = Field(default=0, ge=0)
    restaurants: int = Field(default=0, ge=0)
    customers: int = Field(default=0, ge=0)
    near: EvaluationCoordinates
    rider_capacity: int = Field(default=1, gt=0)


class EvaluationActor(BaseModel):
    """Common evaluation actor response fields."""

    id: UUID
    token: str


class EvaluationRider(EvaluationActor):
    """Evaluation rider response fields."""

    capacity: int


class EvaluationActorsResponse(BaseModel):
    """JWT-bearing synthetic actors grouped by role."""

    riders: list[EvaluationRider]
    restaurants: list[EvaluationActor]
    customers: list[EvaluationActor]
