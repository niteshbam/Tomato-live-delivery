"""Rider location request and response schemas."""

from datetime import UTC, datetime, timedelta
from math import isfinite

from pydantic import BaseModel, Field, field_validator


class RiderLocationRequest(BaseModel):
    """A GPS ping received from an authenticated rider."""

    lat: float = Field(..., ge=-85.05112878, le=85.05112878)
    lng: float = Field(..., ge=-180, le=180)
    seq: int | None = Field(default=None, ge=0, le=2**53)
    recorded_at: datetime | None = None
    speed: float | None = Field(default=None, ge=0, allow_inf_nan=False)

    @field_validator("lat", "lng", "speed", mode="before")
    @classmethod
    def require_finite_number(cls, value: object) -> object:
        """Reject NaN and infinity before range validation runs."""

        if value is not None and isinstance(value, (int, float)) and not isfinite(value):
            raise ValueError("must be finite")
        return value

    @field_validator("recorded_at")
    @classmethod
    def require_recent_timezone(cls, value: datetime | None) -> datetime | None:
        """Require timezone-aware timestamps that are not from the future."""

        if value is None:
            return value
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("recorded_at must include a timezone")
        if value > datetime.now(UTC) + timedelta(seconds=30):
            raise ValueError("recorded_at cannot be more than 30 seconds ahead")
        try:
            return value.astimezone(UTC)
        except OverflowError as exc:
            raise ValueError("recorded_at is out of range") from exc


class RiderLocationResponse(BaseModel):
    """Acknowledgement for a rider location ping."""

    accepted: bool
