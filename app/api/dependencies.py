"""Reusable FastAPI authentication and role-based dependencies."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.core.security import InvalidAccessTokenError, decode_access_token

ActorRole = Literal["CUSTOMER", "RESTAURANT", "RIDER", "ADMIN"]


@dataclass(frozen=True, slots=True)
class CurrentActor:
    """Identity and role information extracted from a validated JWT."""

    user_id: UUID
    role: str
    profile_id: UUID


bearer_scheme = HTTPBearer(
    auto_error=False,
    scheme_name="BearerAuth",
    description="JWT bearer access token",
)


async def get_current_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> CurrentActor:
    """Authenticate a bearer token and return the current actor."""

    if credentials is None or credentials.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required",
            headers={"WWW-Authenticate": "Bearer"},
        )

    try:
        claims = decode_access_token(credentials.credentials)
    except InvalidAccessTokenError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    return CurrentActor(
        user_id=claims.user_id,
        role=claims.role,
        profile_id=claims.profile_id,
    )


def require_roles(*allowed_roles: ActorRole | str) -> Callable:
    """Build a dependency that permits only the supplied actor roles."""

    allowed = frozenset(allowed_roles)
    if not allowed:
        raise ValueError("At least one allowed role is required")

    async def role_guard(actor: CurrentActor = Depends(get_current_actor)) -> CurrentActor:
        if actor.role not in allowed:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Insufficient permissions",
            )
        return actor

    return role_guard
