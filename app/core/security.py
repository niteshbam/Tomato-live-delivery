"""Password hashing and JWT access-token utilities."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

import jwt
from jwt import ExpiredSignatureError
from pwdlib import PasswordHash

from app.core.config import Settings, get_settings


class SecurityError(Exception):
    """Base exception for security utility failures."""


class InvalidCredentialsError(SecurityError):
    """Raised when a supplied password does not match its hash."""


class InvalidAccessTokenError(SecurityError):
    """Raised when an access token is malformed or fails validation."""


class ExpiredAccessTokenError(InvalidAccessTokenError):
    """Raised when an access token is past its expiration time."""


@dataclass(frozen=True, slots=True)
class CurrentActor:
    """Identity and role information extracted from a validated JWT."""

    user_id: UUID
    role: str
    profile_id: UUID


@dataclass(frozen=True, slots=True)
class AccessTokenClaims:
    """Validated claims carried by a Tomato Live access token."""

    user_id: UUID
    role: str
    profile_id: UUID
    issued_at: datetime
    expires_at: datetime


_password_hasher = PasswordHash.recommended()


def hash_password(password: str) -> str:
    """Hash a plaintext password with the recommended Argon2 configuration."""

    if not password:
        raise InvalidCredentialsError("Password cannot be empty")
    return _password_hasher.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    """Return whether a plaintext password matches a stored hash."""

    if not password or not password_hash:
        return False
    try:
        return _password_hasher.verify(password, password_hash)
    except Exception:
        return False


def create_access_token(
    *,
    user_id: UUID | str,
    role: str,
    profile_id: UUID | str,
    expires_delta: timedelta | None = None,
    settings: Settings | None = None,
) -> str:
    """Create an HS256 JWT containing the required actor claims."""

    resolved_settings = settings or get_settings()
    issued_at = datetime.now(UTC)
    expires_at = issued_at + (
        expires_delta or timedelta(minutes=resolved_settings.jwt_expiration_minutes)
    )
    payload = {
        "sub": str(user_id),
        "role": role,
        "profile_id": str(profile_id),
        "iat": issued_at,
        "exp": expires_at,
    }
    return jwt.encode(
        payload,
        resolved_settings.jwt_secret.get_secret_value(),
        algorithm=resolved_settings.jwt_algorithm,
    )


def decode_access_token(
    token: str,
    *,
    settings: Settings | None = None,
) -> AccessTokenClaims:
    """Decode and validate a JWT using the configured secret and algorithm."""

    if not token:
        raise InvalidAccessTokenError("Access token is required")

    resolved_settings = settings or get_settings()
    try:
        payload = jwt.decode(
            token,
            resolved_settings.jwt_secret.get_secret_value(),
            algorithms=[resolved_settings.jwt_algorithm],
            options={"require": ["sub", "role", "profile_id", "iat", "exp"]},
        )
    except ExpiredSignatureError as exc:
        raise ExpiredAccessTokenError("Access token has expired") from exc
    except jwt.InvalidTokenError as exc:
        raise InvalidAccessTokenError("Access token is invalid") from exc

    try:
        user_id = UUID(str(payload["sub"]))
        profile_id = UUID(str(payload["profile_id"]))
        role = str(payload["role"])
        issued_at = datetime.fromtimestamp(float(payload["iat"]), tz=UTC)
        expires_at = datetime.fromtimestamp(float(payload["exp"]), tz=UTC)
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise InvalidAccessTokenError("Access token claims are invalid") from exc

    if not role:
        raise InvalidAccessTokenError("Access token role is invalid")

    return AccessTokenClaims(
        user_id=user_id,
        role=role,
        profile_id=profile_id,
        issued_at=issued_at,
        expires_at=expires_at,
    )
