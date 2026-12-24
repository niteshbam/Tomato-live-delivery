"""Transactional provisioning of synthetic evaluation actors."""

from __future__ import annotations

import asyncio
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime
from random import uniform
from uuid import UUID, uuid4

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.security import create_access_token, hash_password
from app.models.user import Customer, Restaurant, Rider, User

EVALUATION_EMAIL_DOMAIN = "evaluation.tomato.live"
RESTAURANT_JITTER_DEGREES = 0.001


@dataclass(frozen=True, slots=True)
class ProvisionedActor:
    """Identity returned by the provisioning service."""

    profile_id: UUID
    token: str
    capacity: int | None = None


def _new_user(role: str, password_hash: str) -> User:
    """Create a user with a unique synthetic identity and random password."""

    normalized_role = role.upper()
    return User(
        id=uuid4(),
        email=f"{normalized_role.lower()}-{uuid4().hex}@{EVALUATION_EMAIL_DOMAIN}",
        password_hash=password_hash,
        role=normalized_role,
    )


def _jitter_coordinate(value: float, minimum: float, maximum: float) -> float:
    """Apply a small bounded coordinate jitter to synthetic restaurants."""

    jittered = value + uniform(
        -RESTAURANT_JITTER_DEGREES,
        RESTAURANT_JITTER_DEGREES,
    )
    return min(maximum, max(minimum, jittered))


def _token_for(user: User, profile_id: UUID, settings: Settings) -> str:
    """Mint a token whose profile claim points to the created role profile."""

    return create_access_token(
        user_id=user.id,
        role=user.role,
        profile_id=profile_id,
        settings=settings,
    )


async def _seed_rider_locations(
    redis: Redis,
    rider_ids: list[UUID],
    *,
    lat: float,
    lng: float,
    recorded_at: datetime,
    ttl_seconds: int,
) -> None:
    """Seed rider GEO and metadata records at the requested evaluation location."""

    if not rider_ids:
        return

    timestamp = recorded_at.isoformat()
    geo_values: list[str | float] = []
    pipeline = redis.pipeline(transaction=True)
    for rider_id in rider_ids:
        member = str(rider_id)
        geo_values.extend([lng, lat, member])
        pipeline.hset(
            f"rider:meta:{member}",
            mapping={
                "lat": str(lat),
                "lng": str(lng),
                "last_seen": timestamp,
                "seq": "0",
                "recorded_at": timestamp,
                "speed": "0",
            },
        )
        pipeline.expire(f"rider:meta:{member}", ttl_seconds)
    pipeline.geoadd("riders:geo", geo_values)
    await pipeline.execute()


async def provision_evaluation_actors(
    session: AsyncSession,
    *,
    settings: Settings,
    riders: int,
    restaurants: int,
    customers: int,
    near_lat: float,
    near_lng: float,
    rider_capacity: int,
    redis: Redis | None = None,
) -> tuple[list[ProvisionedActor], list[ProvisionedActor], list[ProvisionedActor]]:
    """Create all requested actors in one database transaction."""

    provisioned_riders: list[ProvisionedActor] = []
    provisioned_restaurants: list[ProvisionedActor] = []
    provisioned_customers: list[ProvisionedActor] = []
    rider_ids: list[UUID] = []
    recorded_at = datetime.now(UTC)
    password_hash = await asyncio.to_thread(hash_password, secrets.token_urlsafe(32))

    async with session.begin():
        for _ in range(riders):
            user = _new_user("rider", password_hash)
            profile_id = uuid4()
            session.add(
                Rider(
                    id=profile_id,
                    user_id=user.id,
                    capacity=rider_capacity,
                    active_reservations=0,
                    is_online=True,
                    last_seen_at=recorded_at,
                )
            )
            session.add(user)
            rider_ids.append(profile_id)
            provisioned_riders.append(
                ProvisionedActor(
                    profile_id=profile_id,
                    token=_token_for(user, profile_id, settings),
                    capacity=rider_capacity,
                )
            )

        for index in range(restaurants):
            user = _new_user("restaurant", password_hash)
            profile_id = uuid4()
            session.add(
                Restaurant(
                    id=profile_id,
                    user_id=user.id,
                    name=f"Evaluation Restaurant {index + 1}",
                    lat=_jitter_coordinate(near_lat, -90, 90),
                    lng=_jitter_coordinate(near_lng, -180, 180),
                )
            )
            session.add(user)
            provisioned_restaurants.append(
                ProvisionedActor(
                    profile_id=profile_id,
                    token=_token_for(user, profile_id, settings),
                )
            )

        for index in range(customers):
            user = _new_user("customer", password_hash)
            profile_id = uuid4()
            session.add(
                Customer(
                    id=profile_id,
                    user_id=user.id,
                    name=f"Evaluation Customer {index + 1}",
                )
            )
            session.add(user)
            provisioned_customers.append(
                ProvisionedActor(
                    profile_id=profile_id,
                    token=_token_for(user, profile_id, settings),
                )
            )

        await session.flush()

    if redis is not None:
        await _seed_rider_locations(
            redis,
            rider_ids,
            lat=near_lat,
            lng=near_lng,
            recorded_at=recorded_at,
            ttl_seconds=settings.rider_meta_ttl_seconds,
        )

    return provisioned_riders, provisioned_restaurants, provisioned_customers
