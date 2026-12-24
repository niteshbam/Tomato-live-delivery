"""Authentication, RBAC and resource ownership tests."""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from app.api.dependencies import get_current_actor, require_roles
from app.core.config import Settings
from app.core.exceptions import ForbiddenError
from app.core.security import (
    CurrentActor,
    ExpiredAccessTokenError,
    InvalidAccessTokenError,
    create_access_token,
    decode_access_token,
    hash_password,
    verify_password,
)
from app.models.dispatch import Assignment, RiderOffer
from app.models.order import Order
from app.models.user import Customer, Restaurant, Rider, User
from app.services.auth_service import assert_order_read_access
from fastapi import Depends, FastAPI
from httpx import AsyncClient
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession


def _actor_token(settings: Settings, role: str = "CUSTOMER") -> tuple[str, CurrentActor]:
    """Create a token and matching actor claims for dependency tests."""

    user_id = uuid4()
    profile_id = uuid4()
    token = create_access_token(
        user_id=user_id,
        role=role,
        profile_id=profile_id,
        settings=settings,
    )
    return token, CurrentActor(user_id=user_id, role=role, profile_id=profile_id)


def _add_auth_routes(application: FastAPI) -> None:
    """Add temporary protected routes for dependency-level HTTP tests."""

    async def protected(actor: CurrentActor = Depends(get_current_actor)) -> dict:
        return {"user_id": str(actor.user_id), "role": actor.role}

    async def rider_only(actor: CurrentActor = Depends(require_roles("RIDER"))) -> dict:
        return {"role": actor.role}

    application.add_api_route("/test/protected", protected, methods=["GET"])
    application.add_api_route("/test/rider-only", rider_only, methods=["GET"])


async def _create_order_graph(session: AsyncSession, *, rider_count: int = 2):
    """Create users, profiles, an order and optional active rider assignment."""

    customer_user = User(
        id=uuid4(),
        email=f"customer-{uuid4()}@test.local",
        password_hash="test-hash",
        role="CUSTOMER",
    )
    customer = Customer(id=uuid4(), user_id=customer_user.id, name="Customer")
    restaurant_user = User(
        id=uuid4(),
        email=f"restaurant-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RESTAURANT",
    )
    restaurant = Restaurant(
        id=uuid4(),
        user_id=restaurant_user.id,
        name="Restaurant",
        lat=28.63,
        lng=79.80,
    )
    rider_users = [
        User(
            id=uuid4(),
            email=f"rider-{uuid4()}@test.local",
            password_hash="test-hash",
            role="RIDER",
        )
        for _ in range(rider_count)
    ]
    riders = [
        Rider(
            id=uuid4(),
            user_id=user.id,
            capacity=2,
            active_reservations=0,
            is_online=True,
        )
        for user in rider_users
    ]
    order = Order(
        id=uuid4(),
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        total=Decimal("10.00"),
        delivery_lat=28.64,
        delivery_lng=79.81,
    )
    session.add_all(
        [customer_user, customer, restaurant_user, restaurant, *rider_users, *riders, order]
    )
    await session.flush()
    return customer_user, customer, restaurant_user, restaurant, rider_users, riders, order


def test_password_hashing_rejects_wrong_password() -> None:
    """Verify Argon2 hashes validate only the original password."""

    password_hash = hash_password("correct-password")

    assert password_hash != "correct-password"
    assert verify_password("correct-password", password_hash)
    assert not verify_password("wrong-password", password_hash)


def test_jwt_valid_expired_wrong_secret_and_tampered_tokens(settings: Settings) -> None:
    """Verify JWT validation covers signature, expiry and claim integrity."""

    token, actor = _actor_token(settings)
    claims = decode_access_token(token, settings=settings)
    assert claims.user_id == actor.user_id
    assert claims.profile_id == actor.profile_id
    assert claims.role == actor.role

    expired_token = create_access_token(
        user_id=actor.user_id,
        role=actor.role,
        profile_id=actor.profile_id,
        expires_delta=timedelta(seconds=-1),
        settings=settings,
    )
    with pytest.raises(ExpiredAccessTokenError):
        decode_access_token(expired_token, settings=settings)

    wrong_secret_settings = Settings(
        database_url=settings.database_url,
        jwt_secret=SecretStr("different-jwt-secret-change-this-value-32"),
        payment_webhook_secret=settings.payment_webhook_secret,
    )
    wrong_secret_token = create_access_token(
        user_id=actor.user_id,
        role=actor.role,
        profile_id=actor.profile_id,
        settings=wrong_secret_settings,
    )
    with pytest.raises(InvalidAccessTokenError):
        decode_access_token(wrong_secret_token, settings=settings)

    tampered_token = token[:-1] + ("a" if token[-1] != "a" else "b")
    with pytest.raises(InvalidAccessTokenError):
        decode_access_token(tampered_token, settings=settings)


@pytest.mark.asyncio
async def test_missing_and_invalid_tokens_return_401(
    app: FastAPI,
    client: AsyncClient,
) -> None:
    """Verify protected routes reject missing and invalid bearer tokens."""

    _add_auth_routes(app)

    missing = await client.get("/test/protected")
    invalid = await client.get(
        "/test/protected",
        headers={"Authorization": "Bearer not-a-jwt"},
    )

    assert missing.status_code == 401
    assert invalid.status_code == 401
    assert missing.json()["error"]["code"] == "UNAUTHORIZED"
    assert invalid.json()["error"]["code"] == "UNAUTHORIZED"


@pytest.mark.asyncio
async def test_rbac_allows_expected_role_and_rejects_other_role(
    app: FastAPI,
    client: AsyncClient,
    settings: Settings,
) -> None:
    """Verify the reusable role guard returns 403 for disallowed roles."""

    _add_auth_routes(app)
    customer_token, _ = _actor_token(settings, "CUSTOMER")
    rider_token, _ = _actor_token(settings, "RIDER")

    forbidden = await client.get(
        "/test/rider-only",
        headers={"Authorization": f"Bearer {customer_token}"},
    )
    allowed = await client.get(
        "/test/rider-only",
        headers={"Authorization": f"Bearer {rider_token}"},
    )

    assert forbidden.status_code == 403
    assert forbidden.json()["error"]["code"] == "FORBIDDEN"
    assert allowed.status_code == 200
    assert allowed.json() == {"role": "RIDER"}


@pytest.mark.asyncio
async def test_customer_ownership_is_enforced(db_session: AsyncSession) -> None:
    """Verify customers can read only their own orders."""

    customer_user, customer, _, _, _, _, order = await _create_order_graph(db_session)
    other_customer_user = User(
        id=uuid4(),
        email=f"other-customer-{uuid4()}@test.local",
        password_hash="test-hash",
        role="CUSTOMER",
    )
    other_customer = Customer(id=uuid4(), user_id=other_customer_user.id, name="Other")
    db_session.add_all([other_customer_user, other_customer])
    await db_session.flush()

    owner = CurrentActor(customer_user.id, "CUSTOMER", customer.id)
    other = CurrentActor(other_customer_user.id, "CUSTOMER", other_customer.id)
    assert await assert_order_read_access(db_session, owner, order.id) == order
    with pytest.raises(ForbiddenError):
        await assert_order_read_access(db_session, other, order.id)


@pytest.mark.asyncio
async def test_restaurant_ownership_is_enforced(db_session: AsyncSession) -> None:
    """Verify restaurants can read only their own orders."""

    _, _, restaurant_user, restaurant, _, _, order = await _create_order_graph(db_session)
    other_user = User(
        id=uuid4(),
        email=f"other-restaurant-{uuid4()}@test.local",
        password_hash="test-hash",
        role="RESTAURANT",
    )
    other_restaurant = Restaurant(
        id=uuid4(),
        user_id=other_user.id,
        name="Other Restaurant",
        lat=28.63,
        lng=79.80,
    )
    db_session.add_all([other_user, other_restaurant])
    await db_session.flush()

    owner = CurrentActor(restaurant_user.id, "RESTAURANT", restaurant.id)
    other = CurrentActor(other_user.id, "RESTAURANT", other_restaurant.id)
    assert await assert_order_read_access(db_session, owner, order.id) == order
    with pytest.raises(ForbiddenError):
        await assert_order_read_access(db_session, other, order.id)


@pytest.mark.asyncio
async def test_rider_assignment_ownership_is_enforced(db_session: AsyncSession) -> None:
    """Verify only the actively assigned rider can read an order."""

    _, _, _, _, rider_users, riders, order = await _create_order_graph(db_session)
    offer = RiderOffer(
        id=uuid4(),
        order_id=order.id,
        rider_id=riders[0].id,
        status="ACCEPTED",
        expires_at=order.created_at,
    )
    db_session.add(offer)
    await db_session.flush()
    assignment = Assignment(
        id=uuid4(),
        order_id=order.id,
        rider_id=riders[0].id,
        offer_id=offer.id,
        status="ACTIVE",
    )
    db_session.add(assignment)
    await db_session.flush()

    assigned = CurrentActor(rider_users[0].id, "RIDER", riders[0].id)
    unassigned = CurrentActor(rider_users[1].id, "RIDER", riders[1].id)
    assert await assert_order_read_access(db_session, assigned, order.id) == order
    with pytest.raises(ForbiddenError):
        await assert_order_read_access(db_session, unassigned, order.id)


@pytest.mark.asyncio
async def test_admin_can_bypass_order_ownership(db_session: AsyncSession) -> None:
    """Verify administrators can read orders without profile ownership."""

    _, _, _, _, _, _, order = await _create_order_graph(db_session)
    admin = CurrentActor(uuid4(), "ADMIN", uuid4())

    assert await assert_order_read_access(db_session, admin, order.id) == order
