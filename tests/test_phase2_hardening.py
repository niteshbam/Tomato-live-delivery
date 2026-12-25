"""Regression tests for the Phase 2 review findings."""

from __future__ import annotations

import inspect
import time
from pathlib import Path
from uuid import uuid4

import pytest
from app.core.security import create_access_token
from app.services.payment_service import read_and_verify_webhook
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from tests.test_orders import _seed_customer_and_restaurant

COMPOSE = Path(__file__).resolve().parents[1] / "docker-compose.yml"


def _headers(user, role: str, profile_id, key: str | None = None) -> dict[str, str]:
    token = create_access_token(user_id=user.id, role=role, profile_id=profile_id)
    headers = {"Authorization": f"Bearer {token}"}
    if key is not None:
        headers["Idempotency-Key"] = key
    return headers


def _body(restaurant_id, **item) -> dict:
    return {
        "restaurant_id": str(restaurant_id),
        "items": [{"name": "Roll", "quantity": 1, "unit_price": 10, **item}],
        "delivery_location": {"lat": 28.6, "lng": 79.8},
    }


@pytest.mark.parametrize("name", ["ORDER_CREATE_STATUS", "WEBHOOK_TOLERANCE_SECONDS"])
def test_compose_passes_setting(name: str) -> None:
    assert f"${{{name}:-" in COMPOSE.read_text()


@pytest.mark.asyncio(loop_scope="session")
async def test_non_ascii_signature_is_401(client: AsyncClient) -> None:
    response = await client.post(
        "/api/payments/webhook",
        content=b"{}",
        headers=[(b"X-Signature", f"t={int(time.time())},v1=\xe9".encode("latin-1"))],
    )

    assert response.status_code == 401


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize(
    ("item", "key"),
    [
        ({"quantity": 3_000_000_000, "unit_price": 0}, "big-quantity"),
        ({"name": "a\x00"}, "nul-name"),
        ({}, "k" * 10_000),
    ],
    ids=["huge-quantity", "nul-character", "huge-key"],
)
async def test_bad_input_is_422(
    client: AsyncClient, db_session: AsyncSession, item: dict, key: str
) -> None:
    user, customer, restaurant, _, _ = await _seed_customer_and_restaurant(
        db_session, suffix="bad-input"
    )

    response = await client.post(
        "/api/orders",
        json=_body(restaurant.id, **item),
        headers=_headers(user, "CUSTOMER", customer.id, key),
    )

    assert response.status_code == 422


@pytest.mark.asyncio(loop_scope="session")
async def test_stranger_gets_403_not_order_state(
    client: AsyncClient, db_session: AsyncSession
) -> None:
    user, customer, restaurant, other, other_user = await _seed_customer_and_restaurant(
        db_session, suffix="stranger", second_customer=True
    )
    created = await client.post(
        "/api/orders",
        json=_body(restaurant.id),
        headers=_headers(user, "CUSTOMER", customer.id, str(uuid4())),
    )
    assert created.status_code == 201

    response = await client.post(
        f"/api/orders/{created.json()['id']}/status",
        json={"status": "PLACED"},
        headers=_headers(other_user, "CUSTOMER", other.id),
    )

    assert response.status_code == 403


def test_payment_service_does_not_take_a_request() -> None:
    assert "request" not in inspect.signature(read_and_verify_webhook).parameters
