"""Tests for the Phase 6 support endpoint and provider boundary."""

from __future__ import annotations

from uuid import uuid4

import httpx
import pytest
from app.api.support import customer_actor
from app.core.config import Settings
from app.core.security import CurrentActor
from app.infrastructure.ai_provider import answer_question, fallback_answer
from app.infrastructure.database import get_db_session
from app.infrastructure.redis import get_redis
from httpx import AsyncClient


class FakeSession:
    """Minimal session double proving the route closes DB access before AI."""

    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_support_endpoint_returns_fallback_without_api_key(
    app,
    client: AsyncClient,
    monkeypatch,
) -> None:
    """The real HTTP route answers from deterministic facts without a provider key."""

    session = FakeSession()
    actor = CurrentActor(user_id=uuid4(), role="CUSTOMER", profile_id=uuid4())

    async def allow_customer():
        return actor

    async def fake_session():
        yield session

    async def fake_redis():
        return object()

    async def status(*args, **kwargs):
        return {
            "order_status": "READY",
            "payment_status": "SUCCEEDED",
            "dispatch_status": "SEARCHING",
        }

    async def location(*args, **kwargs):
        return {"status": "unavailable", "available": False, "reason": "No rider is assigned."}

    async def eta(*args, **kwargs):
        return {
            "eta_minutes": None,
            "eta_is_approximate": True,
            "explanation": "No ETA is available because no rider is assigned.",
        }

    async def timeline(*args, **kwargs):
        return [{"event_type": "ORDER_CREATED", "payload": {"status": "READY"}}]

    async def delay(*args, **kwargs):
        return {"delay_reason": "UNKNOWN", "evidence": {}}

    monkeypatch.setattr("app.api.support.get_order_status", status)
    monkeypatch.setattr("app.api.support.get_rider_location", location)
    monkeypatch.setattr("app.api.support.get_order_eta", eta)
    monkeypatch.setattr("app.api.support.get_order_timeline", timeline)
    monkeypatch.setattr("app.api.support.get_delay_information", delay)
    app.dependency_overrides[customer_actor] = allow_customer
    app.dependency_overrides[get_db_session] = fake_session
    app.dependency_overrides[get_redis] = fake_redis
    try:
        response = await client.post(
            "/api/support/ask",
            json={"order_id": str(uuid4()), "question": "Where is my food?"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.json()["delay_reason"] == "UNKNOWN"
    assert "ready" in response.json()["answer"].lower()
    assert session.closed is True


@pytest.mark.asyncio
async def test_support_question_validation_is_422(app, client: AsyncClient) -> None:
    """Questions outside the contract are rejected before any provider call."""

    async def allow_customer():
        return CurrentActor(user_id=uuid4(), role="CUSTOMER", profile_id=uuid4())

    app.dependency_overrides[customer_actor] = allow_customer
    try:
        response = await client.post(
            "/api/support/ask",
            json={"order_id": str(uuid4()), "question": ""},
        )
    finally:
        app.dependency_overrides.pop(customer_actor, None)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "VALIDATION_ERROR"


def test_fallback_answer_contains_only_supplied_facts() -> None:
    """Fallback wording never invents information outside deterministic facts."""

    answer = fallback_answer(
        {
            "status": {"order_status": "READY"},
            "eta": {"eta_minutes": 12},
            "delay_reason": "UNKNOWN",
        }
    )

    assert "ready" in answer.lower()
    assert "12 minutes" in answer
    assert "restaurant" not in answer.lower()


@pytest.mark.asyncio
async def test_provider_timeout_uses_fallback(monkeypatch) -> None:
    """A provider timeout still returns a deterministic answer."""

    class TimeoutClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def post(self, *args, **kwargs):
            raise httpx.ReadTimeout("provider timed out")

    monkeypatch.setattr(httpx, "AsyncClient", TimeoutClient)
    settings = Settings()
    settings.ai_api_key = type(settings.payment_webhook_secret)("test-key")

    answer = await answer_question(
        "Where is my food?",
        {"status": {"order_status": "READY"}, "delay_reason": "UNKNOWN"},
        settings,
    )

    assert "ready" in answer.lower()
