"""Regression tests for the Phase 6 endpoint review findings."""

from __future__ import annotations

import asyncio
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
from redis.exceptions import ConnectionError as RedisConnectionError

from tests.test_support_endpoint import FakeSession


@pytest.mark.asyncio
async def test_slow_provider_is_cut_off(monkeypatch) -> None:
    async def slow_post(self, url, **_):
        await asyncio.sleep(1)
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "late"}}]},
            request=httpx.Request("POST", url),
        )

    settings = Settings(ai_api_key="test", ai_timeout_seconds=0.1)
    monkeypatch.setattr(httpx.AsyncClient, "post", slow_post)
    facts = {"status": {"order_status": "READY"}}

    assert await answer_question("Where?", facts, settings) == fallback_answer(facts)


def _override(app) -> None:
    actor = CurrentActor(user_id=uuid4(), role="CUSTOMER", profile_id=uuid4())

    async def allow_customer():
        return actor

    async def fake_session():
        yield FakeSession()

    async def fake_redis():
        return object()

    app.dependency_overrides[customer_actor] = allow_customer
    app.dependency_overrides[get_db_session] = fake_session
    app.dependency_overrides[get_redis] = fake_redis


def _fake_tools(monkeypatch, location) -> None:
    async def status(*_, **__):
        return {"order_status": "READY"}

    async def eta(*_, **__):
        return {"eta_minutes": None}

    async def timeline(*_, **__):
        return []

    async def delay(*_, **__):
        return {"delay_reason": "UNKNOWN", "evidence": {}}

    for name, tool in (
        ("get_order_status", status),
        ("get_rider_location", location),
        ("get_order_eta", eta),
        ("get_order_timeline", timeline),
        ("get_delay_information", delay),
    ):
        monkeypatch.setattr(f"app.api.support.{name}", tool)


async def _ask(client: AsyncClient):
    return await client.post(
        "/api/support/ask", json={"order_id": str(uuid4()), "question": "Where?"}
    )


@pytest.mark.asyncio
async def test_redis_outage_is_503(app, client: AsyncClient, monkeypatch) -> None:
    async def down(*_, **__):
        raise RedisConnectionError("down")

    _override(app)
    _fake_tools(monkeypatch, down)
    try:
        response = await _ask(client)
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "SERVICE_UNAVAILABLE"


@pytest.mark.asyncio
async def test_stale_position_is_not_sent_to_the_model(
    app, client: AsyncClient, monkeypatch
) -> None:
    sent: dict = {}

    async def stale(*_, **__):
        return {"status": "stale", "available": False, "lat": 28.6, "lng": 79.8}

    async def capture(_question, facts, _settings):
        sent.update(facts)
        return "ok"

    _override(app)
    _fake_tools(monkeypatch, stale)
    monkeypatch.setattr("app.api.support.answer_question", capture)
    try:
        response = await _ask(client)
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert "lat" not in sent["rider_location"] and "lng" not in sent["rider_location"]
