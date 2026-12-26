"""Regression tests for the Phase 7 simulator."""

from __future__ import annotations

import argparse
import importlib.util
import sys
from pathlib import Path

import httpx
import pytest

PATH = Path(__file__).resolve().parents[1] / "scripts" / "simulate.py"
spec = importlib.util.spec_from_file_location("simulate", PATH)
simulate = importlib.util.module_from_spec(spec)
sys.modules["simulate"] = simulate
spec.loader.exec_module(simulate)


def _simulator(handler=None, **overrides):
    args = argparse.Namespace(
        base_url="http://test",
        webhook_secret="secret",
        request_timeout=1.0,
        time_limit=60.0,
        tolerate_errors=False,
    )
    vars(args).update(overrides)
    simulator = simulate.Simulator(args)
    if handler is not None:
        simulator.client = httpx.AsyncClient(
            base_url="http://test", transport=httpx.MockTransport(handler)
        )
    return simulator


@pytest.mark.asyncio
async def test_undelivered_orders_make_the_script_exit_with_1(monkeypatch) -> None:
    async def nothing_happens(self, riders, orders):
        self.requested_orders = orders

    monkeypatch.setattr(simulate.Simulator, "run", nothing_happens)
    monkeypatch.setattr(
        sys,
        "argv",
        ["simulate.py", "--base-url", "http://test", "--webhook-secret", "s", "--orders", "3"],
    )

    assert await simulate.main() == 1


def test_restart_mode_still_requires_every_order() -> None:
    simulator = _simulator(tolerate_errors=True)
    simulator.requested_orders = 1
    simulator.errors.append("HTTP 503")

    assert "not every order was delivered" in simulator.failures()
    assert "errors were recorded" not in simulator.failures()


@pytest.mark.asyncio
async def test_status_change_is_retried_after_a_503(monkeypatch) -> None:
    async def no_sleep(_):
        return None

    monkeypatch.setattr(simulate.asyncio, "sleep", no_sleep)
    replies = iter([503, 200])
    simulator = _simulator(lambda request: httpx.Response(next(replies), json={}))

    assert await simulator.advance("order", "PICKED_UP", "token") is True
    assert simulator.errors == []


@pytest.mark.asyncio
async def test_lost_reply_counts_as_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(409, json={})
        return httpx.Response(200, json={"status": "DELIVERED"})

    simulator = _simulator(handler)

    assert await simulator.advance("order", "DELIVERED", "token") is True
    assert simulator.errors == []
