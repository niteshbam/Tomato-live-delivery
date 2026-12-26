"""Small AI-provider boundary with a deterministic no-network fallback."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping

import httpx

from app.core.config import Settings


def _friendly_status(value: object) -> str:
    """Format a stored enum for a customer-facing sentence."""

    return str(value or "unknown").replace("_", " ").lower()


def fallback_answer(facts: Mapping[str, object]) -> str:
    """Build a safe answer from deterministic facts without an AI provider."""

    status = facts.get("status", {})
    if not isinstance(status, Mapping):
        status = {}
    answer = f"Your order is currently {_friendly_status(status.get('order_status'))}."

    eta = facts.get("eta", {})
    if isinstance(eta, Mapping) and eta.get("eta_minutes") is not None:
        answer += f" The approximate delivery time is {eta['eta_minutes']} minutes."
    else:
        location = facts.get("rider_location", {})
        if isinstance(location, Mapping) and location.get("reason"):
            answer += f" {location['reason']}"
        elif isinstance(eta, Mapping) and eta.get("explanation"):
            answer += f" {eta['explanation']}"

    delay_reason = facts.get("delay_reason")
    if delay_reason and delay_reason != "UNKNOWN":
        answer += f" Delay reason: {_friendly_status(delay_reason)}."
    return answer


async def answer_question(
    question: str,
    facts: Mapping[str, object],
    settings: Settings,
) -> str:
    """Ask the configured provider once, falling back safely on every failure."""

    api_key = settings.ai_api_key.get_secret_value() if settings.ai_api_key else ""
    if not api_key:
        return fallback_answer(facts)

    system_prompt = (
        "You are a customer support assistant. Use only the deterministic facts below. "
        "If a fact is missing, say that it is unavailable. Never invent a status, location, "
        "delay, time, order, customer, rider, token, or identifier. Answer the customer's "
        "question concisely.\n\nFacts:\n"
        + json.dumps(facts, ensure_ascii=False, separators=(",", ":"), default=str)
    )
    payload = {
        "model": settings.ai_model,
        "temperature": 0,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": question},
        ],
    }
    headers = {"Authorization": f"Bearer {api_key}"}
    try:
        # httpx limits each read; this limits the whole call.
        async with asyncio.timeout(settings.ai_timeout_seconds):
            async with httpx.AsyncClient() as client:
                response = await client.post(settings.ai_api_url, headers=headers, json=payload)
                response.raise_for_status()
                data = response.json()
        answer = data["choices"][0]["message"]["content"]
        if not isinstance(answer, str) or not answer.strip():
            raise ValueError("Provider returned an empty answer")
        return answer.strip()
    except (
        TimeoutError,
        httpx.HTTPError,
        httpx.InvalidURL,
        KeyError,
        IndexError,
        TypeError,
        ValueError,
    ):
        return fallback_answer(facts)
