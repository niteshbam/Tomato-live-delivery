"""Structured logging and request context helpers."""

from __future__ import annotations

import json
import logging
import os
import sys
from collections.abc import Mapping
from contextvars import ContextVar, Token
from datetime import UTC, datetime
from typing import Any

_request_context: ContextVar[dict[str, Any]] = ContextVar("request_context", default={})


def set_request_context(**values: Any) -> Token[dict[str, Any]]:
    """Set request-scoped values and return a token for restoration."""

    return _request_context.set({**_request_context.get(), **values})


def update_request_context(**values: Any) -> None:
    """Update the current request context without mutating a shared mapping."""

    _request_context.set({**_request_context.get(), **values})


def reset_request_context(token: Token[dict[str, Any]]) -> None:
    """Restore the request context that existed before the request."""

    _request_context.reset(token)


def get_request_context() -> Mapping[str, Any]:
    """Return the current request context for formatters and tests."""

    return _request_context.get()


class RequestContextFilter(logging.Filter):
    """Attach request context fields to log records."""

    def filter(self, record: logging.LogRecord) -> bool:
        for key, value in get_request_context().items():
            setattr(record, key, value)
        return True


class JsonFormatter(logging.Formatter):
    """Render logs as compact JSON without request bodies or secret headers."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        payload.update(get_request_context())
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, separators=(",", ":"))


def configure_logging(level: str | None = None) -> None:
    """Configure the root logger with JSON output and request context."""

    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    if resolved_level not in logging.getLevelNamesMapping():
        resolved_level = "INFO"

    handler = logging.StreamHandler(sys.stdout)
    handler.addFilter(RequestContextFilter())
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(
        level=resolved_level,
        handlers=[handler],
        force=True,
    )
