"""FastAPI exception handlers with one public error response envelope."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from math import isfinite
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.core.exceptions import AppError

logger = logging.getLogger("tomato_live.errors")


def _json_safe(value: Any) -> Any:
    """Convert validation details into JSON-safe primitive values."""

    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, float) and not isfinite(value):
        return str(value)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def error_body(code: str, message: str, details: dict | None = None) -> dict[str, dict]:
    """Build the stable public error envelope."""

    return {"error": {"code": code, "message": message, "details": details or {}}}


async def app_error_handler(_: Request, exc: AppError) -> JSONResponse:
    """Handle domain errors without exposing implementation details."""

    return JSONResponse(
        status_code=exc.status_code,
        content=error_body(exc.code, exc.message, exc.details),
    )


def _http_error_parts(exc: StarletteHTTPException) -> tuple[str, str, dict]:
    """Map a framework HTTP error to the application error contract."""

    code_by_status = {
        400: "BAD_REQUEST",
        401: "UNAUTHORIZED",
        403: "FORBIDDEN",
        404: "NOT_FOUND",
        409: "CONFLICT",
        422: "VALIDATION_ERROR",
    }
    code = code_by_status.get(exc.status_code, "HTTP_ERROR")
    detail = exc.detail
    if isinstance(detail, dict):
        message = str(detail.get("message") or detail.get("detail") or "Request failed")
        details = detail.get("details")
        if not isinstance(details, dict):
            details = {"detail": _json_safe(detail)}
    elif isinstance(detail, list):
        message = "Request failed"
        details = {"errors": _json_safe(detail)}
    else:
        message = str(detail or "Request failed")
        details = {}
    return code, message, details


async def http_exception_handler(_: Request, exc: StarletteHTTPException) -> JSONResponse:
    """Handle framework HTTP errors with the application envelope."""

    code, message, details = _http_error_parts(exc)
    return JSONResponse(
        status_code=exc.status_code,
        content=error_body(code, message, details),
        headers=exc.headers,
    )


async def validation_exception_handler(
    _: Request,
    exc: RequestValidationError,
) -> JSONResponse:
    """Handle Pydantic and FastAPI request validation failures."""

    return JSONResponse(
        status_code=422,
        content=error_body(
            "VALIDATION_ERROR",
            "Request validation failed",
            {"errors": _json_safe(exc.errors())},
        ),
    )


async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Log unexpected failures while returning no traceback to clients."""

    logger.exception("Unhandled exception on %s %s", request.method, request.url.path, exc_info=exc)
    return JSONResponse(
        status_code=500,
        content=error_body("INTERNAL_ERROR", "Internal server error"),
    )


def register_exception_handlers(app: FastAPI) -> None:
    """Register all application and framework exception handlers."""

    app.add_exception_handler(AppError, app_error_handler)
    app.add_exception_handler(StarletteHTTPException, http_exception_handler)
    app.add_exception_handler(RequestValidationError, validation_exception_handler)
    app.add_exception_handler(Exception, unhandled_exception_handler)
