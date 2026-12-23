"""HTTP middleware for request correlation and completion metrics."""

from __future__ import annotations

import logging
from time import perf_counter
from uuid import uuid4

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from app.core.logging import (
    reset_request_context,
    set_request_context,
    update_request_context,
)

logger = logging.getLogger("tomato_live.requests")


class RequestIDMiddleware(BaseHTTPMiddleware):
    """Propagate an incoming request ID or generate a UUID for the request."""

    async def dispatch(self, request: Request, call_next) -> Response:
        incoming_request_id = request.headers.get("X-Request-ID")
        request_id = (
            incoming_request_id.strip()
            if incoming_request_id and len(incoming_request_id.strip()) <= 128
            else str(uuid4())
        )
        token = set_request_context(
            request_id=request_id,
            method=request.method,
            path=request.url.path,
        )
        started_at = perf_counter()
        response: Response | None = None
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers["X-Request-ID"] = request_id
            return response
        finally:
            update_request_context(
                status_code=status_code,
                duration_ms=round((perf_counter() - started_at) * 1000, 2),
            )
            logger.info("request completed")
            reset_request_context(token)
