"""Tomato Live FastAPI application assembly and lifecycle."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi

from app.api.evaluation import router as evaluation_router
from app.api.health import router as health_router
from app.api.orders import router as orders_router
from app.api.payments import router as payments_router
from app.api.riders import router as riders_router
from app.api.support import router as support_router
from app.api.tracking import router as tracking_router
from app.core.error_handlers import register_exception_handlers
from app.core.logging import configure_logging
from app.core.middleware import RequestIDMiddleware
from app.infrastructure.database import database, get_engine
from app.infrastructure.redis import close_redis, initialize_redis


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    """Initialize shared infrastructure and close it on application shutdown."""

    get_engine()
    await initialize_redis()
    try:
        yield
    finally:
        await database.dispose()
        await close_redis()


def create_app() -> FastAPI:
    """Create the configured FastAPI application instance."""

    configure_logging()
    application = FastAPI(
        title="Tomato Live",
        summary="Order dispatch and live tracking backend",
        description="FastAPI backend for orders, dispatch, payments and live delivery tracking.",
        version="0.1.0",
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )
    application.add_middleware(RequestIDMiddleware)
    application.include_router(health_router)
    application.include_router(evaluation_router)
    application.include_router(orders_router)
    application.include_router(payments_router)
    application.include_router(riders_router)
    application.include_router(support_router)
    application.include_router(tracking_router)
    register_exception_handlers(application)

    def custom_openapi() -> dict:
        """Expose the Bearer JWT scheme before protected routers are added."""

        if application.openapi_schema:
            return application.openapi_schema
        schema = get_openapi(
            title=application.title,
            version=application.version,
            summary=application.summary,
            description=application.description,
            routes=application.routes,
        )
        schema.setdefault("components", {}).setdefault("securitySchemes", {})[
            "BearerAuth"
        ] = {
            "type": "http",
            "scheme": "bearer",
            "bearerFormat": "JWT",
            "description": "JWT bearer access token",
        }
        application.openapi_schema = schema
        return schema

    application.openapi = custom_openapi
    return application


app = create_app()
