"""Minimal application bootstrap used by the container foundation."""

from fastapi import FastAPI


def create_app() -> FastAPI:
    """Create the application instance.

    Infrastructure initialization, middleware and routers are added in Task 13.
    """

    return FastAPI(title="Tomato Live", version="0.1.0")


app = create_app()
