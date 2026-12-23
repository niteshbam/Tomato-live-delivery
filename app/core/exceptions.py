"""Domain exceptions shared by services and API error handling."""


class AppError(Exception):
    """Base application error with a stable public code and HTTP status."""

    code = "INTERNAL_ERROR"
    status_code = 500

    def __init__(self, message: str, *, details: dict | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class ForbiddenError(AppError):
    """Raised when an actor cannot access a resource."""

    code = "FORBIDDEN"
    status_code = 403


class NotFoundError(AppError):
    """Raised when a requested resource does not exist."""

    code = "NOT_FOUND"
    status_code = 404
