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


class OrderNotFoundError(NotFoundError):
    """Raised when an order does not exist."""

    code = "ORDER_NOT_FOUND"


class OfferNotFoundError(NotFoundError):
    """Raised when an offer is not available to the addressed rider."""

    code = "OFFER_NOT_FOUND"


class UnauthorizedError(AppError):
    """Raised when authentication is missing or invalid."""

    code = "UNAUTHORIZED"
    status_code = 401


class ConflictError(AppError):
    """Raised when a request conflicts with current resource state."""

    code = "CONFLICT"
    status_code = 409


class OfferExpiredError(ConflictError):
    """Raised when a rider tries to accept an expired offer."""

    code = "OFFER_EXPIRED"


class OfferNotPendingError(ConflictError):
    """Raised when a rider tries to accept an offer that is no longer pending."""

    code = "OFFER_NOT_PENDING"


class ValidationError(AppError):
    """Raised when a request fails domain validation."""

    code = "VALIDATION_ERROR"
    status_code = 422


class ServiceUnavailableError(AppError):
    """Raised when a required infrastructure service cannot be reached."""

    code = "SERVICE_UNAVAILABLE"
    status_code = 503


class BadRequestError(AppError):
    """Raised when a request is malformed or otherwise unacceptable."""

    code = "BAD_REQUEST"
    status_code = 400


class IdempotencyKeyRequiredError(BadRequestError):
    """Raised when an order request omits its idempotency key."""

    code = "IDEMPOTENCY_KEY_REQUIRED"


class IdempotencyKeyConflictError(ConflictError):
    """Raised when an idempotency key is reused for a different request."""

    code = "IDEMPOTENCY_KEY_CONFLICT"


class InvalidOrderTransitionError(ConflictError):
    """Raised when an order status transition is not allowed."""

    code = "INVALID_ORDER_TRANSITION"


class OrderNotPaidError(ConflictError):
    """Raised when a paid lifecycle transition lacks a successful payment."""

    code = "ORDER_NOT_PAID"


class CancelReasonRequiredError(ValidationError):
    """Raised when a restaurant or administrator omits a cancellation reason."""

    code = "CANCEL_REASON_REQUIRED"


class InvalidWebhookSignatureError(UnauthorizedError):
    """Raised when a payment webhook signature is missing, invalid or expired."""

    code = "INVALID_WEBHOOK_SIGNATURE"


class PaymentOutOfOrderError(ConflictError):
    """Raised when a payment provider event violates payment ordering."""

    code = "PAYMENT_OUT_OF_ORDER"
