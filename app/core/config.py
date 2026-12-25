"""Application configuration loaded from environment variables."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Validated runtime configuration for the API and background workers."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "Tomato Live"
    environment: Literal["development", "test", "production"] = "development"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"

    database_url: str = Field(..., min_length=1)
    test_database_url: str = Field(
        default="postgresql+asyncpg://postgres:postgres@localhost:5432/tomato_test",
        min_length=1,
    )
    database_pool_size: int = Field(default=5, ge=1)
    database_max_overflow: int = Field(default=10, ge=0)
    database_pool_timeout_seconds: float = Field(default=30.0, gt=0)
    health_check_timeout_seconds: float = Field(default=2.0, gt=0)

    redis_url: str = Field(default="redis://redis:6379/0", min_length=1)
    redis_connect_timeout_seconds: float = Field(default=5.0, gt=0)
    redis_socket_timeout_seconds: float = Field(default=5.0, gt=0)

    jwt_secret: SecretStr = Field(..., min_length=32)
    jwt_algorithm: Literal["HS256"] = "HS256"
    jwt_expiration_minutes: int = Field(default=60, gt=0)

    payment_webhook_secret: SecretStr = Field(..., min_length=16)
    webhook_tolerance_seconds: int = Field(default=300, ge=0)

    enable_eval_endpoints: bool = False
    order_create_status: Literal["PENDING_PAYMENT", "PLACED"] = "PENDING_PAYMENT"
    offer_expiry_seconds: int = Field(default=30, gt=0)
    rider_stale_after_seconds: int = Field(default=60, gt=0)
    rider_meta_ttl_seconds: int = Field(default=120, gt=0)
    rider_speed_kmh: float = Field(default=22.0, gt=0)
    pre_pickup_buffer_minutes: int = Field(default=5, ge=0)
    post_pickup_buffer_minutes: int = Field(default=3, ge=0)
    support_placed_delay_minutes: int = Field(default=10, gt=0)
    support_accepted_delay_minutes: int = Field(default=20, gt=0)
    support_ready_delay_minutes: int = Field(default=2, gt=0)
    support_movement_window_seconds: int = Field(default=120, gt=0)
    support_movement_threshold_meters: float = Field(default=50.0, gt=0)
    support_restaurant_wait_radius_meters: float = Field(default=150.0, gt=0)
    support_slow_speed_ratio: float = Field(default=0.5, gt=0, lt=1)
    ai_api_key: SecretStr | None = None
    ai_api_url: str = "https://api.openai.com/v1/chat/completions"
    ai_model: str = "gpt-4o-mini"
    ai_timeout_seconds: float = Field(default=8.0, gt=0)

    @field_validator("database_url", "test_database_url")
    @classmethod
    def validate_database_scheme(cls, value: str) -> str:
        """Require an async PostgreSQL URL for the SQLAlchemy layer."""

        if not value.startswith("postgresql+asyncpg://"):
            raise ValueError("must use a postgresql+asyncpg:// URL")
        return value


@lru_cache
def get_settings() -> Settings:
    """Return the process-wide validated settings instance."""

    return Settings()
