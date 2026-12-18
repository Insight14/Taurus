"""Application configuration via pydantic-settings."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables and optional .env file."""

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    env: str = "dev"
    gateway_host: str = "0.0.0.0"
    gateway_port: int = 8000
    log_level: str = "INFO"

    # Redis
    redis_url: str = "redis://localhost:6379/0"
    redis_max_connections: int = 200
    redis_socket_timeout_s: float = 2.0
    redis_socket_connect_timeout_s: float = 2.0

    # PostgreSQL
    database_url: str = (
        "postgresql+asyncpg://taurus:taurus@localhost:5432/taurus_shield"
    )

    # Upstream providers
    openai_base_url: str = "http://localhost:8001"
    openai_api_key: str = "mock-openai-key"
    anthropic_base_url: str = "http://localhost:8001"
    anthropic_api_key: str = "mock-anthropic-key"
    upstream_connect_timeout_s: float = 5.0
    upstream_read_timeout_s: float = 60.0
    upstream_total_timeout_s: float = 90.0
    upstream_max_connections: int = 200

    # Auth & Security
    admin_api_key: str = "taurus-admin-dev-secret"
    jwt_secret: str = "taurus-jwt-dev-secret-change-me"
    jwt_algorithm: str = "HS256"
    trusted_proxies: list[str] = Field(default_factory=lambda: ["127.0.0.1", "::1"])

    # Budgets & Pricing
    default_max_output_tokens: int = 1024
    input_safety_margin: float = 0.10
    reservation_ttl_ms: int = 90_000
    incremental_chunk_tokens: int = 256
    budget_exceeded_status: int = 402
    pricing_path: str = "config/pricing.yaml"

    # Tracing & Cache
    trace_recording: str = "off"
    trace_output_path: str = "traces/recorded.jsonl"
    target_false_hit_rate: float = 0.02


@lru_cache
def get_settings() -> Settings:
    """Return cached Settings instance."""
    return Settings()
