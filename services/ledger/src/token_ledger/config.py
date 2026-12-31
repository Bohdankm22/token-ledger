from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    app_env: str = "development"
    database_url: str = "sqlite+aiosqlite:///./token_ledger.db"
    db_pool_size: int = 20
    db_max_overflow: int = 30
    stripe_webhook_secret: str = "whsec_local_dev_secret"
    stripe_secret_key: str | None = Field(
        default=None,
        validation_alias=AliasChoices("stripe_secret_key", "STRIPE_SECRET_KEY"),
    )
    stripe_api_base_url: str = Field(
        default="https://api.stripe.com",
        validation_alias=AliasChoices("stripe_api_base_url", "STRIPE_API_BASE_URL"),
    )
    auto_topup_in_flight_ttl_seconds: int = Field(default=600, ge=30, le=86400)
    default_hold_ttl_seconds: int = 300
    cors_origins: str = "http://localhost:3000,http://127.0.0.1:3000"
    enable_demo_endpoints: bool = True
    require_auth: bool = False
    api_key: str | None = Field(
        default=None,
        validation_alias=AliasChoices("api_key", "LEDGER_API_KEY", "API_KEY"),
    )
    gateway_upstream_base_url: str = Field(
        default="https://api.openai.com/v1",
        validation_alias=AliasChoices(
            "gateway_upstream_base_url",
            "GATEWAY_UPSTREAM_BASE_URL",
            "UPSTREAM_OPENAI_BASE_URL",
        ),
    )
    gateway_upstream_api_key: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "gateway_upstream_api_key",
            "GATEWAY_UPSTREAM_API_KEY",
            "OPENAI_API_KEY",
        ),
    )
    gateway_timeout_seconds: float = 120.0
    gateway_allow_upstream_override: bool = True
    gateway_default_max_output_tokens: int = 1024
    gateway_default_hold_compute_ms: int = 30_000
    usage_revenue_shards: int = Field(default=64, ge=1, le=1024)
    stripe_clearing_shards: int = Field(default=16, ge=1, le=1024)
    hold_admission_backend: str = Field(
        default="postgres",
        pattern="^(postgres|quota_lease)$",
    )
    quota_lease_tranche_nanos: int = Field(default=1_000_000_000, ge=1)
    quota_lease_ttl_seconds: int = Field(default=60, ge=5, le=3600)
    quota_lease_max_hold_nanos: int = Field(default=250_000_000, ge=1)
    rollup_window_seconds: int = Field(default=60, ge=1, le=86400)
    usage_sink_jsonl_path: str | None = None


settings = Settings()
