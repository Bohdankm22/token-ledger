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
    default_hold_ttl_seconds: int = 300
    cors_origins: str = "http://localhost:3000,http://127.0.0.1:3000"
    enable_demo_endpoints: bool = True
    require_auth: bool = False
    api_key: str | None = Field(
        default=None,
        validation_alias=AliasChoices("api_key", "LEDGER_API_KEY", "API_KEY"),
    )


settings = Settings()
