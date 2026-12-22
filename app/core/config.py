from functools import lru_cache
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Tomato Live API"
    app_version: str = "1.0.0"

    # Database & Redis
    database_url: str = Field(
        default="postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_live"
    )
    redis_url: str = Field(default="redis://localhost:6379/0")
    redis_ssl_insecure: bool = Field(default=False)
    auto_run_migrations: bool = Field(default=True)

    # Auth & Webhooks
    jwt_secret: str = Field(default="tomato_live_dev_jwt_secret_change_in_prod")
    jwt_algorithm: str = Field(default="HS256")
    jwt_expire_seconds: int = Field(default=86400)
    webhook_secret: str = Field(default="whsec_aiopen_r2_test")
    webhook_tolerance_seconds: int = Field(default=300)

    # Eval & Worker
    enable_eval_endpoints: bool = Field(default=True)
    run_worker_in_process: bool = Field(default=True)

    # Dispatch & Location
    offer_ttl_seconds: int = Field(default=30)
    rider_offline_seconds: int = Field(default=60)
    dispatch_search_radii_km: str = Field(default="3,6,15,50")
    batch_max_detour_km: float = Field(default=3.0)
    default_rider_speed_mps: float = Field(default=8.33)  # ~30 km/h urban speed
    pickup_dwell_seconds: int = Field(default=120)

    # Rate limiting (actor-keyed, load-test safe)
    rate_limit_enabled: bool = Field(default=True)

    # AI Support (optional LLM; deterministic fallback if unset)
    openai_api_key: str | None = Field(default=None)
    openai_model: str = Field(default="gpt-4o-mini")
    openai_base_url: str | None = Field(default=None)

    @property
    def search_radii_km(self) -> list[float]:
        """Parse comma-separated dispatch search radii in kilometers."""
        radii: list[float] = []
        for part in self.dispatch_search_radii_km.split(","):
            part = part.strip()
            if part:
                radii.append(float(part))
        return radii or [3.0, 6.0, 15.0, 50.0]


@lru_cache
def get_settings() -> Settings:
    """Return cached application settings."""
    return Settings()
