"""Application settings loaded from ``GRIDBOT_*`` environment variables."""

from decimal import Decimal
from functools import lru_cache
from pathlib import Path

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="GRIDBOT_",
        env_file=".env",
        extra="ignore",
    )

    env: str = "development"
    database_url: str = "postgresql+asyncpg://localhost:5432/gridbot"
    master_key_file: Path = Path("master.key")
    user_file: Path = Path("user.json")
    session_secret: str = "change-me-in-production"
    web_user: str = "admin"
    web_password_hash: str = ""
    web_host: str = "127.0.0.1"
    web_port: int = 8080
    cookie_secure: bool = True
    display_tz: str = "Asia/Shanghai"
    client_oid_prefix: str = "gbot"

    reconcile_period_s: float = 60.0
    command_poll_s: float = 0.5
    heartbeat_s: float = 1.0
    strategy_eval_s: float = 60.0
    market_poll_s: float = 2.0
    unknown_order_grace_s: int = 60

    paper_initial_usdt: Decimal = Decimal("100")
    paper_initial_usdgo: Decimal = Decimal("0")
    paper_fee_rate: Decimal = Decimal("0.001")
    log_level: str = "INFO"

    @field_validator("paper_fee_rate")
    @classmethod
    def _validate_paper_fee_rate(cls, value: Decimal) -> Decimal:
        if not value.is_finite() or value < Decimal("0") or value > Decimal("0.05"):
            raise ValueError("paper_fee_rate 必须在 0 到 0.05 之间")
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()
