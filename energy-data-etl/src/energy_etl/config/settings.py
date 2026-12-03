"""Application settings loaded safely from environment variables."""

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[3]
_PLACEHOLDER_PREFIXES = ("your_", "changeme", "replace_")


def _is_configured(value: str | None) -> bool:
    """Return True if an environment value is present and not a template placeholder."""
    if not value:
        return False
    lowered = value.strip().lower()
    return bool(lowered) and not lowered.startswith(_PLACEHOLDER_PREFIXES)


def normalize_postgres_url(url: str) -> str:
    """Rewrite standard postgresql:// URLs to use the installed psycopg v3 driver."""
    if url.startswith("postgresql://"):
        return url.replace("postgresql://", "postgresql+psycopg://", 1)
    if url.startswith("postgres://"):
        return url.replace("postgres://", "postgresql+psycopg://", 1)
    return url


def _split_csv(raw_value: str | None, default: tuple[str, ...]) -> tuple[str, ...]:
    """Parse comma-separated configuration strings while dropping empty items."""
    if not raw_value:
        return default
    items = tuple(part.strip() for part in raw_value.split(",") if part.strip())
    return items or default


@dataclass(frozen=True)
class Settings:
    """Immutable runtime settings for the energy ETL pipeline."""

    database_url: str
    eia_api_key: str | None
    usgs_api_key: str | None
    nws_user_agent: str
    eia_respondents: tuple[str, ...]
    weather_stations: tuple[str, ...]
    usgs_locations: tuple[str, ...]
    usgs_parameters: tuple[str, ...]
    default_lookback_hours: int
    http_timeout_seconds: float
    log_level: str

    @property
    def has_eia_key(self) -> bool:
        return _is_configured(self.eia_api_key)

    @property
    def has_usgs_key(self) -> bool:
        return _is_configured(self.usgs_api_key)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load and validate application settings from .env and OS environment."""
    load_dotenv(dotenv_path=PROJECT_ROOT / ".env")

    raw_db_url = os.getenv("DATABASE_URL")
    if not raw_db_url:
        raise ValueError(
            "DATABASE_URL is not set. Define DATABASE_URL in your .env file."
        )

    eia_key = os.getenv("EIA_API_KEY")
    usgs_key = os.getenv("USGS_API_KEY")
    nws_ua = os.getenv("NWS_USER_AGENT", "(energy-data-etl, contact@example.com)")

    return Settings(
        database_url=normalize_postgres_url(raw_db_url.strip()),
        eia_api_key=eia_key.strip() if _is_configured(eia_key) else None,
        usgs_api_key=usgs_key.strip() if _is_configured(usgs_key) else None,
        nws_user_agent=nws_ua.strip(),
        eia_respondents=_split_csv(os.getenv("EIA_RESPONDENTS"), ("BPAT",)),
        weather_stations=_split_csv(os.getenv("WEATHER_STATIONS"), ("KPDX",)),
        usgs_locations=_split_csv(
            os.getenv("USGS_LOCATIONS"), ("USGS-14105700", "USGS-14128870")
        ),
        usgs_parameters=_split_csv(
            os.getenv("USGS_PARAMETERS"), ("00060", "00065")
        ),
        default_lookback_hours=int(os.getenv("DEFAULT_LOOKBACK_HOURS", "48")),
        http_timeout_seconds=float(os.getenv("HTTP_TIMEOUT_SECONDS", "90.0")),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )
